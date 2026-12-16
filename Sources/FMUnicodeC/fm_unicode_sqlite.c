/*
 * fm_unicode_sqlite.c
 *
 * SQLite functions over fm_unicode_case.c, registered the way SQLite's ICU
 * extension (ext/icu/icu.c) registers its own: upper/lower with an optional
 * locale argument, and an ICU-style LIKE with simple case folding.
 */

#include "fm_unicode.h"
#include "fm_unicode_internal.h"

#include <sqlite3.h>

#define FM_MATCH_ONE 0x5F /* '_' */
#define FM_MATCH_ALL 0x25 /* '%' */

typedef struct {
    int upper;
    int utf16;
} fm_case_function;

static const fm_case_function fm_upper_utf8 = { 1, 0 };
static const fm_case_function fm_lower_utf8 = { 0, 0 };
static const fm_case_function fm_upper_utf16 = { 1, 1 };
static const fm_case_function fm_lower_utf16 = { 0, 1 };

static void *fm_sqlite_reallocate(void *pointer, size_t size) {
    return sqlite3_realloc64(pointer, (sqlite3_uint64)size);
}

/* ---------------------------------------------------------------------- */
/* upper / lower                                                           */

static void fm_case_func(sqlite3_context *context, int argc, sqlite3_value **argv) {
    const fm_case_function *function = (const fm_case_function *)sqlite3_user_data(context);

    const void *input = function->utf16 ? sqlite3_value_text16(argv[0]) : (const void *)sqlite3_value_text(argv[0]);
    if (input == NULL) {
        return; /* NULL in, NULL out; also how SQLite reports OOM converting the value */
    }
    size_t input_bytes = (size_t)(function->utf16 ? sqlite3_value_bytes16(argv[0]) : sqlite3_value_bytes(argv[0]));

    /*
     * No locale argument, a NULL one and an empty one all give the root
     * mapping. SQLite's ICU extension matches this only for the empty locale:
     * it passes no locale and NULL to ICU as a NULL locale, which ICU takes as
     * the process's default locale. A UTF-16 call reads the locale as UTF-16,
     * so SQLite does not convert it on every row.
     */
    int language = FM_LANGUAGE_ROOT;
    if (argc == 2 && function->utf16) {
        const void *locale = sqlite3_value_text16(argv[1]);
        language = fm_unicode_case_language16(locale, (size_t)sqlite3_value_bytes16(argv[1]));
    }
    else if (argc == 2) {
        language = fm_unicode_case_language((const char *)sqlite3_value_text(argv[1]));
    }

    /*
     * Short results are mapped on the stack and copied by SQLite, into the
     * result register's memory, which it keeps from row to row: no allocation
     * per call. Longer ones move to the heap and are handed over.
     */
    unsigned char storage[256];
    fm_buffer output = { storage, 0, sizeof(storage), fm_sqlite_reallocate, 0 };
    if (fm_unicode_map_case(input, input_bytes, function->utf16, function->upper, language, &output) != 0) {
        if (output.owned) {
            sqlite3_free(output.data);
        }
        sqlite3_result_error_nomem(context);
        return;
    }
    sqlite3_result_text64(context, (const char *)output.data, (sqlite3_uint64)output.length,
                          output.owned ? sqlite3_free : SQLITE_TRANSIENT,
                          (unsigned char)(function->utf16 ? SQLITE_UTF16 : SQLITE_UTF8));
}

/* ---------------------------------------------------------------------- */
/* LIKE                                                                    */

static const unsigned char fm_like_utf8_trans1[] = {
    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
    0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
    0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17,
    0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f,
    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
    0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
    0x00, 0x01, 0x02, 0x03, 0x00, 0x01, 0x00, 0x00,
};

/* SQLITE_ICU_READ_UTF8 / SQLITE_ICU_SKIP_UTF8 from ext/icu/icu.c. */
#define FM_READ_UTF8(z, c)                              \
    c = *(z++);                                         \
    if (c >= 0xC0) {                                    \
        c = fm_like_utf8_trans1[c - 0xC0];              \
        while ((*z & 0xC0) == 0x80) {                   \
            c = (c << 6) + (0x3F & *(z++));             \
        }                                               \
    }

#define FM_SKIP_UTF8(z)                                 \
    {                                                   \
        if ((*(z++)) >= 0xC0) {                         \
            while ((*z & 0xC0) == 0x80) {               \
                z++;                                    \
            }                                           \
        }                                               \
    }

/*
 * icuLikeCompare() with u_foldCase() replaced by the bundled fold table, and
 * its recursion on '%' replaced by a single backtracking point.
 *
 * icuLikeCompare() recurses once per '%' group, so a long pattern such as
 * '%a%a%a...' overflows the stack well below SQLITE_MAX_LIKE_PATTERN_LENGTH,
 * and a pattern that does not match can take exponential time. Remembering
 * only the latest '%' is enough: everything between two '%' groups consumes
 * a fixed number of characters, so once a later '%' is reached, retrying an
 * earlier one could only reach that later '%' further along the string, where
 * it has already been tried. Results are identical to icuLikeCompare(),
 * including its quirks: the '%'/'_' run after a '%' is scanned without escape
 * handling, and a '%' never tries to match the empty rest of the string.
 */
static int fm_like_compare(const unsigned char *pattern, const unsigned char *string, uint32_t escape) {
    const unsigned char *star_pattern = NULL; /* pattern just after the latest '%' run */
    const unsigned char *star_string = NULL;  /* string position that run is matched from */
    int previous_escape = 0;

    while (1) {
        uint32_t pattern_char;
        FM_READ_UTF8(pattern, pattern_char);

        if (pattern_char == 0) {
            if (*string == 0) {
                return 1;
            }
            /* pattern used up before the string: backtrack */
        }
        else if (pattern_char == FM_MATCH_ALL && !previous_escape && pattern_char != escape) {
            star_pattern = NULL;
            unsigned char head;
            while ((head = *pattern) == FM_MATCH_ALL || head == FM_MATCH_ONE) {
                if (head == FM_MATCH_ONE) {
                    if (*string == 0) {
                        return 0;
                    }
                    FM_SKIP_UTF8(string);
                }
                pattern++;
            }

            if (*pattern == 0) {
                return 1;
            }
            if (*string == 0) {
                return 0;
            }
            star_pattern = pattern;
            star_string = string;
            continue;
        }
        else if (pattern_char == FM_MATCH_ONE && !previous_escape && pattern_char != escape) {
            if (*string != 0) {
                FM_SKIP_UTF8(string);
                continue;
            }
            /* no character left for '_': backtrack */
        }
        else if (pattern_char == escape && !previous_escape) {
            previous_escape = 1;
            continue;
        }
        else {
            uint32_t string_char;
            FM_READ_UTF8(string, string_char);
            if (fm_unicode_simple_fold(pattern_char) == fm_unicode_simple_fold(string_char)) {
                previous_escape = 0;
                continue;
            }
            /* mismatch: backtrack */
        }

        /* Retry the latest '%' one character further along the string. */
        if (star_pattern == NULL) {
            return 0;
        }
        FM_SKIP_UTF8(star_string);
        if (*star_string == 0) {
            return 0;
        }
        pattern = star_pattern;
        string = star_string;
        previous_escape = 0;
    }
}

/* like(P, S) and like(P, S, E): `S LIKE P [ESCAPE E]`, as icuLikeFunc(). */
static void fm_like_func(sqlite3_context *context, int argc, sqlite3_value **argv) {
    const unsigned char *pattern = sqlite3_value_text(argv[0]);
    const unsigned char *string = sqlite3_value_text(argv[1]);
    uint32_t escape = 0;

    if (sqlite3_value_bytes(argv[0]) > sqlite3_limit(sqlite3_context_db_handle(context), SQLITE_LIMIT_LIKE_PATTERN_LENGTH, -1)) {
        sqlite3_result_error(context, "LIKE or GLOB pattern too complex", -1);
        return;
    }

    if (argc == 3) {
        const unsigned char *escape_text = sqlite3_value_text(argv[2]);
        if (escape_text == NULL) {
            return;
        }
        int escape_bytes = sqlite3_value_bytes(argv[2]);
        const unsigned char *cursor = escape_text;
        FM_READ_UTF8(cursor, escape);
        if ((int)(cursor - escape_text) != escape_bytes) {
            sqlite3_result_error(context, "ESCAPE expression must be a single character", -1);
            return;
        }
    }

    if (pattern != NULL && string != NULL) {
        sqlite3_result_int(context, fm_like_compare(pattern, string, escape));
    }
}

/* ---------------------------------------------------------------------- */
/* Registration                                                            */

int fm_unicode_register(sqlite3 *db) {
    const int flags = SQLITE_DETERMINISTIC | SQLITE_INNOCUOUS;
    const struct {
        const char *name;
        int argc;
        int encoding;
        const fm_case_function *function;
    } case_functions[] = {
        { "upper", 1, SQLITE_UTF16, &fm_upper_utf16 },
        { "lower", 1, SQLITE_UTF16, &fm_lower_utf16 },
        { "upper", 2, SQLITE_UTF16, &fm_upper_utf16 },
        { "lower", 2, SQLITE_UTF16, &fm_lower_utf16 },
        { "upper", 1, SQLITE_UTF8, &fm_upper_utf8 },
        { "lower", 1, SQLITE_UTF8, &fm_lower_utf8 },
        { "upper", 2, SQLITE_UTF8, &fm_upper_utf8 },
        { "lower", 2, SQLITE_UTF8, &fm_lower_utf8 },
    };

    for (size_t index = 0; index < sizeof(case_functions) / sizeof(case_functions[0]); index++) {
        int rc = sqlite3_create_function(db, case_functions[index].name, case_functions[index].argc,
                                         case_functions[index].encoding | flags,
                                         (void *)case_functions[index].function, fm_case_func, NULL, NULL);
        if (rc != SQLITE_OK) {
            return rc;
        }
    }

    for (int argc = 2; argc <= 3; argc++) {
        int rc = sqlite3_create_function(db, "like", argc, SQLITE_UTF8 | flags, NULL, fm_like_func, NULL, NULL);
        if (rc != SQLITE_OK) {
            return rc;
        }
    }
    return SQLITE_OK;
}
