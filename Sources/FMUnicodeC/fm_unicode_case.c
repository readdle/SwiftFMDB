/*
 * fm_unicode_case.c
 *
 * Full Unicode case mapping without ICU, following ICU's
 * ucase_toFullUpper()/ucase_toFullLower() for the root locale plus the
 * Lithuanian, Turkish and Azeri tailorings from SpecialCasing.txt.
 *
 * Context conditions (Unicode 17, section 3.13, table 3-17) are evaluated
 * the way ICU does it: looking back is tracked as state while walking the
 * input forward; looking ahead scans the remaining input, and only happens
 * for the handful of code points that carry conditional rules.
 *
 * Not covered: ICU's Greek uppercasing for the "el" locale (accent removal),
 * which is algorithmic in ICU rather than part of SpecialCasing.txt. "el"
 * maps like the root locale here.
 */

#include "fm_unicode.h"
#include "fm_unicode_internal.h"
#include "fm_unicode_data.h"

#include <string.h>

#define FM_MAX_CODEPOINT 0x10FFFFu
#define FM_REPLACEMENT_CHARACTER 0xFFFDu
#define FM_SPECIAL_COUNT (sizeof(fm_special_casings) / sizeof(fm_special_casings[0]))

/* Bytes one input code point can expand to: 3 code points of up to 4 bytes. */
#define FM_MAX_EXPANSION_BYTES 12

#if defined(_MSC_VER) && !defined(__clang__)
#define FM_ALWAYS_INLINE static __forceinline
#define FM_NOINLINE static __declspec(noinline)
#else
#define FM_ALWAYS_INLINE static inline __attribute__((always_inline))
#define FM_NOINLINE static __attribute__((noinline))
#endif

/* 0x01 in every lane of a uint64_t: 8 one-byte lanes (UTF-8) or 4 two-byte lanes (UTF-16). */
#define FM_LANES8 0x0101010101010101ull
#define FM_LANES16 0x0001000100010001ull

static const unsigned char fm_utf8_trans1[] = {
    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
    0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
    0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17,
    0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f,
    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
    0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
    0x00, 0x01, 0x02, 0x03, 0x00, 0x01, 0x00, 0x00,
};

static inline const fm_case_record *fm_record(uint32_t c) {
    if (c > FM_MAX_CODEPOINT) {
        return &fm_case_records[0];
    }
    uint32_t block = fm_case_stage1[c >> FM_BLOCK_SHIFT];
    return &fm_case_records[fm_case_stage2[(block << FM_BLOCK_SHIFT) | (c & FM_BLOCK_MASK)]];
}

const char *fm_unicode_version(void) {
    return FM_UNICODE_VERSION;
}

uint32_t fm_unicode_simple_fold(uint32_t c) {
    if (c < 0x80) {
        return (c >= 'A' && c <= 'Z') ? c + 0x20 : c;
    }
    return (uint32_t)((int32_t)c + fm_record(c)->fold);
}

uint32_t fm_unicode_simple_upper(uint32_t c) {
    return (uint32_t)((int32_t)c + fm_record(c)->upper);
}

uint32_t fm_unicode_simple_lower(uint32_t c) {
    return (uint32_t)((int32_t)c + fm_record(c)->lower);
}

/* ---------------------------------------------------------------------- */
/* Locale                                                                  */

int fm_unicode_case_language(const char *locale) {
    if (locale == NULL) {
        return FM_LANGUAGE_ROOT;
    }
    char language[4];
    size_t length = 0;
    while (length < sizeof(language) && locale[length] != 0 && locale[length] != '_' && locale[length] != '-') {
        char c = locale[length];
        if (c >= 'A' && c <= 'Z') {
            c = (char)(c + ('a' - 'A'));
        }
        language[length++] = c;
    }
    char next = locale[length];
    if (length < 2 || length > 3 || (next != 0 && next != '_' && next != '-')) {
        return FM_LANGUAGE_ROOT;
    }
    if ((length == 2 && memcmp(language, "tr", 2) == 0) || (length == 3 && memcmp(language, "tur", 3) == 0)) {
        return FM_LANGUAGE_TURKISH;
    }
    if ((length == 2 && memcmp(language, "az", 2) == 0) || (length == 3 && memcmp(language, "aze", 3) == 0)) {
        return FM_LANGUAGE_AZERI;
    }
    if ((length == 2 && memcmp(language, "lt", 2) == 0) || (length == 3 && memcmp(language, "lit", 3) == 0)) {
        return FM_LANGUAGE_LITHUANIAN;
    }
    return FM_LANGUAGE_ROOT;
}

int fm_unicode_case_language16(const void *locale, size_t locale_bytes) {
    if (locale == NULL) {
        return FM_LANGUAGE_ROOT;
    }
    /*
     * fm_unicode_case_language() reads at most five characters, and a
     * non-ASCII one never forms a language or ends one: any non-ASCII
     * stand-in gives the same result.
     */
    char ascii[6] = { 0 };
    for (size_t index = 0; index < 5 && index < locale_bytes / 2; index++) {
        uint16_t unit;
        memcpy(&unit, (const unsigned char *)locale + index * 2, 2);
        ascii[index] = unit < 0x80 ? (char)unit : (char)0x7F;
    }
    return fm_unicode_case_language(ascii);
}

/* ---------------------------------------------------------------------- */
/* Decoding / encoding                                                     */

typedef struct {
    const unsigned char *position;
    const unsigned char *end;
    int utf16;
} fm_cursor;

/*
 * UTF-8 is decoded the way SQLite converts text (READ_UTF8 in utf.c), so the
 * result matches what SQLite's ICU extension sees after its UTF-16 conversion.
 * Unpaired UTF-16 surrogates pass through unchanged, as in ICU.
 */
static inline uint32_t fm_next(fm_cursor *cursor) {
    if (!cursor->utf16) {
        uint32_t c = *cursor->position++;
        if (c >= 0xC0) {
            c = fm_utf8_trans1[c - 0xC0];
            while (cursor->position < cursor->end && (*cursor->position & 0xC0) == 0x80) {
                c = (c << 6) + (0x3F & *cursor->position++);
            }
            if (c < 0x80 || (c & 0xFFFFF800u) == 0xD800 || (c & 0xFFFFFFFEu) == 0xFFFE || c > FM_MAX_CODEPOINT) {
                c = FM_REPLACEMENT_CHARACTER;
            }
        }
        return c;
    }

    uint16_t unit;
    memcpy(&unit, cursor->position, 2);
    cursor->position += 2;
    uint32_t c = unit;
    if (c >= 0xD800 && c <= 0xDBFF && cursor->end - cursor->position >= 2) {
        uint16_t trail;
        memcpy(&trail, cursor->position, 2);
        if (trail >= 0xDC00 && trail <= 0xDFFF) {
            cursor->position += 2;
            c = 0x10000 + ((c - 0xD800) << 10) + (uint32_t)(trail - 0xDC00);
        }
    }
    return c;
}

static inline int fm_has_more(const fm_cursor *cursor) {
    return cursor->end - cursor->position >= (cursor->utf16 ? 2 : 1);
}

/* Appends `c`; the caller has reserved FM_MAX_EXPANSION_BYTES. */
static inline void fm_emit(fm_buffer *buffer, uint32_t c, int utf16) {
    unsigned char *out = buffer->data + buffer->length;
    if (utf16) {
        uint16_t units[2];
        size_t count = 1;
        if (c >= 0x10000) {
            c -= 0x10000;
            units[0] = (uint16_t)(0xD800 + (c >> 10));
            units[1] = (uint16_t)(0xDC00 + (c & 0x3FF));
            count = 2;
        }
        else {
            units[0] = (uint16_t)c;
        }
        memcpy(out, units, count * 2);
        buffer->length += count * 2;
        return;
    }

    if (c < 0x80) {
        out[0] = (unsigned char)c;
        buffer->length += 1;
    }
    else if (c < 0x800) {
        out[0] = (unsigned char)(0xC0 | (c >> 6));
        out[1] = (unsigned char)(0x80 | (c & 0x3F));
        buffer->length += 2;
    }
    else if (c < 0x10000) {
        out[0] = (unsigned char)(0xE0 | (c >> 12));
        out[1] = (unsigned char)(0x80 | ((c >> 6) & 0x3F));
        out[2] = (unsigned char)(0x80 | (c & 0x3F));
        buffer->length += 3;
    }
    else {
        out[0] = (unsigned char)(0xF0 | (c >> 18));
        out[1] = (unsigned char)(0x80 | ((c >> 12) & 0x3F));
        out[2] = (unsigned char)(0x80 | ((c >> 6) & 0x3F));
        out[3] = (unsigned char)(0x80 | (c & 0x3F));
        buffer->length += 4;
    }
}

/*
 * Makes room for `extra` more bytes, growing to the size needed plus 1/8.
 * Growing close to the need, rather than to a power of two, keeps a value at
 * SQLite's length limit (1e9 bytes by default) well under its 2 GiB
 * allocation limit, as the exact sizes of SQLite's ICU extension do.
 */
static int fm_reserve(fm_buffer *buffer, size_t extra) {
    if (buffer->capacity - buffer->length >= extra) {
        return 0;
    }
    if (extra > SIZE_MAX - buffer->length) {
        return -1;
    }
    size_t needed = buffer->length + extra;
    if (needed / 8 > SIZE_MAX - needed) {
        return -1;
    }
    size_t capacity = needed + needed / 8;
    unsigned char *data = buffer->reallocate(buffer->owned ? buffer->data : NULL, capacity);
    if (data == NULL) {
        return -1;
    }
    if (!buffer->owned && buffer->length > 0) {
        memcpy(data, buffer->data, buffer->length);
    }
    buffer->data = data;
    buffer->capacity = capacity;
    buffer->owned = 1;
    return 0;
}

/* ---------------------------------------------------------------------- */
/* Context conditions                                                      */

typedef struct {
    /* Last code point that was not Case_Ignorable was Cased (Final_Sigma "before"). */
    int preceded_by_cased;
    /* Last code point with combining class 0 or 230, or Soft_Dotted; 0 if none yet. */
    uint32_t last_base;
    int has_base;
} fm_context;

/* Final_Sigma "after": not followed by (Case_Ignorable)* Cased. */
static int fm_followed_by_cased(fm_cursor cursor) {
    while (fm_has_more(&cursor)) {
        uint32_t flags = fm_record(fm_next(&cursor))->flags;
        if (flags & FM_FLAG_CASE_IGNORABLE) {
            continue;
        }
        return (flags & FM_FLAG_CASED) != 0;
    }
    return 0;
}

/* More_Above: followed by ccc 230 with no intervening ccc 0 or 230. */
static int fm_followed_by_more_above(fm_cursor cursor) {
    while (fm_has_more(&cursor)) {
        uint32_t flags = fm_record(fm_next(&cursor))->flags;
        if (flags & FM_FLAG_CCC_ABOVE) {
            return 1;
        }
        if (flags & (FM_FLAG_CCC_0 | FM_FLAG_SOFT_DOTTED)) {
            return 0;
        }
    }
    return 0;
}

/* Before_Dot: followed by U+0307 with no intervening ccc 0 or 230. */
static int fm_followed_by_dot_above(fm_cursor cursor) {
    while (fm_has_more(&cursor)) {
        uint32_t c = fm_next(&cursor);
        if (c == 0x0307) {
            return 1;
        }
        if (fm_record(c)->flags & (FM_FLAG_CCC_0 | FM_FLAG_CCC_ABOVE | FM_FLAG_SOFT_DOTTED)) {
            return 0;
        }
    }
    return 0;
}

static int fm_condition_holds(int condition, const fm_context *context, const fm_cursor *rest) {
    switch (condition) {
        case 0:
            return 1;
        case FM_COND_FINAL_SIGMA:
            return context->preceded_by_cased && !fm_followed_by_cased(*rest);
        case FM_COND_AFTER_SOFT_DOTTED:
            return context->has_base && (fm_record(context->last_base)->flags & FM_FLAG_SOFT_DOTTED);
        case FM_COND_MORE_ABOVE:
            return fm_followed_by_more_above(*rest);
        case FM_COND_BEFORE_DOT:
            return fm_followed_by_dot_above(*rest);
        case FM_COND_NOT_BEFORE_DOT:
            return !fm_followed_by_dot_above(*rest);
        case FM_COND_AFTER_I:
            return context->has_base && context->last_base == 'I';
        default:
            return 0;
    }
}

static const fm_special_casing *fm_find_special(uint32_t c) {
    size_t low = 0;
    size_t high = FM_SPECIAL_COUNT;
    while (low < high) {
        size_t mid = low + (high - low) / 2;
        if (fm_special_casings[mid].codepoint < c) {
            low = mid + 1;
        }
        else {
            high = mid;
        }
    }
    return (low < FM_SPECIAL_COUNT && fm_special_casings[low].codepoint == c) ? &fm_special_casings[low] : NULL;
}

/* ---------------------------------------------------------------------- */
/* Context and simple mappings                                             */

static inline void fm_update_context(fm_context *context, uint32_t c, uint32_t flags) {
    if (!(flags & FM_FLAG_CASE_IGNORABLE)) {
        context->preceded_by_cased = (flags & FM_FLAG_CASED) != 0;
    }
    if (flags & (FM_FLAG_CCC_0 | FM_FLAG_CCC_ABOVE | FM_FLAG_SOFT_DOTTED)) {
        context->last_base = c;
        context->has_base = 1;
    }
}

/*
 * Whether `c` maps through its simple mapping alone: it has no SpecialCasing
 * rules, or it is ASCII in the root locale, where the only ASCII rules (the
 * lt/tr/az tailorings of I, J and i) do not apply.
 */
static inline int fm_maps_simply(uint32_t c, const fm_case_record *record, int language) {
    return !(record->flags & FM_FLAG_SPECIAL) || (c < 0x80 && language == FM_LANGUAGE_ROOT);
}

/* ---------------------------------------------------------------------- */
/* ASCII words                                                             */

/*
 * ASCII in a uint64_t of lanes (FM_LANES8 or FM_LANES16). Every lane must hold
 * ASCII: then no arithmetic below carries from one lane into the next.
 */

/* Maps the letters that change, by flipping their 0x20 bit. */
FM_ALWAYS_INLINE uint64_t fm_ascii_word_map(uint64_t word, uint64_t lanes, int upper) {
    uint64_t first = upper ? 'a' : 'A';
    uint64_t last = upper ? 'z' : 'Z';
    /* Bit 7 of a lane ends up set in at_least_first from `first` up, in past_last above `last`. */
    uint64_t at_least_first = word + lanes * (0x80 - first);
    uint64_t past_last = word + lanes * (0x7F - last);
    uint64_t in_range = (at_least_first ^ past_last) & (lanes * 0x80);
    return word ^ (in_range >> 2);
}

/* The classic zero-lane test on word ^ value: exact for whether any lane matches. */
FM_ALWAYS_INLINE int fm_ascii_word_has(uint64_t word, uint64_t value, uint64_t lanes) {
    uint64_t difference = word ^ (lanes * value);
    return ((difference - lanes) & ~difference & (lanes * 0x80)) != 0;
}

/* Whether a lane holds I, J or i, the ASCII letters with lt/tr/az rules. "I" | 0x20 is "i". */
FM_ALWAYS_INLINE int fm_ascii_word_has_tailored(uint64_t word, uint64_t lanes) {
    return fm_ascii_word_has(word | (lanes * 0x20), 0x69, lanes) || fm_ascii_word_has(word, 0x4A, lanes);
}

/* Context after `units` ASCII units at `block`, all of them combining class 0. */
FM_ALWAYS_INLINE void fm_update_context_ascii(fm_context *context, const unsigned char *block, size_t units, int utf16) {
    size_t index = units;
    while (index > 0) {
        index--;
        uint32_t c;
        if (utf16) {
            uint16_t unit;
            memcpy(&unit, block + index * 2, 2);
            c = unit;
        }
        else {
            c = block[index];
        }
        if (index == units - 1) {
            context->last_base = c;
            context->has_base = 1;
        }
        uint32_t flags = fm_record(c)->flags;
        if (!(flags & FM_FLAG_CASE_IGNORABLE)) {
            context->preceded_by_cased = (flags & FM_FLAG_CASED) != 0;
            return;
        }
    }
}

/* ---------------------------------------------------------------------- */
/* Mapping                                                                 */

/* One code point through its SpecialCasing rules, or its simple mapping when none applies. */
FM_NOINLINE void fm_map_general(fm_cursor *cursor, fm_context *context, int utf16, int upper, int language, fm_buffer *output) {
    uint32_t c = fm_next(cursor);
    const fm_case_record *record = fm_record(c);
    int mapped = 0;

    if (record->flags & FM_FLAG_SPECIAL) {
        for (const fm_special_casing *rule = fm_find_special(c);
             rule != NULL && rule < fm_special_casings + FM_SPECIAL_COUNT && rule->codepoint == c;
             rule++) {
            if (rule->language != 0 && rule->language != language) {
                continue;
            }
            if (!fm_condition_holds(rule->condition, context, cursor)) {
                continue;
            }
            const uint32_t *mapping = upper ? rule->upper : rule->lower;
            size_t length = upper ? rule->upper_length : rule->lower_length;
            for (size_t index = 0; index < length; index++) {
                fm_emit(output, mapping[index], utf16);
            }
            mapped = 1;
            break;
        }
    }

    if (!mapped) {
        fm_emit(output, (uint32_t)((int32_t)c + (upper ? record->upper : record->lower)), utf16);
    }
    fm_update_context(context, c, record->flags);
}

/*
 * The mapping loop. `utf16` and `upper` are constants in each of the four
 * callers below, so each gets its own copy with no branching on either.
 */
FM_ALWAYS_INLINE int fm_map_case_impl(const void *input, size_t input_bytes, const int utf16, const int upper, int language, fm_buffer *output) {
    fm_cursor cursor = { (const unsigned char *)input, (const unsigned char *)input + (utf16 ? input_bytes & ~(size_t)1 : input_bytes), utf16 };
    fm_context context = { 0, 0, 0 };

    /* fm_reserve() adds 1/8 on top: room for mild expansion without growing again. */
    if (fm_reserve(output, input_bytes + FM_MAX_EXPANSION_BYTES) != 0) {
        return -1;
    }

    /*
     * The write position lives in a local, not in output->length: stores
     * through unsigned char may alias *output, which would make the compiler
     * reload and store it on every character. Synced around the calls that
     * use the buffer.
     */
    unsigned char *out = output->data + output->length;
    unsigned char *limit = output->data + (output->capacity - FM_MAX_EXPANSION_BYTES);

    while (cursor.position < cursor.end) {
        if (out > limit) {
            output->length = (size_t)(out - output->data);
            if (fm_reserve(output, FM_MAX_EXPANSION_BYTES) != 0) {
                return -1;
            }
            out = output->data + output->length;
            limit = output->data + (output->capacity - FM_MAX_EXPANSION_BYTES);
        }
        size_t available = (size_t)(cursor.end - cursor.position);

        /*
         * Fast paths for text no SpecialCasing rule can apply to, skipping the
         * decoder, the rule search and the encoder: runs of ASCII 8 bytes (4
         * UTF-16 units) at a time; in UTF-16 any unit that is not a surrogate
         * and maps to a single unit; in UTF-8 ASCII and well-formed 2- and
         * 3-byte sequences.
         */
        if (utf16) {
            if (available >= 8) {
                uint64_t word;
                memcpy(&word, cursor.position, 8);
                if ((word & 0xFF80FF80FF80FF80ull) == 0 && (language == FM_LANGUAGE_ROOT || !fm_ascii_word_has_tailored(word, FM_LANES16))) {
                    uint64_t mapped_word = fm_ascii_word_map(word, FM_LANES16, upper);
                    memcpy(out, &mapped_word, 8);
                    fm_update_context_ascii(&context, cursor.position, 4, 1);
                    out += 8;
                    cursor.position += 8;
                    continue;
                }
            }
            uint16_t unit;
            memcpy(&unit, cursor.position, 2);
            const fm_case_record *record = fm_record(unit);
            uint32_t mapped = (uint32_t)((int32_t)unit + (upper ? record->upper : record->lower));
            if ((unit & 0xF800) != 0xD800 && mapped < 0x10000 && fm_maps_simply(unit, record, language)) {
                uint16_t mapped_unit = (uint16_t)mapped;
                memcpy(out, &mapped_unit, 2);
                out += 2;
                cursor.position += 2;
                fm_update_context(&context, unit, record->flags);
                continue;
            }
        }
        else {
            uint32_t lead = cursor.position[0];
            if (lead < 0x80) {
                if (available >= 8) {
                    uint64_t word;
                    memcpy(&word, cursor.position, 8);
                    if ((word & (FM_LANES8 * 0x80)) == 0 && (language == FM_LANGUAGE_ROOT || !fm_ascii_word_has_tailored(word, FM_LANES8))) {
                        uint64_t mapped_word = fm_ascii_word_map(word, FM_LANES8, upper);
                        memcpy(out, &mapped_word, 8);
                        fm_update_context_ascii(&context, cursor.position, 8, 0);
                        out += 8;
                        cursor.position += 8;
                        continue;
                    }
                }
                const fm_case_record *record = fm_record(lead);
                if (fm_maps_simply(lead, record, language)) {
                    out[0] = (unsigned char)((int32_t)lead + (upper ? record->upper : record->lower));
                    out += 1;
                    cursor.position += 1;
                    fm_update_context(&context, lead, record->flags);
                    continue;
                }
            }
            /* The byte after the sequence must not be a continuation byte, which SQLite's reading would take in. */
            else if ((lead & 0xE0) == 0xC0 && available >= 2) {
                uint32_t second = cursor.position[1];
                if ((second & 0xC0) == 0x80 && (available == 2 || (cursor.position[2] & 0xC0) != 0x80)) {
                    uint32_t c = ((lead & 0x1F) << 6) | (second & 0x3F);
                    const fm_case_record *record = fm_record(c);
                    uint32_t mapped = (uint32_t)((int32_t)c + (upper ? record->upper : record->lower));
                    /* c under 0x80 is an overlong form, read as U+FFFD. */
                    if (c >= 0x80 && !(record->flags & FM_FLAG_SPECIAL) && mapped - 0x80 < 0x800 - 0x80) {
                        out[0] = (unsigned char)(0xC0 | (mapped >> 6));
                        out[1] = (unsigned char)(0x80 | (mapped & 0x3F));
                        out += 2;
                        cursor.position += 2;
                        fm_update_context(&context, c, record->flags);
                        continue;
                    }
                }
            }
            else if ((lead & 0xF0) == 0xE0 && available >= 3) {
                uint32_t second = cursor.position[1];
                uint32_t third = cursor.position[2];
                if ((second & 0xC0) == 0x80 && (third & 0xC0) == 0x80 && (available == 3 || (cursor.position[3] & 0xC0) != 0x80)) {
                    uint32_t c = ((lead & 0x0F) << 12) | ((second & 0x3F) << 6) | (third & 0x3F);
                    /* Overlong forms, surrogates and U+FFFE/U+FFFF take the general path, which reads them as SQLite does. */
                    if (c >= 0x800 && (c & 0xF800) != 0xD800 && c < 0xFFFE) {
                        const fm_case_record *record = fm_record(c);
                        uint32_t mapped = (uint32_t)((int32_t)c + (upper ? record->upper : record->lower));
                        if (!(record->flags & FM_FLAG_SPECIAL) && mapped - 0x800 < 0x10000 - 0x800) {
                            out[0] = (unsigned char)(0xE0 | (mapped >> 12));
                            out[1] = (unsigned char)(0x80 | ((mapped >> 6) & 0x3F));
                            out[2] = (unsigned char)(0x80 | (mapped & 0x3F));
                            out += 3;
                            cursor.position += 3;
                            fm_update_context(&context, c, record->flags);
                            continue;
                        }
                    }
                }
            }
        }

        output->length = (size_t)(out - output->data);
        fm_map_general(&cursor, &context, utf16, upper, language, output);
        out = output->data + output->length;
    }
    output->length = (size_t)(out - output->data);
    return 0;
}

static int fm_map_upper8(const void *input, size_t input_bytes, int language, fm_buffer *output) {
    return fm_map_case_impl(input, input_bytes, 0, 1, language, output);
}

static int fm_map_lower8(const void *input, size_t input_bytes, int language, fm_buffer *output) {
    return fm_map_case_impl(input, input_bytes, 0, 0, language, output);
}

static int fm_map_upper16(const void *input, size_t input_bytes, int language, fm_buffer *output) {
    return fm_map_case_impl(input, input_bytes, 1, 1, language, output);
}

static int fm_map_lower16(const void *input, size_t input_bytes, int language, fm_buffer *output) {
    return fm_map_case_impl(input, input_bytes, 1, 0, language, output);
}

int fm_unicode_map_case(const void *input, size_t input_bytes, int utf16, int upper, int language, fm_buffer *output) {
    if (utf16) {
        return upper ? fm_map_upper16(input, input_bytes, language, output) : fm_map_lower16(input, input_bytes, language, output);
    }
    return upper ? fm_map_upper8(input, input_bytes, language, output) : fm_map_lower8(input, input_bytes, language, output);
}
