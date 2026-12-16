/*
 * fm_unicode_internal.h
 *
 * Core case mapping shared by the SQLite glue (fm_unicode_sqlite.c) and the
 * verification harnesses. Nothing here depends on SQLite.
 */

#ifndef FM_UNICODE_INTERNAL_H
#define FM_UNICODE_INTERNAL_H

#include <stddef.h>
#include <stdint.h>

/* Languages with tailored case mapping; values match FM_LANG_* in fm_unicode_data.h. */
enum {
    FM_LANGUAGE_ROOT = 0,
    FM_LANGUAGE_LITHUANIAN = 1,
    FM_LANGUAGE_TURKISH = 2,
    FM_LANGUAGE_AZERI = 3,
};

/*
 * Growable output buffer. It can start in storage the caller owns (`owned`
 * 0); growing then moves it to memory from `reallocate`, which follows
 * realloc() semantics, and sets `owned`.
 */
typedef struct {
    unsigned char *data;
    size_t length;
    size_t capacity;
    void *(*reallocate)(void *pointer, size_t size);
    int owned;
} fm_buffer;

/*
 * Maps a locale identifier (e.g. "tr_TR", "lt", "az-Latn") to a language
 * with tailored casing, the way ICU's ucase_getCaseLocale() does. NULL, empty
 * and unknown locales give FM_LANGUAGE_ROOT.
 */
int fm_unicode_case_language(const char *locale);

/* As fm_unicode_case_language(), for a native-endian UTF-16 locale `locale_bytes` long. */
int fm_unicode_case_language16(const void *locale, size_t locale_bytes);

/*
 * Full case mapping of `input` (`input_bytes` long, not NUL-terminated) into
 * `output`, appending. `utf16` selects native-endian UTF-16 for both input and
 * output; otherwise UTF-8. `upper` selects uppercase, else lowercase.
 * Returns 0 on success, -1 if the buffer could not grow.
 */
int fm_unicode_map_case(const void *input, size_t input_bytes, int utf16, int upper, int language, fm_buffer *output);

/* Simple case folding (CaseFolding.txt C + S), as ICU's u_foldCase(c, U_FOLD_CASE_DEFAULT). */
uint32_t fm_unicode_simple_fold(uint32_t codepoint);

/* Simple (1:1) mappings from UnicodeData.txt, for verification. */
uint32_t fm_unicode_simple_upper(uint32_t codepoint);
uint32_t fm_unicode_simple_lower(uint32_t codepoint);

#endif /* FM_UNICODE_INTERNAL_H */
