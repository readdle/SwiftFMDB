/*
 * fm_unicode.h
 *
 * Pure C Unicode upper/lower/LIKE for SQLite, used by SwiftFMDB when the
 * EnableUnicodeCReplacement trait is on. Behavior follows SQLite's ICU
 * extension (ext/icu/icu.c) and ICU's full case mapping, using tables
 * generated from the Unicode Character Database by
 * scripts/generate_unicode_tables.py.
 */

#ifndef FM_UNICODE_H
#define FM_UNICODE_H

#ifdef __cplusplus
extern "C" {
#endif

struct sqlite3;

/*
 * Registers upper(X), upper(X, locale), lower(X), lower(X, locale) for UTF-8
 * and UTF-16 databases, plus like(P, S) and like(P, S, E), on `db`.
 * Returns SQLITE_OK or the first sqlite3_create_function error.
 */
int fm_unicode_register(struct sqlite3 *db);

/* The Unicode version the bundled tables were generated from, e.g. "17.0.0". */
const char *fm_unicode_version(void);

#ifdef __cplusplus
}
#endif

#endif /* FM_UNICODE_H */
