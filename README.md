# SwiftFMDB

SwiftFMDB is pure swift version of FMDB.

## Unicode configuration

SwiftFMDB uses Swift Package traits for Unicode behavior. The default
`EnableUnicodeSwiftReplacement` trait enables SwiftFMDB's Swift Unicode `upper` /
`lower` / `like` replacement:

```
.package(url: "git@github.com:readdle/SwiftFMDB.git", branch: "main")
```

It maps `upper` / `lower` code point by code point through Foundation, so it
does not apply the SpecialCasing context rules (Final_Sigma, and the Turkish,
Azeri and Lithuanian rules that depend on the surrounding text). `like` folds
case with a table generated from the Unicode Character Database (see below).

To use SQLite ICU instead, declare the dependency with only `EnableSQLiteICU`.

```
.package(
    url: "git@github.com:readdle/SwiftFMDB.git",
    branch: "main",
    traits: ["EnableSQLiteICU"]
)
```

To build with neither Unicode implementation, pass an empty trait set. This is
mainly useful for sanity checks because SQLite then falls back to its built-in
ASCII-only case functions:

```
.package(
    url: "git@github.com:readdle/SwiftFMDB.git",
    branch: "main",
    traits: []
)
```

`EnableUnicodeSwiftReplacement` and `EnableSQLiteICU` are mutually exclusive
production configurations.

## Unicode table

`Sources/FMUnicode/UnicodeFoldTable.swift`, the case folding the Swift LIKE
matcher uses, is generated from `CaseFolding.txt` of the Unicode Character
Database for one pinned Unicode version. It uses the simple (1:1) folding from `CaseFolding.txt` (status C + S),
which is what ICU's `u_foldCase()` does with default flags, so LIKE matches
SQLite's ICU extension.

```
python scripts/generate_unicode_tables.py                          # download pinned version and regenerate
python scripts/generate_unicode_tables.py --unicode-version 17.0.0 # pick a version
python scripts/generate_unicode_tables.py --ucd-dir path/to/ucd    # offline
python scripts/generate_unicode_tables.py --check                  # CI: fail if out of date
```

The generated file carries no timestamp, so `--check` compares it byte for
byte.
