# SwiftFMDB

SwiftFMDB is pure swift version of FMDB.

## Unicode configuration

SwiftFMDB uses Swift Package traits for Unicode behavior. The default
`EnableUnicodeCReplacement` trait enables SwiftFMDB's pure C Unicode `upper` /
`lower` / `like` replacement:

```
.package(url: "git@github.com:readdle/SwiftFMDB.git", branch: "main")
```

It works from C tables generated out of the Unicode Character Database (see
below) and follows SQLite's ICU extension, including the SpecialCasing
context rules ICU applies (Final_Sigma, and the Turkish, Azeri and Lithuanian
tailorings). ICU's Greek uppercasing for the `el` locale is not implemented;
`el` maps like the root locale.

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

To use the Foundation-based Swift implementation instead, declare the dependency
with only `EnableUnicodeSwiftReplacement`. It maps `upper` / `lower` code point by code point
through Foundation, so it does not apply the SpecialCasing context rules:

```
.package(
    url: "git@github.com:readdle/SwiftFMDB.git",
    branch: "main",
    traits: ["EnableUnicodeSwiftReplacement"]
)
```

`EnableUnicodeNativeSwiftReplacement` selects a port of the C implementation to
Swift, with no Foundation. It reads the same generated tables and gives the same
results, context rules included. The benchmarks below compare the two:

```
.package(
    url: "git@github.com:readdle/SwiftFMDB.git",
    branch: "main",
    traits: ["EnableUnicodeNativeSwiftReplacement"]
)
```

`EnableUnicodeSwiftReplacement`, `EnableUnicodeCReplacement`,
`EnableUnicodeNativeSwiftReplacement` and `EnableSQLiteICU` are mutually
exclusive production configurations.

## Benchmarks

Unicode benchmark bodies are disabled in the default test suite. Run them
explicitly with the benchmark flag in Release configuration; comparing
against the SQLite ICU baseline from a Debug build is not fair because
compiler optimizations materially affect the timings:

```
swift test -c release -Xswiftc -DSWIFTFMDB_ENABLE_SQLITE_BENCHMARKS -Xswiftc -enable-testing --filter SQLiteBenchmark
```

Add `--disable-default-traits --traits EnableUnicodeNativeSwiftReplacement` (or
`EnableUnicodeSwiftReplacement`, or `EnableSQLiteICU`) to benchmark the other
implementations, or
`--disable-default-traits` alone for SQLite's built-in, ASCII-only functions.
`SWIFTFMDB_BENCHMARK_PASSES` sets the number of measured passes per query
(6 by default).

`scripts/run_benchmarks.sh` runs every configuration one after another and
keeps a log per configuration:

```
scripts/run_benchmarks.sh benchmark-results builtin c native swift icu
scripts/benchmark_report.py benchmark-results "SwiftFMDB Unicode benchmarks" > report.md
```

The Benchmark workflow does the same on macOS and Linux when started by hand
from the Actions tab. Each platform publishes its own report, on the run's
summary page and as the `benchmark-report-macos` and `benchmark-report-linux`
artifacts. Compare timings within one platform only: each platform runs on
different hardware. Windows is a stub until there is a compatible runner; the
workflow explains why iOS and Android are left out.

## Unicode tables

All three Unicode implementations use tables generated from the Unicode
Character Database for one pinned Unicode version, by a single script:

- `Sources/FMUnicodeC/fm_unicode_data.h`: case mappings, case folding and the
  properties the SpecialCasing context rules need, for the C implementation.
  Built from `UnicodeData.txt`, `SpecialCasing.txt`, `CaseFolding.txt`,
  `DerivedCoreProperties.txt` and `PropList.txt`.
- `Sources/FMUnicodeNative/UnicodeCaseData.swift`: the same tables in Swift,
  for the native Swift implementation.
- `Sources/FMUnicode/UnicodeFoldTable.swift`: the simple case folding the
  Foundation-based Swift LIKE matcher uses. Built from `CaseFolding.txt`.

All three use the simple (1:1) folding from `CaseFolding.txt` (status C + S),
which is what ICU's `u_foldCase()` does with default flags, so LIKE matches
SQLite's ICU extension.

```
python scripts/generate_unicode_tables.py                          # download pinned version and regenerate
python scripts/generate_unicode_tables.py --unicode-version 17.0.0 # pick a version
python scripts/generate_unicode_tables.py --ucd-dir path/to/ucd    # offline
python scripts/generate_unicode_tables.py --check                  # CI: fail if out of date
```

The generated files carry no timestamps, so `--check` compares them byte for
byte. The generator stops with an error if a new Unicode version adds a
SpecialCasing language or condition the C code does not evaluate yet.
