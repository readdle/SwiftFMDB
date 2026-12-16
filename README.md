# SwiftFMDB

SwiftFMDB is pure swift version of FMDB.

## Unicode configuration

SwiftFMDB uses Swift Package traits for Unicode behavior. The default
`EnableUnicodeSwiftReplacement` trait enables SwiftFMDB's pure Swift Unicode
`upper` / `lower` / `like` replacement, with no Foundation:

```
.package(url: "git@github.com:readdle/SwiftFMDB.git", branch: "main")
```

It works from Swift tables generated out of the Unicode Character Database
(see below) and follows SQLite's ICU extension, including the SpecialCasing
context rules ICU applies (Final_Sigma, and the Turkish, Azeri and Lithuanian
tailorings), so it can stand in for ICU. Differences from ICU:

- A missing or NULL locale gives the root mapping; ICU uses the process's
  default locale.
- ICU's Greek uppercasing for the `el` locale (accent removal) is not
  implemented; `el` maps like the root locale.
- The tables follow the pinned Unicode version, which may be newer or older
  than the ICU a build would otherwise use.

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

## Benchmarks

Unicode benchmark bodies are disabled in the default test suite. Run them
explicitly with the benchmark flag in Release configuration; comparing
against the SQLite ICU baseline from a Debug build is not fair because
compiler optimizations materially affect the timings:

```
swift test -c release -Xswiftc -DSWIFTFMDB_ENABLE_SQLITE_BENCHMARKS -Xswiftc -enable-testing --filter SQLiteBenchmark
```

Add `--disable-default-traits --traits EnableSQLiteICU` to benchmark ICU, or
`--disable-default-traits` alone for SQLite's built-in, ASCII-only functions.
`SWIFTFMDB_BENCHMARK_PASSES` sets the number of measured passes per query
(6 by default).

`scripts/run_benchmarks.sh` runs every configuration one after another and
keeps a log per configuration:

```
scripts/run_benchmarks.sh benchmark-results builtin swift icu
scripts/benchmark_report.py benchmark-results "SwiftFMDB Unicode benchmarks" > report.md
```

The Benchmark workflow does the same on macOS and Linux when started by hand
from the Actions tab. Each platform publishes its own report, on the run's
summary page and as the `benchmark-report-macos` and `benchmark-report-linux`
artifacts. Compare timings within one platform only: each platform runs on
different hardware. Windows is a stub until there is a compatible runner; the
workflow explains why iOS and Android are left out.

## Unicode tables

`Sources/FMUnicode/UnicodeCaseData.swift` holds the case mappings, case folding
and the properties the SpecialCasing context rules need, generated from the
Unicode Character Database for one pinned Unicode version: `UnicodeData.txt`,
`SpecialCasing.txt`, `CaseFolding.txt`, `DerivedCoreProperties.txt` and
`PropList.txt`.

The two-stage index into those records is mostly long runs of the same value,
so the generator stores it run-length encoded and checks that it decodes back
exactly; it is expanded once, at first use. The tables take about 12 KB in the
binary instead of 37 KB.

LIKE uses the simple (1:1) folding from `CaseFolding.txt` (status C + S),
which is what ICU's `u_foldCase()` does with default flags, so LIKE matches
SQLite's ICU extension.

```
python scripts/generate_unicode_tables.py                          # download pinned version and regenerate
python scripts/generate_unicode_tables.py --unicode-version 17.0.0 # pick a version
python scripts/generate_unicode_tables.py --ucd-dir path/to/ucd    # offline
python scripts/generate_unicode_tables.py --check                  # CI: fail if out of date
```

The generated file carries no timestamp, so `--check` compares it byte for
byte. The generator stops with an error if a new Unicode version adds a
SpecialCasing language or condition the Swift code does not evaluate yet.

ICU also tailors some languages in its code (`ucase.cpp`) rather than in the
Unicode Character Database, so no table can pick them up: Eastern Armenian
(`hy`), implemented by hand in `UnicodeCaseMapping.swift`, and Greek (`el`),
not implemented. When moving to a new Unicode or ICU version, re-check
`ucase.cpp` for such rules as well as regenerating the tables.
