#!/usr/bin/env bash
#
# Runs the SQLiteBenchmark suite in Release once per Unicode configuration and
# writes one log per configuration, for scripts/benchmark_report.py.
#
# Usage: scripts/run_benchmarks.sh OUTPUT_DIR CONFIGURATION...
#
# Configurations:
#   builtin  no trait: SQLite's built-in, ASCII-only functions (the baseline)
#   c        EnableUnicodeCReplacement
#   native   EnableUnicodeNativeSwiftReplacement
#   swift    EnableUnicodeSwiftReplacement
#   icu      EnableSQLiteICU
#
# All configurations run one after another on the same machine, so their
# timings are comparable with each other. Timings from different machines
# are not.
#
# SWIFTFMDB_BENCHMARK_PASSES sets the measured passes per query (the test
# defaults to 6).
#
# OUTPUT_DIR gets <configuration>.log with the swift test output of each
# configuration, and environment.txt with the machine and toolchain.
#
# Exits non-zero if any configuration failed, after running all of them.
#
# Written for bash 3.2, which macOS still ships.

set -uo pipefail

if [ $# -lt 2 ]; then
    echo "usage: $0 OUTPUT_DIR CONFIGURATION..." >&2
    exit 2
fi

output_dir=$1
shift
mkdir -p "$output_dir"

{
    echo "runner: ${RUNNER_NAME:-local}"
    echo "os: $(uname -srm)"
    if [ "$(uname -s)" = "Darwin" ]; then
        echo "cpu: $(sysctl -n machdep.cpu.brand_string 2>/dev/null || echo unknown)"
    elif command -v lscpu > /dev/null 2>&1; then
        echo "cpu: $(lscpu | sed -n 's/^Model name: *//p' | head -n 1)"
    fi
    echo "swift: $(swift --version 2>&1 | head -n 1)"
    echo "passes: ${SWIFTFMDB_BENCHMARK_PASSES:-6}"
} > "$output_dir/environment.txt"
cat "$output_dir/environment.txt"

failed=0
for configuration in "$@"; do
    case $configuration in
        builtin) trait_args=(--disable-default-traits) ;;
        c)       trait_args=(--disable-default-traits --traits EnableUnicodeCReplacement) ;;
        native)  trait_args=(--disable-default-traits --traits EnableUnicodeNativeSwiftReplacement) ;;
        swift)   trait_args=(--disable-default-traits --traits EnableUnicodeSwiftReplacement) ;;
        icu)     trait_args=(--disable-default-traits --traits EnableSQLiteICU) ;;
        *)
            echo "unknown configuration: $configuration" >&2
            exit 2
            ;;
    esac

    args=(-c release "${trait_args[@]}"
          -Xswiftc -DSWIFTFMDB_ENABLE_SQLITE_BENCHMARKS -Xswiftc -enable-testing)

    echo "::group::$configuration: build"
    if ! swift build --build-tests "${args[@]}"; then
        echo "::endgroup::"
        echo "::error::$configuration: build failed"
        failed=1
        continue
    fi
    echo "::endgroup::"

    echo "::group::$configuration: benchmark"
    if ! swift test --skip-build "${args[@]}" --filter SQLiteBenchmark 2>&1 | tee "$output_dir/$configuration.log"; then
        echo "::endgroup::"
        echo "::error::$configuration: benchmark tests failed"
        failed=1
        continue
    fi
    echo "::endgroup::"
done

exit $failed
