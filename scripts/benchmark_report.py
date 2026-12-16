#!/usr/bin/env python3
"""Prints a Markdown report from one scripts/run_benchmarks.sh output folder.

Usage: scripts/benchmark_report.py RESULTS_DIR TITLE

The report is one table: a row per benchmark query, a column per
configuration that has a log, and in each cell the median time and its ratio
to SQLite's built-in functions. Failures are in the job output, not here.
"""

import re
import sys
from pathlib import Path

CONFIGURATIONS = {
    "builtin": "SQLite built-in",
    "c": "C (default)",
    "native": "Native Swift",
    "swift": "Foundation Swift",
    "icu": "ICU",
}

# Matches the summary lines of Tests/SwiftFMDBTests/SQLiteBenchmark.swift, for example:
# Unicode case performance summary [SwiftFMDB C replacement] [UTF-16 database]
#   [UPPER/LOWER one-argument]: rows=500000, functionCalls=1000000, passes=6,
#   minSeconds=0.1, medianSeconds=0.1, averageSeconds=0.1, maxSeconds=0.1
SUMMARY = re.compile(r"performance summary \[[^\]]*\] (.*?): .*passes=(\d+), .*medianSeconds=([\d.]+)")


def read_medians(log):
    """Returns {query: median seconds} and the number of passes."""
    medians, passes = {}, None
    for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
        match = SUMMARY.search(line)
        if match:
            labels = re.findall(r"\[([^\]]*)\]", match.group(1))
            query = labels[-1]
            if len(labels) > 1:  # Case queries run on a UTF-8 and on a UTF-16 database
                query += " (" + re.search(r"UTF-\d+", labels[0]).group(0) + ")"
            medians[query] = float(match.group(3))
            passes = match.group(2)
    return medians, passes


def main():
    if len(sys.argv) != 3:
        sys.exit("usage: benchmark_report.py RESULTS_DIR TITLE")
    folder, title = Path(sys.argv[1]), sys.argv[2]

    lines = ["# " + title, ""]
    environment = folder / "environment.txt"
    if environment.exists():
        lines += ["- " + line for line in environment.read_text(encoding="utf-8").splitlines() if line] + [""]

    columns, passes = {}, None
    for key in CONFIGURATIONS:
        log = folder / (key + ".log")
        if log.exists():
            columns[key], log_passes = read_medians(log)
            passes = log_passes or passes

    if not columns:
        lines.append("No benchmark results.")
    else:
        # Queries in the order the test prints them; the configuration with
        # the most queries comes first, as the built-in one has no locale queries.
        queries = []
        for medians in sorted(columns.values(), key=len, reverse=True):
            queries += [query for query in medians if query not in queries]
        baseline = columns.get("builtin", {})

        lines.append("| Query | " + " | ".join(CONFIGURATIONS[key] for key in columns) + " |")
        lines.append("|---|" + "---:|" * len(columns))
        for query in queries:
            cells = []
            for key, medians in columns.items():
                if query not in medians:
                    cells.append("—")
                    continue
                cell = "{:.1f} ms".format(medians[query] * 1000)
                if key != "builtin" and query in baseline:
                    cell += " · {:.2f}×".format(medians[query] / baseline[query])
                cells.append(cell)
            lines.append("| {} | {} |".format(query, " | ".join(cells)))
        lines += ["", "Median of {} passes. Ratios are against SQLite's built-in functions, which fold "
                      "ASCII only and have no locale argument.".format(passes)]

    sys.stdout.reconfigure(encoding="utf-8")  # The report contains · × and —
    print("\n".join(lines))


if __name__ == "__main__":
    main()
