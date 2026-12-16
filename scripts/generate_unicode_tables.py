#!/usr/bin/env python3
"""
generate_unicode_tables.py

Builds SwiftFMDB's Unicode tables from the Unicode Character Database (UCD):

    Sources/FMUnicode/UnicodeCaseData.swift   case mapping, folding and context
                                              properties for the Swift
                                              implementation (EnableUnicodeSwiftReplacement)

ICU builds its own case data from these same files, so generating from them
(instead of vendoring ICU4C sources) keeps the result in line with ICU's
root-locale behavior without depending on ICU internals.

Files read from https://www.unicode.org/Public/<version>/ucd/:

    UnicodeData.txt            simple upper/lower mappings, combining class
    SpecialCasing.txt          full (1:N) and language/context-specific mappings
    CaseFolding.txt            simple case folding (status C + S), as ICU's
                               u_foldCase() with default flags; used by LIKE
    DerivedCoreProperties.txt  Cased, Case_Ignorable (Final_Sigma context)
    PropList.txt               Soft_Dotted (Lithuanian context)

The Unicode version is pinned (see UNICODE_VERSION) so regeneration is
reproducible; bump it deliberately. The generator fails loudly if a new
Unicode version introduces a SpecialCasing language or condition
UnicodeCaseMapping.swift does not know how to evaluate.

Usage (from the repository root):
    # Download the pinned UCD version and regenerate the tables.
    python scripts/generate_unicode_tables.py

    # Use a different Unicode version.
    python scripts/generate_unicode_tables.py --unicode-version 17.0.0

    # Use already-downloaded UCD files (offline).
    python scripts/generate_unicode_tables.py --ucd-dir path/to/ucd

    # Verify the committed tables are up to date (for CI); exits 1 on drift.
    python scripts/generate_unicode_tables.py --check

The generated file contains no timestamp, so --check compares bytes.
"""

from __future__ import annotations

import argparse
import os
import sys
import urllib.request

UNICODE_VERSION = "17.0.0"
UCD_URL = "https://www.unicode.org/Public/{version}/ucd/{name}"
UCD_FILES = (
    "UnicodeData.txt",
    "SpecialCasing.txt",
    "CaseFolding.txt",
    "DerivedCoreProperties.txt",
    "PropList.txt",
)

DEFAULT_OUT = os.path.join("Sources", "FMUnicode", "UnicodeCaseData.swift")

MAX_CODEPOINT = 0x10FFFF
BLOCK_SHIFT = 7
BLOCK_SIZE = 1 << BLOCK_SHIFT

# Record flags, written out as CaseFlags.
FLAG_CASED = 0x01
FLAG_CASE_IGNORABLE = 0x02
FLAG_SOFT_DOTTED = 0x04
FLAG_CCC_0 = 0x08
FLAG_CCC_ABOVE = 0x10
FLAG_SPECIAL = 0x20

# SpecialCasing languages and conditions UnicodeCaseMapping.swift evaluates. Anything
# else in a future SpecialCasing.txt aborts generation on purpose.
LANGUAGES = {"lt": 1, "tr": 2, "az": 3}

# Languages ICU tailors in code (ucase.cpp) rather than through SpecialCasing.txt,
# implemented by hand in UnicodeCaseMapping.swift. Re-check ucase.cpp when moving
# to a new ICU or Unicode version: these rules are not in the UCD.
ICU_CODE_LANGUAGES = {"hy": 4}
CONDITIONS = {
    "Final_Sigma": 1,
    "After_Soft_Dotted": 2,
    "More_Above": 3,
    "Before_Dot": 4,
    "Not_Before_Dot": 5,
    "After_I": 6,
}
# Longest SpecialCasing mapping, in code points. UnicodeCaseMapping.swift
# reserves maxExpansion = 12 bytes per input code point: 3 code points of up
# to 4 bytes each.
MAX_SPECIAL_LENGTH = 3


class UCD:
    def __init__(self, texts: dict[str, str]):
        self.texts = texts

    def lines(self, name: str):
        for raw in self.texts[name].splitlines():
            line = raw.split("#", 1)[0].strip()
            if line:
                yield [field.strip() for field in line.split(";")]

    def header(self, name: str) -> str | None:
        """The versioned file name from the file's first comment line, if any.

        UnicodeData.txt has no header comment, so it returns None there."""
        first = self.texts[name].splitlines()[0]
        if not first.startswith("#"):
            return None
        return first.lstrip("#").strip()


def load_ucd(version: str, ucd_dir: str | None) -> UCD:
    texts = {}
    for name in UCD_FILES:
        if ucd_dir:
            with open(os.path.join(ucd_dir, name), encoding="utf-8") as handle:
                texts[name] = handle.read()
        else:
            url = UCD_URL.format(version=version, name=name)
            print(f"Downloading {url}", file=sys.stderr)
            with urllib.request.urlopen(url) as response:
                texts[name] = response.read().decode("utf-8")
    return UCD(texts)


def parse_range(field: str) -> range:
    if ".." in field:
        low, high = field.split("..")
        return range(int(low, 16), int(high, 16) + 1)
    value = int(field, 16)
    return range(value, value + 1)


def parse_codepoints(field: str) -> list[int]:
    return [int(part, 16) for part in field.split()]


class CaseData:
    """Per-code-point case records in a two-stage table, plus SpecialCasing rules.

    stage1[cp >> BLOCK_SHIFT] picks a block; blocks[block][cp & (BLOCK_SIZE - 1)]
    indexes records, each (upper delta, lower delta, fold delta, flags)."""

    def __init__(self, records, stage1, blocks, specials):
        self.records = records
        self.stage1 = stage1
        self.blocks = blocks
        self.specials = specials


def build_case_data(ucd: UCD) -> CaseData:
    size = MAX_CODEPOINT + 1
    upper = [0] * size
    lower = [0] * size
    fold = [0] * size
    flags = [FLAG_CCC_0] * size

    for fields in ucd.lines("UnicodeData.txt"):
        cp = int(fields[0], 16)
        ccc = int(fields[3])
        if ccc != 0:
            flags[cp] &= ~FLAG_CCC_0
        if ccc == 230:
            flags[cp] |= FLAG_CCC_ABOVE
        if fields[12]:
            upper[cp] = int(fields[12], 16) - cp
        if fields[13]:
            lower[cp] = int(fields[13], 16) - cp

    for fields in ucd.lines("CaseFolding.txt"):
        if fields[1] in ("C", "S"):
            cp = int(fields[0], 16)
            fold[cp] = int(fields[2], 16) - cp

    for fields in ucd.lines("DerivedCoreProperties.txt"):
        if fields[1] == "Cased":
            for cp in parse_range(fields[0]):
                flags[cp] |= FLAG_CASED
        elif fields[1] == "Case_Ignorable":
            for cp in parse_range(fields[0]):
                flags[cp] |= FLAG_CASE_IGNORABLE

    for fields in ucd.lines("PropList.txt"):
        if fields[1] == "Soft_Dotted":
            for cp in parse_range(fields[0]):
                flags[cp] |= FLAG_SOFT_DOTTED

    specials = []
    for fields in ucd.lines("SpecialCasing.txt"):
        cp = int(fields[0], 16)
        lower_map = parse_codepoints(fields[1])
        upper_map = parse_codepoints(fields[3])
        condition_tokens = fields[4].split() if len(fields) > 4 else []
        language = 0
        condition = 0
        for token in condition_tokens:
            if token in LANGUAGES and language == 0:
                language = LANGUAGES[token]
            elif token in CONDITIONS and condition == 0:
                condition = CONDITIONS[token]
            else:
                raise SystemExit(
                    f"SpecialCasing.txt: unsupported condition {fields[4]!r} for U+{cp:04X}; "
                    "teach UnicodeCaseMapping.swift about it before bumping the Unicode version."
                )
        for mapping in (lower_map, upper_map):
            if len(mapping) > MAX_SPECIAL_LENGTH:
                raise SystemExit(
                    f"SpecialCasing.txt: mapping for U+{cp:04X} longer than {MAX_SPECIAL_LENGTH} code points; "
                    "raise maxExpansion in UnicodeCaseMapping.swift and MAX_SPECIAL_LENGTH here first."
                )
        specials.append((cp, language, condition, lower_map, upper_map))
        flags[cp] |= FLAG_SPECIAL

    # Language-specific rules first, then language-independent ones, so the
    # first applicable rule for a code point wins (SpecialCasing semantics).
    specials.sort(key=lambda entry: (entry[0], entry[1] == 0, entry[2] == 0))

    # Deduplicate per-code-point records, then 128-code-point blocks.
    record_index: dict[tuple[int, int, int, int], int] = {}
    records: list[tuple[int, int, int, int]] = []
    default_record = (0, 0, 0, FLAG_CCC_0)
    record_index[default_record] = 0
    records.append(default_record)

    block_index: dict[tuple[int, ...], int] = {}
    blocks: list[tuple[int, ...]] = []
    stage1 = []
    for block_start in range(0, size, BLOCK_SIZE):
        block = []
        for cp in range(block_start, block_start + BLOCK_SIZE):
            record = (upper[cp], lower[cp], fold[cp], flags[cp])
            index = record_index.get(record)
            if index is None:
                index = len(records)
                record_index[record] = index
                records.append(record)
            block.append(index)
        block_key = tuple(block)
        index = block_index.get(block_key)
        if index is None:
            index = len(blocks)
            block_index[block_key] = index
            blocks.append(block_key)
        stage1.append(index)

    return CaseData(records, stage1, blocks, specials)


RUN_MARKER = 0xFF


def encode_runs(values: list[int]) -> list[int]:
    """Run-length encoding, as CaseTables.expandRuns() in UnicodeCaseTables.swift reads it:
    RUN_MARKER, count, value stands for `count` copies of `value`; any other byte stands for
    itself. Runs shorter than 3 stay plain, unless the value is RUN_MARKER itself."""
    runs = []
    start = 0
    while start < len(values):
        end = start
        while end < len(values) and values[end] == values[start] and end - start < 255:
            end += 1
        if end - start >= 3 or values[start] == RUN_MARKER:
            runs += [RUN_MARKER, end - start, values[start]]
        else:
            runs += values[start:end]
        start = end
    return runs


def decode_runs(runs: list[int]) -> list[int]:
    values = []
    index = 0
    while index < len(runs):
        if runs[index] == RUN_MARKER:
            values += [runs[index + 2]] * runs[index + 1]
            index += 3
        else:
            values.append(runs[index])
            index += 1
    return values


def checksum(values: list[int]) -> int:
    """64-bit FNV-1a of the bytes, as CaseTables.checksum() in UnicodeCaseTables.swift computes
    it, so Swift can check its expansion against the tables generated here."""
    hash = 0xCBF29CE484222325
    for value in values:
        hash = ((hash ^ value) * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return hash


def build_swift_tables(ucd: UCD, version: str, data: CaseData) -> str:
    """UnicodeCaseData.swift: the records, the two-stage table and the SpecialCasing rules."""
    if len(data.records) > 0x100 or len(data.blocks) > 0x100:
        raise SystemExit("case tables outgrew UInt8 indices; widen stage1/stage2 in build_swift_tables")

    # The two index tables are mostly runs of the same value: run-length encoded, they take
    # about 5 KB instead of 30 KB, and CaseTables expands them once, at first use.
    stage1 = list(data.stage1)
    stage2 = [index for block in data.blocks for index in block]
    stage1_runs = encode_runs(stage1)
    stage2_runs = encode_runs(stage2)
    if decode_runs(stage1_runs) != stage1 or decode_runs(stage2_runs) != stage2:
        raise SystemExit("run-length encoding does not round-trip")

    mappings = []
    rules = []
    for cp, language, condition, lower_map, upper_map in data.specials:
        rules.append((cp, language, condition, len(mappings), len(lower_map), len(upper_map)))
        mappings += lower_map + upper_map

    def numbers(values, per_line=16, width=None):
        lines = []
        for start in range(0, len(values), per_line):
            chunk = values[start:start + per_line]
            text = ", ".join(f"0x{value:0{width}X}" if width else str(value) for value in chunk)
            lines.append(f"        {text},")
        return lines

    out = [
        "//",
        "//  UnicodeCaseData.swift",
        "//",
        "//  GENERATED FILE \u2014 DO NOT EDIT BY HAND.",
        "//  Generated by scripts/generate_unicode_tables.py",
        f"//  Unicode version: {version}",
    ]
    for name in UCD_FILES:
        header = ucd.header(name)
        if header:
            out.append(f"//  {name}: {header}")
    out += [
        "//",
        "",
        "#if EnableUnicodeSwiftReplacement",
        "",
        "/// Simple case mapping deltas and properties of one code point.",
        "struct CaseRecord {",
        "    /// Simple uppercase delta.",
        "    let upper: Int32",
        "    /// Simple lowercase delta.",
        "    let lower: Int32",
        "    /// Simple case-folding delta (CaseFolding.txt C + S).",
        "    let fold: Int32",
        "    /// `CaseFlags`.",
        "    let flags: UInt32",
        "",
        "    init(_ upper: Int32, _ lower: Int32, _ fold: Int32, _ flags: UInt32) {",
        "        self.upper = upper",
        "        self.lower = lower",
        "        self.fold = fold",
        "        self.flags = flags",
        "    }",
        "}",
        "",
        "enum CaseFlags {",
        f"    static let cased: UInt32 = 0x{FLAG_CASED:02X}",
        f"    static let caseIgnorable: UInt32 = 0x{FLAG_CASE_IGNORABLE:02X}",
        f"    static let softDotted: UInt32 = 0x{FLAG_SOFT_DOTTED:02X}",
        "    /// Canonical combining class 0.",
        f"    static let ccc0: UInt32 = 0x{FLAG_CCC_0:02X}",
        "    /// Canonical combining class 230.",
        f"    static let cccAbove: UInt32 = 0x{FLAG_CCC_ABOVE:02X}",
        "    /// Has SpecialCasing.txt rules.",
        f"    static let special: UInt32 = 0x{FLAG_SPECIAL:02X}",
        "}",
        "",
        "/// Languages with tailored case mapping; 0 in a rule means any language.",
        "enum CaseLanguage: UInt8 {",
        "    case root = 0",
    ]
    for name, value in LANGUAGES.items():
        out.append(f"    case {name} = {value}")
    for name, value in ICU_CODE_LANGUAGES.items():
        out.append("    /// Tailored in ICU's code, not in SpecialCasing.txt: see UnicodeCaseMapping.swift.")
        out.append(f"    case {name} = {value}")
    out += [
        "}",
        "",
        "/// SpecialCasing.txt conditions; 0 means none.",
        "enum CaseCondition {",
    ]
    for name, value in CONDITIONS.items():
        swift_name = name[0].lower() + name[1:].replace("_", "")
        out.append(f"    static let {swift_name}: UInt8 = {value}")
    out += [
        "}",
        "",
        "/// One SpecialCasing.txt rule. Its lowercase mapping is `lowerCount` code points of",
        "/// `UnicodeCaseData.ruleMappings` from `mappingStart`, its uppercase mapping the",
        "/// `upperCount` that follow.",
        "struct SpecialCasingRule {",
        "    let codepoint: UInt32",
        "    let language: UInt8",
        "    let condition: UInt8",
        "    let lowerCount: UInt8",
        "    let upperCount: UInt8",
        "    let mappingStart: UInt16",
        "",
        "    init(_ codepoint: UInt32, _ language: UInt8, _ condition: UInt8, _ mappingStart: UInt16, _ lowerCount: UInt8, _ upperCount: UInt8) {",
        "        self.codepoint = codepoint",
        "        self.language = language",
        "        self.condition = condition",
        "        self.mappingStart = mappingStart",
        "        self.lowerCount = lowerCount",
        "        self.upperCount = upperCount",
        "    }",
        "}",
        "",
        "enum UnicodeCaseData {",
        f"    static let blockShift: UInt32 = {BLOCK_SHIFT}",
        f"    static let blockMask: UInt32 = {BLOCK_SIZE - 1}",
        "",
        f"    /// {len(data.records)} distinct records.",
        "    static let records: [CaseRecord] = [",
    ]
    for record in data.records:
        out.append(f"        CaseRecord({record[0]}, {record[1]}, {record[2]}, 0x{record[3]:02X}),")
    out += [
        "    ]",
        "",
        "    /// Code point >> blockShift -> block, run-length encoded (CaseTables.expandRuns()).",
        f"    static let stage1Count = {len(stage1)}",
        f"    static let stage1Checksum: UInt64 = 0x{checksum(stage1):016X}",
        "    static let stage1Runs: [UInt8] = [",
    ]
    out += numbers(stage1_runs, width=2)
    out += [
        "    ]",
        "",
        f"    /// {len(data.blocks)} distinct blocks of {BLOCK_SIZE} record indices, run-length encoded.",
        f"    static let stage2Count = {len(stage2)}",
        f"    static let stage2Checksum: UInt64 = 0x{checksum(stage2):016X}",
        "    static let stage2Runs: [UInt8] = [",
    ]
    out += numbers(stage2_runs, width=2)
    out += [
        "    ]",
        "",
        f"    /// {len(rules)} SpecialCasing rules, sorted by code point; specific rules first.",
        "    static let rules: [SpecialCasingRule] = [",
    ]
    for cp, language, condition, start, lower_count, upper_count in rules:
        out.append(f"        SpecialCasingRule(0x{cp:04X}, {language}, {condition}, {start}, {lower_count}, {upper_count}),")
    out += [
        "    ]",
        "",
        "    /// The rules' mappings, lowercase then uppercase for each rule.",
        "    static let ruleMappings: [UInt32] = [",
    ]
    out += numbers(mappings, per_line=8, width=4)
    out += ["    ]", "}", "", "#endif", ""]
    return "\n".join(out)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--output", default=DEFAULT_OUT, help=f"Swift case tables to write (default: {DEFAULT_OUT})")
    parser.add_argument("--unicode-version", default=UNICODE_VERSION, help=f"UCD version to download (default: {UNICODE_VERSION})")
    parser.add_argument("--ucd-dir", help="read UCD files from this directory instead of downloading")
    parser.add_argument("--check", action="store_true", help="fail if the committed tables differ from a fresh generation")
    args = parser.parse_args()

    ucd = load_ucd(args.unicode_version, args.ucd_dir)
    content = build_swift_tables(ucd, args.unicode_version, build_case_data(ucd))

    if args.check:
        try:
            with open(args.output, encoding="utf-8", newline="") as handle:
                current = handle.read()
        except FileNotFoundError:
            current = None
        if current != content:
            print(f"{args.output} is out of date; rerun scripts/generate_unicode_tables.py", file=sys.stderr)
            return 1
        print(f"Unicode tables are up to date (Unicode {args.unicode_version})", file=sys.stderr)
        return 0

    with open(args.output, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(content)
    print(f"Wrote {args.output} (Unicode {args.unicode_version})", file=sys.stderr)
    return 0

if __name__ == "__main__":
    sys.exit(main())
