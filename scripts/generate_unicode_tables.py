#!/usr/bin/env python3
"""
generate_unicode_tables.py

Builds SwiftFMDB's Unicode tables from the Unicode Character Database (UCD):

    Sources/FMUnicodeC/fm_unicode_data.h      case mapping, folding and context
                                              properties for the C implementation
                                              (EnableUnicodeCReplacement)
    Sources/FMUnicodeNative/UnicodeCaseData.swift
                                              the same tables for the native Swift
                                              implementation
                                              (EnableUnicodeNativeSwiftReplacement)
    Sources/FMUnicode/UnicodeFoldTable.swift  simple case folding for the Swift
                                              LIKE matcher (EnableUnicodeSwiftReplacement)

All come from the same pinned UCD version, so the implementations never
drift apart. ICU builds its own case data from these same files, so generating
from them (instead of vendoring ICU4C sources) keeps the result in line with
ICU's root-locale behavior without depending on ICU internals.

Files read from https://www.unicode.org/Public/<version>/ucd/:

    UnicodeData.txt            simple upper/lower mappings, combining class
    SpecialCasing.txt          full (1:N) and language/context-specific mappings
    CaseFolding.txt            simple case folding (status C + S), as ICU's
                               u_foldCase() with default flags; used by LIKE
    DerivedCoreProperties.txt  Cased, Case_Ignorable (Final_Sigma context)
    PropList.txt               Soft_Dotted (Lithuanian context)

The Unicode version is pinned (see UNICODE_VERSION) so regeneration is
reproducible; bump it deliberately. The generator fails loudly if a new
Unicode version introduces a SpecialCasing language or condition the C
code does not know how to evaluate.

Usage (from the repository root):
    # Download the pinned UCD version and regenerate all files.
    python scripts/generate_unicode_tables.py

    # Use a different Unicode version.
    python scripts/generate_unicode_tables.py --unicode-version 17.0.0

    # Use already-downloaded UCD files (offline).
    python scripts/generate_unicode_tables.py --ucd-dir path/to/ucd

    # Verify the committed files are up to date (for CI); exits 1 on drift.
    python scripts/generate_unicode_tables.py --check

The generated files contain no timestamps, so --check compares bytes.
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

DEFAULT_C_OUT = os.path.join("Sources", "FMUnicodeC", "fm_unicode_data.h")
DEFAULT_SWIFT_OUT = os.path.join("Sources", "FMUnicode", "UnicodeFoldTable.swift")
DEFAULT_NATIVE_OUT = os.path.join("Sources", "FMUnicodeNative", "UnicodeCaseData.swift")

MAX_CODEPOINT = 0x10FFFF
BLOCK_SHIFT = 7
BLOCK_SIZE = 1 << BLOCK_SHIFT

# Record flags; must match the FM_FLAG_* uses in fm_unicode_case.c.
FLAG_CASED = 0x01
FLAG_CASE_IGNORABLE = 0x02
FLAG_SOFT_DOTTED = 0x04
FLAG_CCC_0 = 0x08
FLAG_CCC_ABOVE = 0x10
FLAG_SPECIAL = 0x20

# SpecialCasing languages and conditions the C code evaluates. Anything
# else in a future SpecialCasing.txt aborts generation on purpose.
LANGUAGES = {"lt": 1, "tr": 2, "az": 3}
CONDITIONS = {
    "Final_Sigma": 1,
    "After_Soft_Dotted": 2,
    "More_Above": 3,
    "Before_Dot": 4,
    "Not_Before_Dot": 5,
    "After_I": 6,
}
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
                    "teach fm_unicode_case.c about it before bumping the Unicode version."
                )
        for mapping in (lower_map, upper_map):
            if len(mapping) > MAX_SPECIAL_LENGTH:
                raise SystemExit(f"SpecialCasing.txt: mapping for U+{cp:04X} longer than {MAX_SPECIAL_LENGTH}")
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


def build_c(ucd: UCD, version: str, data: CaseData) -> str:
    records, stage1, blocks, specials = data.records, data.stage1, data.blocks, data.specials
    record_type = "uint8_t" if len(records) <= 0xFF else "uint16_t"
    block_type = "uint8_t" if len(blocks) <= 0xFF else "uint16_t"

    out = []
    out.append("/*")
    out.append(" * fm_unicode_data.h")
    out.append(" *")
    out.append(" * GENERATED FILE - DO NOT EDIT BY HAND.")
    out.append(" * Generated by scripts/generate_unicode_tables.py")
    out.append(f" * Unicode version: {version}")
    for name in UCD_FILES:
        header = ucd.header(name)
        if header:
            out.append(f" * {name}: {header}")
    out.append(" */")
    out.append("")
    out.append("#ifndef FM_UNICODE_DATA_H")
    out.append("#define FM_UNICODE_DATA_H")
    out.append("")
    out.append("#include <stdint.h>")
    out.append("")
    out.append(f'#define FM_UNICODE_VERSION "{version}"')
    out.append(f"#define FM_BLOCK_SHIFT {BLOCK_SHIFT}")
    out.append(f"#define FM_BLOCK_MASK {BLOCK_SIZE - 1}")
    out.append("")
    out.append(f"#define FM_FLAG_CASED 0x{FLAG_CASED:02X}")
    out.append(f"#define FM_FLAG_CASE_IGNORABLE 0x{FLAG_CASE_IGNORABLE:02X}")
    out.append(f"#define FM_FLAG_SOFT_DOTTED 0x{FLAG_SOFT_DOTTED:02X}")
    out.append(f"#define FM_FLAG_CCC_0 0x{FLAG_CCC_0:02X}")
    out.append(f"#define FM_FLAG_CCC_ABOVE 0x{FLAG_CCC_ABOVE:02X}")
    out.append(f"#define FM_FLAG_SPECIAL 0x{FLAG_SPECIAL:02X}")
    out.append("")
    for name, value in LANGUAGES.items():
        out.append(f"#define FM_LANG_{name.upper()} {value}")
    out.append("")
    for name, value in CONDITIONS.items():
        out.append(f"#define FM_COND_{name.upper()} {value}")
    out.append("")
    out.append("typedef struct {")
    out.append("    int32_t upper;  /* simple uppercase delta */")
    out.append("    int32_t lower;  /* simple lowercase delta */")
    out.append("    int32_t fold;   /* simple case-folding delta (CaseFolding C+S) */")
    out.append("    uint32_t flags; /* FM_FLAG_* */")
    out.append("} fm_case_record;")
    out.append("")
    out.append("typedef struct {")
    out.append("    uint32_t codepoint;")
    out.append("    uint8_t language;  /* 0 = any, else FM_LANG_* */")
    out.append("    uint8_t condition; /* 0 = none, else FM_COND_* */")
    out.append("    uint8_t lower_length;")
    out.append("    uint8_t upper_length;")
    out.append(f"    uint32_t lower[{MAX_SPECIAL_LENGTH}];")
    out.append(f"    uint32_t upper[{MAX_SPECIAL_LENGTH}];")
    out.append("} fm_special_casing;")
    out.append("")

    out.append(f"/* {len(records)} distinct records */")
    out.append("static const fm_case_record fm_case_records[] = {")
    for record in records:
        out.append(f"    {{ {record[0]}, {record[1]}, {record[2]}, 0x{record[3]:02X} }},")
    out.append("};")
    out.append("")

    out.append(f"/* {len(stage1)} entries: code point >> FM_BLOCK_SHIFT -> block */")
    out.append(f"static const {block_type} fm_case_stage1[] = {{")
    for start in range(0, len(stage1), 16):
        out.append("    " + ", ".join(str(value) for value in stage1[start:start + 16]) + ",")
    out.append("};")
    out.append("")

    out.append(f"/* {len(blocks)} distinct blocks of {BLOCK_SIZE} record indices */")
    out.append(f"static const {record_type} fm_case_stage2[] = {{")
    for block in blocks:
        for start in range(0, BLOCK_SIZE, 16):
            out.append("    " + ", ".join(str(value) for value in block[start:start + 16]) + ",")
    out.append("};")
    out.append("")

    def mapping_literal(mapping: list[int]) -> str:
        padded = mapping + [0] * (MAX_SPECIAL_LENGTH - len(mapping))
        return "{ " + ", ".join(f"0x{value:04X}" for value in padded) + " }"

    out.append(f"/* {len(specials)} SpecialCasing rules, sorted by code point; specific rules first */")
    out.append("static const fm_special_casing fm_special_casings[] = {")
    for cp, language, condition, lower_map, upper_map in specials:
        out.append(
            f"    {{ 0x{cp:04X}, {language}, {condition}, {len(lower_map)}, {len(upper_map)}, "
            f"{mapping_literal(lower_map)}, {mapping_literal(upper_map)} }},"
        )
    out.append("};")
    out.append("")
    out.append("#endif /* FM_UNICODE_DATA_H */")
    out.append("")
    return "\n".join(out)


def build_swift_case(ucd: UCD, version: str, data: CaseData) -> str:
    """UnicodeCaseData.swift: the C tables, for the native Swift implementation."""
    if len(data.records) > 0x100 or len(data.blocks) > 0x100:
        raise SystemExit("case tables outgrew UInt8 indices; widen stage1/stage2 in build_swift_case")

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
        "//  The same tables as Sources/FMUnicodeC/fm_unicode_data.h.",
        "//",
        "",
        "#if EnableUnicodeNativeSwiftReplacement",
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
        f"    /// {len(data.stage1)} entries: code point >> blockShift -> block.",
        "    static let stage1: [UInt8] = [",
    ]
    out += numbers(data.stage1)
    out += [
        "    ]",
        "",
        f"    /// {len(data.blocks)} distinct blocks of {BLOCK_SIZE} record indices.",
        "    static let stage2: [UInt8] = [",
    ]
    for block in data.blocks:
        out += numbers(list(block))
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


def build_swift_fold(ucd: UCD) -> str:
    """UnicodeFoldTable.swift: sorted (source, folded) pairs for CaseFolding C + S.

    ASCII is left out: the Swift matcher folds A-Z inline before searching."""
    pairs = []
    for fields in ucd.lines("CaseFolding.txt"):
        if fields[1] not in ("C", "S"):
            continue
        source = int(fields[0], 16)
        folded = int(fields[2], 16)
        if source != folded and source >= 0x80:
            pairs.append((source, folded))
    pairs.sort()

    label = ucd.header("CaseFolding.txt") or "CaseFolding.txt"
    for raw in ucd.texts["CaseFolding.txt"].splitlines():
        if raw.startswith("# Date:"):
            label += f" (Date: {raw[len('# Date:'):].strip()})"
            break

    out = [
        "//",
        "//  UnicodeFoldTable.swift",
        "//",
        "//  GENERATED FILE \u2014 DO NOT EDIT BY HAND.",
        "//  Generated by scripts/generate_unicode_tables.py",
        f"//  Source: {label}",
        "//",
        "",
        "#if EnableUnicodeSwiftReplacement",
        "",
        "struct UnicodeFoldPair {",
        "    let source: UInt32",
        "    let folded: UInt32",
        "",
        "    init(_ source: UInt32, _ folded: UInt32) {",
        "        self.source = source",
        "        self.folded = folded",
        "    }",
        "}",
        "",
        "let unicodeFoldTable: [UnicodeFoldPair] = [",
    ]
    for start in range(0, len(pairs), 4):
        chunk = pairs[start:start + 4]
        out.append("    " + ", ".join(f".init(0x{source:06X}, 0x{folded:06X})" for source, folded in chunk) + ",")
    out += ["]", "", "#endif", ""]
    return "\n".join(out)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--c-output", default=DEFAULT_C_OUT, help=f"C header to write (default: {DEFAULT_C_OUT})")
    parser.add_argument("--swift-output", default=DEFAULT_SWIFT_OUT, help=f"Swift fold table to write (default: {DEFAULT_SWIFT_OUT})")
    parser.add_argument("--native-output", default=DEFAULT_NATIVE_OUT, help=f"native Swift case tables to write (default: {DEFAULT_NATIVE_OUT})")
    parser.add_argument("--unicode-version", default=UNICODE_VERSION, help=f"UCD version to download (default: {UNICODE_VERSION})")
    parser.add_argument("--ucd-dir", help="read UCD files from this directory instead of downloading")
    parser.add_argument("--check", action="store_true", help="fail if a committed file differs from a fresh generation")
    args = parser.parse_args()

    ucd = load_ucd(args.unicode_version, args.ucd_dir)
    case_data = build_case_data(ucd)
    outputs = {
        args.c_output: build_c(ucd, args.unicode_version, case_data),
        args.swift_output: build_swift_fold(ucd),
        args.native_output: build_swift_case(ucd, args.unicode_version, case_data),
    }

    if args.check:
        stale = []
        for path, content in outputs.items():
            try:
                with open(path, encoding="utf-8", newline="") as handle:
                    current = handle.read()
            except FileNotFoundError:
                current = None
            if current != content:
                stale.append(path)
        for path in stale:
            print(f"{path} is out of date; rerun scripts/generate_unicode_tables.py", file=sys.stderr)
        if stale:
            return 1
        print(f"Unicode tables are up to date (Unicode {args.unicode_version})", file=sys.stderr)
        return 0

    for path, content in outputs.items():
        with open(path, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(content)
        print(f"Wrote {path} (Unicode {args.unicode_version})", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
