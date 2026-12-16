//
//  UnicodeCaseMapping.swift
//
//  Full Unicode case mapping in plain Swift, with no Foundation: ICU's
//  ucase_toFullUpper()/ucase_toFullLower() for the root locale plus the
//  Lithuanian, Turkish and Azeri tailorings, from the tables in
//  UnicodeCaseData.swift. Nothing here depends on SQLite.
//
//  Context conditions (Unicode 17, section 3.13, table 3-17) are evaluated
//  the way ICU does it: looking back is tracked as state while walking the
//  input forward; looking ahead scans the remaining input, and only happens
//  for the handful of code points that carry conditional rules.
//
//  ICU also tailors two languages in its code (ucase.cpp, ICU 76.1) rather
//  than through SpecialCasing.txt, so the generated tables cannot carry them.
//  A new ICU or Unicode version needs that code re-checked by hand:
//  - Eastern Armenian ("hy", "hye", but not Western "hyw"): U+0587 ARMENIAN
//    SMALL LIGATURE ECH YIWN uppercases to U+0535 U+054E (ԵՎ) instead of
//    U+0535 U+0552 (ԵՒ); ICU-13416. Implemented in mapInGeneral().
//  - Greek ("el"): uppercasing removes accents, algorithmically. Not
//    implemented: "el" maps like the root locale.
//
//  For speed:
//  - The mapper is generic over the text encoding and the direction, so each
//    of the four combinations is compiled on its own with no per-character
//    branching on either.
//  - Runs of ASCII are mapped 8 bytes (or 4 UTF-16 units) at a time inside a
//    UInt64.
//  - Well-formed 2- and 3-byte UTF-8 sequences are mapped without the general
//    decoder.
//  - Tables are read through raw pointers, without bounds checks.
//

#if EnableUnicodeSwiftReplacement

// MARK: - Language

extension CaseLanguage {
    /// The language a locale identifier ("tr_TR", "lt", "az-Latn") selects for case mapping,
    /// the way ICU's ucase_getCaseLocale() reads it: only the language subtag counts, in any
    /// letter case. `Unit` is UInt8 for UTF-8 and UInt16 for UTF-16; a NUL ends the identifier.
    /// No identifier, an empty one and an unknown one give `.root`.
    init<Unit: FixedWidthInteger & UnsignedInteger>(locale: UnsafeRawPointer?, byteCount: Int, unit: Unit.Type) {
        self = .root
        guard let locale = locale else {
            return
        }
        // The language subtag, lowercased, one character per byte: "tr" is 0x7472.
        var key: UInt32 = 0
        var offset = 0
        while offset + MemoryLayout<Unit>.size <= byteCount {
            let c = UInt32(truncatingIfNeeded: locale.loadUnaligned(fromByteOffset: offset, as: Unit.self))
            if c == 0 || c == 0x5F || c == 0x2D { // NUL, "_", "-"
                break
            }
            // A fourth character, or one past ASCII, makes a language with no tailoring.
            guard key < 0x10000, c < 0x80 else {
                return
            }
            key = key &<< 8 | (c &- 0x41 < 26 ? c | 0x20 : c)
            offset += MemoryLayout<Unit>.size
        }
        switch key {
        case 0x7472, 0x74_7572: // "tr", "tur"
            self = .tr
        case 0x617A, 0x61_7A65: // "az", "aze"
            self = .az
        case 0x6C74, 0x6C_6974: // "lt", "lit"
            self = .lt
        case 0x6879, 0x68_7965: // "hy", "hye"; not Western Armenian "hyw"
            self = .hy
        default:
            break
        }
    }
}

// MARK: - Direction

protocol CaseDirection {
    static func delta(of record: CaseRecord) -> Int32
    /// Offset and length of the rule's mapping in `CaseTables.ruleMappings`.
    static func mapping(of rule: SpecialCasingRule) -> (start: Int, count: Int)
    /// The ASCII letters that change.
    static var asciiFirst: UInt64 { get }
    static var asciiLast: UInt64 { get }
}

enum Uppercase: CaseDirection {
    @inline(__always) static func delta(of record: CaseRecord) -> Int32 { record.upper }
    @inline(__always) static func mapping(of rule: SpecialCasingRule) -> (start: Int, count: Int) {
        (Int(rule.mappingStart) + Int(rule.lowerCount), Int(rule.upperCount))
    }
    static var asciiFirst: UInt64 { 0x61 } // "a"
    static var asciiLast: UInt64 { 0x7A } // "z"
}

enum Lowercase: CaseDirection {
    @inline(__always) static func delta(of record: CaseRecord) -> Int32 { record.lower }
    @inline(__always) static func mapping(of rule: SpecialCasingRule) -> (start: Int, count: Int) {
        (Int(rule.mappingStart), Int(rule.lowerCount))
    }
    static var asciiFirst: UInt64 { 0x41 } // "A"
    static var asciiLast: UInt64 { 0x5A } // "Z"
}

// MARK: - Context

/// The look-behind of the SpecialCasing context conditions, kept up to date while walking forward.
struct CaseContext {
    /// Final_Sigma "before": the last code point that is not Case_Ignorable is Cased.
    var precededByCased = false
    /// The last code point with combining class 0 or 230, or Soft_Dotted; past U+10FFFF, whose
    /// record has none of the properties the conditions ask for, until there is one.
    var lastBase: UInt32 = 0x110000

    @inline(__always)
    mutating func update(_ c: UInt32, flags: UInt32) {
        if flags & CaseFlags.caseIgnorable == 0 {
            precededByCased = flags & CaseFlags.cased != 0
        }
        if flags & (CaseFlags.ccc0 | CaseFlags.cccAbove | CaseFlags.softDotted) != 0 {
            lastBase = c
        }
    }

    /// Updates for `units` ASCII code units at `block`, all of them combining class 0.
    @inline(__always)
    mutating func update<Unit: FixedWidthInteger>(asciiBlock block: UnsafeRawPointer, units: Int, _: Unit.Type, tables: CaseTables) {
        var index = units
        lastBase = UInt32(truncatingIfNeeded: block.loadUnaligned(fromByteOffset: (index - 1) * MemoryLayout<Unit>.size, as: Unit.self))
        while index > 0 {
            index -= 1
            let c = UInt32(truncatingIfNeeded: block.loadUnaligned(fromByteOffset: index * MemoryLayout<Unit>.size, as: Unit.self))
            let flags = tables.record(c).flags
            if flags & CaseFlags.caseIgnorable == 0 {
                precededByCased = flags & CaseFlags.cased != 0
                return
            }
        }
    }
}

// MARK: - Mapping

enum UnicodeCaseMapping {
    /// Bytes one code point can map to: 3 code points of up to 4 bytes.
    private static let maxExpansion = 12

    /// Full case mapping of `byteCount` bytes of text at `input` into `output`, appending.
    /// UTF-16 input is cut to whole units. Returns false if the output could not grow.
    static func map<Encoding: CaseEncoding, Direction: CaseDirection>(
        _ input: UnsafeRawPointer,
        byteCount: Int,
        language: CaseLanguage,
        into output: inout CaseOutput,
        _: Encoding.Type,
        _: Direction.Type
    ) -> Bool {
        let tables = CaseTables.shared
        var position = input
        let end = input + (byteCount & ~(Encoding.unitSize - 1))
        var context = CaseContext()

        // reserve() adds 1/8 on top: room for mild expansion without growing again.
        guard output.reserve(byteCount + maxExpansion) else {
            return false
        }
        var cursor = output.base + output.count
        var limit = output.base + (output.capacity - maxExpansion)

        while position < end {
            if cursor > limit {
                output.count = cursor - output.base
                guard output.reserve(maxExpansion) else {
                    return false
                }
                cursor = output.base + output.count
                limit = output.base + (output.capacity - maxExpansion)
            }
            if Encoding.mapSimply(&position,
                                  end: end,
                                  to: &cursor,
                                  language: language,
                                  context: &context,
                                  tables: tables,
                                  Direction.self) {
                continue
            }
            mapInGeneral(&position,
                         end: end,
                         to: &cursor,
                         language: language,
                         context: &context,
                         tables: tables,
                         Encoding.self,
                         Direction.self)
        }
        output.count = cursor - output.base
        return true
    }

    /// Maps one code point through its SpecialCasing rules, or its simple mapping when none applies.
    @inline(never)
    private static func mapInGeneral<Encoding: CaseEncoding, Direction: CaseDirection>(
        _ position: inout UnsafeRawPointer,
        end: UnsafeRawPointer,
        to output: inout UnsafeMutableRawPointer,
        language: CaseLanguage,
        context: inout CaseContext,
        tables: CaseTables,
        _: Encoding.Type,
        _: Direction.Type
    ) {
        let c = Encoding.decode(&position, end: end)
        let record = tables.record(c)
        defer {
            context.update(c, flags: record.flags)
        }

        if record.flags & CaseFlags.special != 0 {
            // ICU's Eastern Armenian rule, which is in its code, not in SpecialCasing.txt
            // (ucase_toFullUpper() in ucase.cpp; see the header).
            if c == 0x0587 && language == .hy && Direction.self == Uppercase.self {
                Encoding.encode(0x0535, to: &output) // Ե
                Encoding.encode(0x054E, to: &output) // Վ
                return
            }
            var index = tables.firstRule(for: c)
            while index < tables.rules.count && tables.rules[index].codepoint == c {
                let rule = tables.rules[index]
                index += 1
                guard rule.language == 0 || rule.language == language.rawValue,
                      conditionHolds(rule.condition, context: context, rest: position, end: end, tables: tables, Encoding.self) else {
                    continue
                }
                let mapping = Direction.mapping(of: rule)
                for offset in 0..<mapping.count {
                    Encoding.encode(tables.ruleMappings[mapping.start + offset], to: &output)
                }
                return
            }
        }
        Encoding.encode(UInt32(bitPattern: Int32(bitPattern: c) &+ Direction.delta(of: record)), to: &output)
    }

    /// Context conditions (Unicode 17, section 3.13, table 3-17), evaluated the way ICU does:
    /// looking back through `context`, looking ahead by reading the rest of the input.
    private static func conditionHolds<Encoding: CaseEncoding>(
        _ condition: UInt8,
        context: CaseContext,
        rest: UnsafeRawPointer,
        end: UnsafeRawPointer,
        tables: CaseTables,
        _: Encoding.Type
    ) -> Bool {
        switch condition {
        case 0:
            return true
        case CaseCondition.finalSigma:
            // Not followed by (Case_Ignorable)* Cased.
            return context.precededByCased && !lookAhead(rest, end: end, tables: tables, Encoding.self) { _, flags in
                flags & CaseFlags.caseIgnorable != 0 ? nil : flags & CaseFlags.cased != 0
            }
        case CaseCondition.afterSoftDotted:
            return tables.record(context.lastBase).flags & CaseFlags.softDotted != 0
        case CaseCondition.moreAbove:
            // Followed by combining class 230 with no combining class 0 in between.
            return lookAhead(rest, end: end, tables: tables, Encoding.self) { _, flags in
                flags & CaseFlags.cccAbove != 0 ? true : flags & (CaseFlags.ccc0 | CaseFlags.softDotted) != 0 ? false : nil
            }
        case CaseCondition.beforeDot:
            return followedByDotAbove(rest, end: end, tables: tables, Encoding.self)
        case CaseCondition.notBeforeDot:
            return !followedByDotAbove(rest, end: end, tables: tables, Encoding.self)
        case CaseCondition.afterI:
            return context.lastBase == 0x49 // "I"
        default:
            return false
        }
    }

    /// Followed by U+0307 with no combining class 0 or 230 in between.
    private static func followedByDotAbove<Encoding: CaseEncoding>(
        _ rest: UnsafeRawPointer,
        end: UnsafeRawPointer,
        tables: CaseTables,
        _: Encoding.Type
    ) -> Bool {
        return lookAhead(rest, end: end, tables: tables, Encoding.self) { c, flags in
            c == 0x0307 ? true : flags & (CaseFlags.ccc0 | CaseFlags.cccAbove | CaseFlags.softDotted) != 0 ? false : nil
        }
    }

    /// The first answer `decide` gives for the code points from `rest` on; false if it gives none.
    @inline(__always)
    private static func lookAhead<Encoding: CaseEncoding>(
        _ rest: UnsafeRawPointer,
        end: UnsafeRawPointer,
        tables: CaseTables,
        _: Encoding.Type,
        _ decide: (UInt32, UInt32) -> Bool?
    ) -> Bool {
        var position = rest
        while position < end {
            let c = Encoding.decode(&position, end: end)
            if let answer = decide(c, tables.record(c).flags) {
                return answer
            }
        }
        return false
    }
}

#endif
