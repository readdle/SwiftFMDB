//
//  UnicodeCaseTables.swift
//
//  Lookups in the tables of UnicodeCaseData.swift, for the case mapping and
//  for LIKE.
//

#if EnableUnicodeNativeSwiftReplacement

/// The generated tables, copied once into memory that is never freed, so lookups are plain
/// pointer reads: no bounds checks, no reference counting, and one lazy-global check per call
/// instead of one per lookup.
struct CaseTables {
    let stage1: UnsafePointer<UInt8>
    let stage2: UnsafePointer<UInt8>
    let records: UnsafePointer<CaseRecord>
    let rules: UnsafeBufferPointer<SpecialCasingRule>
    let ruleMappings: UnsafePointer<UInt32>

    static let shared = CaseTables()

    private init() {
        stage1 = Self.permanentCopy(of: UnicodeCaseData.stage1)
        stage2 = Self.permanentCopy(of: UnicodeCaseData.stage2)
        records = Self.permanentCopy(of: UnicodeCaseData.records)
        rules = UnsafeBufferPointer(start: Self.permanentCopy(of: UnicodeCaseData.rules), count: UnicodeCaseData.rules.count)
        ruleMappings = Self.permanentCopy(of: UnicodeCaseData.ruleMappings)
    }

    private static func permanentCopy<Element>(of array: [Element]) -> UnsafePointer<Element> {
        let copy = UnsafeMutablePointer<Element>.allocate(capacity: array.count)
        array.withUnsafeBufferPointer { source in
            copy.initialize(from: source.baseAddress!, count: source.count)
        }
        return UnsafePointer(copy)
    }

    /// The record of `c`; past U+10FFFF, the default record (no mapping, combining class 0).
    @inline(__always)
    func record(_ c: UInt32) -> CaseRecord {
        let block = c &>> UnicodeCaseData.blockShift
        guard block < 0x110000 &>> UnicodeCaseData.blockShift else {
            return records[0]
        }
        let index = Int(stage1[Int(block)]) &<< UnicodeCaseData.blockShift | Int(c & UnicodeCaseData.blockMask)
        return records[Int(stage2[index])]
    }

    /// Simple case folding (CaseFolding.txt C + S), as ICU's u_foldCase(c, U_FOLD_CASE_DEFAULT).
    @inline(__always)
    func fold(_ c: UInt32) -> UInt32 {
        if c < 0x80 {
            return c &- 0x41 < 26 ? c | 0x20 : c
        }
        return UInt32(bitPattern: Int32(bitPattern: c) &+ record(c).fold)
    }

    /// Index of the first SpecialCasing rule for `c`, which has some.
    func firstRule(for c: UInt32) -> Int {
        var low = 0
        var high = rules.count
        while low < high {
            let middle = (low + high) / 2
            if rules[middle].codepoint < c {
                low = middle + 1
            }
            else {
                high = middle
            }
        }
        return low
    }
}

#endif
