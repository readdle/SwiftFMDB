//
//  UnicodeCaseTables.swift
//
//  Lookups in the tables of UnicodeCaseData.swift, for the case mapping and
//  for LIKE.
//

#if EnableUnicodeSwiftReplacement

/// The generated tables, expanded or copied once into memory that is never freed, so lookups
/// are plain pointer reads: no bounds checks, no reference counting, and one lazy-global check
/// per call instead of one per lookup.
struct CaseTables {
    let stage1: UnsafePointer<UInt8>
    let stage2: UnsafePointer<UInt8>
    let records: UnsafePointer<CaseRecord>
    let rules: UnsafeBufferPointer<SpecialCasingRule>
    let ruleMappings: UnsafePointer<UInt32>

    static let shared = CaseTables()

    private init() {
        stage1 = Self.expandRuns(UnicodeCaseData.stage1Runs,
                                 count: UnicodeCaseData.stage1Count,
                                 checksum: UnicodeCaseData.stage1Checksum)
        stage2 = Self.expandRuns(UnicodeCaseData.stage2Runs,
                                 count: UnicodeCaseData.stage2Count,
                                 checksum: UnicodeCaseData.stage2Checksum)
        records = Self.permanentCopy(of: UnicodeCaseData.records)
        rules = UnsafeBufferPointer(start: Self.permanentCopy(of: UnicodeCaseData.rules), count: UnicodeCaseData.rules.count)
        ruleMappings = Self.permanentCopy(of: UnicodeCaseData.ruleMappings)
    }

    /// Expands the generator's run-length encoding (encode_runs() in
    /// scripts/generate_unicode_tables.py) into `count` bytes: 0xFF, count, value stands for
    /// `count` copies of value; any other byte stands for itself. The generator checks that its
    /// encoding round-trips, and records the checksum of the table it encoded: an expansion that
    /// is not exactly `count` bytes, or not those bytes, is a bug, and traps.
    private static func expandRuns(_ runs: [UInt8], count: Int, checksum: UInt64) -> UnsafePointer<UInt8> {
        let table = UnsafeMutablePointer<UInt8>.allocate(capacity: count)
        var source = 0
        var target = 0
        while source < runs.count {
            var length = 1
            var value = runs[source]
            if value == 0xFF {
                length = Int(runs[source + 1])
                value = runs[source + 2]
                source += 2
            }
            source += 1
            precondition(length <= count - target, "malformed run-length table")
            (table + target).initialize(repeating: value, count: length)
            target += length
        }
        precondition(target == count, "malformed run-length table")
        precondition(Self.checksum(UnsafeBufferPointer(start: table, count: count)) == checksum,
                     "run-length table does not expand to the generated table")
        return UnsafePointer(table)
    }

    /// 64-bit FNV-1a, as checksum() in scripts/generate_unicode_tables.py.
    private static func checksum(_ bytes: UnsafeBufferPointer<UInt8>) -> UInt64 {
        var hash: UInt64 = 0xCBF2_9CE4_8422_2325
        for byte in bytes {
            hash = (hash ^ UInt64(byte)) &* 0x100_0000_01B3
        }
        return hash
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
