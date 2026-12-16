//
//  UnicodeCaseEncodings.swift
//
//  UTF-8 and UTF-16 for the case mapping: reading text the way SQLite does,
//  writing the result, and the fast paths for text no SpecialCasing rule can
//  apply to.
//

#if EnableUnicodeSwiftReplacement

protocol CaseEncoding {
    /// Bytes per code unit.
    static var unitSize: Int { get }

    /// Reads the code point at `position` and moves past it.
    static func decode(_ position: inout UnsafeRawPointer, end: UnsafeRawPointer) -> UInt32

    /// Writes `c`, at most 4 bytes, and moves past it.
    static func encode(_ c: UInt32, to output: inout UnsafeMutableRawPointer)

    /// Maps the text at `position` if no SpecialCasing rule can apply to it and its mapping
    /// fits the encoding's fast path, moving both pointers past what it mapped; otherwise
    /// returns false and moves nothing. At least 8 bytes of output are free.
    static func mapSimply<Direction: CaseDirection>(_ position: inout UnsafeRawPointer,
                                                    end: UnsafeRawPointer,
                                                    to output: inout UnsafeMutableRawPointer,
                                                    language: CaseLanguage,
                                                    context: inout CaseContext,
                                                    tables: CaseTables,
                                                    _: Direction.Type) -> Bool
}

enum UTF8CaseEncoding: CaseEncoding {
    static var unitSize: Int { 1 }

    /// UTF-8 read the way SQLite converts it to UTF-16 for its ICU extension (READ_UTF8, then
    /// WRITE_UTF16LE in utf.c): a lead byte takes every continuation byte after it; an overlong
    /// form, a surrogate and U+FFFE/U+FFFF become U+FFFD; and a value past U+10FFFF keeps only
    /// the 20 bits a surrogate pair holds, wrapping into the supplementary planes.
    @inline(__always)
    static func decode(_ position: inout UnsafeRawPointer, end: UnsafeRawPointer) -> UInt32 {
        let lead = position.load(as: UInt8.self)
        position += 1
        guard lead >= 0xC0 else {
            return UInt32(lead) // ASCII, or a stray continuation byte read as U+0080...U+00BF
        }
        // The lead byte's payload: the bits after its run of leading ones (sqlite3Utf8Trans1).
        var c = UInt32(lead) & (0xFF &>> UInt32((~lead).leadingZeroBitCount + 1))
        while position < end {
            let byte = position.load(as: UInt8.self)
            guard byte & 0xC0 == 0x80 else {
                break
            }
            c = c &<< 6 &+ UInt32(byte & 0x3F)
            position += 1
        }
        if c < 0x80 || c & 0xFFFF_F800 == 0xD800 || c & 0xFFFF_FFFE == 0xFFFE {
            return 0xFFFD
        }
        if c > 0x10FFFF {
            return 0x10000 &+ ((c &- 0x10000) & 0xF_FFFF)
        }
        return c
    }

    @inline(__always)
    static func encode(_ c: UInt32, to output: inout UnsafeMutableRawPointer) {
        if c < 0x80 {
            output.storeBytes(of: UInt8(truncatingIfNeeded: c), as: UInt8.self)
            output += 1
        }
        else if c < 0x800 {
            output.storeBytes(of: UInt8(truncatingIfNeeded: 0xC0 | c &>> 6), as: UInt8.self)
            output.storeBytes(of: UInt8(truncatingIfNeeded: 0x80 | c & 0x3F), toByteOffset: 1, as: UInt8.self)
            output += 2
        }
        else if c < 0x10000 {
            output.storeBytes(of: UInt8(truncatingIfNeeded: 0xE0 | c &>> 12), as: UInt8.self)
            output.storeBytes(of: UInt8(truncatingIfNeeded: 0x80 | c &>> 6 & 0x3F), toByteOffset: 1, as: UInt8.self)
            output.storeBytes(of: UInt8(truncatingIfNeeded: 0x80 | c & 0x3F), toByteOffset: 2, as: UInt8.self)
            output += 3
        }
        else {
            output.storeBytes(of: UInt8(truncatingIfNeeded: 0xF0 | c &>> 18), as: UInt8.self)
            output.storeBytes(of: UInt8(truncatingIfNeeded: 0x80 | c &>> 12 & 0x3F), toByteOffset: 1, as: UInt8.self)
            output.storeBytes(of: UInt8(truncatingIfNeeded: 0x80 | c &>> 6 & 0x3F), toByteOffset: 2, as: UInt8.self)
            output.storeBytes(of: UInt8(truncatingIfNeeded: 0x80 | c & 0x3F), toByteOffset: 3, as: UInt8.self)
            output += 4
        }
    }

    @inline(__always)
    static func mapSimply<Direction: CaseDirection>(_ position: inout UnsafeRawPointer,
                                                    end: UnsafeRawPointer,
                                                    to output: inout UnsafeMutableRawPointer,
                                                    language: CaseLanguage,
                                                    context: inout CaseContext,
                                                    tables: CaseTables,
                                                    _: Direction.Type) -> Bool {
        let lead = position.load(as: UInt8.self)
        let available = end - position

        if lead < 0x80 {
            if available >= 8 {
                let word = position.loadUnaligned(as: UInt64.self)
                let lanes: UInt64 = 0x0101_0101_0101_0101
                if word & (lanes &* 0x80) == 0 && (language == .root || !ASCIIWord.hasTailoredLetter(word, lanes: lanes)) {
                    output.storeBytes(of: ASCIIWord.mapped(word, lanes: lanes, Direction.self), as: UInt64.self)
                    context.update(asciiBlock: position, units: 8, UInt8.self, tables: tables)
                    position += 8
                    output += 8
                    return true
                }
            }
            let c = UInt32(lead)
            let record = tables.record(c)
            guard language == .root || record.flags & CaseFlags.special == 0 else {
                return false
            }
            output.storeBytes(of: UInt8(truncatingIfNeeded: Int32(bitPattern: c) &+ Direction.delta(of: record)), as: UInt8.self)
            context.update(c, flags: record.flags)
            position += 1
            output += 1
            return true
        }

        // A well-formed 2- or 3-byte sequence. The byte after it must not be a continuation
        // byte, which SQLite's reading would take into the sequence.
        if lead & 0xE0 == 0xC0 && available >= 2 {
            let second = position.load(fromByteOffset: 1, as: UInt8.self)
            guard second & 0xC0 == 0x80,
                  available == 2 || position.load(fromByteOffset: 2, as: UInt8.self) & 0xC0 != 0x80 else {
                return false
            }
            let c = UInt32(lead & 0x1F) &<< 6 | UInt32(second & 0x3F)
            let record = tables.record(c)
            let mapped = UInt32(bitPattern: Int32(bitPattern: c) &+ Direction.delta(of: record))
            // c under 0x80 is an overlong form, read as U+FFFD.
            guard c >= 0x80, record.flags & CaseFlags.special == 0, mapped &- 0x80 < 0x800 - 0x80 else {
                return false
            }
            output.storeBytes(of: UInt8(truncatingIfNeeded: 0xC0 | mapped &>> 6), as: UInt8.self)
            output.storeBytes(of: UInt8(truncatingIfNeeded: 0x80 | mapped & 0x3F), toByteOffset: 1, as: UInt8.self)
            context.update(c, flags: record.flags)
            position += 2
            output += 2
            return true
        }

        if lead & 0xF0 == 0xE0 && available >= 3 {
            let second = position.load(fromByteOffset: 1, as: UInt8.self)
            let third = position.load(fromByteOffset: 2, as: UInt8.self)
            guard second & 0xC0 == 0x80, third & 0xC0 == 0x80,
                  available == 3 || position.load(fromByteOffset: 3, as: UInt8.self) & 0xC0 != 0x80 else {
                return false
            }
            let c = UInt32(lead & 0x0F) &<< 12 | UInt32(second & 0x3F) &<< 6 | UInt32(third & 0x3F)
            // Overlong forms, surrogates and U+FFFE/U+FFFF take the general path, which reads
            // them the way SQLite does.
            guard c >= 0x800, c & 0xF800 != 0xD800, c < 0xFFFE else {
                return false
            }
            let record = tables.record(c)
            let mapped = UInt32(bitPattern: Int32(bitPattern: c) &+ Direction.delta(of: record))
            guard record.flags & CaseFlags.special == 0, mapped &- 0x800 < 0x10000 - 0x800 else {
                return false
            }
            output.storeBytes(of: UInt8(truncatingIfNeeded: 0xE0 | mapped &>> 12), as: UInt8.self)
            output.storeBytes(of: UInt8(truncatingIfNeeded: 0x80 | mapped &>> 6 & 0x3F), toByteOffset: 1, as: UInt8.self)
            output.storeBytes(of: UInt8(truncatingIfNeeded: 0x80 | mapped & 0x3F), toByteOffset: 2, as: UInt8.self)
            context.update(c, flags: record.flags)
            position += 3
            output += 3
            return true
        }

        return false
    }
}

/// Native-endian UTF-16. Unpaired surrogates pass through unchanged, as in ICU.
enum UTF16CaseEncoding: CaseEncoding {
    static var unitSize: Int { 2 }

    @inline(__always)
    static func decode(_ position: inout UnsafeRawPointer, end: UnsafeRawPointer) -> UInt32 {
        let unit = position.loadUnaligned(as: UInt16.self)
        position += 2
        guard unit & 0xFC00 == 0xD800, end - position >= 2 else {
            return UInt32(unit)
        }
        let trail = position.loadUnaligned(as: UInt16.self)
        guard trail & 0xFC00 == 0xDC00 else {
            return UInt32(unit)
        }
        position += 2
        return 0x10000 &+ (UInt32(unit & 0x3FF) &<< 10 | UInt32(trail & 0x3FF))
    }

    @inline(__always)
    static func encode(_ c: UInt32, to output: inout UnsafeMutableRawPointer) {
        if c < 0x10000 {
            output.storeBytes(of: UInt16(truncatingIfNeeded: c), as: UInt16.self)
            output += 2
        }
        else {
            let offset = c &- 0x10000
            output.storeBytes(of: UInt16(truncatingIfNeeded: 0xD800 | offset &>> 10), as: UInt16.self)
            output.storeBytes(of: UInt16(truncatingIfNeeded: 0xDC00 | offset & 0x3FF), toByteOffset: 2, as: UInt16.self)
            output += 4
        }
    }

    @inline(__always)
    static func mapSimply<Direction: CaseDirection>(_ position: inout UnsafeRawPointer,
                                                    end: UnsafeRawPointer,
                                                    to output: inout UnsafeMutableRawPointer,
                                                    language: CaseLanguage,
                                                    context: inout CaseContext,
                                                    tables: CaseTables,
                                                    _: Direction.Type) -> Bool {
        if end - position >= 8 {
            let word = position.loadUnaligned(as: UInt64.self)
            let lanes: UInt64 = 0x0001_0001_0001_0001
            if word & 0xFF80_FF80_FF80_FF80 == 0 && (language == .root || !ASCIIWord.hasTailoredLetter(word, lanes: lanes)) {
                output.storeBytes(of: ASCIIWord.mapped(word, lanes: lanes, Direction.self), as: UInt64.self)
                context.update(asciiBlock: position, units: 4, UInt16.self, tables: tables)
                position += 8
                output += 8
                return true
            }
        }

        // Any single unit that is not a surrogate and maps to a single unit.
        let unit = position.loadUnaligned(as: UInt16.self)
        let c = UInt32(unit)
        let record = tables.record(c)
        let mapped = UInt32(bitPattern: Int32(bitPattern: c) &+ Direction.delta(of: record))
        guard unit & 0xF800 != 0xD800, mapped < 0x10000,
              record.flags & CaseFlags.special == 0 || (c < 0x80 && language == .root) else {
            return false
        }
        output.storeBytes(of: UInt16(truncatingIfNeeded: mapped), as: UInt16.self)
        context.update(c, flags: record.flags)
        position += 2
        output += 2
        return true
    }
}

// MARK: - ASCII words

/// ASCII in a UInt64 of 8 one-byte lanes (UTF-8) or 4 two-byte lanes (UTF-16). `lanes` is
/// 0x01 repeated in every lane. Every lane must hold ASCII: then no arithmetic below carries
/// from one lane into the next.
private enum ASCIIWord {
    /// Maps the letters `Direction` changes, by flipping their 0x20 bit.
    @inline(__always)
    static func mapped<Direction: CaseDirection>(_ word: UInt64, lanes: UInt64, _: Direction.Type) -> UInt64 {
        // Bit 7 of a lane ends up set in `atLeastFirst` from asciiFirst up, in `pastLast` above asciiLast.
        let atLeastFirst = word &+ lanes &* (0x80 &- Direction.asciiFirst)
        let pastLast = word &+ lanes &* (0x7F &- Direction.asciiLast)
        let inRange = (atLeastFirst ^ pastLast) & (lanes &* 0x80)
        return word ^ (inRange &>> 2)
    }

    /// Whether a lane holds I, J or i: the ASCII letters with SpecialCasing rules, in Lithuanian,
    /// Turkish and Azeri only.
    @inline(__always)
    static func hasTailoredLetter(_ word: UInt64, lanes: UInt64) -> Bool {
        // "I" | 0x20 is "i", and nothing else in ASCII is.
        return hasLane(word | lanes &* 0x20, equalTo: 0x69, lanes: lanes) || hasLane(word, equalTo: 0x4A, lanes: lanes)
    }

    /// The classic zero-lane test, on `word` XOR the value. A borrow can only come out of a
    /// lane that is zero, so whether any lane matches is exact.
    @inline(__always)
    private static func hasLane(_ word: UInt64, equalTo value: UInt64, lanes: UInt64) -> Bool {
        let difference = word ^ lanes &* value
        return (difference &- lanes) & ~difference & (lanes &* 0x80) != 0
    }
}

#endif
