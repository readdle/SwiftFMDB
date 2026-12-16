//
//  UnicodeLikeMatching.swift
//
//  An ICU-style LIKE with simple case folding, with the same results as the C
//  replacement's fm_like_compare(): SQLite ICU's icuLikeCompare(), with its
//  recursion on "%" replaced by a single backtracking point. Nothing here
//  depends on SQLite.
//

#if EnableUnicodeNativeSwiftReplacement

enum UnicodeLikeMatching {
    private static let matchOne: UInt32 = 0x5F // "_"
    private static let matchAll: UInt32 = 0x25 // "%"

    /// Whether NUL-terminated UTF-8 `string` matches `pattern`; `escape` is 0 for none.
    ///
    /// icuLikeCompare() recurses once per "%" group, so a long pattern such as "%a%a%a..."
    /// overflows the stack well below SQLITE_MAX_LIKE_PATTERN_LENGTH, and a pattern that does not
    /// match can take exponential time. Remembering only the latest "%" is enough: everything
    /// between two "%" groups consumes a fixed number of characters, so once a later "%" is
    /// reached, retrying an earlier one could only reach that later "%" further along the string,
    /// where it has already been tried. Results are identical to icuLikeCompare(), including its
    /// quirks: the "%"/"_" run after a "%" is scanned without escape handling, and a "%" never
    /// tries to match the empty rest of the string.
    static func matches(pattern: UnsafePointer<UInt8>, string: UnsafePointer<UInt8>, escape: UInt32) -> Bool {
        let tables = CaseTables.shared
        var pattern = pattern
        var string = string
        var starPattern: UnsafePointer<UInt8>? // pattern just after the latest "%" run
        var starString = string // string position that run is matched from
        var previousEscape = false

        while true {
            let patternCharacter = readUTF8(&pattern)

            if patternCharacter == 0 {
                if string.pointee == 0 {
                    return true
                }
                // The pattern is used up before the string: backtrack.
            }
            else if patternCharacter == matchAll && !previousEscape && patternCharacter != escape {
                starPattern = nil
                while true {
                    let head = UInt32(pattern.pointee)
                    guard head == matchAll || head == matchOne else {
                        break
                    }
                    if head == matchOne {
                        if string.pointee == 0 {
                            return false
                        }
                        skipUTF8(&string)
                    }
                    pattern += 1
                }
                if pattern.pointee == 0 {
                    return true
                }
                if string.pointee == 0 {
                    return false
                }
                starPattern = pattern
                starString = string
                continue
            }
            else if patternCharacter == matchOne && !previousEscape && patternCharacter != escape {
                if string.pointee != 0 {
                    skipUTF8(&string)
                    continue
                }
                // No character left for "_": backtrack.
            }
            else if patternCharacter == escape && !previousEscape {
                previousEscape = true
                continue
            }
            else {
                let stringCharacter = readUTF8(&string)
                if patternCharacter == stringCharacter || tables.fold(patternCharacter) == tables.fold(stringCharacter) {
                    previousEscape = false
                    continue
                }
                // Mismatch: backtrack.
            }

            // Retry the latest "%" one character further along the string.
            guard let retryPattern = starPattern else {
                return false
            }
            skipUTF8(&starString)
            if starString.pointee == 0 {
                return false
            }
            pattern = retryPattern
            string = starString
            previousEscape = false
        }
    }

    /// SQLITE_ICU_READ_UTF8 from ext/icu/icu.c: no validation, and the NUL terminator stops
    /// the continuation bytes.
    @inline(__always)
    static func readUTF8(_ text: inout UnsafePointer<UInt8>) -> UInt32 {
        let lead = text.pointee
        text += 1
        guard lead >= 0xC0 else {
            return UInt32(lead)
        }
        // The lead byte's payload: the bits after its run of leading ones (sqlite3Utf8Trans1).
        var c = UInt32(lead) & (0xFF &>> UInt32((~lead).leadingZeroBitCount + 1))
        while text.pointee & 0xC0 == 0x80 {
            c = c &<< 6 &+ UInt32(text.pointee & 0x3F)
            text += 1
        }
        return c
    }

    /// SQLITE_ICU_SKIP_UTF8 from ext/icu/icu.c.
    @inline(__always)
    private static func skipUTF8(_ text: inout UnsafePointer<UInt8>) {
        let lead = text.pointee
        text += 1
        if lead >= 0xC0 {
            while text.pointee & 0xC0 == 0x80 {
                text += 1
            }
        }
    }
}

#endif
