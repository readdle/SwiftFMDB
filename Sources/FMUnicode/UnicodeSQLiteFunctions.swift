//
//  UnicodeSQLiteFunctions.swift
//
//  SQLite functions over UnicodeCaseMapping and UnicodeLikeMatching, registered
//  the way SQLite's ICU extension (ext/icu/icu.c) registers its own: upper/lower
//  with an optional locale argument, and an ICU-style LIKE with simple case
//  folding.
//

#if EnableUnicodeSwiftReplacement

import SQLiteEE

private typealias SQLiteFunction = @convention(c) (OpaquePointer?, Int32, UnsafeMutablePointer<OpaquePointer?>?) -> Void

/// Reading a database's text in the encoding it is stored in.
private protocol SQLiteTextEncoding: CaseEncoding {
    associatedtype Unit: FixedWidthInteger & UnsignedInteger
    static var sqliteEncoding: Int32 { get }
    static func text(_ value: OpaquePointer?) -> UnsafeRawPointer?
    static func byteCount(_ value: OpaquePointer?) -> Int32
    /// Adjusts a mapped result before it goes to SQLite.
    static func finish(_ output: inout CaseOutput)
}

extension UTF8CaseEncoding: SQLiteTextEncoding {
    typealias Unit = UInt8
    static var sqliteEncoding: Int32 { SQLITE_UTF8 }
    static func text(_ value: OpaquePointer?) -> UnsafeRawPointer? { UnsafeRawPointer(sqlite3_value_text(value)) }
    static func byteCount(_ value: OpaquePointer?) -> Int32 { sqlite3_value_bytes(value) }

    /// SQLite's ICU extension hands its result to SQLite as UTF-16, and SQLite drops a byte
    /// order mark at the start of a UTF-16 result (sqlite3VdbeMemHandleBom). A UTF-8 result
    /// drops it too, so it matches ICU and the UTF-16 path. Only U+FEFF itself maps to U+FEFF,
    /// so looking at the output is enough.
    static func finish(_ output: inout CaseOutput) {
        let base = output.base
        if output.count >= 3 && base.load(as: UInt8.self) == 0xEF && base.load(fromByteOffset: 1, as: UInt8.self) == 0xBB
            && base.load(fromByteOffset: 2, as: UInt8.self) == 0xBF {
            output.removeFirst(3)
        }
    }
}

/// A UTF-16 call reads its arguments as UTF-16, so SQLite does not convert them on every row.
extension UTF16CaseEncoding: SQLiteTextEncoding {
    typealias Unit = UInt16
    static var sqliteEncoding: Int32 { SQLITE_UTF16 }
    static func text(_ value: OpaquePointer?) -> UnsafeRawPointer? { sqlite3_value_text16(value) }
    static func byteCount(_ value: OpaquePointer?) -> Int32 { sqlite3_value_bytes16(value) }

    /// SQLite drops a leading byte order mark from a UTF-16 result itself, as it does for ICU's.
    static func finish(_ output: inout CaseOutput) {}
}

// MARK: - upper / lower

@inline(__always)
private func caseFunction<Encoding: SQLiteTextEncoding, Direction: CaseDirection>(
    _ context: OpaquePointer?,
    _ argc: Int32,
    _ argv: UnsafeMutablePointer<OpaquePointer?>?,
    _: Encoding.Type,
    _: Direction.Type
) {
    // NULL in, NULL out; also how SQLite reports running out of memory converting the value.
    guard let argv = argv, let input = Encoding.text(argv[0]) else {
        return
    }
    let byteCount = Int(Encoding.byteCount(argv[0]))

    // No locale argument, a NULL one and an empty one all give the root mapping. SQLite's ICU
    // extension matches this only for the empty locale: it passes no locale and NULL to ICU as
    // a NULL locale, which ICU takes as the process's default locale.
    var language = CaseLanguage.root
    if argc == 2 {
        let locale = Encoding.text(argv[1])
        language = CaseLanguage(locale: locale, byteCount: Int(Encoding.byteCount(argv[1])), unit: Encoding.Unit.self)
    }

    // Short results are mapped on the stack and copied by SQLite, into the result register's
    // memory, which it keeps from row to row: no allocation per call. Longer ones move to the
    // heap and are handed over.
    withUnsafeTemporaryAllocation(byteCount: 256, alignment: 8) { storage in
        var output = CaseOutput(storage: storage,
                                reallocate: { pointer, size in sqlite3_realloc64(pointer, sqlite3_uint64(size)) },
                                release: { pointer in sqlite3_free(pointer) })
        guard UnicodeCaseMapping.map(input,
                                     byteCount: byteCount,
                                     language: language,
                                     into: &output,
                                     Encoding.self,
                                     Direction.self) else {
            sqlite3_result_error_nomem(context) // dropping `output` frees what it allocated
            return
        }
        Encoding.finish(&output)
        let result = output.take()
        let text = result.bytes.baseAddress!.assumingMemoryBound(to: CChar.self)
        let encoding = UInt8(Encoding.sqliteEncoding)
        if result.owned {
            sqlite3_result_text64(context, text, sqlite3_uint64(result.bytes.count), sqlite3_free, encoding)
        }
        else {
            sqlite3_result_text64(context, text, sqlite3_uint64(result.bytes.count), unsafeBitCast(-1, to: sqlite3_destructor_type.self), encoding)
        }
    }
}

// MARK: - LIKE

/// like(P, S) and like(P, S, E): `S LIKE P [ESCAPE E]`, as icuLikeFunc().
private func likeFunction(_ context: OpaquePointer?, _ argc: Int32, _ argv: UnsafeMutablePointer<OpaquePointer?>?) {
    guard let argv = argv else {
        return
    }
    let pattern = sqlite3_value_text(argv[0])
    let string = sqlite3_value_text(argv[1])

    if sqlite3_value_bytes(argv[0]) > sqlite3_limit(sqlite3_context_db_handle(context), SQLITE_LIMIT_LIKE_PATTERN_LENGTH, -1) {
        sqlite3_result_error(context, "LIKE or GLOB pattern too complex", -1)
        return
    }

    var escape: UInt32 = 0
    if argc == 3 {
        guard let text = sqlite3_value_text(argv[2]) else {
            return
        }
        let byteCount = Int(sqlite3_value_bytes(argv[2]))
        let read = UnicodeLikeMatching.escapeCharacter(text, byteCount: byteCount)
        escape = read.character
        guard read.length == byteCount else {
            sqlite3_result_error(context, "ESCAPE expression must be a single character", -1)
            return
        }
    }

    if let pattern = pattern, let string = string {
        sqlite3_result_int(context, UnicodeLikeMatching.matches(pattern: pattern, string: string, escape: escape) ? 1 : 0)
    }
}

// MARK: - Registration

/// Registers upper(X), upper(X, locale), lower(X), lower(X, locale) for UTF-8 and UTF-16
/// databases, plus like(P, S) and like(P, S, E), on `database`. Returns SQLITE_OK or the first
/// sqlite3_create_function error.
public func registerUnicodeCallbacks(in database: OpaquePointer?) -> Int32 {
    // One C function per encoding and direction, each a specialized copy of the mapper.
    let upperUTF8: SQLiteFunction = { caseFunction($0, $1, $2, UTF8CaseEncoding.self, Uppercase.self) }
    let lowerUTF8: SQLiteFunction = { caseFunction($0, $1, $2, UTF8CaseEncoding.self, Lowercase.self) }
    let upperUTF16: SQLiteFunction = { caseFunction($0, $1, $2, UTF16CaseEncoding.self, Uppercase.self) }
    let lowerUTF16: SQLiteFunction = { caseFunction($0, $1, $2, UTF16CaseEncoding.self, Lowercase.self) }
    let like: SQLiteFunction = { likeFunction($0, $1, $2) }

    let functions: [(name: String, argc: Int32, encoding: Int32, function: SQLiteFunction)] = [
        ("upper", 1, SQLITE_UTF16, upperUTF16),
        ("lower", 1, SQLITE_UTF16, lowerUTF16),
        ("upper", 2, SQLITE_UTF16, upperUTF16),
        ("lower", 2, SQLITE_UTF16, lowerUTF16),
        ("upper", 1, SQLITE_UTF8, upperUTF8),
        ("lower", 1, SQLITE_UTF8, lowerUTF8),
        ("upper", 2, SQLITE_UTF8, upperUTF8),
        ("lower", 2, SQLITE_UTF8, lowerUTF8),
        ("like", 2, SQLITE_UTF8, like),
        ("like", 3, SQLITE_UTF8, like),
    ]
    for function in functions {
        let flags = function.encoding | SQLITE_DETERMINISTIC | SQLITE_INNOCUOUS
        let result = sqlite3_create_function(database, function.name, function.argc, flags, nil, function.function, nil, nil)
        guard result == SQLITE_OK else {
            return result
        }
    }
    return SQLITE_OK
}

#endif
