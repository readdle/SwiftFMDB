//
//  SQLiteTests.swift
//  SmartMailCore
//
//  Created by Konstantyn Gominyuk on 15.01.2020.
//  Copyright © 2020 Readdle. All rights reserved.
//

import Foundation
#if SWIFT_PACKAGE
import SQLiteEE
#elseif os(Windows)
import sqlite
#else
import RDSQLite3
#endif
@testable import SwiftFMDB
import XCTest

class SQLiteTests: SCDBTempDBTests {
    
    func testEnabledFlags() {
        var shouldBeEnabledOptions = [
            "ENABLE_ATOMIC_WRITE",
            "ENABLE_UNLOCK_NOTIFY",
            "ENABLE_API_ARMOR",
            "ENABLE_COLUMN_METADATA",
            "ENABLE_FTS5",
            "ENABLE_RTREE",
        ]
        // Only EnableSQLiteICU may compile ICU into SQLite. swift-sqlite-ee
        // enables ICU by default, so this also catches Package.swift
        // forwarding its default traits by mistake.
#if EnableSQLiteICU
        shouldBeEnabledOptions.append("ENABLE_ICU")
#else
        XCTAssertEqual(sqlite3_compileoption_used("ENABLE_ICU"), 0, "SQLite should be compiled without ICU")
#endif
        
        for option in shouldBeEnabledOptions {
            XCTAssertEqual(sqlite3_compileoption_used(option), 1, "SQLite should be compiled with \(option)")
        }
    }
    
    func testEnabledUSleep() {
        // if disabled, sleep will take at least 1 second
        let date1 = Date()
        sqlite3_sleep(50)
        let date2 = Date()
        let timeInterval = date2.timeIntervalSince(date1)
        XCTAssertTrue(0.04 < timeInterval && timeInterval < 0.2, "timeInterval = \(timeInterval) should be around 50 milliseconds")
    }
    
    func testEnabledFTS5() {
        let result = db.executeUpdate(cached: false, "CREATE VIRTUAL TABLE email USING fts5(sender, title, body);")
        XCTAssertTrue(result)
    }
    
    func testEnabledRTree() {
        let result = db.executeUpdate(cached: false, "CREATE VIRTUAL TABLE demo_index USING rtree(id, minX, maxX, minY, maxY);")
        XCTAssertTrue(result)
    }
    
    func testEnabledColumnMetadata() {
        // SQLITE_ENABLE_COLUMN_METADATA
        
        XCTAssertTrue(db.executeUpdate(cached: false, "CREATE TABLE contacts (first_name TEXT);"))
        let insertRequest = "INSERT INTO contacts (first_name) VALUES(?);"
        XCTAssertTrue(db.executeUpdate(cached: false, insertRequest, "anton"))
        XCTAssertTrue(db.executeUpdate(cached: false, insertRequest, "boris"))
        
        let rs = db.executeQuery(cached: false, "SELECT * FROM contacts")

        let cname = sqlite3_column_table_name(rs!.statement.statement, 0)
        let name = String(cString: cname!)
        let expectedName = "contacts"
        XCTAssertEqual(name, expectedName, "Table name should be: \(expectedName). Actual: \(name)")
        rs?.close()
    }
    
    func testEnabledAPIArmor() {
        // When defined SQLITE_ENABLE_API_ARMOR, this C-preprocessor macro activates extra code
        // that attempts to detect misuse of the SQLite API, such as passing in NULL pointers
        // to required parameters or using objects after they have been destroyed.
        
        // this call will crash if api armor disabled
        let prepareResult = sqlite3_prepare_v2(db.db, "CREATE TABLE contacts (contact_id INTEGER PRIMARY KEY);", -1, nil, nil)
        XCTAssertEqual(prepareResult, SQLITE_MISUSE)
    }
    
    func testUnicodeFunctions() {
        // ICU and FMUnicode allow case-insensitive search in non-English text.
        
        XCTAssertTrue(db.executeUpdate(cached: false, "CREATE TABLE contacts (first_name TEXT);"))
        
        let insertRequest = "INSERT INTO contacts (first_name) VALUES(?);"
        XCTAssertTrue(db.executeUpdate(cached: false, insertRequest, "çoğunlukla"))
        XCTAssertTrue(db.executeUpdate(cached: false, insertRequest, "ÇOĞUNLUKLA"))
        
        let rs = db.executeQuery(cached: false, "SELECT * FROM contacts WHERE UPPER(first_name) = UPPER('ÇOğunlUKLA')")
        var rsCount = 0
        while rs!.next() {
            rsCount += 1
        }
        XCTAssertEqual(rsCount, 2, "It should select 2 rows. Actual count: \(rsCount)")
        rs?.close()

        XCTAssertEqual(stringValue(for: "SELECT UPPER('çoğunlukla')"), "ÇOĞUNLUKLA")
        XCTAssertEqual(stringValue(for: "SELECT LOWER('ÇOĞUNLUKLA')"), "çoğunlukla")
        XCTAssertNil(stringValue(for: "SELECT UPPER(NULL)"))
        XCTAssertEqual(stringValue(for: "SELECT UPPER('abc123')"), "ABC123")
        XCTAssertEqual(stringValue(for: "SELECT UPPER('i', 'tr_TR')"), "İ")
        XCTAssertEqual(stringValue(for: "SELECT LOWER('I', 'tr_TR')"), "ı")
        XCTAssertEqual(stringValue(for: "SELECT UPPER('i', 'en_US')"), "I")
        XCTAssertEqual(stringValue(for: "SELECT UPPER('i', NULL)"), "I")
        XCTAssertEqual(stringValue(for: "SELECT LOWER('I', '')"), "i")
        XCTAssertEqual(stringValue(for: "SELECT UPPER('i', 123)"), "I")
        XCTAssertEqual(stringValue(for: "SELECT UPPER(123, 'tr_TR')"), "123")
        XCTAssertEqual(stringValue(for: "SELECT hex(UPPER(char(97, 0, 98)))"), "410042")

        assertUnicodeCaseFunctionSurface(in: db)
    }

    func testUnicodeFunctionsInUTF16Database() {
        let utf16DB = makeUTF16Database()
        defer {
            XCTAssertTrue(utf16DB.close())
        }

        XCTAssertTrue(stringValue(in: utf16DB, for: "PRAGMA encoding")?.hasPrefix("UTF-16") ?? false)
        XCTAssertEqual(stringValue(in: utf16DB, for: "SELECT UPPER('çoğunlukla')"), "ÇOĞUNLUKLA")
        XCTAssertEqual(stringValue(in: utf16DB, for: "SELECT LOWER('ÇOĞUNLUKLA')"), "çoğunlukla")
        XCTAssertNil(stringValue(in: utf16DB, for: "SELECT UPPER(NULL)"))
        XCTAssertEqual(stringValue(in: utf16DB, for: "SELECT UPPER('i', 'tr_TR')"), "İ")
        XCTAssertEqual(stringValue(in: utf16DB, for: "SELECT LOWER('I', 'tr_TR')"), "ı")
        XCTAssertEqual(stringValue(in: utf16DB, for: "SELECT UPPER('i', NULL)"), "I")

        assertUnicodeCaseFunctionSurface(in: utf16DB)
        assertUnicodeLikeFunctionSurface(in: utf16DB)
    }

    func testUnicodeCaseFunctionsInExpressionIndex() {
        #if EnableUnicodeSwiftReplacement
        XCTAssertTrue(db.executeUpdate(cached: false, "CREATE TABLE indexed_contacts (first_name TEXT);"))
        XCTAssertTrue(db.executeUpdate(cached: false, "INSERT INTO indexed_contacts (first_name) VALUES ('çoğunlukla'), ('ÇOĞUNLUKLA'), ('different');"))
        XCTAssertTrue(db.executeUpdate(cached: false, "CREATE INDEX idx_indexed_contacts_upper_name ON indexed_contacts(UPPER(first_name));"))

        let plan = db.executeQuery(cached: false, "EXPLAIN QUERY PLAN SELECT * FROM indexed_contacts WHERE UPPER(first_name) = UPPER(?)", "çoğunlukla")
        XCTAssertNotNil(plan)
        defer { plan?.close() }

        var planDetails = [String]()
        while plan?.next() == true {
            planDetails.append(plan?.string(forColumnIndex: 3) ?? "")
        }
        XCTAssertTrue(planDetails.contains(where: { $0.contains("idx_indexed_contacts_upper_name") }), planDetails.joined(separator: "\n"))
        XCTAssertEqual(db.int(forQuery: "SELECT count(*) FROM indexed_contacts WHERE UPPER(first_name) = UPPER(?)", cached: false, "çoğunlukla"), 2)
        #endif
    }

    func testUnicodeCaseContextRules() {
        // SpecialCasing context conditions as ICU applies them.
        XCTAssertEqual(stringValue(for: "SELECT LOWER('ΟΔΟΣ')"), "οδος")
        XCTAssertEqual(stringValue(for: "SELECT LOWER('ΟΔΟΣ ΟΔΟΣ.')"), "οδος οδος.")
        XCTAssertEqual(stringValue(for: "SELECT LOWER('ΑΣΑ')"), "ασα")
        XCTAssertEqual(stringValue(for: "SELECT LOWER('Σ')"), "σ")
        XCTAssertEqual(stringValue(for: "SELECT LOWER('I' || char(775), 'tr')"), "i")
        XCTAssertEqual(stringValue(for: "SELECT LOWER('I', 'tr')"), "ı")
        XCTAssertEqual(stringValue(for: "SELECT UPPER('i' || char(775), 'lt')"), "I")
        XCTAssertEqual(stringValue(for: "SELECT LOWER('I' || char(768), 'lt')"), "i\u{0307}\u{0300}")
        XCTAssertEqual(stringValue(for: "SELECT LOWER('I' || char(768), 'en')"), "i\u{0300}")

        let utf16DB = makeUTF16Database()
        defer {
            XCTAssertTrue(utf16DB.close())
        }
        XCTAssertEqual(stringValue(in: utf16DB, for: "SELECT LOWER('ΟΔΟΣ ΟΔΟΣ')"), "οδος οδος")
        XCTAssertEqual(stringValue(in: utf16DB, for: "SELECT UPPER(char(66600) || 'ß')"), "\u{10400}SS")
    }

    func testUnicodeCaseFunctionsOnLongText() {
        // Results past the Swift replacement's 256-byte stack buffer: one that
        // outgrows it while mapping, as ΐ uppercases to three code points, and
        // one too long for it from the start.
        let utf16DB = makeUTF16Database()
        defer {
            XCTAssertTrue(utf16DB.close())
        }
        for database in [db!, utf16DB] {
            XCTAssertEqual(stringValue(in: database, for: "SELECT UPPER(replace(hex(zeroblob(50)), '0', 'ΐ'))"),
                           String(repeating: "\u{0399}\u{0308}\u{0301}", count: 100))
            XCTAssertEqual(stringValue(in: database, for: "SELECT LOWER(replace(hex(zeroblob(500)), '0', 'Ab'))"),
                           String(repeating: "ab", count: 1000))
        }
    }

    func testUnicodeFunctionsMatchICUEdgeCases() {
        // Where SQLite and ICU do something specific, found by comparing with a build of
        // SQLite's ICU extension.
        let utf16DB = makeUTF16Database()
        defer {
            XCTAssertTrue(utf16DB.close())
        }
        for database in [db!, utf16DB] {
            // ICU tailors U+0587 for Eastern Armenian in its code (ucase.cpp), not in
            // SpecialCasing.txt.
            XCTAssertEqual(stringValue(in: database, for: "SELECT UPPER('և', 'hy')"), "ԵՎ")
            XCTAssertEqual(stringValue(in: database, for: "SELECT UPPER('և', 'hye_AM')"), "ԵՎ")
            XCTAssertEqual(stringValue(in: database, for: "SELECT UPPER('և', 'hyw')"), "ԵՒ")
            XCTAssertEqual(stringValue(in: database, for: "SELECT UPPER('և')"), "ԵՒ")
            XCTAssertEqual(stringValue(in: database, for: "SELECT LOWER('և', 'hy')"), "և")
            // SQLite drops a byte order mark at the start of ICU's UTF-16 result.
            XCTAssertEqual(stringValue(in: database, for: "SELECT UPPER(char(65279) || 'a')"), "A")
            XCTAssertEqual(stringValue(in: database, for: "SELECT LOWER(char(65279))"), "")
            XCTAssertEqual(stringValue(in: database, for: "SELECT UPPER('a' || char(65279))"), "A\u{FEFF}")
        }

        // UTF-8 past U+10FFFF wraps the way SQLite's conversion to UTF-16 does: F4 90 90 A8
        // reads as 0x110428, which ICU sees as U+10428 and uppercases to U+10400.
        XCTAssertEqual(stringValue(for: "SELECT hex(UPPER(CAST(x'F49090A8' AS TEXT)))"), "F0909080")

        // ESCAPE is read as strict UTF-8, as ICU's U8_NEXT reads it: more than one well-formed
        // start, or nothing, is an error, and an ill-formed character matches nothing.
        for escape in ["x'C3A980'", "x'EDA080'", "x'C080'", "''"] {
            XCTAssertEqual(errorMessage(for: "SELECT 'a' LIKE 'a' ESCAPE CAST(\(escape) AS TEXT)"),
                           "ESCAPE expression must be a single character", escape)
        }
        XCTAssertEqual(db.bool(forQuery: "SELECT like(CAST(x'80' AS TEXT), '', CAST(x'80' AS TEXT))", cached: false), false)
    }

    /// The error a statement stops with, or nil if it does not fail.
    private func errorMessage(for sql: String) -> String? {
        var statement: OpaquePointer?
        guard sqlite3_prepare_v2(db.db, sql, -1, &statement, nil) == SQLITE_OK else {
            return nil
        }
        defer {
            sqlite3_finalize(statement)
        }
        guard sqlite3_step(statement) == SQLITE_ERROR else {
            return nil
        }
        return String(cString: sqlite3_errmsg(db.db))
    }

    func testUnicodeLikeFunction() {
        XCTAssertEqual(db.bool(forQuery: "SELECT 'ÇOĞUNLUKLA' LIKE 'çoğun%'", cached: false), true)
        XCTAssertEqual(db.bool(forQuery: "SELECT 'ÇOĞUNLUKLA' LIKE 'çoğun_____'", cached: false), true)
        XCTAssertEqual(db.bool(forQuery: "SELECT '100% ÇOĞUNLUKLA' LIKE '100!% çoğun%' ESCAPE '!'", cached: false), true)
        XCTAssertEqual(db.bool(forQuery: "SELECT '100X ÇOĞUNLUKLA' LIKE '100!% çoğun%' ESCAPE '!'", cached: false), false)

        XCTAssertEqual(db.bool(forQuery: "SELECT like('çoğun%', 'ÇOĞUNLUKLA')", cached: false), true)
        XCTAssertEqual(db.bool(forQuery: "SELECT like('ÇOĞUNLUKLA', 'çoğun%')", cached: false), false)

        assertUnicodeLikeFunctionSurface(in: db)
    }

    func testUnicodeLikeBacktracking() {
        // Expected values come from SQLite ICU's recursive icuLikeCompare, which
        // the Swift replacement used to mirror line by line, including its quirks.
        let cases: [(value: String, pattern: String, escape: String?, matches: Bool)] = [
            ("abxbyd", "%b_d", nil, true),
            ("aXbXc", "a%b%c", nil, true),
            ("ab", "%a%b%", nil, true),
            ("ac", "a%b%", nil, false),
            ("aaab", "%a_b", nil, true),
            ("abc", "%_%_%_%", nil, true),
            ("ab", "%_%_%_%", nil, false),
            ("ÇOĞUNLUKLA ÇOĞUN", "%çoğun", nil, true),
            ("ΣΑΣ", "%ς", nil, true),
            ("Straße", "%SSE", nil, false),
            ("%", "!%", "!", true),
            ("x%", "%!%", "!", true),
            ("a", "a!", "!", true),
            // A '%' never matches the empty rest of the string, even when only a
            // trailing escape is left in the pattern.
            ("a", "a%!", "!", false),
            // The '%'/'_' run right after a '%' is read without escape handling.
            ("a_b", "a%__", "_", true),
        ]

        for testCase in cases {
            let sql = testCase.escape == nil ? "SELECT ? LIKE ?" : "SELECT ? LIKE ? ESCAPE ?"
            let arguments: [Any?] = [testCase.value, testCase.pattern] + (testCase.escape.map { [$0] } ?? [])
            let rs = db.executeQuery(cached: false, sql, withArgumentsInArray: arguments)
            XCTAssertTrue(rs?.next() == true)
            XCTAssertEqual(rs?.bool(forColumnIndex: 0), testCase.matches, "\(testCase.value) LIKE \(testCase.pattern) ESCAPE \(testCase.escape ?? "-")")
            rs?.close()
        }
    }

    func testUnicodeLikeLongPatterns() {
        // SQLite ICU's LIKE recurses per '%' and overflows the stack here; the
        // Swift replacement backtracks iteratively instead.
        #if EnableUnicodeSwiftReplacement
        let groups = 25_000 // 50,000 bytes: the default LIKE pattern length limit
        let deepPattern = String(repeating: "%a", count: groups)
        XCTAssertEqual(db.bool(forQuery: "SELECT ? LIKE ?", cached: false, String(repeating: "a", count: groups), deepPattern), true)
        XCTAssertEqual(db.bool(forQuery: "SELECT ? LIKE ?", cached: false, String(repeating: "a", count: groups - 1), deepPattern), false)

        // Exponential for a recursive matcher: C(60, 20) ways to place the '%'s.
        let pathologicalPattern = String(repeating: "%a", count: 20) + "b"
        XCTAssertEqual(db.bool(forQuery: "SELECT ? LIKE ?", cached: false, String(repeating: "a", count: 60), pathologicalPattern), false)
        #endif
    }

    private func assertUnicodeCaseFunctionSurface(in database: FMDatabase, file: StaticString = #file, line: UInt = #line) {
        XCTAssertEqual(stringValue(in: database, for: "SELECT UPPER('ß')", file: file, line: line), "SS", file: file, line: line)
        XCTAssertEqual(stringValue(in: database, for: "SELECT LOWER('İ')", file: file, line: line), "i\u{0307}", file: file, line: line)
        XCTAssertEqual(stringValue(in: database, for: "SELECT LOWER('İ', 'tr_TR')", file: file, line: line), "i", file: file, line: line)
        XCTAssertEqual(stringValue(in: database, for: "SELECT UPPER('ς')", file: file, line: line), "Σ", file: file, line: line)
        XCTAssertEqual(stringValue(in: database, for: "SELECT LOWER('Σ')", file: file, line: line), "σ", file: file, line: line)
        XCTAssertEqual(stringValue(in: database, for: "SELECT UPPER('i', 'az')", file: file, line: line), "İ", file: file, line: line)
        XCTAssertEqual(stringValue(in: database, for: "SELECT LOWER('I', 'az')", file: file, line: line), "ı", file: file, line: line)
        XCTAssertEqual(stringValue(in: database, for: "SELECT LOWER('Ì', 'lt')", file: file, line: line), "i\u{0307}\u{0300}", file: file, line: line)
        XCTAssertEqual(stringValue(in: database, for: "SELECT UPPER('ß', 'x_unknown_locale')", file: file, line: line), "SS", file: file, line: line)
        XCTAssertEqual(stringValue(in: database, for: "SELECT LOWER(UPPER('straße')) = 'straße'", file: file, line: line), "0", file: file, line: line)
        XCTAssertEqual(stringValue(in: database, for: "SELECT UPPER(UPPER('Straße')) = UPPER('Straße')", file: file, line: line), "1", file: file, line: line)
        XCTAssertEqual(stringValue(in: database, for: "SELECT UPPER('')", file: file, line: line), "", file: file, line: line)
        XCTAssertEqual(stringValue(in: database, for: "SELECT LOWER('A')", file: file, line: line), "a", file: file, line: line)
        XCTAssertEqual(stringValue(in: database, for: "SELECT UPPER(char(128512))", file: file, line: line), "😀", file: file, line: line)

        let longValue = String(repeating: "ß", count: 200_000)
        XCTAssertEqual(database.int(forQuery: "SELECT length(UPPER(?))", cached: false, longValue), 400_000, file: file, line: line)
        XCTAssertEqual(database.string(forQuery: "SELECT substr(UPPER(?), 1, 4)", cached: false, longValue), "SSSS", file: file, line: line)
        XCTAssertEqual(database.string(forQuery: "SELECT substr(UPPER(?), -4)", cached: false, longValue), "SSSS", file: file, line: line)
    }

    private func assertUnicodeLikeFunctionSurface(in database: FMDatabase, file: StaticString = #file, line: UInt = #line) {
        XCTAssertEqual(database.bool(forQuery: "SELECT '' LIKE ''", cached: false), true, file: file, line: line)
        XCTAssertEqual(database.bool(forQuery: "SELECT '' LIKE '%'", cached: false), true, file: file, line: line)
        XCTAssertEqual(database.bool(forQuery: "SELECT 'alpha' LIKE '%a'", cached: false), true, file: file, line: line)
        XCTAssertEqual(database.bool(forQuery: "SELECT 'alpha' LIKE 'a%'", cached: false), true, file: file, line: line)
        XCTAssertEqual(database.bool(forQuery: "SELECT 'alpha' LIKE 'a'", cached: false), false, file: file, line: line)
        XCTAssertEqual(database.bool(forQuery: "SELECT 'Σ' LIKE 'ς'", cached: false), true, file: file, line: line)
        XCTAssertEqual(database.bool(forQuery: "SELECT '100% ÇOĞUNLUKLA' LIKE '100é% çoğun%' ESCAPE 'é'", cached: false), true, file: file, line: line)
        XCTAssertEqual(database.bool(forQuery: "SELECT 'foo!bar' LIKE 'foo!!bar' ESCAPE '!'", cached: false), true, file: file, line: line)
        XCTAssertEqual(database.bool(forQuery: "SELECT like('100é% çoğun%', '100% ÇOĞUNLUKLA', 'é')", cached: false), true, file: file, line: line)
        XCTAssertEqual(database.bool(forQuery: "SELECT like('foo!!bar', 'foo!bar', '!')", cached: false), true, file: file, line: line)
        XCTAssertEqual(database.bool(forQuery: "SELECT like(char(97, 0, 98), char(97, 0, 99))", cached: false), true, file: file, line: line)
    }

    private func makeUTF16Database(file: StaticString = #file, line: UInt = #line) -> FMDatabase {
        let utf16DB = FMDatabase(path: "")
        XCTAssertTrue(utf16DB.open(), file: file, line: line)
        XCTAssertTrue(utf16DB.executeUpdate(cached: false, "PRAGMA encoding = 'UTF-16';"), file: file, line: line)
        XCTAssertTrue(utf16DB.executeUpdate(cached: false, "CREATE TABLE utf16_encoding_probe (value TEXT);"), file: file, line: line)
        return utf16DB
    }
}
