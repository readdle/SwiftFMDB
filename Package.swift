// swift-tools-version:6.2
// The swift-tools-version declares the minimum version of Swift required to build this package.

import PackageDescription

private extension String {
    static let icu = "EnableSQLiteICU"
    static let unicodeSwift = "EnableUnicodeSwiftReplacement"
    static let unicodeC = "EnableUnicodeCReplacement"
    static let unicodeNative = "EnableUnicodeNativeSwiftReplacement"
}

let package = Package(
    name: "SwiftFMDB",
    products: [
        .library(name: "SwiftFMDB", targets: ["SwiftFMDB"]),
    ],
    traits: [
        .default(enabledTraits: [.unicodeC]),
        .trait(name: .icu, description: "Forward SQLite ICU support to the SQLiteEE dependency."),
        .trait(name: .unicodeSwift, description: "Enable the Swift Unicode upper/lower/like replacement, built on Foundation."),
        .trait(name: .unicodeC, description: "Enable the pure C Unicode upper/lower/like replacement generated from the Unicode Character Database."),
        .trait(name: .unicodeNative, description: "Enable the Swift port of the C Unicode upper/lower/like replacement, with no Foundation."),
    ],
    dependencies: [
        .package(url: "https://github.com/apple/swift-log.git", .upToNextMinor(from: "1.6.2")),
        .package(
            url: "git@github.com:readdle/swift-sqlite-ee.git",
            branch: "feature/AB-102203-win-package",
            traits: [
                .trait(name: .icu, condition: .when(traits: [.icu])),
            ]
        ),
    ],
    targets: [
        .target(name: "FMUnicode",
                dependencies: [
                    .product(name: "SQLiteEE", package: "swift-sqlite-ee")
                ]),
        .target(name: "FMUnicodeC",
                dependencies: [
                    .product(name: "SQLiteEE", package: "swift-sqlite-ee")
                ]),
        .target(name: "FMUnicodeNative",
                dependencies: [
                    .product(name: "SQLiteEE", package: "swift-sqlite-ee")
                ]),
        .target(name: "SwiftFMDB",
                dependencies: [
                    .target(name: "FMUnicode", condition: .when(traits: [.unicodeSwift])),
                    .target(name: "FMUnicodeC", condition: .when(traits: [.unicodeC])),
                    .target(name: "FMUnicodeNative", condition: .when(traits: [.unicodeNative])),
                    .product(name: "SQLiteEE", package: "swift-sqlite-ee"),
                    .product(name: "Logging", package: "swift-log")
                ],
                cSettings: [
                    .define("SQLITE_HAS_CODEC", to: "1"),
                    .define("SQLITE_ENABLE_NORMALIZE", to: "1"),
                ]),
        .testTarget(name: "SwiftFMDBTests",
                dependencies: ["SwiftFMDB"]),
    ],
    swiftLanguageModes: [.v5]
)
