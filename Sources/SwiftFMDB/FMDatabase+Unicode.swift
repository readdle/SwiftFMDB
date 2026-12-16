#if (EnableUnicodeSwiftReplacement && EnableSQLiteICU) || (EnableUnicodeSwiftReplacement && EnableUnicodeCReplacement) || (EnableUnicodeCReplacement && EnableSQLiteICU)
#error("EnableUnicodeSwiftReplacement, EnableUnicodeCReplacement and EnableSQLiteICU are mutually exclusive production configurations.")
#endif

#if EnableUnicodeSwiftReplacement
import FMUnicode
#elseif EnableUnicodeCReplacement
import FMUnicodeC
#endif

#if SWIFT_PACKAGE
import SQLiteEE
#elseif os(Windows)
import sqlite
#else
import RDSQLite3
#endif

extension FMDatabase {

    internal func registerUnicodeFunctions() -> Int32 {
        #if EnableUnicodeSwiftReplacement
        return registerUnicodeCallbacks(in: self.db)
        #elseif EnableUnicodeCReplacement
        return fm_unicode_register(self.db)
        #else
        return SQLITE_OK
        #endif
    }

}
