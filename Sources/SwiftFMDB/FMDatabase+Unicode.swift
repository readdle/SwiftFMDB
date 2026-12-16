#if (EnableUnicodeSwiftReplacement && (EnableUnicodeCReplacement || EnableUnicodeNativeSwiftReplacement || EnableSQLiteICU)) || (EnableUnicodeCReplacement && (EnableUnicodeNativeSwiftReplacement || EnableSQLiteICU)) || (EnableUnicodeNativeSwiftReplacement && EnableSQLiteICU)
#error("EnableUnicodeSwiftReplacement, EnableUnicodeCReplacement, EnableUnicodeNativeSwiftReplacement and EnableSQLiteICU are mutually exclusive production configurations.")
#endif

#if EnableUnicodeSwiftReplacement
import FMUnicode
#elseif EnableUnicodeCReplacement
import FMUnicodeC
#elseif EnableUnicodeNativeSwiftReplacement
import FMUnicodeNative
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
        #elseif EnableUnicodeNativeSwiftReplacement
        return registerNativeUnicodeFunctions(in: self.db)
        #else
        return SQLITE_OK
        #endif
    }

}
