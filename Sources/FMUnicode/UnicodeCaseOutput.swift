//
//  UnicodeCaseOutput.swift
//
//  The buffer a case mapping writes its result into.
//

#if EnableUnicodeSwiftReplacement

/// The growing result. It starts in storage the caller owns; growing moves it to memory from
/// `reallocate`, which follows realloc() semantics. Noncopyable, so that memory has exactly one
/// owner: dropping the output returns it through `release`, unless `take()` hands it over.
struct CaseOutput: ~Copyable {
    typealias Reallocate = @convention(c) (UnsafeMutableRawPointer?, Int) -> UnsafeMutableRawPointer?
    typealias Release = @convention(c) (UnsafeMutableRawPointer?) -> Void

    private(set) var base: UnsafeMutableRawPointer
    /// Bytes written.
    var count = 0
    private(set) var capacity: Int
    /// Whether `base` came from `reallocate`.
    private var owned = false
    private let reallocate: Reallocate
    private let release: Release

    init(storage: UnsafeMutableRawBufferPointer, reallocate: Reallocate, release: Release) {
        base = storage.baseAddress!
        capacity = storage.count
        self.reallocate = reallocate
        self.release = release
    }

    deinit {
        if owned {
            release(base)
        }
    }

    /// Makes room for `extra` more bytes, growing to the size needed plus 1/8. Growing close to
    /// the need, rather than doubling, keeps a value at SQLite's length limit (1e9 bytes by
    /// default) well under its 2 GiB allocation limit, as the exact sizes of SQLite's ICU
    /// extension do. Returns false if the memory is not there.
    mutating func reserve(_ extra: Int) -> Bool {
        if capacity - count >= extra {
            return true
        }
        let (needed, overflow) = count.addingReportingOverflow(extra)
        let (newCapacity, overflow2) = needed.addingReportingOverflow(needed / 8)
        guard !overflow, !overflow2, let memory = reallocate(owned ? base : nil, newCapacity) else {
            return false
        }
        if !owned && count > 0 {
            memory.copyMemory(from: base, byteCount: count)
        }
        base = memory
        capacity = newCapacity
        owned = true
        return true
    }

    /// Removes the first `byteCount` bytes written, moving the rest down.
    mutating func removeFirst(_ byteCount: Int) {
        precondition(byteCount <= count)
        base.copyMemory(from: base + byteCount, byteCount: count - byteCount)
        count -= byteCount
    }

    /// Ends the output and hands over the result. If `owned`, the caller now owns the memory and
    /// must free it the way `release` would; otherwise it is the caller's storage.
    consuming func take() -> (bytes: UnsafeRawBufferPointer, owned: Bool) {
        let result = (UnsafeRawBufferPointer(start: base, count: count), owned)
        discard self
        return result
    }
}

#endif
