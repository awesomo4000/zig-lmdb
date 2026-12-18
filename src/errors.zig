const std = @import("std");
const c = @import("c.zig");

pub const Error = error{
    INVAL,
    ACCES,
    NOMEM,
    NOENT,
    AGAIN,
    NOSPC,
    BUSY,
    INTR,
    PIPE,
    IO,

    MDB_KEYEXIST,
    MDB_NOTFOUND,
    MDB_PAGE_NOTFOUND,
    MDB_CORRUPTED,
    MDB_PANIC,
    MDB_VERSION_MISMATCH,
    MDB_INVALID,
    MDB_MAP_FULL,
    MDB_DBS_FULL,
    MDB_READERS_FULL,
    MDB_TLS_FULL,
    MDB_TXN_FULL,
    MDB_CURSOR_FULL,
    MDB_PAGE_FULL,
    MDB_MAP_RESIZED,
    MDB_INCOMPATIBLE,
    MDB_BAD_RSLOT,
    MDB_BAD_TXN,
    MDB_BAD_VALSIZE,
    MDB_BAD_DBI,

    MDB_PROBLEM,
    MDB_BAD_CHECKSUM,
    MDB_CRYPTO_FAIL,
    MDB_ENV_ENCRYPTION,
    MDB_TXN_PENDING,
    MDB_CANT_ROLLBACK,
    MDB_DBIS_BUSY,
    MDB_SHORT_WRITE,
    MDB_ENV_BUSY,
    MDB_IS_READONLY,
    MDB_ADDR_BUSY,

    MDB_UNKNOWN_ERROR,
};

pub fn throw(rc: c_int) Error!void {
    try switch (rc) {
        c.MDB_SUCCESS => {},

        // Key/data pair already exists
        c.MDB_KEYEXIST => Error.MDB_KEYEXIST,

        // No matching key/data pair found
        c.MDB_NOTFOUND => Error.MDB_NOTFOUND,

        // Requested page not found
        c.MDB_PAGE_NOTFOUND => Error.MDB_PAGE_NOTFOUND,

        // Located page was wrong type
        c.MDB_CORRUPTED => Error.MDB_CORRUPTED,

        // Update of meta page failed or environment had fatal error
        c.MDB_PANIC => Error.MDB_PANIC,

        // Database environment version mismatch
        c.MDB_VERSION_MISMATCH => Error.MDB_VERSION_MISMATCH,

        // File is not an LMDB file
        c.MDB_INVALID => Error.MDB_INVALID,

        // Environment mapsize limit reached
        c.MDB_MAP_FULL => Error.MDB_MAP_FULL,

        // Environment maxdbs limit reached
        c.MDB_DBS_FULL => Error.MDB_DBS_FULL,

        // Environment maxreaders limit reached
        c.MDB_READERS_FULL => Error.MDB_READERS_FULL,

        // Thread-local storage keys full - too many environments open
        c.MDB_TLS_FULL => Error.MDB_TLS_FULL,

        // Transaction has too many dirty pages - transaction too big
        c.MDB_TXN_FULL => Error.MDB_TXN_FULL,

        // Internal error - cursor stack limit reached
        c.MDB_CURSOR_FULL => Error.MDB_CURSOR_FULL,

        // Internal error - page has no more space
        c.MDB_PAGE_FULL => Error.MDB_PAGE_FULL,

        // Database contents grew beyond environment mapsize
        c.MDB_MAP_RESIZED => Error.MDB_MAP_RESIZED,

        // Operation and DB incompatible, or DB flags changed
        c.MDB_INCOMPATIBLE => Error.MDB_INCOMPATIBLE,

        // Invalid reuse of reader locktable slot
        c.MDB_BAD_RSLOT => Error.MDB_BAD_RSLOT,

        // Transaction must abort, has a child, or is invalid
        c.MDB_BAD_TXN => Error.MDB_BAD_TXN,

        // Unsupported size of key/DB name/data, or wrong DUPFIXED size
        c.MDB_BAD_VALSIZE => Error.MDB_BAD_VALSIZE,

        // The specified DBI handle was closed/changed unexpectedly
        c.MDB_BAD_DBI => Error.MDB_BAD_DBI,

        c.MDB_PROBLEM => Error.MDB_PROBLEM,
        c.MDB_BAD_CHECKSUM => Error.MDB_BAD_CHECKSUM,
        c.MDB_CRYPTO_FAIL => Error.MDB_CRYPTO_FAIL,
        c.MDB_ENV_ENCRYPTION => Error.MDB_ENV_ENCRYPTION,
        c.MDB_TXN_PENDING => Error.MDB_TXN_PENDING,
        c.MDB_CANT_ROLLBACK => Error.MDB_CANT_ROLLBACK,
        c.MDB_DBIS_BUSY => Error.MDB_DBIS_BUSY,
        c.MDB_SHORT_WRITE => Error.MDB_SHORT_WRITE,
        c.MDB_ENV_BUSY => Error.MDB_ENV_BUSY,
        c.MDB_IS_READONLY => Error.MDB_IS_READONLY,
        c.MDB_ADDR_BUSY => Error.MDB_ADDR_BUSY,

        @backingInt(std.posix.E.INVAL) => Error.INVAL,
        @backingInt(std.posix.E.ACCES) => Error.ACCES,
        @backingInt(std.posix.E.NOMEM) => Error.NOMEM,
        @backingInt(std.posix.E.NOENT) => Error.NOENT,
        @backingInt(std.posix.E.AGAIN) => Error.AGAIN,
        @backingInt(std.posix.E.NOSPC) => Error.NOSPC,
        @backingInt(std.posix.E.BUSY) => Error.BUSY,
        @backingInt(std.posix.E.INTR) => Error.INTR,
        @backingInt(std.posix.E.PIPE) => Error.PIPE,
        @backingInt(std.posix.E.IO) => Error.IO,

        else => Error.MDB_UNKNOWN_ERROR,
    };
}
