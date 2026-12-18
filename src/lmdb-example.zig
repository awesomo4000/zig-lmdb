const std = @import("std");
const lmdb = @import("lmdb");

pub fn main(init: std.process.Init) !void {
    try std.Io.Dir.cwd().createDirPath(init.io, "data");
    const env = try lmdb.Environment.init("data", .{});
    defer env.deinit();

    const txn = try lmdb.Transaction.init(env, .{ .mode = .ReadWrite });
    {
        errdefer txn.abort();
        try txn.set("aaa", "foo");
        try txn.set("bbb", "bar");
    }
    // Commit consumes the transaction even on failure.
    try txn.commit();
}
