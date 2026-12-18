const std = @import("std");
const lmdb = @import("lmdb");

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len != 4) return error.InvalidArguments;
    const mode = args[1];
    const amount = try std.fmt.parseInt(u32, args[3], 10);
    const env = try lmdb.Environment.init(args[2], .{});
    defer env.deinit();
    if (std.mem.eql(u8, mode, "verify")) {
        const txn = try env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();
        if ((try env.stat()).entries != 128) return error.PartialTransaction;
        for (0..128) |i| {
            var key: [4]u8 = undefined;
            std.mem.writeInt(u32, &key, @intCast(i), .big);
            const bytes = (try txn.get(&key)) orelse return error.MissingKey;
            if (bytes.len != 4 or std.mem.readInt(u32, bytes[0..4], .big) != amount) return error.PartialTransaction;
        }
        return;
    }
    const txn = try env.transaction(.{ .mode = .ReadWrite });
    const initial = std.mem.eql(u8, mode, "init");
    const committed = std.mem.eql(u8, mode, "committed");
    if (!initial and !committed and !std.mem.eql(u8, mode, "pending")) return error.InvalidArguments;
    const count: usize = if (initial or committed) 128 else amount;
    for (0..count) |i| {
        var key: [4]u8 = undefined;
        var val: [4]u8 = undefined;
        std.mem.writeInt(u32, &key, @intCast(i), .big);
        std.mem.writeInt(u32, &val, if (initial) 0 else 1, .big);
        try txn.set(&key, &val);
    }
    if (initial or committed) try txn.commit();
    if (initial) return;
    try std.Io.File.stdout().writeStreamingAll(init.io, "READY\n");
    // Parent kills this process at an acknowledged checkpoint. No cleanup runs.
    while (true) try std.Io.sleep(init.io, .fromSeconds(60), .awake);
}
