const std = @import("std");
const lmdb = @import("lmdb");
const t = std.testing;

fn open(dir: std.Io.Dir, options: lmdb.Environment.Options) !lmdb.Environment {
    var buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const len = try dir.realPath(t.io, &buf);
    buf[len] = 0;
    return lmdb.Environment.init(buf[0..len :0], options);
}

test "bulk failed commit consumes transaction and discards pending count" {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp.dir, .{ .map_size = 64 * 1024 });
    defer env.deinit();
    var loader = lmdb.BulkLoader.init(env, .{});
    defer loader.deinit();
    try loader.put("pending", "discarded");
    const huge = try t.allocator.alloc(u8, 1024 * 1024);
    defer t.allocator.free(huge);
    @memset(huge, 42);
    try t.expectError(error.MDB_MAP_FULL, loader.put("too-big", huge));
    try t.expectError(error.MDB_BAD_TXN, loader.flush());
    try t.expect(loader.current_txn == null);
    try t.expect(loader.current_db == null);
    try t.expectEqual(@as(usize, 0), loader.state.count);
    // A new transaction must be usable; no double abort or stranded writer lock.
    try loader.put("recovered", "ok");
    try t.expectEqual(@as(usize, 1), try loader.finish());
    const read = try env.transaction(.{ .mode = .ReadOnly });
    defer read.abort();
    try t.expect(try read.get("pending") == null);
    try t.expectEqualStrings("ok", (try read.get("recovered")).?);
}

fn allocationScenario(allocator: std.mem.Allocator) !void {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp.dir, .{ .no_sync = true });
    defer env.deinit();
    var loader = lmdb.BulkLoader.SortedLoader.init(env, allocator, 2);
    defer loader.deinit();
    try loader.put("a", "one");
    try loader.put("b", "two");
    try loader.put("c", "three");
    try t.expectEqual(@as(usize, 3), try loader.finish());
}

test "sorted loader every allocation failure is leak free" {
    try t.checkAllAllocationFailures(t.allocator, allocationScenario, .{});
}

test "reader exhaustion releases slots for reuse" {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp.dir, .{ .no_tls = true, .max_readers = 2 });
    defer env.deinit();
    const first = try env.transaction(.{ .mode = .ReadOnly });
    const second = try env.transaction(.{ .mode = .ReadOnly });
    try t.expectError(error.MDB_READERS_FULL, env.transaction(.{ .mode = .ReadOnly }));
    first.abort();
    second.abort();
    const again = try env.transaction(.{ .mode = .ReadOnly });
    again.abort();
}

const Reader = struct {
    env: lmdb.Environment,
    done: *std.atomic.Value(bool),
    failed: *std.atomic.Value(bool),
    reads: *std.atomic.Value(usize),

    fn run(self: Reader) void {
        self.check() catch {
            self.failed.store(true, .release);
        };
    }
    fn check(self: Reader) !void {
        while (!self.done.load(.acquire)) {
            const txn = try self.env.transaction(.{ .mode = .ReadOnly });
            defer txn.abort();
            const a = (try txn.get("a")).?;
            const b = (try txn.get("b")).?;
            try t.expectEqualSlices(u8, a, b);
            _ = self.reads.fetchAdd(1, .monotonic);
        }
    }
};

test "native concurrent readers never see a torn write transaction" {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp.dir, .{ .no_tls = true, .no_sync = true });
    defer env.deinit();
    const initial = try env.transaction(.{ .mode = .ReadWrite });
    try initial.set("a", "initial");
    try initial.set("b", "initial");
    try initial.commit();
    var done = std.atomic.Value(bool).init(false);
    var failed = std.atomic.Value(bool).init(false);
    var reads = std.atomic.Value(usize).init(0);
    var threads: [4]std.Thread = undefined;
    var spawned: usize = 0;
    defer {
        done.store(true, .release);
        for (threads[0..spawned]) |thread| thread.join();
    }
    for (&threads) |*thread| {
        thread.* = try std.Thread.spawn(.{}, Reader.run, .{Reader{ .env = env, .done = &done, .failed = &failed, .reads = &reads }});
        spawned += 1;
    }
    for (0..1000) |i| {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        var bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &bytes, i, .big);
        {
            errdefer txn.abort();
            try txn.set("a", &bytes);
            try txn.set("b", &bytes);
        }
        try txn.commit();
    }
    done.store(true, .release);
    for (threads[0..spawned]) |thread| thread.join();
    spawned = 0;
    try t.expect(!failed.load(.acquire));
    try t.expect(reads.load(.monotonic) > 0);
}

test "saved cursor resize history" {
    try @import("state_machine.zig").run(@embedFile("corpus/cursor-resize.bin"));
}

test "cursor resize preserves dynamically sized maximum keys" {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp.dir, .{});
    defer env.deinit();
    const k = try t.allocator.alloc(u8, env.maxKeySize());
    defer t.allocator.free(k);
    @memset(k, 'k');
    const txn = try env.transaction(.{ .mode = .ReadWrite });
    defer txn.abort();
    try txn.set(k, "short");
    try txn.set("neighbor", "another value");
    const cursor = try txn.cursor();
    defer cursor.deinit();
    try cursor.goToKey(k);
    try cursor.setCurrentValue("a much longer replacement value that moves page contents");
    try t.expectEqualStrings("a much longer replacement value that moves page contents", (try txn.get(k)).?);
    try cursor.setCurrentValue("");
    try t.expectEqualStrings("", (try txn.get(k)).?);
}
