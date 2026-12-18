const std = @import("std");
const lmdb = @import("lmdb");
const t = std.testing;

fn open(tmp: std.testing.TmpDir, options: lmdb.Environment.Options) !lmdb.Environment {
    var buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const len = (try std.fmt.bufPrint(&buf, ".zig-cache/tmp/{s}", .{tmp.sub_path})).len;
    buf[len] = 0;
    return lmdb.Environment.init(buf[0..len :0], options);
}

test "bulk failed commit consumes transaction and discards pending count" {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp, .{ .map_size = 64 * 1024 });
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
    const env = try open(tmp, .{ .no_sync = true });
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
    const env = try open(tmp, .{ .no_tls = true, .max_readers = 2 });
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
    started: *std.atomic.Value(usize),

    fn run(self: Reader) void {
        self.snapshot() catch |err| {
            std.debug.print("reader startup failed: {s}\n", .{@errorName(err)});
            self.failed.store(true, .release);
            _ = self.started.fetchAdd(1, .release);
            return;
        };
        _ = self.started.fetchAdd(1, .release);
        while (!self.done.load(.acquire)) self.snapshot() catch |err| {
            std.debug.print("reader snapshot failed: {s}\n", .{@errorName(err)});
            self.failed.store(true, .release);
            return;
        };
    }
    fn snapshot(self: Reader) !void {
        const txn = try self.env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();
        const a = (try txn.get("a")).?;
        const b = (try txn.get("b")).?;
        try t.expectEqualSlices(u8, a, b);
        _ = self.reads.fetchAdd(1, .monotonic);
    }
};

test "native concurrent readers never see a torn write transaction" {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    // Readers can retain old pages while a fast writer advances. Leave room for
    // all 1,000 versions on hosts with larger pages; map-full has its own tests.
    const env = try open(tmp, .{ .no_tls = true, .no_sync = true, .map_size = 256 * 1024 * 1024 });
    defer env.deinit();
    const initial = try env.transaction(.{ .mode = .ReadWrite });
    try initial.set("a", "initial");
    try initial.set("b", "initial");
    try initial.commit();
    var done = std.atomic.Value(bool).init(false);
    var failed = std.atomic.Value(bool).init(false);
    var reads = std.atomic.Value(usize).init(0);
    var started = std.atomic.Value(usize).init(0);
    var threads: [4]std.Thread = undefined;
    var spawned: usize = 0;
    defer {
        done.store(true, .release);
        for (threads[0..spawned]) |thread| thread.join();
    }
    for (&threads) |*thread| {
        thread.* = try std.Thread.spawn(.{}, Reader.run, .{Reader{ .env = env, .done = &done, .failed = &failed, .reads = &reads, .started = &started }});
        spawned += 1;
    }
    // A fast writer must not finish before the OS schedules any reader.
    while (started.load(.acquire) != threads.len) std.Thread.yield() catch {};
    try t.expect(!failed.load(.acquire));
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
        if (i % 100 == 0) {
            const before = reads.load(.monotonic);
            while (reads.load(.monotonic) == before and !failed.load(.acquire)) std.Thread.yield() catch {};
            try t.expect(!failed.load(.acquire));
        }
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
    const env = try open(tmp, .{});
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
