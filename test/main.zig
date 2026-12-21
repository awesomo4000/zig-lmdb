const std = @import("std");
const expect = std.testing.expect;
const expectEqual = std.testing.expectEqual;
const expectEqualSlices = std.testing.expectEqualSlices;

const lmdb = @import("lmdb");
const utils = @import("utils.zig");
const compare = @import("compare.zig");
const edge_cases = @import("edge_cases.zig");

const allocator = std.testing.allocator;

var path_buffer: [std.Io.Dir.max_path_bytes]u8 = undefined;

fn open(tmp: std.testing.TmpDir, options: lmdb.Environment.Options) !lmdb.Environment {
    const path_len = (try std.fmt.bufPrint(&path_buffer, ".zig-cache/tmp/{s}", .{tmp.sub_path})).len;
    path_buffer[path_len] = 0;
    return try lmdb.Environment.init(path_buffer[0..path_len :0], options);
}

test "shared statistics types and named database counts" {
    comptime {
        if (lmdb.Stat != lmdb.Environment.Stat or lmdb.Stat != lmdb.Database.Stat)
            @compileError("Stat compatibility aliases must name the same type");
    }
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp, .{ .max_dbs = 2 });
    defer env.deinit();
    {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        var consumed = false;
        defer if (!consumed) txn.abort();
        const a = try txn.database("a", .{ .create = true });
        const b = try txn.database("b", .{ .create = true });
        try a.set("a", "first");
        try a.set("b", "second");
        try a.set("c", "third");
        try a.set("a", "replacement");
        try b.set("a", "only");
        consumed = true;
        try txn.commit();
    }
    const env_stat: lmdb.Stat = try env.stat();
    try expectEqual(@as(usize, 2), env_stat.entries);
    const reader = try env.transaction(.{ .mode = .ReadOnly });
    defer reader.abort();
    const a_stat: lmdb.Database.Stat = try (try reader.database("a", .{})).stat();
    const b_stat: lmdb.Environment.Stat = try (try reader.database("b", .{})).stat();
    try expectEqual(@as(usize, 3), a_stat.entries);
    try expectEqual(@as(usize, 1), b_stat.entries);
    try expectEqual(env_stat.psize, a_stat.psize);
    try expectEqual(env_stat.psize, b_stat.psize);
}

test "basic operations" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const env = try open(tmp, .{});
    defer env.deinit();

    {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        errdefer txn.abort();

        try txn.set("x", "foo");
        try txn.set("y", "bar");
        try txn.set("z", "baz");

        try txn.commit();
    }

    {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        errdefer txn.abort();

        try txn.delete("y");
        try txn.set("x", "FOO");

        try txn.commit();
    }

    {
        const txn = try env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();

        try utils.expectEqualEntries(try txn.database(null, .{}), &.{
            .{ "x", "FOO" },
            .{ "z", "baz" },
        });
    }
}

test "multiple named databases" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const env = try open(tmp, .{ .max_dbs = 2 });
    defer env.deinit();

    {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        errdefer txn.abort();

        const db = try txn.database("a", .{ .create = true });
        try db.set("x", "foo");

        try txn.commit();
    }

    {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        errdefer txn.abort();

        const db = try txn.database("b", .{ .create = true });
        try db.set("x", "bar");

        try txn.commit();
    }

    {
        const txn = try env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();

        const db = try txn.database("a", .{});
        try utils.expectEqualKeys(try db.get("x"), "foo");
    }

    {
        const txn = try env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();

        const db = try txn.database("b", .{});
        try utils.expectEqualKeys(try db.get("x"), "bar");
    }
}

test "compareEntries" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const env_a = try open(tmp, .{});
    defer env_a.deinit();

    {
        const txn = try env_a.transaction(.{ .mode = .ReadWrite });
        errdefer txn.abort();

        try txn.set("x", "foo");
        try txn.set("y", "bar");
        try txn.set("z", "baz");

        try txn.commit();
    }

    var tmp_b = std.testing.tmpDir(.{});
    defer tmp_b.cleanup();
    const env_b = try open(tmp_b, .{});
    defer env_b.deinit();

    {
        const txn = try env_b.transaction(.{ .mode = .ReadWrite });
        errdefer txn.abort();

        try txn.set("y", "bar");
        try txn.set("z", "qux");
        try txn.commit();
    }

    try expectEqual(try compare.compareEnvironments(env_a, env_b, null, .{}), 2);
    try expectEqual(try compare.compareEnvironments(env_b, env_a, null, .{}), 2);

    {
        const txn = try env_b.transaction(.{ .mode = .ReadWrite });
        errdefer txn.abort();

        try txn.set("x", "foo");
        try txn.set("z", "baz");
        try txn.commit();
    }

    try expectEqual(try compare.compareEnvironments(env_a, env_b, null, .{}), 0);
    try expectEqual(try compare.compareEnvironments(env_b, env_a, null, .{}), 0);
}

test "set empty value" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const env = try open(tmp, .{});
    defer env.deinit();

    const txn = try env.transaction(.{ .mode = .ReadWrite });
    defer txn.abort();

    try txn.set("a", "");

    if (try txn.get("a")) |value| {
        try expect(value.len == 0);
    } else {
        return error.KeyNotFound;
    }
}

test "Environment.stat" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const env = try open(tmp, .{});
    defer env.deinit();

    {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        errdefer txn.abort();

        try txn.set("a", "foo");
        try txn.set("b", "bar");
        try txn.set("c", "baz");
        try txn.set("a", "aaa");
        try txn.commit();
    }

    {
        const stat = try env.stat();
        try expectEqual(@as(usize, 3), stat.entries);
    }

    {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        errdefer txn.abort();

        try txn.delete("c");
        try txn.commit();
    }

    {
        const stat = try env.stat();
        try expectEqual(@as(usize, 2), stat.entries);
    }
}

test "Cursor.deleteCurrentKey()" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const env = try open(tmp, .{});
    defer env.deinit();

    {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        defer txn.abort();

        try txn.set("a", "foo");
        try txn.set("b", "bar");
        try txn.set("c", "baz");
        try txn.set("d", "qux");

        {
            const cursor = try txn.cursor();
            defer cursor.deinit();

            try cursor.goToKey("c");
            try expectEqualSlices(u8, try cursor.getCurrentValue(), "baz");
            try cursor.deleteCurrentKey();
            try expectEqualSlices(u8, try cursor.getCurrentKey(), "d");
            try utils.expectEqualKeys(try cursor.goToPrevious(), "b");
        }

        try utils.expectEqualEntries(try txn.database(null, .{}), &.{
            .{ "a", "foo" },
            .{ "b", "bar" },
            .{ "d", "qux" },
        });
    }
}

test "Cursor.seek" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const env = try open(tmp, .{});
    defer env.deinit();

    {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        defer txn.abort();

        try txn.set("a", "foo");
        try txn.set("aa", "bar");
        try txn.set("ab", "baz");
        try txn.set("abb", "qux");

        const cursor = try txn.cursor();
        defer cursor.deinit();

        try utils.expectEqualKeys(try cursor.seek("aba"), "abb");
        try expectEqual(try cursor.seek("b"), null);
    }
}

test "parent transactions" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const env = try open(tmp, .{});
    defer env.deinit();

    const parent_txn = try env.transaction(.{ .mode = .ReadWrite });
    defer parent_txn.abort();

    try parent_txn.set("a", "foo");
    try parent_txn.set("b", "bar");
    try parent_txn.set("c", "baz");

    {
        const child_txn = try env.transaction(.{ .mode = .ReadWrite, .parent = parent_txn });
        errdefer child_txn.abort();

        try child_txn.delete("c");
        try child_txn.commit();
    }

    try expectEqual(@as(?[]const u8, null), try parent_txn.get("c"));

    {
        const child_txn = try env.transaction(.{ .mode = .ReadWrite, .parent = parent_txn });
        defer child_txn.abort();

        try child_txn.set("c", "baz");
    }

    try expectEqual(@as(?[]const u8, null), try parent_txn.get("c"));
}

test "resize map" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var map_size: usize = 64 * 4096;

    const env = try open(tmp, .{ .map_size = map_size });
    defer env.deinit();

    var i: u32 = 0;
    while (i < 10000) : (i += 1) {
        setEntry(env, i) catch |err| {
            if (err == lmdb.Error.MDB_MAP_FULL) {
                map_size = 2 * map_size;
                try env.resize(map_size);
                try setEntry(env, i);
            } else {
                return err;
            }
        };
    }

    const stat = try env.stat();
    try expectEqual(@as(usize, 10000), stat.entries);
}

fn setEntry(env: lmdb.Environment, i: u32) !void {
    var key: [4]u8 = undefined;
    var value: [32]u8 = undefined;

    const txn = try env.transaction(.{ .mode = .ReadWrite });
    std.mem.writeInt(u32, &key, i, .big);
    std.crypto.hash.Blake3.hash(&key, &value, .{});
    txn.set(&key, &value) catch |err| {
        txn.abort();
        return err;
    };

    try txn.commit();
}

test "DUPSORT basic operations" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const env = try open(tmp, .{ .max_dbs = 1 });
    defer env.deinit();

    // Insert multiple values per key
    {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        errdefer txn.abort();

        const db = try txn.database("dupsort", .{ .dup_sort = true, .create = true });

        // Add multiple values for key "a"
        try db.set("a", "value1");
        try db.set("a", "value2");
        try db.set("a", "value3");

        // Add values for key "b"
        try db.set("b", "only_one");

        try txn.commit();
    }

    // Read back with cursor
    {
        const txn = try env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();

        const db = try txn.database("dupsort", .{ .dup_sort = true });
        var cursor = try db.cursor();
        defer cursor.deinit();

        // Seek to key "a" and iterate all values
        var values: std.ArrayList([]const u8) = .empty;
        defer values.deinit(allocator);

        var value = try cursor.goToKeyValue("a");
        while (value) |v| {
            try values.append(allocator, v);
            value = try cursor.goToNextDup();
        }

        try expectEqual(@as(usize, 3), values.items.len);
        try expectEqualSlices(u8, "value1", values.items[0]);
        try expectEqualSlices(u8, "value2", values.items[1]);
        try expectEqualSlices(u8, "value3", values.items[2]);

        // Check key "b"
        const b_value = try cursor.goToKeyValue("b");
        try expect(b_value != null);
        try expectEqualSlices(u8, "only_one", b_value.?);

        // No more dups for "b"
        try expectEqual(@as(?[]const u8, null), try cursor.goToNextDup());
    }
}

test "DUPSORT countDuplicates" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const env = try open(tmp, .{ .max_dbs = 1 });
    defer env.deinit();

    {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        errdefer txn.abort();

        const db = try txn.database("dupsort", .{ .dup_sort = true, .create = true });

        try db.set("key", "a");
        try db.set("key", "b");
        try db.set("key", "c");
        try db.set("key", "d");
        try db.set("key", "e");

        try txn.commit();
    }

    {
        const txn = try env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();

        const db = try txn.database("dupsort", .{ .dup_sort = true });
        var cursor = try db.cursor();
        defer cursor.deinit();

        _ = try cursor.goToKeyValue("key");
        const count = try cursor.countDuplicates();
        try expectEqual(@as(usize, 5), count);
    }
}

test "DUPSORT goToNextNoDup" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const env = try open(tmp, .{ .max_dbs = 1 });
    defer env.deinit();

    {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        errdefer txn.abort();

        const db = try txn.database("dupsort", .{ .dup_sort = true, .create = true });

        try db.set("a", "1");
        try db.set("a", "2");
        try db.set("a", "3");
        try db.set("b", "x");
        try db.set("b", "y");
        try db.set("c", "only");

        try txn.commit();
    }

    {
        const txn = try env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();

        const db = try txn.database("dupsort", .{ .dup_sort = true });
        var cursor = try db.cursor();
        defer cursor.deinit();

        // Start at first entry
        _ = try cursor.goToFirst();

        var keys: std.ArrayList([]const u8) = .empty;
        defer keys.deinit(allocator);

        const first = try cursor.getCurrentEntry();
        try keys.append(allocator, first.key);

        // Skip to next unique key
        while (try cursor.goToNextNoDup()) |entry| {
            try keys.append(allocator, entry.key);
        }

        try expectEqual(@as(usize, 3), keys.items.len);
        try expectEqualSlices(u8, "a", keys.items[0]);
        try expectEqualSlices(u8, "b", keys.items[1]);
        try expectEqualSlices(u8, "c", keys.items[2]);
    }
}

// Run edge case tests
test {
    _ = edge_cases;
    _ = @import("failures.zig");
}
test "abort rolls back updates and deletes" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp, .{});
    defer env.deinit();
    {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        try txn.set("keep", "original");
        try txn.commit();
    }
    {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        defer txn.abort();
        try txn.delete("keep");
        try txn.set("new", "discard");
    }
    const txn = try env.transaction(.{ .mode = .ReadOnly });
    defer txn.abort();
    try utils.expectEqualKeys(try txn.get("keep"), "original");
    try utils.expectEqualKeys(try txn.get("new"), null);
    try std.testing.expectError(error.MDB_IS_READONLY, txn.set("keep", "forbidden"));
    try std.testing.expectError(error.MDB_IS_READONLY, txn.delete("keep"));
}

test "read only reopen and environment info" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    {
        const env = try open(tmp, .{ .max_readers = 32 });
        defer env.deinit();
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        try txn.set("persist", "value");
        try txn.commit();
        try env.sync();
        const info = try env.info();
        try expectEqual(@as(u32, 32), info.max_readers);
        try expect(info.map_size >= 10 * 1024 * 1024);
    }
    const env = try open(tmp, .{ .read_only = true });
    defer env.deinit();
    try std.testing.expectError(error.MDB_IS_READONLY, env.transaction(.{ .mode = .ReadWrite }));
    const txn = try env.transaction(.{ .mode = .ReadOnly });
    defer txn.abort();
    try utils.expectEqualKeys(try txn.get("persist"), "value");
}

test "conditional inserts and cursor updates" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp, .{});
    defer env.deinit();
    const txn = try env.transaction(.{ .mode = .ReadWrite });
    defer txn.abort();
    const db = try txn.database(null, .{});
    try expect(try db.setNoOverwrite("a", "first"));
    try expect(!try db.setNoOverwrite("a", "second"));
    try utils.expectEqualKeys(try db.get("a"), "first");
    try std.testing.expectError(error.MDB_NOTFOUND, db.delete("missing"));
    const cursor = try db.cursor();
    defer cursor.deinit();
    try cursor.goToKey("a");
    try cursor.setCurrentValue("updated");
    try utils.expectEqualKeys(try db.get("a"), "updated");
    try expectEqual(@as(usize, 1), (try db.stat()).entries);
    try std.testing.expectError(error.MDB_NOTFOUND, cursor.goToKey("missing"));
}

test "duplicate reverse navigation and conditional insertion" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp, .{ .max_dbs = 1 });
    defer env.deinit();
    const txn = try env.transaction(.{ .mode = .ReadWrite });
    defer txn.abort();
    const db = try txn.database("dup", .{ .create = true, .dup_sort = true, .dup_fixed = true });
    try expect(try db.setNoDupData("a", "1"));
    try expect(!try db.setNoDupData("a", "1"));
    try expect(try db.setNoDupData("a", "2"));
    try db.set("b", "3");
    const cursor = try db.cursor();
    defer cursor.deinit();
    try utils.expectEqualKeys(try cursor.goToKeyValue("a"), "1");
    try utils.expectEqualKeys(try cursor.goToLastDup(), "2");
    try utils.expectEqualKeys(try cursor.goToPrevDup(), "1");
    try utils.expectEqualKeys(try cursor.goToPrevDup(), null);
    try utils.expectEqualKeys(try cursor.goToFirstDup(), "1");
    _ = try cursor.goToLast();
    const previous = (try cursor.goToPrevNoDup()).?;
    try expectEqualSlices(u8, "a", previous.key);
    try expect(try cursor.goToPrevNoDup() == null);
    try utils.expectEqualKeys(try cursor.goToKeyValue("missing"), null);
}

test "bulk batches commit and pending data aborts" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp, .{});
    defer env.deinit();
    {
        var loader = lmdb.BulkLoader.init(env, .{ .batch_size = 2 });
        defer loader.deinit();
        try loader.put("a", "1");
        try loader.put("b", "2");
        try loader.put("c", "discard");
    }
    const txn = try env.transaction(.{ .mode = .ReadOnly });
    defer txn.abort();
    try utils.expectEqualKeys(try txn.get("a"), "1");
    try utils.expectEqualKeys(try txn.get("b"), "2");
    try utils.expectEqualKeys(try txn.get("c"), null);
}

test "sorted loader rejects disorder and recovers from allocation failure" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp, .{});
    defer env.deinit();
    var failing = std.testing.FailingAllocator.init(allocator, .{ .fail_index = 1 });
    var loader = lmdb.BulkLoader.SortedLoader.init(env, failing.allocator(), 2);
    defer loader.deinit();
    try loader.put("a", "1");
    try std.testing.expectError(error.KeysNotSorted, loader.put("a", "duplicate"));
    try std.testing.expectError(error.OutOfMemory, loader.put("b", "2"));
    failing.fail_index = std.math.maxInt(usize);
    try loader.put("b", "2");
    try expectEqual(@as(usize, 2), try loader.finish());
    try expectEqual(@as(usize, 0), try loader.finish());
}

test "deterministic mixed operations match an in memory model" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp, .{});
    defer env.deinit();
    var model: [64]?u32 = @splat(null);
    var prng = std.Random.DefaultPrng.init(0x1ddb);
    const random = prng.random();
    for (0..40) |batch| {
        var pending = model;
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        for (0..50) |_| {
            const index = random.uintLessThan(u8, 64);
            const key = [1]u8{index};
            if (random.boolean()) {
                const value = random.int(u32);
                var bytes: [4]u8 = undefined;
                std.mem.writeInt(u32, &bytes, value, .big);
                try txn.set(&key, &bytes);
                pending[index] = value;
            } else {
                if (pending[index] != null) try txn.delete(&key) else try std.testing.expectError(error.MDB_NOTFOUND, txn.delete(&key));
                pending[index] = null;
            }
        }
        if (batch % 3 == 0) txn.abort() else {
            try txn.commit();
            model = pending;
        }
        const reader = try env.transaction(.{ .mode = .ReadOnly });
        defer reader.abort();
        var count: usize = 0;
        for (model, 0..) |expected, index| {
            const value = try reader.get(&.{@intCast(index)});
            if (expected) |v| {
                count += 1;
                try expect(value != null);
                try expectEqual(v, std.mem.readInt(u32, value.?[0..4], .big));
            } else try expect(value == null);
        }
        try expectEqual(count, (try (try reader.database(null, .{})).stat()).entries);
    }
}

test "bulk no overwrite preserves values across batches" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp, .{});
    defer env.deinit();
    var loader = lmdb.BulkLoader.init(env, .{ .batch_size = 2, .no_overwrite = true });
    defer loader.deinit();
    try loader.put("a", "original");
    try loader.put("a", "ignored");
    try loader.put("b", "second");
    // The count records accepted put calls, including skipped duplicates.
    try expectEqual(@as(usize, 3), try loader.finish());
    try expectEqual(@as(usize, 0), try loader.finish());
    const txn = try env.transaction(.{ .mode = .ReadOnly });
    defer txn.abort();
    try utils.expectEqualKeys(try txn.get("a"), "original");
    try utils.expectEqualKeys(try txn.get("b"), "second");
}

test "sorted loader failed insertion leaves ordering unchanged" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp, .{});
    defer env.deinit();
    var loader = lmdb.BulkLoader.SortedLoader.init(env, allocator, 2);
    defer loader.deinit();
    try loader.put("a", "1");
    const oversized = try allocator.alloc(u8, env.maxKeySize() + 1);
    defer allocator.free(oversized);
    @memset(oversized, 'z');
    try std.testing.expectError(error.MDB_BAD_VALSIZE, loader.put(oversized, "invalid"));
    try loader.put("b", "2");
    try expectEqual(@as(usize, 2), try loader.finish());
    const txn = try env.transaction(.{ .mode = .ReadOnly });
    defer txn.abort();
    try utils.expectEqualKeys(try txn.get("b"), "2");
}

test "named database limits and missing names" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const env = try open(tmp, .{ .max_dbs = 1 });
    defer env.deinit();
    const txn = try env.transaction(.{ .mode = .ReadWrite });
    defer txn.abort();
    try std.testing.expectError(error.MDB_NOTFOUND, txn.database("absent", .{}));
    _ = try txn.database("first", .{ .create = true });
    try std.testing.expectError(error.MDB_DBS_FULL, txn.database("second", .{ .create = true }));
}
