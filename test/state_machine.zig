//! Bounded, replayable operation histories against an independent value model.
//! Uses real LMDB with durability disabled for throughput, not simulated disk I/O.
const std = @import("std");
const lmdb = @import("lmdb");
const t = std.testing;
const key_count = 32;
const Value = struct {
    bytes: [64]u8,
    len: usize,
    fn slice(self: *const Value) []const u8 {
        return self.bytes[0..self.len];
    }
};
const Model = [key_count]?Value;
const DupModel = [16][16]bool;

fn key(index: usize) [3]u8 {
    return .{ 0, @intCast(index), 255 };
}

fn value(a: u8, b: u8) Value {
    var v: Value = .{ .bytes = undefined, .len = a % 65 };
    for (&v.bytes, 0..) |*byte, i| byte.* = b +% @as(u8, @intCast(i));
    return v;
}

fn check(db: lmdb.Database, model: *const Model) !void {
    const cursor = try db.cursor();
    defer cursor.deinit();
    var found = try cursor.goToFirst();
    var count: usize = 0;
    for (model, 0..) |item, i| {
        const actual = try db.get(&key(i));
        if (item) |v| {
            if (actual == null) std.debug.print("missing model key {d}\n", .{i});
            try t.expect(actual != null);
            try t.expectEqualSlices(u8, v.slice(), actual.?);
            try t.expect(found != null);
            try t.expectEqualSlices(u8, &key(i), found.?);
            try t.expectEqualSlices(u8, v.slice(), try cursor.getCurrentValue());
            found = try cursor.goToNext();
            count += 1;
        } else try t.expect(actual == null);
    }
    try t.expect(found == null);
    try t.expectEqual(count, (try db.stat()).entries);
    found = try cursor.goToLast();
    var i: usize = key_count;
    while (i > 0) {
        i -= 1;
        if (model[i] != null) {
            try t.expect(found != null);
            try t.expectEqualSlices(u8, &key(i), found.?);
            found = try cursor.goToPrevious();
        }
    }
    try t.expect(found == null);
}

fn checkDups(db: lmdb.Database, model: *const DupModel) !void {
    const cursor = try db.cursor();
    defer cursor.deinit();
    var total: usize = 0;
    for (model, 0..) |values, k| {
        var actual = try cursor.goToKeyValue(&.{@intCast(k)});
        var count: usize = 0;
        for (values, 0..) |present, v| {
            if (!present) continue;
            try t.expect(actual != null);
            try t.expectEqualSlices(u8, &.{@intCast(v)}, actual.?);
            count += 1;
            actual = try cursor.goToNextDup();
        }
        try t.expect(actual == null);
        if (count > 0) {
            _ = try cursor.goToKeyValue(&.{@intCast(k)});
            try t.expectEqual(count, try cursor.countDuplicates());
        }
        total += count;
    }
    try t.expectEqual(total, (try db.stat()).entries);
}

pub fn run(input: []const u8) !void {
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const n = (try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path})).len;
    path_buf[n] = 0;
    const path = path_buf[0..n :0];
    const options: lmdb.Environment.Options = .{ .max_dbs = 2, .no_tls = true, .no_sync = true, .map_size = 1024 * 1024 };
    var env = try lmdb.Environment.init(path, options);
    defer env.deinit();
    {
        const init = try env.transaction(.{ .mode = .ReadWrite });
        {
            errdefer init.abort();
            _ = try init.database("data", .{ .create = true });
            _ = try init.database("dups", .{ .create = true, .dup_sort = true, .dup_fixed = true });
        }
        try init.commit();
    }
    var committed: Model = @splat(null);
    var pending = committed;
    var committed_dups: DupModel = @splat(@splat(false));
    var pending_dups = committed_dups;
    var writer: ?lmdb.Transaction = null;
    defer if (writer) |txn| txn.abort();
    var snapshot: ?lmdb.Transaction = null;
    defer if (snapshot) |txn| txn.abort();
    var snapshot_model = committed;
    var snapshot_dups = committed_dups;
    var offset: usize = 0;
    errdefer std.debug.print("state-machine failure at byte {d}; input={x}\n", .{ offset, input });
    while (offset + 4 <= input.len) : (offset += 4) {
        const op = input[offset] % 20;
        const index = input[offset + 1] % key_count;
        errdefer std.debug.print("operation={d} key={d} offset={d}\n", .{ op, index, offset });
        const k = key(index);
        const v = value(input[offset + 2], input[offset + 3]);
        if (writer == null) {
            writer = try env.transaction(.{ .mode = .ReadWrite });
            pending = committed;
            pending_dups = committed_dups;
        }
        const txn = writer.?;
        const db = try txn.database("data", .{});
        switch (op) {
            0 => {
                try db.set(&k, v.slice());
                pending[index] = v;
            },
            1 => {
                if (pending[index] != null) try db.delete(&k) else try t.expectError(error.MDB_NOTFOUND, db.delete(&k));
                pending[index] = null;
            },
            2 => {
                try t.expectEqual(pending[index] == null, try db.setNoOverwrite(&k, v.slice()));
                if (pending[index] == null) pending[index] = v;
            },
            3 => {
                var append_ok = true;
                for (pending[index..]) |item| if (item != null) {
                    append_ok = false;
                };
                if (append_ok) {
                    try db.append(&k, v.slice());
                    pending[index] = v;
                } else try t.expectError(error.MDB_KEYEXIST, db.append(&k, v.slice()));
            },
            4, 5, 6 => {
                const cursor = try db.cursor();
                defer cursor.deinit();
                if (op == 6) {
                    const actual = try cursor.seek(&k);
                    var expected: ?usize = null;
                    for (index..key_count) |i| {
                        if (pending[i] != null) {
                            expected = i;
                            break;
                        }
                    }
                    if (expected) |i| {
                        try t.expect(actual != null);
                        try t.expectEqualSlices(u8, &key(i), actual.?);
                    } else try t.expect(actual == null);
                } else if (pending[index] != null) {
                    try cursor.goToKey(&k);
                    if (op == 4) {
                        try cursor.setCurrentValue(v.slice());
                        pending[index] = v;
                    } else {
                        try cursor.deleteCurrentKey();
                        pending[index] = null;
                    }
                } else try t.expectError(error.MDB_NOTFOUND, cursor.goToKey(&k));
            },
            7, 8 => {
                const child = try env.transaction(.{ .mode = .ReadWrite, .parent = txn });
                var child_model = pending;
                {
                    errdefer child.abort();
                    const child_db = try child.database("data", .{});
                    try child_db.set(&k, v.slice());
                    child_model[index] = v;
                    try check(child_db, &child_model);
                }
                if (op == 7) {
                    try child.commit();
                    pending = child_model;
                } else child.abort();
            },
            9, 10, 11, 15 => {
                try check(db, &pending);
                try checkDups(try txn.database("dups", .{}), &pending_dups);
                writer = null;
                if (op == 10) txn.abort() else {
                    try txn.commit();
                    committed = pending;
                    committed_dups = pending_dups;
                }
                if (op == 11 or op == 15) {
                    if (snapshot) |old| {
                        old.abort();
                        snapshot = null;
                    }
                    if (op == 11) {
                        env.deinit();
                        // Keep defer safe if reopening fails.
                        env.ptr = null;
                        env = try lmdb.Environment.init(path, options);
                        // Publish DBI handles before any concurrent transactions use
                        // them. LMDB forbids concurrent mdb_dbi_open before commit.
                        const handles = try env.transaction(.{ .mode = .ReadOnly });
                        {
                            errdefer handles.abort();
                            _ = try handles.database("data", .{});
                            _ = try handles.database("dups", .{});
                        }
                        try handles.commit();
                    } else try env.resize(2 * 1024 * 1024);
                }
            },
            12 => if (snapshot == null) {
                snapshot = try env.transaction(.{ .mode = .ReadOnly });
                snapshot_model = committed;
                snapshot_dups = committed_dups;
            },
            13 => if (snapshot) |reader| {
                try check(try reader.database("data", .{}), &snapshot_model);
                try checkDups(try reader.database("dups", .{}), &snapshot_dups);
            },
            14 => if (snapshot) |reader| {
                reader.abort();
                snapshot = null;
            },
            16, 17, 18, 19 => {
                const dup = try txn.database("dups", .{});
                const dk = index % 16;
                const dv = input[offset + 3] % 16;
                if (op == 16 or op == 17) {
                    try t.expectEqual(!pending_dups[dk][dv], try dup.setNoDupData(&.{dk}, &.{dv}));
                    pending_dups[dk][dv] = true;
                } else if (op == 18) {
                    var any = false;
                    for (pending_dups[dk]) |present| any = any or present;
                    if (any) try dup.delete(&.{dk}) else try t.expectError(error.MDB_NOTFOUND, dup.delete(&.{dk}));
                    pending_dups[dk] = @splat(false);
                } else {
                    const cursor = try dup.cursor();
                    defer cursor.deinit();
                    if (try cursor.goToKeyValue(&.{dk})) |first| {
                        const removed = first[0];
                        try cursor.deleteCurrentKey();
                        pending_dups[dk][removed] = false;
                    }
                }
            },
            else => unreachable,
        }
        if (writer) |active| {
            try check(try active.database("data", .{}), &pending);
            try checkDups(try active.database("dups", .{}), &pending_dups);
        }
        if (snapshot) |reader| {
            try check(try reader.database("data", .{}), &snapshot_model);
            try checkDups(try reader.database("dups", .{}), &snapshot_dups);
        }
    }
    if (writer) |txn| {
        writer = null;
        try txn.commit();
        committed = pending;
        committed_dups = pending_dups;
    }
    const reader = try env.transaction(.{ .mode = .ReadOnly });
    defer reader.abort();
    try check(try reader.database("data", .{}), &committed);
    try checkDups(try reader.database("dups", .{}), &committed_dups);
}
