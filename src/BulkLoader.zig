const std = @import("std");
const Environment = @import("Environment.zig");
const Transaction = @import("Transaction.zig");
const Database = @import("Database.zig");
pub const State = @import("bulk_state");
const BulkLoader = @This();
pub const Options = State.Options;

env: Environment,
options: Options,
state: State,
current_txn: ?Transaction = null,
current_db: ?Database = null,

pub fn init(env: Environment, options: Options) BulkLoader {
    return .{ .env = env, .options = options, .state = .init(options) };
}

pub fn deinit(self: *BulkLoader) void {
    self.abort();
}

/// Discard the current batch, retaining the count of previously committed batches.
pub fn abort(self: *BulkLoader) void {
    _ = self.drive(.abort, "", "") catch unreachable;
}

pub fn put(self: *BulkLoader, key: []const u8, value: []const u8) !void {
    _ = try self.drive(.put, key, value);
}

pub fn flush(self: *BulkLoader) !void {
    _ = try self.drive(.flush, "", "");
}

pub fn finish(self: *BulkLoader) !usize {
    return (try self.drive(.finish, "", "")).?;
}

fn drive(self: *BulkLoader, request: State.Request, key: []const u8, value: []const u8) !?usize {
    // Preserve the existing ability to configure options between loader calls.
    self.state.options = self.options;
    var action = try self.state.start(request);
    while (true) {
        switch (action) {
            .done => |count| return count,
            .failed => |err| return err,
            else => action = try self.state.complete(self.execute(action, key, value)),
        }
    }
}

fn execute(self: *BulkLoader, action: State.Action, key: []const u8, value: []const u8) !void {
    switch (action) {
        .begin => {
            const txn = try self.env.transaction(.{ .mode = .ReadWrite });
            errdefer txn.abort();
            const db = try txn.database(null, .{});
            self.current_txn = txn;
            self.current_db = db;
        },
        .put => |mode| {
            const db = self.current_db.?;
            switch (mode) {
                .set => try db.set(key, value),
                .append => try db.append(key, value),
                .no_overwrite => {
                    _ = try db.setNoOverwrite(key, value);
                },
            }
        },
        .commit => {
            const txn = self.current_txn.?;
            self.current_txn = null;
            self.current_db = null;
            try txn.commit();
        },
        .sync => try self.env.sync(),
        .abort => {
            self.current_txn.?.abort();
            self.current_txn = null;
            self.current_db = null;
        },
        .done, .failed => unreachable,
    }
}

pub const SortedLoader = struct {
    loader: BulkLoader,
    last_key: ?[]const u8 = null,
    allocator: std.mem.Allocator,
    owned_key: ?[]u8 = null,

    pub fn init(env: Environment, allocator: std.mem.Allocator, batch_size: usize) SortedLoader {
        return .{
            .loader = BulkLoader.init(env, .{
                .batch_size = batch_size,
                .sorted = true,
            }),
            .allocator = allocator,
        };
    }

    pub fn deinit(self: *SortedLoader) void {
        if (self.owned_key) |key| {
            self.allocator.free(key);
        }
        self.loader.deinit();
    }

    pub fn put(self: *SortedLoader, key: []const u8, value: []const u8) !void {
        // Verify keys are in sorted order
        if (self.last_key) |last| {
            if (std.mem.order(u8, key, last) != .gt) {
                return error.KeysNotSorted;
            }
        }

        // Preserve the previous key if allocation or insertion fails.
        const owned_key = try self.allocator.dupe(u8, key);
        errdefer self.allocator.free(owned_key);
        try self.loader.put(key, value);
        if (self.owned_key) |old_key| self.allocator.free(old_key);
        self.owned_key = owned_key;
        self.last_key = owned_key;
    }

    pub fn finish(self: *SortedLoader) !usize {
        return try self.loader.finish();
    }
};
