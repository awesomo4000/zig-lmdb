const std = @import("std");
const State = @import("state");
const t = std.testing;

fn acceptedPut(state: *State) !State.Action {
    var action = try state.start(.put);
    if (action == .begin) action = try state.complete({});
    try t.expect(action == .put);
    return state.complete({});
}

test "requests yield effects and pause until completion" {
    var state = State.init(.{ .batch_size = 2 });
    try t.expect(try state.start(.put) == .begin);
    try t.expect(!state.transaction_open);
    try t.expectError(error.Busy, state.start(.finish));
    try t.expectEqual(@as(usize, 0), state.count);
    const put = try state.complete({});
    try t.expectEqual(State.PutMode.set, put.put);
    try t.expect(state.transaction_open);
    try t.expect(try state.complete({}) == .done);
    try t.expect(try acceptedPut(&state) == .commit);
    try t.expect(state.transaction_open);
    try t.expectEqual(@as(usize, 2), state.batch_count);
    try t.expect(try state.complete({}) == .done);
    try t.expect(!state.transaction_open);
    try t.expect(try state.start(.finish) == .sync);
    try t.expectEqual(@as(?usize, 2), (try state.complete({})).done);
    try t.expectError(error.UnexpectedCompletion, state.complete({}));
}

test "commit failure discards only the current batch" {
    var state = State.init(.{ .batch_size = 1 });
    try t.expect(try acceptedPut(&state) == .commit);
    _ = try state.complete({});
    try t.expect(try acceptedPut(&state) == .commit);
    const failure = try state.complete(error.DiskFull);
    try t.expectEqual(error.DiskFull, failure.failed);
    try t.expect(!state.transaction_open);
    try t.expectEqual(@as(usize, 1), state.count);
    try t.expectEqual(@as(usize, 0), state.batch_count);
    try t.expect(try state.start(.finish) == .sync);
    try t.expectEqual(@as(?usize, 1), (try state.complete({})).done);
}

test "finish retry does not replay an already committed batch" {
    var state = State.init(.{});
    _ = try acceptedPut(&state);
    try t.expect(try state.start(.finish) == .commit);
    try t.expect(try state.complete({}) == .sync);
    try t.expectEqual(error.SyncFailed, (try state.complete(error.SyncFailed)).failed);
    try t.expectEqual(@as(usize, 1), state.count);
    try t.expect(try state.start(.finish) == .sync);
    try t.expectEqual(@as(?usize, 1), (try state.complete({})).done);
    try t.expect(try state.start(.finish) == .sync);
    try t.expectEqual(@as(?usize, 0), (try state.complete({})).done);
}

test "begin and put failure preserve ownership for explicit recovery" {
    var state = State.init(.{});
    _ = try state.start(.put);
    try t.expectEqual(error.BeginFailed, (try state.complete(error.BeginFailed)).failed);
    try t.expect(!state.transaction_open);
    _ = try state.start(.put);
    _ = try state.complete({});
    try t.expectEqual(error.PutFailed, (try state.complete(error.PutFailed)).failed);
    try t.expect(state.transaction_open);
    try t.expectEqual(@as(usize, 0), state.count);
    try t.expect(try state.start(.abort) == .abort);
    try t.expectEqual(error.AbortFailed, (try state.complete(error.AbortFailed)).failed);
    try t.expect(state.transaction_open);
    try t.expect(try state.start(.abort) == .abort);
    try t.expect(try state.complete({}) == .done);
    try t.expect(!state.transaction_open);
}

test "mode selection and zero batch size preserve loader behavior" {
    var state = State.init(.{ .batch_size = 0, .sorted = true, .no_overwrite = true });
    _ = try state.start(.put);
    try t.expectEqual(State.PutMode.append, (try state.complete({})).put);
    try t.expect(try state.complete({}) == .commit);
    _ = try state.complete({});
    state.options = .{ .no_overwrite = true };
    _ = try state.start(.put);
    try t.expectEqual(State.PutMode.no_overwrite, (try state.complete({})).put);
    _ = try state.complete({});
    _ = try state.start(.abort);
    _ = try state.complete({});
    try t.expectEqual(@as(usize, 1), state.count);
}

// A fake transaction store, separate from policy. It retains actual records and
// tracks what a completed finish has acknowledged. No database/files/allocator.
const Store = struct {
    committed: [512]u32 = undefined,
    pending: [512]u32 = undefined,
    committed_len: usize = 0,
    pending_len: usize = 0,
    acknowledged: usize = 0,
    open: bool = false,

    fn apply(self: *Store, action: State.Action, record: u32, fail: bool) !void {
        switch (action) {
            .begin => {
                try t.expect(!self.open);
                if (fail) return error.Injected;
                self.open = true;
            },
            .put => {
                try t.expect(self.open);
                if (fail) return error.Injected;
                self.pending[self.pending_len] = record;
                self.pending_len += 1;
            },
            .commit => {
                try t.expect(self.open);
                self.open = false;
                defer self.pending_len = 0;
                if (fail) return error.Injected;
                @memcpy(self.committed[self.committed_len..][0..self.pending_len], self.pending[0..self.pending_len]);
                self.committed_len += self.pending_len;
            },
            .abort => {
                try t.expect(self.open);
                if (fail) return error.Injected;
                self.open = false;
                self.pending_len = 0;
            },
            .sync => {
                try t.expect(!self.open);
                if (fail) return error.Injected;
            },
            .done, .failed => unreachable,
        }
    }
};

fn drive(state: *State, store: *Store, request: State.Request, record: u32, fail_at: ?usize) !usize {
    var action = try state.start(request);
    var effects: usize = 0;
    while (true) {
        switch (action) {
            .done => |count| {
                if (count) |actual| {
                    try t.expectEqual(store.committed_len - store.acknowledged, actual);
                    store.acknowledged = store.committed_len;
                }
                break;
            },
            .failed => |err| {
                try t.expectEqual(error.Injected, err);
                break;
            },
            else => {
                const result = store.apply(action, record, fail_at != null and fail_at.? == effects);
                // Preserve test assertions rather than feeding them back as I/O failures.
                if (result) |_| {} else |err| if (err != error.Injected) return err;
                action = try state.complete(result);
                effects += 1;
            },
        }
    }
    try t.expectEqual(store.open, state.transaction_open);
    try t.expectEqual(store.pending_len, state.batch_count);
    try t.expectEqual(store.committed_len - store.acknowledged + store.pending_len, state.count);
    return effects;
}

test "inject failure at every effect in a complete batch history" {
    const requests = [_]State.Request{ .put, .put, .flush, .put, .put, .finish, .put, .abort, .finish };
    // Each request has at most begin + put + commit, or commit + sync.
    for (0..requests.len) |request_to_fail| {
        for (0..3) |effect_to_fail| {
            var state = State.init(.{ .batch_size = 2 });
            var store: Store = .{};
            for (requests, 0..) |request, i| {
                _ = try drive(&state, &store, request, @intCast(i), if (i == request_to_fail) effect_to_fail else null);
            }
            _ = try drive(&state, &store, .abort, 0, null);
            _ = try drive(&state, &store, .finish, 0, null);
        }
    }
}

test "128000 deterministic requests with effect failures and retries" {
    const requests = [_]State.Request{ .put, .put, .put, .flush, .finish, .abort };
    for (0..1000) |seed| {
        var prng = std.Random.DefaultPrng.init(seed);
        const random = prng.random();
        var state = State.init(.{ .batch_size = random.uintLessThan(usize, 8) });
        var store: Store = .{};
        for (0..128) |i| {
            const request = requests[random.uintLessThan(usize, requests.len)];
            _ = try drive(&state, &store, request, @intCast(i), if (random.boolean()) random.uintLessThan(usize, 3) else null);
        }
        _ = try drive(&state, &store, .abort, 0, null);
        _ = try drive(&state, &store, .finish, 0, null);
    }
}
