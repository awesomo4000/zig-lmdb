//! Sans-I/O bulk transaction controller. No allocation, payload ownership, C,
//! filesystem, clock, locks, callbacks, or implicit execution.
const BulkState = @This();

pub const Options = struct {
    batch_size: usize = 10000,
    sorted: bool = false,
    no_overwrite: bool = false,
};
pub const Request = enum { put, flush, finish, abort };
pub const PutMode = enum { set, append, no_overwrite };
pub const Action = union(enum) {
    /// Begin a write transaction AND open its database. Failure must leave no handle.
    begin,
    /// Apply the caller-owned key/value. A skipped no-overwrite insert is success.
    put: PutMode,
    /// Commit consumes the transaction on both success and failure (LMDB semantics).
    commit,
    sync,
    /// Abort consumes the transaction on success. A failed abort may be retried.
    abort,
    /// Only a successful finish returns a count. Other requests return null.
    done: ?usize,
    failed: anyerror,
};
const Phase = enum { idle, begin, put, commit, sync, abort };

options: Options,
/// Successful put calls since the last successful finish, excluding aborted batches.
count: usize = 0,
batch_count: usize = 0,
transaction_open: bool = false,
phase: Phase = .idle,
request: Request = .flush,

pub fn init(options: Options) BulkState {
    return .{ .options = options };
}

/// Start one operation. Execute each returned action exactly once, then complete it.
/// Do not submit a new request or change options while an action is outstanding.
pub fn start(self: *BulkState, request: Request) error{Busy}!Action {
    if (self.phase != .idle) return error.Busy;
    self.request = request;
    return switch (request) {
        .put => if (self.transaction_open) self.putAction() else self.waitFor(.begin),
        .flush => if (self.transaction_open) self.waitFor(.commit) else .{ .done = null },
        .finish => if (self.transaction_open) self.waitFor(.commit) else self.waitFor(.sync),
        .abort => if (self.transaction_open) self.waitFor(.abort) else .{ .done = null },
    };
}

/// Report the outstanding action's result. Errors are values in the returned action;
/// protocol misuse is the error union. Put failure retains the transaction: the
/// caller may explicitly abort it, or attempt flush (which can fail if poisoned).
pub fn complete(self: *BulkState, result: anyerror!void) error{UnexpectedCompletion}!Action {
    if (self.phase == .idle) return error.UnexpectedCompletion;
    const failure: ?anyerror = if (result) |_| null else |err| err;
    const phase = self.phase;
    self.phase = .idle;
    switch (phase) {
        .begin => {
            if (failure) |err| return .{ .failed = err };
            self.transaction_open = true;
            return self.putAction();
        },
        .put => {
            if (failure) |err| return .{ .failed = err };
            self.count += 1;
            self.batch_count += 1;
            if (self.batch_count >= self.options.batch_size) return self.waitFor(.commit);
            return .{ .done = null };
        },
        .commit => {
            self.transaction_open = false;
            const discarded = self.batch_count;
            self.batch_count = 0;
            if (failure) |err| {
                self.count -= discarded;
                return .{ .failed = err };
            }
            if (self.request == .finish) return self.waitFor(.sync);
            return .{ .done = null };
        },
        .sync => {
            // A sync failure leaves committed progress intact for retry.
            if (failure) |err| return .{ .failed = err };
            const total = self.count;
            self.count = 0;
            return .{ .done = total };
        },
        .abort => {
            if (failure) |err| return .{ .failed = err };
            self.transaction_open = false;
            self.count -= self.batch_count;
            self.batch_count = 0;
            return .{ .done = null };
        },
        .idle => unreachable,
    }
}

fn putAction(self: *BulkState) Action {
    self.phase = .put;
    return .{ .put = if (self.options.sorted) .append else if (self.options.no_overwrite) .no_overwrite else .set };
}

fn waitFor(self: *BulkState, phase: Phase) Action {
    self.phase = phase;
    return switch (phase) {
        .begin => .begin,
        .commit => .commit,
        .sync => .sync,
        .abort => .abort,
        else => unreachable,
    };
}
