const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;

var interrupted = std.atomic.Value(bool).init(false);
fn interrupt(_: std.posix.SIG) callconv(.c) void {
    interrupted.store(true, .release);
}

// Preserve cleanup on Ctrl-C/termination on the Unix fuzzing hosts.
pub fn installInterruptHandlers() void {
    if (builtin.os.tag == .windows) return;
    const action: std.posix.Sigaction = .{
        .handler = .{ .handler = interrupt },
        .mask = std.posix.sigemptyset(),
        .flags = 0,
    };
    std.posix.sigaction(.INT, &action, null);
    std.posix.sigaction(.TERM, &action, null);
}

fn deadline(io: Io, seconds: u32) anyerror!void {
    const end = Io.Clock.awake.now(io).addDuration(.fromSeconds(seconds));
    while (true) {
        if (interrupted.load(.acquire)) return error.Interrupted;
        if (Io.Clock.awake.now(io).nanoseconds >= end.nanoseconds) return error.Timeout;
        try Io.sleep(io, .fromMilliseconds(100), .awake);
    }
}

// Cancel and join the outstanding operation before its caller kills/closes resources.
pub fn bounded(io: Io, seconds: u32, comptime function: anytype, args: anytype) !void {
    const Result = union(enum) { operation: anyerror!void, timer: anyerror!void };
    var buffer: [2]Result = undefined;
    var select = Io.Select(Result).init(io, &buffer);
    defer select.cancelDiscard();
    try select.concurrent(.timer, deadline, .{ io, seconds });
    try select.concurrent(.operation, function, args);
    switch (try select.await()) {
        .operation => |result| try result,
        .timer => |result| try result,
    }
}

pub const Wait = struct {
    child: *std.process.Child,
    term: ?std.process.Child.Term = null,
    pub fn run(self: *Wait, io: Io) anyerror!void {
        const protection = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(protection);
        self.term = try self.child.wait(io);
    }
};

pub fn wait(child: *std.process.Child, io: Io, seconds: u32) !std.process.Child.Term {
    return waitImpl(child, io, seconds, false);
}

pub fn waitGroup(child: *std.process.Child, io: Io, seconds: u32) !std.process.Child.Term {
    return waitImpl(child, io, seconds, true);
}

fn waitImpl(child: *std.process.Child, io: Io, seconds: u32, group: bool) !std.process.Child.Term {
    // Zig 0.17.1 closes Child resources when wait is canceled. Never cancel a
    // wait on a live process: force termination first, then join/reap the waiter.
    const id = child.id.?;
    const Result = union(enum) { operation: anyerror!void, timer: anyerror!void };
    var buffer: [2]Result = undefined;
    var select = Io.Select(Result).init(io, &buffer);
    var operation: Wait = .{ .child = child };
    defer select.cancelDiscard();
    errdefer signalKill(id, group);
    try select.concurrent(.timer, deadline, .{ io, seconds });
    try select.concurrent(.operation, Wait.run, .{ &operation, io });
    switch (try select.await()) {
        .operation => |result| try result,
        .timer => |result| try result,
    }
    return operation.term.?;
}

fn signalKill(id: std.process.Child.Id, group: bool) void {
    if (builtin.os.tag == .windows) {
        _ = std.os.windows.ntdll.NtTerminateProcess(id, @fromBackingInt(1));
    } else {
        std.posix.kill(if (group) -id else id, .KILL) catch {};
    }
}

pub fn kill(child: *std.process.Child, io: Io) void {
    const id = child.id orelse return;
    signalKill(id, false);
    const protection = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(protection);
    _ = child.wait(io) catch {};
}

pub fn ready(file: Io.File, io: Io) anyerror!void {
    var bytes: [6]u8 = undefined;
    var offset: usize = 0;
    while (offset < bytes.len) {
        const count = try file.readStreaming(io, &.{bytes[offset..]});
        if (count == 0) return error.WorkerExitedBeforeCheckpoint;
        offset += count;
    }
    if (!std.mem.eql(u8, &bytes, "READY\n")) return error.InvalidCheckpoint;
}
