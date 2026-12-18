//! Process-death tests, not power-loss or storage-fault simulation.
const std = @import("std");
const control = @import("process_control.zig");

fn run(io: std.Io, worker: []const u8, mode: []const u8, path: []const u8, amount: []const u8) !void {
    var child = try std.process.spawn(io, .{ .argv = &.{ worker, mode, path, amount }, .stdin = .ignore });
    defer control.kill(&child, io);
    if (!(try control.wait(&child, io, 30)).success()) return error.WorkerFailed;
}

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const allocator = init.arena.allocator();
    const args = try init.minimal.args.toSlice(allocator);
    if (args.len != 2) return error.InvalidArguments;
    control.installInterruptHandlers();
    const worker = args[1];
    for ([_][]const u8{ "0", "1", "16", "63", "127", "128", "128" }, 0..) |amount, index| {
        var random: [16]u8 = undefined;
        io.random(&random);
        const hex = std.fmt.bytesToHex(random, .lower);
        const path = try std.fmt.allocPrint(allocator, ".zig-cache/crash/{s}", .{hex});
        try std.Io.Dir.cwd().createDirPath(io, path);
        defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
        try run(io, worker, "init", path, "0");
        const committed = index == 6;
        var child = try std.process.spawn(io, .{
            .argv = &.{ worker, if (committed) "committed" else "pending", path, amount },
            .stdin = .ignore,
            .stdout = .pipe,
        });
        defer control.kill(&child, io);
        try control.bounded(io, 30, control.ready, .{ child.stdout.?, io });
        // SIGKILL on Unix / forced process termination on Windows, then reap.
        // The worker has no normal exit after READY and cannot run LMDB cleanup.
        control.kill(&child, io);
        try run(io, worker, "verify", path, if (committed) "1" else "0");
        try run(io, worker, "init", path, "0");
        try run(io, worker, "verify", path, "0");
    }
    try std.Io.File.stdout().writeStreamingAll(io, "Crash recovery: 7 acknowledged kill/reopen checkpoints passed\n");
}
