//! Integration checks for the process timeout/cleanup code using disposable children.
const std = @import("std");
const builtin = @import("builtin");
const control = @import("process_control.zig");

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len > 1 and std.mem.eql(u8, args[1], "build")) {
        // Act as a fake Zig child to exercise the fuzz runner end-to-end.
        const budget = args[3];
        if (std.mem.eql(u8, budget, "--fuzz=1")) {
            try std.Io.File.stdout().writeStreamingAll(io, "Runs: 0 -> 100\nerror: discovered failure\n");
        } else if (std.mem.eql(u8, budget, "--fuzz=2")) {
            try std.Io.File.stdout().writeStreamingAll(io, "Runs: 0 -> 100\n");
        } else if (std.mem.eql(u8, budget, "--fuzz=3")) {
            try std.Io.File.stdout().writeStreamingAll(io, "Build succeeded\n");
        } else if (std.mem.eql(u8, budget, "--fuzz=4")) {
            try std.Io.File.stdout().writeStreamingAll(io, "Runs: 0 -> 100\n");
            std.process.exit(1);
        } else {
            while (true) try std.Io.sleep(io, .fromSeconds(60), .awake);
        }
        return;
    }
    if (args.len > 1 and (std.mem.eql(u8, args[1], "exit") or std.mem.eql(u8, args[1], "ready") or std.mem.eql(u8, args[1], "bad") or std.mem.eql(u8, args[1], "hang"))) {
        if (std.mem.eql(u8, args[1], "exit")) return;
        if (std.mem.eql(u8, args[1], "ready")) try std.Io.File.stdout().writeStreamingAll(io, "READY\n");
        if (std.mem.eql(u8, args[1], "bad")) {
            try std.Io.File.stdout().writeStreamingAll(io, "WRONG\n");
            return;
        }
        while (true) try std.Io.sleep(io, .fromSeconds(60), .awake);
    }
    const executable = args[0];
    if (builtin.os.tag != .windows) {
        if (args.len != 2) return error.MissingFuzzRunner;
        const allocator = init.arena.allocator();
        const cwd = try std.process.currentPathAlloc(io, allocator);
        const self = try std.fs.path.resolve(allocator, &.{ cwd, executable });
        const runner = try std.fs.path.resolve(allocator, &.{ cwd, args[1] });
        var random: [16]u8 = undefined;
        io.random(&random);
        const hex = std.fmt.bytesToHex(random, .lower);
        const path = try std.fmt.allocPrint(allocator, ".zig-cache/tooling/{s}", .{hex});
        try std.Io.Dir.cwd().createDirPath(io, path);
        defer std.Io.Dir.cwd().deleteTree(io, path) catch {};
        for ([_][]const u8{ "1", "2", "3", "4", "5" }) |budget| {
            var child = try std.process.spawn(io, .{
                .argv = &.{ runner, self, "--runs", budget, "--timeout", "1" },
                .cwd = .{ .path = path },
                .stdin = .ignore,
                .stdout = .ignore,
                .stderr = .ignore,
            });
            defer control.kill(&child, io);
            const term = try control.wait(&child, io, 10);
            try std.testing.expectEqual(std.mem.eql(u8, budget, "2"), term.success());
        }
        try std.Io.File.stdout().writeStreamingAll(io, "Fuzz tooling: success, zero-exit diagnostics, missing report, nonzero exit, and timeout passed\n");
    }
    for ([_][]const u8{ "exit", "ready", "bad", "hang" }) |mode| {
        var child = try std.process.spawn(io, .{ .argv = &.{ executable, mode }, .stdout = .pipe, .stdin = .ignore });
        const id = child.id.?;
        defer control.kill(&child, io);
        if (std.mem.eql(u8, mode, "exit")) {
            try std.testing.expect((try control.wait(&child, io, 5)).success());
        } else if (std.mem.eql(u8, mode, "ready")) {
            try control.bounded(io, 5, control.ready, .{ child.stdout.?, io });
            try std.testing.expectError(error.Timeout, control.wait(&child, io, 1));
        } else if (std.mem.eql(u8, mode, "bad")) {
            try std.testing.expectError(error.InvalidCheckpoint, control.bounded(io, 5, control.ready, .{ child.stdout.?, io }));
        } else {
            try std.testing.expectError(error.Timeout, control.bounded(io, 1, control.ready, .{ child.stdout.?, io }));
        }
        control.kill(&child, io);
        try std.testing.expect(child.id == null);
        if (builtin.os.tag != .windows) {
            try std.testing.expectError(error.ProcessNotFound, std.posix.kill(id, @fromBackingInt(0)));
        }
    }
    try std.Io.File.stdout().writeStreamingAll(io, "Process tooling: exit, checkpoint, invalid checkpoint, and timeout cleanup passed\n");
}
