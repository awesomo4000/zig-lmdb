const std = @import("std");

// Shared synchronous I/O for the standalone benchmark and diagnostic programs.
pub var threaded: std.Io.Threaded = undefined;
pub var io: std.Io = undefined;

pub fn init() void {
    threaded = .init(std.heap.page_allocator, .{});
    io = threaded.io();
}

pub fn deinit() void {
    threaded.deinit();
}

pub const TempDir = struct {
    dir: std.Io.Dir,
    name: [32]u8,

    pub fn create() !TempDir {
        var random: [16]u8 = undefined;
        io.random(&random);
        const name = std.fmt.bytesToHex(random, .lower);
        var parent = try std.Io.Dir.cwd().createDirPathOpen(io, ".zig-cache/bench", .{});
        defer parent.close(io);
        const dir = try parent.createDirPathOpen(io, &name, .{});
        return .{ .dir = dir, .name = name };
    }

    pub fn cleanup(self: *TempDir) void {
        self.dir.close(io);
        var parent = std.Io.Dir.cwd().openDir(io, ".zig-cache/bench", .{}) catch return;
        defer parent.close(io);
        parent.deleteTree(io, &self.name) catch {};
    }
};

pub const Timer = struct {
    started: std.Io.Timestamp,

    pub fn start() Timer {
        return .{ .started = .now(io, .awake) };
    }

    pub fn reset(self: *Timer) void {
        self.* = start();
    }

    pub fn read(self: Timer) i96 {
        return self.started.untilNow(io, .awake).toNanoseconds();
    }
};
