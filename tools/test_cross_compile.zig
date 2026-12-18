//! Compile the complete API tests and every executable without running foreign binaries.
const std = @import("std");
const control = @import("process_control.zig");

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len < 2) return error.MissingZigExecutable;
    const defaults: []const []const u8 = &.{
        "x86_64-linux-gnu",   "aarch64-linux-gnu",   "x86_64-macos",   "aarch64-macos",
        "x86_64-windows-gnu", "aarch64-windows-gnu", "x86_64-freebsd", "aarch64-freebsd",
        "x86_64-netbsd",      "aarch64-netbsd",
    };
    const targets = if (args.len > 2) args[2..] else defaults;
    var failed: usize = 0;
    for (targets) |target| {
        std.debug.print("Compiling {s}\n", .{target});
        const option = try std.fmt.allocPrint(init.arena.allocator(), "-Dtarget={s}", .{target});
        var child = try std.process.spawn(init.io, .{
            .argv = &.{ args[1], "build", "install", "test-build", option, "-Doptimize=small", "--summary", "failures" },
            .stdin = .ignore,
        });
        defer control.kill(&child, init.io);
        if (!(try child.wait(init.io)).success()) failed += 1;
    }
    std.debug.print("Cross compilation: {d} passed, {d} failed\n", .{ targets.len - failed, failed });
    if (failed != 0) return error.CrossCompilationFailed;
}
