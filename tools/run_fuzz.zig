//! Bound fuzzing and fail closed on diagnostics, including zero-exit failures.
const std = @import("std");
const builtin = @import("builtin");
const control = @import("process_control.zig");

pub fn validate(text: []const u8) !void {
    var words = std.mem.tokenizeAny(u8, text, " \t\r\n");
    var previous_number: u64 = 0;
    while (words.next()) |word| {
        if (std.ascii.findIgnoreCase(word, "error:") != null or std.ascii.findIgnoreCase(word, "panic:") != null) return error.FuzzDiagnostics;
        if (previous_number > 0 and (std.ascii.startsWithIgnoreCase(word, "fail") or std.ascii.startsWithIgnoreCase(word, "crashed"))) return error.FuzzDiagnostics;
        previous_number = std.fmt.parseInt(u64, word, 10) catch 0;
    }
    var progress = false;
    var lines = std.mem.splitScalar(u8, text, '\n');
    while (lines.next()) |line| {
        const start = std.mem.indexOf(u8, line, "Runs: ") orelse continue;
        var tokens = std.mem.tokenizeAny(u8, line[start + 6 ..], " \t\r");
        const before = std.fmt.parseInt(u64, tokens.next() orelse continue, 10) catch continue;
        if (!std.mem.eql(u8, tokens.next() orelse continue, "->")) continue;
        const after = std.fmt.parseInt(u64, tokens.next() orelse continue, 10) catch continue;
        progress = progress or after > before;
    }
    if (!progress) return error.NoFuzzExecutions;
}

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const allocator = init.arena.allocator();
    const args = try init.minimal.args.toSlice(allocator);
    if (args.len < 2) return error.MissingZigExecutable;
    var runs: u32 = 1000;
    var seconds: u32 = 600;
    var i: usize = 2;
    while (i < args.len) : (i += 2) {
        if (i + 1 == args.len) return error.InvalidArguments;
        const value = try std.fmt.parseInt(u32, args[i + 1], 10);
        if (value == 0) return error.InvalidArguments;
        if (std.mem.eql(u8, args[i], "--runs")) runs = value else if (std.mem.eql(u8, args[i], "--timeout")) seconds = value else return error.InvalidArguments;
    }
    if (builtin.os.tag == .windows) return error.CoverageGuidedFuzzingUnsupportedOnWindows;
    control.installInterruptHandlers();
    const log_path = ".zig-cache/fuzz-run.log";
    try std.Io.Dir.cwd().createDirPath(io, ".zig-cache");
    const log = try std.Io.Dir.cwd().createFile(io, log_path, .{});
    defer log.close(io);
    const budget = try std.fmt.allocPrint(allocator, "--fuzz={d}", .{runs});
    var child = try std.process.spawn(io, .{
        .argv = &.{ args[1], "build", "fuzz", budget, "-j2", "--summary", "all" },
        .stdin = .ignore,
        .stdout = .{ .file = log },
        .stderr = .{ .file = log },
        .pgid = 0,
    });
    defer control.kill(&child, io);
    const term = control.waitGroup(&child, io, seconds) catch |err| {
        std.debug.print("Fuzz run stopped ({s}); see {s}\n", .{ @errorName(err), log_path });
        return err;
    };
    const text = try std.Io.Dir.cwd().readFileAlloc(io, log_path, allocator, .limited(64 * 1024 * 1024));
    try std.Io.File.stdout().writeStreamingAll(io, text);
    if (!term.success()) return error.FuzzProcessFailed;
    try validate(text);
}

test "fuzz diagnostics fail closed even with a successful execution report" {
    try validate("Runs: 0 -> 1000\n0 failed\n");
    try std.testing.expectError(error.NoFuzzExecutions, validate("Build succeeded\n"));
    try std.testing.expectError(error.NoFuzzExecutions, validate("Runs: 10 -> 10\n"));
    try std.testing.expectError(error.FuzzDiagnostics, validate("Runs: 0 -> 1000\nerror: bad input\n"));
    try std.testing.expectError(error.FuzzDiagnostics, validate("Runs: 0 -> 1000\nthread 4 panic: bad\n"));
    try std.testing.expectError(error.FuzzDiagnostics, validate("Runs: 0 -> 1000\n12 failed\n"));
    try std.testing.expectError(error.FuzzDiagnostics, validate("Runs: 0 -> 1000\n1 crashed\n"));
}
