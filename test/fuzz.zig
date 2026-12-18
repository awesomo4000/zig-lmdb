const std = @import("std");
const machine = @import("state_machine.zig");

test "fuzz transaction and cursor histories" {
    try std.testing.fuzz({}, run, .{ .corpus = &.{
        @embedFile("corpus/cursor-resize.bin"),
        "\x00\x00\x01\x01\x09\x00\x00\x00\x0c\x00\x00\x00\x00\x00\x02\x02\x09\x00\x00\x00\x0d\x00\x00\x00",
        "\x10\x01\x01\x01\x10\x01\x01\x02\x13\x01\x00\x00\x09\x00\x00\x00\x0b\x00\x00\x00",
    } });
}

fn run(_: void, smith: *std.testing.Smith) !void {
    var input: [1024]u8 = undefined;
    const len = smith.slice(&input);
    try machine.run(input[0..len]);
}
