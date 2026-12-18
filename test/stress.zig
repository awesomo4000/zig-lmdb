const std = @import("std");
const options = @import("stress_options");
const machine = @import("state_machine.zig");

test "seeded transaction and snapshot histories" {
    if (options.input) |path| {
        const input = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, std.testing.allocator, .limited(1024));
        defer std.testing.allocator.free(input);
        try machine.run(input);
        return;
    }
    for (0..options.cases) |case| {
        const seed = options.seed +% case;
        var prng = std.Random.DefaultPrng.init(seed);
        var input: [1024]u8 = undefined;
        prng.random().bytes(&input);
        machine.run(&input) catch |err| {
            std.debug.print("failure: {s}\n", .{@errorName(err)});
            std.debug.print("Replay: zig build stress -Dstress-seed={d} -Dstress-cases=1\n", .{seed});
            return err;
        };
    }
}
