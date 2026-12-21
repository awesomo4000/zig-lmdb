const std = @import("std");

pub fn build(b: *std.Build) void {
    const optimize = b.standardOptimizeOption(.{});
    const target = b.standardTargetOptions(.{});

    // This module has no dependency on LMDB, libc, or the host I/O runtime.
    const bulk_state = b.addModule("lmdb_bulk_state", .{
        .root_source_file = b.path("src/BulkState.zig"),
        .target = target,
        .optimize = optimize,
    });
    const state_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/bulk_state.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    state_tests.root_module.addImport("state", bulk_state);
    const state_runner = b.addRunArtifact(state_tests);
    b.step("test-state", "Test the sans-I/O controller without LMDB or libc").dependOn(&state_runner.step);

    const lmdb = b.addModule("lmdb", .{
        .root_source_file = b.path("src/lib.zig"),
        .target = target,
        .optimize = optimize,
    });
    lmdb.addImport("bulk_state", bulk_state);
    const lmdb_dep = b.dependency("lmdb", .{});

    const bindings = b.addTranslateC(.{
        .root_source_file = lmdb_dep.path("libraries/liblmdb/lmdb.h"),
        .target = target,
        .optimize = optimize,
    });
    lmdb.addImport("lmdb_c", bindings.createModule());

    lmdb.addIncludePath(lmdb_dep.path("libraries/liblmdb"));
    lmdb.addCSourceFiles(.{
        .root = lmdb_dep.path("libraries/liblmdb"),
        // LMDB has some unaligned memory access that x86 tolerates but is technically UB.
        // Disable alignment sanitizer for this C code. Zig 0.17.1 does not
        // provide Clang coverage hooks; keep fuzz coverage on the Zig wrapper
        // and harness, not LMDB C internals.
        .flags = &.{ "-fno-sanitize=alignment", "-fno-sanitize-coverage=trace-pc-guard,trace-cmp,inline-8bit-counters,pc-table" },
        .files = &.{ "mdb.c", "midl.c" },
    });
    lmdb.link_libc = true;

    // Tests
    const tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/main.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    tests.root_module.addImport("lmdb", lmdb);
    b.step("test-build", "Compile tests without running them").dependOn(&tests.step);
    const test_runner = b.addRunArtifact(tests);

    const test_step = b.step("test", "Run LMDB and sans-I/O controller tests");
    test_step.dependOn(&test_runner.step);
    test_step.dependOn(&state_runner.step);

    const stress_options = b.addOptions();
    stress_options.addOption(?[]const u8, "input", b.option([]const u8, "stress-input", "Replay a raw operation history file (max 1024 bytes)"));
    stress_options.addOption(u64, "seed", b.option(u64, "stress-seed", "First deterministic history seed") orelse 0);
    stress_options.addOption(usize, "cases", b.option(usize, "stress-cases", "Number of deterministic histories") orelse 64);
    inline for (.{ "stress", "fuzz" }) |name| {
        const suite = b.addTest(.{
            .root_module = b.createModule(.{
                .root_source_file = b.path("test/" ++ name ++ ".zig"),
                .target = target,
                .optimize = optimize,
            }),
            .use_llvm = true,
        });
        suite.root_module.addImport("lmdb", lmdb);
        suite.root_module.addOptions("stress_options", stress_options);
        const run_suite = b.addRunArtifact(suite);
        b.step(name, "Run " ++ name ++ " histories").dependOn(&run_suite.step);
    }

    const crash_worker = b.addExecutable(.{
        .name = "lmdb-crash-worker",
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/crash_worker.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    crash_worker.root_module.addImport("lmdb", lmdb);
    const crash_coordinator = b.addExecutable(.{
        .name = "lmdb-crash-test",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/test_crash.zig"),
            .target = b.graph.host,
            .optimize = optimize,
        }),
    });
    const crash = b.addRunArtifact(crash_coordinator);
    crash.addArtifactArg(crash_worker);
    b.step("test-crash", "Kill and reopen disposable database processes").dependOn(&crash.step);

    const fuzz_coordinator = b.addExecutable(.{
        .name = "lmdb-fuzz-runner",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/run_fuzz.zig"),
            .target = b.graph.host,
            .optimize = optimize,
        }),
    });
    const fuzz_run = b.addRunArtifact(fuzz_coordinator);
    fuzz_run.addArg(b.graph.zig_exe);
    fuzz_run.addPassthruArgs();
    b.step("fuzz-bounded", "Run fuzzing with a time budget and checked diagnostics").dependOn(&fuzz_run.step);
    const tool_tests = b.addTest(.{ .root_module = fuzz_coordinator.root_module });
    const tool_test_run = b.addRunArtifact(tool_tests);
    const process_tests = b.addExecutable(.{
        .name = "lmdb-process-tests",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/test_process.zig"),
            .target = b.graph.host,
            .optimize = optimize,
        }),
    });
    const process_test_run = b.addRunArtifact(process_tests);
    process_test_run.addArtifactArg(fuzz_coordinator);
    const test_tools = b.step("test-tools", "Test the validation tooling");
    test_tools.dependOn(&tool_test_run.step);
    test_tools.dependOn(&process_test_run.step);
    test_step.dependOn(&tool_test_run.step);
    test_step.dependOn(&process_test_run.step);

    const cross_coordinator = b.addExecutable(.{
        .name = "lmdb-cross-test",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/test_cross_compile.zig"),
            .target = b.graph.host,
            .optimize = optimize,
        }),
    });
    const cross_run = b.addRunArtifact(cross_coordinator);
    cross_run.addArg(b.graph.zig_exe);
    cross_run.addPassthruArgs();
    b.step("test-cross", "Cross-compile the API tests and executables").dependOn(&cross_run.step);

    const support = b.createModule(.{ .root_source_file = b.path("tools/support.zig"), .target = target, .optimize = optimize });

    // Use the same optimization mode for the harness and its LMDB dependency.
    // A separate module prevents changing the mode of the regular API tests.
    const bench_optimize = b.option(std.lang.Optimize, "bench-optimize", "Benchmark optimization (default: fast)") orelse .fast;
    const bench_lmdb = b.createModule(.{
        .root_source_file = b.path("src/lib.zig"),
        .target = target,
        .optimize = bench_optimize,
        .link_libc = true,
    });
    const bench_bindings = b.addTranslateC(.{
        .root_source_file = lmdb_dep.path("libraries/liblmdb/lmdb.h"),
        .target = target,
        .optimize = bench_optimize,
    });
    bench_lmdb.addImport("lmdb_c", bench_bindings.createModule());
    bench_lmdb.addImport("bulk_state", bulk_state);
    bench_lmdb.addIncludePath(lmdb_dep.path("libraries/liblmdb"));
    bench_lmdb.addCSourceFiles(.{
        .root = lmdb_dep.path("libraries/liblmdb"),
        .files = &.{ "mdb.c", "midl.c" },
        .flags = &.{"-fno-sanitize=alignment"},
    });
    const bench_options = b.addOptions();
    bench_options.addOption(usize, "entries", b.option(usize, "entries", "Benchmark dataset entries (positive u32)") orelse 1_000);
    bench_options.addOption(usize, "key_size", b.option(usize, "key-size", "Key bytes (at least 4; environment limit checked at runtime)") orelse 4);
    bench_options.addOption(usize, "value_size", b.option(usize, "value-size", "Value bytes (positive)") orelse 32);
    bench_options.addOption(usize, "samples", b.option(usize, "samples", "Latency samples (positive; durable samples capped at 2000)") orelse 100_000);
    bench_options.addOption(usize, "read_ops", b.option(usize, "read-ops", "Concurrent reads per thread (positive)") orelse 200_000);
    // Benchmarks
    const bench = b.addExecutable(.{
        .name = "lmdb-benchmark",
        .root_module = b.createModule(.{
            .root_source_file = b.path("benchmarks/main.zig"),
            .target = target,
            .optimize = bench_optimize,
        }),
    });

    bench.root_module.addImport("lmdb", bench_lmdb);
    bench.root_module.addImport("support", support);
    bench.root_module.addOptions("config", bench_options);

    const bench_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("benchmarks/main.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    const bench_test_options = b.addOptions();
    bench_test_options.addOption(usize, "entries", 16);
    bench_test_options.addOption(usize, "key_size", 4);
    bench_test_options.addOption(usize, "value_size", 8);
    bench_test_options.addOption(usize, "samples", 8);
    bench_test_options.addOption(usize, "read_ops", 16);
    bench_tests.root_module.addImport("lmdb", lmdb);
    bench_tests.root_module.addImport("support", support);
    bench_tests.root_module.addOptions("config", bench_test_options);
    const bench_test_run = b.addRunArtifact(bench_tests);
    b.step("test-bench", "Test benchmark results and failure cleanup").dependOn(&bench_test_run.step);
    test_step.dependOn(&bench_test_run.step);

    // Install to zig-out/bin
    b.installArtifact(bench);

    const bench_runner = b.addRunArtifact(bench);
    b.step("bench", "Run LMDB benchmarks").dependOn(&bench_runner.step);

    // Bulk import benchmark
    const bulk_bench = b.addExecutable(.{
        .name = "lmdb-bulk-import",
        .root_module = b.createModule(.{
            .root_source_file = b.path("benchmarks/bulk_import.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });

    bulk_bench.root_module.addImport("lmdb", lmdb);
    bulk_bench.root_module.addImport("support", support);

    // Install to zig-out/bin
    b.installArtifact(bulk_bench);

    const bulk_bench_runner = b.addRunArtifact(bulk_bench);
    b.step("bench-bulk", "Run bulk import benchmarks").dependOn(&bulk_bench_runner.step);

    // Database size check
    const size_check = b.addExecutable(.{
        .name = "check-db-size",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/db_size.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });

    size_check.root_module.addImport("lmdb", lmdb);
    size_check.root_module.addImport("support", support);

    // Install to zig-out/bin
    b.installArtifact(size_check);

    const size_check_runner = b.addRunArtifact(size_check);
    b.step("check-size", "Check database file sizes").dependOn(&size_check_runner.step);

    // Build example executable
    const exe = b.addExecutable(.{
        .name = "lmdb-example",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/lmdb-example.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });

    exe.root_module.addImport("lmdb", lmdb);

    // Install the executable to zig-out/bin
    b.installArtifact(exe);

    const exe_runner = b.addRunArtifact(exe);
    b.step("run", "Run example").dependOn(&exe_runner.step);
}
