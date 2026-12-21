const std = @import("std");
const support = @import("support");
const config = @import("config");

const lmdb = @import("lmdb");

const gpa = if (@import("builtin").is_test) std.testing.allocator else std.heap.c_allocator;

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Fixed value payload size, set at build time with `-Dvalue-size=N`. Reasonably
/// small values keep these numbers dominated by tree-traversal + transaction
/// overhead rather than bulk data movement. Larger configured values can also
/// exercise LMDB overflow pages; the threshold depends on the environment.
const value_size = config.value_size;

/// Number of key/value entries loaded into the database, set at build time with
/// `-Dentries=N`. The benchmark runs against this single dataset size.
const entries: u32 = @intCast(config.entries);

/// Map size reservation. On 64-bit the mapping is sparse and lazily backed, so
/// we over-provision generously to absorb the copy-on-write page churn of a
/// large random-order insert performed in a single transaction.
const map_size: usize = @max(256 << 20, @as(usize, entries) * (key_size + value_size + 96) * 8);

/// Number of timed samples for per-operation latency benchmarks.
const latency_samples = config.samples;
/// Iterations discarded before timing, to warm the page cache and CPU.
const warmup = @min(2_000, latency_samples);
/// Samples for the durable-commit benchmark (each one fsyncs, so keep it small).
const durable_samples = @min(2_000, latency_samples);
/// Per-thread operation count for the concurrency benchmark.
const concurrency_ops = config.read_ops;
/// Thread counts to sweep (clamped to the machine's CPU count at runtime).
const thread_counts = [_]usize{ 1, 2, 4, 8 };

test "latency percentiles interpolate known samples" {
    var samples = [_]u64{ 4000, 1000, 3000, 2000 };
    const stats = Latency.compute(&samples);
    try std.testing.expectEqual(@as(usize, 4), stats.n);
    try std.testing.expectApproxEqAbs(@as(f64, 2.5), stats.p50, 0.000001);
    try std.testing.expectApproxEqAbs(@as(f64, 3.7), stats.p90, 0.000001);
    try std.testing.expectApproxEqAbs(@as(f64, 3.97), stats.p99, 0.000001);
    try std.testing.expectApproxEqAbs(@as(f64, 3.997), stats.p999, 0.000001);
    try std.testing.expectEqual(@as(f64, 4), stats.max);
    try std.testing.expectError(error.ZeroDuration, opsPerSecond(1, 0));
}

const FailingSpawner = struct {
    var calls: usize = 0;
    var finished = std.atomic.Value(usize).init(0);

    fn spawn(options: std.Thread.SpawnConfig, comptime _: anytype, args: anytype) !std.Thread {
        if (calls == 1) return error.InjectedSpawnFailure;
        calls += 1;
        return std.Thread.spawn(options, run, args);
    }

    fn run(reader: *Reader) void {
        Reader.run(reader);
        _ = finished.fetchAdd(1, .release);
    }
};

test "benchmark read errors propagate and partial thread startup joins workers" {
    support.init();
    defer support.deinit();
    var fixture = try Fixture.load();
    defer fixture.deinit();
    var key: [key_size]u8 = undefined;
    writeKey(&key, 0);
    try std.testing.expectEqual(@as(u8, 0x5a), try lookupOnce(fixture.env, &key));
    try std.testing.expect((try concurrentReads(support.io, fixture.env, &.{0}, 2)) > 0);
    try std.testing.expectError(error.MissingKey, concurrentReads(support.io, fixture.env, &.{entries}, 2));
    FailingSpawner.calls = 0;
    FailingSpawner.finished.store(0, .release);
    try std.testing.expectError(error.InjectedSpawnFailure, concurrentReadsWithSpawner(support.io, fixture.env, &.{0}, 2, FailingSpawner));
    try std.testing.expectEqual(@as(usize, 1), FailingSpawner.finished.load(.acquire));
    // Error cleanup left the environment and reader slots usable.
    try std.testing.expect((try concurrentReads(support.io, fixture.env, &.{0}, 2)) > 0);
    {
        const txn = try fixture.env.transaction(.{ .mode = .ReadWrite });
        var consumed = false;
        defer if (!consumed) txn.abort();
        try txn.set(&key, "");
        consumed = true;
        try txn.commit();
    }
    try std.testing.expectError(error.UnexpectedValueSize, lookupOnce(fixture.env, &key));
    try std.testing.expectError(error.UnexpectedValueSize, concurrentReads(support.io, fixture.env, &.{0}, 2));
}

// ---------------------------------------------------------------------------
// Timing & statistics
// ---------------------------------------------------------------------------

const Clock: std.Io.Clock = .awake;

inline fn now(io: std.Io) std.Io.Timestamp {
    return .now(io, Clock);
}

inline fn elapsedNs(io: std.Io, start: std.Io.Timestamp) u64 {
    return @intCast(start.untilNow(io, Clock).toNanoseconds());
}

/// A latency distribution, summarized as percentiles in microseconds.
///
/// Percentiles describe the shape of a right-skewed latency distribution far
/// better than mean ± stddev: p50 is the typical case, p99/p99.9 are the tail
/// latencies that dominate real-world request timeouts.
const Latency = struct {
    n: usize,
    p50: f64,
    p90: f64,
    p99: f64,
    p999: f64,
    max: f64,

    /// Consumes `samples_ns` (sorts it in place).
    fn compute(samples_ns: []u64) Latency {
        std.mem.sort(u64, samples_ns, {}, std.sort.asc(u64));
        return .{
            .n = samples_ns.len,
            .p50 = percentileUs(samples_ns, 0.50),
            .p90 = percentileUs(samples_ns, 0.90),
            .p99 = percentileUs(samples_ns, 0.99),
            .p999 = percentileUs(samples_ns, 0.999),
            .max = @as(f64, @floatFromInt(samples_ns[samples_ns.len - 1])) / 1000.0,
        };
    }

    fn print(self: Latency, log: *std.Io.Writer, name: []const u8) !void {
        try log.print(
            "| {s: <34} | {d: >9} | {d: >9.3} | {d: >9.3} | {d: >9.3} | {d: >9.3} | {d: >9.3} |\n",
            .{ name, self.n, self.p50, self.p90, self.p99, self.p999, self.max },
        );
    }
};

/// Linear-interpolated percentile of a sorted sample array, returned in µs.
fn percentileUs(sorted_ns: []const u64, q: f64) f64 {
    if (sorted_ns.len == 0) return 0;
    if (sorted_ns.len == 1) return @as(f64, @floatFromInt(sorted_ns[0])) / 1000.0;

    const rank = q * @as(f64, @floatFromInt(sorted_ns.len - 1));
    const lo: usize = @intFromFloat(@floor(rank));
    const frac = rank - @floor(rank);

    const a: f64 = @floatFromInt(sorted_ns[lo]);
    const b: f64 = @floatFromInt(sorted_ns[@min(lo + 1, sorted_ns.len - 1)]);
    return (a + (b - a) * frac) / 1000.0;
}

fn opsPerSecond(ops: usize, ns: u64) !f64 {
    if (ns == 0) return error.ZeroDuration;
    const seconds = @as(f64, @floatFromInt(ns)) / 1_000_000_000.0;
    return @as(f64, @floatFromInt(ops)) / seconds;
}

/// Formats a count with a metric suffix and 3 significant figures, e.g.
/// 892_000 -> "892k", 1_570_000 -> "1.57M", 121_832_359 -> "122M".
fn humanCount(buf: []u8, count: f64) []const u8 {
    const units = [_][]const u8{ "", "k", "M", "G", "T" };
    var v = count;
    var i: usize = 0;
    while (v >= 1000.0 and i + 1 < units.len) : (i += 1) v /= 1000.0;
    const suffix = units[i];

    // Choose decimals so the mantissa always carries 3 significant figures.
    const result = if (i == 0)
        std.fmt.bufPrint(buf, "{d:.0}", .{v})
    else if (v >= 100.0)
        std.fmt.bufPrint(buf, "{d:.0}{s}", .{ v, suffix })
    else if (v >= 10.0)
        std.fmt.bufPrint(buf, "{d:.1}{s}", .{ v, suffix })
    else
        std.fmt.bufPrint(buf, "{d:.2}{s}", .{ v, suffix });

    return result catch buf[0..0];
}

// ---------------------------------------------------------------------------
// Keys & values
// ---------------------------------------------------------------------------

/// Key size in bytes, set at build time with `-Dkey-size=N`. Must be at least 4
/// (keys encode a u32 index). The upper limit is checked against the open environment.
const key_size = config.key_size;

comptime {
    if (key_size < 4) @compileError("-Dkey-size must be at least 4 (keys encode a u32 index)");
    if (config.entries == 0 or config.entries > std.math.maxInt(u32)) @compileError("-Dentries must be in 1...4294967295");
    if (value_size == 0) @compileError("-Dvalue-size must be positive");
    if (latency_samples == 0 or concurrency_ops == 0) @compileError("-Dsamples and -Dread-ops must be positive");
}

/// Encodes the index `x` as a big-endian u32 in the leading 4 bytes, zero-padding
/// the rest. Big-endian keeps lexicographic (memcmp) order matching numeric order
/// — so ascending indices produce ascending keys, which cursor scans rely on —
/// and the varying bytes lead so keys diverge early rather than sharing a long
/// common prefix. At the default size of 4 there is no padding.
inline fn writeKey(buf: *[key_size]u8, x: u32) void {
    @memset(buf, 0);
    std.mem.writeInt(u32, buf[0..4], x, .big);
}

/// A reusable value payload. Its contents are irrelevant to LMDB, so a fixed
/// pattern lets us keep value generation out of the timed regions.
const value: [value_size]u8 = @splat(0x5a);

// ---------------------------------------------------------------------------
// Disposable directories managed by the shared benchmark support module
// ---------------------------------------------------------------------------

fn open(tmp: support.TempDir) !lmdb.Environment {
    var buffer: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.mem.printSentinel(&buffer, ".zig-cache/bench/{s}", .{tmp.name}, 0);
    const env = try lmdb.Environment.init(path, .{ .map_size = map_size });
    errdefer env.deinit();
    if (key_size > env.maxKeySize()) return error.KeyTooLarge;
    return env;
}

/// A populated environment plus the temp dir backing it, for read benchmarks.
const Fixture = struct {
    tmp: support.TempDir,
    env: lmdb.Environment,

    /// Creates a fresh environment and bulk-loads keys `0..entries` in ascending
    /// order (a single transaction). This setup is not timed.
    fn load() !Fixture {
        var tmp = try support.TempDir.create();
        errdefer tmp.cleanup();

        const env = try open(tmp);
        errdefer env.deinit();

        const txn = try env.transaction(.{ .mode = .ReadWrite });
        var consumed = false;
        defer if (!consumed) txn.abort();
        const db = try txn.database(null, .{});

        var key: [key_size]u8 = undefined;
        var i: u32 = 0;
        while (i < entries) : (i += 1) {
            writeKey(&key, i);
            try db.set(&key, &value);
        }
        consumed = true;
        try txn.commit();

        return .{ .tmp = tmp, .env = env };
    }

    fn deinit(self: *Fixture) void {
        self.env.deinit();
        self.tmp.cleanup();
    }
};

// ---------------------------------------------------------------------------
// Read benchmarks (latency)
// ---------------------------------------------------------------------------

/// Point-lookup latency inside a single long-lived read transaction: isolates
/// the cost of a `get` from transaction setup.
fn getSharedTxn(io: std.Io, env: lmdb.Environment, query: []const u32) !Latency {
    const txn = try env.transaction(.{ .mode = .ReadOnly });
    defer txn.abort();
    const db = try txn.database(null, .{});

    var key: [key_size]u8 = undefined;
    var checksum: u64 = 0;

    for (0..warmup) |i| {
        writeKey(&key, query[i % query.len]);
        checksum +%= (try checkedGet(db, &key))[0];
    }

    const samples = try gpa.alloc(u64, latency_samples);
    defer gpa.free(samples);

    for (samples, 0..) |*s, i| {
        writeKey(&key, query[i % query.len]);
        const start = now(io);
        const byte = (try checkedGet(db, &key))[0];
        s.* = elapsedNs(io, start);
        checksum +%= byte;
    }

    std.mem.doNotOptimizeAway(checksum);
    return Latency.compute(samples);
}

/// Point-lookup latency with a fresh read transaction (and dbi handle) per
/// operation: includes transaction begin/abort overhead, the realistic cost
/// when each lookup is its own unit of work.
fn getPerTxn(io: std.Io, env: lmdb.Environment, query: []const u32) !Latency {
    var key: [key_size]u8 = undefined;
    var checksum: u64 = 0;
    for (0..warmup) |i| {
        writeKey(&key, query[i % query.len]);
        checksum +%= try lookupOnce(env, &key);
    }
    const samples = try gpa.alloc(u64, latency_samples);
    defer gpa.free(samples);
    for (samples, 0..) |*sample, i| {
        writeKey(&key, query[i % query.len]);
        const start = now(io);
        const byte = try lookupOnce(env, &key);
        sample.* = elapsedNs(io, start);
        checksum +%= byte;
    }
    std.mem.doNotOptimizeAway(checksum);
    return Latency.compute(samples);
}

fn checkedGet(db: lmdb.Database, key: []const u8) ![]const u8 {
    const bytes = (try db.get(key)) orelse return error.MissingKey;
    if (bytes.len != value_size) return error.UnexpectedValueSize;
    return bytes;
}

// Return owned scalar data, never a slice borrowed from the aborted transaction.
fn lookupOnce(env: lmdb.Environment, key: []const u8) !u8 {
    const txn = try env.transaction(.{ .mode = .ReadOnly });
    defer txn.abort();
    const db = try txn.database(null, .{});
    return (try checkedGet(db, key))[0];
}

/// Durable single-key write latency: begin → put → commit (which fsyncs under
/// LMDB's default flags) for one key per transaction. This is dominated by the
/// storage device's fsync latency, *not* by LMDB — see the README note.
fn durableCommit(io: std.Io, env: lmdb.Environment, query: []const u32) !Latency {
    const samples = try gpa.alloc(u64, durable_samples);
    defer gpa.free(samples);

    var key: [key_size]u8 = undefined;
    for (samples, 0..) |*s, i| {
        writeKey(&key, query[i % query.len]);
        const start = now(io);
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        var consumed = false;
        defer if (!consumed) txn.abort();
        const db = try txn.database(null, .{});
        try db.set(&key, &value);
        consumed = true;
        try txn.commit();
        s.* = elapsedNs(io, start);
    }

    return Latency.compute(samples);
}

// ---------------------------------------------------------------------------
// Throughput benchmarks
// ---------------------------------------------------------------------------

/// Full ordered scan via a cursor; returns entries/second (best of `reps`).
fn fullScan(io: std.Io, env: lmdb.Environment, size: u32, reps: usize) !f64 {
    var best_ns: u64 = std.math.maxInt(u64);
    var checksum: u64 = 0;

    for (0..reps) |_| {
        const txn = try env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();
        const db = try txn.database(null, .{});
        const cursor = try db.cursor();
        defer cursor.deinit();

        const start = now(io);
        var scanned: usize = 0;
        var k = try cursor.goToFirst();
        while (k) |key| : (k = try cursor.goToNext()) {
            const v = try cursor.getCurrentValue();
            if (v.len != value_size) return error.UnexpectedValueSize;
            checksum +%= key[0] +% v[0];
            scanned += 1;
        }
        const ns = elapsedNs(io, start);
        if (scanned != size) return error.UnexpectedEntryCount;
        best_ns = @min(best_ns, ns);
    }

    std.mem.doNotOptimizeAway(checksum);
    return opsPerSecond(size, best_ns);
}

/// Overwrite every key once, in random order, in a single transaction (one
/// fsync amortized over the whole batch). Returns writes/second (best of
/// `reps`). Same-size overwrites don't grow the tree, so this is the cheap
/// write path — compare against `insertNewKeys` for the page-splitting case.
fn overwriteAll(io: std.Io, env: lmdb.Environment, order: []const u32, reps: usize) !f64 {
    var best_ns: u64 = std.math.maxInt(u64);

    for (0..reps) |_| {
        const txn = try env.transaction(.{ .mode = .ReadWrite });
        var consumed = false;
        defer if (!consumed) txn.abort();
        const db = try txn.database(null, .{});

        var key: [key_size]u8 = undefined;
        const start = now(io);
        for (order) |x| {
            writeKey(&key, x);
            try db.set(&key, &value);
        }
        consumed = true;
        try txn.commit();
        const ns = elapsedNs(io, start);

        best_ns = @min(best_ns, ns);
    }

    return opsPerSecond(order.len, best_ns);
}

/// Bulk-insert `order.len` brand-new keys into a fresh environment in a single
/// transaction. With `order` ascending this is the append-friendly best case;
/// with `order` shuffled it scatters inserts across the tree, forcing page
/// splits throughout — the realistic cost of growing a dataset. Returns
/// inserts/second (best of `reps`).
fn insertNewKeys(io: std.Io, order: []const u32, reps: usize) !f64 {
    var best_ns: u64 = std.math.maxInt(u64);

    for (0..reps) |_| {
        var tmp = try support.TempDir.create();
        defer tmp.cleanup();
        const env = try open(tmp);
        defer env.deinit();

        const txn = try env.transaction(.{ .mode = .ReadWrite });
        var consumed = false;
        defer if (!consumed) txn.abort();
        const db = try txn.database(null, .{});

        var key: [key_size]u8 = undefined;
        const start = now(io);
        for (order) |x| {
            writeKey(&key, x);
            try db.set(&key, &value);
        }
        consumed = true;
        try txn.commit();
        const ns = elapsedNs(io, start);

        best_ns = @min(best_ns, ns);
    }

    return opsPerSecond(order.len, best_ns);
}

// ---------------------------------------------------------------------------
// Concurrency benchmark
// ---------------------------------------------------------------------------

const Reader = struct {
    env: lmdb.Environment,
    dbi: lmdb.Database.DBI,
    query: []const u32,
    start_offset: usize,
    ops: usize,
    checksum: u64 = 0,
    completed: usize = 0,
    failure: ?anyerror = null,

    fn run(self: *Reader) void {
        self.read() catch |err| {
            self.failure = err;
        };
    }

    fn read(self: *Reader) !void {
        const txn = try self.env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();
        // The unnamed DBI was opened and committed by fixture setup before
        // workers start. Reuse it without concurrent mdb_dbi_open calls.
        const db = lmdb.Database{ .txn = txn, .dbi = self.dbi };
        var key: [key_size]u8 = undefined;
        for (0..self.ops) |i| {
            writeKey(&key, self.query[(self.start_offset + i) % self.query.len]);
            self.checksum +%= (try checkedGet(db, &key))[0];
            self.completed += 1;
        }
    }
};

/// Includes thread startup/join overhead; reports only successful, checked reads.
fn concurrentReads(io: std.Io, env: lmdb.Environment, query: []const u32, n: usize) !f64 {
    return concurrentReadsWithSpawner(io, env, query, n, std.Thread);
}

fn concurrentReadsWithSpawner(io: std.Io, env: lmdb.Environment, query: []const u32, n: usize, comptime Spawner: type) !f64 {
    const dbi = blk: {
        const txn = try env.transaction(.{ .mode = .ReadOnly });
        defer txn.abort();
        break :blk (try txn.database(null, .{})).dbi;
    };
    const readers = try gpa.alloc(Reader, n);
    defer gpa.free(readers);
    const threads = try gpa.alloc(std.Thread, n);
    defer gpa.free(threads);
    for (readers, 0..) |*r, i| {
        r.* = .{ .env = env, .dbi = dbi, .query = query, .start_offset = i * (query.len / @max(n, 1)), .ops = concurrency_ops };
    }
    var spawned: usize = 0;
    defer for (threads[0..spawned]) |thread| thread.join();
    const start = now(io);
    for (threads, readers) |*thread, *reader| {
        thread.* = try Spawner.spawn(.{}, Reader.run, .{reader});
        spawned += 1;
    }
    for (threads[0..spawned]) |thread| thread.join();
    spawned = 0;
    const ns = elapsedNs(io, start);
    var checksum: u64 = 0;
    var completed: usize = 0;
    for (readers) |r| {
        if (r.failure) |err| return err;
        if (r.completed != r.ops) return error.IncompleteReads;
        checksum +%= r.checksum;
        completed += r.completed;
    }
    std.mem.doNotOptimizeAway(checksum);
    return opsPerSecond(completed, ns);
}

// ---------------------------------------------------------------------------
// Output
// ---------------------------------------------------------------------------

var stdout_buffer: [4096]u8 = undefined;

fn latencyHeader(log: *std.Io.Writer, title: []const u8) !void {
    try log.print("**{s}** (microseconds)\n\n", .{title});
    try log.print(
        "| {s: <34} | {s: >9} | {s: >9} | {s: >9} | {s: >9} | {s: >9} | {s: >9} |\n",
        .{ "", "samples", "p50", "p90", "p99", "p99.9", "max" },
    );
    try log.print(
        "| {s:-<34} | {s:->9} | {s:->9} | {s:->9} | {s:->9} | {s:->9} | {s:->9} |\n",
        .{ ":", ":", ":", ":", ":", ":", ":" },
    );
}

fn throughputRow(log: *std.Io.Writer, name: []const u8, ops_per_s: f64) !void {
    var buf: [32]u8 = undefined;
    try log.print("| {s: <44} | {s: >9} |\n", .{ name, humanCount(&buf, ops_per_s) });
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

pub fn main() !void {
    support.init();
    defer support.deinit();
    const io = support.io;

    const cpu_count = std.Thread.getCpuCount() catch 1;

    var stdout = std.Io.File.stdout().writer(io, &stdout_buffer);
    const log = &stdout.interface;

    try log.print("## {d} entries (key {d}B, value {d}B)\n\n", .{ entries, key_size, value_size });
    try log.flush();

    // Precompute a random query stream (existing keys) and a random insertion
    // order (a permutation of every key), outside any timed region.
    const query = try gpa.alloc(u32, latency_samples);
    defer gpa.free(query);
    const ascending = try gpa.alloc(u32, entries);
    defer gpa.free(ascending);
    const shuffled = try gpa.alloc(u32, entries);
    defer gpa.free(shuffled);
    {
        var prng = std.Random.DefaultPrng.init(0x5eed);
        const rand = prng.random();
        for (query) |*q| q.* = rand.uintLessThan(u32, entries);
        for (ascending, shuffled, 0..) |*a, *s, i| {
            a.* = @intCast(i);
            s.* = @intCast(i);
        }
        rand.shuffle(u32, shuffled);
    }

    // Scan reps scale inversely with the dataset size to keep wall-clock bounded.
    const scan_reps = std.math.clamp(20_000_000 / entries, 5, 2_000);
    const write_reps = 3;

    var fixture = try Fixture.load();
    defer fixture.deinit();
    const env = fixture.env;

    // --- Latency ---
    try latencyHeader(log, "Operation latency");
    try (try getSharedTxn(io, env, query)).print(log, "get (shared read txn)");
    try (try getPerTxn(io, env, query)).print(log, "get (new read txn per op)");
    try (try durableCommit(io, env, query)).print(log, "durable commit (1 write/txn)");
    try log.print("\n", .{});
    try log.flush();

    // --- Throughput ---
    try log.print("**Throughput** (operations/second)\n\n", .{});
    try log.print("| {s: <44} | {s: >9} |\n", .{ "", "ops / s" });
    try log.print("| {s:-<44} | {s:->9} |\n", .{ ":", ":" });
    try throughputRow(log, "full scan (cursor)", try fullScan(io, env, entries, scan_reps));
    try throughputRow(log, "overwrite all keys, random order (1 txn)", try overwriteAll(io, env, shuffled, write_reps));
    try throughputRow(log, "insert new keys, ascending (1 txn)", try insertNewKeys(io, ascending, write_reps));
    try throughputRow(log, "insert new keys, random order (1 txn)", try insertNewKeys(io, shuffled, write_reps));
    try log.print("\n", .{});
    try log.flush();

    // --- Concurrent reads ---
    try log.print("**Concurrent reads** ({d} CPUs available)\n\n", .{cpu_count});
    try log.print(
        "| {s: >7} | {s: >13} | {s: >13} | {s: >8} |\n",
        .{ "threads", "total reads/s", "per-thread/s", "scaling" },
    );
    try log.print(
        "| {s:->7} | {s:->13} | {s:->13} | {s:->8} |\n",
        .{ ":", ":", ":", ":" },
    );
    var baseline: f64 = 0;
    for (thread_counts) |n| {
        if (n > cpu_count) continue;
        const total = try concurrentReads(io, env, query, n);
        if (n == 1) baseline = total;
        var total_buf: [32]u8 = undefined;
        var per_buf: [32]u8 = undefined;
        try log.print(
            "| {d: >7} | {s: >13} | {s: >13} | {d: >7.2}x |\n",
            .{
                n,
                humanCount(&total_buf, total),
                humanCount(&per_buf, total / @as(f64, @floatFromInt(n))),
                total / baseline,
            },
        );
    }
    try log.print("\n", .{});
    try log.flush();

    // --- Storage ---
    const stat = try env.stat();
    const total_pages = stat.branch_pages + stat.leaf_pages + stat.overflow_pages;
    const data_bytes = total_pages * stat.psize;
    const bytes_per_entry = @as(f64, @floatFromInt(data_bytes)) /
        @as(f64, @floatFromInt(@max(stat.entries, 1)));
    try log.print("**Storage** (after read/write workloads, {d} entries)\n\n", .{stat.entries});
    try log.print(
        "| {s: >9} | {s: >5} | {s: >8} | {s: >8} | {s: >8} | {s: >10} | {s: >11} |\n",
        .{ "page size", "depth", "branch", "leaf", "overflow", "data (KiB)", "bytes/entry" },
    );
    try log.print(
        "| {s:->9} | {s:->5} | {s:->8} | {s:->8} | {s:->8} | {s:->10} | {s:->11} |\n",
        .{ ":", ":", ":", ":", ":", ":", ":" },
    );
    try log.print(
        "| {d: >9} | {d: >5} | {d: >8} | {d: >8} | {d: >8} | {d: >10.1} | {d: >11.1} |\n",
        .{
            stat.psize,
            stat.depth,
            stat.branch_pages,
            stat.leaf_pages,
            stat.overflow_pages,
            @as(f64, @floatFromInt(data_bytes)) / 1024.0,
            bytes_per_entry,
        },
    );
    try log.print("\n", .{});
    try log.flush();
}
