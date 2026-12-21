# Benchmarks

Run `mise exec -- zig build bench`. The harness and its LMDB dependency default
to `fast` optimization; use `-Dbench-optimize=debug` to debug the harness.
This setting is separate from the regular build's `-Doptimize` option.

The suite reports:

- Read latency percentiles (p50/p90/p99/p99.9/max), separating a shared read
  transaction from a fresh transaction per lookup.
- Durable single-write transaction latency, including commit under LMDB's default
  synchronization settings.
- Cursor-scan throughput, random overwrites, and fresh ascending/random inserts.
  Ascending inserts use ordinary puts, not `MDB_APPEND`.
- Aggregate reads per second with 1, 2, 4, and 8 threads, capped by available CPUs.
- B-tree page counts, depth, and bytes per entry after the read/write workloads.
  These page totals exclude metadata, free pages, and other file overhead.

```sh
# Default: 1,000 entries, 4-byte keys, 32-byte values.
mise exec -- zig build bench
# A larger workload.
mise exec -- zig build bench -Dentries=1000000 -Dkey-size=16 -Dvalue-size=64
# Short smoke run; not a meaningful tail-latency measurement.
mise exec -- zig build bench -Dentries=32 -Dsamples=16 -Dread-ops=64
# Existing bulk-loader comparison; optimize explicitly.
mise exec -- zig build bench-bulk -Doptimize=fast
```

| Option | Default | Constraint |
| --- | ---: | --- |
| `entries` | 1000 | Positive, fits in a u32 |
| `key-size` | 4 | At least 4; checked against `env.maxKeySize()` after opening |
| `value-size` | 32 | Positive |
| `samples` | 100000 | Positive; durable commit samples capped at 2000 |
| `read-ops` | 200000 | Positive, per reader thread |

Database mappings and allocations scale with the dataset; large settings can
exceed available address space or memory. Arithmetic overflow in compile-time
configuration is rejected by Zig. Large values may exercise overflow pages.

Data generation and fixture loading happen outside timed regions. Read latency
includes clock and result-checking overhead; per-transaction reads also include
database-handle acquisition and abort. Throughput rows report the best repetition,
not sustained or tail performance. Concurrent throughput includes thread startup
and joining, without a synchronized start barrier. Workers reuse a database
handle acquired before launching threads, and any failed or missing read fails
the run. Durable write timings depend strongly on the filesystem and storage.

All databases live in unique disposable directories under `.zig-cache/bench`
and are cleaned up after use. No existing application database is opened.
Results depend on compiler, LMDB version, hardware, filesystem, and workload;
the old upstream machine-specific numbers are not measurements of this fork.

The workload design is adapted from nDimensional/zig-lmdb commit
[`b2d0f4d`](https://github.com/nDimensional/zig-lmdb/commit/b2d0f4d76aed4eb48bd219671f72107fbc7004b9),
with lifetime, error-handling, configuration, and portability fixes.
