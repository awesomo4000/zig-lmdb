# Testing the Zig wrapper

`mise install` supplies Zig 0.17.1. Run `mise run check` for
formatting, builds, all four optimization modes, seeded histories, corpus replay,
and process-death recovery. Native CI runs on Linux, macOS, and Windows. Fuzzing
runs on Linux; Zig's coverage-guided runner does not support Windows yet.

All coordinators are Zig programs: crash recovery, bounded fuzzing, and
cross-compilation. No Python or Bash runtime is required by these tasks.
`zig build test-tools` exercises child-process exit, readiness, malformed
checkpoints, timeout termination/reaping, and fuzz-result validation. On Unix,
it also drives a fake compiler through success, zero-exit failure diagnostics,
missing reports, nonzero exits, and timeout scenarios. Actual coverage-guided
fuzzing remains a separate check.

`mise run test:cross` compiles ten targets without running foreign executables.
To choose targets explicitly, use `zig build test-cross -- aarch64-freebsd`.
See [native platform validation](docs/native-validation.md) for reproducible commands
and the distinction between native execution and cross-compilation.

`zig build test-bench` checks percentile calculations, lookup results, propagation
of reader failures, and worker cleanup after an injected partial thread-spawn
failure. These tests use small disposable databases and also run in
`zig build test`; they do not run the full performance workload.

## Pure controller testing

`mise run test:state` runs the `BulkState` tests without linking LMDB or libc.
They check deferred completion and protocol misuse, every effect-failure position
in a batch history, sync retries without recommit, and 128,000 seeded requests
with injected failures against an independent in-memory transaction store. The
controller stores no payload, so the fake store owns the records. These tests
also run as part of `zig build test` in all optimization modes. Real database
integration tests continue to exercise the synchronous adapter.

See [the sans-I/O integration contract](docs/sans-io.md) for completion, cancellation,
and handle-ownership semantics.

## Deterministic histories and replay

```sh
mise run test:stress
mise exec -- zig build stress -Dstress-seed=1234 -Dstress-cases=1000 --summary all
mise exec -- zig build stress -Dstress-input=test/corpus/cursor-resize.bin
```

Each seed generates 256 four-byte commands. The harness independently models
values and duplicate sets, checks every key, forward/backward cursor traversal,
and entry counts after each operation. Histories include overwrite, no-overwrite,
ordered append and rejected append, cursor update/delete/seek, nested commit and
abort, outer commit and abort, reopen, resize, and held MVCC snapshots. Snapshots
are checked while later writes execute, including after commits.

Failures print the exact seed/replay command, byte offset, operation, and raw input
in hexadecimal. Save that hex as a binary file and use `-Dstress-input=...` to
replay it (maximum 1024 bytes). Keep reduced failures in `test/corpus/` and add a
normal regression test. Seed replay is tied to the pinned Zig PRNG implementation;
raw histories are the more durable reproducer.

This is deterministic API scheduling against real LMDB. It is **not full-system
DST**: mmap, disk I/O, locks, and OS scheduling are not simulated. Histories use
`no_sync` for throughput and say nothing about power-loss durability. A separate
native test exercises four real reader threads during 1,000 write transactions.

## Coverage-guided fuzzing

```sh
mise run test:fuzz
mise exec -- zig build fuzz-bounded -- --runs 10000 --timeout 600
# Interactive/unbounded exploration, stopped manually:
mise exec -- zig build fuzz --fuzz -j2
```

The fuzzer drives the same state machine through Zig's Smith generator, with
bounded history length and a fixed key/value universe. It explores API sequences,
not arbitrary corrupted database files or deliberately invalid pointer lifetimes.
Zig coverage is enabled using LLVM. C coverage hooks are disabled because this
Zig toolchain does not provide the Clang sanitizer-coverage symbols; LMDB still
runs in full, with C safety checks except its existing alignment exemption.
Coverage percentages include harness/standard-library code and are **not wrapper
line-coverage percentages**. This configuration does not claim ASan/TSan coverage.

The Zig runner enforces a time budget, saves `.zig-cache/fuzz-run.log`, requires
an actual execution report, and treats failure diagnostics as failures even if
Zig exits zero. A timeout fails the run and kills its process group on Unix.
Counts can exceed the requested budget slightly because workers run concurrently.
Preserve `.zig-cache/v/` and the log to retain Zig coverage/corpus state; raw inputs
printed by the harness can be replayed independently of that cache.

PR CI runs 1,000 histories and a 1,000-execution fuzz budget. Nightly CI raises
those budgets to 10,000 histories and 100,000 fuzz executions, with hard job and
process time limits. GitHub run IDs seed the histories; failures print exact seeds.

## Failure and recovery coverage

- Every Zig allocation in a sorted-loader scenario is failed in turn using
  `checkAllAllocationFailures`, with allocator leak checking.
- Map exhaustion poisons a real write transaction; the test checks failed commit,
  consumed-handle cleanup, discarded bulk counts, and subsequent writer reuse.
- Reader slots are exhausted, released, and reused.
- Concurrent-reader tests wait for every reader to start and require reader
  progress throughout the writer workload. Their 256 MiB map leaves headroom
  for old pages pinned by readers on hosts with larger pages; exhaustion is tested
  separately with deliberately small maps.
- Read-only mutation attempts check LMDB 1.0's explicit `MDB_IS_READONLY` error.
- Cursor value growth/shrinkage is checked with ordinary and maximum-sized keys.
- `mise run test:crash` kills a child without cleanup after 0, 1, 16, 63, 127,
  or 128 uncommitted writes, and after an acknowledged commit. It reopens the
  environment, checks every record, and verifies a new writer can acquire the lock.
  These checks use default synchronous durability and disposable temp directories.

Crash checkpoints prove process-death recovery at those boundaries. They do not
simulate a machine losing power, a kill inside `fsync`, torn sectors, ENOSPC/EIO,
or an adversarial filesystem. Those require OS/storage fault injection in an
isolated VM. There is no injected C malloc-failure campaign yet. Thread testing
samples real schedules; it is not exhaustive schedule exploration.

## API lifetime constraints

Transaction/Environment/Cursor structs are copyable handles. Closing a copy twice,
using one after close/commit, or retaining borrowed slices across invalidating
writes is outside the API contract and remains unsafe. Tests obey these lifetimes.
Named DBI handles must be opened and the opening transaction committed before use
from overlapping transactions. `write_map` disallows nested write transactions.
Do not interpret passing fuzz runs as a proof that misuse is memory-safe.

## LMDB upgrade validation

The dependency pins LMDB 1.0.4 from the official OpenLDAP GitHub mirror and a
content hash. Its tag resolves to the same commit as the authoritative repository:
`a2a8fb6c51ecbabae051ed2bf0c0230cc3bf9e5a`. The mirror avoids archive-server rate limits.
LMDB 0.9 databases must be exported with 0.9 tools and imported into a fresh
1.0 environment; see the README. Tests use newly created environments. Existing
production databases and the migration of application-specific data are not tested
or modified by this suite.
