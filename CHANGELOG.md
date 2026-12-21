# Changelog

## 0.3.1 — 12/21/2026

- Share statistics through `lmdb.Stat`, retaining `Environment.Stat` and
  `Database.Stat` aliases; test independent named-database counts and overwrites.
- Adapt upstream latency, throughput, concurrent-reader, and storage benchmarks
  with configurable datasets and matching optimized harness/LMDB builds.
- Correct benchmark transaction ownership and borrowed-value lifetimes, propagate
  reader failures, join workers after partial startup, and validate configuration
  and the environment-dependent key limit. Add benchmark regression tests.
- Validate the update natively on Windows x86-64, Linux x86-64/ARM64, and
  FreeBSD/OpenBSD ARM64, including safe tests, crash recovery, and both benchmark
  workloads.

## 0.3.0 — 12/18/2026

- Upgrade the minimum Zig version from 0.15.2 to 0.17.1 and pin it in mise.
- Move LMDB header translation into the build graph and migrate filesystem,
  timing, allocator, and language APIs to Zig 0.17.1.
- Add mise tasks for formatting, builds, all optimization modes, and cross-compilation.
- Add native CI for Linux, macOS, and Windows, plus cross-compilation checks.
- Expand regression coverage for rollback, persistence, read-only access, cursors,
  conditional inserts, bulk batches, allocation failures, and model-based operations.
- Fix sorted-loader key ownership on failed allocation/insertion and transaction
  ownership after failed bulk commits; fix transaction cleanup in the map-growth test.
- Build standalone benchmarks with explicit I/O and disposable directories.
- Include tests, benchmarks, and tools in the Zig package archive.

- Upgrade LMDB to 1.0.4 from the matching official OpenLDAP GitHub mirror. Existing
  0.9 environments require dump/reload into new directories; document migration.
- Expose the dynamic maximum key size and test page-size-dependent boundaries.
- Add seeded model-based histories, coverage-guided fuzzing, raw-input replay,
  process-kill recovery, native concurrent readers, reader exhaustion, and exhaustive
  sorted-loader allocation-failure testing, with bounded CI and nightly runs.
- Fix cursor value resizing corrupting a key borrowed from an LMDB page; preserve
  the discovered history as a regression corpus entry.
- Discard aborted bulk-batch counts and avoid partially initialized loader state.
- Map the LMDB 1.0 error codes explicitly, including read-only transaction errors.

- Extract the allocation-free, sans-I/O BulkState controller and expose it as a
  standalone Zig module; BulkLoader executes its effects synchronously against LMDB.
- Add explicit batch abort, effect-failure/retry tests, and 128,000 seeded pure
  controller requests. Direct loader counters now live under loader.state.
- Document the controller integration contract and LMDB 1.0.4 I/O coupling.
- Retain the direct Zig API and defer state machines for the full interface as a
  stretch goal. Update installation instructions to point to this fork.
- Replace Python crash/fuzz coordinators and the shell cross-compilation runner
  with Zig tools; mise now needs only Zig. Add process cleanup and runner tests.
- Use portable disposable paths instead of directory-handle path resolution in
  tests and benchmarks, supporting native NetBSD and OpenBSD runs.
- Synchronize concurrent-reader test startup/progress and allow enough map space
  for retained reader snapshots on hosts with larger pages.
