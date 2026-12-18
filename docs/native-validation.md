# Native platform validation

Validation on 12/18/2026 used Zig 0.17.1 and LMDB 1.0.4 in isolated workspaces.
The SSH runs built and executed native binaries; they were not cross-compilation
checks. Existing project checkouts and default compiler selections were preserved.

Each host ran:

```sh
zig build install test stress fuzz test-crash -j2 --test-timeout 10m --summary all
zig build test -Doptimize=safe -j2 --test-timeout 10m --summary all
```

This covers all four installed executables, 39 LMDB integration tests, seven pure
controller tests, fuzz-log validation, process-tooling integration checks, 64 seeded
histories, corpus replay, and seven process-kill/reopen checkpoints. Cached passing
steps may not appear in the fresh test count in Zig's build summary. `fuzz` without
`--fuzz` replays the seed corpus; it does not perform a mutation campaign.

| SSH target | Native platform | Debug build/tests | Safe tests |
| --- | --- | --- | --- |
| `titmouse-winny` | Ubuntu Linux, x86-64 | Passed | Passed |
| `winny` | Windows 11, x86-64 | Passed | Passed |
| `razzle` | Debian Linux, Raspberry Pi ARM64 | Passed | Passed |
| `razzle-freebsd` | FreeBSD 15.1, ARM64 | Passed | Passed |
| `razzle-netbsd` | NetBSD 11.1, ARM64 | Passed | Passed |
| `razzle-openbsd` | OpenBSD 8.0, ARM64 | Passed | Passed |

Additional checks:

- The final RPi Safe integration executable passed 20 consecutive full-suite runs.
- Linux x86-64 completed 1,140 coverage-guided executions using the Zig fuzz runner
  with a 1,000-execution requested budget. Concurrent workers can exceed the budget.
- The local macOS ARM64 suite passed all four optimization modes; the cross runner
  passed all ten configured targets. Neither proves native execution on an
  untested OS/architecture combination.

## Findings addressed

- NetBSD and OpenBSD do not support Zig 0.17.1 directory-handle path resolution.
  Tests and benchmarks now pass their already-known disposable directory paths.
- On the RPi, concurrent readers could retain enough old pages to exhaust the
  test's 10 MiB map. This was `MDB_MAP_FULL`, not a torn-read mismatch. The test now
  has a 256 MiB map and explicit reader startup/progress synchronization. Dedicated
  map-exhaustion tests retain their small maps.
- The Zig process coordinator force-terminates and reaps timed-out children before
  joining a wait. Canceling a Zig 0.17.1 wait alone can discard the handle while
  leaving the child alive. Tooling tests check that the child process is gone.
- Python coordinators and the Bash cross-compilation script were replaced with
  Zig programs. The project now requires only Zig through mise.

## Host setup observations

NetBSD's RAM-backed `/tmp` was too small for a compiler plus build cache; its
workspace was moved to `/var/tmp`. Durable-write tests are slower on the BSD VMs,
so these runs allowed ten minutes per test rather than the normal three-minute
budget.

OpenBSD had incomplete Python files, a broken Git HTTPS helper, and damaged package
metadata. Package installation attempts failed. The final project checks require
none of that Python setup; source and the verified LMDB cache were transferred over
SSH. The host's package database still needs separate attention.

These tests use disposable databases. They do not exercise existing `kb` data or
validate migration of an application's LMDB 0.9 environment.
