# Native platform validation

Use Zig 0.17.1 and the LMDB dependency pinned in `build.zig.zon`. Run validation
in an isolated working directory with disposable databases.

```sh
zig build install test stress fuzz test-crash -j1 --test-timeout 10m --summary all
zig build test -Doptimize=safe -j1 --test-timeout 10m --summary all
zig build test-bench -Doptimize=fast -j1 --test-timeout 10m --summary all
zig build test-bench -Doptimize=small -j1 --test-timeout 10m --summary all
zig build bench -Dentries=128 -Dsamples=64 -Dread-ops=2000 -j1 --summary all
zig build bench -Dentries=16 -Dkey-size=512 -Dvalue-size=16384 -Dsamples=8 -Dread-ops=32 -Dbench-optimize=debug -j1 --summary all
```

The first command runs the integration, controller, benchmark, tooling,
seeded-history, and corpus-replay tests, plus seven process-kill/reopen
checkpoints. Safe mode runs the main test suite; benchmark regressions also run
in fast and small modes. Corpus replay is not a coverage-guided mutation campaign.

The bounded benchmark workloads exercise ordinary keys and values, keys above
511 bytes, and overflow-page values. They check functionality; their sample
budgets are too small for meaningful comparisons of tail latency or hardware.

Native execution validates operating-system behavior that cross-compilation
alone cannot test. Binaries may be built on the target platform or cross-compiled
and then executed there. Record the target platform, compiler version, test
commands, and exit status when reporting results.

Cross-compilation without execution is available through `zig build test-cross`.
Use `zig build test-cross -- aarch64-freebsd` to select a specific target.

These checks use disposable databases. Process-kill recovery does not simulate
power loss or establish durability for every storage device and filesystem.
Application database migration requires separate validation.
