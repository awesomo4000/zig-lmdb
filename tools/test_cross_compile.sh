#!/usr/bin/env bash
set -uo pipefail

# Compile the complete API test suite and every executable; do not run foreign binaries.
targets=(x86_64-linux-gnu aarch64-linux-gnu x86_64-macos aarch64-macos x86_64-windows-gnu aarch64-windows-gnu x86_64-freebsd aarch64-freebsd x86_64-netbsd aarch64-netbsd)
if (( $# )); then targets=("$@"); fi
failed=0
for target in "${targets[@]}"; do
    echo "Compiling $target"
    if ! zig build install test-build -Dtarget="$target" -Doptimize=small --summary failures; then
        failed=$((failed + 1))
    fi
done
echo "Cross compilation: $((${#targets[@]} - failed)) passed, $failed failed"
(( failed == 0 ))
