#!/usr/bin/env python3
"""Bound fuzzing and fail closed on diagnostics, including zero-exit failures."""
import argparse
import os
import signal
import pathlib
import re
import subprocess
import sys

parser = argparse.ArgumentParser()
parser.add_argument("--runs", type=int, default=1000)
parser.add_argument("--timeout", type=int, default=600)
args = parser.parse_args()
if args.runs <= 0 or args.timeout <= 0:
    parser.error("runs and timeout must be positive")
log = pathlib.Path(".zig-cache/fuzz-run.log")
log.parent.mkdir(parents=True, exist_ok=True)
command = ["zig", "build", "fuzz", f"--fuzz={args.runs}", "-j2", "--summary", "all"]
with log.open("w") as output:
    proc = subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT, start_new_session=(os.name == "posix"))
    try:
        status = proc.wait(timeout=args.timeout)
    except (subprocess.TimeoutExpired, KeyboardInterrupt):
        if os.name == "posix":
            os.killpg(proc.pid, signal.SIGKILL)
        else:
            proc.kill()
        proc.wait()
        print(f"Fuzz run interrupted or exceeded {args.timeout}s; see {log}", file=sys.stderr)
        sys.exit(1)
text = log.read_text()
print(text, end="")
# Some Zig releases report a discovered failing input with a zero exit status.
failed = re.search(r"(?im)(error:|panic:|\b[1-9][0-9]* (?:fail|failed|crashed)\b)", text)
reports = re.findall(r"Runs: (\d+) -> (\d+)", text)
if status or failed or not reports or not any(int(b) > int(a) for a, b in reports):
    print(f"Fuzz run failed or produced no execution report; see {log}", file=sys.stderr)
    sys.exit(1)
