#!/usr/bin/env python3
"""Process-death tests, not power-loss or storage-fault simulation."""
import pathlib
import queue
import subprocess
import sys
import tempfile
import threading

worker = pathlib.Path(sys.argv[1]).resolve()

def run(*args):
    subprocess.run([str(worker), *map(str, args)], check=True, timeout=30)

cases = 0
for phase, writes in [("pending", n) for n in (0, 1, 16, 63, 127, 128)] + [("committed", 128)]:
    with tempfile.TemporaryDirectory(prefix="zig-lmdb-crash-") as directory:
        run("init", directory, 0)
        proc = subprocess.Popen([str(worker), phase, directory, str(writes)], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        ready = queue.Queue()
        reader = threading.Thread(target=lambda: ready.put(proc.stdout.readline()), daemon=True)
        reader.start()
        try:
            if ready.get(timeout=30) != b"READY\n":
                raise RuntimeError("worker exited before checkpoint: " + proc.stderr.read().decode())
            proc.kill()  # SIGKILL on Unix, TerminateProcess on Windows; no LMDB cleanup.
            proc.wait(timeout=30)
            if proc.returncode == 0:
                raise RuntimeError("worker did not terminate abnormally")
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.wait(timeout=30)
            reader.join(timeout=5)
            proc.stdout.close()
            proc.stderr.close()
        run("verify", directory, 1 if phase == "committed" else 0)
        # Prove the writer lock and environment are reusable after process death.
        run("init", directory, 0)
        run("verify", directory, 0)
        cases += 1
print(f"Crash recovery: {cases} acknowledged kill/reopen checkpoints passed")
