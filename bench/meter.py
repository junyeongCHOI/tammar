"""Measure the client inside its container, excluding Docker command latency."""
import os
import resource
import subprocess
import sys
from time import monotonic_ns


def expect(pipe, expected):
    line = pipe.readline()
    if line != expected:
        raise RuntimeError(f"Expected {expected!r}, got {line!r}")


with subprocess.Popen(sys.argv[1:], stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0) as child:
    expect(child.stdout, b"READY\n")
    print("READY", flush=True)
    for _ in range(int(os.environ["ROUNDS"]) + 1):
        expect(sys.stdin.buffer, b"GO\n")
        start = monotonic_ns()
        child.stdin.write(b"GO\n")
        expect(child.stdout, b"DONE\n")
        print(start, monotonic_ns(), flush=True)
    child.stdin.close()
    if child.wait(timeout=10):
        raise RuntimeError("Client exited unsuccessfully")
print("RSS", resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss, flush=True)
