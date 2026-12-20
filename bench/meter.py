"""Measure the client inside its container, excluding Docker command latency."""
import os
import resource
import subprocess
import sys
from time import monotonic_ns


def cpu_stats():
    # One private container per role. Include runtime threads and the meter.
    with open("/sys/fs/cgroup/cpu.stat") as stats:
        counters = dict(line.split() for line in stats)
    return int(counters["usage_usec"]), int(counters["nr_throttled"])


def expect(pipe, expected):
    line = pipe.readline()
    if line != expected:
        raise RuntimeError(f"Expected {expected!r}, got {line!r}")


with subprocess.Popen(sys.argv[1:], stdin=subprocess.PIPE, stdout=subprocess.PIPE) as child:
    expect(child.stdout, b"READY\n")
    print("READY", flush=True)
    measure = os.environ.get("MEASURE") == "1"
    for _ in range(int(os.environ["ROUNDS"]) + 1):
        expect(sys.stdin.buffer, b"GO\n")
        if measure:
            cpu, throttled = cpu_stats()
        start = monotonic_ns()
        child.stdin.write(b"GO\n")
        child.stdin.flush()
        expect(child.stdout, b"DONE\n")
        end = monotonic_ns()
        if measure:
            used, pauses = cpu_stats()
            print(start, end, used - cpu, pauses - throttled, flush=True)
        else:
            print(start, end, flush=True)
    child.stdin.close()
    if child.wait(timeout=10):
        raise RuntimeError("Client exited unsuccessfully")
print("RSS", resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss, flush=True)
