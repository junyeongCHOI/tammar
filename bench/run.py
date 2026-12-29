"""Run isolated Valkey checks and benchmarks with Docker and Python 3.9+."""
import argparse
import hashlib
import json
import math
import os
import select
import statistics
import subprocess as sp
import sys
import tempfile
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from time import monotonic

ROOT = Path(__file__).resolve().parents[1]
CLIENTS = {
    "node": ["node", "bench/client.mjs"],
    "bun": ["bun", "bench/client.mjs"],
    "go": ["go-client"],
    "python": ["python", "bench/python.py"],
    "rust": ["rust-client"],
}
CHECK_CASES = {"bulk": (1000, 1000), "fast": (1, 16), "split": (1, 16)}
LIBRARIES = ("tammar", "bullmq", "bee-queue")
MODES = {"single": (1, 512), "auto": (64, 4096), "bulk": (512, 16384), "fast": (1, 1024), "split": (1, 1024)}
LIMITS = {**MODES, "turn": (25, 8000), "fanout": (64, 8192), "legacy": (256, 4096)}


def docker(*args):
    return sp.check_output(["docker", *args], cwd=ROOT, text=True).strip()


# Keep the full random UUID layout while filling records in bounded chunks.
_VERSION = bytes((b & 15) | 64 for b in range(256))
_VARIANT = bytes((b & 63) | 128 for b in range(256))
_PRINTABLE = bytes(b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"[b & 63] for b in range(256))


def fixtures(folder, shards, jobs, size, ascii_only):
    stride = 16 + size
    chunk = max(1, (1024 * 1024) // stride)
    for shard in range(shards):
        prefix = shard.to_bytes(8, "big")
        with (folder / f"jobs{shard}.bin").open("wb") as f:
            for start in range(0, jobs, chunk):
                count = min(jobs - start, chunk)
                if shards == 1:
                    data = bytearray(os.urandom(count * stride))
                    if ascii_only:
                        for i in range(16, len(data), stride):
                            data[i:i + size] = data[i:i + size].translate(_PRINTABLE)
                else:
                    # Preserve the ordinal, shard and deterministic first 32 bytes
                    # used by the scale clients. Generate random tails in bulk.
                    data = bytearray(os.urandom(count * stride)) if size > 32 else bytearray(count * stride)
                    for i in range(count):
                        ordinal = (start + i).to_bytes(8, "big")
                        digest = hashlib.sha256(prefix + ordinal).digest()
                        pos = i * stride
                        data[pos:pos + 16] = digest[:16]
                        data[pos:pos + 6] = ordinal[:6]
                        data[pos + 9:pos + 11] = ordinal[6:]
                        data[pos + 15] += shard - digest[15] % shards
                        data[pos + 16:pos + min(stride, 48)] = digest[:size]
                data[6::stride] = data[6::stride].translate(_VERSION)
                data[8::stride] = data[8::stride].translate(_VARIANT)
                f.write(data)


def receive(process, timeout=45):
    # A single read can include both a round time and the following RSS line.
    # Bound the entire line, including when a stalled client wrote half a reply.
    deadline = monotonic() + timeout
    buf = process.replies
    while b"\n" not in buf:
        left = deadline - monotonic()
        if left <= 0 or not select.select([process.stdout], [], [], left)[0]:
            raise TimeoutError("Client stalled")
        chunk = os.read(process.stdout.fileno(), 4096)
        if not chunk:
            raise RuntimeError("Unexpected client exit")
        buf.extend(chunk)
        if len(buf) > 8192:
            raise RuntimeError("Oversized client reply")
    end = buf.index(b"\n")
    reply = bytes(buf[:end]).split()
    del buf[:end + 1]
    if not reply:
        raise RuntimeError("Unexpected client exit")
    return reply


def launch(stack, command, env=None):
    proc = stack.enter_context(sp.Popen(command, env=env, stdin=sp.PIPE, stdout=sp.PIPE, bufsize=0))
    proc.replies = bytearray()
    stack.callback(proc.kill)
    return proc


def client(stack, container, args, env):
    flags = [item for k, v in env.items() for item in ("-e", f"{k}={v}")]
    return launch(stack, ["docker", "exec", "-i", *flags, container, "python", "bench/meter.py", *args])


def integration(cluster):
    def check(container, *args):
        return sp.run(["docker", "exec", "-e", "TAMMAR_TEST_CONTAINER=1", container, *args],
                      text=True, stdout=sp.PIPE, stderr=sp.STDOUT)

    def report(result):
        print(result.stdout, end="", flush=True)
        result.check_returncode()

    def matrix():
        # Only two file sizes are needed for all 120 combinations. Finish all
        # users of a file before replacing it for the next group.
        groups = {}
        for mode, (width, n) in CHECK_CASES.items():
            groups.setdefault(width + n, []).append(mode)
        for jobs, modes in groups.items():
            fixtures(cluster.input, 1, jobs, 32, False)
            report(check(cluster.pub[0], "python", "bench/interop.py", *modes))

    common = ["./test/boundaries.mjs", "./test/integration.mjs", "./test/maintenance.mjs",
              "./test/packet-release.mjs", "./test/shard-loss.mjs", "./test/concurrent-edits.mjs", "./test/scripts.mjs"]
    # Concurrent checks use disjoint namespaces. Print each suite as a unit
    # so the matrix output never breaks a TAP record or a Python traceback.
    with ThreadPoolExecutor(max_workers=2) as worker:
        interop = worker.submit(matrix)
        python = worker.submit(check, cluster.sub[0], "python", "-m", "unittest", "discover", "-s", "sdk/python/tests")
        # Start the large-response tests early. The Redis parser releases its
        # buffer pool gradually, while the remaining files run in other processes.
        report(check(cluster.sub[0], "node", "--test", "--test-concurrency=2",
                     "./test/persistence.mjs", *common,
                     "./test/groups.mjs", "./test/fair.mjs", "./test/resilience.mjs"))
        report(check(cluster.sub[0], "bun", "test", *common))
        report(python.result())
        interop.result()
    # These suites lower the server's maxmemory, so nothing else may run beside them.
    report(check(cluster.sub[0], "node", "--test", "./test/memory.mjs"))
    report(check(cluster.sub[0], "python", "-m", "unittest", "discover", "-s", "sdk/python/tests", "-p", "memory.py"))


class Cluster:
    def __init__(self, stack, image, count, *, subscriber_only=False, publish_only=False, checking=False):
        self.input = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.dataset = None
        self.ports = [str(6379 + i) for i in range(count)]
        self.db, self.pub, self.sub = [], [], []
        self.publish_only = publish_only
        roles = (self.sub,) if subscriber_only else (self.pub, self.sub)
        if publish_only:
            roles = (self.pub,)

        def start(*args, cpus=1):
            network = "container:" + self.db[0] if self.db else "none"
            cid = docker("run", "-d", "--rm", f"--cpus={cpus}", "--memory=1g",
                         "--network", network, *args)
            stack.callback(docker, "rm", "-fv", cid)
            return cid

        for port in self.ports:
            self.db.append(start("valkey/valkey:9.2.2", "valkey-server", "--port", port,
                                 "--bind", "127.0.0.1", "--save", "", "--appendonly", "no"))
            for role in roles:
                # Only the non-benchmark check runs Python and JS side by side.
                role.append(start("-v", f"{self.input}:/input:ro", image, "sleep", "infinity",
                                  cpus=2 if checking and role is self.sub else 1))

        if checking:
            db = start("valkey/valkey:9.2.2", "valkey-server", "--port", "6380", "--bind", "127.0.0.1",
                       "--cluster-enabled", "yes", "--cluster-announce-ip", "127.0.0.1", "--save", "", "--appendonly", "no")
            docker("exec", db, "sh", "-c", """
                until valkey-cli -p 6380 cluster addslotsrange 0 16383; do sleep 0.1; done
                until valkey-cli -p 6380 cluster info | grep -q cluster_state:ok; do sleep 0.1; done
            """)

    def counters(self):
        cpu = net = memory = scripts = script_us = 0
        for db, port in zip(self.db, self.ports):
            info = docker("exec", db, "valkey-cli", "-p", port, "INFO", "cpu", "stats", "memory", "commandstats")
            fields = dict(line.split(":", 1) for line in info.splitlines() if ":" in line)
            cpu += float(fields["used_cpu_sys"]) + float(fields["used_cpu_user"])
            net += int(fields["total_net_input_bytes"]) + int(fields["total_net_output_bytes"])
            memory += int(fields["used_memory"])
            for op in ("evalsha", "eval"):
                metrics = dict(pair.split("=", 1) for pair in fields.get("cmdstat_" + op, "calls=0").split(","))
                scripts += int(metrics["calls"])
                script_us += int(metrics.get("usec", 0))
        return cpu, net, memory, scripts, script_us

    def run(self, sender, receiver, *, mode="bulk", scheduled=False, width=1000, n=16000,
            size=32, rounds=5, warm=2, sessions=1, concurrency=1, measure=False):
        library = sender in LIBRARIES
        shards = len(self.db)
        roles = [("pub", sender, self.pub)]
        if self.publish_only:
            receiver = None
            measure = True
        else:
            roles.insert(0, ("sub", receiver, self.sub))
        session_stats = []
        dataset = (shards, width + (rounds + warm) * n, size, library)
        if self.dataset != dataset:
            fixtures(self.input, *dataset)
            self.dataset = dataset
        rates, rss = [], {"pub": [], "sub": []}
        elapsed, client_us = [], {"pub": 0, "sub": 0}
        throttled = {"pub": [], "sub": []}
        cpu = net = memory = scripts = script_us = 0
        env = dict(SHARDS=",".join(f"redis://127.0.0.1:{port}" for port in self.ports),
                   MODE=mode, WIDTH=width, N=n, ROUNDS=rounds + warm, SIZE=size,
                   CONCURRENCY=concurrency, MEASURE=int(measure),
                   SCHED=int(scheduled), GOMAXPROCS=1, LIBRARY=sender if library else "")
        for _ in range(sessions):
            # Only IDs of private containers created by this run are used here.
            for db, port in zip(self.db, self.ports):
                if docker("exec", db, "valkey-cli", "-p", port, "FLUSHDB", "SYNC") != "OK":
                    raise RuntimeError("Could not reset test database")
            env["NS"] = "bench" + uuid.uuid4().hex
            if self.publish_only:
                # Register on every shard and exit before the publisher starts.
                docker("exec", self.pub[0], "node", "--input-type=module", "-e", """
                    import { Queue } from './dist/index.js'
                    const [shards, namespace] = process.argv.slice(1)
                    const q = new Queue({shards: shards.split(','), namespace,
                        maintenanceIntervalMs: 0, completionGraceMs: 60000})
                    try { await q.createConsumerGroup(1, 'bench') } finally { await q.close() }
                """, env["SHARDS"], env["NS"])
                pub_before = client_us["pub"]
            with ExitStack() as stack:
                processes = []
                for i in range(shards):
                    for role, sdk, containers in roles:
                        key = "node" if sdk == "tammar" else sdk
                        args = CLIENTS.get(key, ["node", "bench/competitors.mjs"])
                        processes.append((role, client(stack, containers[i], args, dict(env, ROLE=role, INDEX=i))))
                # Launch every role before waiting, without including startup
                # in the measured rounds. Never issue GO until all are ready.
                for _, proc in processes:
                    if receive(proc) != [b"READY"]:
                        raise RuntimeError("Client not ready")
                for r in range(1 + warm + rounds):
                    if measure and r == warm + 1:
                        before = self.counters()
                    for _, proc in processes:
                        proc.stdin.write(b"GO\n")
                    times = [tuple(map(int, receive(proc))) for _, proc in processes]
                    if r > warm:
                        ns = max(t[1] for t in times) - min(t[0] for t in times)
                        rates.append(round(n * shards * 1e9 / ns))
                        if measure:
                            elapsed.append(ns)
                            for (role, _), t in zip(processes, times):
                                client_us[role] += t[2]
                                if t[3] and (not throttled[role] or throttled[role][-1] != len(rates)):
                                    throttled[role].append(len(rates))
                if measure:
                    after = self.counters()
                    cpu += after[0] - before[0]
                    net += after[1] - before[1]
                    memory += after[2] - before[2]
                    scripts += after[3] - before[3]
                    script_us += after[4] - before[4]
                    if self.publish_only:
                        jobs = n * shards * rounds
                        session_stats.append(dict(
                            total_jobs_s=round(jobs * 1e9 / sum(elapsed[-rounds:])),
                            median_jobs_s=statistics.median(rates[-rounds:]),
                            pub_us_job=round((client_us["pub"] - pub_before) / jobs, 3),
                            server_us_job=round((after[0] - before[0]) * 1e6 / jobs, 3),
                            script_us_job=round((after[4] - before[4]) / jobs, 3)))
                for role, proc in processes:
                    label, peak = receive(proc)
                    if label != b"RSS" or proc.wait(timeout=10):
                        raise RuntimeError("Client failed")
                    rss[role].append(int(peak) / 1024)
        queue = "scheduled" if scheduled else "immediate"
        if measure:
            jobs = n * shards * len(rates)
            stats = dict(sender=sender, receiver=receiver, shards=shards, queue=queue, mode=mode,
                         width=width, size=size, concurrency=concurrency, jobs=jobs,
                         median_jobs_s=statistics.median(rates), total_jobs_s=round(jobs * 1e9 / sum(elapsed)),
                         round_p95_ms=round(sorted(elapsed)[math.ceil(.95 * len(elapsed)) - 1] / 1e6, 2),
                         cpu_us_job=round((sum(client_us.values()) + cpu * 1e6) / jobs, 3),
                         pub_us_job=round(client_us["pub"] / jobs, 3),
                         sub_us_job=round(client_us["sub"] / jobs, 3),
                         script_us_job=round(script_us / jobs, 3),
                         server_us_job=round(cpu * 1e6 / jobs, 3), net_bytes_job=round(net / jobs, 2),
                         memory_delta_bytes_job=round(memory / jobs, 2), scripts_1k=round(scripts * 1000 / jobs, 2),
                         pub_peak_mib=round(max(rss["pub"]), 1), sub_peak_mib=round(max(rss["sub"], default=0), 1),
                         pub_throttled_rounds=throttled["pub"], sub_throttled_rounds=throttled["sub"],
                         samples=rates)
            if self.publish_only:
                stats.update(publish_only=True, sessions=session_stats)
            print(json.dumps(stats), flush=True)
            return stats
        print(f"{sender}->{receiver} {shards}x {queue} {mode}/{width} {size}B "
              f"{statistics.median(rates):,.0f} jobs/s  peak MiB pub={max(rss['pub']):.1f} "
              f"sub={max(rss['sub']):.1f}  samples={rates}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", nargs="?", default="compare", choices=["check", "compare", "sdks", "modes", "scale", "paths", "limits"])
    parser.add_argument("--clients", nargs="+", choices=CLIENTS, default=list(CLIENTS))
    parser.add_argument("--modes", nargs="+", choices=LIMITS)
    parser.add_argument("--publish-only", action="store_true", help="measure single publishes without a consumer in limits")
    parser.add_argument("--concurrency", type=int, nargs="+", default=[1, 2, 4, 8, 16])
    parser.add_argument("--shards", type=int, choices=(1, 2, 4), default=1)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--warmup", type=int, default=2, help="unmeasured rounds before each limits session")
    parser.add_argument("--sessions", type=int, default=1, help="fresh client processes per limits condition")
    parser.add_argument("--jobs", type=int, help="override the jobs per shard per measured round")
    parser.add_argument("--width", type=int, help="jobs per bulk or turn call in the limits suite")
    parser.add_argument("--size", type=int, default=256)
    parser.add_argument("--scheduled", action="store_true")
    opts = parser.parse_args()
    suite = opts.suite
    opts.modes = opts.modes or (["single"] if opts.publish_only else list(LIMITS))
    if opts.publish_only and (suite != "limits" or opts.modes != ["single"]):
        parser.error("use --publish-only with limits --modes single")
    if min(*opts.concurrency, opts.rounds, opts.size) < 1 or max(opts.concurrency) > 256:
        parser.error("choose concurrency 1..256 and positive rounds and size")
    if opts.warmup < 0 or opts.sessions < 1:
        parser.error("choose a nonnegative warmup and at least one session")
    if suite == "limits" and not any(m in MODES for m in opts.modes) and not {"node", "bun"}.intersection(opts.clients):
        parser.error("turn, fanout and legacy measurements need a node or bun client")
    if opts.jobs is not None and opts.jobs < 1:
        parser.error("jobs must be positive")
    if opts.width is not None and (suite != "limits" or not 1 <= opts.width <= 1000 or
                                   set(opts.modes) - {"bulk", "turn"}):
        parser.error("use --width 1..1000 with limits --modes bulk, turn or both")
    if suite == "limits" and set(opts.clients) == {"rust"} and set(opts.modes).intersection(MODES) == {"auto"} and min(opts.concurrency) > 4:
        parser.error("Rust auto supports at most 4 concurrent 64-thread bundles")
    target = "sdk-runner"
    if suite == "check":
        sp.run([sys.executable, "-m", "unittest", "discover", "-s", "bench", "-p", "test_runner.py"],
               cwd=ROOT, check=True)
    if suite in ("compare", "check"):
        target = suite
    elif suite == "paths" or (suite == "limits" and set(opts.clients) <= {"node", "bun"}):
        target = "js-runner"
    image = docker("build", "-q", "--target", target, "-f", "bench/Dockerfile", ".")
    with ExitStack() as stack:
        count = opts.shards if suite == "limits" else 4 if suite == "scale" else 1
        cluster = Cluster(stack, image, count, subscriber_only=suite == "paths", checking=suite == "check",
                          publish_only=opts.publish_only)
        if suite == "limits":
            # Keep identical inputs together, including across languages.
            for mode in opts.modes:
                for sdk in opts.clients:
                    if mode not in MODES and sdk not in ("node", "bun"):
                        continue
                    width, n = LIMITS[mode]
                    if opts.width is not None:
                        width = opts.width
                    for count in opts.concurrency:
                        if sdk == "rust" and mode == "auto" and count > 4:
                            print(f"Skipping Rust auto at concurrency {count} (256-thread cap)", file=sys.stderr)
                            continue
                        cluster.run(sdk, sdk, mode=mode, width=width, n=opts.jobs or n, size=opts.size, rounds=opts.rounds,
                                    scheduled=opts.scheduled, concurrency=count, measure=True,
                                    warm=opts.warmup, sessions=opts.sessions)
        elif suite == "paths":
            sp.run(["docker", "exec", "-e", "TAMMAR_TEST_CONTAINER=1", cluster.sub[0], "node", "bench/paths.mjs"], check=True)
        elif suite == "check":
            integration(cluster)
        elif suite == "compare":
            for name in LIBRARIES:
                cluster.run(name, name, sessions=3)
        elif suite == "scale":
            cluster.run("rust", "rust", sessions=4, warm=0, n=64000)
        else:
            for mode, (width, n) in (MODES.items() if suite == "modes" else [("bulk", (1000, 16000))]):
                for scheduled in (False, True):
                    for sdk in CLIENTS:
                        cluster.run(sdk, sdk, mode=mode, scheduled=scheduled, width=width, n=n,
                                    size=256 if suite == "modes" else 32, sessions=1 if suite == "modes" else 3)


if __name__ == "__main__":
    main()
