"""Run isolated Valkey checks and benchmarks with Docker and Python 3.9+."""
import argparse
import base64
import hashlib
import os
import select
import statistics
import subprocess as sp
import tempfile
import uuid
from contextlib import ExitStack
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CLIENTS = {
    "node": ["node", "bench/client.mjs"],
    "bun": ["bun", "bench/client.mjs"],
    "go": ["go-client"],
    "python": ["python", "bench/python.py"],
    "rust": ["rust-client"],
}
LIBRARIES = ("tammar", "bullmq", "bee-queue")
MODES = {"single": (1, 512), "auto": (64, 4096), "bulk": (512, 16384)}


def docker(*args):
    return sp.check_output(["docker", *args], cwd=ROOT, text=True).strip()


def fixtures(folder, shards, jobs, size, ascii_only):
    for shard in range(shards):
        with (folder / f"jobs{shard}.bin").open("wb") as f:
            for i in range(jobs):
                if shards == 1:
                    key = uuid.uuid4().bytes
                    data = base64.b64encode(os.urandom(24)) if ascii_only else os.urandom(size)
                else:
                    ordinal = i.to_bytes(8, "big")
                    data = hashlib.sha256(shard.to_bytes(8, "big") + ordinal).digest()
                    key = bytearray(uuid.UUID(bytes=data[:16], version=4).bytes)
                    key[:6], key[9:11] = ordinal[:6], ordinal[6:]
                    key[-1] = key[-1] - key[-1] % shards + shard
                f.write(key + data)


def receive(process):
    if not select.select([process.stdout], [], [], 45)[0]:
        raise TimeoutError("Client stalled")
    reply = process.stdout.readline().split()
    if not reply:
        raise RuntimeError("Unexpected client exit")
    return reply


def client(stack, container, args, env):
    flags = [item for k, v in env.items() for item in ("-e", f"{k}={v}")]
    command = ["docker", "exec", "-i", *flags, container, "python", "bench/meter.py", *args]
    cmd = stack.enter_context(sp.Popen(command, stdin=sp.PIPE, stdout=sp.PIPE, bufsize=0))
    stack.callback(cmd.kill)
    if receive(cmd) != [b"READY"]:
        raise RuntimeError("Client not ready")
    return cmd


class Cluster:
    def __init__(self, stack, image, count):
        self.input = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.dataset = None
        self.ports = [str(6379 + i) for i in range(count)]
        self.db, self.pub, self.sub = [], [], []

        def start(*args):
            network = "container:" + self.db[0] if self.db else "none"
            cid = docker("run", "-d", "--rm", "--cpus=1", "--memory=1g",
                         "--network", network, *args)
            stack.callback(docker, "rm", "-fv", cid)
            return cid

        for port in self.ports:
            self.db.append(start("valkey/valkey:9.2.2", "valkey-server", "--port", port,
                                 "--bind", "127.0.0.1", "--save", "", "--appendonly", "no"))
            for role in (self.pub, self.sub):
                role.append(start("-v", f"{self.input}:/input:ro", image, "sleep", "infinity"))

    def run(self, sender, receiver, *, mode="bulk", scheduled=False, width=1000, n=16000,
            size=32, rounds=5, warm=2, sessions=1):
        library = sender in LIBRARIES
        shards = len(self.db)
        dataset = (shards, width + (rounds + warm) * n, size, library)
        if self.dataset != dataset:
            fixtures(self.input, *dataset)
            self.dataset = dataset
        rates, rss = [], {"pub": [], "sub": []}
        env = dict(SHARDS=",".join(f"redis://127.0.0.1:{port}" for port in self.ports),
                   MODE=mode, WIDTH=width, N=n, ROUNDS=rounds + warm, SIZE=size,
                   SCHED=int(scheduled), GOMAXPROCS=1, LIBRARY=sender if library else "")
        for _ in range(sessions):
            # Only IDs of private containers created by this run are used here.
            for db, port in zip(self.db, self.ports):
                if docker("exec", db, "valkey-cli", "-p", port, "FLUSHDB", "SYNC") != "OK":
                    raise RuntimeError("Could not reset test database")
            env["NS"] = "bench" + uuid.uuid4().hex
            with ExitStack() as stack:
                processes = []
                for i in range(shards):
                    for role, sdk, cid in (("sub", receiver, self.sub[i]), ("pub", sender, self.pub[i])):
                        key = "node" if sdk == "tammar" else sdk
                        args = CLIENTS.get(key, ["node", "bench/competitors.mjs"])
                        processes.append((role, client(stack, cid, args, dict(env, ROLE=role, INDEX=i))))
                for r in range(1 + warm + rounds):
                    for _, proc in processes:
                        proc.stdin.write(b"GO\n")
                    times = [tuple(map(int, receive(proc))) for _, proc in processes]
                    if r > warm:
                        ns = max(end for _, end in times) - min(start for start, _ in times)
                        rates.append(round(n * shards * 1e9 / ns))
                for role, proc in processes:
                    label, peak = receive(proc)
                    if label != b"RSS" or proc.wait(timeout=10):
                        raise RuntimeError("Client failed")
                    rss[role].append(int(peak) / 1024)
        queue = "scheduled" if scheduled else "immediate"
        print(f"{sender}->{receiver} {shards}x {queue} {mode}/{width} {size}B "
              f"{statistics.median(rates):,.0f} jobs/s  peak MiB pub={max(rss['pub']):.1f} "
              f"sub={max(rss['sub']):.1f}  samples={rates}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", nargs="?", default="compare", choices=["check", "compare", "sdks", "modes", "scale"])
    suite = parser.parse_args().suite
    image = docker("build", "-q", "-f", "bench/Dockerfile", ".")
    with ExitStack() as stack:
        cluster = Cluster(stack, image, 4 if suite == "scale" else 1)
        if suite == "check":
            sp.run(["docker", "exec", "-e", "TAMMAR_TEST_CONTAINER=1", cluster.sub[0], "node", "--test",
                    "test/groups.mjs", "test/integration.mjs"], check=True)
            chain = ["node", "go", "python", "rust", "bun", "node"]
            for scheduled in (False, True):
                for a, b in zip(chain, chain[1:]):
                    cluster.run(a, b, n=1000, rounds=1, warm=0, scheduled=scheduled)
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
