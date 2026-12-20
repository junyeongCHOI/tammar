"""Run the cross-SDK correctness matrix inside the isolated runner."""
import asyncio
import os
import sys
import uuid
from contextlib import ExitStack
from itertools import permutations

from run import CLIENTS, CHECK_CASES, launch, receive


def cases(modes):
    for mode in modes:
        for scheduled in (False, True):
            for sender, receiver in permutations(CLIENTS, 2):
                yield sender, receiver, mode, scheduled


async def verify_empty(env):
    from tammar import DistributedQueue
    fast = env["MODE"] != "bulk"
    async with DistributedQueue([env["SHARDS"]], namespace=env["NS"], maintenance_interval_ms=0,
                                fast_single=fast, completion_grace_ms=0 if fast else 60_000) as queue:
        stats = await queue.storage_stats()
        if any(stats[key] for key in ("ready", "timers", "dead", "bodies")):
            raise RuntimeError(f"Unexpected remaining deliveries: {stats}")


def verify(sender, receiver, mode, scheduled):
    width, n = CHECK_CASES[mode]
    # Each pair gets fresh clients and its own keys. Never flush the database:
    # the integration tests may be using it at the same time.
    env = dict(os.environ, SHARDS="redis://127.0.0.1:6379", NS="bench" + uuid.uuid4().hex,
               WIDTH=str(width), N=str(n), ROUNDS="1", SIZE="32", CONCURRENCY="1",
               MODE=mode, SCHED=str(int(scheduled)), INDEX="0", LIBRARY="", GOMAXPROCS="1")
    with ExitStack() as stack:
        clients = [launch(stack, CLIENTS[sdk], dict(env, ROLE=role))
                   for sdk, role in ((receiver, "sub"), (sender, "pub"))]
        for client in clients:
            if receive(client) != [b"READY"]:
                raise RuntimeError("Client not ready")
        # Keep both the initial batch and the following round. Each subscriber
        # verifies IDs, bodies, schedule, duplicates and acknowledgments.
        for _ in range(2):
            for client in clients:
                client.stdin.write(b"GO\n")
            for client in clients:
                if receive(client) != [b"DONE"]:
                    raise RuntimeError("Incomplete delivery")
        for client in clients:
            if client.wait(timeout=10):
                raise RuntimeError("Client failed")
    asyncio.run(verify_empty(env))


if __name__ == "__main__":
    if os.environ.get("TAMMAR_TEST_CONTAINER") != "1" or not sys.argv[1:]:
        raise SystemExit("Run with npm run test:integration")
    for sender, receiver, mode, scheduled in cases(sys.argv[1:]):
        queue = "scheduled" if scheduled else "immediate"
        label = f"{sender}->{receiver} 1x {queue} {mode}/{CHECK_CASES[mode][0]} 32B"
        try:
            verify(sender, receiver, mode, scheduled)
        except Exception as error:
            raise RuntimeError(f"Failed {label}") from error
        print(label, "OK", flush=True)
