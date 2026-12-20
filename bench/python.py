import asyncio
import os
from uuid import UUID

from tammar import DistributedQueue, Event


DUE_BASE = 1700000000000


def load_events(count, size, scheduled, index):
    events = []
    stride = 16 + size
    dates = tuple(DUE_BASE + i for i in range(67)) if scheduled else None
    with open(f"/input/jobs{index}.bin", "rb") as f:
        for i in range(count):
            record = f.read(stride)
            if len(record) != stride:
                raise EOFError("Truncated input")
            due = dates[i % 67] if dates else None
            events.append(Event(str(UUID(bytes=record[:16])), "job", record[16:], due))
    return events


def load_deliveries(count, stride, index):
    with open(f"/input/jobs{index}.bin", "rb") as f:
        raw = f.read()
    if len(raw) != count * stride:
        raise ValueError("Invalid fixture size")
    ids = {str(UUID(bytes=raw[p:p + 16])): i for i, p in enumerate(range(0, len(raw), stride))}
    if len(ids) != count:
        raise ValueError("Repeated input ID")
    return raw, ids


async def run_workers(worker, jobs, width, concurrency):
    workers = min(concurrency, (jobs + width - 1) // width)
    if workers == 1:
        await worker()
    else:
        await asyncio.gather(*(worker() for _ in range(workers)))


async def publish_round(queue, mode, events, start, end, width, concurrency):
    batches = iter(range(start, end, width))

    async def send():
        for i in batches:
            if mode in ("single", "fast", "split"):
                if not await queue.publish_event(1, events[i]):
                    raise ValueError("Incomplete publish")
                continue
            batch = events[i:min(i + width, end)]
            if mode == "bulk":
                complete = await queue.publish_events(1, batch) == len(batch)
            else:
                complete = all(await asyncio.gather(*(queue.publish_event(1, item) for item in batch)))
            if not complete:
                raise ValueError("Incomplete publish")

    await run_workers(send, end - start, width, concurrency)


async def consume_round(queue, mode, raw, ids, size, start, end, width, scheduled, concurrency):
    remaining = end - start
    stride = 16 + size

    def verify(event_id, kind, payload, at):
        i = ids.pop(event_id, -1)
        if (not start <= i < end or kind != "job" or len(payload) != size
                or at != (DUE_BASE + i % 67 if scheduled else None) or not raw.startswith(payload, i * stride + 16)):
            raise ValueError(f"Invalid delivery {event_id}")

    async def consume():
        nonlocal remaining
        if mode == "fast":
            receipt = None
            while remaining or receipt is not None:
                turn = await queue.turn_event(1, "bench", receipt, scheduled=scheduled)
                if turn["acknowledged"] is not (receipt is not None):
                    raise ValueError("Incomplete turn")
                event = turn["event"]
                receipt = None
                if event is None:
                    continue
                verify(event["eventId"], event["type"], event["payload"], event["scheduledAt"])
                receipt = event["receipt"]
                if not receipt:
                    raise ValueError("Missing receipt")
                remaining -= 1
            return
        while remaining:
            # Reserve before the await. A short read returns the unused slots to the round.
            limit = min(width, remaining)
            remaining -= limit
            rows = await queue.consume_events(1, "bench", limit, scheduled=scheduled)
            if len(rows) > limit:
                raise ValueError("Too many deliveries")
            remaining += limit - len(rows)
            if not rows:
                continue
            receipts = []
            for row in rows:
                verify(row.event_id, row.type, row.payload, row.scheduled_at_ms)
                receipts.append(row.receipt)
            if await queue.ack_events(1, "bench", receipts) != len(rows):
                raise ValueError("Incomplete ACK")

    await run_workers(consume, end - start, width, concurrency)


async def main():
    env = os.environ
    sub = env["ROLE"] == "sub"
    scheduled = env["SCHED"] == "1"
    mode = env["MODE"]
    width, count, rounds = (int(env[k]) for k in ("WIDTH", "N", "ROUNDS"))
    concurrency = int(env.get("CONCURRENCY", "1"))
    if not 1 <= concurrency <= 256:
        raise ValueError("Expected CONCURRENCY of 1..256")
    shards = env["SHARDS"].split(",")
    index = int(env.get("INDEX", "0"))
    fast = mode in ("fast", "split")
    if not 0 <= index < len(shards) or not 1 <= width <= 1000 or count < 1 or ((fast or mode == "single") and width != 1):
        raise ValueError("Invalid benchmark shard, width or count")
    size = int(env["SIZE"])
    total = width + count * rounds
    if sub:
        raw, ids = load_deliveries(total, size + 16, index)
    else:
        events = load_events(total, size, scheduled, index)
    auto = {"bulk": True, "single": False, "fast": False, "split": False, "auto": {"max_items": width, "max_wait_ms": 2}}
    options = {"read_shard": index} if sub and len(shards) > 1 else {}
    if fast:
        options["fast_single"] = True
    async with DistributedQueue(
        shards, namespace=env["NS"], auto_batch=auto[mode],
        maintenance_interval_ms=0, completion_grace_ms=0 if fast else 60000, **options,
    ) as queue:
        if sub and index == 0:
            await queue.create_consumer_group(1, "bench")
        await queue.warmup()
        print("READY", flush=True)
        start = 0
        for r in range(rounds + 1):
            if input() != "GO":
                raise ValueError("Missing start signal")
            end = width + r * count
            if sub:
                await consume_round(queue, mode, raw, ids, size, start, end, width, scheduled, concurrency)
            else:
                await publish_round(queue, mode, events, start, end, width, concurrency)
            print("DONE", flush=True)
            start = end


if __name__ == "__main__":
    asyncio.run(main())
