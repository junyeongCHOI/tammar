import asyncio
import os
from uuid import UUID

from tammar import DistributedQueue, Event


def load(count, size, scheduled):
    events = []
    with open("/input/jobs0.bin", "rb") as f:
        for i in range(count):
            record = f.read(16 + size)
            if len(record) != 16 + size:
                raise EOFError("Truncated input")
            due = 1700000000000 + i % 67 if scheduled else None
            events.append(Event(str(UUID(bytes=record[:16])), "job", record[16:], due))
    return events


async def publish(queue, mode, batch):
    if mode == "bulk":
        accepted = await queue.publish_events(1, batch)
    elif mode == "auto":
        accepted = sum(await asyncio.gather(*(queue.publish_event(1, item) for item in batch)))
    else:
        accepted = int(await queue.publish_event(1, batch[0]))
    if accepted != len(batch):
        raise ValueError("Incomplete publish")


async def consume(queue, events, ids, start, end, width, scheduled):
    left = end - start
    while left:
        rows = await queue.consume_events(1, "bench", min(width, left), scheduled=scheduled)
        if not rows:
            continue
        receipts = []
        for row in rows:
            i = ids.pop(row.event_id, -1)
            if (not start <= i < end or row.type != "job" or row.payload != events[i].payload
                    or row.scheduled_at_ms != events[i].scheduled_at_ms):
                raise ValueError(f"Invalid delivery {row.event_id}")
            receipts.append(row.receipt)
        if await queue.ack_events(1, "bench", receipts) != len(rows):
            raise ValueError("Incomplete ACK")
        left -= len(rows)


async def main():
    env = os.environ
    sub = env["ROLE"] == "sub"
    scheduled = env["SCHED"] == "1"
    mode = env["MODE"]
    width, count, rounds = (int(env[k]) for k in ("WIDTH", "N", "ROUNDS"))
    events = load(width + count * rounds, int(env["SIZE"]), scheduled)
    auto = {"bulk": True, "single": False, "auto": {"max_items": 64, "max_wait_ms": 2}}
    async with DistributedQueue(
        env["SHARDS"].split(","), namespace=env["NS"], auto_batch=auto[mode],
        maintenance_interval_ms=0, completion_grace_ms=60000,
    ) as queue:
        if sub:
            ids = {event.event_id: i for i, event in enumerate(events)}
            if len(ids) != len(events):
                raise ValueError("Repeated input ID")
            await queue.create_consumer_group(1, "bench")
        await queue.warmup()
        print("READY", flush=True)
        start = 0
        for r in range(rounds + 1):
            if input() != "GO":
                raise ValueError("Missing start signal")
            end = width + r * count
            if sub:
                await consume(queue, events, ids, start, end, width, scheduled)
            else:
                for i in range(start, end, width):
                    await publish(queue, mode, events[i:min(i + width, end)])
            print("DONE", flush=True)
            start = end


if __name__ == "__main__":
    asyncio.run(main())
