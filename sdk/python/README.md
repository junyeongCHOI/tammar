# Tammar for Python

Python 3.10+ · asyncio · Valkey 9.2+. Install from the repository root with `python -m pip install ./sdk`. Both clients use async Valkey connections directly. The wheel includes all server-side Lua scripts.

## Single-slot client

Use `Queue` for a single hash slot.

```python
import asyncio
from uuid import uuid4
from tammar import Event, Queue

async def main():
    async with Queue("redis://localhost:6379", namespace="jobs") as q:
        await q.create_consumer_group(1, "workers", filters=["job.*"])
        event = Event(str(uuid4()), "job.created", b"payload")
        await q.publish_event(1, event, ttl_ms=60000)
        rows = await q.consume_events(1, "workers", 64)
        for row in rows:
            print(row.payload)
        if rows:
            await q.ack_events(1, "workers", [row.receipt for row in rows])

asyncio.run(main())
```

- Use one queue per event loop. Use `rediss://` for verified TLS. Set `cluster=True` for Valkey Cluster. All keys in one namespace share a slot and history keys stay persistent. ElastiCache Serverless also requires the TLS writer on port 6379. Use `DistributedQueue` for logical sharding.
- IDs are UUID strings. Set `scheduled_at_ms` to Unix milliseconds and claim with `scheduled=True`. TTL starts at the due time. Set `required=True` on a consumer group to keep expired deliveries in its dead-letter queue.
- Concurrent `publish_event` calls on a matching route share a flush on the next loop turn. For sustained load use `publish_events` with 1–1,000 unique events, up to 16 MiB each and 64 MiB total. Packing, Zstd and automatic batching default to on.
- `acked, rows = await q.turn_event_blocks(lane, group, previous, 512)` acknowledges the previous deliveries and claims the next page. Check the ACK count. Use `fail_events` with receipts, then `dead_letters`, `redrive_events` or `discard_events` with event IDs.
- For aligned groups call `consume_fanout_blocks(lane, groups, limit)`. Each block shares its `events`. Use `ack_fanout_blocks(lane, blocks)` for complete success or `block.receipt(group, index)` for individual outcomes. A result of `None` means claim independently.
- Use `set_consumer_rate` for one subscriber. Use `create_group` and `attach_group` for shared limits and pause controls. Call `maintain_consumer_events` and `maintain_groups` periodically when idle.
- The default completion grace is 60 seconds. The SDK reloads missing scripts and never automatically retries an ambiguous write. After an ambiguous connection failure, reuse the same event IDs and payloads within the deduplication window.

## Distributed client

Use `DistributedQueue` for logical sharding, worker leases, adaptive polling, ready pages and archives. Repeated endpoints share connection pools. Reuse one client per event loop.

```python
import asyncio
import os
from tammar import DistributedQueue, Event

async def main():
    shards = [os.environ["VALKEY_URL"]] * 4
    async with DistributedQueue(shards, namespace="jobs4", cluster=True,
                                worker_group="pool", namespace_slots=True) as q:
        await q.create_consumer_group(1, "workers")
        ids = await q.new_event_ids(64)
        await q.publish_events(1, [Event(uid, "job", b"payload") for uid in ids])
        print(await q.refresh_assignment())
        await q.run_event_workers(1, "workers", lambda e: print(e.event_id), concurrency=4)

asyncio.run(main())
```

- Keep the endpoint order, shard count and namespace settings identical on every client. Workers in one pool share shards. Pass `stop=asyncio.Event()` to control shutdown, then set the event and await the worker task. Use `process_events` for one poll. Both accept sync or async callbacks and settle each result. Close outside callbacks.
- Existing UUIDs route by suffix. `new_event_ids(n)` allocates fresh UUIDs on a single shard and rotates the shard per call. Persist IDs before publishing. Enable `fast_single=True`, `auto_batch=False` and `completion_grace_ms=0` for compact single events when immediate reuse after ACK is safe.
- Automatic packing starts at 64 events with a 2 ms flush deadline. Set `auto_batch={"max_items": 64, "max_wait_ms": 1}` to fix the batch size. The default pending limits are 16,384 events and 64 MiB. Use `max_connections` to cap each endpoint pool.
- Configure `fanout_groups=["a", "b"]` and `ready_fanout=True` on all clients in a dedicated namespace to use `consume_ready_fanout_pages`. ACK intact pages with `ack_ready_fanout_pages`. For fallback pages, consume each subscription separately. Settle blocks on their originating queue. `release(*blocks)` invalidates local handles without sending ACKs.
- `invoke("methodName", *args)` calls the native method with positional arguments. Timestamps are Unix milliseconds. After a cancelled call or `UnknownOutcomeError`, reconcile before retrying.
- Use `q.create_delivery_handler(lane, group, destination, send)` for external work. The callback receives the event and idempotency key. For fenced mode configure `delivery_fence={"url": url, "namespace": "effects"}`, use `mode="fenced"`, and reconcile pending reservations before retrying.

## S3 archives

Install with `python -m pip install './sdk[s3]'`. Pass `s3={"bucket": bucket, "region": region}` to the distributed queue. Boto3 uses its standard credential chain.

```python
await q.set_retention(
    {"kind": "dlq", "lane": 1, "group": "workers"},
    {"action": "archive", "after_ms": 3600000},
)
```

Automatic maintenance runs every 500 ms. Uploads run in background threads. Keep the bucket and prefix stable while checkpoints are pending. Pages are gzip-compressed to temporary files and verified using SHA-256 before retirement. Use `maintain_retention()` for a manual sweep and `read_archive_page(data)` to decode a downloaded page.
