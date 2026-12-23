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
- Concurrent `publish_event` calls share requests on the next loop turn, even if their event types, TTLs or required groups differ. An ID that conflicts with a stored event rejects only its own call. For sustained load use `publish_events` with 1–1,000 unique events, up to 16 MiB each and 64 MiB total. Packing, Zstd and automatic batching default to on.
- One batch can mix up to 32 event types and both delivery modes. Each keeps frames of its own, with scheduled events in due-time order. When part of a batch is a replay, only the new events are packed. Batches with about one event per type store a record per event.
- `acked, rows = await q.turn_event_blocks(lane, group, previous, 512)` acknowledges the previous deliveries and claims the next page. Eligible turns combine both operations in one request when the next read targets the shard that issued the receipts. Check the ACK count. A short count stops the read. Use `fail_events` with receipts, then `dead_letters`, `redrive_events` or `discard_events` with event IDs. Pass the last letter of a page as `before` to read the next one.
- Set `fair_key` and `cost` on an event and read with `fair=True` to let customers [take turns](../../docs/fairness.md). Rate limits count the `cost`, also without a key.
- For aligned groups call `consume_fanout_blocks(lane, groups, limit)`. Each block shares its `events`. Use `ack_fanout_blocks(lane, blocks)` for complete success or `block.receipt(group, index)` for individual outcomes. A result of `None` means claim independently.
- Use `set_consumer_rate` for one subscriber. Use `create_group` and `attach_group` for shared limits and pause controls. Call `maintain_consumer_events` and `maintain_groups` periodically when idle.
- The default completion grace is 60 seconds. The SDK reloads missing scripts and never automatically retries an ambiguous write. After an ambiguous connection failure, reuse the same event IDs and payloads within the deduplication window.

## Require subscriptions before publishing

Both `Queue` and `DistributedQueue` accept `required_groups` on a single event or an entire batch. Register the groups first. Their workers can start later.

```python
groups = ["billing", "analytics"]
for group in groups:
    await q.create_consumer_group(1, group, filters=["order.*"])

await q.publish_event(1, Event(str(uuid4()), "order.created", b"one"), required_groups=groups)
await q.publish_events(1, [
    Event(str(uuid4()), "order.created", b"two", required_groups=["billing"]),
    Event(str(uuid4()), "order.updated", b"three"),
], required_groups=["analytics"])
```

Each event must match every group listed on the call and on that event. Other matching subscriptions still receive it. A missing group or a filter mismatch rejects the publish. Register or update the subscription and retry with the original IDs. Retrying an already accepted ID does not add subscribers. For a batch spanning shards, the client checks all shards first and each shard checks again when writing. Concurrent edits or connection loss can still leave a partial result.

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

- Keep the endpoint order, shard count and namespace settings identical on every client. Workers in one pool share shards. Pass `stop=asyncio.Event()` to control shutdown, then set the event and await the worker task. Use `process_events` for one poll. Both accept sync or async callbacks and settle each result. A cancelled `process_events` call still settles the events that finished. The rest return after their ACK deadline. Close outside callbacks.
- When a shard loses its keys, the next call that needs it copies the groups, quotas, pauses and subscriptions from a surviving shard and then goes ahead. Jobs on that shard are gone unless persistence saved them. If every shard is lost, the queue starts empty and each client recreates the consumer groups that it created itself. Create groups at startup in every publisher and worker.
- `run_event_workers` keeps polling after handler, settlement and connection errors and passes them to `on_error`, or to `on_idle_error` without it. Raise from `on_error` to stop. `max_in_flight` bounds the deliveries that the pool holds.
- Empty polls wait `idle_ms` (default 25), doubling up to `max_idle_ms` (default 1000) until a poll finds work. An unpinned poll that finds its first shard empty asks the other shards together, so 32 empty shards take 6 round trips and 32 scripts.
- Existing UUIDs route by suffix. `new_event_ids(n)` allocates fresh UUIDs on a single shard and rotates the shard per call. Persist IDs before publishing. Enable `fast_single=True`, `auto_batch=False` and `completion_grace_ms=0` for compact single events when immediate reuse after ACK is safe.
- Automatic packing starts at 64 events with a 2 ms flush deadline. Batches that fall due together share a request per shard. In the default adaptive mode, a lone pending call or a full 64-event burst can flush on the next loop turn. Later calls may start a new batch. This early flush is disabled for joint subscribers or an explicit wait. Set `auto_batch={"max_items": 64, "max_wait_ms": 1}` to fix the batch size. The default pending limits are 16,384 events and 64 MiB. Use `max_connections` to cap each endpoint pool.
- Configure `fanout_groups=["a", "b"]` and `ready_fanout=True` on all clients in a dedicated namespace to use `consume_ready_fanout_pages`. ACK intact pages with `ack_ready_fanout_pages`. For fallback pages, consume each subscription separately. Settle blocks on their originating queue. `release(*blocks)` invalidates local handles without sending ACKs.
- `invoke("methodName", *args)` calls the native method with positional arguments. Timestamps are Unix milliseconds. After a cancelled call or `UnknownOutcomeError`, reconcile before retrying. Over `maxmemory`, a refused publish raises `RuntimeFailure` and has written nothing. Keep workers running to free memory.
- Use `q.create_delivery_handler(lane, group, destination, send)` for external work. The callback receives the event and idempotency key. For fenced mode configure `delivery_fence={"url": url, "namespace": "effects"}`, use `mode="fenced"`, and reconcile pending reservations before retrying.

## S3 archives

Install with `python -m pip install './sdk[s3]'`. Pass `s3={"bucket": bucket, "region": region}` to the distributed queue. Boto3 uses its standard credential chain.

```python
await q.set_retention(
    {"kind": "dlq", "lane": 1, "group": "workers"},
    {"action": "archive", "after_ms": 3600000},
)
```

Automatic maintenance runs every 500 ms. A shard with nothing due is checked less often, up to every 8 seconds, and again when its next known lease or group deadline arrives. Retention checks slow down the same way until they find work or this client sets a policy. Uploads run in background threads. Keep the bucket and prefix stable while checkpoints are pending. Pages are gzip-compressed to temporary files and verified using SHA-256 before retirement. `aclose()` cancels the page being uploaded, and the next worker continues from there. Use `maintain_retention()` for a manual sweep and `read_archive_page(data)` to decode a downloaded page.

## Saving waiting jobs to S3

Persistence is off by default. Set `persistence` to save ready jobs that have waited at least `age_ms`. When a shard loses its data, the next worker restores the saved jobs under their original IDs and recreates their subscriptions. Objects use the same format as the other SDKs, so any of them can restore a shard.

```python
from tammar import DistributedQueue, S3PersistenceStore

store = S3PersistenceStore("queue-state", "production/persist/", region="us-east-1")
q = DistributedQueue(shards, namespace="jobs4", persistence={"store": store, "age_ms": 60000})
```

- `age_ms` defaults to 1 minute, `interval_ms` to 5 seconds and `sweep_ms` to 30 seconds. A scan writes at most one object per shard below 8 MiB, and only while a backlog keeps aging. The sweep deletes objects whose jobs all finished. Use S3 Standard.
- Set `secret`, a `str` or `bytes` of at least 32 bytes, to [sign objects](../../docs/guide.md#saving-waiting-jobs-to-s3) and restore only signed ones.
- Enable it with the same settings on every worker. One worker per shard holds a lease. Closing the queue releases it. `maintain_persistence(sweep=True)` runs a full pass now. Failures go to `on_idle_error`.
- A store is any object with `put(key, body)`, `get(key)` returning `None` when absent, `list(prefix)` returning sorted keys and `delete(key)`. Methods may be sync or async. Sync methods run in a worker thread. Each call has a 60 s deadline, or 30 s for `delete`. `MemoryPersistenceStore` is for tests. `S3PersistenceStore` also accepts `client`, `endpoint` and `force_path_style`.
- Restored jobs start at attempt zero and can repeat if they finished after their last save. Keep handlers idempotent. Use one prefix per namespace, keep the shard count, and delete the prefix before clearing a namespace on purpose.

### Restoring on resume

An archive policy on a paused subscription keeps its pages listed. `resume_consumer_group(lane, group, restore=True)` puts those jobs back ahead of the jobs still waiting. Without `restore`, they stay only in the archive. `restore_consumer_group(lane, group)` returns `{"restored": n, "pending": n}`. Pending jobs wait for another subscription to finish the same event, and maintenance restores them later. This needs the `s3` sink or a custom sink with `read_page(receipt)` that returns the page bytes, or `None` when the page is gone. `read_page` also has a 60 s deadline.
