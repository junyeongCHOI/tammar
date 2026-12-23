# Tammar for Rust

Both clients run directly in Rust using the bundled Valkey scripts. Build from a local checkout with stable Rust and a C compiler. Linux also needs OpenSSL headers and pkg-config.

```toml
[dependencies]
tammar = { path = "../tammar/sdk" }
serde_json = "1"
```

## Direct connection

`Queue` uses a single Valkey hash slot.

```rust
use tammar::{ConsumerOptions, Event, Queue, Uuid};

fn main() -> tammar::Result<()> {
    let mut q = Queue::connect(&std::env::var("VALKEY_URL")?, "jobs")?;
    q.create_consumer_group(1, "workers", &ConsumerOptions::default())?;

    let id = Uuid::new_v4();
    let e = Event::new(id, "task.created", b"hello");
    q.publish_events(1, &[e], None)?;

    let page = q.consume_events(1, "workers", 512, false)?;
    for item in &page {
        println!("{} ({} bytes)", item.id, item.payload.len());
    }
    if !page.is_empty() {
        assert_eq!(q.ack_events(1, "workers", &page)?, page.len());
    }
    Ok(())
}
```

- Reuse one blocking connection per worker. Use `redis://` locally or `rediss://` with verified TLS. For a single cluster slot, use `Queue::with_options` with `Options { cluster: true, ..Default::default() }`. Cluster mode keeps history keys persistent. ElastiCache Serverless requires this mode and the TLS writer endpoint on port 6379.
- Publish up to 1,000 borrowed payloads per call, 16 MiB each and 64 MiB total. A batch can mix up to 32 event types and both immediate and scheduled events. Each type and delivery mode packs up to 64 events per frame, scheduled ones in due-time order. With more types or about one event per type, each event gets its own record. If part of a batch is a replay, the new events still share frames. Zstandard runs when enabled and the frame is large enough. Full reads share decoded memory through `Bytes`. Copy a small body before retaining it long term.
- Set `scheduled_at_ms` to Unix milliseconds. Read due work with `scheduled = true` and immediate work with `false`. TTL starts at the scheduled instant. Use `sweep` periodically for idle namespaces.
- Publish `Event::new(..).fair(key, cost)` and read with `consume_fair`, or `ReadOptions { fair: true, .. }` on a distributed queue, to let customers [take turns](../../docs/fairness.md). Rate limits count the cost. `Event::with_cost` sets one without a key.
- Use `turn_events` to acknowledge a successful page and fetch the next. Check ACK counts. Use `fail_events` for failures and `dead_letters`, `redrive_events` or `discard_events` to resolve them. `dead_letters_after` reads the page after a given letter.
- A transport failure or timeout ends the call with an error and closes the connection. The next call opens a new one before it sends anything. The failed command may already have run and is never repeated. Reuse publication IDs and keep side effects idempotent. Default completion history lasts 60 seconds.

## Require subscriptions before publishing

Both `Queue` and `DistributedQueue` can require specific groups on a lane. Create the subscriptions before publishing. Their workers can start later.

```rust
let groups = ["billing", "analytics"];
for name in groups {
    q.create_consumer_group(1, name, &ConsumerOptions::default())?;
}
let order = Event::new(Uuid::new_v4(), "order.created", b"order-1");
q.publish_event_with_required_groups(1, order, None, &groups)?;
let orders = [
    Event::new(Uuid::new_v4(), "order.created", b"order-2"),
    Event::new(Uuid::new_v4(), "order.created", b"order-3"),
];
q.publish_events_with_required_groups(1, &orders, Some(60_000), &groups)?;
```

Valkey rejects the write if a named group is absent or its filters exclude any event. Other matching groups still receive their own deliveries. An empty list keeps ordinary publishing behavior. The check applies to retries too. Reusing an existing ID does not add new recipients. `ConsumerOptions.required` controls retention after expiry separately.

Checked single events bypass cached offers. Concurrent calls that name the same groups can share an automatic batch. Distributed calls check all participating shards before writing and repeat the check on each write. Concurrent changes or connection failures can still leave a multi-shard batch partially written.

## Distributed queues

`DistributedQueue` routes UUIDs to logical shards. Clones share native connections, codecs and the worker lease. Shards on the same endpoint share a connection.

```rust
use serde_json::json;
use tammar::{ConsumerOptions, DistributedQueue, ReadOptions};

fn main() -> tammar::Result<()> {
    let q = DistributedQueue::open(json!({
        "shards": [std::env::var("VALKEY_A")?, std::env::var("VALKEY_B")?],
        "namespace": "sharded-jobs",
        "workerGroup": "processors"
    }))?;
    q.create_consumer_group(1, "workers", &ConsumerOptions::default())?;
    q.process_events(1, "workers", 64, ReadOptions::default(), |job| {
        println!("{} ({} bytes)", job.id, job.payload.len());
        Ok(())
    })?;
    q.close()
}
```

- Keep endpoint order, namespace and `namespaceSlots` identical on all clients. A sharded layout has different keys even with one shard.
- When a shard loses its keys, the next call that needs it copies the groups, quotas, pauses and subscriptions from a surviving shard. Jobs on that shard are gone unless persistence saved them. If every shard is lost, the queue starts empty and each client recreates the consumer groups that it created itself. Create groups at startup in every publisher and worker. The [guide](../../docs/guide.md) describes the limits under "Shard loss".
- Reuse `q.clone()` across threads. Calls block. Configure `connectTimeoutMs` and `commandTimeoutMs` for the native Valkey driver. It controls transport buffering, with no JavaScript pipeline options. Standalone `requireAof: true` checks persistent writes, sync and eviction settings on every new connection. After a transport failure the next call reconnects. Reconcile the ambiguous outcome before retrying.
- `publish_events` partitions existing IDs. `new_event_ids(n)` generates a batch on one shard and rotates across calls. Concurrent `publish_event` calls can share a batch. Calls that differ in type, TTL or required groups keep their own records but can still share a request, except with `fanoutGroups` or with `fastSingle` at zero grace. A conflicting ID fails only its own call. Set `autoBatch.maxItems` and `autoBatch.maxWaitMs` to tune the default 64-item, 2 ms window. The adaptive default bypasses waiting for a lone synchronous caller. Use `autoBatch: false` for immediate requests.
- `assigned_shards` returns current ownership. `refresh_assignment` renews the lease. If the lease expires while renewals fail, reads return the renewal error. Give separate subscriptions distinct worker groups. `run_event_workers` adapts concurrency until stopped. Handler, settlement and connection errors go to `on_idle_error` and polling goes on. In a custom pool, set `WorkerPool::on_error` to receive them, or return an error from it to stop, and `max_in_flight` to bound the deliveries that the pool holds. Empty polls wait `WorkerPool::idle` (10 ms), doubling up to `max_idle` (1 second) until a poll finds work. Pass a custom pool to `run_pool`. Use `close` after workers finish.
- `consume_events` returns shared `Bytes`. Configure `fanoutGroups` for shared reads and `readyFanout` for cross-lane discovery. Settle block and page handles on the claiming queue. An unsettled handle holds no client state. Close buffered lanes you no longer use. Handle a fanout fallback with independent group reads.
- For [S3 archives](../../docs/archive.md), pass `"s3": {"bucket": "my-bucket", "region": "us-east-1"}`. Use AWS environment credentials including a session token when needed. Enable the Cargo feature `aws-config` for profiles and IAM roles. Keep the destination stable until all pending uploads finish.
- `set_retention` configures archive or discard policies. Automatic archive sweeps run separately from lease renewal and queue maintenance. Set `maintenanceIntervalMs: 0` to run maintenance explicitly. `close` waits for the page being archived and leaves the rest to the next worker. Use `maintain_retention` for a manual sweep and `read_archive_page` to decode a downloaded gzip page.
- `invoke(method, args, tail)` accepts [queue method](../../docs/guide.md) names and positional JSON arguments. Use `{"$i":"123"}` for large integers, `{"$d":1700000000000}` for dates and `{"$o":0,"$b":3}` for byte ranges. Read metadata from `reply.value` and bytes with `reply.bytes(marker)`.
- For `invoke("publishEvent", ...)` and `invoke("publishEvents", ...)`, set `requiredGroups` on each event or pass `{"requiredGroups":["billing"],"ttlMs":60000}` as the third positional argument. Both sets of requirements apply when supplied together.
- For custom storage, pass `QueueHooks` to `DistributedQueue::with_hooks`. Implement `ArchiveSink` with create-only writes, checksum-verified recovery and conditional deletion. Return the verified bucket, key, length and SHA-256 receipt from `head`. Use `on_idle_error` to report background failures. Without it they are printed to standard error.

## Saving waiting jobs

[Persistence](../../docs/guide.md#saving-waiting-jobs-to-s3) is off by default. With `persistence` set, `DistributedQueue` saves ready jobs that have waited longer than `ageMs`. Jobs finished sooner are never written. When a shard loses its keys, the next lease holder restores the saved jobs under their original IDs and recreates their subscriptions.

```rust
let q = DistributedQueue::open(json!({
    "shards": [std::env::var("VALKEY_A")?],
    "namespace": "sharded-jobs",
    "persistence": {"ageMs": 60000, "intervalMs": 5000, "sweepMs": 30000,
        "s3": {"bucket": "my-bucket", "region": "us-east-1"}}
}))?;
```

- One client per shard holds a lease and writes at most one object per scan below 8 MiB, under `tammar/persist/v1/<namespace>/<shard>/` unless `s3.prefix` is set. The S3 options match the archive's, including `endpoint` and `forcePathStyle`. A sweep, at most every `sweepMs`, deletes objects whose jobs are gone. `maintain_persistence(sweep)` runs a pass now and `close` releases the leases.
- Set `persistence.secret`, a string of at least 32 bytes, to [sign objects](../../docs/guide.md#saving-waiting-jobs-to-s3) and restore only signed ones.
- For other storage, implement `PersistenceStore` and pass it to `DistributedQueue::with_persistence`. `MemoryPersistenceStore` suits tests. `on_idle_error` reports skipped damaged objects.
- [Restore on resume](../../docs/archive.md#restoring-on-resume): while a subscription is paused under an archive policy, `resume_consumer_group(lane, name, true)` puts the archived jobs back ahead of the waiting ones. Jobs still live for another subscription return on a later maintenance tick. `restore_consumer_group` reports the restored and pending counts. A plain resume, including `set_consumer_paused(lane, name, false)`, drops the receipts and leaves the pages in the archive. A custom `ArchiveSink` opts in with `readable` and `read_page`.
