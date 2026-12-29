# Tammar SDKs

All clients share the same event format and Valkey rules for scheduling, filters, quotas, acknowledgments, retries, dead letters and deduplication.

| SDK | Direct client | Distributed client |
| --- | --- | --- |
| [Node.js](../docs/guide.md) | `Queue` | `Queue` with `shards` |
| [Bun](bun/README.md) | `Queue` | `Queue` with `shards` |
| [Go](go/README.md) | `Open` | `OpenDistributed` |
| [Python](python/README.md) | `Queue` | `DistributedQueue` |
| [Rust](rust/README.md) | `Queue` | `DistributedQueue` |

Go, Python and Rust connect directly to Valkey in both modes. They use native connections, compression and archive clients. No Node.js installation, local helper process or separate worker service is required.

Use a direct client for one hash slot. Use a distributed client for automatic routing, worker leases, shared rate limits across shards and [S3 archives](../docs/archive.md). Reuse the client and close it on shutdown. See the language guides above for installation and examples.

## Share work across languages

**Can a Go worker consume a job published by Node.js?** Yes. Use the same namespace, lane and shard layout. Create the consumer group before publishing, then read from that group in Go. Use different group names when each service needs its own delivery.

**What if a service has not subscribed yet?** [Require its group when publishing](../docs/guide.md#required-consumer-groups). If any named group is missing or its filters exclude the job, Valkey rejects the publication. Workers can be offline. Other matching groups still receive the job.

| SDK | Single event | Batch |
| --- | --- | --- |
| Node.js and Bun | `publishEvent(lane, event, { requiredGroups })` | `publishEvents(lane, events, { requiredGroups })` |
| Python | `publish_event(lane, event, required_groups=names)` | `publish_events(lane, events, required_groups=names)` |
| Go | `PublishEventWithRequiredGroups(ctx, lane, event, ttlMS, names)` | `PublishEventsWithRequiredGroups(ctx, lane, events, ttlMS, names)` |
| Rust | `publish_event_with_required_groups(lane, event, ttl_ms, names)` | `publish_events_with_required_groups(lane, events, ttl_ms, names)` |

- **Layout.** Match the namespace, ordered shard endpoints, slot rotation and history settings on every client. A [sharded layout](../docs/guide.md#namespace-layout) has different keys even with one shard. Use a fresh namespace when changing layouts. In cluster mode the same endpoint can handle several logical shards.
- **Workers.** Create subscriptions first. Consumers in the same subscription compete for work. Give them the same worker group to balance polling. Use a separate worker group for each independently polled subscription. A worker can own zero shards. Expired worker leases redistribute polling responsibility. Outstanding claims keep their original ACK deadlines.
- **Throughput.** Batch 1–1,000 events. Compatible messages share compressed frames of up to 64 bodies. Existing UUIDs always route consistently. When allocating new IDs, `newEventIds` targets one shard per batch and rotates the destination across calls. Persist IDs before publishing.
- **Delivery.** Poll immediate and scheduled jobs separately. The default ACK deadline is 15 minutes. Completed IDs stay reserved for one minute by default. A lost reply can leave an unknown outcome. Reconcile before retrying and use stable idempotency keys for [external effects](../docs/guide.md#protected-delivery).
- **Memory.** Settle block and page handles on the client that claimed them. Release unused handles to free local state. Releasing a handle does not ACK the work. Bound outstanding work and split publishes over 64 MiB.
- **Maintenance and S3.** Keep periodic maintenance active on at least one client. Set the interval to zero to run sweeps manually. Keep the same bucket and prefix until pending checkpoints have been reconciled. Python uses the optional `s3` extra. Rust supports environment credentials by default and the `aws-config` feature for the AWS provider chain.
- **Persistence.** Every distributed client can [save waiting jobs to S3](../docs/guide.md#saving-waiting-jobs-to-s3) and [restore archived jobs on resume](../docs/archive.md#restoring-on-resume). Objects use one format, so any SDK can restore a shard saved by another with the same namespace, shard count and prefix. Enable persistence with the same settings on every worker.

## Development

The native SDKs ship the scripts in `internal/protocol/`. The planner coordinates recoverable edits and quota transfers. Clients run the remaining scripts directly on the owning Valkey shard. These files are generated and shortened. Edit the TypeScript sources in `src/`, or `planner.lua` in this directory for the planner, and run `npm run sdk:sync` from the repository root. Use `npm run sdk:check` to detect drift. Application builds consume the bundled Lua files.
