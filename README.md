![Tammar](assets/tammar.png)

**English** · [한국어](README.ko.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md)

# Tammar · Valkey job queue

Tammar is a background job queue for Valkey. Publish a job once from Node.js, then let Go and Python services process it independently through separate consumer groups.

[Node.js](docs/guide.md) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md)

[Node.js quickstart](#nodejs-quickstart) · [Features and API](#features-and-api) · [Benchmarks](#benchmarks)

## Node.js quickstart

Use Node.js 22.15+ on 22.x or 23.8+. Set `VALKEY_URL` to a Valkey 9 endpoint or [start Valkey locally](docs/guide.md#run-locally).

```sh
npm install git+https://github.com/junyeongCHOI/tammar.git#v1.10.0
```

Save this as `demo.mjs` and run `node demo.mjs`. It subscribes the `workers` group to queue 1, publishes a job and prints `HELLO`.

```js
import { randomUUID } from 'node:crypto'
import { Queue } from 'tammar'

const queue = new Queue({ url: process.env.VALKEY_URL, namespace: 'demo' })
const lane = 1
try {
  await queue.createConsumerGroup(lane, 'workers', { filters: ['text.uppercase'] })
  await queue.publishEvent(lane, {
    eventId: randomUUID(),
    type: 'text.uppercase',
    payload: Buffer.from('hello')
  })
  await queue.processEvents(lane, 'workers', event => {
    console.log(event.payload.toString().toUpperCase())
  })
} finally {
  await queue.close()
}
```

## Features and API

These are the main methods and options for `Queue` in Node.js and Bun. A `lane` is the numeric queue ID. See the [SDK guides](sdk/README.md) for other languages.

| Feature | API or option | How it works |
| --- | --- | --- |
| [Subscriptions](docs/guide.md#delivery) | `createConsumerGroup`, `setConsumerFilters` | Create a group before publishing. Filters select which new jobs it receives. |
| [Publishing](docs/guide.md#bulk-delivery) | `publishEvent`, `publishEvents` | Send one job or up to 1,000 at once. A batch returns the number of new jobs. |
| [Required subscribers](docs/guide.md#required-consumer-groups) | `requiredGroups` | Reject a single job or batch if a listed group is missing or its filters exclude the job. Workers can start later. |
| [Scheduling](docs/guide.md#delivery) | `scheduledAt`, `{ scheduled: true }` | Set a `Date` and poll due jobs separately. Their lifetime starts at the scheduled time. |
| [Automatic processing](docs/guide.md#automatic-workers-and-shutdown) | `processEvents`, `runEventWorkers` | `processEvents` handles one batch. `runEventWorkers` keeps polling, even after a handler fails, within `maxInFlight`. Both acknowledge successes. |
| [Manual processing](docs/guide.md#delivery) | `consumeEvents`, `ackEvents`, `failEvents` | Report success or failure using the `receipt` for each delivery attempt. |
| [Combined calls](docs/guide.md#packed-batch-turns) | `turnEvent`, `turnEventBlocks` | Acknowledge previous work and fetch the next job or batch in one call. |
| [Joint delivery](docs/guide.md#co-located-subscriptions) | `fanoutGroups`, `consumeFanoutBlocks` | One worker reads a shared payload for several subscriptions. Each keeps its own receipt. |
| [Retries](docs/guide.md#delivery) | `maxRetries`, `deadLetters`, `redriveEvents` | Set the retry limit (default 0). Page through all failed jobs and requeue eligible ones by event ID. |
| [Rate limits](docs/guide.md#rate-limits-and-storage) | `setConsumerRate`, `setGroupRate` | Limit claims for one subscription or share a limit across linked queues, by count or by each job's `cost`. |
| [Fair consumption](docs/fairness.md) | `fairKey`, `cost`, `{ fair: true }` | Customers take turns by the size of their jobs, however much one of them has queued. Keys need no registration. |
| [Pause and resume](docs/guide.md#group-edits-under-load) | `pauseConsumerGroup`, `resumeConsumerGroup` | Stop new claims for a subscription while allowing in-flight jobs to finish. |
| [Worker assignment](docs/guide.md#automatic-workers-and-shutdown) | `shards`, `workerGroup`, `assignedShards` | Distribute jobs across shards and check which shards this worker polls. |
| [S3 archiving](docs/archive.md#restoring-on-resume) | `setRetention`, `resumeConsumerGroup` | With `S3ArchiveSink`, archive paused jobs and restore them on resume with `{ restore: true }`. |
| [Recovery after data loss](docs/guide.md#saving-waiting-jobs-to-s3) | `persistence`, `S3PersistenceStore` | Optionally save long-waiting jobs so a worker can restore them after shard loss. |
| [Operations](docs/guide.md#rate-limits-and-storage) | `storageStats`, `flush`, `close` | Check queue counts, wait for pending publications or close the client. |

## Architecture

- **Delivery.** Workers within a group share the work. Each matching group tracks its own acknowledgments (ACKs), retries and failures. The default ACK deadline is 15 minutes.
- **Storage.** The SDK routes jobs by UUID, packs up to 64 compatible jobs together and applies Zstandard compression when it saves space. All groups share one copy of the payload.
- **Duplicate protection.** Retry a publish with the same ID and content. By default, the ID stays reserved until all groups finish and for one more minute. [Guard external operations against repeat execution](docs/reliability.md).

[Sharding and worker assignment](sdk/README.md) · [Amazon ElastiCache](docs/elasticache.md) · [Security](SECURITY.md)

## Benchmarks

In two local tests with four Valkey shards, Rust processed **2.93 million and 1.89 million jobs/s** from publication through the final ACK.

The SDK results below used one publisher, one consumer and one Valkey server. Each ran in a separate container with 1 vCPU and 1 GiB of memory.

| SDK | Immediate jobs/s | Scheduled jobs/s |
| :--- | ---: | ---: |
| Go | **969,403** | 779,022 |
| Rust | 960,413 | **860,076** |
| Bun | 831,333 | 769,263 |
| Node.js | 799,762 | 688,376 |
| Python | 638,047 | 505,817 |

Medians of 15 short runs per cell with 16,000 jobs per run, 32-byte payloads and batches of 1,000. All 67 scheduled timestamps were already due.

<details>
<summary>SDK test setup and four-shard results</summary>

Valkey 9.2.2 ran on local Linux arm64 with loopback networking and one consumer group. Node.js and Bun used the native codec. After warm-up, workers checked each preloaded job’s ID and payload before ACK. Completed IDs stayed reserved for one minute. Timing excluded expiry cleanup, persistence, periodic maintenance and application work. Rate limits were off.

Two four-shard Rust tests reached **2,931,188** and **1,888,618 immediate jobs/s** (20 runs of 256,000 jobs per test, median). Each shard had its own publisher, consumer and Valkey server, for 12 containers with the same limits. IDs were assigned to shards in advance. The 12 containers shared a 10-vCPU Docker host. Both tests measure local bursts. Production throughput depends on payload size, network latency and durability settings.

Node.js 22.23.2 · Bun 1.4.5 · Go 1.25.14 · Python 3.12.16 · Rust 1.100.1

</details>

<details>
<summary>Node.js queue comparison with Tammar 1.2.0</summary>

| Library | Immediate jobs/s | Publisher MiB | Consumer MiB |
| :--- | ---: | ---: | ---: |
| Tammar 1.2.0 | **671,682** | 122.7 | 120.8 |
| Bee-Queue 2.0.0 | 59,663 | 107.7 | 108.4 |
| BullMQ 6.7.15 | 29,651 | 149.7 | 137.2 |

Same three containers, identical IDs and 32-byte text payloads. Each library published 1,000 jobs per call and removed completed jobs immediately. Rates are medians of 15 runs of 16,000 jobs. Memory is peak resident memory per process.

Tammar claimed and acknowledged up to 1,000 jobs at once. Bee-Queue and BullMQ ran 64 jobs concurrently and acknowledged each job separately.

</details>

### Single-event publishing

With the optimization included in 1.7.0, Rust published **16,662 jobs/s** in a local comparison, up 1.15% from 16,473 in 1.5.0. One publisher sent 32-byte jobs one at a time to one Valkey shard. One group was registered, and no consumer ran. Each rate covers 241,920 jobs across 24 sessions.

All five SDKs support [`--publish-only`](docs/benchmarks.md#single-publishes-without-a-consumer). Use `total_jobs_s` for jobs divided by total measured time and `median_jobs_s` for the median of round rates.

[Run tests and benchmarks](docs/benchmarks.md)

## Roadmap

Redis and Dragonfly support, a PostgreSQL or S3 outbox, custom archive adapters for idle queues, and LuaJIT where supported.
