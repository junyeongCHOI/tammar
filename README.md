![Tammar](assets/tammar.png)

**English** · [한국어](README.ko.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md)

# Tammar

**A general-purpose TypeScript job queue for Valkey.** Workers in one consumer group share the work. Different groups process the same event independently, with a single stored payload.

## Key features

- **Scheduling** — Run jobs now or schedule them. A scheduled job’s time to live (TTL) starts when it becomes due.
- **Consumer groups** — Filter events by type. Track acknowledgments (ACKs), retries and dead letters per group.
- **Rate limits** — Enforce per-subscription and shared limits together when workers claim jobs. Pause or resume an entire queue group.
- **Deduplication** — Reserve each ID from publication until all groups finish, plus 1 minute by default.
- **Throughput** — Spread work across shards. The SDK automatically groups calls and compresses up to 64 jobs together with Zstd.
- **Single reads** — The SDK [reuses decoded frames](docs/guide.md#partial-reads). Each job keeps its own acknowledgment and retry state.
- **Batch reads** — On an unsharded queue, [`turnEventBlocks`](docs/guide.md#packed-batch-turns) can acknowledge completed blocks and claim the next batch in one Valkey request.
- **S3 archives** — Optionally archive paused workloads and dead letters after a configurable delay.

[SDK guide](docs/guide.md) · [ElastiCache](docs/elasticache.md) · [S3 archives](docs/archive.md) · [Delivery guarantees](docs/reliability.md) · [Security](SECURITY.md)

## Quickstart

Use Node.js 22.15+ on the 22.x line or 23.8+, and Valkey 9. Set `VALKEY_URL` to your endpoint or [start Valkey locally](docs/guide.md#run-locally). Save the example as `demo.mjs` and run `node demo.mjs`.

```sh
npm install git+https://github.com/junyeongCHOI/tammar.git#main
```

```js
import { randomUUID } from 'node:crypto'
import { Queue } from 'tammar'

const queue = new Queue({ url: process.env.VALKEY_URL })
try {
  await queue.createConsumerGroup(1, 'workers', { filters: ['text.uppercase'] })
  await queue.publishEvent(1, {
    eventId: randomUUID(),
    type: 'text.uppercase',
    payload: Buffer.from('hello')
  })
  await queue.processEvents(1, 'workers', event => {
    console.log(event.payload.toString().toUpperCase())
  })
} finally {
  await queue.close()
}
```

## Roadmap

- [ ] Python, Rust and Go clients
- [ ] Redis and Dragonfly support
- [ ] PostgreSQL or S3 outbox for pending publications
- [ ] Evaluate LuaJIT where the server supports it
- [ ] Custom archive adapters for jobs left unclaimed or queues paused for N hours

## Benchmarks

**One publisher, one consumer and one Valkey server, each limited to 1 vCPU and 1 GiB.** Local Linux arm64 containers ran Node.js 22.23.2 and Valkey 9.2.2 with one queue, one subscription and 256 bytes of random Base64 text per job. Tammar 1.1.0 used its native module. Periodic maintenance, persistence, external work, retries and rate limits were off.

### Packed batches of 512 including ID cleanup · jobs/s

**Direct** sent 512 jobs per `publishEvents` call with `autoBatch: false`. **Auto** grouped up to 512 concurrent `publishEvent` calls. Both used Zstd and packed up to 64 jobs per frame. One consumer used `turnEventBlocks` with one request for 512 jobs or two concurrent requests for 256 each.

| Publish mode · ID retention | 1 × 512 | 2 × 256 |
| --- | ---: | ---: |
| Direct · 0 s | 663,338 | **666,114** |
| Auto · 0 s | **675,129** | 619,828 |
| Direct · 15 min | 551,104 | 527,922 |
| Auto · 15 min | 451,962 | 437,091 |

With two concurrent reads and zero retention, direct batches reached **666,114 jobs/s**, up **42.7%** from the pre-optimization baseline of 466,846 with separate ACKs. At the end of publishing, outstanding jobs fell from 26,496 to 1,536 and time to the last ACK fell from 40.08 ms to 0.97 ms. Auto led with one read at **675,129 jobs/s**.

The SDK validates UUIDs in batches and can pack several frames into one buffer. Valkey limits the initial read to the estimated frame count. With zero retention it can verify intact single-subscriber leases from frame headers and delete IDs together.

Each rate is the median of 16 runs of 65,536 immediate jobs after warm-up with `persistentHistory: true`. Timing includes concurrent publishing and consumption through the last ACK plus ID cleanup. For 15-minute retention, we advanced only the cleanup clock and timed the actual deletions. We did not benchmark the 1-minute default.

The following three tables use separate runs timed through the final ACK. **All use immediate ID reuse after success.** Tammar used `completionGraceMs: 0`, BullMQ used `removeOnComplete: true` and Bee-Queue used `removeOnSuccess: true`.

### Single calls and batches of 64 · jobs/s

Median of eight runs of 8,192 immediate jobs after warm-up, with automatic batching off. Single calls allowed 1 or 64 outstanding requests on each side. Bulk publishers sent 64 jobs per call. Tammar claimed and acknowledged up to 64 at a time. BullMQ and Bee-Queue acknowledged jobs individually. [`fastSingle`](docs/guide.md#direct-single-events) is an optional Tammar mode for single calls.

| Library · completed ID retention | Single · 1 in flight | Single · 64 in flight | Bulk × 64 |
| --- | ---: | ---: | ---: |
| Tammar · 0 s | 12,938 | 17,430 | **179,456** |
| Tammar · `fastSingle` · 0 s | **18,268** | **89,490** | — |
| BullMQ 6.7.15 · 0 s | 10,916 | 32,931 | 32,801 |
| Bee-Queue 2.0.0 · 0 s | 9,225 | 73,961 | 74,356 |

### Reading packed jobs one at a time

Median of three runs of 8,192 jobs. Serial and concurrent reads paired batches of 64 on the publisher with individual `turnEvent` calls on the consumer. In Auto 64, the SDK grouped up to 64 concurrent single calls on each side.

Scheduled jobs used 64 distinct timestamps within one minute. All were due before timing began. Traffic is the total data Valkey sent per run.

In the next two tables, **RSS** is each process’s peak resident memory during concurrent publication and consumption. All memory figures are in MiB.

| Queue · read mode | Jobs/s | Sent (MiB) | Publisher RSS | Consumer RSS | Valkey RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| Immediate · Serial | 7,701 | 3.56 | 86.2 | 94.3 | 24.9 |
| Immediate · 64 concurrent | 6,720 | 5.39 | 86.2 | 93.3 | 23.4 |
| Immediate · Auto 64 | **143,774** | 1.69 | 89.3 | 88.7 | 23.9 |
| Scheduled · Serial | 7,784 | 4.63 | 86.1 | 93.4 | 25.2 |
| Scheduled · 64 concurrent | 7,079 | 4.63 | 84.9 | 93.6 | 25.4 |
| Scheduled · Auto 64 | **117,906** | 1.72 | 89.8 | 90.5 | 24.1 |

### Packing and memory with separate ACKs

**Auto** counts concurrent single publish calls. **Bulk** counts jobs per publish call. Tammar stored up to 64 jobs per frame with packing enabled. Consumers used `processEvents` for up to 64 jobs or `consumeEventBlocks` for up to 512, with grouped acknowledgments. BullMQ and Bee-Queue processed up to 64 jobs concurrently.

Each run covered 65,536 jobs. Rates are medians of five runs after warm-up. Memory figures are medians of three runs per scenario with fresh processes. **Queued** and **Drained** show total Valkey allocation with all jobs waiting and just after the final acknowledgment. Each Node.js process includes 18.25 MiB of test input.

| Mode | Jobs/s | Queued | Drained | Publisher RSS | Consumer RSS | Valkey RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Tammar · Auto 64, unpacked | 152,867 | 36.9 | 2.2 | 105.2 | 105.1 | 38.4 |
| Tammar · Auto 64, packed | 230,086 | 27.0 | 2.2 | 106.7 | 106.7 | 30.9 |
| Tammar · Auto 64, packed + Zstd | 216,451 | 21.0 | 2.2 | 104.6 | 107.0 | 28.4 |
| Tammar · Auto 512, packed + Zstd | **591,124** | 21.1 | 2.2 | 112.1 | 105.5 | 24.9 |
| Tammar · Bulk 512, packed + Zstd | 539,696 | 21.1 | 2.2 | 106.9 | 104.1 | 27.6 |
| BullMQ · Bulk 512 | 32,857 | 52.9 | 3.1 | 125.3 | 120.4 | 36.9 |
| Bee-Queue · Bulk 512 | 69,522 | 32.1 | 1.9 | 109.7 | 108.3 | 41.4 |
