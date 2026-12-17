![Tammar](assets/tammar.png)

**English** · [한국어](README.ko.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md)

# Tammar

**A general-purpose TypeScript job queue for Valkey.** Workers in one consumer group share the work. Different groups process the same event independently, with a single stored payload.

## Key features

- **Scheduling** — Run jobs now or schedule them. A scheduled job’s time to live (TTL) starts when it becomes due.
- **Consumer groups** — Filter events by type. Track acknowledgments (ACKs), retries and dead letters per group.
- **Rate limits** — Enforce per-subscription and shared limits together when workers claim jobs. Pause or resume an entire queue group.
- **Deduplication** — Reserve each ID from publication until all groups finish, plus 15 minutes by default.
- **Throughput** — Spread work across shards. The SDK automatically groups calls and compresses up to 64 jobs together with Zstd.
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

**One publisher, one consumer and one Valkey server, each limited to 1 vCPU and 1 GiB.** Local Linux arm64 containers, Node.js 22.23.2, Valkey 9.2.2, one queue and one subscription. Jobs carried 256 bytes of random Base64 text. Rates count completed jobs per second from start until both publication and acknowledgment finish. No persistence, external work, retries or rate limits. Tammar used its native module with periodic maintenance off.

### Single calls and batches of 64

Median of eight runs of 8,192 immediate jobs after warm-up. Automatic batching was off. Single calls allowed 1 or 64 outstanding requests per process. [Fast single calls](docs/guide.md#direct-single-events) require 0 s retention, so IDs can be reused immediately after completion. Tammar used packed reads and acknowledgments for bulk jobs.

| Library · completed ID retention | Single · 1 in flight | Single · 64 in flight | Bulk × 64 |
| --- | ---: | ---: | ---: |
| Tammar 1.0.0 · 15 min (default) | 10,682 | 13,122 | **187,929** |
| Tammar 1.0.0 · 0 s | 10,451 | 14,011 | 176,900 |
| Tammar 1.0.0 · `fastSingle` · 0 s | **19,295** | **82,478** | — |
| BullMQ 6.7.15 | 11,796 | 31,069 | 29,619 |
| Bee-Queue 2.0.0 | 9,059 | 61,590 | 65,679 |

### Packing and memory

**559,906 jobs/s** with explicit batches of 512, or **461,249 jobs/s** with automatic batching of individual calls. All Tammar rows below retain completed IDs for 15 minutes. BullMQ and Bee-Queue complete jobs individually with concurrency 64 and remove successful jobs.

- **Auto** counts concurrent single calls. **Bulk** counts jobs per call. Tammar packs up to 64 jobs per frame and claims and acknowledges up to 64 or 512 jobs together. At Auto 64, Zstd cut total Valkey traffic by 20% versus uncompressed packing.
- **Read in batches too.** With Auto 64, switching from single reads to batches of 64 raised throughput from 4,581 to 192,553 jobs/s in a separate 8,192-job test. Single reads repeatedly transferred the same frame.
- **65,536 jobs per run.** Medians of five timed runs after warm-up and three separate memory runs per scenario with fresh processes.

Memory is in MiB. **Queued** and **Drained** show total Valkey allocation with all jobs waiting and just after the final ACK. **RSS** shows each process’s peak resident memory in a separate concurrent run, including startup and 18.25 MiB of test input per Node.js process.

| Mode | Jobs/s | Queued | Drained | Publisher RSS | Consumer RSS | Valkey RSS |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Tammar · Auto 64, unpacked | 140,466 | 36.9 | 12.1 | 105.3 | 103.4 | 43.9 |
| Tammar · Auto 64, packed | 212,645 | 29.5 | 9.3 | 107.3 | 104.7 | 36.8 |
| Tammar · Auto 64, packed + Zstd | 195,048 | 23.5 | 9.3 | 108.6 | 109.3 | 34.5 |
| Tammar · Auto 512, packed + Zstd | 461,249 | 23.5 | 9.3 | 112.1 | 104.1 | 35.7 |
| Tammar · Bulk 512, packed + Zstd | **559,906** | 23.6 | 9.3 | 107.1 | 104.1 | 32.3 |
| BullMQ · Bulk 512 | 31,777 | 52.9 | 3.1 | 127.7 | 123.6 | 38.3 |
| Bee-Queue · Bulk 512 | 64,098 | 32.1 | 1.9 | 107.9 | 105.6 | 41.5 |
