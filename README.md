![Tammar](assets/tammar.png)

**English** · [한국어](README.ko.md) · [简体中文](README.zh-CN.md) · [日本語](README.ja.md)

# Tammar · Valkey job queue

**Millions of jobs/sec. Ready to scale.**<br>
Valkey. Packed jobs. Native speed.

Tammar is a background job queue for Valkey. Publish a job from Node.js, pick it up in Go and let a separate Python consumer group process the same payload.

[Node.js](docs/guide.md) · [Bun](sdk/bun/README.md) · [Go](sdk/go/README.md) · [Python](sdk/python/README.md) · [Rust](sdk/rust/README.md)

**2.93 million jobs/s** in a [local burst test](#benchmarks) with 32-byte jobs. Four Rust publishers and four Rust consumers ran against four Valkey shards, from publish to final acknowledgment.

## Architecture

- **Publish.** The SDK routes jobs by UUID, packs up to 64 compatible jobs together and uses Zstandard when it saves space. Valkey stores one copy of the payload across consumer groups.
- **Consume.** Workers in a group split the work. Each group filters jobs by type and tracks its own acknowledgments, retries and dead letters. Valkey applies shared rate limits when workers claim jobs.
- **Schedule.** Workers poll immediate and scheduled jobs separately. A scheduled job’s lifetime starts when it becomes due. Pause a queue group, resume it or [archive paused jobs to S3](docs/archive.md) and restore them on resume. Optionally [save jobs that wait too long](docs/guide.md#saving-waiting-jobs-to-s3) so they survive data loss.

Tammar reserves each ID until all groups finish and for one more minute by default. Reuse the ID when retrying a publish. [Protect external operations](docs/reliability.md) against repeat execution separately.

[Sharding and worker assignment](sdk/README.md) · [Amazon ElastiCache](docs/elasticache.md) · [Security](SECURITY.md)

## Node.js quickstart

Set `VALKEY_URL` to a Valkey 9 endpoint or [run Valkey locally](docs/guide.md#run-locally). Use Node.js 22.15+ on 22.x or 23.8+. Save the example as `demo.mjs` and run `node demo.mjs` to print `HELLO`.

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

## Benchmarks

**One publisher, one consumer, one Valkey server.** Each ran in a separate container capped at 1 vCPU and 1 GiB. Rates count jobs from publication through the final acknowledgment (ACK).

### Five SDKs on one Valkey server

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

### Node.js job queues

| Library | Immediate jobs/s | Publisher MiB | Consumer MiB |
| :--- | ---: | ---: | ---: |
| Tammar 1.2.0 | **671,682** | 122.7 | 120.8 |
| Bee-Queue 2.0.0 | 59,663 | 107.7 | 108.4 |
| BullMQ 6.7.15 | 29,651 | 149.7 | 137.2 |

Same three containers, identical IDs and 32-byte text payloads. Each library published 1,000 jobs per call and removed completed jobs immediately. Rates are medians of 15 runs of 16,000 jobs. Memory is peak resident memory per process.

Tammar claimed and acknowledged up to 1,000 jobs at once. Bee-Queue and BullMQ ran 64 jobs concurrently and acknowledged each job separately.

<details>
<summary>Run the tests and benchmarks</summary>

Run the [unit tests](test/) with Node.js. The integration tests and [benchmarks](bench/run.py) also need Docker and Python 3.9+. The four benchmarks compare Node.js queues, the five SDKs, single and batch calls, and four Rust shards, in that order.

```sh
npm ci
npm test
npm run test:integration
npm run bench -- compare
npm run bench -- sdks
npm run bench -- modes
npm run bench -- scale
```

</details>

## Roadmap

Redis and Dragonfly support, a PostgreSQL or S3 outbox, custom archive adapters for idle queues, and LuaJIT where supported.
