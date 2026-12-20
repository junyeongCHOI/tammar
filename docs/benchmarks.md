# Tests and benchmarks

Run these commands from a checkout of the [Tammar repository](https://github.com/junyeongCHOI/tammar). Use Node.js 22.15 or later on 22.x, or 23.8 or later. Integration tests and benchmarks also need Python 3.9+ and Docker with BuildKit. The runner starts temporary Valkey servers on a private network.

## Tests

```sh
npm ci
npm test
npm run test:integration
```

`npm test` builds the client, checks the shared Lua scripts and runs the Node.js unit tests. The integration suite runs Node.js, Bun and Python tests alongside 120 cross-SDK checks. Each pair of SDKs exchanges immediate and scheduled jobs in both directions in `bulk`, `fast` and `split` modes. Each check uses fresh processes and its own queue namespace, then checks for leftover jobs. The three Python tests that need a local S3 mock run separately.

## Benchmark commands

| Command | What it measures |
| --- | --- |
| `npm run bench -- compare` | Tammar, Bee-Queue and BullMQ on Node.js |
| `npm run bench -- sdks` | Immediate and scheduled jobs in all five SDKs |
| `npm run bench -- modes` | Single calls, automatic batching and explicit batches |
| `npm run bench -- scale` | Rust with four Valkey shards |
| `npm run bench -- paths` | Individual queue operations and concurrent empty polls |
| `npm run bench -- limits` | Throughput, latency, CPU, network traffic and memory at different concurrency levels |

The [runner](https://github.com/junyeongCHOI/tammar/blob/main/bench/run.py) prepares inputs before timing. This includes BullMQ job descriptions in `compare` and the initial queue contents for `process 32 (preloaded)` in `paths`. To compare versions, use the same measurement code for both.

`paths` reports median elapsed time and time spent in Valkey scripts per iteration, in microseconds. It uses one Node.js client. Its three logical shards share one Valkey server.

## Concurrency and resource use

```sh
npm run bench -- limits --clients node bun --modes turn fanout --size 32 --concurrency 1 4 16
npm run bench -- limits --modes single auto bulk --shards 2 --scheduled --rounds 7
npm run bench -- limits --modes fast split --concurrency 1 4
npm run bench -- limits --clients node --modes bulk --size 256 --concurrency 4 --warmup 5 --rounds 15 --sessions 4
npm run bench -- limits --clients node --modes bulk turn --width 512 --jobs 16384 --concurrency 4
```

`limits` runs matching producers and consumers at increasing concurrency. Each shard has its own Valkey server and two client containers, each capped at one CPU and 1 GiB of memory. It needs Docker with Linux cgroup v2 CPU accounting. Use `--jobs` to set jobs per shard per round. The clients preload all rounds in memory. Keep that in mind when increasing `--size` or `--rounds`. Use `--sessions` to repeat the same input with fresh clients and an empty database. Each session runs an initial batch, then `--warmup` unmeasured rounds, then `--rounds` measured rounds.

- All SDKs support `single`, `auto` (64 concurrent calls per bundle), `bulk` (512), `fast` and `split`. `fast` and `split` use zero completion grace. In `fast`, one call acknowledges the previous job and claims the next. In `split`, the consumer reads one job and acknowledges it separately. Rust opens one queue per concurrent stream and caps `auto` at four bundles to limit blocking threads. Other clients share a queue.
- Node.js and Bun also support `turn` (ACK and claim 25), `fanout` (two subscribers sharing 64 originals) and `legacy` (256-item blocks). Every mode except `fast` and `split` retains completed IDs for 60 seconds.
- To compare `bulk` and `turn` with the same batch size and input, set both `--width` (1 to 1,000 jobs per call) and `--jobs` (jobs per round). A turn acknowledges all blocks from the previous read together. Use individual receipts for jobs that can finish independently.
- `pub_throttled_rounds` and `sub_throttled_rounds` list the one-based positions in `samples` where the CPU quota throttled at least one publisher or subscriber container. The aggregate includes those rounds. Node.js and Bun subscribers check each ID and compare payloads directly against the input file in memory.
- Each JSON line includes the median and aggregate jobs per second, round times at the 95th percentile, CPU microseconds and Valkey network bytes per original, change in server memory per original, script calls per 1,000 originals and peak client memory. CPU covers the client containers during the rounds and the servers across the measurement window. The separate `pub_us_job`, `sub_us_job` and `server_us_job` counters show how the total splits between publishing, consuming and Valkey. The `script_us_job` field reports elapsed Valkey script time and is excluded from the CPU sum to avoid double counting. Server counters include a small monitoring overhead. Client peaks include startup, fixtures and warmup. Round time covers all jobs in a round. These resource measurements do not include cloud prices.

### Single publishes without a consumer

```sh
npm run bench -- limits --publish-only --clients rust --modes single --shards 1 --concurrency 1 --size 32 --jobs 224 --warmup 9 --rounds 45 --sessions 12
```

`--publish-only` supports all five SDKs in `single` mode. Each session registers the `bench` group on lane 1 before starting the publishers. No consumer runs during measurement. Jobs remain queued until the session ends, so allow enough Valkey memory for the full session.

The example measures 120,960 publications. The JSON includes `receiver: null` and a `sessions` array with each session's throughput, publisher CPU, Valkey CPU and script time. Compare `total_jobs_s` (jobs divided by total measured time) alongside `median_jobs_s` (median of round rates). Check `samples` for speed changes during a session.

In a local run of this command, Rust 1.7.0 published 19,490 jobs/s overall. The median round rate was 19,739 jobs/s. The command measures the current checkout only.

The README comparison used a separate run that rotated the order of three Rust builds on the same Valkey 9.2.2 server. Each build published 241,920 jobs over 24 sessions. In 12 sessions the operating system assigned CPUs. In the other 12 the publisher and Valkey each ran on a separate fixed virtual CPU. The aggregate includes all measured rounds, including slow ones.

| Rust build | Published jobs/s | Valkey script time (µs/job) |
| --- | ---: | ---: |
| [1.5.0](https://github.com/junyeongCHOI/tammar/commit/f1afa2ccd428544f3ee5a35193e0302b1dc0a9b6) | 16,473 | 27.15 |
| [1.6.0 before the single-event optimization](https://github.com/junyeongCHOI/tammar/commit/bcb9dda82f732ef5144382fa779450717dc5bfef) | 16,543 | 26.99 |
| [Optimized code included in 1.7.0](https://github.com/junyeongCHOI/tammar/commit/a48718c6602e5d2d321a0fe3716bab6a30448b02) | 16,662 | 26.43 |
