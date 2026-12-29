# Amazon ElastiCache Serverless for Valkey

Tammar targets Valkey 9.x in a private VPC. Check [engine availability](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/engine-versions.html) for your Region and service tier. Local verification used Valkey 9.2.2. Managed scaling, network latency, authentication and failover require a staging run.

The standalone AOF check does not apply to managed endpoints. Keep `requireAof` disabled here. For external operations, use [protected delivery](guide.md#protected-delivery). Confirm that the destination retains its idempotency keys or use a durable reservation store that survives cache loss. A second key in the same cache shares its failure domain.

## Connect

Allow the worker security group to reach the cache endpoint on TCP 6379. Inject a URL with the format `rediss://user:encoded-password@hostname:6379` from your secret store. Percent-encode the username and password independently. Tammar uses database 0. Keep the AWS hostname for certificate validation and cluster discovery.

```js
import { Queue, elasticacheServerless } from './dist/index.js'

const queue = new Queue({
  ...elasticacheServerless(process.env.VALKEY_URL, 32),
  namespace: 'jobs',
  completionGraceMs: 60_000,
  maxPending: 16_384,
  maxPendingBytes: 64 * 1024 * 1024,
  onIdleError(error) {
    console.error('Queue connection or maintenance failure', error.name)
  }
})
try {
  await queue.warmup()
  console.log(await queue.storageStats())
} finally {
  await queue.close()
}
```

Run from the project root on a dedicated staging namespace. In a service, keep the queue open until shutdown. Choose the shard count and grace period for your workload. The example uses 32 logical shards and keeps completed IDs for 1 minute.

For [co-located subscriptions](guide.md#co-located-subscriptions), give one trusted worker all matching groups. Automatic batching and packing are on by default. Test mixed due times, partial ACKs, live limits and fallback to individual claims on every shard. The SDK uses static slot placement. It does not sample ECPU consumption or tune concurrency from CloudWatch. For [per-poll routing](guide.md#confirm-and-poll), use logical shard indexes from `assignedShards()`. Verify ACKs during worker handoffs.

For [direct single-event delivery](guide.md#direct-single-events), use `fastSingle: true, autoBatch: false, completionGraceMs: 0` on both sides. Use zero grace only when IDs may be reused as soon as every subscription finishes. Leave memory for conversion to ordinary records.

- Serverless exposes a single virtual cluster node. Tammar spreads hash tags across slots and reads from primaries. Port 6380 can return stale reads. [Serverless configuration](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/RedisConfiguration.html)
- The helper enables TLS primary validation, cluster mode and persistent ID history. Node verifies certificates with TLS 1.2 or newer. Provide a trusted CA using `ca` if necessary. [Encryption in transit](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/in-transit-encryption.html)
- Use a restricted cache user with password authentication. Rotate credentials by replacing long-lived queues while preserving the shard layout. The SDK has no IAM token refresher. IAM tokens expire after 15 minutes and connections require renewal within 12 hours. [IAM authentication](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/auth-iam.html)

## Access and capacity

Grant only the needed command categories and restrict keys to the application. For the example namespace include both `{tammar:jobs}:*` and `{tammar:jobs~*}:*`. A cache user with scripting and write access must be trusted. Isolate unrelated writers. Exercise all paths with the final access policy before deployment.

| Path | Commands to verify |
| --- | --- |
| Driver and setup | AUTH, CLIENT SETINFO, CLUSTER SLOTS, PING, GET, SET, HSETNX, HMGET, HGETALL |
| Scripts | SCRIPT EXISTS, SCRIPT LOAD, EVALSHA, EVAL, TIME, EXISTS, DEL, PERSIST, PEXPIREAT |
| Payloads and policy | HGET, HMGET, HSET, HDEL, HLEN, HKEYS, HSTRLEN, HEXISTS, HINCRBY |
| [Single events](guide.md#direct-single-events) | HGETALL, RPUSH, LPOP, LRANGE, ZPOPMIN |
| Timers, membership and indexes | ZADD, ZREM, ZREMRANGEBYSCORE, ZCARD, ZSCORE, ZSCAN, ZRANGE, ZREVRANGE, ZRANGEBYLEX, ZREVRANGEBYLEX, ZRANGEBYSCORE |

The first packed write after a few single events renames their state fields to a compact form. It needs `HKEYS`, `HSET` and `HDEL` on state. Without `HKEYS`, or with more than 4,096 state fields, the shard keeps the longer names until it drains.

On Valkey 9, packed writes can use [HSETEX with FNX](https://valkey.io/commands/hsetex/) to insert all state fields only if none exist. This path sets no expiry. Existing IDs or missing `HSETEX` permission use the normal duplicate check. Keep the standard read and write permissions. See [ElastiCache supported commands](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/SupportedCommands.html).

Packed and bulk publishers check cleanup permissions before publishing. Maintenance and dead-letter listing also check these permissions before processing timers. Listing needs `ZREVRANGEBYLEX` on dead letters, `HGET` on bodies and, for sharded previews, `HSTRLEN` on bodies. Verify `HGET` on state and subscription keys, `HLEN` on body keys, `ZCARD` on history and `DEL` on state. With expiring history, also verify `ZREVRANGE` on history and `PEXPIREAT` on state and history. Missing permissions can cause `NOPERM` even on an empty queue. For grouped publication, check `HMGET` and `HSET` on group keys. Ready lanes require `ZADD`, `ZREM`, `ZRANGEBYSCORE` and `DEL` on the ready-lane index.

The legacy API checks access to ready and timer indexes, payloads, settlement and idle cleanup before changing the affected records. Test these transitions with the worker's permissions. A server error or a partial write across shards can still leave changes behind.

For [independent discovery](guide.md#find-due-events), allow normal claim permissions plus `HMGET` on subscriptions and `ZCARD` on the ready index. For [independent pages](guide.md#independent-pages), grant `HMGET` on subscriptions, state and group keys. Page claims also require `HSET` for subscriptions and groups. Keep ordinary claim and ACK permissions for retries and partial results. Packed publishing requires `HLEN` on state.

Larger ready polls can reduce round trips and increase per-command work. Test `maxPages` against the busiest slot. This setting does not track ECPUs or adjust itself.

Every poll runs a script and consumes ECPUs, even when it finds nothing. After a second without work, a sharded TypeScript queue asks a small read-only script first and runs the full one only when there may be work, or once every 30 seconds. The first delivery after a quiet period takes one more round trip. Calls to `maintainConsumerEvents()` do the same. An idle worker backs off to one poll per `maxIdleMs` (default 1 second). Raise it to cut idle cost, or lower it for faster first delivery after a quiet period.

For joint reads and ACKs, allow `HGET` on state and subscription keys. Joint reads also need it on group and body keys. Multi-page polls need `HMGET` on group keys. A turn that confirms previous pages also checks `ZRANGEBYSCORE` on ready-lane, timer and history indexes. Test both empty and populated polls with the worker's credentials.

Before a discard or redrive, Tammar checks permissions to update state, remove dead letters and settle expired work. A role limited to deleting individual dead letters may now receive `NOPERM`. Test both operations with partial and expired packs. Check `HINCRBY` on state, `ZSCORE` on timers, `ZREM` on the dead-letter index and the normal settlement commands above.

The Serverless helper always uses shards. In any namespace using `fastSingle`, grant the listed single-event commands to every client, including those with the option off. Any client may need to convert pending deliveries and quota charges to ordinary records. Test the scripts with mixed due times, multiple matching subscriptions and a live policy change. Reserve memory for conversion.

Check [AWS command support](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/SupportedCommands.html) and driver handshake behavior on your engine. A missing script falls back to EVAL. A timeout does not prove that execution failed.

AWS lists 32 GiB and 30,000 processing units per second per slot on the primary path. A processing unit (ECPU) measures service work. The cost per event varies with bytes, commands and Lua CPU time. The script execution threshold is 5 seconds, with a 4 MiB script limit and 39,999 arguments per request. Keep script duration well below that threshold. Check [current service limits](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/RedisConfiguration.html) before sizing.

- Choose 1–256 logical shards once. Clients must agree on ordered endpoints and namespace. A new slot count requires a drained cutover to a new namespace. Default layouts of the same width use the same slots. On a new namespace, set `namespaceSlots: true` consistently across clients to rotate placement and spread quota remainders. Inspect `shardSlots(count, namespace)` before deployment. This reduces collisions across namespaces but cannot split one hot slot or cap its ECPU usage.
- Size for the busiest slot, future reservations, retained IDs, dead letters and slow subscribers. Estimate retained IDs as completions per second times grace seconds. Measure memory with real payloads before enabling long retention. Budget separately for the [partial-read cache](guide.md#partial-reads) in each worker, up to 1 MiB per `Queue` instance.
- Serverless uses `volatile-lru`, which may evict keys with an expiry. Message deadlines live in queue metadata. The helper keeps history in persistent keys and uses maintenance to expire IDs. Worker leases and assignment plans are temporary and can be rebuilt. Keep a maintenance-capable client running.
- When no keys can be evicted, writes may fail. Stop admission before exhaustion. A shared frame remains until its last member is settled. Set alerts on the age of required deliveries and dead letters.

### Scaling a staging workload

Check the application role with a disposable publish, claim and ACK. An empty ready poll may return before testing write permissions.

Use a stable logical shard count and the same primary endpoint throughout a ramp. Add publishers and pinned readers as load grows. Keep each stage long enough for capacity to settle. Record completed originals, claim lag, ACK latency, ECPUs, throttling, errors and client CPU together. A local process count cannot predict service capacity. Review [serverless scaling](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/Scaling-serverless.html) and [hot slots](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/wwe-troubleshooting.html). For sparse workloads use [ready lanes](guide.md#ready-lanes) only in a fresh namespace.

## Production checks

1. Warm a new staging namespace. Publish the same UUID twice, then verify one receipt per matching group. Test scheduled work both before and after its due time.
2. Run the expected distribution of payload sizes, destinations and busy groups. Verify per-window claim counts under contention. Test pause, resume and changes to a live limit. Measure end-to-end delay and cost per completed event.
3. Exercise credential rotation, worker termination, lost replies and a cache failover. Confirm that external effects use stable idempotency keys.
4. Alert on `BytesUsedForCache`, `ElastiCacheProcessingUnits`, `EvalBasedCmdsECPUs`, `ThrottledCmds`, `Evictions` and `SuccessfulWriteRequestLatency`. Track SDK rejections, unknown outcomes, oldest eligible event and ACK delay separately. [CloudWatch metrics](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/serverless-metrics-events-redis.html)
5. On out-of-memory errors, pause publishers and keep workers running. The refused requests wrote nothing, and claims, settlements and cleanup free memory. On script failures or suspected data loss, stop publishers and workers. Preserve the affected IDs. Reconcile the source of record, quota windows and downstream receipts. Restore a consistent layout before restarting traffic. A partially applied Lua script can leave changes in place.
