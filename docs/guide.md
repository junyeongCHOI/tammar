# Tammar operating guide

Publish a message once and deliver it to each matching subscription. Tammar stores the payload in Valkey and tracks each subscription's delivery, retry and acknowledgment separately.

[Quickstart](#run-locally) · [Shards](#namespace-layout) · [Delivery](#delivery) · [Joint claims](#co-located-subscriptions) · [Batching](#bulk-delivery) · [Recovery](#failure-and-recovery) · [ElastiCache Serverless](elasticache.md)

## Run locally

Use Node.js 22.15+ on the 22.x line or 23.8+, and Docker Compose. Run these commands from the project root. Local Valkey 9.2.2 uses synchronous append-only file (AOF) logging on the queue-data volume. Stopping or recreating the container preserves that volume. Removing it destroys the stored queue.

```sh
npm ci
export VALKEY_PASSWORD="$(openssl rand -hex 24)"
export VALKEY_PORT=6379
export VALKEY_URL="redis://:$VALKEY_PASSWORD@127.0.0.1:$VALKEY_PORT"
docker compose up -d --wait
```

Save this as `example.mjs` in the project root. The SDK reads `VALKEY_URL` by default. The `metadata` subscription receives every event on this lane. The `indexer` subscription receives only `file.created` events.

```js
import { randomUUID } from 'node:crypto'
import { Queue } from './dist/index.js'

const q = new Queue({ namespace: 'demo', requireAof: true })
const lane = 42n
try {
  await q.warmup()
  await q.createGroup('customer:alpha', 5000, 1)
  await q.attachGroup(lane, 'customer:alpha')
  await q.createConsumerGroup(lane, 'metadata', { required: true })
  await q.createConsumerGroup(lane, 'indexer', { filters: ['file.created'] })

  const event = {
    eventId: randomUUID(),
    type: 'file.created',
    payload: Buffer.from('file-42')
  }
  console.log(await q.publishEvent(lane, event, 600_000)) // true
  console.log(await q.publishEvent(lane, event, 600_000)) // false

  for (const group of ['indexer', 'metadata']) {
    await q.processEvents(lane, group, row => {
      console.log(group, row.payload.toString())
    })
  }
} finally {
  await q.close()
}
```

Run `node example.mjs`. On an empty queue, expect `true`, `false`, `indexer file-42` and `metadata file-42`. Each claim counts against the group's shared limit of 5,000 per second. Run `docker compose down` in the same shell to stop Valkey.

**Optional native addon.** Install a C++17 compiler, Node headers and the Zstandard and zlib development libraries. Run `npm run build:native` on the target platform. Set `NODE_INCLUDE_DIR` or `ZSTD_PREFIX` for custom paths. The addon reuses compression contexts for inputs up to 1 MiB. Larger inputs and installations without the addon use `node:zlib`. Both paths verify sizes and checksums. The addon also validates UUIDs during shard selection and checks joint receipts. The SDK uses JavaScript for these checks when the native helpers are unavailable.

## Independent subscriptions

`readyEventLanes` reports due work. The claim checks the current pause state and the shared limits. Changing filters affects future publications. Existing deliveries keep their original subscribers.

An independent reader can claim a whole packed frame and confirm its own receipt range without unpacking other subscriptions. A partial claim, retry or expired deadline uses the per-position state. Two 32-bit masks track completed positions during partial delivery. The queue releases each receipt range when all subscribers have finished every position it covers. Outstanding retries and dead letters keep their positions open. A positive grace period retains receipts for replay. The last subscriber to finish releases the shared body.

## Group edits under load

Pausing, resuming or changing a rate freezes the affected balance on each shard. After validation, peers reopen with their new allowances. The coordinator finishes last. Each peer keeps one recovery snapshot until the next revision.

During a single edit on an active or paused group, other clients can publish events for up to 5 ms per frozen shard. Ready fanout polls can acknowledge previous work and claim unrelated lanes. Every lane linked to the edited group stays blocked for claims on that shard. While a group or subscription revision is in progress, the editing client waits for that revision before sending a new event batch. A credit transfer does not trigger this local wait. The shard still checks every request.

After 5 ms, the next operation helps recover a pending edit. Workers can wait up to 3 ms per attempt. Other edits keep the full barrier.

## Namespace layout

Changing the number or order of shards, or switching from `url` to `shards` even with one endpoint, changes placement. Use a fresh namespace. Drain the old queue and resolve pending receipts and dead letters before switching. The SDK does not move existing entries between layouts.

## Delivery

A **lane** is a signed 64-bit queue ID. Use `bigint` outside JavaScript's safe integer range. A **consumer group** is a subscription to events on one lane. Workers in that subscription compete for deliveries. The `worker` option labels a claim for diagnostics. A **rate group** shares a quota and operational state across lanes.

- Create subscriptions before publishing. Filters match at publication. Use `*`, `file.*` or an exact type. An empty filter list stops new assignments. A new event without a matching subscriber rejects the request.
- For up to 16 subscriptions, the queue can cache up to 64 filters per lane, counting identical lists once when all groups share them. Larger lists use a bounded cache of the last 16 distinct matching event types. A miss evaluates the current filters. Changing filters or membership clears the cache. Existing deliveries keep their original recipients.
- A joint poll can fetch subscriber policies for several lanes in one command. Immediate and scheduled claims share each subscription’s balance. The server deducts pending claims before checking the next route, then saves their combined charge.
- Set `scheduledAt` to a `Date` and poll with `{ scheduled: true }`. Poll immediate events separately. Valkey checks the due time on each claim.
- Time to live (TTL) starts at publication for immediate events and at the scheduled instant for reservations. A timely claim stays valid until its acknowledgment (ACK) deadline. Expired unclaimed events are removed unless the group is required or the event awaits a retry. Those deliveries enter the dead-letter queue (DLQ).
- `processEvents` claims one batch, awaits handlers, ACKs successes and reports failures to Valkey. It skips callbacks whose acknowledgment deadline has passed. Handler, deadline and settlement errors surface in an `AggregateError`. Await downstream work before returning. Allow enough time for the entire batch to finish before its ACK deadline.
- For manual settlement, pass **receipts** from `consumeEvents` to `ackEvents` or `failEvents`. Check the returned count. A receipt identifies one delivery attempt. Pass **event IDs** from `deadLetters` to `redriveEvents` or `discardEvents`. Expired events cannot be redriven.
- `deadLetters(lane, group, limit, before)` returns up to 1,000 dead letters, newest first. Pass the last one of a page as `before` to read the next page. An empty page is the end.
- Repeating an ordinary ACK can return success again while its receipt is retained for another subscription or during the grace period. It changes no delivery state. A receipt from another subscription cannot settle this one.
- `turnEvent(lane, group, previous)` acknowledges one receipt and claims up to one event. Start with `null`. Check `acknowledged` before advancing. A stale or repeated receipt cannot claim another event. Pausing claims still allows valid ACKs.

| Scope | Setting | Default | Range |
| --- | --- | --- | --- |
| Consumer group | `ackTimeoutMs` | 15 minutes | 1 ms to 7 days |
| Consumer group | `maxRetries` | 0 | 0–100 additional attempts |
| Consumer group | `retryDelayMs` / `retryMaxMs` | 1 second / 5 minutes | 0 to 7 days, initial delay ≤ cap |
| Queue | `completionGraceMs` | 1 minute | 0 to 365 days |

With zero retries, failure or ACK timeout sends the delivery to the DLQ. Otherwise, retry delays double up to the cap while TTL permits. Unresolved dead letters retain their payloads.

### Required consumer groups

Create the subscriptions before publishing. Workers can start later. If both billing and notifications must receive an order, specify their group names when you publish it.

```js
const requiredGroups = ['billing', 'notifications']
for (const name of requiredGroups) {
  await q.createConsumerGroup(lane, name, { filters: ['order.created'] })
}

await q.publishEvent(lane, {
  eventId: randomUUID(), type: 'order.created', payload: Buffer.from('order-42'),
  requiredGroups
})

// orders is an array of events. Both groups must match every event.
await q.publishEvents(lane, orders, { requiredGroups, ttlMs: 600_000 })
```

Both methods accept a numeric TTL as before, or an options object with optional `ttlMs` and `requiredGroups`. Each event can also require additional groups. An empty list adds no checks. All other matching groups still receive their own deliveries. A paused subscription counts as registered.

Valkey checks membership and filters in the same command that records the events. A missing group or a filter mismatch raises `required consumer group missing or not subscribed` before any event in that shard's batch is written. Multi-shard batches check all affected shards first and recheck each shard on write. A concurrent subscription change or a connection failure can still leave a partially written batch across shards.

After fixing a missing subscription, retry with the original IDs and content. A duplicate ID never adds subscribers to an existing delivery. Keep the same requirements on every retry. The group setting `required: true` separately controls retention of expired work. Use a TTL long enough for workers to start, or omit it for jobs that must keep waiting.

### Packed batch turns

`turnEventBlocks(lane, group, previous, limit, options?)` confirms completed blocks and fetches the next batch. For limits above one, eligible packed reads can combine both operations in one Valkey request. This works on a single shard or when the worker reads from the same fixed shard that issued all the receipts. Other reads can use separate requests. With `completionGraceMs: 0`, the last subscriber releases the IDs immediately.

For a busy lane, two loops on one client can overlap requests while keeping at most 512 deliveries in flight. Keep each loop's completed blocks separate. Concurrent handlers can finish out of order and issue more empty reads. Use one loop when ordering matters within the worker.

```js
async function drain() {
  let previous = []
  let expected = 0
  for (;;) {
    const { acknowledged, blocks } = await q.turnEventBlocks(lane, group, previous, 256)
    if (acknowledged !== expected) throw new Error('Incomplete ACK')
    if (!blocks.length) return
    await handleBlocks(blocks)
    previous = blocks
    expected = blocks.reduce((sum, block) => sum + block.count, 0)
  }
}

const results = await Promise.allSettled([drain(), drain()])
for (const result of results) if (result.status === 'rejected') throw result.reason
```

The example stops on an empty read. Pass `{ scheduled: true }` as the fifth argument for scheduled events. For partial success, settle individual receipts. If you stop after processing a full batch, call `ackEventBlocks` and verify its count. A short ACK returns no new blocks.

### Find due events

Use `readyEventLanes` when one subscription covers many queues and only a few have work. It checks 1–256 distinct lane IDs per call using the existing ready index. It skips unknown subscriptions. Omit `scheduled` to check both modes. A worker checks its assigned shards in groups of up to 16. Pass `readShard` to check just one. The examples use your own `indexFile` function to process each file.

```js
const group = 'indexer'
const routes = await q.readyEventLanes([101n, 102n, 103n], group)
for (const route of routes) {
  const blocks = await q.consumeEventBlocks(route.lane, group, 64, route)
  for (const block of blocks) {
    for (let i = 0; i < block.count; i++) {
      await indexFile(block.eventId(i), block.payload(i))
    }
  }
  const count = blocks.reduce((n, block) => n + block.count, 0)
  if (count && await q.ackEventBlocks(route.lane, group, blocks) !== count) {
    throw new Error('Incomplete ACK')
  }
}
```

Use `{ eligibleOnly: true }` when many lanes are paused or rate limited. This also checks the subscription and linked limits. When the ready index has at most one entry per requested lane and mode on average, one bounded read identifies due routes before checking their limits. A shard that could borrow credit stays visible. Use the single-route fallback below to request credit. The default includes blocked routes and costs less for active queues.

Each client keeps up to eight hints per shard for up to one second. A hint skips paused lanes and confirmed exhaustion until the next limit change or reset. Valkey checks the time, policy revision and shard transfer ticket on each poll.

For four or more lanes, an empty eligible poll can also save one marker in the shard's existing state. The next poll checks the marker, publish sequence and earliest scheduled time. A retry, redrive or queue drain clears the marker. A failed check triggers a full poll.

Discovery checks due times and can process expired timers. It reserves no work and consumes no quota. Pass the returned route to `consumeEvent`, `consumeEvents` or `consumeEventBlocks` to keep the mode and shard. A competing worker, reassignment, pause, expiration or limit can leave the claim empty. Back off when no claim succeeds. Use idempotent handlers and individual receipts for partial success. For a known busy lane, claim directly to save a round trip.

### Independent pages

For a changing mix of due and scheduled work, pass a scan to `consumeEventPages` or `turnEventPages`. It selects eligible routes and claims packed frames in one script. Use 1–256 distinct lanes and one assigned `readShard` on a sharded queue. Omit the shard on a standalone store. Set `scheduled` to `true` or `false` for one mode, or omit it to poll both.

A scan returns up to `maxPages` routes (1–16, default 8) with up to 256 events per route by default. Each call shares a 1,000-event and 64 MiB budget. The client rotates past the last returned route for each subscription, lane list, mode and shard. Reuse one scan object per subscription and shard to retain its position. Reusing the same lane array also saves ID conversions. The SDK checks each slot for changes before a poll. The client also caches 256 positions by value. A new client starts at the first lane. When this cache fills, new uncached scans start at a random route to avoid favoring early lanes. Missing subscriptions are skipped.

For scans of four or more lanes, the SDK can skip paused lanes or avoid repeated index reads until the next event is due. An empty subset can skip index reads even when paused lanes have a backlog. Every scan still checks Valkey. A policy edit invalidates a pause hint. Moving credits alone leaves that hint valid. Empty scans check for new work, retries and deadlines. Valkey rejects a stale hint before confirming previous pages. A lost reply still requires reconciliation.

```js
const target = { lanes: [101n, 102n, 103n], readShard: 0 }
const first = await q.consumeEventPages('indexer', target)
await handlePages(first)
const next = await q.turnEventPages('indexer', first, target)
await handlePages(next.pages)
await q.ackEventPages('indexer', next.pages)
```

Pass only fully completed pages to the next turn. A short ACK stops the read. Reconcile an uncertain result before retrying. A fallback page contains no blocks and does not reserve work. The follow-up read may be empty. Handle it separately with `consumeEventBlocks` and `ackEventBlocks` for individual items, retries or borrowed credit. Do not add those deliveries to the previous scan. Back off on empty polls. For an explicit list, use the route form below.

Use `consumeEventPages(group, routes, limitPerRoute?, { worker }?)` for a single subscription across busy lanes. Pass 1–16 distinct lane and mode pairs from the same shard. On a sharded queue, group the results of `readyEventLanes` by `readShard`. The default per route is 64 events, reduced to 62 for 16 routes. The request may cover up to 1,000 events. The response shares the ordinary 64 MiB page budget. Rotate the starting route when a large response or shared limit leaves later lanes waiting.

```js
const group = 'indexer'
const routes = await q.readyEventLanes([101n, 102n, 103n], group)
for (const shard of Map.groupBy(routes, r => r.readShard).values()) {
  const pages = await q.consumeEventPages(group, shard, 64)
  const done = []
  let expected = 0
  for (const page of pages) {
    const blocks = page.fallback
      ? await q.consumeEventBlocks(page.lane, group, 64, page)
      : page.blocks
    for (const block of blocks) {
      for (let i = 0; i < block.count; i++) {
        await indexFile(block.eventId(i), block.payload(i))
      }
      expected += block.count
    }
    done.push({ ...page, blocks })
  }
  if (await q.ackEventPages(group, done) !== expected) throw new Error('Incomplete ACK')
}
```

Each event keeps its own due time and expiry. The SDK can confirm a full run of consecutive receipts together. Partial and reordered results confirm only the supplied receipts.

This example assumes all handlers succeed. Use individual receipts for partial success. Empty routes can be omitted. A page with `fallback: true` holds no claim. Poll that lane and mode separately for unpacked records, retries or credit transfers. Back off if all reads are empty. A missing subscription rejects the page request. The same lane can appear in both modes and still shares its subscription limit.

With automatic batching, concurrent `consumeEvents` and `consumeEventBlocks` calls on one client can share a read. Submit the same 1–16 subscriptions on up to 16 routes per shard, with a common limit of 2–64. Each route is a lane and delivery mode. You can mix immediate and scheduled reads and issue them in any order. Each route and subscription pair can occur once. The SDK adds no timer. Each subscription keeps its own payload buffer, receipt, worker, deadline and quota charge. When the next frames differ or only some subscribers can proceed, the SDK reads separately in request order. An uncertain response fails the calls without replay.

With automatic batching, one client can combine concurrent single-range ACKs across subscriptions on the same shard. Valkey checks each subscription, receipt and deadline before writing a shared frame once. Partial ranges can share a write when they cover the same positions. Different positions in one frame use separate requests. In one JavaScript turn, the SDK groups up to 96 frames and 256 ranges across subscriptions. Each public call keeps its 1,000-event limit and its own result. A preflight refusal sends the original ACKs separately. An uncertain response fails the group without automatic replay. Later operations on this shard wait for that decision. Set `autoBatch: false` to disable automatic grouping.

Confirm only successful blocks from the same shard. Up to 96 whole frames can share an ACK. The script reads metadata in groups of 32 and checks every receipt before writing. Partial, expired or repeated receipts may use separate calls. An error can leave some pages confirmed. Reconcile uncertain results by event ID and destination before retrying. Each subscriber retains an independent deadline and retry policy.

Use `turnEventPages` after a successful page handler when the next routes are known. It confirms the previous pages and claims the next pages for the same subscriber. Both page lists follow the limits above. Count originals in the successful blocks.

```js
const result = await q.turnEventPages(group, completedPages, nextRoutes)
if (result.acknowledged !== expected) throw new Error('Incomplete ACK')
await handlePages(result.pages)
```

Finish the last successful pages with `ackEventPages`. Use the same fallback handling as above. On one shard, full frames and complete leases of partial frames can share one script. Each lease must cover a distinct frame. The server validates all receipts before writing. A full ACK can update one subscription in place while other subscribers still need the shared frame. The final ACK checks the entire frame. A shard change, retained partial history, overlapping receipts or a retry can require separate calls. Earlier confirmations may persist if a later call fails. A short ACK returns no new pages. A repeated receipt cannot authorize another claim, even when an ordinary ACK would return success during the retention period. After a lost response, the new pages may already be in flight. Reconcile by event ID before retrying.

### Direct single events

Within a valid rate window, compact immediate deliveries remain visible if Valkey time steps backward. Scheduled deliveries and delayed retries still wait for their deadlines. A clock step across a quota window can suspend claims until the window is valid again.

Tammar supports individual calls on direct and sharded queues. Set `fastSingle: true, autoBatch: false, completionGraceMs: 0` on publishers and consumers. Keep the default decoder. Call `publishEvent` once per message and run a separate turn loop per subscription.

Concurrent offers on one route can share initialization across different due times. Valkey indexes a uniform schedule by time when the first different timestamp arrives. When multiple routes compete for setup on one shard, the SDK uses ordinary writes for 100 ms. Concurrent commands can share a socket write. One SDK timer tracks pending single, packed event and group control commands across the client’s shards. Each command keeps its own timeout and result. A cluster redirect keeps the original deadline. Server-side scheduling, expiry and acknowledgment deadlines remain independent. If a shard is serving several lanes, the SDK can request ordinary delivery first. Valkey checks the current route before granting work. A routing hint never reserves a message or spends quota.

```js
let previous = null
for (;;) {
  const { acknowledged, event } = await q.turnEvent(lane, 'indexer', previous)
  if (previous && !acknowledged) throw new Error('Receipt rejected')
  if (!event) break
  await handle(event)
  previous = event.receipt
}
```

Pass `{ scheduled: true }` as the fourth argument for reservations. Each turn confirms the previous successful delivery and claims at most one event. A rejected receipt stops the turn. Crossing shards or borrowing quota can require another request. An empty turn can mean the next event is still in the future. Poll again later. A thrown handler leaves its receipt outstanding until timeout unless you call `failEvents`.

When several lanes share a shard, a turn can settle a live shared receipt and lease the next ordinary event in one script. A pause or an exhausted limit still allows the previous ACK. The worker must check both `acknowledged` and `event`.

The bounded fast path handles one active route per logical shard. The lane, event type, immediate or scheduled mode and TTL must match. Each event can match 1–16 subscriptions. Encoded bodies must fit in 4 KiB. TTL can be omitted or set below `1_000_000_000_000` ms. Scheduled dates may differ, including future times, with Unix milliseconds from `1_000_000_000_000` through `8_999_999_999_999`. Valkey checks eligibility against its clock.

Subscribers share the body and settle independently. Each claim spends one unit from the subscription and each applicable shared limit. Three matching subscribers therefore spend three shared units per original before retries. The ID stays reserved through the last delivery or DLQ resolution. With zero grace, the ID becomes reusable immediately afterward. Choose positive grace for [protection after completion](#failure-and-recovery), which uses ordinary records.

Other traffic, capacity limits, deadlines, policy changes or quota transfers can trigger conversion to ordinary records. Receipts, ACK history, deadlines and charges carry over. Leave memory for conversion and grant every client the [required commands](elasticache.md#access-and-capacity).

### Co-located subscriptions

Use `fanoutGroups` when **one trusted worker** handles all 2–16 matching subscriptions. Create each subscription first. Give publishers and readers the same ordered list of distinct names. Each group keeps its own filter, quota, receipt, ACK deadline, retry policy and DLQ. A worker with these receipts can settle every group. Run separate consumers for different trust boundaries or handlers with very different response times.

**Automatic batching and packing are on by default.** Concurrent `publishEvent` calls can share a frame of up to 64 originals per shard. `publishEvents` also accepts explicit batches. Zstandard compresses the frame when worthwhile. Otherwise the SDK keeps a raw frame. A joint reader decodes the body once for all groups. Each scheduled event retains its own due time and TTL, even inside a mixed frame. The server clock controls eligibility. Use `scheduledAtMs(i)` and `expiresAtMs(i)` to read epoch milliseconds without allocating Date objects.

Valkey groups compatible writes for packed publications and joint claims. When every subscriber claims a full frame together with the same timeout, one record holds the worker, deadline and ordered receipt roots. Each subscriber keeps its own receipt and quota charge. An individual retry or ACK expands the record as needed. A joint ACK checks each receipt in the configured group order. With zero completion grace, Valkey can check intact shared leases directly from the frame header and remove several frames together. Partial acknowledgments, different deadlines and retained history use the full record. A repeated block cannot count twice in one ACK request. With positive grace, joint ACKs write completion history in batches. Cleanup reads up to 32 expired frames at a time.

For mixed reservations, set `fanoutCoalesceMs` to **1–25 ms** on the publisher with `fanoutGroups`. The default **0** disables coalescing. A positive window can delay the first claim so more events become due together. An overdue frame joins the ready index at publication time. Each timestamp and expiry stays intact. Polling, quotas and queue depth can add further delay.

With adaptive automatic batching and packing, a positive window also lets concurrent `publishEvent` calls send immediate and scheduled frames in one request. Eligible events can be up to two minutes overdue or up to `fanoutCoalesceMs` ahead of the publisher’s clock. Valkey still checks each due time. Both batches must share a shard, lane, type and TTL, use distinct UUIDs and fit the combined item and byte limits (at most 16 MiB before compression). If you specify `autoBatch.maxItems`, also set `autoBatch.adaptive: true` to enable pairing.

Each call keeps its own result. The SDK retries the batches separately only if Valkey explicitly declines the combined write before storing anything. A lost or invalid reply fails both batches without automatic replay. Reconcile by event ID before retrying.

With sharding and automatic batching, compatible concurrent calls to `publishEvents` can share a request if the lane, type, TTL and required groups match. The SDK collects synchronous calls until the next microtask or a batch limit. It keeps counts and failures separate. A validation conflict can trigger a per-call retry before writes. A write failure can leave partial results across shards.

For an exact retry the server checks the ID list and either the original bytes and schedule or the stored signatures. Sharded preflight can verify a subset of live IDs in one read per shard. The store checks the lane, type and original UUID at each position. The SDK compares the exact schedule and decompressed bytes. Mixed old and new IDs, signed history, more than 64 frames or over 16 MiB of decoded data use the ordinary per-ID check. A retry never extends TTL. With zero completion grace an ID can be accepted again once all required work finishes.

With `readyFanout` or a positive `fanoutCoalesceMs`, an intact binary frame shared by 2–16 subscribers can use one timer for the earliest pending expiry. A joint claim with equal deadlines reuses that timer. Independent claims, partial settlements and different deadlines split it as needed. If no subscriber can retry, a joint timeout stores one failed frame with a separate dead-letter index for each subscriber. Redrive expands only the selected originals. Each original keeps its own delivery time and expiry. `storageStats().timers` counts logical deadlines.

With packing enabled, a batch of one event type can keep its frame layout even if compression saves no bytes. For independent reads, this applies when all raw frames fit within 64 KiB each, including the array header. Larger all-raw batches can store individual bodies to reduce the bytes read by a single claim. Keep a decoder enabled on every reader.

When `publishEvents` mixes immediate and scheduled items of one event type, the SDK packs the modes separately within each shard. Scheduled events are framed in due-time order, whatever their order in the call. Both joint and independent subscribers can use these frames. Large incompressible inputs can use raw frames. Each shard checks both sets of IDs before writing. Across shards a lost reply can still mean partial success. Reconcile by the original event IDs. When only part of a batch is a replay, the SDK packs the new events alone. Up to 32 event types in one call are stored together, each in frames of its own. Calls with more types, about one event per type or large incompressible bodies store a record per event. Unmatched subscriptions can require ordinary group consumption.

#### Partial reads

For packed events, `turnFanout` can confirm the previous receipt and claim one original in one Valkey script. If the prior receipt is stale or belongs to a different lane, schedule mode or subscriber order, the turn claims nothing. A pause or exhausted quota still allows a valid ACK. With several assigned shards, each lane rotates to the next shard after at most seven repeat turns. Immediate and scheduled work rotate independently. The SDK tracks up to 4,096 active rotations and rotates on every turn for additional lanes. A transfer or handoff can require a second request.

For individual and joint reads of fewer than 64 originals, the SDK can reuse a frame by shard, lane, delivery mode, frame UUID and sequence number. Valkey checks the body, due time and quota on each claim. Only the leased payloads reach callers. Each call gets its own writable bytes.

With automatic batching, up to 64 concurrent single calls on the same client, shard, lane, subscription, worker and delivery mode can share one claim. The SDK requests only as many jobs as callers. A combined `turnEvent` can acknowledge a complete, live receipt range in order. Stale, partial or out-of-order ranges use independent turns. Sequential calls never reserve the rest of a frame.

After an empty batch claim, simultaneous reads on the same client for the same shard, lane, subscriber, schedule, limit and worker can share a fresh empty check. Valkey must confirm that the ready index is empty and no timer or history entry is due. A partial expiry sweep or a delivery keeps the other requests independent. Calls carrying receipts always settle separately from this check.

With `autoBatch: false`, simultaneous single claims keep separate commands. Up to 64 commands can share one response body for a frame of up to 64 KiB. If that reply goes missing, callers with a valid receipt can fetch the immutable bytes again. The SDK never repeats an uncertain claim. Handle an unknown outcome as described in [Failure and recovery](#failure-and-recovery).

Per queue, the partial-read cache normally holds up to 16 frames in 1 MiB, including IDs, schedules and indexes. Interleaved scheduled reads can use up to 160 entries and 3 MiB total. The final slot releases its entry. A shared 250 ms timer clears idle data. Active sets above 16 entries may persist for up to eight ticks. In-flight requests can pin data until they finish. `close()` clears the cache. Cache eviction never changes TTL or ACK deadlines.

When a reference is unavailable, the SDK can also reuse a decoded frame after comparing the compressed bytes. This fallback skips raw frames and decoded frames below 4 KiB. It admits new entries while the shared cache holds fewer than eight.

On a wide packet, a partial claim can update just the matching subscription. When another subscription has the same completion bits, it still needs the entire newly confirmed range. Otherwise Valkey checks all subscriptions before releasing any IDs. Expiring or retrying an item can require a full read.

#### Ready lanes

Use `readyFanout: true` in a **new, empty namespace** with automatic packing and the same ordered `fanoutGroups` on every publisher, consumer and maintenance client. This is useful when only a few lanes have work. For a known busy lane, `consumeFanoutBlocks` avoids additional index reads. A client without the option can enqueue work that discovery cannot see. Drain old namespaces through their existing readers.

With automatic batching and `completionGraceMs: 0`, the SDK can send up to 32 compatible writes together on one store or shard. The SDK checks up to eight destinations in the same event-loop turn. Adjacent writes to the same lane and event type share a filter lookup, even when their schedules differ. Each write keeps its own required groups. No extra timer is needed.

Adjacent `publishEvents` calls of up to 32 originals each can share a 64-event frame before compression. They must target one shard, lane, type and TTL with compatible delivery times. Independent readers use a 64 KiB merge limit, joint readers use 1 MiB. With positive completion grace and independent readers, the SDK merges bodies only for calls of up to 15 originals each. Larger pages can still share a write command while keeping their own frame for compact completion history. Each call keeps its own result. The SDK copies inputs at submission and adds no wait. Consumers should use event IDs to correlate results across frames.

Automatic single-event collection and multi-shard bulk collection each use one shared timer per client. Each window keeps its first deadline. Windows already due share a clock reading. The timer checks the clock again before scheduling a later deadline. A full window flushes early. Mixed immediate and scheduled bulk requests can flush in a microtask.

The transport limit is `autoBatch.maxItems` (512 by default) and 1 MiB before compression. A lower `autoBatch.maxBytes` takes precedence. Requests over 256 events go separately unless their IDs are already packed and they fit in half the item budget. Set `autoBatch: false` to submit each request separately.

- **Bulk checks.** Before writing across shards, the SDK groups read-only ID and route checks separately from writes. Each bulk request still waits for its own shards. A rejected group is checked individually to isolate conflicts. Checks cannot reserve IDs across shards. Concurrent writes can still cause a partial commit.
- **Packed writes.** One request can include immediate and scheduled frames with different TTLs. The SDK keeps a separate frame for each lifetime, including messages without expiry. Each frame keeps its lane, event type, filters and due times. The native add-on compares all 16 UUID bytes in the final ID vector for batches of 16 or more. Lua checks smaller vectors and handles the fallback. When Valkey explicitly declines the group before inserting anything, the SDK resubmits each request separately.

A lost or invalid reply fails the affected group without automatic replay. [Reconcile each affected ID](#failure-and-recovery) before retrying. With zero grace, IDs become reusable as soon as all deliveries finish.

```js
const groups = ['indexer', 'preview', 'metadata']
const q = new Queue({ url, namespace, fanoutGroups: groups, readyFanout: true })
const page = await q.consumeReadyFanoutBlocks(256, { worker: 'worker-1' })
if (page.lane !== null) {
  if (page.fallback) {
    await pollSubscriptions(q, page.lane, page.scheduled)
  } else if (page.blocks.length) {
    await deliverAll(groups, page.blocks)
    const expected = page.blocks.reduce((n, block) => n + block.count, 0)
    if (await q.ackFanoutBlocks(page.lane, page.blocks) !== expected)
      throw new Error('Reconcile unsettled deliveries')
  }
}
```

Supply `pollSubscriptions` for ordinary group reads, including subscriptions outside the joint set. Supply an idempotent `deliverAll` and handle partial success with individual receipts. A null lane means this poll found no claim. Back off briefly and try again. A signed bigint lane can be zero. Use the returned `scheduled` flag for ordinary reads.

Each shard keeps at most one hint per lane and delivery mode. Each scan window holds the larger of eight and `maxPages` hints. If a shared group pauses every route in that window, the poll can skip ahead, checking at most 64 hints in total. A partial window, a very wide quota configuration or limited command permissions can shorten the scan.

The worker checks live indexes, deadlines, subscriptions and available credits before claiming. A shared pause blocks every subscriber on that lane. A paused subscription can still require independent reads for its peers. Blocked work can return `fallback` and defer the next probe by up to 5 ms. Once the scan finds due work on a paused lane and checks at least eight paused hints, it moves the remaining paused hints ahead of the checked ones for the next pass. Stale hints can take several polls to clear. Polling frequency and backlog add to that delay. Claims and retries use server time. Polling removes stale hints and the last body release clears the index.

When many lanes become active at once, read several ready lanes on one shard. Set `maxPages` from 1 to 32. A page covers one lane in one mode. The first poll reads up to eight pages by default. `turnReadyFanoutPages` raises that cap to 16 when the previous result has at least eight pages and the new limit exceeds 512 originals. Set `maxPages` to keep a fixed cap. A poll shares one limit of 1–1,000 originals and the usual 64 MiB decoded response budget, with one oversized first frame allowed. The same lane may supply both modes.

A poll can check immediate and scheduled work together in one index read per subscription. It reuses both lists when the requested subscriptions have the same complete set of entries in the same order. A partial or different list triggers additional checks. Future entries keep their deadlines. Both modes share the same quota.

A read can continue past its initial index lookup when small frames leave space. The server checks the same deadlines and quotas. Each poll reads at most 96 frames and issues at most 512 group receipts for those frames. One frame receipt can cover up to 64 originals. Wider polls reduce round trips when many lanes have little work. They can increase script time and hold more deliveries until the slowest handler finishes. Measure claim lag before increasing the default.

```js
const pages = await q.consumeReadyFanoutPages(512, { worker: 'worker-1', maxPages: 4 })
const completed = []
let expected = 0
for (const page of pages) {
  if (page.fallback) {
    await pollSubscriptions(q, page.lane, page.scheduled)
    continue
  }
  await deliverAll(groups, page.blocks)
  completed.push(page)
  for (const block of page.blocks) expected += block.count
}
if (await q.ackReadyFanoutPages(completed) !== expected)
  throw new Error('Reconcile unsettled deliveries')
```

Only combine successful pages from the same poll. Each block is checked independently. An old receipt can fail after another block has succeeded. On partial failure, settle successful destinations by receipt and apply the failed group's retry policy. A lost reply or decoding error can affect every page in a poll. Use consistent payload limits and reconcile by original ID and group before retrying any external effect. Lower `maxPages` to reduce time spent waiting for other handlers.

With `autoBatch`, concurrent `ackFanoutBlocks` and `ackReadyFanoutPages` calls on the same queue and shard can share a command without a timer. Each call gets its own confirmed count. The SDK combines up to 32 pages, 96 blocks, 512 subscriber receipts and 1,000 originals. Larger individual requests stay separate. A stale receipt does not prevent a batch lookup for the other packets. If multiple receipts cover parts of one packet, each subsequent check sees the latest state. A lost reply leaves all included calls uncertain. `turnReadyFanoutPages` and `turnFanoutBlocks` stay separate.

#### Confirm and poll

On a sharded queue, `consumeReadyFanoutBlocks`, `consumeReadyFanoutPages` and `turnReadyFanoutPages` accept `ReadyOptions.readShard` for one poll. For example, `q.consumeReadyFanoutPages(512, { readShard: 2 })` checks only logical shard 2. Choose a zero-based index from `q.assignedShards()`. This narrows the current assignment and leaves normal rotation unchanged. A valid but unassigned shard yields no new work. An invalid index or a direct queue raises `RangeError` before any ACK.

Concurrent polls on one client can share a single empty result on a standalone queue or a fixed shard. They must arrive before the probe starts. Valkey checks the shard configuration, compact route, ready index, timers and history. If work is available, each waiting caller sends its own request with its original worker name and limits. Polls with receipts always settle independently. The SDK adds no timer and keeps no idle result for later polls.

After all handlers succeed, pass intact pages from one poll to the next call. If the previous and next shard match, the SDK can confirm and poll in one request. When the target changes or ownership transfers, it sends the ACK to the original shard first, even if the worker no longer owns it. The next claim still requires an assigned shard.

```js
// completed and expected come from the handler loop above, before its ACK.
const result = await q.turnReadyFanoutPages(completed, 512, { maxPages: 4 })
if (result.acknowledged !== expected) throw new Error('Reconcile the prior poll')
const nextPages = result.pages
```

A short ACK means fewer originals were confirmed than expected. The call claims no new work and returns empty `pages`. Handle fallback pages separately. Confirm the last completed poll with `ackReadyFanoutPages` before stopping. If the call fails after sending, both the confirmation and the next claim can be uncertain. Reconcile against the destination before retrying.

#### Concurrent settings

Use `await q.resumeGroup('customer:alpha', { capacity: 600, windowSeconds: 60 })` to apply a limit and resume in one revision. Each shard opens with its new allowance. Usage in the same window still counts. A new window length can delay claims. The window defaults to one second. Set `capacity: null` for unlimited delivery or omit the options to keep the existing policy.

On a sharded queue, up to 512 concurrent `pauseGroup` or plain `resumeGroup` calls on distinct group keys can share one revision. For example, use `Promise.allSettled(keys.map(key => q.pauseGroup(key)))`. Resumes with a rate change, subscription changes and other independent edits have a separate limit of 32 targets per revision. Check each result. A missing group can fail while valid edits succeed. Repeated targets, dependent stages and large filter or membership lists use separate revisions. One outstanding edit at a time gets no batching benefit. Keep the client open until all calls settle.

When a packed frame expires before its first claim, maintenance drops optional deliveries. Up to 64 messages and 1,024 required deliveries can share one expiry record. Each required subscription keeps its own dead letters. A page reads the shared payload once per frame and returns only the requested entries in failure-time order. IDs stay reserved until all required subscriptions discard their dead letters and any completion grace expires.

Partial expiry and retries retain individual records. Maintenance checks its work budget between packets, so a work unit can cover several deliveries.

#### Process packed originals

The example polls one page. Supply an idempotent `deliver(group, id, payload)` that returns only after the destination confirms success. Use the group and event ID as the destination's idempotency key. Treat payloads as read-only. Poll again for more work and run a separate poll for scheduled events.

```js
const groups = ['indexer', 'preview', 'metadata']
const q = new Queue({ url, namespace, fanoutGroups: groups, completionGraceMs: 60_000 })

async function poll(lane, scheduled = false) {
  const options = { scheduled, worker: 'consumer-1' }
  const { blocks, fallback } = await q.consumeFanoutBlocks(lane, 64, options)
  if (fallback) {
    for (const group of groups) {
      await q.processEvents(lane, group, e => deliver(group, e.eventId, e.payload), options)
    }
    return
  }

  for (const block of blocks) {
    const failed = new Set()
    for (let i = 0; i < block.count; i++) {
      for (const [g, group] of groups.entries()) {
        try {
          await deliver(group, block.eventId(i), block.payload(i))
        } catch {
          failed.add(block.receipt(g, i))
        }
      }
    }
    if (!failed.size) {
      const confirmed = await q.ackFanoutBlocks(lane, [block])
      if (confirmed !== block.count) throw new Error('Reconcile incomplete block ACK')
      continue
    }
    for (const [g, group] of groups.entries()) {
      for (let i = 0; i < block.count; i++) {
        const token = block.receipt(g, i)
        const ok = failed.has(token)
          ? await q.failEvent(lane, group, token, 'Destination failed')
          : await q.ackEvent(lane, group, token)
        if (!ok) throw new Error('Reconcile rejected receipt')
      }
    }
  }
}
```

- `consumeFanoutBlocks` takes a limit of 1–1,000 **originals**. Each block represents one claimed range. `block.ackDueAt` is its earliest group deadline. Size the page so all handlers can finish in time. `scheduledAt(i)` and `expiresAt(i)` return a date or `null`. The SDK validates the decoded frame before returning a block. On a full claim, `payload(i)` creates a view on first access and reuses it. Use `copyPayload(i)` to retain just one body.
- A joint claim charges each subscription once per original and spends one shared unit per matching subscription on each applicable limit. Three subscribers consume three shared units. Independent claims can use remaining credit.
- Pass intact blocks to `ackFanoutBlocks` **only after every handler succeeds**. It returns the number of originals confirmed. Each block is checked separately. A stale, expired, partially settled or mismatched block can return zero while other blocks succeed. An ACK across blocks or shards can partially succeed. On a short count, timeout or lost reply, stop and [reconcile](#failure-and-recovery) before retrying.
- `turnFanoutBlocks(lane, previous, limit, options)` confirms intact blocks from the same lane and claims the next page in one Valkey script, which halves the script calls in a busy loop. It returns `{ acknowledged, blocks, fallback }`. A short ACK claims nothing: `acknowledged` then counts the confirmed originals, so reconcile before you retry. Start with an empty array. To finish, pass the last blocks to `ackFanoutBlocks`. The ACK accepts blocks from either delivery mode, and the claim uses `options.scheduled`.
- For partial success, use `block.receipt(groupIndex, eventIndex)` with the corresponding group's ACK or failure API. Both indexes start at zero. Never submit a whole-block ACK after individual settlement. Use per-group consumers for retries and dead letters. A timeout follows each group's own retry policy.
- `fallback: true` means no new joint claim. Filters, a paused group, insufficient credit, retries or incompatible records can require independent consumption. Keep an ordinary polling path available. Empty blocks with no fallback can mean no work is due yet. Poll later with backoff.
- Keep decoding enabled. `compression: false` is invalid with `fanoutGroups`. If using individual compression or unpacked writes, use ordinary consumers for records that cannot be claimed jointly.

#### One original per turn

`turnFanout` supports packed queues and direct single events. Start with `null`. Pass `event.receipt` on the next turn only when every handler succeeded. Make a final call to confirm the last successful event. A packed turn can confirm and claim in separate commands. Reconcile an ambiguous reply before retrying.

```js
const options = { scheduled: true, worker: 'consumer-1' }
let previous = null
for (;;) {
  const { event, acknowledged, fallback } = await q.turnFanout(lane, previous, options)
  if (previous && !acknowledged) throw new Error('Reconcile the previous delivery')
  if (fallback) {
    // Poll each group separately with processEvents or turnEvent.
    await pollIndependently(q, lane, groups, options)
    break
  }
  if (!event) break
  // The helper settles partial outcomes individually before returning false.
  if (!await handleAll(groups, event)) break
  previous = event.receipt
}
```

- `pollIndependently` and `handleAll` are application helpers. After a partial success, settle each `event.receipts[g]` with `ackEvent` or `failEvent` for `groups[g]`. Check the result and stop using the combined receipt. Always check `acknowledged` before handling `fallback`.
- For the [direct single path](#direct-single-events), set `autoBatch: false, fastSingle: true, completionGraceMs: 0` on publishers and workers. With `fanoutGroups`, `fastSingle` defaults to true. This route stores a shared pending entry and can expand to ordinary records. Reserve memory for up to roughly 12,300 delivery records per conversion.

### Buffered jobs

For a single work queue, use `q.buffered(lane)` or `q.bufferedAt(lane, date)`. Call `channel.enqueue(uuid, buffer)` to publish and `channel.process((id, payload) => …)` to process one range. The date controls new submissions. A scheduled reader can claim any due buffered job on the lane.

These jobs have their own storage and settlement API. They bypass event subscriptions, filters and per-subscription retries. A range can contain both successes and failures. Inspect failures with `legacyDeadLetters(lane)` and resolve them with `discardLegacy(lane, letter.id)`. A matching late ACK can resolve a buffered job timeout while the record remains. An explicit failure is final. Use the event API when several subscriptions need to process the same job independently.

## Bulk delivery

Each batch has a deadline, by default 2 ms after the first event. Later events keep that deadline. An idle publisher can send a lone request at the end of the current synchronous code. A full batch, a byte limit or `flush()` can also trigger an early send. A busy Node.js event loop can delay the timer.

Each queue client uses at most one timer for automatic publishing and one for merging explicit bulk calls. A timer wakes for the oldest pending deadline and can serve several batches during a burst. Full explicit calls skip the timer. Valkey handles scheduled delivery separately.

`publishEvent` batches concurrent single calls by shard. Compatible multi-shard `publishEvents` calls can share frames when lane, type, scheduled minute and TTL match. Each bulk call returns its own count of newly inserted events. The SDK snapshots payloads before returning the promise. For automatic packing, the SDK groups nearby reservations and can separate future work from due work. The grouping affects frame size. Valkey decides when a claim is due.

```js
// Submit a bounded set of batches. Reconcile each rejected call separately.
const outcomes = await Promise.allSettled(batches.map(batch => q.publishEvents(lane, batch, 600_000)))
for (const [index, outcome] of outcomes.entries()) {
  if (outcome.status === 'rejected') await reconcile(batches[index], outcome.reason)
}
```

Use `consumeEventBlocks` for indexed payload access. ACK whole blocks only after every handler succeeds. This example leaves **all** claims unsettled if a handler throws. Use `processEvents` for automatic partial settlement, or pass individual `block.receipt(i)` values to `ackEvents` and `failEvents`.

```js
const blocks = await q.consumeEventBlocks(lane, 'indexer', 960, { scheduled: true })
let done = 0
for (const block of blocks) {
  for (let i = 0; i < block.count; i++) {
    await handle(block.eventId(i), block.type, block.payload(i))
  }
  done += block.count
}
if (done && await q.ackEventBlocks(lane, 'indexer', blocks) !== done) {
  throw new Error('Incomplete ACK')
}
```

| Bound | Behavior |
| --- | --- |
| Ready fanout pages | 1–32 routes per shard per poll, default 8 or 16 on busy turns |
| Event publication, claim or settlement | 1–1,000 events per call, including all events in an ACK of blocks |
| Payload | 16 MiB by default with the codec enabled. Set matching `compression.maxBytes` on readers and writers |
| Shared frame | Up to 64 messages and 16 MiB before compression. A frame stays until the last member finishes |
| Event claims and DLQ pages | 64 MiB payload budget based on decoded sizes. A single oversized item can proceed alone |
| Outstanding publications | 16,384 messages and 64 MiB of input per queue by default, shared across APIs |
| Event type and filters | 1–128 ASCII characters per dotted type, up to 256 filters per subscription |

- The default `compression: 'pack'` uses Zstandard. Use `true` for individual compression, `'decode'` for raw writes with decoding enabled, or `false` for raw-only deployments. Use `block.copyPayload(i)` to retain one payload without holding its entire frame.
- Automatic and bulk sends share a pool of idle frame buffers. After several appends, busy publishers estimate frame size from the payloads already received. Later bursts can reuse buffers from completed sends. Each queue retains at most a quarter of the input byte budget or 16 MiB, whichever is smaller. Above 2 MiB the pool checks for unused buffers every second. These limits cover idle storage only. Allow additional memory for active frames, metadata and transport buffers.
- As a private frame grows, it can return its previous storage to the pool immediately. The SDK uses recent sizes to limit growth. Speculative growth stops above 32 active automatic requests. Failed and unconfirmed writes never return their storage to the pool.
- With joint delivery, the adaptive publisher sizes the next request separately for immediate, due and future events on each shard. Sparse traffic leaves room for the next 64-event frame, subject to the configured limits. This never extends the collection timer or changes a due time.
- Try `compression: { mode: 'pack', favorSpeed: true }` when compression limits throughput. It requires level 1 and Zstandard target-length support. Check `PayloadCodec.supportsFavorSpeed` before enabling it. Compare CPU time, bytes transferred and completion latency on representative traffic. The default favors smaller frames. Both modes use the same decoder and deduplication rules.
- Automatic publishing caches up to 512 validated bigint lane IDs and 128 event types per queue. The SDK uses the TTL and packed event type to find a batch, then checks the full route before merging. Hash collisions cannot join different routes.
- Automatic batches start at 64. With packing, multiple shards and `fanoutGroups`, immediate calls can grow to 512 per request under load. Scheduled calls collect up to 64 events by default. The SDK can send several sealed batches together. Each compressed frame still holds at most 64 originals. A frame shares one event type, TTL and list of required groups. Single calls that find no match keep their own record but share requests of up to `maxItems` events per lane and shard. Set `maxItems: 64` to cap both paths at 64. Awaiting each call separately prevents merging. Set `autoBatch: false` for immediate submission.
- By default, an idle adaptive publisher without `fanoutGroups` sends a lone call as soon as the current synchronous code finishes. Calls made together can still share a batch. The same timing applies to a lone multi-shard batch without `fanoutGroups` and to a lone `buffered().enqueue()` call. This reduces latency for sequential producers. Set `maxWaitMs` explicitly to give calls arriving later more time to join a batch, at the cost of a longer wait for a lone call.
- For larger bursts, try `autoBatch: { adaptive: true, maxItems: 512, maxWaitMs: 10 }`. Larger windows add latency and memory use. Multi-shard bulk merging defaults to a ceiling of 512 events and a 1 MiB target per shard. Incompatible or oversized requests can take the direct path.
- Tune `maxPending` and `maxPendingBytes` to bound queued and in-flight sends. Lower limits in `autoBatch` also apply queue-wide. Keep a bounded producer window and handle every returned promise.

### When publishers outpace consumers

Consumer quotas limit claims. SDK pending limits bound local calls only. Accepted jobs can keep accumulating on the server. Monitor each shard's available memory, oldest outstanding event, and ready and dead delivery counts. Each matching subscription adds one delivery. A slow required subscription can keep the shared body after expiry.

Throttle publishers at a high watermark and resume below a lower one. Leave room for retries and maintenance. Measure bytes per retained original with representative data, including poorly compressible bodies. If publication fails midway across shards, reconcile by original UUID before retrying.

## Protected delivery

A queue receipt identifies one attempt. External delivery needs a stable key across attempts. Create one handler for each namespace, lane, subscription and destination. Use one event UUID per business action. Changing that scope or reusing an ID changes the meaning of deduplication.

If the destination supports idempotency, have it record the key atomically with the effect. A retry must return success for an already completed effect. The service must retain the key for the entire replay window.

```ts
import { createDeliveryHandler } from 'tammar'

const route = { namespace: 'jobs', lane: 42n, group: 'indexer', destination: 'search-index' }
const deliver = createDeliveryHandler({ ...route, mode: 'idempotency-key' }, async (event, key) => {
  await indexService.update(event.payload, { idempotencyKey: key })
})
await queue.processEvents(route.lane, route.group, deliver)
```

For a destination without key support, use a shared durable reservation. Set the subscription to `required: true` and `maxRetries: 0`. Disable automatic transport retries. Resolve the callback only after confirmed success. Record the key alongside the service's request ID.

```ts
import { createDeliveryHandler, createValkeyDeliveryFence } from 'tammar'

const fence = createValkeyDeliveryFence(durableClient, {
  namespace: route.namespace,
  retentionMs: 86_400_000,
})
const guarded = createDeliveryHandler({ ...route, mode: 'fenced', fence }, async (event, key) => {
  await indexService.updateOnce(event.payload, { reference: key })
})
await queue.processEvents(route.lane, route.group, guarded)
```

Your application supplies `queue`, `indexService` and `durableClient`. The second example assumes all retries and manual replays finish within 24 hours. Omitting `retentionMs` retains completed keys indefinitely. Set an explicit bound when there is a guaranteed replay cutoff. Pending records never expire. Monitor their count and reconcile them.

The adapter uses two conditional [Valkey SET operations](https://valkey.io/commands/set/) per successful first call. It needs protected, durable keys. Use a trusted Valkey 9+ writer with persistence and no eviction, or implement `DeliveryFence` on a durable atomic store. The caller owns the client's lifecycle. Queue connection checks do not cover this separate client.

* A completed reservation skips the external call. The handler can acknowledge the new attempt.
* A pending reservation blocks the external call. Inspect the `DeliveryUncertainError.key` in the handler error chain. After independent confirmation of delivery, call `fence.complete(key)` and redrive the dead letter. If delivery is still uncertain, leave it pending.
* If the service confirms the operation never ran, first stop the original worker and rule out any outstanding request. Clear only that pending reservation using an atomic value check, then redrive. A crash between reservation and the external call can delay delivery until this check.

Existing callbacks keep their behavior. Both protections require the worker to use the handler, including on manual replay. Block consumers must await all matching handlers before acknowledging a block.

## Durable standalone Valkey

Compose mounts `queue-data`, enables `appendfsync always` and disables eviction. Synchronous storage adds latency. Use concurrent independent operations or automatic batching to share disk flushes. A volume is vulnerable to device loss. Keep backups, monitor disk capacity, and leave memory for AOF rewrites. See [Valkey persistence](https://valkey.io/topics/persistence/).

Set `requireAof: true` on standalone clients to validate AOF health, synchronous flushing during rewrites and no eviction before each new connection is used. This requires `CONFIG GET` and `INFO persistence` on the writer. Keep the configuration stable while connected. The check cannot verify volume attachment, later configuration changes on the same socket or disk survival. It is off by default for independently managed endpoints. Do not enable it for cluster or ElastiCache clients.

Before replacing a running ephemeral deployment, drain outstanding messages or migrate them from a consistent backup. Recreating a container cannot recover the old temporary filesystem.

## Failure and recovery

A sharded client checks the layout and configuration revisions at startup. If the server explicitly refuses a request during a configuration change, concurrent calls on that client share one recovery attempt. The client checks its assignment and retries against the shard gate after each attempt. Repeated edits may extend the wait. This retry rule only covers an explicit refusal before execution.

| Signal | Action |
| --- | --- |
| `QueueCapacityError` | The request was rejected before dispatch. Let in-flight calls settle before retrying. |
| `OOM` reply | Valkey is over `maxmemory` and applied nothing from that request. Publishing stays refused, while claims, settlements, edits and cleanup continue. Drain the queue or add memory, then retry. |
| Conflicting ID | Check UUID, lane, event type, payload and schedule. A conflict rejects only its own `publishEvent` or `publishEvents` call. Other calls in the same automatic batch are sent again without it. |
| `UnknownOutcomeError`, disconnect or partial shard failure | Some writes may have committed. Reconcile affected IDs and receipts before retrying. A lost claim can remain in flight until its ACK deadline. |
| Incomplete joint ACK | Reconcile each original and destination. Other blocks may have succeeded. Never replay a handler based on the count alone. |
| `processEvents` handler or settlement error | Inspect `AggregateError.errors`. Successful handlers may already be acknowledged. Check downstream effects and DLQ state before replay. |
| Lua runtime error or data loss | Pause traffic. Lua errors can leave earlier writes in place. Restore consistent data and reconcile against the source of record. The queue accepts new work without a restart, as described below. |

`commandTimeoutMs` defaults to 10 seconds per command. A multi-shard operation can span several commands. The SDK reloads missing scripts. It does not automatically replay an unconfirmed write.

**Failover.** A client reconnects before its next command. It also leaves a server that refuses writes because it became a replica, and connects again through the endpoint. The failed call still returns its error.

**Shard loss.** When a shard loses its keys, the next call that needs it copies the groups, quotas, pauses and subscriptions from a surviving shard. The jobs and duplicate records on that shard are gone unless [persistence](#saving-waiting-jobs-to-s3) saved them. For the rest of the current quota window the restored shard can only borrow allowance from the others, so a limit is never granted twice. If every shard is lost, the queue starts empty without a restart. Each client recreates the consumer groups that it created itself, with their latest filters, rate and pause, and then repeats the refused call. So call `createConsumerGroup` at startup in every publisher and worker. Repeating the call with the same settings is safe. Calls of other clients fail until a group exists, and `requiredGroups` stops a publisher from skipping a group that is still missing. Shared groups, quotas and lane bindings are not recreated. A deleted group stays deleted. If the primary shard is lost while only some shards have applied an edit, calls keep failing until you restore a consistent snapshot. Every SDK repairs shards this way.

Publication checks the target index types and relevant counters before inserting a body or duplicate marker. A preflight rejection leaves the new event unpublished. Repair the affected key from trusted state before resubmitting the same event. Existing orphaned data needs separate reconciliation. Independent shards can still commit separately.

**Duplicate protection.** Reuse the original UUID, lane, type, payload and schedule on retry. An identical live or retained event returns `false`. A retry never extends TTL. The ID stays reserved until every group has finished, including DLQ resolution, and for 1 minute after final settlement by default. Set `completionGraceMs` to cover a longer producer retry window. Explicit zero grace allows UUID reuse immediately after completion. Use the namespace, destination and event ID as an external idempotency key so repeated requests have one effect. See [reliability and recovery](reliability.md).

## Saving waiting jobs to S3

Persistence is off by default. Set `persistence` to save ready jobs that have waited at least `ageMs`. Jobs finished sooner are never written. When a shard loses its data, the next worker restores the saved jobs under their original IDs and recreates their subscriptions. The Go, Python and Rust distributed clients support the same option, and every SDK can restore objects saved by another. See the [SDK guides](../sdk/README.md).

```js
import { S3Client } from '@aws-sdk/client-s3'
import { Queue, S3PersistenceStore } from 'tammar'

const queue = new Queue({
  url: process.env.VALKEY_URL,
  persistence: {
    store: new S3PersistenceStore({ client: new S3Client({}), bucket: 'queue-state', prefix: 'production/persist/' }),
    ageMs: 60_000,
  },
})
```

| Option | Default | Effect |
| --- | --- | --- |
| `ageMs` | 1 minute | Age at which a ready job is saved. A shorter age protects more jobs and writes more. |
| `intervalMs` | 5 seconds | Scan interval. A scan that finds newly aged jobs writes one object per shard, plus one for each further 8 MiB. |
| `sweepMs` | 30 seconds | Minimum interval of the full check. It saves jobs that returned with old timestamps and deletes objects whose jobs all finished. |
| `secret` | none | Signs objects with HMAC-SHA256. Recovery then skips and reports objects without a valid signature. At least 32 random bytes. |

- **S3 cost.** A queue without old jobs writes nothing. While a backlog keeps aging, each shard writes at most one object per interval, which is up to 17,280 PUT requests per shard per day at the default. Raise `intervalMs` for fewer requests and a later save. Objects are deleted once their jobs finish. A worker lists the prefix only after it takes over a shard, after a failed write, or when the shard's marker is missing. It reads objects only during recovery, each once, or up to three times when the objects to restore exceed 16 MiB. Use S3 Standard, because infrequent-access and archive classes bill minimum storage durations.
- **Valkey cost.** Each scan reads only the subscriptions whose next job has turned old. Once per `ageMs` it also visits every subscription with waiting jobs. A packed frame is saved as its raw IDs and one shared body. The worker fetches each body once per object.
- **Loss window.** A ready job is saved about `ageMs` to `ageMs + intervalMs` after it became ready. A scheduled job becomes ready when it is due. A claimed job is not saved. If its lease expires, it returns as ready and the next sweep saves it.
- **Workers.** Enable persistence with the same settings on every worker that can be assigned a shard. Any client with `persistence` can hold a shard's lease, and the holder also restores the shard. Leave the option out of clients that only publish to keep that work away from them. Saving stops while no client with the option is running. A new holder starts a new epoch and deletes the previous holder's objects after it has saved every old job itself. `maintainPersistence({ sweep: true })` runs one full pass immediately. Failures go to `onIdleError`.
- **Signed objects.** Without a `secret`, anyone who can write to the prefix can add jobs and subscriptions that a recovery restores. Take the secret from a secret store and use a different one per environment. To enable it, first upgrade every worker, because versions up to 1.9.0 skip signed objects. Then give all workers the same secret. A worker without one still reads signed objects, but does not verify them. Objects saved before that, or with another secret, are skipped by workers that have the secret. They are replaced once a worker with the secret takes over the shard and saves its old jobs again. A shard lost before then does not get those jobs back. The same applies when you change the secret.
- **Shared frames.** Subscribers with identical unread ID lists can share a list in the saved object. During recovery the JavaScript S3 store can fetch up to four objects together when the listing confirms that each is at most 2 MiB. This trades some temporary buffer space for fewer waits.
- **Cleanup.** The built-in S3 persistence stores group up to 1,000 keys per [DeleteObjects request](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html). Each store checks for individual failures even on HTTP 200. A later sweep retries unfinished work. Single keys, keys that cannot be represented in XML, and endpoints returning HTTP 405 or 501 use individual deletes. Archive expiry still checks each receipt separately. The JavaScript client closes plain HTTP loopback connections after a multi-object delete unless a connection header is already set.
- **Recovery.** A worker restores a shard when its marker is missing and saved objects exist. Progress for each object is kept in Valkey, so a restarted recovery does not restore an item twice. A worker first reads every object to find the copies of each job, and a recovery stopped during that part starts it again. If the shard loses its data again during a recovery, the next scan starts the recovery over. Saved objects are deleted only after the shard is confirmed to hold everything that was restored and a new epoch has saved it again. In Node.js and Bun, recovery holds about 30 bytes per separately saved job and almost nothing per packed job. Recreated subscriptions keep their filters, retry settings, ACK timeouts and rate settings. Groups, quotas and pauses only come back from a surviving shard. A damaged object is reported and skipped. A packed frame comes back as a packet, so restored jobs take about the Valkey memory they used before the loss. Subscriptions that had read a frame to different points share a packet from each point. A frame that cannot come back as a packet, for example because one of its IDs was published again, comes back as separate jobs.
- **Limits.** Restored jobs start at attempt zero, and their order within a subscription can change. A job finished after its last save and before the loss can run again. A packed frame is saved from its first unread item, so items finished out of order can also repeat. During a rolling upgrade from 1.8 or earlier, a job whose subscriptions were saved in different objects can also repeat when a newer worker continues a recovery that an older one started and `completionGraceMs` has passed since the job finished. Keep handlers idempotent. With `completionGraceMs: 0`, a single job on the compact route is saved only after maintenance moves it to the ready index.
- **Prefix.** Use one prefix per namespace and environment, and keep the shard count. Items whose ID moved to another shard are restored without progress tracking. Stale objects come back if a shard loses its marker, so delete the prefix before clearing a namespace on purpose. Grant `s3:PutObject`, `s3:GetObject`, `s3:DeleteObject` and `s3:ListBucket` on the prefix, to workers only. The built-in S3 stores refuse objects over 1 GiB.

## Retention policies

A paused group and its dead-letter queue (DLQ) have independent policies. Use `setRetention(target, policy)` to replace one policy and `getRetention(target)` to read it. The default is `keep`. It clears that target's action. Message TTLs, claim deadlines and policies on other targets still apply.

| Target | Records affected | Delay starts |
| --- | --- | --- |
| `{ kind: 'group', key }` | Waiting deliveries on currently attached lanes, including scheduled and buffered jobs | Group pause |
| `{ kind: 'consumer', lane, group }` | Waiting deliveries for that subscription | Subscription pause |
| `{ kind: 'dlq', lane, group }` | Unresolved dead letters for one subscription | Each failure or timeout |
| `{ kind: 'dlq', lane }` | Buffered job dead letters on one lane | Each failure or timeout |

```js
await q.setRetention({ kind: 'group', key: 'customer:alpha' }, { action: 'keep' })
await q.setRetention({ kind: 'consumer', lane: 42, group: 'metadata' },
  { action: 'archive', afterMs: 3_600_000, retentionHours: 72 })
await q.setRetention({ kind: 'dlq', lane: 42, group: 'preview' },
  { action: 'discard', afterMs: 86_400_000 })
```

- `afterMs` defaults to one hour. The delay sets the earliest time maintenance may act. A new message in an already eligible paused group can be selected immediately. In-flight work stays with its worker. Resuming protects the remaining backlog. Completed actions are final.
- `discard` resolves the targeted deliveries without a backup. `archive` requires a [durable sink](archive.md). An overlapping paused archive policy takes precedence over discard even during its delay. For equal actions the paused subscription takes priority, then the first group key in UTF-8 byte order. Clearing one policy leaves other targets intact.
- A dead letter references the same stored payload as its siblings. Finishing a delivery releases its reference. A packed frame is freed after all its records and subscriptions settle. Completion history can remain without a payload. Buffered job pre-claim TTL expiry removes the payload directly. Its optional diagnostic entry lasts only for the configured grace period and can contain metadata alone.
- The client that calls `setRetention` runs periodic policy checks while it stays open. For persistent operation set `retention: {}` on assigned workers, or `retention: { sink }` for archives. With the timer disabled, call `await q.maintainRetention(8)`. It returns page visits, archived and discarded delivery counts, and expired object counts. No worker means no automatic retention processing. Report `onIdleError` failures.
- The default sweep archives up to eight pages. Discard policies do not use up that limit on the timer, so every due policy gets a page in each sweep. `maintainRetention(maxPages)` counts both. Set `pagesPerTick` (1–1,024), `pageSize` (1–512 per source, default 512 with S3 bundling and 128 otherwise), and `pageBytes` (1 byte to 32 MiB, default 4 MiB) in `retention`. A larger frame can travel alone. Size the archive sink for the largest decoded frame, headers and temporary compressed files. The worker reserves a policy on one shard for up to 120 seconds and allows 90 seconds for a write. Lease maintenance continues during I/O.
- Before removal the worker rechecks the reservation, pause generation, membership, policy, record identities and contents. A concurrent resume, redrive or policy change can invalidate a staged upload. The S3 sink verifies and removes abandoned objects after a grace period. Use a dedicated prefix, versioning and a lifecycle rule as a fallback. A failed expiry delete is deferred for one minute. Use one sink configuration per namespace until all earlier expiry receipts are resolved.

## Rate limits and storage

- Use [fair consumption](fairness.md) to let customers take turns within one queue, weighted by the size of each event.

- Up to 128 concurrent `groupInfo` calls share one lookup per shard. Each batch reads repeated keys once. The primary returns each policy and peers return usage counts. If revisions differ, the SDK retries the whole read once and reports an error if they still differ. Unknown groups return `null`. Live counts can span different instants. Claims enforce the limits.
- Attach `customer:ID`, `channel:ID` and `campaign:ID` groups to share fixed-window quotas across lanes and workers. Every claimed delivery, including a retry, consumes its [`cost`](fairness.md), 1 by default, from each applicable group. Use `setGroupRate` for shared limits and `setConsumerRate` for one subscription. Changing the window length can delay claims. Check `(await q.groupInfo(key))?.holdUntil` for the earliest admission time.
- Within one claim, the queue can decode identical starting balances once. It tracks charges separately for each key and reuses a result only for equal charges. Every affected counter is still updated. A pause or a change in balance takes effect on the next claim.
- `PAUSED` blocks claims. `DRAINING` blocks publication. `STOPPED` blocks both. `CANCELLED` is permanent. After one hour, paused lanes become eligible for hibernation. Hibernation changes the marker and group counters. Payloads stay in Valkey unless a separate [retention policy](#retention-policies) or TTL resolves them. Pausing a consumer subscription alone does not trigger lane hibernation. Disable it with `setGroupHibernation(key, null)`. Deadlines continue during pauses.
- `groupHibernation(key)` reads all shards in parallel. It returns the snapshot with the most pending lanes. Lane counts reflect that shard. If the snapshots disagree on the state, delay or lane count, retry the status check. `maintainGroups()` reports one maintenance page.
- SDK maintenance waits 500 ms between runs by default. On a sharded queue, a shard with nothing due is checked less often, up to every 8 seconds, and again when its next known lease or group deadline arrives. Retention checks slow down the same way until they find work or the client sets a policy. A lease shorter than 8 seconds on a shard that nobody polls can be requeued that much late. Each pass handles up to 16 due groups and 256 lane memberships per assigned shard. After visiting 1,024 policy links, it finishes the current lane and yields. A separate event sweep can process up to eight pages per shard. Explicit `maintainConsumerEvents(limit)` polls all shards and skips drained shards on later pages. The limit is approximate across parallel shards and whole packets. Set `maintenanceIntervalMs: 0` to disable the timer. If all clients stop, cleanup can wait until they return. Monitor `storageStats()` for bodies, timers, history and dead letters.
- Node.js and Bun check consumer, group and legacy deadlines together at the start of each background pass. An idle shard uses one request per check. Work that is due needs a follow-up sweep. If the check fails or a shard revision is pending, all three sweeps run independently.
- Deletion checks shared ACK timers, including those owned by a sibling subscription. Delete drained subscriptions with `deleteConsumerGroup(lane, name)`. Detach every lane before calling `deleteGroup(key)` or `deleteQuota(key)`. Charged windows must end first. If a shard cannot verify drainage within its scan budget, retry after clearing outstanding deliveries and timers.
- Cluster mode defaults to `persistentHistory: true`. Maintenance then expires completed IDs without key TTLs. Use the same setting on every client. With standalone `noeviction` nodes, idle history keys expire automatically by default.

## Sharding and ElastiCache Serverless

Choose 1–256 logical shards per namespace. By default, each shard targets the midpoint of an equal range of the 16,384 Valkey hash slots. Physical placement can change during rebalancing. A single `url` keeps the namespace on one slot. For independent servers, pass distinct ordered URLs in `shards`.

For a **new** sharded namespace, set `namespaceSlots: true` on every client to rotate these slots by namespace. The SDK also spreads leftover permits by policy so small limits need not all start on shard zero. The sum of permits and the UUID-to-shard rule stay the same. Inspect placement with `shardSlots(count, namespace)`. For default placement use `shardSlots(count)`. Clients with conflicting placement settings fail at initialization. Slot collisions are possible, and this option does not measure or throttle ECPUs.

For Serverless, supply the **primary** TLS URL on database 0, port 6379, through `VALKEY_URL`. See the [ElastiCache deployment guide](elasticache.md) for prerequisites and operational checks. The helper enables cluster mode and persistent history. The example uses 32 logical shards.

```js
import { Queue, elasticacheServerless, shardIndex, shardSlots } from './dist/index.js'

const endpoint = process.env.VALKEY_URL
if (!endpoint) throw new Error('Set VALKEY_URL')
const placement = elasticacheServerless(endpoint, 32)
const q = new Queue({ ...placement, namespace: 'jobs' })
try {
  await q.warmup()
  const ids = q.newEventIds(512)
  console.log(shardIndex(ids[0], 32), shardSlots(32))
} finally {
  await q.close()
}
```

- Reuse a queue for the process lifetime. `warmup()` connects and preloads Lua scripts. Sharded publishers default to `pipelineDepth: 'auto'`, adjusting between 2 and 64 outstanding writes per producer connection. Fixed depth accepts 1–64. `pipelineConnections` accepts 1–32 and defaults to one.
- The last 32 bits of a UUID select its shard by modulo. Keep existing IDs unchanged. `newEventIds(n)` creates IDs on one shard and rotates the destination on each call. Use `generateShardId(index, count)` for manual placement. Persist IDs before publication.
- A claim reads one shard and may return fewer rows to preserve a compressed frame or stay within the page budget. There is no global ordering guarantee. Any worker can settle a receipt.
- Each quota window starts with a split of the global allowance. Busy shards borrow unused credits from other shards. `quotaBatchSize` defaults to 32,768 per dimension per transfer and accepts 1–65,536. A positive group transfer size overrides it. Larger transfers reduce repeat requests under skew. Set 1,024 for the previous ceiling when demand shifts frequently. A borrowing shard inspects up to 16 due frames to estimate demand. For an exhausted limit shared by at least eight lanes, the first multi-event request can also use recent spending to size the transfer. The amount stays within available credits and the configured transfer limit. Transfers debit the donor first and record a ticket for replay. A competing reader can recheck its shard once after waiting for another transfer. It can help complete a stalled transfer. Policy changes can briefly block all shards. Keep server clocks synchronized.
- Concurrent independent readers on one shard can wait for a peer to refill its allowance. Local readers wake on completion or after a 16 ms timer. Other workers can wait 2 ms before checking again. These timers do not set a latency bound. Only a claim in Valkey spends credits. A retry skips an ACK that the previous claim already accepted.
- A joint claim must pay for every matching subscriber. If a rate change or a full donor scan proves that fewer credits remain, the worker skips further transfers for that claim size. Independent readers can spend the remainder. The bound expires with the window and is recalculated on rate changes.
- Claims and charges run together on one shard. Mixed batches check destinations first and then write concurrently. A failure or concurrent conflict can still leave partial results. Exact quotas and duplicate protection depend on retained writes. Failover can roll back claims or transfers.
- Restrict access to trusted clients. Duplicate checks may read a shared frame containing other payloads. Separate namespaces have independent quotas and histories. Monitor free memory and use `noeviction` on dedicated nodes.

## Automatic workers and shutdown

Give replicas polling the same lanes, subscriptions and delivery modes the same `workerGroup`. Use separate pool names for immediate and scheduled services. Assignment controls where workers poll. Subscription names control who receives each event.

For the Serverless example above, start a consumer after creating the `indexer` subscription. Supply your own asynchronous `handle` function.

```js
const consumer = new Queue({ ...placement, namespace: 'jobs', workerGroup: 'file-workers' })
const stop = new AbortController()
process.once('SIGTERM', () => stop.abort())
try {
  await consumer.warmup()
  await consumer.runEventWorkers(42n, 'indexer', handle, {
    signal: stop.signal, scheduled: true, min: 1, max: 8, limit: 512, concurrency: 4
  })
} finally {
  await consumer.close()
}
```

- Set `workerGroup` on consumers for automatic assignment, or use `readShard` to pin a consumer. Omit both to poll all shards in rotation. These two queue settings are mutually exclusive. A [per-poll shard](#confirm-and-poll) can narrow either assignment. `assignedShards()` reads the local assignment. `refreshAssignment()` renews it immediately.
- Workers renew every third of `workerLeaseMs` (default 6 seconds). After a crash, allow the lease and a refresh interval for reassignment. If a worker loses its assignment while waiting to send a turn, it can still confirm the previous work on that shard. New claims require a current assignment. Requests already sent can complete, and in-flight messages retain their ACK deadlines. Automatic maintenance covers assigned shards. Explicit maintenance and statistics cover the namespace.
- Empty polls wait `idleMs` (default 25 ms), doubling up to `maxIdleMs` (default 1 second) until a poll finds work. The first event after a quiet period can wait up to `maxIdleMs`. Set both equal for a fixed interval. An unpinned poll that finds its first shard empty asks the other shards together, so 32 empty shards take 6 round trips and 32 scripts.
- `min` and `max` bound concurrent polls per process within 1–16. `concurrency` limits handlers per batch. The example can run up to 32 handlers. `maxInFlight` bounds the deliveries that the whole pool holds at once, counting events and not their cost.
- The pool keeps running after handler, settlement and connection errors. It reports each one to `onError`, or to the queue's `onIdleError` without it, and waits as after an empty poll if the claim itself failed. Throw from `onError` to stop the pool. Invalid arguments also stop it.
- Abort to stop new polls. Await the pool, pending publisher promises and any manual claims or ACKs. `flush()` waits for submitted publications and leaves the queue open. `close()` stops workers, drains tracked work and disconnects. An archive sweep stops at its current page and signals its sink to abort. The next worker continues from there. Call it **outside** handlers, `readLoad` and `onSample` callbacks. Awaiting it inside a callback can deadlock.
