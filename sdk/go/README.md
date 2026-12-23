# Tammar for Go

Go 1.25+ · Valkey 9+

From a Go application next to a local Tammar checkout, run the following commands. Adjust the path to the checkout as needed.

```sh
go mod edit -replace github.com/junyeongCHOI/tammar/sdk=../tammar/sdk
go get github.com/junyeongCHOI/tammar/sdk/go
```

## Direct client

`Open` uses a pure Go connection to one hash slot.

```go
package main

import (
    "context"
    "fmt"
    "log"
    "time"

    "github.com/google/uuid"
    "github.com/junyeongCHOI/tammar/sdk/go"
)

func main() {
    q, err := tammar.Open(tammar.Options{
        URL: "redis://127.0.0.1:6379", Namespace: "jobs",
    })
    if err != nil { log.Fatal(err) }
    defer q.Close()

    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    _, err = q.CreateConsumerGroup(ctx, 1, "work", tammar.ConsumerOptions{})
    if err != nil { log.Print(err); return }

    job := tammar.Event{ID: uuid.NewString(), Type: "task", Payload: []byte("hello")}
    if _, err = q.PublishEvents(ctx, 1, []tammar.Event{job}, 0); err != nil {
        log.Print(err)
        return
    }
    rows, err := q.ConsumeEvents(ctx, 1, "work", 64, tammar.ReadOptions{})
    if err != nil { log.Print(err); return }
    receipts := make([]string, len(rows))
    for i, row := range rows {
        fmt.Println(row.ID, string(row.Payload))
        receipts[i] = row.Receipt
    }
    if len(rows) > 0 {
        n, err := q.AckEvents(ctx, 1, "work", receipts)
        if err != nil || n != len(rows) { log.Printf("ack %d/%d, %v", n, len(rows), err) }
    }
}
```

- Share a client across goroutines. Use `rediss://` for verified TLS. Set `Cluster: true` for a cluster or ElastiCache Serverless on port 6379. Each namespace uses one hash slot and the shared Tammar Lua script.
- Publish 1–1,000 events per call. Events of each type pack up to 64 bodies together, including the new events of a partial retry. Zstd runs from 512 bytes when it saves at least 32 bytes. Payload limits are 16 MiB per event and 64 MiB per publish.
- `PublishStream` drains a channel in batches of up to 512 events by default, waiting up to 1 ms from the first item. Transfer ownership of payloads to the channel. Close it to flush. Keep a replayable source for failures.
- Set `ScheduledAt` and read with `ReadOptions{Scheduled: true}` for due jobs. TTL is in milliseconds from eligibility. Zero disables TTL.
- Configure each subscription with `ConsumerOptions`. Use `TurnEventBlocks` with a completed page to combine ACK and claim. `FailEvents` takes receipts. `RedriveEvents` and `DiscardEvents` take event IDs from `DeadLetters`. Pass the last letter of a page to `DeadLetters` again to read the next one.
- Set `Event.Fair` and read with `ReadOptions{Fair: true}` to let customers [take turns](../../docs/fairness.md). Rate limits count `Fair.Cost`, also without a key.
- Preserve IDs across retries. Completed IDs remain protected for 60 seconds by default. On `ErrUnknownOutcome`, reconcile before repeating writes. Make external effects idempotent. An `OOM` error means that Valkey is over `maxmemory` and wrote nothing. Claims and settlements continue.
- Run `MaintainConsumerEvents` periodically for idle queues and persistent history. Inspect counts with `StorageStats`.

## Require subscribers before publishing

Create a group for each service that needs its own copy. A worker can start later. Both clients can reject a publication when a required group is missing on the lane or its filters exclude the event type.

```go
requiredGroups := []string{"payment", "analytics"}
if _, err := q.PublishEventWithRequiredGroups(ctx, 1, order, 0, requiredGroups); err != nil {
    return err
}
if _, err := q.PublishEventsWithRequiredGroups(ctx, 1, moreOrders, 0, requiredGroups); err != nil {
    return err
}
```

Here `order` is a `tammar.Event` and `moreOrders` is a `[]tammar.Event`. Every required group must match every event in a batch. Other matching groups also receive the events. An empty list skips the check. `ConsumerOptions.Required` controls how expired deliveries are retained.

- With `OpenDistributed`, concurrent checked singles share requests like other singles. `PublishStreamWithRequiredGroups` accepts the same list after `BatchOptions` and checks each batch independently.
- Valkey checks subscriptions in the same operation as the write. Distributed batches validate all affected shards before writing and check again on each shard. A change or connection failure during the writes can leave a partial result. Retry with the same IDs. Replays do not add recipients to an existing event.
- With `DistributedClient.Invoke`, pass `"requiredGroups": []string{"payment"}` in an event object for an event-specific check, or supply `tammar.Object{"ttlMs": 60000, "requiredGroups": requiredGroups}` in place of the numeric TTL. Both checks apply when combined.

## Distributed client

`OpenDistributed` runs entirely in Go. It reuses one Valkey client per unique endpoint. Shard layout, leases, rate limits, packed messages and archive pages are shared across SDKs. The module embeds all Lua scripts and builds with `CGO_ENABLED=0`.

```go
q, err := tammar.OpenDistributed(ctx, tammar.DistributedOptions{
    Shards: []string{urlA, urlB},
    Namespace: "jobs-v2",
    WorkerGroup: "workers",
})
if err != nil { return err }
defer q.Close()

_, err = q.CreateConsumerGroup(ctx, 1, "work", tammar.ConsumerOptions{})
if err != nil { return err }
return q.RunEventWorkers(ctx, 1, "work", handler, tammar.WorkerOptions{
    ProcessOptions: tammar.ProcessOptions{Limit: 512, Concurrency: 4},
    Adaptive: tammar.Object{"min": 1, "max": 4},
})
```

- Keep the same ordered endpoints and `NamespaceSlots` on every client. For cluster mode repeat the TLS writer URL and set `Cluster: true`. Use a new namespace when changing layouts.
- When a shard loses its keys, the next call that needs it copies the groups, quotas, pauses and subscriptions from a surviving shard and then runs. Its jobs are gone unless `Persistence` saved them. If every shard is lost, the queue starts empty and each client recreates the consumer groups that it created itself. Create groups at startup in every publisher and worker. See [shard loss](../../docs/guide.md) for the limits.
- `RunEventWorkers` keeps polling after handler, settlement and connection errors and reports them to `OnError`, or to `OnIdleError` without it. Return an error from `OnError` to stop. `MaxInFlight` bounds the deliveries that the pool holds.
- Empty polls wait `Idle` (default 25 ms), doubling up to `MaxIdle` (default 1 second) until a poll finds work. A poll that finds its first shard empty asks the other shards together, so 32 empty shards take 6 round trips.
- Check `AssignedShards` or await `RefreshAssignment`. A handler receives `(context.Context, tammar.Delivery)` and returns an error on failure. Cancel the worker context before closing the queue.
- Use `PublishEvents`, `ConsumeEvents` and `AckEvents` for binary batches. Copy a payload with `bytes.Clone` if keeping it beyond the batch. Settle returned blocks or call `Release` on unused handles.
- Pass additional queue settings in `Extra`. For [S3 archival](../../docs/archive.md), use the AWS SDK for Go default credential chain and set `S3: &tammar.S3Options{Bucket: bucket, Region: region}`. Configure `SetRetention(ctx, tammar.Object{"kind":"dlq", "lane":1, "group":"work"}, tammar.RetentionPolicy{Action:"archive"})`. The default delay is one hour.
- For protected external calls, use `DeliveryHandler` and pass a `deliveryFence` configuration via `Extra` when fenced. Reconcile `ErrDeliveryPending` before resending.
- For text jobs, pair `Enqueue` with `Consume`. For scheduled binary jobs, pair `SendAt` with `WaitScheduled` and `AckBlock`. Pass a cancelable context to stop waiting. Zero timeout selects the 15-minute ACK deadline.
- `Invoke(ctx, method, args...)` accepts [queue operations](../../docs/guide.md) by name. Use typed methods for workers and buffered handlers. Use `tammar.Object`, `[]any`, `int64`, `time.Time` and `[]byte`. An interrupted request can return `ErrUnknownOutcome`. Commands are never replayed by the Go transport. A deadline that passes ends only its own call. The request may still run.
- `readyEventLanes` and page scans take up to 1,024 lanes per call. The other SDKs take 256. Page reads need `readShard` only with two or more shards.

## Persistence and restore

Persistence is off by default. Set `Persistence` to save ready jobs that have waited `AgeMS` to a store, so they survive a lost Valkey node. Objects are shared with the other SDKs. See [the guide](../../docs/guide.md#saving-waiting-jobs-to-s3).

```go
store, err := tammar.NewS3PersistenceStore(s3.NewFromConfig(cfg), bucket, "")
if err != nil { return err }
q, err := tammar.OpenDistributed(ctx, tammar.DistributedOptions{
    URL: url, Namespace: "jobs",
    Persistence: &tammar.PersistenceOptions{Store: store, AgeMS: 60000},
})
```

- One client holds each shard's lease and scans every `IntervalMS` (5 s). A sweep at least every `SweepMS` (30 s) deletes objects whose jobs are gone. After a loss, the holder restores jobs under their IDs and recreates their subscriptions. `MaintainPersistence(ctx, sweep)` runs a pass now.
- Set `Secret` to at least 32 bytes to [sign objects](../../docs/guide.md#saving-waiting-jobs-to-s3) and restore only signed ones.
- Jobs ready for less than `AgeMS` are not saved. Use an S3 Standard bucket: other classes bill minimum storage durations. `NewMemoryPersistenceStore` is for tests.
- A paused subscription archived with `RetentionPolicy{Action: "archive"}` can return its jobs: `ResumeConsumerGroup(ctx, lane, group, tammar.ResumeOptions{Restore: true})` puts them ahead of newer jobs. A plain resume leaves them only in the archive. The built-in S3 archive reads pages back. A custom `ArchiveSink` must also implement `ArchivePageReader`.
- `RestoreConsumerGroup` finishes a restore later. Events still live for another subscription wait until it finishes them, and maintenance retries them.

## Tuning

- `NewEventIDs(ctx, count)` creates UUIDs for one rotating shard per batch. Persist them before publishing. Existing UUIDs retain their original routing.
- With the default settings and no fanout groups, `PublishEvent` sends the first request immediately when the publisher is idle. Concurrent calls share an adaptive timer. Calls that match no other in lane, type, TTL and required groups keep their own record and share a request per lane and shard. A refused event fails only its own call. Set `Extra: tammar.Object{"autoBatch": false, "fastSingle": true}` to send every request immediately. The compact single-event optimization requires zero completion grace. The default keeps completed IDs for 60 seconds.
- `PublishEvent` returns as soon as its context ends. Once the client has accepted the request, the error is `ErrUnknownOutcome` and the event may still be written. Retry with the same ID.
- `maxPending` and `maxPendingBytes` bound queued and active publishes. The defaults are 16,384 messages and 64 MiB. `ErrCapacity` means the request was rejected locally.
- `connectTimeoutMs`, `commandTimeoutMs`, `ca` (PEM), and `requireAof` are supported in `Extra`. Standalone AOF verification checks every connection. Cluster mode requires `requireAof` to be off.
- The Go driver multiplexes commands on persistent connections. Use `MaxInflight` to limit concurrent commands. JavaScript transport knobs `pipelineDepth` and `pipelineConnections` do not configure this driver. Zstd levels map to native Go presets. `favorSpeed` uses the fastest preset.
- The maintenance timer sends one check per shard and sweeps only when work is due. On a sharded queue, it checks a shard with nothing due less often, up to every 8 seconds, and again at its next known lease or group deadline. Retention checks slow down the same way until they find work or the client sets a policy. Discard policies do not use up `pagesPerTick` on the timer, so every due policy gets a page in each sweep. `MaintainRetention` counts both.
- Use `OnIdleError` for maintenance errors. Without it, the client logs each one as a warning through `log/slog`. For custom storage, provide `ArchiveSink` instead of `S3`. Store the gzip stream under the supplied key with create-only semantics. Verify the stored data against the checkpoint before reporting success.
