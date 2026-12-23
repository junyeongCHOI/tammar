# Reliability and recovery

## Publishing

Persist each event UUID with its source record before publishing. Retry with the same UUID, lane, event type, schedule and payload. Valkey rejects a conflicting event and suppresses an identical replay while the original is active and for `completionGraceMs` after final settlement. That window defaults to `60_000` ms for new publications. Stored events keep the grace period from their original publication. Replays preserve the original TTL. Set the grace period to cover your longest producer retry. An explicit `0` allows immediate UUID reuse and enables the zero-grace direct single path when `fastSingle` is configured.

Packed writes with completion history send one binary SHA-256 fingerprint per event in a shared frame. The fingerprint covers the lane, event type, schedule and original bytes. The SDK verifies individual IDs even for reordered or partial retries. The optional native build uses CommonCrypto on macOS or libcrypto discovered through pkg-config on Linux. The portable path uses Node's crypto module. Both paths keep all 256 bits.

Writes to different shards commit independently. A failed batch can contain successful writes. Wait for the batch to settle, then reconcile with the source record. Within the retained window, retry the original IDs to publish the missing items. A boolean `false` or a lower accepted count can indicate that the original was already published. Buffered publication methods such as `enqueue` and `enqueueBuffered` have separate ID scopes.

## Processing and acknowledgments

Each matching subscription gets a separate delivery. A receipt identifies one delivery attempt for that subscription. Concurrent workers share the same queue and Valkey issues one valid receipt per attempt. Retry policies can issue a new receipt after failure or timeout. A worker with an expired receipt may have already sent a request to an external service.

`processEvents`, `runEventWorkers`, and buffered `process` skip handlers whose acknowledgment deadline has passed before invocation. The SDK uses the server clock from the claim and elapsed local time so a worker wall-clock change cannot extend a lease. When asynchronous event handlers are still running near the deadline, the worker sends an early ACK batch for the successes it has collected. Allow time for receipt settlement and network latency when choosing the timeout. A callback already underway can outlive its lease. Deferred or manually invoked handlers should check their deadlines before starting external work.

After a lost claim reply, let the lease or retry policy recover the delivery. After a lost ACK reply, reconcile the original receipt. Retained receipts allow replay of ordinary ACKs, and a repeated turn cannot claim new work for that receipt. A short count on a multi-receipt ACK can include successful settlements.

Use [protected delivery](guide.md#protected-delivery) to deduplicate effects with a stable destination-scoped key or to record a durable reservation before an external operation. Keep the key or reservation for the entire replay window. A queue receipt cannot confirm the outcome of an external operation.

## Store durability

Keep queue keys on a persistent, no-eviction deployment. On standalone Valkey, `requireAof: true` checks synchronous append-only file settings and persistence health when connecting. Maintain a source of record and consistent backups across shards. A failover can roll back acknowledged writes, receipts and duplicate markers. Clients reconnect and [recreate their consumer groups](guide.md#failure-and-recovery) by themselves, but they cannot bring back lost jobs. Reconcile against the source after storage loss or restoration. [Persistence](guide.md#saving-waiting-jobs-to-s3) restores jobs that waited longer than its age limit.
