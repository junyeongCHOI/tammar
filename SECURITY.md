# Security

Use GitHub's **Report a vulnerability** action when available. Otherwise contact the [maintainer](https://github.com/junyeongCHOI) privately for a reporting channel. Include the revision, runtime, configuration with secrets removed, impact and a minimal reproduction. Keep credentials, production payloads and sensitive details out of public issues.

## Deployment boundary

- Run the SDK in trusted services. Workers with cache write access can change delivery and quota state. A namespace separates routing. Enforce access with separate cache users, key permissions and network controls.
- A worker using `fanoutGroups` can settle every configured subscription. Limit this mode to handlers in one trust boundary. Keep blocks, shared payloads and all receipts out of logs. Acknowledge a block only after every destination succeeds. For partial outcomes, use [individual receipts](docs/guide.md#co-located-subscriptions).
- [Partial reads](docs/guide.md#partial-reads) can retain complete compressed and decoded frames in worker memory, including unclaimed payloads. Each `Queue` limits this cache to 8 frames and 1 MiB combined. It clears on a 250 ms timer or `close()`. Restrict access to process dumps. The timer does not guarantee secure erasure.
- Limit access to backups and temporary archive files. Use a dedicated S3 prefix, verify stored checksums and review [cache permissions](docs/elasticache.md#access-and-capacity).
- Write access to the [persistence prefix](docs/guide.md#saving-waiting-jobs-to-s3) equals write access to the queue: after a shard loses its data, workers restore the jobs and subscriptions they find there. Grant it to workers only and set a persistence `secret`, so that forged or altered objects are skipped. The secret does not encrypt objects, and it does not stop someone with write access from deleting an object or putting back an older signed one at its own key.
- Use a private endpoint, TLS with certificate verification and a secret store. Keep driver debug logs off. The default background warning omits the original error. Redact sensitive details before logging from a custom `onIdleError` callback. Log error categories and correlation IDs. Payloads, connection strings, nested errors and handler messages may contain private data.
- Validate input and authenticate callers before accepting jobs. Set payload and publication budgets. Limit concurrent reads. Packed payloads may carry bytes from other events. Keep unrelated trust domains separate.
- Keep Node.js, Valkey, the compiler, zlib and libzstd patched. Build the optional native addon on the target platform from reviewed source. Review lockfile changes and audit dependencies.
- Acknowledge only after successful work. Use an idempotency key per destination and event for external actions. Keep completed IDs through the retry horizon. Review the [recovery guide](docs/guide.md#failure-and-recovery) before retrying a lost reply.

The local Compose service keeps queue data on a named volume. Protect the volume and its backups. Keep the service on loopback and use fresh credentials. For AWS, follow the [Serverless deployment checks](docs/elasticache.md).
