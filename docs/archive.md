# S3 archives

`S3ArchiveSink` writes the pages selected by Tammar's retention worker. Create the sink with an AWS SDK v3 client and an S3 bucket. Tammar uses the client's credentials, region, retries, endpoint, and timeout configuration.

```sh
npm install '@aws-sdk/client-s3@^3.1000.0'
```

```ts
import { S3Client } from '@aws-sdk/client-s3'
import { Queue, S3ArchiveSink } from 'tammar'

const sink = new S3ArchiveSink({
  client: new S3Client({ region: 'ap-northeast-2' }),
  bucket: 'queue-archives',
  prefix: 'production/tammar/',
})

const queue = new Queue({ url: process.env.VALKEY_URL, retention: { sink } })
await queue.setRetention(
  { kind: 'group', key: 'customer:alpha' },
  { action: 'archive', afterMs: 3_600_000, retentionHours: 24 },
)
```

This policy makes the attached backlog eligible for archival after the group has been paused for one hour. The group must already exist. Set a policy on a specific paused consumer group with `{ kind: 'consumer', lane, group }`. Use `{ kind: 'dlq', lane, group }` for a consumer group's dead-letter queue or `{ kind: 'dlq', lane }` for a buffered lane's dead-letter queue. Dead letters become eligible based on when they failed.

The maintenance worker applies eligible policies. A process with periodic maintenance disabled can call `await queue.maintainRetention(maxPages)` to run a bounded pass.

## Bundles and memory

For a paused group, the S3 sink combines eligible subscriptions under the same policy, pause generation and shard. Lanes must have identical customer memberships. Without a customer binding, a bundle stays within one lane. Each scan checks up to 32 lanes. A bundle includes at most 96 sources and 2,048 deliveries. Individual subscription policies, buffered queues and dead-letter policies keep separate pages.

| Setting | Default | Effect |
| --- | --- | --- |
| `sink.bundleBytes` | 8 MiB | Target size. Zero disables bundles. |
| `sink.bundleWaitMs` | 25 ms | Automatic sweeps can wait once for more records from the selected sources. Manual sweeps run immediately. |
| `retention.pageBytes` | 4 MiB | Soft target for distinct bodies. The lower of the page, bundle and memory limits applies. A larger body can travel alone. |
| `retention.pageSize` | 512 | Deliveries per source, 128 when bundling is disabled. |
| `retention.memoryBudgetBytes` | 64 MiB | Reservations shared by workers in one loaded copy of the SDK. Use the same budget across workers. |
| `sink.maxPageBytes` | 64 MiB + 128 KiB + 32 bytes | Hard limit on the page before gzip, including headers. |

The reservation budget limits concurrent archive work. Allow separate headroom for Node, Valkey, connections and buffers. Large raw bodies travel in 2 MiB chunks. Valkey still reads a whole hash field to serve a chunk. Encoded frames require space for decoding. A record that fails a size or integrity check stays in the queue. An explicit limit must fit the complete encoded page.

The default prefix is `tammar/archive/v1/` for both formats. The JavaScript sink keeps the compressed bytes in memory when a synchronous, unbundled page fits in one encoder chunk (up to 64 KiB). For larger pages, streams and bundles it writes gzip to a private temporary file. Both paths send a fixed length and SHA-256 checksum. Set `temporaryDirectory` on a volume that can hold the compressed pages and any candidate stream being compared. Each call cleans up after completion or cancellation. A process crash may leave a `tammar-archive-*` directory.

## Upload recovery

Before the first conditional PUT, the worker records the selected sources, delivery counts, page ID, destination and checksums in Valkey. A retry checks this object with HEAD before reading bodies or uploading. The worker confirms the checksum and revalidates the lease, policy and exact page contents before settling deliveries. Keep the same bucket and prefix until all pending writes and deletions finish.

If a policy changes or a group resumes, an uncommitted upload can remain visible until cleanup. The worker checks abandoned uploads after three minutes and defers cleanup for a pending page. Grant deletion rights even without an expiry policy. A lost Valkey checkpoint or permanent loss of the source requires separate reconciliation. Use a dedicated prefix. A bucket listing alone cannot distinguish confirmed pages from staged objects.

Grant the archiver `s3:PutObject` and `s3:GetObject` for the archive prefix. S3 uses the bucket-level `s3:ListBucket` permission to distinguish missing objects from denied reads. Enable versioned reads and deletion permissions when retaining or deleting exact versions. With server-side encryption using AWS KMS, allow the key operations required for upload and checksum retrieval. See [S3 conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html), [S3 checksum verification](https://docs.aws.amazon.com/sdk-for-javascript/v3/developer-guide/s3-checksums.html), and [HeadObject permissions](https://docs.aws.amazon.com/AWSJavaScriptSDK/v3/latest/client/s3/command/HeadObjectCommand/).

## Retention in S3

Set `retentionHours` on an archive policy to expire its objects. The expiry index allows at least the configured duration after source commit. If a failed commit is retried, the new confirmation starts a fresh retention window. The maintenance worker records the expiry with the source removal. It then deletes objects on an eligible maintenance pass at or after the due time. Keep the retention worker running and allow `s3:DeleteObject` for unversioned deletion or `s3:DeleteObjectVersion` and `s3:GetObjectVersion` for versioned deletion.

Use a dedicated prefix for archive writes. Enable bucket versioning to guarantee that a concurrent replacement is preserved, including a replacement with identical bytes. A versioned receipt identifies the exact object version and expiry removes that version only. Unversioned expiry checks the saved timestamp, length, checksum, and ETag before attempting an ETag-conditional delete. In an unversioned bucket, a concurrent re-creation of identical bytes may reuse the ETag. An ETag is S3's HTTP object validator. See [S3 conditional deletion](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html) and [S3 version deletion](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObject.html).

S3 Lifecycle can run independently to clean up objects left outside the committed queue archive, for example after an upload followed by permanent loss of the source. Its day-based expiration schedule is separate from the worker's hour-based expiry. Size any bucket lifecycle rule to preserve your intended recovery window. See [S3 Lifecycle expiration](https://docs.aws.amazon.com/AmazonS3/latest/userguide/lifecycle-expire-general-considerations.html).

## Restoring on resume

A sink with `readPage`, such as `S3ArchiveSink`, also lets a paused subscription take back its archived jobs. This applies to `{ kind: 'consumer', lane, group }` policies. Resume with `restore: true`:

```ts
await queue.resumeConsumerGroup(42, 'metadata', { restore: true })
```

- Restored jobs keep their IDs and payloads. They go ahead of the jobs that waited through the pause, in archive order. Pages archived after the restore started wait for the next resume, which also restores them when the earlier restore has not finished.
- Each page applies once, even when a restore is retried with `restoreConsumerGroup(lane, group)`. A page whose object has expired is skipped. A damaged page is reported to `onIdleError` and skipped. Jobs of a lane closed to publishing are skipped.
- The S3 sink checks the compressed length and SHA-256 against the saved receipt. Restore uses `sink.maxPageBytes` when decompressing each page. If the reader's limit is too small, the restore stops and keeps the receipt for a retry with a larger limit.
- An event that another subscription still holds in a shared form waits until that subscription finishes it. `restoreConsumerGroup` counts these jobs as `pending`, and retention maintenance retries them every 30 seconds.
- A restore requires the subscription to be resumed first. A resume without `restore`, or deleting the subscription, drops the list of pages, and the pages stay in the archive.
- Restored jobs start at attempt zero. Grant `s3:GetObject` on the archive prefix.

## Reading an archive page

Each object is a gzip page with media type `application/vnd.tammar.archive`. Verify the compressed SHA-256 against the receipt before reading. The SDK bounds the decompressed page and yields records lazily. Iterate to the end to validate all references. Avoid collecting expanded payloads in memory.

```ts
import { readArchivePage } from 'tammar'

const page = await readArchivePage(compressedBytes)
for (const record of page.records) {
  const source = record.source ?? page.source
  await restore(source, record.id, record.metadata, record.payload)
}
```

Keys use `<prefix>/<group|dlq|bundle>/<scope-sha256>/<header-sha256>.tma.gz`. The scope is the source for a single page or the namespace and shard for a bundle. JSON keys are sorted before hashing.

Both formats start with `TAMMAR-ARCHIVE/1` or `TAMMAR-ARCHIVE/2` and a newline. A 32-bit header length precedes the UTF-8 JSON page header with `id` and `source`. Each record has two 32-bit lengths, the JSON record header and the payload. All integers are unsigned and big-endian.

Version 1 records contain `id` and optional `metadata`. Version 2 adds the individual `source`. When another subscriber has the same queue, event ID and bytes, `payloadRef` can point to a previous inline record by zero-based index. Such a record has no inline payload. A zero length without a reference denotes an empty payload.
