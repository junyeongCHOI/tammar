# Tammar for Bun

Bun runs the TypeScript client directly. From the repository root, run `bun install --ignore-scripts` and `bun run --bun build`. Save this as `demo.ts` in the root and run `bun demo.ts` with Valkey 9 running locally.

```ts
import { Queue } from 'tammar/bun'

await using queue = new Queue({ url: Bun.env.VALKEY_URL, namespace: 'jobs' })
await queue.createConsumerGroup(1, 'workers')
await queue.publishEvent(1, {
  eventId: crypto.randomUUID(),
  type: 'job.created',
  payload: new TextEncoder().encode('hello')
})

const decoder = new TextDecoder()
await queue.drainEventBlocks(1, 'workers', blocks => {
  for (const block of blocks) {
    for (let i = 0; i < block.count; i++) console.log(decoder.decode(block.payload(i)))
  }
})
```

- `tammar/bun` exposes the [TypeScript API](../../docs/guide.md) and supports `await using` for cleanup. Keep a queue open across calls.
- Pass a `Buffer`, `Uint8Array` or `ArrayBuffer`. Typed array views preserve offsets. Use `publishEvents` for batches that are already available.
- Set [`requiredGroups`](../../docs/guide.md#required-consumer-groups) on an event or pass `{ requiredGroups: ['workers'] }` as the third argument to either publish method. The group must already subscribe to the job type.
- `drainEventBlocks` runs one handler at a time, up to 512 events by default. It acknowledges a successful batch with the next read when possible. It returns the acknowledged count on the first empty read or after an abort. Use `{ scheduled: true }` for due jobs.
- An exception leaves that batch unacknowledged. Finish before the ACK deadline. Use `processEvents` for per-event failures and `block.copyPayload(i)` to retain one payload. Close the queue outside the handler.
