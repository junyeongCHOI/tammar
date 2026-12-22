import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import { test as nodeTest } from 'node:test'
import { Redis } from 'ioredis'
import { MemoryPersistenceStore, Queue, UnknownOutcomeError } from '../dist/index.js'
import { waitUntil } from './wait-until.mjs'

// maxmemory is server-wide. Run this file alone.
const test = process.env.TAMMAR_TEST_CONTAINER === '1' ? nodeTest : nodeTest.skip
const url = 'redis://127.0.0.1:6379'
const job = () => ({ eventId: randomUUID(), type: 'job', payload: randomBytes(48) })
const jobs = n => Array.from({ length: n }, job)
const refused = error => /^OOM /.test(error.message) && !(error instanceof UnknownOutcomeError)
const count = blocks => blocks.reduce((n, block) => n + block.count, 0)

function open(t, options) {
  const q = new Queue({ url, namespace: 'memory' + randomBytes(9).toString('hex'), maintenanceIntervalMs: 0, ...options })
  t.after(() => q.close())
  return q
}

/** Put the server over its limit until the returned function runs. */
async function full(t) {
  const redis = new Redis(url)
  const limit = value => redis.config('SET', 'maxmemory', value)
  t.after(async () => { await limit(0); redis.disconnect() })
  await limit(1)
  return () => limit(0)
}

for (const [name, options] of [
  ['one shard', {}],
  ['zero grace', { completionGraceMs: 0 }],
  ['two shards', { url: undefined, shards: [url, url] }],
]) {
  test(`a full server refuses publication but settles, expires and edits (${name})`, async t => {
    const q = open(t, { autoBatch: false, ...options })
    for (const group of ['a', 'b']) await q.createConsumerGroup(1, group, { ackTimeoutMs: 500 })
    await q.createConsumerGroup(2, 'late', { ackTimeoutMs: 500, maxRetries: 1, retryDelayMs: 0 })
    await q.publishEvents(1, jobs(200))
    for (const event of jobs(8)) await q.publishEvent(1, event)
    const late = jobs(100)
    await q.publishEvents(2, late)
    const abandoned = await q.consumeEvents(2, 'late', 100)
    const claimed = Date.now()
    assert.ok(abandoned.length > 0)
    const drain = await full(t)

    const fresh = job()
    await assert.rejects(q.publishEvent(1, fresh), refused)
    if (!options.shards) await assert.rejects(q.publishEvents(1, jobs(64)), refused)

    // Read every row while each lease is live. Settle whole, partial, single and failed deliveries.
    const events = await q.consumeEvents(1, 'a', 1000)
    const receipts = events.map(e => e.receipt)
    assert.equal(await q.ackEvent(1, 'a', receipts.pop()), true)
    assert.equal(await q.failEvent(1, 'a', receipts.pop(), 'bad'), true)
    assert.equal(await q.failEvents(1, 'a', receipts.splice(0, 5), 'bad'), 5)
    assert.equal(await q.ackEvents(1, 'a', receipts), receipts.length)
    const blocks = await q.consumeEventBlocks(1, 'b', 64)
    const turn = await q.turnEventBlocks(1, 'b', blocks, 64)
    assert.equal(turn.acknowledged, count(blocks))
    assert.equal(await q.ackEventBlocks(1, 'b', turn.blocks), count(turn.blocks))
    await q.pauseConsumerGroup(1, 'b')
    await q.resumeConsumerGroup(1, 'b')

    // An expired lease used to stop every claim on the shard.
    await waitUntil(claimed + 500)
    let left = 100
    while (left > 0) {
      const again = await q.consumeEvents(2, 'late', 100)
      assert.ok(again.length > 0)
      assert.equal(await q.ackEvents(2, 'late', again.map(e => e.receipt)), again.length)
      left -= again.length
    }
    await q.maintainConsumerEvents()
    const letters = await q.deadLetters(1, 'a')
    assert.equal(letters.length, 6)
    assert.equal(await q.redriveEvent(1, 'a', letters[0].eventId), true)
    assert.equal(await q.discardEvents(1, 'a', letters.slice(1).map(e => e.eventId)), 5)

    await drain()
    assert.equal(await q.publishEvent(1, fresh), true)
  })
}

test('a full server refuses publication to a queue that has only history', async t => {
  const q = open(t)
  await q.createConsumerGroup(1, 'a')
  await q.publishEvents(1, jobs(64))
  await q.enqueue(1, randomUUID(), 'x')
  assert.equal(await q.ackEvents(1, 'a', (await q.consumeEvents(1, 'a', 64)).map(e => e.receipt)), 64)
  const row = await q.consume(1)
  assert.equal(await q.ack(row.eventId, row.receipt), true)
  await full(t)
  await assert.rejects(q.publishEvents(1, jobs(64)), refused)
  await assert.rejects(q.publishEvent(1, job()), refused)
  await assert.rejects(q.enqueue(1, randomUUID(), 'x'), refused)
})

test('a lost shard returns on a full server', async t => {
  const q = open(t, { url: undefined, shards: [url, url] })
  await q.createConsumerGroup(1, 'a')
  await q.publishEvents(1, jobs(64))
  const { client, prefix } = q.engine.nodes[1]
  const drain = await full(t)
  await client.del(...await client.keys(prefix + '*'))
  for (let rows; (rows = await q.consumeEvents(1, 'a', 64)).length;)
    assert.equal(await q.ackEvents(1, 'a', rows.map(e => e.receipt)), rows.length)
  await drain()
  assert.equal(await q.publishEvents(1, jobs(64)), 64)
})

test('a fast single turn and a shared fanout ACK continue on a full server', async t => {
  const q = open(t, { fastSingle: true, autoBatch: false, completionGraceMs: 0 })
  const groups = ['a', 'b', 'c']
  for (const group of groups) await q.createConsumerGroup(1, group)
  for (const event of jobs(2)) await q.publishEvent(1, event)
  const first = await q.turnEvent(1, 'a', null)
  const drain = await full(t)
  // The last turn has no other event to pop, so its first write is the shared ACK history.
  const second = await q.turnEvent(1, 'a', first.event.receipt)
  assert.equal(second.acknowledged, true)
  const end = await q.turnEvent(1, 'a', second.event.receipt)
  assert.deepEqual([end.acknowledged, end.event], [true, null])
  for (const group of ['b', 'c']) {
    for (let i = 0; i < 2; i++) assert.equal(await q.ackEvent(1, group, (await q.consumeEvent(1, group)).receipt), true)
  }
  await drain()
  assert.equal((await q.storageStats()).bodies, 0)
})

test('persistence frees memory on a full server', async t => {
  const store = new MemoryPersistenceStore()
  const q = open(t, { persistence: { store, ageMs: 20, intervalMs: 3_600_000, sweepMs: 3_600_000 } })
  await q.createConsumerGroup(1, 'a')
  await q.maintainPersistence()
  await q.publishEvents(1, jobs(64))
  await waitUntil(Date.now() + 20)
  await full(t)
  await q.maintainPersistence()
  assert.ok(store.objects.size > 0)
})

test('legacy settlement continues on a full server', async t => {
  const q = open(t)
  const ids = Array.from({ length: 20 }, () => randomUUID())
  await q.enqueueBatch(1, ids, ids)
  await full(t)
  await assert.rejects(q.enqueue(1, randomUUID(), 'x'), refused)
  const rows = await q.consumeBatch(1, 20)
  const receipts = rows.map(row => row.receipt)
  assert.equal(await q.ack(rows[0].eventId, receipts[0]), true)
  assert.equal(await q.fail(rows[1].eventId, receipts[1], 'bad'), true)
  assert.equal(await q.ackBatch(rows.slice(2).map(row => row.eventId), receipts.slice(2)), 18)
  assert.equal((await q.legacyDeadLetters(1)).length, 1)
})
