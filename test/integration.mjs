import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import { test as nodeTest } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { Queue } from '../dist/index.js'

const test = process.env.TAMMAR_TEST_CONTAINER === '1' ? nodeTest : nodeTest.skip

const url = 'redis://127.0.0.1:6379'
const namespace = () => 'jobs' + randomBytes(12).toString('hex')
const job = (overrides = {}) => ({
  eventId: randomUUID(), type: 'file.created', payload: randomBytes(72), ...overrides
})

function open(t, options = {}) {
  const queue = new Queue({ url, namespace: namespace(), maintenanceIntervalMs: 0, ...options })
  t.after(() => queue.close())
  return queue
}

test('publish retries and competing workers produce one delivery per matching group', async t => {
  const options = { namespace: namespace(), autoBatch: false }
  const a = open(t, options)
  const b = open(t, options)
  await a.createConsumerGroup(1, 'any')
  await a.createConsumerGroup(1, 'files', { filters: ['file.*'] })
  await a.createConsumerGroup(1, 'other', { filters: ['job.created'] })
  const event = job()
  const accepted = await Promise.all([a.publishEvent(1, event), b.publishEvent(1, event)])
  assert.equal(accepted.filter(Boolean).length, 1)
  const claims = await Promise.all([a.consumeEvent(1, 'files'), b.consumeEvent(1, 'files')])
  const [row] = claims.filter(Boolean)
  assert.equal(claims.filter(Boolean).length, 1)
  assert.equal(row.eventId, event.eventId)
  assert.equal(await b.consumeEvent(1, 'other'), null)
  assert.equal(await a.ackEvent(1, 'any', row.receipt), false)
  assert.equal(await a.ackEvent(1, 'files', row.receipt), true)
  const peer = await b.consumeEvent(1, 'any')
  assert.deepEqual(peer.payload, event.payload)
  assert.equal(await b.ackEvent(1, 'any', peer.receipt), true)
  assert.equal(await a.publishEvent(1, event), false)
  await assert.rejects(b.publishEvent(1, { ...event, payload: randomBytes(12) }))
  assert.equal(await a.consumeEvent(1, 'files'), null)
})

test('an ID with zero grace stays reserved until the final group finishes', async t => {
  const q = open(t, { completionGraceMs: 0 })
  for (const name of ['a', 'b']) await q.createConsumerGroup(1, name)
  const event = job()
  assert.equal(await q.publishEvent(1, event), true)
  for (const name of ['a', 'b']) {
    const row = await q.consumeEvent(1, name)
    assert.equal(await q.publishEvent(1, event), false)
    assert.equal(await q.ackEvent(1, name, row.receipt), true)
  }
  assert.equal(await q.publishEvent(1, event), true)
})

test('a retry invalidates its first receipt and can be redriven from the dead-letter queue', async t => {
  const q = open(t)
  await q.createConsumerGroup(1, 'g', { maxRetries: 1, retryDelayMs: 0 })
  const event = job()
  await q.publishEvent(1, event)
  const first = await q.consumeEvent(1, 'g')
  assert.equal(await q.failEvent(1, 'g', first.receipt, 'busy'), true)
  const retry = await q.consumeEvent(1, 'g')
  assert.equal(retry.attempt, first.attempt + 1)
  assert.notEqual(first.receipt, retry.receipt)
  assert.equal(await q.ackEvent(1, 'g', first.receipt), false)
  assert.equal(await q.failEvent(1, 'g', retry.receipt, 'failed'), true)
  const [dead] = await q.deadLetters(1, 'g')
  assert.equal(dead.reason, 'failed')
  assert.deepEqual(dead.payload, event.payload)
  assert.equal(await q.redriveEvent(1, 'g', dead.eventId), true)
  const restored = await q.consumeEvent(1, 'g')
  assert.equal(restored.eventId, event.eventId)
  assert.equal(await q.ackEvent(1, 'g', restored.receipt), true)
  assert.deepEqual(await q.deadLetters(1, 'g'), [])
})

test('an abandoned claim goes to the dead-letter queue after its ACK deadline', async t => {
  const q = open(t)
  await q.createConsumerGroup(1, 'g', { ackTimeoutMs: 20 })
  await q.publishEvent(1, job())
  const row = await q.consumeEvent(1, 'g')
  await sleep(40)
  await q.maintainConsumerEvents()
  assert.equal(await q.ackEvent(1, 'g', row.receipt), false)
  assert.equal((await q.deadLetters(1, 'g'))[0].eventId, row.eventId)
  assert.equal(await q.discardEvent(1, 'g', row.eventId), true)
  assert.deepEqual(await q.deadLetters(1, 'g'), [])
})

test('scheduled TTL starts at the due time and required groups retain expired jobs', async t => {
  const q = open(t)
  await q.createConsumerGroup(1, 'g', { required: true })
  const now = Date.now()
  const [past, due, future] = [-120000, -1000, 120000].map(ms => job({ scheduledAt: new Date(now + ms) }))
  await q.publishEvents(1, [past, due, future], 60000)
  await q.maintainConsumerEvents()
  assert.equal(await q.consumeEvent(1, 'g'), null)
  const row = await q.consumeEvent(1, 'g', { scheduled: true })
  assert.equal(row.eventId, due.eventId)
  assert.equal(+row.expiresAt, +due.scheduledAt + 60000)
  assert.equal(await q.ackEvent(1, 'g', row.receipt), true)
  assert.equal(await q.consumeEvent(1, 'g', { scheduled: true }), null)
  assert.equal((await q.deadLetters(1, 'g'))[0].eventId, past.eventId)
})

test('partial reads across packed frames preserve every body and receipt', async t => {
  const q = open(t)
  await q.createConsumerGroup(1, 'g')
  const events = Array.from({ length: 131 }, (_, i) => job({ payload: Buffer.alloc(900 + i, i) }))
  assert.equal(await q.publishEvents(1, events), events.length)
  assert.equal(await q.publishEvents(1, events.slice(5, 23).reverse()), 0)
  const pending = new Map(events.map(e => [e.eventId, e.payload]))
  while (pending.size) {
    const rows = await q.consumeEvents(1, 'g', 13)
    assert.ok(rows.length > 0 && rows.length <= 13)
    for (const row of rows) {
      assert.deepEqual(row.payload, pending.get(row.eventId))
      assert.ok(pending.delete(row.eventId))
    }
    assert.equal(await q.ackEvents(1, 'g', rows.map(r => r.receipt)), rows.length)
  }
  assert.equal(await q.consumeEvent(1, 'g'), null)
})

// Each publish of 1,000 leaves a 40-event frame, so pages cross frame boundaries.
async function fanoutQueue(t, groups, total, options = {}) {
  const q = open(t, { fanoutGroups: groups, completionGraceMs: 0, ...options })
  for (const g of groups) await q.createConsumerGroup(1, g)
  const payloads = new Map()
  for (let sent = 0; sent < total; sent += 1000) {
    const events = Array.from({ length: Math.min(1000, total - sent) }, () => job({ payload: randomBytes(24) }))
    assert.equal(await q.publishEvents(1, events), events.length)
    for (const e of events) payloads.set(e.eventId, e.payload)
  }
  return { q, payloads }
}

function take(blocks, groups, payloads, receipts) {
  let count = 0
  for (const block of blocks) {
    for (let i = 0; i < block.count; i++) {
      assert.deepEqual(block.payload(i), payloads.get(block.eventId(i)))
      assert.ok(payloads.delete(block.eventId(i)))
      for (let g = 0; g < groups.length; g++) {
        const receipt = block.receipt(g, i)
        assert.equal(receipt[14], '8')
        assert.ok(!receipts.has(receipt))
        receipts.add(receipt)
      }
    }
    count += block.count
  }
  return count
}

test('joint fanout pages deliver every original once with distinct receipts', async t => {
  for (const [width, limit] of [[3, 64], [3, 100], [16, 1000], [2, 10]]) {
    const groups = Array.from({ length: width }, (_, i) => 'g' + i)
    const { q, payloads } = await fanoutQueue(t, groups, 2100)
    const receipts = new Set()
    for (;;) {
      const { blocks, fallback } = await q.consumeFanoutBlocks(1, limit)
      assert.equal(fallback, false)
      if (!blocks.length) break
      const count = take(blocks, groups, payloads, receipts)
      assert.ok(count <= limit)
      assert.equal(await q.ackFanoutBlocks(1, blocks), count)
    }
    assert.equal(payloads.size, 0)
  }
})

test('a fanout turn confirms intact blocks and claims in one call', async t => {
  const groups = ['a', 'b', 'c']
  const { q, payloads } = await fanoutQueue(t, groups, 1500)
  const receipts = new Set()
  let previous = []
  for (;;) {
    const expected = previous.reduce((sum, b) => sum + b.count, 0)
    const { acknowledged, blocks, fallback } = await q.turnFanoutBlocks(1, [...previous, ...previous], 64)
    assert.equal(fallback, false)
    assert.equal(acknowledged, expected)
    if (!blocks.length) break
    assert.ok(take(blocks, groups, payloads, receipts) <= 64)
    previous = blocks
  }
  assert.equal(payloads.size, 0)

  // A block settled in part is not intact. The turn reports a short count and claims nothing.
  const rest = await fanoutQueue(t, groups, 300)
  const { blocks } = await rest.q.consumeFanoutBlocks(1, 128)
  const claimed = blocks.reduce((sum, b) => sum + b.count, 0)
  assert.equal(await rest.q.ackEvent(1, 'b', blocks[0].receipt(1, 0)), true)
  const turn = await rest.q.turnFanoutBlocks(1, blocks, 100)
  assert.deepEqual(turn.blocks, [])
  assert.ok(turn.acknowledged < claimed)
  const left = await rest.q.consumeFanoutBlocks(1, 1000)
  assert.equal(left.blocks.reduce((sum, b) => sum + b.count, 0), 300 - claimed)
})
