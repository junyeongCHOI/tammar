import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import { test as nodeTest } from 'node:test'
import { Queue, generateShardId } from '../dist/index.js'
import { waitUntil } from './wait-until.mjs'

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

const missingGroup = /required consumer group missing or not subscribed/

test('required groups guard publication, not the set of recipients or running workers', async t => {
  const q = open(t)
  await q.createConsumerGroup(1, 'all')
  const event = job({ requiredGroups: ['files', 'files', '알림'] })
  await assert.rejects(q.publishEvent(1, event), missingGroup)
  await q.createConsumerGroup(1, 'files', { filters: ['file.*'] })
  await q.createConsumerGroup(1, '알림', { filters: ['other'] })
  await assert.rejects(q.publishEvent(1, event), missingGroup)
  assert.equal((await q.storageStats()).bodies, 0)
  await q.setConsumerFilters(1, '알림', ['file.created'])
  assert.equal(await q.publishEvent(1, event), true)
  assert.equal(await q.publishEvent(1, event), false)
  await q.setConsumerFilters(1, '알림', [])
  await assert.rejects(q.publishEvent(1, event), missingGroup)
  for (const name of ['all', 'files', '알림']) {
    const row = await q.consumeEvent(1, name)
    assert.equal(row.eventId, event.eventId)
    assert.equal(await q.ackEvent(1, name, row.receipt), true)
  }
})

test('required groups check each event type and reject the whole mixed batch', async t => {
  const q = open(t, { compression: false })
  await q.createConsumerGroup(1, 'all')
  await q.createConsumerGroup(1, 'files', { filters: ['file.*'] })
  await q.createConsumerGroup(1, 'other', { filters: ['other'] })
  const events = [job({ requiredGroups: ['files'] }), job({ type: 'other', requiredGroups: ['other'] })]
  const options = { requiredGroups: ['all'], ttlMs: 60_000 }
  await assert.rejects(q.publishEvents(1, events, { requiredGroups: ['files'] }), missingGroup)
  await assert.rejects(q.publishEvents(1, [...events, job({ requiredGroups: ['other'] })], options), missingGroup)
  assert.equal((await q.storageStats()).ready, 0)
  assert.equal(await q.publishEvents(1, events, options), 2)
  assert.equal(await q.publishEvents(1, events, options), 0)
  assert.ok((await q.consumeEvent(1, 'other')).expiresAt instanceof Date)
  assert.equal((await q.consumeEvents(1, 'files', 2)).length, 1)
})

test('required groups cover scheduled packs, shard preflight and concurrent unchecked calls', async t => {
  const q = open(t, { url: undefined, shards: [url, url] })
  await q.createConsumerGroup(1, 'all')
  const events = Array.from({ length: 130 }, (_, i) => job({
    eventId: generateShardId(i % 2, 2), scheduledAt: i % 3 ? new Date(1700000000000 + i) : null
  }))
  const names = ['later']
  events.at(-1).requiredGroups = names
  const blocked = q.publishEvents(1, events)
  names.length = 0
  await assert.rejects(blocked, missingGroup)
  assert.equal((await q.storageStats()).ready, 0)
  const guard = { requiredGroups: ['later'] }
  await assert.rejects(q.publishEvents(1, events, guard), missingGroup)
  await q.createConsumerGroup(1, 'later')
  assert.equal(await q.publishEvents(1, events, guard), events.length)
  assert.equal(await q.publishEvents(1, events, guard), 0)
  await q.setConsumerFilters(1, 'later', [])
  const batch = () => [job({ eventId: generateShardId(0, 2) }), job({ eventId: generateShardId(0, 2) })]
  await Promise.all([
    assert.rejects(q.publishEvents(1, batch(), guard), missingGroup),
    q.publishEvents(1, batch()).then(n => assert.equal(n, 2)),
    assert.rejects(q.publishEvent(1, job(), guard), missingGroup),
    q.publishEvent(1, job()).then(ok => assert.equal(ok, true))
  ])
})

test('a primed fast single route cannot bypass required groups', async t => {
  const q = open(t, { autoBatch: false, fastSingle: true, completionGraceMs: 0 })
  await q.createConsumerGroup(1, 'first')
  assert.equal(await q.publishEvent(1, job()), true)
  const event = job({ requiredGroups: ['missing'] })
  await assert.rejects(q.publishEvent(1, event), missingGroup)
  assert.equal(await q.publishEvent(1, { ...event, requiredGroups: ['first'] }), true)
  assert.equal((await q.consumeEvents(1, 'first', 10)).length, 2)
})

test('single publication rechecks subscriptions before reusing expired receipt history', async t => {
  const completionGraceMs = 30
  const q = open(t, {
    url: undefined, shards: [url], autoBatch: false, persistentHistory: true, completionGraceMs
  })
  const event = job()
  await q.createConsumerGroup(1, 'files')
  assert.equal(await q.publishEvent(1, event), true)
  const delivery = await q.consumeEvent(1, 'files')
  assert.equal(await q.ackEvent(1, 'files', delivery.receipt), true)
  await waitUntil(Date.now() + completionGraceMs)
  await assert.rejects(q.publishEvent(1, event, { requiredGroups: ['missing'] }), missingGroup)
  assert.equal(await q.publishEvent(1, event, { requiredGroups: ['files'] }), true)
  assert.equal((await q.consumeEvent(1, 'files')).eventId, event.eventId)
  assert.equal((await q.storageStats()).history, 0)
})

test('required groups are rechecked after a packed replay probe and may be paused', async t => {
  const q = open(t, { completionGraceMs: 0 })
  const options = { requiredGroups: ['file-reader'] }
  const batch = [job(), job()]
  await assert.rejects(q.publishEvents(1, batch, options), missingGroup)
  await q.createConsumerGroup(1, 'all')
  await q.createConsumerGroup(1, 'file-reader', { filters: ['file.*'] })
  await q.pauseConsumerGroup(1, 'file-reader')
  assert.equal(await q.publishEvents(1, batch, options), 2)
  assert.equal(await q.consumeEvent(1, 'file-reader'), null)
  const mixed = [job({ type: 'other' }), { ...batch[0], requiredGroups: ['file-reader'] }]
  const run = q.engine.run.bind(q.engine)
  let probes = 0
  q.engine.run = async (op, args, ...rest) => {
    const result = await run(op, args, ...rest)
    if (op === 'e:publish' && result[0] === -2) {
      probes++
      await q.setConsumerFilters(1, 'file-reader', [])
    }
    return result
  }
  await assert.rejects(q.publishEvents(1, mixed), missingGroup)
  assert.equal(probes, 1)
  await q.resumeConsumerGroup(1, 'file-reader')
  assert.equal((await q.consumeEvents(1, 'file-reader', 10)).length, 2)
  assert.equal((await q.consumeEvents(1, 'all', 10)).length, 2)
})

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
  await waitUntil(+row.ackDueAt)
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

test('whole-frame ACKs keep duplicate and receipt history for immediate and scheduled work', async t => {
  for (const scheduled of [false, true]) {
    const q = open(t, scheduled ? { shards: [url], url: undefined } : {})
    await q.createConsumerGroup(1, 'g')
    const events = Array.from({ length: 192 }, (_, i) => job({
      scheduledAt: scheduled ? new Date(1700000000000 + i % 17) : null
    }))
    assert.equal(await q.publishEvents(1, events), events.length)
    for (const count of [64, 128]) {
      const rows = await q.consumeEvents(1, 'g', count, { scheduled, worker: 'worker "A"' })
      assert.equal(rows.length, count)
      const ids = rows.map(r => r.receipt)
      assert.equal(await q.ackEvents(1, 'g', ids), count)
      assert.equal(await q.ackEvents(1, 'g', ids), count)
      assert.equal(await q.ackEvent(1, 'g', ids.at(-1)), true)
      assert.equal(await q.failEvent(1, 'g', ids[0], 'stale'), false)
    }
    const { history, bodies, timers, ready } = await q.storageStats()
    assert.deepEqual([history, bodies, timers, ready], [192, 0, 0, 0])
    assert.equal(await q.publishEvents(1, events), 0)
    assert.equal(await q.publishEvents(1, events.slice(8, 88).reverse()), 0)
    await assert.rejects(q.publishEvent(1, { ...events[71], payload: Buffer.of(1) }), /conflicting/)
  }
})

test('history cleanup after a whole-frame ACK leaves live frames and their receipts intact', async t => {
  const completionGraceMs = 30
  const q = open(t, { completionGraceMs, persistentHistory: true })
  await q.createConsumerGroup(1, 'g')
  const events = Array.from({ length: 192 }, () => job())
  await q.publishEvents(1, events)
  const rows = await q.consumeEvents(1, 'g', 192)
  const ids = rows.map(r => r.receipt)
  assert.equal(await q.ackEvents(1, 'g', ids.slice(0, 128)), 128)
  await waitUntil(Date.now() + completionGraceMs)
  await q.maintainConsumerEvents()
  const { history, bodies, timers } = await q.storageStats()
  assert.deepEqual([history, bodies, timers], [0, 1, 64])
  assert.equal(await q.ackEvent(1, 'g', ids[0]), false)
  assert.equal(await q.publishEvents(1, events.slice(0, 128)), 128)
  assert.equal(await q.ackEvents(1, 'g', ids.slice(128)), 64)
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

for (const completionGraceMs of [0, 60000]) {
  test(`legacy batch and split block ACKs preserve ID retention (grace ${completionGraceMs})`, async t => {
    const q = open(t, { completionGraceMs })
    const jobs = Array.from({ length: 530 }, (_, i) => job({ payload: Buffer.from('job' + i) }))
    const ids = jobs.map(e => e.eventId)
    const texts = jobs.map(e => e.payload.toString())
    assert.equal(await q.enqueueBatch(1, ids, texts), jobs.length)
    const rows = await q.consumeBatch(1, jobs.length)
    assert.deepEqual(rows.map(e => e.payload), texts)
    const receipts = rows.map(e => e.receipt)
    assert.equal(await q.ackBatch(ids, receipts), jobs.length)
    assert.equal(await q.ackBatch(ids, receipts), completionGraceMs ? jobs.length : 0)
    assert.equal(await q.enqueueBatch(1, ids, texts), completionGraceMs ? 0 : jobs.length)

    const id = randomUUID()
    const bodies = jobs.map(e => e.payload)
    assert.ok(await q.enqueueBlock(2, id, bodies))
    const left = await q.consumeBlock(2, 100)
    assert.ok(await q.ackItem(left, 5))
    assert.ok(await q.ackBlock(left))
    assert.equal(await q.enqueueBlock(2, id, bodies), false)
    const right = await q.consumeBlock(2, 1000)
    assert.equal(right.count, jobs.length - left.count)
    assert.deepEqual(right.body(0), bodies[left.count])
    assert.ok(await q.ackBlock(right))
    assert.equal(await q.ackBlock(right), !!completionGraceMs)
    assert.equal(await q.enqueueBlock(2, id, bodies), !completionGraceMs)
  })
}

test('legacy mixed settlement keeps only failed items and sweeps completed IDs', async t => {
  const completionGraceMs = 50
  const q = open(t, { completionGraceMs, persistentHistory: true })
  const batch = Array.from({ length: 600 }, () => job())
  const ids = batch.map(e => e.eventId)
  await q.enqueueBuffered(1, ids, batch.map(e => e.payload))
  const lane = q.buffered(1, { maxItems: 600 })
  await assert.rejects(lane.process(id => {
    if (id === ids[42]) throw new Error('bad row')
  }), /Buffered processing failed/)
  const historyDue = Date.now() + completionGraceMs
  const letters = await q.legacyDeadLetters(1)
  assert.equal(letters.length, 1)
  assert.equal(letters[0].eventId, ids[42])
  await waitUntil(historyDue)
  await q.maintainLegacy()
  const { legacyHistory, legacyBodies } = await q.storageStats()
  assert.deepEqual([legacyHistory, legacyBodies], [0, 1])
  assert.ok(await q.discardLegacy(1, letters[0].id))
  await lane.close()
})

test('empty polls still check subscriptions and processEvents preserves the original receipts', async t => {
  const q = open(t)
  await assert.rejects(q.consumeEvents(1, 'missing', 64), /unknown consumer group/)
  await q.createConsumerGroup(1, 'g')
  assert.equal(await q.processEvents(1, 'g', () => assert.fail('empty')), 0)
  const events = Array.from({ length: 130 }, () => job())
  await q.publishEvents(1, events)
  const seen = new Set()
  function handle(event) {
    assert.ok(!seen.has(event.eventId))
    seen.add(event.eventId)
    event.receipt = randomUUID()
    event.ackDueAt.setTime(0)
  }
  assert.equal(await q.processEvents(1, 'g', handle, { limit: 64, concurrency: 64 }), 64)
  let active = 0, peak = 0
  assert.equal(await q.processEvents(1, 'g', async event => {
    handle(event)
    peak = Math.max(peak, ++active)
    await Promise.resolve()
    active--
  }, { limit: 66, concurrency: 4 }), 66)
  assert.equal(peak, 4)
  assert.equal(seen.size, 130)
  assert.equal((await q.storageStats()).history, 130)
})

test('small block turns settle once on the owner, including when the next read changes shards', async t => {
  for (const sharded of [false, true]) {
    const q = open(t, sharded ? { url: undefined, shards: [url, url] } : {})
    const options = sharded ? { readShard: 0 } : {}
    await q.createConsumerGroup(1, 'g')
    const events = Array.from({ length: 64 }, () => job({ eventId: randomUUID().slice(0, 35) + '0' }))
    await q.publishEvents(1, events)
    const first = await q.consumeEventBlocks(1, 'g', 25, options)
    const ops = []
    const run = q.engine.run.bind(q.engine)
    q.engine.run = (op, ...args) => { ops.push(op); return run(op, ...args) }
    const next = await q.turnEventBlocks(1, 'g', first, 25, options)
    assert.deepEqual(ops, ['e:claim'])
    assert.equal(next.acknowledged, 25)
    assert.equal(next.blocks[0].eventId(0), events[25].eventId)
    assert.ok(next.blocks[0].payload(24).equals(events[49].payload))
    const moved = await q.turnEventBlocks(1, 'g', next.blocks, 25, sharded ? { readShard: 1 } : options)
    assert.equal(moved.acknowledged, 25)
    if (sharded) assert.deepEqual(moved.blocks, [])
    const last = sharded ? await q.consumeEventBlocks(1, 'g', 25, options) : moved.blocks
    assert.equal(await q.ackEventBlocks(1, 'g', last), 14)
    assert.equal((await q.storageStats()).history, 64)
  }
})

test('partial block turns retain each scheduled ID and reject repeated turns', async t => {
  const q = open(t, { completionGraceMs: 60000, persistentHistory: true })
  await q.createConsumerGroup(1, 'g')
  const events = Array.from({ length: 192 }, (_, i) => job({
    scheduledAt: new Date(1700000000000 + 63 - i % 64)
  }))
  const options = { scheduled: true }
  assert.equal(await q.publishEvents(1, events), events.length)
  const first = await q.consumeEventBlocks(1, 'g', 89, options)
  const second = await q.turnEventBlocks(1, 'g', first, 89, options)
  assert.equal(second.acknowledged, 89)
  assert.equal((await q.storageStats()).history, 89)
  assert.equal(await q.ackEventBlocks(1, 'g', first), 89)
  assert.deepEqual(await q.turnEventBlocks(1, 'g', first, 89, options), { acknowledged: 0, blocks: [] })
  const last = await q.turnEventBlocks(1, 'g', second.blocks, 89, options)
  assert.equal(last.acknowledged, 89)
  assert.equal(await q.ackEventBlocks(1, 'g', last.blocks), 14)
  const { ready, timers, bodies, history } = await q.storageStats()
  assert.deepEqual([ready, timers, bodies, history], [0, 0, 0, events.length])
  const received = [...first, ...second.blocks, ...last.blocks].flatMap(b =>
    Array.from({ length: b.count }, (_, i) => b.eventId(i)))
  assert.deepEqual(received.sort(), events.map(e => e.eventId).sort())
  assert.equal(await q.publishEvents(1, events.slice(54, 144)), 0)
  await assert.rejects(q.publishEvent(1, { ...events[85], payload: Buffer.from('changed') }), /conflicting event ID/)
})

test('large payloads split at the frame byte limit and retain their order and signatures', async t => {
  const q = open(t)
  await q.createConsumerGroup(1, 'g')
  const events = [Buffer.alloc(8 * 1024 * 1024, 65), Buffer.alloc(8 * 1024 * 1024, 66), Buffer.of(67)]
    .map(payload => job({ payload }))
  assert.equal(await q.publishEvents(1, events), 3)
  assert.equal((await q.storageStats()).bodies, 2)
  const rows = await q.consumeEvents(1, 'g', 3)
  assert.equal(rows.length, 3)
  for (let i = 0; i < rows.length; i++) {
    assert.equal(rows[i].eventId, events[i].eventId)
    assert.ok(rows[i].payload.equals(events[i].payload))
  }
  assert.equal(await q.ackEvents(1, 'g', rows.map(row => row.receipt)), 3)
  assert.equal(await q.publishEvents(1, events), 0)
})

test('large single-shard requests validate the entire UUID vector before writing', async t => {
  for (const config of [{}, { url: undefined, shards: [url] }]) {
    const q = open(t, config)
    await q.createConsumerGroup(1, 'g')
    const events = Array.from({ length: 257 }, () => job())
    const id = events.at(-1).eventId
    events.at(-1).eventId = id.slice(0, -1) + 'z'
    await assert.rejects(q.publishEvents(1, events), /UUID/)
    assert.equal((await q.storageStats()).ready, 0)
    events.at(-1).eventId = id.toUpperCase()
    assert.equal(await q.publishEvents(1, events), events.length)
    const rows = await q.consumeEvents(1, 'g', events.length)
    assert.equal(rows.at(-1).eventId, id)
    assert.equal(await q.ackEvents(1, 'g', rows.map(row => row.receipt)), events.length)
  }
})
