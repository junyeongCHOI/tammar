import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import { test as nodeTest } from 'node:test'
import { Redis } from 'ioredis'
import { Queue as BunQueue } from '../dist/bun.js'
import { createDeliveryHandler, createValkeyDeliveryFence, DeliveryUncertainError, Queue } from '../dist/index.js'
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

test('four concurrent 512-event snapshots survive reuse, caller mutation and replay', async t => {
  const q = open(t, { url: undefined, shards: [url] })
  await q.createConsumerGroup(1, 'g')
  const expected = new Map()
  for (let round = 0; round < 2; round++) {
    const batches = Array.from({ length: 4 }, () => Array.from({ length: 512 }, (_, i) =>
      job({ payload: round && i < 128 ? Buffer.alloc(256, i) : randomBytes(256) })))
    const writes = batches.map(batch => q.publishEvents(1, batch))
    for (const batch of batches) for (const e of batch) {
      const original = Buffer.from(e.payload)
      e.payload.fill(42)
      e.payload = original
      expected.set(e.eventId, original)
    }
    assert.deepEqual(await Promise.all(writes), [512, 512, 512, 512])
    assert.equal(await q.publishEvents(1, batches[0]), 0)
    const changed = batches[0].slice()
    changed[511] = job({ eventId: changed[511].eventId })
    await assert.rejects(q.publishEvents(1, changed), /conflicting event ID/)
  }
  for (let round = 0; round < 2; round++) {
    const reads = await Promise.all(Array.from({ length: 4 }, () => q.consumeEvents(1, 'g', 512)))
    for (const rows of reads) {
      assert.equal(rows.length, 512)
      for (const row of rows) {
        assert.deepEqual(row.payload, expected.get(row.eventId))
        expected.delete(row.eventId)
      }
    }
    const acks = reads.map(rows => q.ackEvents(1, 'g', rows.map(row => row.receipt)))
    assert.deepEqual(await Promise.all(acks), [512, 512, 512, 512])
  }
  assert.equal(expected.size, 0)
  assert.equal((await q.storageStats()).ready, 0)
})

test('a repeated single or block turn cannot take another delivery after a separate ACK', async t => {
  for (const options of [{}, { url: undefined, shards: [url, url] }]) {
    for (const autoBatch of [false, true]) {
      const q = open(t, { ...options, autoBatch })
      await q.createConsumerGroup(1, 'g')
      for (let i = 0; i < 4; i++) await q.publishEvent(1, job())
      const { event } = await q.turnEvent(1, 'g', null)
      assert.equal(await q.ackEvent(1, 'g', event.receipt), true)
      assert.deepEqual(await q.turnEvent(1, 'g', event.receipt), { acknowledged: false, event: null })
      const blocks = await q.consumeEventBlocks(1, 'g', 1)
      assert.equal(await q.ackEventBlocks(1, 'g', blocks), 1)
      assert.deepEqual(await q.turnEventBlocks(1, 'g', blocks, 1), { acknowledged: 0, blocks: [] })
      assert.equal((await q.storageStats()).ready, 2)
    }
  }
})

test('stale page turns cannot claim more work on another shard', async t => {
  const q = open(t, { shards: [url, url], url: undefined })
  const routes = readShard => [1, 2].map(lane => ({ lane, scheduled: false, readShard }))
  for (const lane of [1, 2]) {
    await q.createConsumerGroup(lane, 'g')
    for (const shard of [0, 1]) {
      await q.publishEvents(lane, Array.from({ length: 32 }, () => job({ eventId: randomUUID().slice(0, 35) + shard })))
    }
  }
  const pages = await q.consumeEventPages('g', routes(0), 16)
  assert.equal(pages.length, 2)
  assert.equal(await q.ackEventPages('g', pages), 32)
  assert.deepEqual(await q.turnEventPages('g', pages, routes(1), 16), { acknowledged: 0, pages: [] })
  assert.equal((await q.storageStats()).ready, 96)
})

test('retiring a partial receipt never deletes a reused ID in a later frame', async t => {
  const completionGraceMs = 40
  const q = open(t, { completionGraceMs, persistentHistory: true })
  await q.createConsumerGroup(1, 'g')
  const events = Array.from({ length: 64 }, () => job())
  await q.publishEvents(1, events)
  const first = await q.consumeEventBlocks(1, 'g', 17)
  assert.equal(await q.ackEventBlocks(1, 'g', first), 17)
  await waitUntil(Date.now() + completionGraceMs)
  await q.maintainConsumerEvents()
  assert.equal(await q.ackEventBlocks(1, 'g', first), 0)
  const reused = events.slice(0, 17).map(e => job({ eventId: e.eventId }))
  assert.equal(await q.publishEvents(1, reused), 17)
  const tail = await q.consumeEventBlocks(1, 'g', 47)
  assert.equal(await q.ackEventBlocks(1, 'g', tail), 47)
  assert.equal(await q.publishEvents(1, reused), 0)
  const rows = await q.consumeEvents(1, 'g', 64)
  assert.deepEqual(rows.map(r => r.payload), reused.map(r => r.payload))
  assert.equal(await q.ackEvents(1, 'g', rows.map(r => r.receipt)), 17)
  assert.equal((await q.storageStats()).bodies, 0)
})

test('an expired partial claim does not invalidate sibling deliveries or retry attempts', async t => {
  const q = open(t)
  await q.createConsumerGroup(1, 'g', { ackTimeoutMs: 100 })
  await q.createConsumerGroup(1, 'other')
  const events = Array.from({ length: 64 }, () => job())
  await q.publishEvents(1, events)
  const other = await q.consumeEventBlocks(1, 'other', 64)
  const first = await q.consumeEvents(1, 'g', 23)
  const ids = first.map(r => r.receipt)
  assert.equal(await q.ackEvents(1, 'g', ids.filter((_, i) => i % 2)), 11)
  await waitUntil(Math.max(...first.map(row => +row.ackDueAt)))
  await q.maintainConsumerEvents()
  const dead = await q.deadLetters(1, 'g')
  assert.equal(dead.length, 12)
  assert.equal(await q.ackEventBlocks(1, 'other', other), 64)
  for (const [i, row] of dead.entries()) {
    assert.equal(await (i % 2 ? q.redriveEvent(1, 'g', row.eventId) : q.discardEvent(1, 'g', row.eventId)), true)
  }
  const next = await q.consumeEvents(1, 'g', 64)
  const expected = events.slice(23).concat(dead.filter((_, i) => i % 2))
  assert.deepEqual(next.map(r => r.eventId).sort(), expected.map(r => r.eventId).sort())
  assert.equal(await q.ackEvents(1, 'g', ids.filter((_, i) => !(i % 2))), 0)
  assert.equal(await q.ackEvents(1, 'g', next.map(r => r.receipt)), 47)
  const { bodies, timers, ready } = await q.storageStats()
  assert.deepEqual([bodies, timers, ready], [0, 0, 0])
})

// Hold a request behind a pending write. Expire the local assignment after
// routing but before the actual send, without depending on timer scheduling.
async function handOff(q, read) {
  assert.deepEqual(q.assignedShards(), [0])
  const node = q.engine.nodes[0]
  const gate = Promise.withResolvers()
  node.batchGate = gate.promise
  const pending = read()
  await new Promise(resolve => setImmediate(resolve))
  q.engine.assignment.until = 0
  node.batchGate = undefined
  gate.resolve()
  return pending
}

const pool = { url: undefined, shards: [url], workerGroup: 'pool', workerLeaseMs: 60000 }

test('a missing script cannot restart a claim on a shard that changed owners', async t => {
  const q = open(t, pool)
  await q.createConsumerGroup(1, 'g')
  await q.publishEvents(1, [job(), job(), job(), job()])
  const previous = await q.consumeEventBlocks(1, 'g', 2)
  const client = q.engine.nodes[0].client
  const send = client.sendCommand
  client.sendCommand = function () {
    client.sendCommand = send
    q.engine.assignment.until = 0
    return Promise.reject(new Error('NOSCRIPT test cache miss'))
  }
  const next = await q.turnEventBlocks(1, 'g', previous, 2)
  assert.deepEqual(next, { acknowledged: 2, blocks: [] })
  await q.refreshAssignment()
  assert.equal((await q.consumeEvents(1, 'g', 4)).length, 2)
})

test('the Bun drain acknowledges completed work on abort and leaves a failed batch outstanding', async t => {
  const q = new BunQueue({ url, namespace: namespace(), maintenanceIntervalMs: 0 })
  t.after(() => q.close())
  await q.createConsumerGroup(1, 'g')
  await q.publishEvents(1, Array.from({ length: 65 }, () => job()))
  const controller = new AbortController()
  const options = { signal: controller.signal, limit: 32 }
  assert.equal(await q.drainEventBlocks(1, 'g', () => controller.abort(), options), 32)
  let failed
  await assert.rejects(q.drainEventBlocks(1, 'g', blocks => {
    failed = blocks
    throw new Error('handler failed')
  }, { limit: 32 }), /handler failed/)
  const { timers, ready, history } = await q.storageStats()
  assert.deepEqual([timers, ready, history], [32, 1, 32])
  assert.equal(await q.ackEventBlocks(1, 'g', failed), 32)
  assert.equal(await q.drainEventBlocks(1, 'g', () => {}), 1)
})

for (const fastSingle of [false, true]) {
  test('a waiting single turn settles without claiming after handoff, fastSingle=' + fastSingle, async t => {
    const q = open(t, { ...pool, fastSingle, autoBatch: false, completionGraceMs: 0 })
    await q.createConsumerGroup(1, 'g')
    const [first, last] = [job(), job()]
    await q.publishEvent(1, first)
    await q.publishEvent(1, last)
    const { event } = await q.turnEvent(1, 'g', null)
    assert.equal(event.eventId, first.eventId)
    const next = await handOff(q, () => q.turnEvent(1, 'g', event.receipt))
    assert.equal(next.acknowledged, true)
    assert.equal(next.event, null)
    await q.refreshAssignment()
    assert.equal((await q.consumeEvent(1, 'g')).eventId, last.eventId)
  })
}

test('a waiting legacy turn settles without claiming after handoff', async t => {
  const q = open(t, pool)
  for (const value of ['first', 'last']) await q.enqueue(1, randomUUID(), value)
  const { message } = await q.turn(1, null)
  const next = await handOff(q, () => q.turn(1, message))
  assert.deepEqual(next, { acknowledged: true, message: null })
  await q.refreshAssignment()
  assert.equal((await q.turn(1, null)).message.payload, 'last')
})

test('a compact fanout turn settles every subscription after handoff', async t => {
  const fanoutGroups = ['mail', 'sms']
  const q = open(t, { ...pool, fanoutGroups, autoBatch: false, completionGraceMs: 0 })
  for (const group of fanoutGroups) await q.createConsumerGroup(1, group)
  const jobs = [job(), job()]
  for (const e of jobs) await q.publishEvent(1, e)
  const { event } = await q.turnFanout(1, null)
  assert.equal(event.eventId, jobs[0].eventId)
  const next = await handOff(q, () => q.turnFanout(1, event.receipt))
  assert.equal(next.acknowledged, true)
  assert.equal(next.event, null)
  await q.refreshAssignment()
  for (const group of fanoutGroups) {
    const rows = await q.consumeEvents(1, group, 2)
    assert.deepEqual(rows.map(row => row.eventId), [jobs[1].eventId])
  }
})

test('concurrent single turns keep each prior receipt when their shared read loses ownership', async t => {
  const q = open(t, pool)
  await q.createConsumerGroup(1, 'g')
  await q.publishEvents(1, Array.from({ length: 8 }, () => job()))
  const first = await q.consumeEvents(1, 'g', 4)
  const next = await handOff(q, () => Promise.all(first.map(row => q.turnEvent(1, 'g', row.receipt))))
  assert.deepEqual(next, Array(4).fill({ acknowledged: true, event: null }))
  await q.refreshAssignment()
  assert.equal((await q.consumeEvents(1, 'g', 8)).length, 4)
})

test('an event page turn can settle after handoff but cannot start a new lease', async t => {
  const q = open(t, pool)
  await q.createConsumerGroup(1, 'g')
  await q.publishEvents(1, Array.from({ length: 64 }, () => job()))
  const routes = [{ lane: 1, scheduled: false, readShard: 0 }]
  const pages = await q.consumeEventPages('g', routes, 32)
  const next = await handOff(q, () => q.turnEventPages('g', pages, routes, 32))
  assert.equal(next.acknowledged, 32)
  assert.equal(next.pages.length, 0)
  await q.refreshAssignment()
  assert.equal((await q.consumeEvents(1, 'g', 64)).length, 32)
})

for (const readyFanout of [false, true]) {
  test('a joint turn settles without claiming after handoff, readyFanout=' + readyFanout, async t => {
    const fanoutGroups = ['g', 'other']
    const q = open(t, { ...pool, fanoutGroups, readyFanout, completionGraceMs: 0 })
    for (const group of fanoutGroups) await q.createConsumerGroup(1, group)
    await q.publishEvents(1, Array.from({ length: 64 }, () => job()))
    const prior = readyFanout ? await q.consumeReadyFanoutPages(32) : (await q.consumeFanoutBlocks(1, 32)).blocks
    const next = await handOff(q, () => readyFanout
      ? q.turnReadyFanoutPages(prior, 32)
      : q.turnFanoutBlocks(1, prior, 32))
    assert.equal(next.acknowledged, 32)
    assert.equal((next.pages ?? next.blocks).length, 0)
    await q.refreshAssignment()
    const { blocks } = await q.consumeFanoutBlocks(1, 64)
    assert.equal(await q.ackFanoutBlocks(1, blocks), 32)
  })
}

test('a delivery reservation distinguishes pending, completed and independent destinations', async t => {
  const client = new Redis(url)
  t.after(() => client.disconnect())
  const name = namespace()
  const q = open(t, { namespace: name })
  await q.createConsumerGroup(1, 'g')
  await q.publishEvent(1, job())
  const event = await q.consumeEvent(1, 'g')
  const fence = createValkeyDeliveryFence(client, { namespace: name })
  const options = { namespace: name, lane: 1, group: 'g', mode: 'fenced', destination: 'mail', fence }
  const started = Promise.withResolvers()
  const pending = Promise.withResolvers()
  const keys = []
  const deliver = createDeliveryHandler(options, async (_, key) => {
    keys.push(key)
    started.resolve(key)
    await pending.promise
  })
  const sending = deliver(event)
  const key = await Promise.race([started.promise, sending])
  try {
    await assert.rejects(deliver(event), DeliveryUncertainError)
  } finally {
    pending.resolve()
    await sending
  }
  await fence.complete(key)
  await deliver(event)
  assert.deepEqual(keys, [key])
  const second = createDeliveryHandler({ ...options, destination: 'sms' }, (_, id) => keys.push(id))
  await second(event)
  assert.equal(keys.length, 2)
  assert.notEqual(keys[0], keys[1])
  assert.equal(await q.ackEvent(1, 'g', event.receipt), true)
})

test('a cached eligible-lane scan observes pause and resume across clients', async t => {
  const options = { namespace: namespace(), url: undefined, shards: [url] }
  const read = open(t, options)
  const write = open(t, options)
  const lanes = [0, 1, 2, 3, 4]
  for (const lane of lanes) {
    await write.createConsumerGroup(lane, 'g')
    await write.publishEvents(lane, [job(), job()])
    if (lane) await write.pauseConsumerGroup(lane, 'g')
  }
  const scan = { lanes, readShard: 0 }
  for (const lane of [0, 3]) {
    if (lane) {
      await write.pauseConsumerGroup(0, 'g')
      await write.resumeConsumerGroup(lane, 'g')
    }
    const hits = await read.readyEventLanes(lanes, 'g', { eligibleOnly: true })
    assert.deepEqual(hits, [{ lane: BigInt(lane), scheduled: false, readShard: 0 }])
    const pages = await read.consumeEventPages('g', scan)
    assert.deepEqual(pages.map(p => p.lane), [BigInt(lane)])
    assert.equal(await read.ackEventPages('g', pages), 2)
  }
})

test('automatic publishing splits at the byte boundary without mixing scheduled IDs', async t => {
  const q = open(t, { url: undefined, shards: [url, url], autoBatch: { maxBytes: 32 * 1024 * 1024 } })
  await q.createConsumerGroup(1, 'g')
  const half = 8 * 1024 * 1024 - 14
  const events = [Buffer.alloc(half, 1), Buffer.alloc(half, 2), Buffer.of(3)].map((payload, i) =>
    job({ payload, eventId: randomUUID().slice(0, 35) + '0', scheduledAt: new Date(1700000000000 + [0, 10, 5][i]) }))
  const publish = () => Promise.all(events.map(e => q.publishEvent(1, e)))
  assert.deepEqual(await publish(), [true, true, true])
  assert.equal((await q.storageStats()).bodies, 2)
  assert.deepEqual(await publish(), [false, false, false])
  const rows = await q.consumeEvents(1, 'g', 3, { scheduled: true, readShard: 0 })
  assert.equal(rows.length, 3)
  for (const event of events) {
    const row = rows.find(r => r.eventId === event.eventId)
    assert.deepEqual(row.scheduledAt, event.scheduledAt)
    assert.ok(row.payload.equals(event.payload))
  }
  assert.equal(await q.ackEvents(1, 'g', rows.map(r => r.receipt)), 3)
})

test('an actual worker handoff preserves outstanding receipts and the next worker gets only the tail', async t => {
  const options = { ...pool, namespace: namespace(), shards: [url, url] }
  const first = open(t, options)
  await first.createConsumerGroup(1, 'g')
  assert.deepEqual(first.assignedShards(), [0, 1])
  const events = Array.from({ length: 65 }, () => job({ eventId: randomUUID().slice(0, 35) + '1' }))
  await first.publishEvents(1, events)
  const route = { readShard: 1 }
  const blocks = await first.consumeEventBlocks(1, 'g', 32, route)
  const second = open(t, options)
  await second.warmup()
  assert.deepEqual(await first.refreshAssignment(), [0])
  assert.deepEqual(await second.refreshAssignment(), [1])
  assert.deepEqual(await first.turnEventBlocks(1, 'g', blocks, 32, route), { acknowledged: 32, blocks: [] })
  assert.deepEqual(await first.turnEventBlocks(1, 'g', blocks, 32, route), { acknowledged: 0, blocks: [] })
  const rows = await second.consumeEvents(1, 'g', 65)
  assert.deepEqual(rows.map(r => r.eventId), events.slice(32).map(e => e.eventId))
  assert.equal(await second.ackEvents(1, 'g', rows.map(r => r.receipt)), 33)
  await second.close()
  assert.deepEqual(await first.refreshAssignment(), [0, 1])
})

async function verifyTurns(sharded, completionGraceMs, groups, scheduled, limit, events) {
  const q = new Queue({
    ...(sharded ? { shards: [url] } : { url }),
    namespace: namespace(), maintenanceIntervalMs: 0, completionGraceMs
  })
  const options = sharded ? { scheduled, readShard: 0 } : { scheduled }
  try {
    for (let i = 0; i < groups; i++) await q.createConsumerGroup(1, 'g' + i)
    assert.equal(await q.publishEvents(1, events), events.length)
    const received = new Set()
    let previous = []
    for (let i = 0; i <= events.length; i++) {
      const { acknowledged, blocks } = await q.turnEventBlocks(1, 'g0', previous, limit, options)
      assert.equal(acknowledged, previous.reduce((sum, b) => sum + b.count, 0))
      if (i === 1) assert.deepEqual(await q.turnEventBlocks(1, 'g0', previous, limit, options),
        { acknowledged: 0, blocks: [] })
      if (!blocks.length) break
      for (const block of blocks) for (let j = 0; j < block.count; j++) {
        const source = events[block.payload(j)[0]]
        assert.equal(block.eventId(j), source.eventId)
        assert.deepEqual(block.scheduledAt, source.scheduledAt)
        assert.ok(!received.has(source.eventId))
        received.add(source.eventId)
      }
      previous = blocks
    }
    assert.equal(received.size, events.length)
    for (let i = 1; i < groups; i++) {
      const rows = await q.consumeEvents(1, 'g' + i, events.length, options)
      assert.equal(await q.ackEvents(1, 'g' + i, rows.map(r => r.receipt)), events.length)
    }
    const { ready, bodies, history, timers } = await q.storageStats()
    assert.deepEqual([ready, bodies, history, timers], [0, 0, completionGraceMs ? events.length : 0, 0])
    assert.equal(await q.publishEvents(1, events), completionGraceMs ? 0 : events.length)
  } finally {
    await q.close()
  }
}

for (const sharded of [false, true]) for (const scheduled of [false, true]) {
  for (const limit of [1, 2, 17, 32, 63, 64, 65, 89]) {
    test(`turns preserve every ID and scheduled time, sharded=${sharded}, scheduled=${scheduled}, limit=${limit}`, async () => {
      // Two full frames and a tail, with ties. Each case uses its own namespace.
      const events = Array.from({ length: 135 }, (_, i) => ({
        eventId: randomUUID(), type: 'file.created', payload: Buffer.of(i),
        scheduledAt: scheduled ? new Date(1700000000000 + (i * 7) % 121) : null
      }))
      for (const grace of [0, 60000]) {
        await Promise.all([1, 2, 8].map(groups => verifyTurns(sharded, grace, groups, scheduled, limit, events)))
      }
    })
  }
}

test('concurrent explicit pages keep whole-block ACKs with completion history', async t => {
  const q = open(t, { url: undefined, shards: [url], completionGraceMs: 60000 })
  await q.createConsumerGroup(1, 'g')
  const pages = Array.from({ length: 2 }, () => Array.from({ length: 25 }, () => job()))
  assert.deepEqual(await Promise.all(pages.map(page => q.publishEvents(1, page))), [25, 25])
  assert.equal((await q.storageStats()).bodies, 2)
  let previous = []
  for (const page of pages) {
    const result = await q.turnEventBlocks(1, 'g', previous, page.length)
    assert.equal(result.acknowledged, previous.length ? 25 : 0)
    assert.equal(result.blocks.length, 1)
    assert.equal(result.blocks[0].count, 25)
    previous = result.blocks
  }
  assert.equal(await q.ackEventBlocks(1, 'g', previous), 25)
  const { bodies, history } = await q.storageStats()
  assert.deepEqual([bodies, history], [0, 50])
  assert.equal(await q.publishEvents(1, pages.flat()), 0)
})

test('one idle background check covers all deadlines and still retries expired deliveries', async t => {
  for (const sharded of [false, true]) {
    const q = open(t, sharded ? { url: undefined, shards: [url] } : {})
    await q.createConsumerGroup(1, 'g', { ackTimeoutMs: 100, maxRetries: 1, retryDelayMs: 0 })
    const node = sharded ? q.engine.nodes[0] : q.engine
    const maintenance = () => sharded ? q.engine.maintainAssigned() : q.maintenance()
    const calls = []
    const run = node.run.bind(node)
    node.run = (op, ...params) => {
      calls.push(op)
      return run(op, ...params)
    }
    await maintenance()
    assert.equal(calls.length, 1)
    for (const [name, mask] of [['history', 1], ['timers', 1], ['groupTimers', 2],
      ['legacyTimers', 4], ['legacyHistory', 4]]) {
      const key = node.prefix + name
      await node.client.zadd(key, Date.now() + 60000, 'probe')
      assert.equal(await node.maintenanceDue(), 0)
      await node.client.zadd(key, 1, 'probe')
      assert.equal(await node.maintenanceDue(), mask)
      await node.client.zrem(key, 'probe')
    }
    const event = job()
    await q.publishEvent(1, event)
    const [claimed] = await q.consumeEvents(1, 'g', 1)
    assert.equal(claimed.eventId, event.eventId)
    await waitUntil(+claimed.ackDueAt)
    calls.length = 0
    await maintenance()
    assert.ok(calls.includes('e:sweep'))
    assert.equal((await q.storageStats()).ready, 1)
  }
})

test('concurrent empty polls share one fresh check without sharing deliveries', async t => {
  for (const options of [{}, { url: undefined, shards: [url] }, { readyFanout: true, fanoutGroups: ['g', 'peer'] }]) {
    const q = open(t, options)
    await q.createConsumerGroup(1, 'g')
    const node = q.engine.nodes?.[0] ?? q.engine
    const claim = () => q.consumeEvents(1, 'g', 16)
    await claim()
    const request = node.request.bind(node)
    let calls = 0
    node.request = (op, ...params) => {
      if (op === 'e:claim') calls++
      return request(op, ...params)
    }
    const poll = () => Promise.all(Array.from({ length: 4 }, claim))
    assert.ok((await poll()).every(page => page.length === 0))
    assert.equal(calls, 1)
    const jobs = Array.from({ length: 64 }, () => job())
    await q.publishEvents(1, jobs)
    const rows = (await poll()).flat()
    assert.equal(rows.length, 64)
    assert.deepEqual(new Set(rows.map(x => x.eventId)), new Set(jobs.map(x => x.eventId)))
    assert.equal(await q.ackEvents(1, 'g', rows.map(x => x.receipt)), 64)
    await claim()
    assert.ok((await poll()).every(page => page.length === 0))
    await assert.rejects(q.consumeEvents(1, 'missing', 16), /unknown consumer group/)
  }
})

test('legacy batch replies omit repeated headers but preserve mixed codecs, expiry and receipts', async t => {
  const q = open(t, { url: undefined, shards: [url] })
  const node = q.engine.nodes[0]
  const run = node.run.bind(node)
  const sizes = []
  node.run = async (op, ...params) => {
    const reply = await run(op, ...params)
    if (op === 'l:get') sizes.push(reply[1].map(([info]) => info.length))
    return reply
  }
  const ids = Array.from({ length: 66 }, () => randomUUID())
  const texts = ids.map((id, i) => i % 2 ? 'a'.repeat(4096) : id)
  assert.equal(await q.enqueueBatch(1, ids.slice(0, 65), texts.slice(0, 65), 60000), 65)
  await q.enqueue(1, ids[65], texts[65])
  const rows = await q.consumeBatch(1, 100)
  assert.deepEqual(rows.map(r => r.eventId), ids)
  assert.deepEqual(rows.map(r => r.payload), texts)
  assert.ok(rows.slice(0, 65).every(r => r.expiresAt?.getTime() === rows[0].expiresAt.getTime()))
  assert.equal(rows[65].expiresAt, null)
  assert.equal(await q.ackBatch(ids, rows.map(r => r.receipt)), 66)
  const bodies = texts.map(s => Buffer.from(s))
  await q.enqueueBlock(2, randomUUID(), bodies)
  const block = await q.consumeBlock(2, 100)
  for (const [i, body] of bodies.entries()) {
    assert.equal(block.eventId(i), null)
    assert.deepEqual(block.body(i), body)
  }
  assert.equal(await q.ackBlock(block), true)
  assert.ok(sizes[0].slice(1, 65).every(n => n <= 73))
  assert.ok(sizes[1].slice(1).every(n => n === 1))
})

test('a partial expiry sweep is not evidence that concurrent readers have no work', async t => {
  const q = open(t)
  await q.createConsumerGroup(1, 'g')
  const poll = () => q.consumeEvents(1, 'g', 2)
  assert.deepEqual(await poll(), [])
  const ttl = 150
  await q.publishEvents(1, Array.from({ length: 768 }, () => job()), ttl)
  const expiry = Date.now() + ttl
  const fresh = job()
  await q.publishEvent(1, fresh)
  await waitUntil(expiry)
  const rows = (await Promise.all(Array.from({ length: 6 }, poll))).flat()
  assert.deepEqual(rows.map(row => row.eventId), [fresh.eventId])
  assert.ok(await q.ackEvent(1, 'g', rows[0].receipt))
})

test('a one-item array read preserves the compact queue and separate ACKs', async t => {
  for (const scheduled of [false, true]) {
    const q = open(t, { autoBatch: false, fastSingle: true, completionGraceMs: 0 })
    await q.createConsumerGroup(1, 'g', { ackTimeoutMs: 60000 })
    const options = { scheduled, worker: 'reader' }
    const items = Array.from({ length: 3 }, () => job({ scheduledAt: scheduled ? new Date(1700000000000) : null }))
    for (const item of items) assert.ok(await q.publishEvent(1, item))
    const key = q.engine.prefix + 'single'
    const route = await q.engine.client.hget(key, 'p')
    assert.ok(route)
    for (const item of items) {
      const rows = await q.consumeEvents(1, 'g', 1, options)
      assert.equal(rows.length, 1)
      assert.equal(rows[0].eventId, item.eventId)
      assert.deepEqual(rows[0].payload, item.payload)
      assert.equal(await q.engine.client.hget(key, 'p'), route)
      assert.equal(await q.ackEvents(1, 'g', [rows[0].receipt]), 1)
    }
    assert.deepEqual(await q.consumeEvents(1, 'g', 1, options), [])
    await assert.rejects(q.consumeEvents(1, 'g', 1, { readShard: 5 }), /shard/i)
  }
})

test('a compact route with a future deadline needs no background sweep', async t => {
  const q = open(t, { autoBatch: false, fastSingle: true, completionGraceMs: 0 })
  await q.createConsumerGroup(1, 'g', { ackTimeoutMs: 60000 })
  await q.publishEvent(1, job())
  const client = q.engine.client
  assert.ok(await client.hget(q.engine.prefix + 'single', 'p'))
  assert.equal(await q.engine.maintenanceDue(), 0)
  await client.hset(q.engine.prefix + 'single', 'end', 1)
  assert.equal(await q.engine.maintenanceDue(), 1)
})

test('empty event checks respect invalid layouts and retained history between small batches', async t => {
  for (const options of [{}, { url: undefined, shards: [url] }]) {
    const q = open(t, options)
    await q.createConsumerGroup(1, 'g')
    const node = q.engine.nodes?.[0] ?? q.engine
    const key = node.prefix + 'state'
    await node.client.hset(key, '#bin', 'unknown')
    for (const run of [() => q.consumeEvents(1, 'g', 4), () => q.storageStats(), () => q.maintainConsumerEvents()])
      await assert.rejects(run, /unsupported ID layout/)
    await node.client.hdel(key, '#bin')
    const batch = Array.from({ length: 4 }, () => job())
    assert.equal(await q.publishEvents(1, batch), 4)
    const delivered = await q.consumeEvents(1, 'g', 4)
    assert.equal(await q.ackEvents(1, 'g', delivered.map(e => e.receipt)), 4)
    assert.equal(await q.publishEvents(1, batch), 0)
    const next = Array.from({ length: 16 }, () => job())
    assert.equal(await q.publishEvents(1, next), 16)
    const { ready, timers, history } = await q.storageStats()
    assert.deepEqual([ready, timers, history], [16, 0, 4])
  }
})

test('small full and partial claims charge the actual delivery count once', async t => {
  for (const options of [{}, { url: undefined, shards: [url] }]) {
    const q = open(t, options)
    const seconds = 2147483647
    await q.createGroup('customer:shared', 6, seconds)
    await q.attachGroup(1, 'customer:shared')
    await q.createConsumerGroup(1, 'g')
    const batch = Array.from({ length: 8 }, () => job())
    for (const start of [0, 4]) assert.equal(await q.publishEvents(1, batch.slice(start, start + 4)), 4)
    const received = []
    for (const n of [4, 2, 0]) {
      const rows = await q.consumeEvents(1, 'g', 4)
      assert.equal(rows.length, n)
      received.push(...rows.map(e => e.eventId))
      if (n) assert.equal(await q.ackEvents(1, 'g', rows.map(r => r.receipt)), n)
      assert.equal((await q.groupInfo('customer:shared')).used, BigInt(received.length))
    }
    assert.deepEqual(received, batch.slice(0, 6).map(e => e.eventId))
    assert.equal((await q.storageStats()).ready, 2)
  }
})
