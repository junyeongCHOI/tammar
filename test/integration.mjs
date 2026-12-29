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

test('concurrent single calls with different lifetimes and required groups share round trips', async t => {
  for (const config of [{}, { completionGraceMs: 0 }, { url: undefined, shards: [url, url] }]) {
    const q = open(t, config)
    for (const name of ['a', 'b']) await q.createConsumerGroup(1, name, { filters: ['file.*', name] })
    // One record takes the compact form and two subscribers share the other one.
    await q.createConsumerGroup(2, 'a')
    await q.warmup()
    const run = q.engine.run.bind(q.engine)
    let commands = 0
    q.engine.run = (...args) => { commands++; return run(...args) }
    const start = Date.now()
    const calls = Array.from({ length: 128 }, (_, i) => ({
      lane: 1 + i % 2, event: job({ eventId: generateShardId(i >> 1 & 1, 2), scheduledAt: i % 5 ? null : new Date(start - i) }),
      ttlMs: i % 4 ? 600000 + i : undefined, requiredGroups: i % 3 ? undefined : i % 2 ? ['a'] : ['b', 'a']
    }))
    const publish = call => q.publishEvent(call.lane, call.event, { ttlMs: call.ttlMs, requiredGroups: call.requiredGroups })
    assert.deepEqual(await Promise.all(calls.map(publish)), calls.map(() => true))
    assert.ok(commands <= 16, String(commands))
    assert.deepEqual(await Promise.all(calls.map(publish)), calls.map(() => false))

    // Each refusal belongs to one call.
    const bad = [
      [{ ...calls[1], ttlMs: 1 }, /./, false],
      [{ lane: 1, event: { ...calls[0].event, payload: Buffer.of(1) }, ttlMs: 5000 }, /conflicting event ID/],
      [{ lane: 1, event: job({ type: 'other' }), ttlMs: 5001 }, /no subscriber/],
      [{ lane: 1, event: job(), ttlMs: 5002, requiredGroups: ['missing'] }, missingGroup],
      [{ lane: 1, event: job(), ttlMs: 600000 }, /./, true]
    ]
    const results = await Promise.allSettled(bad.map(([call]) => publish(call)))
    for (const [i, [, reason, value]] of bad.entries()) {
      if (value === undefined) assert.match(results[i].reason.message, reason)
      else assert.equal(results[i].value, value)
    }

    calls.push(bad[4][0])
    for (const [lane, name] of [[1, 'a'], [1, 'b'], [2, 'a']]) {
      const pending = new Map(calls.filter(call => call.lane === lane).map(call => [call.event.eventId, call]))
      for (const scheduled of [false, true]) {
        for (let rows; (rows = await q.consumeEvents(lane, name, 100, { scheduled })).length;) {
          for (const row of rows) {
            const { event, ttlMs } = pending.get(row.eventId)
            assert.deepEqual(row.payload, event.payload)
            assert.deepEqual(row.scheduledAt, event.scheduledAt ?? null)
            if (!ttlMs) assert.equal(row.expiresAt, null)
            else if (event.scheduledAt) assert.equal(+row.expiresAt, +event.scheduledAt + ttlMs)
            else assert.ok(Math.abs(+row.expiresAt - start - ttlMs) < 10000)
            pending.delete(row.eventId)
          }
          assert.equal(await q.ackEvents(lane, name, rows.map(row => row.receipt)), rows.length)
        }
      }
      assert.equal(pending.size, 0)
    }
    const { ready, timers, bodies } = await q.storageStats()
    assert.deepEqual([ready, timers, bodies], [0, 0, 0])
  }
})

test('naming required groups keeps concurrent bulk calls in shared requests', async t => {
  const q = open(t, { url: undefined, shards: [url, url] })
  await q.createConsumerGroup(1, 'g')
  await q.warmup()
  const run = q.engine.run.bind(q.engine)
  let commands = 0
  q.engine.run = (...args) => { commands++; return run(...args) }
  const count = async options => {
    const pages = Array.from({ length: 20 }, () => Array.from({ length: 20 }, (_, i) =>
      job({ eventId: generateShardId(i % 2, 2), requiredGroups: options && i % 3 ? ['g'] : undefined })))
    commands = 0
    assert.deepEqual(await Promise.all(pages.map(page => q.publishEvents(1, page, options))), Array(20).fill(20))
    return commands
  }
  const plain = await count()
  assert.equal(await count({ requiredGroups: ['g'] }), plain)
  assert.equal(await count({}), plain)
})

test('small batches that require different groups share a request and fail on their own', async t => {
  for (const config of [{ url: undefined, shards: [url, url] }, { completionGraceMs: 0 }]) {
    const q = open(t, config)
    for (const name of ['a', 'b']) await q.createConsumerGroup(1, name)
    await q.warmup()
    const { writes } = q.engine
    const send = writes.send
    let commands = 0
    writes.send = (...args) => { commands++; return send(...args) }
    const guards = [undefined, ['a'], ['b'], ['a', 'b'], undefined, ['a']]
    const publish = names => Promise.allSettled(names.map(requiredGroups =>
      q.publishEvents(1, Array.from({ length: 4 }, () => job({ eventId: generateShardId(0, 2) })), { requiredGroups })))
    assert.deepEqual((await publish(guards)).map(result => result.value), guards.map(() => 4))
    assert.equal(commands, 1)
    const results = await publish([...guards, ['a', 'missing']])
    assert.match(results.pop().reason.message, missingGroup)
    assert.deepEqual(results.map(result => result.value), guards.map(() => 4))
    assert.equal((await q.consumeEvents(1, 'b', 1000)).length, 48)
  }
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

test('a conflicting single publish leaves the other calls of its automatic batch intact', async t => {
  for (const config of [{}, { completionGraceMs: 0 }, { url: undefined, shards: [url, url] },
    { fanoutGroups: ['g', 'h'], fanoutCoalesceMs: 25 }]) {
    const q = open(t, config)
    for (const name of ['g', 'h']) await q.createConsumerGroup(1, name)
    const original = job()
    assert.equal(await q.publishEvent(1, original), true)
    const events = Array.from({ length: 50 }, (_, i) => job({ scheduledAt: i % 2 ? new Date() : null }))
    const calls = [...events.slice(0, 25), { ...original, payload: Buffer.of(1) }, original, ...events.slice(25)]
    const results = await Promise.allSettled(calls.map(event => q.publishEvent(1, event)))
    assert.match(results[25].reason.message, /conflicting event ID/)
    assert.equal(results[26].value, false)
    assert.equal(results.filter(result => result.value).length, events.length)
    assert.equal(await q.publishEvents(1, events), 0)
    const ids = []
    for (const scheduled of [false, true]) {
      for (let rows; (rows = await q.consumeEvents(1, 'g', 100, { scheduled })).length;) ids.push(...rows.map(row => row.eventId))
    }
    assert.deepEqual(ids.sort(), [original, ...events].map(event => event.eventId).sort())
  }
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

test('a claim finds its own expired leases behind those of other groups', async t => {
  const q = open(t)
  const groups = ['a', 'b', 'c']
  for (const group of groups) await q.createConsumerGroup(1, group, { ackTimeoutMs: 200, maxRetries: 1, retryDelayMs: 0 })
  await q.publishEvents(1, Array.from({ length: 640 }, () => job()))
  for (const group of groups) assert.equal((await q.consumeEvents(1, group, 640)).length, 640)
  await waitUntil(Date.now() + 200)
  let left = 640
  while (left > 0) {
    const rows = await q.consumeEvents(1, 'c', 64)
    assert.ok(rows.length > 0)
    left -= await q.ackEvents(1, 'c', rows.map(row => row.receipt))
  }
})

const polls = {
  lanes: async q => (await q.readyEventLanes([1n], 'late')).length,
  'many lanes': async q => (await q.readyEventLanes(Array.from({ length: 16 }, (_, i) => BigInt(i + 1)), 'late')).length,
  routes: async q => (await q.consumeEventPages('late', [{ lane: 1n, scheduled: false }])).length,
  scan: async q => (await q.consumeEventPages('late', { lanes: Array.from({ length: 16 }, (_, i) => BigInt(i + 1)) })).length,
  joint: async q => (await q.consumeFanoutBlocks(1, 64)).fallback,
  dispatch: async q => (await q.consumeReadyFanoutPages(64)).length,
}
for (const [name, poll] of Object.entries(polls)) {
  test(`one poll finds expired leases behind those of other groups (${name})`, async t => {
    const joint = name === 'joint' || name === 'dispatch'
    const q = open(t, { completionGraceMs: 0, ...joint && { fanoutGroups: ['late', 'peer'], readyFanout: name === 'dispatch' } })
    const config = { ackTimeoutMs: 200, maxRetries: 1, retryDelayMs: 0 }
    await q.createConsumerGroup(2, 'other', { ...config, maxRetries: 0 })
    for (const group of joint ? ['late', 'peer'] : ['late']) await q.createConsumerGroup(1, group, config)
    await q.publishEvents(2, Array.from({ length: 640 }, () => job()))
    await q.publishEvents(1, Array.from({ length: 64 }, () => job()))
    assert.equal((await q.consumeEvents(2, 'other', 640)).length, 640)
    if (joint) assert.equal((await q.consumeFanoutBlocks(1, 64)).blocks.length, 1)
    else assert.equal((await q.consumeEvents(1, 'late', 64)).length, 64)
    await waitUntil(Date.now() + 200)
    assert.ok(await poll(q))
    let left = 64
    while (left > 0) {
      const rows = await q.consumeEvents(1, 'late', 64)
      assert.ok(rows.length > 0)
      left -= await q.ackEvents(1, 'late', rows.map(row => row.receipt))
    }
  })
}

for (const completionGraceMs of [0, 60_000]) {
  test(`an abandoned frame stays packed in the dead-letter queue (grace ${completionGraceMs})`, async t => {
    const q = open(t, { completionGraceMs })
    for (const group of ['done', 'late']) await q.createConsumerGroup(1, group, { ackTimeoutMs: 100 })
    const events = Array.from({ length: 64 }, () => job())
    await q.publishEvents(1, events)
    assert.equal(await q.ackEventBlocks(1, 'done', await q.consumeEventBlocks(1, 'done', 64)), 64)
    const rows = await q.consumeEvents(1, 'late', 64, { worker: 'w1' })
    const acked = rows.filter((_, i) => i % 3 === 0)
    const lost = rows.filter((_, i) => i % 3 !== 0)
    assert.equal(await q.ackEvents(1, 'late', acked.map(row => row.receipt)), acked.length)
    await waitUntil(Date.now() + 100)
    await q.maintainConsumerEvents()
    const { client, prefix } = q.engine
    // One shared frame. No event or delivery has a record of its own.
    const records = await client.hgetallBuffer(prefix + 'state')
    assert.deepEqual(Object.keys(records).filter(key => key.startsWith('d:')), [])
    assert.equal(Object.keys(records).filter(key => key.startsWith('P:')).length, 1)
    assert.equal((await q.storageStats()).timers, 0)

    const letters = await q.deadLetters(1, 'late')
    assert.deepEqual(letters.map(e => e.eventId).sort(), lost.map(e => e.eventId).sort())
    for (const letter of letters) {
      const row = lost.find(e => e.eventId === letter.eventId)
      assert.deepEqual([letter.reason, letter.worker, letter.attempt, letter.failedAt], ['ack_timeout', 'w1', 1, row.ackDueAt])
      assert.deepEqual(letter.payload, row.payload)
    }
    assert.equal(await q.ackEvents(1, 'late', lost.map(row => row.receipt)), 0)
    const ids = lost.map(row => row.eventId)
    assert.equal(await q.redriveEvents(1, 'late', ids.slice(0, 10)), 10)
    assert.equal(await q.discardEvents(1, 'late', ids.slice(10)), ids.length - 10)
    const again = await q.consumeEvents(1, 'late', 64)
    assert.deepEqual(again.map(e => e.eventId).sort(), ids.slice(0, 10).sort())
    assert.equal(await q.ackEvents(1, 'late', again.map(e => e.receipt)), 10)
    const { bodies, dead, ready, timers } = await q.storageStats()
    assert.deepEqual([bodies, dead, ready, timers], [0, 0, 0, 0])
    assert.equal(await q.publishEvents(1, events), completionGraceMs ? 0 : 64)
  })
}

for (const op of ['redriveEvents', 'discardEvents']) {
  for (const completionGraceMs of [0, 60_000]) {
    test(`${op} settles expired leases before maintenance and keeps the other group (grace ${completionGraceMs})`, async t => {
      const q = open(t, { completionGraceMs })
      for (const group of ['a', 'b']) await q.createConsumerGroup(1, group, { ackTimeoutMs: 50 })
      const events = Array.from({ length: 5 }, () => job())
      const ids = events.map(e => e.eventId)
      await q.publishEvents(1, events)
      // Only the failed events have records of their own when the call starts.
      const failed = ids.slice(0, 3)
      for (const { eventId, receipt } of await q.consumeEvents(1, 'b', 5)) {
        assert.ok(await (failed.includes(eventId) ? q.failEvent(1, 'b', receipt, 'bad') : q.ackEvent(1, 'b', receipt)))
      }
      await q.consumeEvents(1, 'a', 5)
      await waitUntil(Date.now() + 50)
      assert.equal(await q[op](1, 'a', ids), 5)
      const rows = await q.consumeEvents(1, 'a', 5)
      assert.equal(rows.length, op === 'redriveEvents' ? 5 : 0)
      if (rows.length) assert.equal(await q.ackEvents(1, 'a', rows.map(e => e.receipt)), 5)
      assert.deepEqual(await q.deadLetters(1, 'a'), [])
      assert.deepEqual((await q.deadLetters(1, 'b')).map(e => e.eventId).sort(), failed.toSorted())
      assert.equal(await q.discardEvents(1, 'b', ids), 3)
      assert.equal((await q.storageStats()).bodies, 0)
    })
  }
}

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

test('scheduled events published out of order leave no due frame waiting for a later event', async t => {
  for (const config of [{}, { url: undefined, shards: [url, url] }]) {
    const q = open(t, config)
    await q.createConsumerGroup(1, 'g')
    const now = Date.now()
    // Every other event is an hour away. Two calls of 512 fill eight due and eight later frames.
    const pages = [0, 1].map(page => Array.from({ length: 512 }, (_, i) => job({
      eventId: generateShardId(i >> 1 & 1, 2), scheduledAt: new Date(i % 2 ? now + 3600000 + i : now - 1000 - (i * 37 + page) % 512)
    })))
    assert.deepEqual(await Promise.all(pages.map(events => q.publishEvents(1, events))), [512, 512])
    assert.equal((await q.storageStats()).bodies, 16)
    const due = new Map(pages.flat().filter(event => event.scheduledAt < now).map(event => [event.eventId, event]))
    for (let rows; (rows = await q.consumeEvents(1, 'g', 100, { scheduled: true })).length;) {
      for (const row of rows) {
        assert.deepEqual(row.payload, due.get(row.eventId).payload)
        assert.deepEqual(row.scheduledAt, due.get(row.eventId).scheduledAt)
        due.delete(row.eventId)
      }
      assert.equal(await q.ackEvents(1, 'g', rows.map(row => row.receipt)), rows.length)
    }
    assert.equal(due.size, 0)
    assert.equal((await q.storageStats()).bodies, 8)
    assert.equal(await q.publishEvents(1, pages[0].toReversed()), 0)
  }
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

test('a replay mixed with new events stores the new ones in shared frames', async t => {
  for (const config of [{}, { url: undefined, shards: [url, url] }]) {
    const size = config.shards ? 128 : 64
    const q = open(t, config)
    await q.createConsumerGroup(1, 'g')
    const page = (scheduled, width = 16) => Array.from({ length: size }, (_, i) => job({
      payload: randomBytes(width), eventId: generateShardId(i % 2, 2), scheduledAt: scheduled ? new Date(1700000000000 + i) : null
    }))
    const old = page()
    assert.equal(await q.publishEvents(1, old), size)
    const before = (await q.storageStats()).bodies
    const now = page(), later = page(true)
    // Replayed rows lead, trail and split the new ones. Both delivery modes keep their own frames.
    const mixed = [...old.slice(0, 5), ...now.slice(0, 40), ...later, ...old.slice(5, 9), ...now.slice(40), old.at(-1)]
    const changed = mixed.with(3, { ...mixed[3], payload: Buffer.of(1) })
    await assert.rejects(q.publishEvents(1, changed), /conflicting event ID/)
    assert.equal((await q.storageStats()).bodies, before)
    assert.equal(await q.publishEvents(1, mixed), 2 * size)
    const { bodies, ready } = await q.storageStats()
    assert.equal(bodies - before, size / 32)
    assert.equal(ready, 3 * size)
    assert.equal(await q.publishEvents(1, mixed), 0)

    // Large incompressible bodies stay separate but still share their delivery metadata.
    const large = page(false, 2048)
    const run = q.engine.run.bind(q.engine)
    const packs = []
    q.engine.run = async (op, args, ...rest) => {
      const result = await run(op, args, ...rest)
      if (op === 'e:pack' && args.separate && result === 1) packs.push(...args.ids)
      return result
    }
    assert.equal(await q.publishEvents(1, [...old.slice(0, 2), ...large]), size)
    assert.deepEqual(packs.sort(), large.map(event => event.eventId).sort())

    const pending = new Map([...old, ...now, ...later, ...large].map(event => [event.eventId, event]))
    for (const scheduled of [false, true]) {
      for (let rows; (rows = await q.consumeEvents(1, 'g', 100, { scheduled })).length;) for (const row of rows) {
        assert.deepEqual(row.payload, pending.get(row.eventId).payload)
        assert.deepEqual(row.scheduledAt, pending.get(row.eventId).scheduledAt)
        pending.delete(row.eventId)
      }
    }
    assert.equal(pending.size, 0)
  }
})

test('a batch of several event types is stored in shared frames, all or nothing on each shard', async t => {
  const start = Date.now() - 86400000
  for (const config of [{}, { completionGraceMs: 0 }, { url: undefined, shards: [url, url] }]) {
    for (const spread of [undefined, 1, 600000]) {
      const q = open(t, config)
      await q.createConsumerGroup(1, 'all')
      await q.createConsumerGroup(1, 'files', { filters: ['file.*'] })
      const types = ['file.created', 'file.removed', 'user.joined']
      const event = i => job({
        type: i === 77 ? 'user.left' : types[i % 3], eventId: generateShardId(i >> 1 & 1, 2),
        requiredGroups: i % 3 === 1 ? ['files'] : undefined, scheduledAt: spread && i % 5 ? new Date(start + (i * 7 % 97) * spread) : null
      })
      const page = Array.from({ length: 384 }, (_, i) => event(i))
      const publish = events => q.publishEvents(1, events, { requiredGroups: ['all'] })
      const missing = page.with(100, { ...page[100], requiredGroups: ['files', 'later'] })
      await assert.rejects(publish(missing), missingGroup)
      assert.equal((await q.storageStats()).ready, 0)
      assert.equal(await publish(page), page.length)
      const { bodies, ready } = await q.storageStats()
      // Every type and delivery mode starts a frame of its own. A record per event would leave 384 bodies.
      assert.ok(bodies <= (config.shards ? 18 : 12), String(bodies))
      assert.equal(ready, 384 + 256)

      // Bytes, times and types decide a retry, not the batch that carried it.
      assert.equal(await publish(page), 0)
      assert.equal(await publish(page.toReversed().slice(3, 200)), 0)
      assert.equal(await q.publishEvents(1, page.filter(row => row.type === types[1])), 0)
      assert.deepEqual(await Promise.all(page.slice(70, 90).map(row => q.publishEvent(1, row))), Array(20).fill(false))
      const added = Array.from({ length: 60 }, (_, i) => event(i))
      const mixed = [...page.slice(0, 50), ...added, ...page.slice(300)]
      for (const change of [{ type: types[2] }, { payload: Buffer.of(1) }, { scheduledAt: new Date(1) }]) {
        const changed = mixed.with(3, { ...mixed[3], ...change })
        await assert.rejects(publish(changed), /conflicting event ID/)
      }
      assert.equal((await q.storageStats()).ready, ready)
      assert.equal(await publish(mixed), added.length)
      assert.ok((await q.storageStats()).bodies <= bodies + (config.shards ? 12 : 6))

      for (const [name, rows] of [['all', [...page, ...added]], ['files', [...page, ...added].filter(row => row.type.startsWith('file.'))]]) {
        const pending = new Map(rows.map(row => [row.eventId, row]))
        for (const scheduled of [false, true]) {
          for (let page; (page = await q.consumeEvents(1, name, 50, { scheduled })).length;) {
            for (const row of page) {
              const { type, payload, scheduledAt } = pending.get(row.eventId)
              assert.deepEqual([row.type, row.payload, row.scheduledAt], [type, payload, scheduledAt])
              pending.delete(row.eventId)
            }
            assert.equal(await q.ackEvents(1, name, page.map(row => row.receipt)), page.length)
          }
        }
        assert.equal(pending.size, 0)
      }
      const left = await q.storageStats()
      assert.deepEqual([left.ready, left.timers, left.bodies], [0, 0, 0])
      assert.equal(await publish(page), config.completionGraceMs === 0 ? page.length : 0)
    }
  }
})

test('the first frame moves single events in every state to the binary layout', async t => {
  for (const config of [{}, { completionGraceMs: 0 }, { url: undefined, shards: [url, url], persistentHistory: true }]) {
    const q = open(t, config)
    const names = ['a', 'b']
    for (const name of names) await q.createConsumerGroup(1, name, { maxRetries: 1, retryDelayMs: 0 })
    const id = () => generateShardId(0, 2)
    const single = async scheduledAt => {
      const event = job({ eventId: id(), scheduledAt: scheduledAt ?? null })
      assert.equal(await q.publishEvent(1, event), true)
      return event
    }
    const claim = async (name, event) => {
      const [row] = await q.consumeEvents(1, name, 1)
      assert.equal(row.eventId, event.eventId)
      return row
    }
    const settled = await single()
    for (const name of names) assert.equal(await q.ackEvent(1, name, (await claim(name, settled)).receipt), true)
    const dead = await single()
    for (let i = 0; i < 2; i++) await q.failEvent(1, 'a', (await claim('a', dead)).receipt, 'broken')
    const held = await single()
    const receipt = (await claim('a', held)).receipt
    const retried = await single()
    await q.failEvent(1, 'a', (await claim('a', retried)).receipt, 'again')
    const later = await single(new Date(Date.now() - 1000))
    const waiting = await single()

    const { client, prefix } = q.engine.nodes?.[0] ?? q.engine
    const state = prefix + 'state'
    const page = Array.from({ length: 200 }, () => job({ eventId: id() }))
    assert.equal(await client.hget(state, '#bin'), null)
    assert.equal(await q.publishEvents(1, page), page.length)
    assert.equal(await client.hget(state, '#bin'), '2')
    assert.deepEqual((await client.hkeys(state)).filter(field => field.startsWith('s:')), [])

    // Live and retained IDs still reject a duplicate or a different event.
    const known = [dead, held, retried, later, waiting, ...(config.completionGraceMs === 0 ? [] : [settled])]
    for (const event of known) {
      assert.equal(await q.publishEvent(1, event), false)
      assert.equal(await q.publishEvents(1, [event, ...page]), 0)
      await assert.rejects(q.publishEvent(1, { ...event, payload: Buffer.of(1) }), /conflicting event ID/)
    }
    assert.equal(await q.ackEvent(1, 'a', receipt), true)
    assert.deepEqual((await q.deadLetters(1, 'a')).map(row => row.eventId), [dead.eventId])
    assert.equal(await q.redriveEvent(1, 'a', dead.eventId), true)
    const expected = { a: [dead, retried, waiting, ...page], b: [dead, held, retried, waiting, ...page] }
    for (const name of names) {
      const [due] = await q.consumeEvents(1, name, 64, { scheduled: true })
      assert.deepEqual([due.eventId, due.scheduledAt], [later.eventId, later.scheduledAt])
      assert.equal(await q.ackEvent(1, name, due.receipt), true)
      const pending = new Map(expected[name].map(event => [event.eventId, event.payload]))
      for (let rows; (rows = await q.consumeEvents(1, name, 64)).length;) {
        for (const row of rows) {
          assert.deepEqual(row.payload, pending.get(row.eventId))
          pending.delete(row.eventId)
        }
        assert.equal(await q.ackEvents(1, name, rows.map(row => row.receipt)), rows.length)
      }
      assert.equal(pending.size, 0)
    }
    const left = await q.storageStats()
    assert.deepEqual([left.ready, left.timers, left.bodies, left.dead], [0, 0, 0, 0])
  }
})

test('text frames and a large state keep the text layout', async t => {
  for (const fields of [['P:frame'], Array.from({ length: 4096 }, (_, i) => 'x:' + i)]) {
    const q = open(t)
    await q.createConsumerGroup(1, 'all')
    const events = Array.from({ length: 100 }, () => job())
    await q.publishEvent(1, events[0])
    const { client, prefix } = q.engine
    await client.hset(prefix + 'state', ...fields.flatMap(field => [field, '1']))
    assert.equal(await q.publishEvents(1, events), 99)
    assert.equal(await client.hget(prefix + 'state', '#bin'), null)
    await client.hdel(prefix + 'state', ...fields)
    assert.equal(await q.publishEvents(1, events), 0)
    assert.equal((await q.consumeEvents(1, 'all', 1000)).length, 100)
  }
})

test('many types and joint subscribers keep every event of a mixed batch', async t => {
  const groups = ['a', 'b']
  for (const count of [4, 40]) {
    const q = open(t, { fanoutGroups: groups })
    for (const name of groups) await q.createConsumerGroup(1, name)
    const events = Array.from({ length: 200 }, (_, i) => job({ type: 'job.' + i % count }))
    assert.equal(await q.publishEvents(1, events), events.length)
    assert.equal(await q.publishEvents(1, events), 0)
    const pending = new Map(events.map(event => [event.eventId, event]))
    if (count === 4) {
      for (let page; (page = (await q.consumeFanoutBlocks(1, 100)).blocks).length;) {
        for (const block of page) {
          for (let i = 0; i < block.count; i++) {
            assert.equal(block.type, pending.get(block.eventId(i)).type)
            assert.deepEqual(block.payload(i), pending.get(block.eventId(i)).payload)
            pending.delete(block.eventId(i))
          }
        }
        assert.equal(await q.ackFanoutBlocks(1, page), page.reduce((n, block) => n + block.count, 0))
      }
    } else {
      const rows = await q.consumeEvents(1, 'a', 1000)
      for (const row of rows) {
        assert.equal(row.type, pending.get(row.eventId).type)
        pending.delete(row.eventId)
      }
    }
    assert.equal(pending.size, 0)
  }
})

test('single calls that share a batch with a replay keep their own results and one frame', async t => {
  const q = open(t)
  await q.createConsumerGroup(1, 'g')
  const old = Array.from({ length: 10 }, () => job())
  await q.publishEvents(1, old)
  const before = (await q.storageStats()).bodies
  const calls = Array.from({ length: 40 }, (_, i) => i % 4 ? job() : old[i / 4])
  assert.deepEqual(await Promise.all(calls.map(event => q.publishEvent(1, event))), calls.map((_, i) => i % 4 > 0))
  assert.equal((await q.storageStats()).bodies, before + 1)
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

test('receipts of every subscription still count after the last one is done', async t => {
  const names = ['a', 'b', 'c']
  for (const order of ['abc', 'bca', 'cab']) {
    const q = open(t)
    for (const name of names) await q.createConsumerGroup(1, name)
    const events = Array.from({ length: 80 }, () => job())
    assert.equal(await q.publishEvents(1, events), 80)
    const held = {}
    for (const name of names) held[name] = (await q.consumeEvents(1, name, 80)).map(r => r.receipt)
    for (const name of order) assert.equal(await q.ackEvents(1, name, held[name]), 80)
    for (const name of names) {
      assert.equal(await q.ackEvents(1, name, held[name]), 80)
      assert.equal(await q.ackEvents(1, name, held[name].slice(0, 3)), 3)
      assert.equal(await q.ackEvents(1, name === 'a' ? 'b' : 'a', held[name]), 0)
    }
    assert.equal(await q.publishEvents(1, events), 0)
  }
})

test('unknown receipts and repeated single events next to new ones are counted right', async t => {
  const q = open(t)
  await q.createConsumerGroup(1, 'g')
  const events = Array.from({ length: 6 }, () => job())
  for (const event of events) assert.equal(await q.publishEvent(1, event), true)
  for (const event of events) assert.equal(await q.publishEvent(1, event), false)
  await assert.rejects(q.publishEvent(1, { ...events[0], payload: Buffer.of(1) }), /conflicting/)
  const ids = (await q.consumeEvents(1, 'g', 6)).map(r => r.receipt)
  const unknown = Array.from({ length: 64 }, () => randomUUID())
  assert.equal(await q.ackEvents(1, 'g', unknown), 0)
  assert.equal(await q.ackEvents(1, 'g', ids.slice(0, 4)), 4)
  assert.equal(await q.ackEvents(1, 'g', [...ids, ...unknown]), 6)
  assert.equal(await q.publishEvent(1, events[0]), false)
  await q.pauseConsumerGroup(1, 'g')
  assert.equal(await q.publishEvents(1, [job(), events[1]]), 1)
  assert.deepEqual(await q.consumeEvents(1, 'g', 64), [])
  await q.resumeConsumerGroup(1, 'g')
  assert.equal((await q.consumeEvents(1, 'g', 64)).length, 1)
})

test('events of several customers next to known, conflicting and expired ones', async t => {
  const q = open(t)
  await q.createConsumerGroup(1, 'g', { filters: ['a', 'b'] })
  const make = (key, extra) => job({ type: 'a', fairKey: key, ...extra })
  // Stored in a frame, by themselves and without a customer.
  const framed = Array.from({ length: 64 }, () => make('x'))
  const mixed = [make('k1'), make('k2', { type: 'b', cost: 3 }), job({ type: 'a' })]
  assert.equal(await q.publishEvents(1, framed), 64)
  assert.equal(await q.publishEvents(1, mixed), 3)
  assert.equal(await q.publishEvents(1, [...mixed, make('k3'), framed[7], make('k1')]), 2)
  assert.equal(await q.publishEvents(1, mixed), 0)
  for (const other of [mixed[1], framed[9]]) {
    await assert.rejects(q.publishEvents(1, [make('k4'), { ...other, payload: Buffer.of(1) }]), /conflicting/)
  }
  await assert.rejects(q.publishEvents(1, [make('k4'), make('k5', { type: 'c' })]), /no subscriber/)
  assert.equal((await q.storageStats()).ready, 69)
  // Two events that outlived their time before they were published go at once.
  const late = Array.from({ length: 2 }, (_, i) => make('k' + i, { scheduledAt: new Date(1_700_000_000_000 + i) }))
  assert.equal(await q.publishEvents(1, late, 1000), 2)
  assert.deepEqual((({ ready, timers }) => ({ ready, timers }))(await q.storageStats()), { ready: 69, timers: 0 })
  const got = [...await q.consumeEvents(1, 'g', 100, { fair: true }), ...await q.consumeEvents(1, 'g', 100)]
  assert.equal(new Set(got.map(e => e.eventId)).size, 69)
  assert.equal(got.find(e => e.eventId === mixed[1].eventId).cost, 3)
  assert.equal(await q.ackEvents(1, 'g', got.map(e => e.receipt)), 69)
  assert.equal((await q.storageStats()).bodies, 0)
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

test('processEvents reports a different reason for each failure in one request', async t => {
  const q = open(t)
  await q.createConsumerGroup(1, 'g')
  await q.publishEvents(1, Array.from({ length: 20 }, () => job()))
  for (let i = 0; i < 4; i++) await q.publishEvent(1, job())
  const send = q.engine.run.bind(q.engine)
  const sent = []
  q.engine.run = (op, ...rest) => { sent.push(op); return send(op, ...rest) }
  const seen = new Map()
  // A packed frame and single events. Two failures share a reason.
  await assert.rejects(q.processEvents(1, 'g', event => {
    if (seen.size % 4 === 3) return void seen.set(event.eventId, null)
    seen.set(event.eventId, 'reason ' + Math.floor(seen.size / 2))
    throw new Error(seen.get(event.eventId))
  }), AggregateError)
  assert.equal(seen.size, 24)
  assert.equal(sent.filter(op => op === 'e:fail').length, 1)
  const letters = await q.deadLetters(1, 'g')
  assert.equal(letters.length, 18)
  for (const letter of letters) assert.equal(letter.reason, seen.get(letter.eventId))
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
