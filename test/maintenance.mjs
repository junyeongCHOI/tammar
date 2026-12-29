import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { test as nodeTest } from 'node:test'
import { Queue, generateShardId } from '../dist/index.js'
import { waitUntil } from './wait-until.mjs'

const test = process.env.TAMMAR_TEST_CONTAINER === '1' ? nodeTest : nodeTest.skip
const url = 'redis://127.0.0.1:6379'
const name = () => 'maintenance' + randomBytes(12).toString('hex')

function open(t, options = {}) {
  const q = new Queue({ url, namespace: name(), maintenanceIntervalMs: 0, ...options })
  t.after(() => q.close())
  return q
}

test('a cold deadline check loads only the probe and preserves the live single route', async t => {
  const q = open(t, { fastSingle: true, autoBatch: false, completionGraceMs: 0 })
  await q.createConsumerGroup(1, 'g')
  await q.publishEvent(1, { eventId: randomUUID(), type: 'job', payload: Buffer.from('body') })
  const { client, liveRoute } = q.engine
  assert.ok(liveRoute)
  const send = client.sendCommand.bind(client)
  let loaded
  client.sendCommand = (cmd, ...rest) => {
    if (cmd.args.at(-2) === 'm:due') {
      if (cmd.name === 'evalsha') throw new Error('NOSCRIPT cold probe')
      if (cmd.name === 'eval') loaded = cmd.args[0]
    }
    return send(cmd, ...rest)
  }
  await q.maintenance()
  assert.ok(loaded && loaded.length < 2048)
  assert.equal(q.engine.liveRoute, liveRoute)
})

test('the probe respects existing timer read permissions without requiring EXISTS', async t => {
  const namespace = name()
  const password = randomBytes(20).toString('hex')
  const admin = open(t, { namespace })
  await admin.warmup()
  const { client, prefix } = admin.engine
  // Each primary of a cluster keeps its own users.
  const acl = (...args) => Promise.all((client.nodes?.('master') ?? [client]).map(node => node.acl(...args)))
  await acl('SETUSER', namespace, 'reset', 'on', '>' + password, '~' + prefix + '*',
    '+evalsha', '+eval', '+time', '+hget', '+zrangebyscore', '+ping', '+quit', '+cluster|slots')
  const q = new Queue({ namespace, url: `redis://${namespace}:${password}@127.0.0.1:6379`, maintenanceIntervalMs: 0 })
  try {
    assert.equal(await q.engine.maintenanceDue(), 0)
    await client.zadd(prefix + 'legacyHistory', 1, 'old')
    assert.equal(await q.engine.maintenanceDue(), 4)
    await client.zrem(prefix + 'legacyHistory', 'old')
    await acl('SETUSER', namespace, '+exists', '-zrangebyscore')
    assert.equal(await q.engine.maintenanceDue(), 7)
  } finally {
    await q.close()
    await acl('DELUSER', namespace)
  }
})

test('the probe adds up mixed deadlines and reports a pending shard change', async t => {
  const q = open(t, { url: undefined, shards: [url, url] })
  await q.createConsumerGroup(1, 'g')
  const [first, other] = q.engine.nodes
  const { client, placement, prefix } = first
  const check = async expected => {
    assert.equal(await first.maintenanceDue(), expected)
    assert.equal(await other.maintenanceDue(), 0)
  }
  await client.hset(prefix + 'state', '#bin', '1')
  await check(1)
  await client.hset(prefix + 'state', '#bin', '2')
  await client.zadd(prefix + 'groupTimers', 1, 'group')
  await client.zadd(prefix + 'legacyHistory', 1, 'old')
  await check(6)
  await client.hset(prefix + 'groups', '#gate', '42')
  try { await check(7) }
  finally { await client.hset(prefix + 'groups', '#gate', placement.layout) }
})

test('legacy maintenance keeps independent limits for timers and history on each shard', async t => {
  const q = open(t, { url: undefined, shards: [url, url], persistentHistory: true })
  await q.createConsumerGroup(1, 'g')
  for (const { client, prefix } of q.engine.nodes) {
    for (const index of ['legacyTimers', 'legacyHistory']) {
      await client.zadd(prefix + index, 1, 'one', 2, 'two', Date.now() + 60000, 'future')
    }
  }
  assert.equal(await q.maintainLegacy(1), 4)
  for (const { client, prefix } of q.engine.nodes) {
    for (const index of ['legacyTimers', 'legacyHistory']) {
      assert.deepEqual(await client.zrange(prefix + index, 0, -1), ['two', 'future'])
    }
  }
  assert.equal(await q.maintainLegacy(8), 4)
  assert.equal(await q.maintainLegacy(8), 0)
})

test('a long run of expired leases does not hold back old history', async t => {
  const q = open(t, { autoBatch: false, completionGraceMs: 1, persistentHistory: true })
  await q.createConsumerGroup(1, 'g')
  const { client, prefix } = q.engine
  for (let i = 0; i < 20; i++) await q.publishEvent(1, { eventId: randomUUID(), type: 'job', payload: Buffer.from('x') })
  // One claim and one ACK. Further calls could sweep the first history entries.
  assert.equal(await q.ackEvents(1, 'g', (await q.consumeEvents(1, 'g', 20)).map(e => e.receipt)), 20)
  assert.equal(await client.zcard(prefix + 'history'), 20)
  await client.zadd(prefix + 'timers', ...Array.from({ length: 600 }, (_, i) => [1, '1:' + i]).flat())
  await waitUntil(Date.now() + 1)
  assert.equal(await q.maintainConsumerEvents(256), 256)
  assert.equal(await client.zcard(prefix + 'history'), 0)
  assert.equal(await client.zcard(prefix + 'timers'), 364)
})

test('an empty poll asks the later shards together before it claims', async t => {
  const q = open(t, { url: undefined, shards: Array(8).fill(url) })
  await q.createConsumerGroup(1, 'g')
  const claims = [], probes = []
  let asked = 0
  for (const [i, node] of q.engine.nodes.entries()) {
    const { run, mayClaim } = node
    node.run = function (op, ...rest) { if (op === 'e:claim') claims.push(i); return run.call(this, op, ...rest) }
    node.mayClaim = async function (route) {
      probes.push(++asked)
      try { return await mayClaim.call(this, route) } finally { asked-- }
    }
  }
  assert.deepEqual(await q.consumeEvents(1, 'g', 64), [])
  assert.equal(claims.length, 2)
  assert.deepEqual(probes, [1, 2, 1, 2, 3, 4])
})

test('one poll finds due work on any shard', async t => {
  const shards = Array(8).fill(url)
  const publish = async (q, shard, { scheduledAt = null, packed = false } = {}) => {
    const event = { eventId: generateShardId(shard, shards.length), type: 'job', payload: Buffer.from('body'), scheduledAt }
    if (packed) await q.publishEvents(1, [event])
    else await q.publishEvent(1, event)
    return event.eventId
  }
  const polls = {
    single: async q => (await q.consumeEvent(1, 'a'))?.eventId,
    page: async q => (await q.consumeEvents(1, 'a', 64))[0]?.eventId,
    scheduled: async q => (await q.consumeEvents(1, 'a', 64, { scheduled: true }))[0]?.eventId,
    joint: async q => (await q.consumeFanoutBlocks(1, 64)).blocks[0]?.eventId(0),
    fanout: async q => (await q.turnFanout(1, null)).event?.eventId,
    ready: async q => (await q.consumeReadyFanoutPages(64))[0]?.blocks[0]?.eventId(0),
  }
  for (const [name, poll] of Object.entries(polls)) for (const autoBatch of [false, true]) {
    const joint = ['joint', 'fanout', 'ready'].includes(name)
    if (joint && name !== 'fanout' && !autoBatch) continue
    const packed = joint && autoBatch
    const q = open(t, { url: undefined, shards, autoBatch, ...joint && {
      fanoutGroups: ['a', 'b'], readyFanout: name === 'ready', fastSingle: !autoBatch, completionGraceMs: 0,
    } })
    await q.createConsumerGroup(1, 'a')
    if (joint) await q.createConsumerGroup(1, 'b')
    for (let shard = 0; shard < shards.length; shard++) {
      const id = await publish(q, shard, { packed, scheduledAt: name === 'scheduled' ? new Date(Date.now() - 1000) : null })
      assert.equal(await poll(q), id, `${name} on shard ${shard}`)
      assert.equal(await poll(q), undefined)
    }
  }
  // An expired lease is due again without a separate sweep.
  const q = open(t, { url: undefined, shards })
  await q.createConsumerGroup(1, 'a', { ackTimeoutMs: 200, retryDelayMs: 0, maxRetries: 9 })
  for (let shard = 0; shard < shards.length; shard++) {
    const id = await publish(q, shard)
    assert.equal((await q.consumeEvents(1, 'a', 64))[0]?.eventId, id)
    await waitUntil(Date.now() + 210)
    const [again] = await q.consumeEvents(1, 'a', 64)
    assert.equal(again?.eventId, id, `lease on shard ${shard}`)
    assert.equal(await q.ackEvent(1, 'a', again.receipt), true)
  }
})

for (const cancellable of [false, true]) {
  test(`closing stops an archive sweep ${cancellable ? 'at once' : 'after its page'} and leaves the rest queued`, async t => {
    const namespace = name(), archived = new Set()
    let started, release, writes = 0
    const writing = new Promise(resolve => { started = resolve })
    const blocked = new Promise(resolve => { release = resolve })
    const sink = {
      async writePage({ records }, signal) {
        writes++
        const ids = Array.from(records, row => row.id)
        started()
        await (cancellable ? Promise.race([blocked, once(signal, 'abort').then(() => signal.throwIfAborted())]) : blocked)
        for (const id of ids) archived.add(id)
        return { key: 'page', checksumSHA256: 'checksum' }
      },
    }
    const errors = []
    const settings = { namespace, retention: { sink, pageSize: 16 }, onIdleError: error => errors.push(error) }
    const q = open(t, { ...settings, maintenanceIntervalMs: 10 })
    await q.createConsumerGroup(1, 'g', { required: true, ackTimeoutMs: 1 })
    const ids = Array.from({ length: 64 }, () => randomUUID())
    await q.publishEvents(1, ids.map(eventId => ({ eventId, type: 'job', payload: Buffer.from('body') })))
    await q.consumeEventBlocks(1, 'g', 64)
    await q.setRetention({ kind: 'dlq', lane: 1, group: 'g' }, { action: 'archive', afterMs: 0 })
    await writing
    const closing = q.close()
    if (!cancellable) release()
    await closing
    assert.equal(writes, 1)
    assert.equal(archived.size, cancellable ? 0 : 16)
    assert.deepEqual(errors, [])
    release()
    const peer = open(t, settings)
    await peer.maintainRetention()
    assert.deepEqual([...archived].sort(), ids.sort())
    assert.equal((await peer.storageStats()).dead, 0)
  })
}

test('one timer sweep clears every due policy, however many others are idle', async t => {
  for (const [policies, due] of [[24, 24], [150, 1]]) {
    const q = open(t, { url: undefined, shards: [url, url], completionGraceMs: 0 })
    const expire = async lane => {
      await q.publishEvents(lane, [0, 1].map(shard => ({ eventId: generateShardId(shard, 2), type: 'job', payload: Buffer.from('body') })))
      for (let count = 0; count < 2;) count += (await q.consumeEvents(lane, 'g', 8)).length
    }
    for (let lane = 1; lane <= policies; lane++) {
      await q.createConsumerGroup(lane, 'g', { required: true, ackTimeoutMs: 1 })
      await q.setRetention({ kind: 'dlq', lane, group: 'g' }, { action: 'discard', afterMs: 0 })
    }
    for (let i = 0; i < due; i++) await expire(policies - i)
    await waitUntil(Date.now() + 10)
    await q.maintainConsumerEvents()
    assert.equal((await q.storageStats()).dead, 2 * due)
    // A manual sweep keeps its page limit.
    assert.equal((await q.maintainRetention(1)).discarded, 1)
    await q.maintainRetentionTick()
    assert.equal((await q.storageStats()).dead, 0)
  }
})

test('quiet shards are checked less often, but on time for the next deadline', async t => {
  const q = open(t, { url: undefined, shards: Array(4).fill(url) })
  await q.createConsumerGroup(1, 'g', { ackTimeoutMs: 500, maxRetries: 1, retryDelayMs: 0 })
  let checks = 0
  for (const node of q.engine.nodes) {
    const { run } = node
    node.run = function (op, ...rest) { if (op === 'm:due') checks++; return run.call(this, op, ...rest) }
  }
  const tick = async until => {
    while (Date.now() < until) {
      await q.engine.maintainAssigned(20)
      await waitUntil(Date.now() + 5)
    }
  }
  await tick(Date.now() + 400)
  assert.ok(checks >= 4 && checks <= 4 * 7, `${checks} checks`)
  await q.publishEvent(1, { eventId: generateShardId(2, 4), type: 'job', payload: Buffer.from('body') })
  const claimed = await q.consumeEvent(1, 'g')
  // Nobody polls. The check that saw the lease returns when it expires.
  await tick(+claimed.ackDueAt + 30)
  assert.equal((await q.storageStats()).ready, 1)
  // A direct call never waits.
  checks = 0
  await q.engine.maintainAssigned()
  assert.equal(checks, 4)
})

test('a retention timer with nothing to do slows down until a policy changes', async t => {
  const q = open(t, { retention: {}, maintenanceIntervalMs: 10 })
  await q.createConsumerGroup(1, 'g', { required: true, ackTimeoutMs: 1 })
  let sweeps = 0
  const { json } = q.engine
  q.engine.json = function (op, ...rest) { if (op === 'r:next') sweeps++; return json.call(this, op, ...rest) }
  await waitUntil(Date.now() + 600)
  assert.ok(sweeps > 0 && sweeps < 15, `${sweeps} sweeps`)
  await q.publishEvent(1, { eventId: randomUUID(), type: 'job', payload: Buffer.from('body') })
  await q.consumeEvent(1, 'g')
  await waitUntil(Date.now() + 5)
  await q.setRetention({ kind: 'dlq', lane: 1, group: 'g' }, { action: 'discard', afterMs: 0 })
  const until = Date.now() + 2000
  while ((await q.storageStats()).bodies && Date.now() < until) await waitUntil(Date.now() + 10)
  assert.equal((await q.storageStats()).bodies, 0)
})

// Quiet polls start with a check. Counts what each shard is asked and what runs in full.
function quietly(q) {
  const calls = { claims: 0, sweeps: 0, checks: 0 }
  for (const node of q.engine.nodes) {
    const { run, mayClaim, maySweep } = node
    node.run = function (op, ...rest) {
      if (op === 'e:claim') calls.claims++
      if (op === 'e:sweep') calls.sweeps++
      return run.call(this, op, ...rest)
    }
    node.mayClaim = function (...args) { calls.checks++; return mayClaim.apply(this, args) }
    node.maySweep = function () { calls.checks++; return maySweep.call(this) }
  }
  return {
    rest() { for (const poll of q.engine.quiet.polls.values()) poll.from = 0 },
    async asks(work, expected) {
      Object.assign(calls, { claims: 0, sweeps: 0, checks: 0 })
      const result = await work()
      assert.deepEqual(calls, { claims: 0, sweeps: 0, checks: 0, ...expected })
      return result
    }
  }
}

for (const [label, count, readShard] of [['one shard', 1], ['a fixed shard', 4, 2], ['any of several shards', 4]]) {
  test('a quiet poll of ' + label + ' finds new work of every kind', async t => {
    const q = open(t, { url: undefined, shards: Array(count).fill(url), autoBatch: false })
    await q.createConsumerGroup(1, 'g', { ackTimeoutMs: 40, retryDelayMs: 1, maxRetries: 5 })
    const all = readShard === undefined ? count : 1
    const { rest, asks } = quietly(q)
    const reads = {
      now: () => q.consumeEvents(1, 'g', 64, { readShard }),
      blocks: async () => (await q.turnEventBlocks(1, 'g', [], 64, { readShard })).blocks,
      later: () => q.consumeEvents(1, 'g', 64, { readShard, scheduled: true }),
      fair: () => q.consumeEvents(1, 'g', 64, { readShard, fair: true }),
    }
    const publish = extra => q.publishEvent(1, {
      eventId: readShard === undefined ? randomUUID() : generateShardId(readShard, count), type: 'job', payload: Buffer.from('x'), ...extra })
    const drain = async (read, kind) => {
      let events = await read()
      assert.equal(events.length, 1, kind)
      await q.ackEvents(1, 'g', events.map(e => typeof e.receipt === 'function' ? e.receipt(0) : e.receipt))
    }
    const settle = async () => {
      for (const read of Object.values(reads)) assert.deepEqual(await read(), [])
      rest()
    }
    for (const [kind, extra] of [['now', {}], ['blocks', {}], ['later', { scheduledAt: new Date(Date.now() - 1) }], ['fair', { fairKey: 'k' }],
      ['fair', { fairKey: 'k', scheduledAt: new Date(Date.now() - 1) }]]) {
      await settle()
      for (const read of Object.values(reads)) assert.deepEqual(await asks(read, { checks: all }), [])
      await publish(extra)
      await drain(reads[kind], kind)
    }
    // An event for later is found once it is due, and an expired lease as soon as it ends.
    await settle()
    const due = Date.now() + 30
    await publish({ scheduledAt: new Date(due) })
    assert.deepEqual(await asks(reads.later, { checks: all }), [])
    await waitUntil(due + 2)
    await drain(reads.later, 'due')
    await publish()
    assert.equal((await reads.now()).length, 1)
    const ends = Date.now() + 45
    await settle()
    assert.deepEqual(await asks(reads.now, { checks: all }), [])
    await waitUntil(ends)
    let again = []
    for (let i = 0; i < 100 && !again.length; i++) { rest(); again = await reads.now() }
    assert.equal(again[0].attempt, 2)
  })
}

test('a quiet poll still reports a missing subscription and repairs a lost shard', async t => {
  const q = open(t, { url: undefined, shards: Array(2).fill(url) })
  const other = open(t, { url: undefined, shards: Array(2).fill(url), namespace: q.engine.nodes[0].prefix.slice(8).split('~')[0] })
  await q.createConsumerGroup(1, 'g')
  const { rest } = quietly(q)
  const read = readShard => q.consumeEvents(1, 'g', 1, { readShard })
  assert.deepEqual(await read(0), [])
  assert.deepEqual(await read(), [])
  rest()
  await other.deleteConsumerGroup(1, 'g')
  await assert.rejects(read(0), /unknown consumer group/)
  rest()
  await assert.rejects(read(), /unknown consumer group/)
})

test('a check gives way to claims while a pause holds the work back', async t => {
  const q = open(t, { url: undefined, shards: [url], autoBatch: false })
  await q.createConsumerGroup(1, 'g')
  const { rest, asks } = quietly(q)
  const read = () => q.consumeEvents(1, 'g', 1)
  await q.pauseConsumerGroup(1, 'g')
  await q.publishEvent(1, { eventId: randomUUID(), type: 'job', payload: Buffer.from('x') })
  assert.deepEqual(await read(), [])
  rest()
  assert.deepEqual(await asks(read, { checks: 1, claims: 1 }), [])
  assert.deepEqual(await asks(read, { claims: 1 }), [])
  await q.resumeConsumerGroup(1, 'g')
  assert.equal((await read()).length, 1)
})

test('a quiet sweep starts with a check and still finds what ends', async t => {
  const q = open(t, { url: undefined, shards: Array(2).fill(url), completionGraceMs: 20, persistentHistory: true })
  await q.createConsumerGroup(1, 'g', { ackTimeoutMs: 60_000 })
  const { rest, asks } = quietly(q)
  const sweep = () => q.maintainConsumerEvents()
  const id = generateShardId(1, 2)
  await asks(sweep, { sweeps: 2 })
  rest()
  await asks(sweep, { checks: 2 })
  await q.publishEvent(1, { eventId: id, type: 'job', payload: Buffer.from('x') })
  const [event] = await q.consumeEvents(1, 'g', 1, { readShard: 1 })
  await asks(sweep, { checks: 2 })
  await q.ackEvents(1, 'g', [event.receipt])
  const { client, prefix } = q.engine.nodes[1]
  assert.equal(await client.zcard(prefix + 'history'), 1)
  await waitUntil(Date.now() + 25)
  await asks(sweep, { checks: 2, sweeps: 1 })
  assert.equal(await client.zcard(prefix + 'history'), 0)
})
