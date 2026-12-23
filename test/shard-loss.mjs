import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import { test as nodeTest } from 'node:test'
import { Redis } from 'ioredis'
import { Queue } from '../dist/index.js'

const test = process.env.TAMMAR_TEST_CONTAINER === '1' ? nodeTest : nodeTest.skip
const url = 'redis://127.0.0.1:6379'
const size = 4
const payload = Buffer.from('body')
const jobs = count => Array.from({ length: count }, () => ({ eventId: randomUUID(), type: 'job', payload }))

function setup(t, options = {}) {
  const settings = {
    shards: Array(size).fill(url), namespace: 'loss' + randomBytes(8).toString('hex'), maintenanceIntervalMs: 0, ...options,
  }
  const open = () => {
    const q = new Queue(settings)
    t.after(() => q.close())
    return q
  }
  const client = new Redis(url)
  t.after(() => client.disconnect())
  const q = open()
  // Lose every key of the given shards, as failed cache nodes would.
  const lose = async (...shards) => {
    for (const shard of shards) {
      const keys = await client.keys(q.engine.nodes[shard].prefix + '*')
      if (keys.length) await client.del(...keys)
    }
  }
  const configuration = async () => Promise.all(q.engine.nodes.map(async ({ prefix }) => ({
    groups: await client.hgetall(prefix + 'groups'), subscriptions: await client.hgetall(prefix + 'subscriptions'),
    members: await client.zrange(prefix + 'members', 0, -1), timers: await client.zrange(prefix + 'groupTimers', 0, -1),
  })))
  return { q, open, lose, configuration }
}

async function drain(q, lane, name) {
  const seen = []
  for (let rows; (rows = await q.consumeEvents(lane, name, 64)).length;) {
    seen.push(...rows.map(row => row.eventId))
    await q.ackEvents(lane, name, rows.map(row => row.receipt))
  }
  return seen.sort()
}

for (const [lost, name] of [[1, 'a shard'], [0, 'the primary shard']]) {
  for (const restarted of [false, true]) {
    test(`${restarted ? 'a restarted' : 'a running'} client restores ${name} from its peers`, async t => {
      const { q, open, lose } = setup(t)
      await q.createConsumerGroup(1, 'a')
      await q.createConsumerGroup(2, 'b', { filters: ['job'] })
      await q.publishEvents(1, jobs(64))
      const { ready } = await q.storageStats()
      await lose(lost)
      const client = restarted ? open() : q
      const added = jobs(64)
      assert.equal(await client.publishEvents(2, added), 64)
      assert.deepEqual(await drain(client, 2, 'b'), added.map(row => row.eventId).sort())
      assert.ok((await drain(client, 1, 'a')).length < ready)
      await client.createConsumerGroup(3, 'c')
      assert.equal(await client.publishEvents(3, jobs(8)), 8)
    })
  }
}

test('every ordinary call restores the shard that it needs', async t => {
  const calls = {
    publishEvent: q => q.publishEvent(1, jobs(1)[0]),
    publishEvents: q => q.publishEvents(1, jobs(32)),
    consumeEvent: q => q.consumeEvent(1, 'a'),
    consumeEvents: q => q.consumeEvents(1, 'a', 8),
    turnEventBlocks: q => q.turnEventBlocks(1, 'a', [], 64),
    consumeFanoutBlocks: q => q.consumeFanoutBlocks(1, 8),
    turnFanout: q => q.turnFanout(1, null),
    readyEventLanes: q => q.readyEventLanes([1n], 'a'),
    storageStats: q => q.storageStats(),
    groupInfo: q => q.groupInfo('customer:a'),
    setGroupRate: q => q.setGroupRate('customer:a', 10),
    maintainConsumerEvents: q => q.maintainConsumerEvents(),
  }
  const { q, lose } = setup(t, { fanoutGroups: ['a', 'b'] })
  await q.createGroup('customer:a', 100)
  await q.createConsumerGroup(1, 'a')
  await q.createConsumerGroup(1, 'b')
  for (const [name, call] of Object.entries(calls)) {
    await lose(0, 1)
    await assert.doesNotReject(async () => {
      for (let i = 0; i < size; i++) await call(q)
    }, name)
  }
})

test('losing every shard starts again without a restart', async t => {
  const { q, open, lose } = setup(t)
  const peer = open()
  await q.createConsumerGroup(1, 'a')
  await peer.warmup()
  await lose(0, 1, 2, 3)
  // Only the client that created the group can create it again.
  await assert.rejects(peer.publishEvent(1, jobs(1)[0]), /no subscriber/)
  await Promise.all([q.consumeEvents(1, 'a', 1), peer.createConsumerGroup(2, 'b')])
  const added = jobs(64)
  assert.equal(await peer.publishEvents(1, added), 64)
  assert.deepEqual(await drain(q, 1, 'a'), added.map(row => row.eventId).sort())
})

test('a restored shard keeps its settings without granting quota twice', async t => {
  for (const namespaceSlots of [false, true]) {
    const { q, open, lose, configuration } = setup(t, { namespaceSlots })
    const peer = open()
    await peer.warmup()
    await q.createGroup('customer:a', 42, 3600)
    await q.createGroup('customer:b', 40, 3600)
    await q.createGroup('customer:c')
    await q.createConsumerGroup(1, 'a', { capacity: 41, windowSeconds: 3600 })
    await q.createConsumerGroup(2, 'b')
    await q.setLaneGroups(1, ['customer:a'])
    await q.setLaneGroups(2, ['customer:b'])
    await q.pauseGroup('customer:c')
    await q.publishEvents(1, jobs(256))
    const seen = (await q.consumeEvents(1, 'a', 64)).length
    const before = await configuration()
    await lose(0, 2)
    // Concurrent clients agree on one copy.
    await Promise.all([q.publishEvents(1, jobs(256)), peer.publishEvents(1, jobs(256)), peer.setGroupRate('customer:b', 30, 3600)])
    assert.equal(await q.publishEvents(2, jobs(64)), 64)
    let admitted = 0
    for (let rows; (rows = await q.consumeEvents(1, 'a', 64)).length;) admitted += rows.length
    assert.ok(seen + admitted <= 41, `${seen} + ${admitted}`)
    const after = await configuration()
    for (const [i, row] of after.entries()) {
      assert.deepEqual(row.members, before[1].members)
      assert.deepEqual(row.timers, before[1].timers)
      assert.deepEqual(Object.keys(row.subscriptions).sort(), Object.keys(before[1].subscriptions).sort())
      for (const [field, value] of Object.entries(before[i].groups)) {
        if (field[0] !== 'q') continue
        const { capacity, slice, state, seconds } = JSON.parse(value)
        const now = JSON.parse(row.groups[field])
        if (field !== 'qcustomer:b') assert.deepEqual([now.capacity, now.slice], [capacity, slice], field)
        assert.deepEqual([now.state, now.seconds], [state, seconds], field)
      }
    }
    assert.equal((await q.groupInfo('customer:b')).capacity, 30n)
  }
})

test('losing the primary shard during an edit keeps the queue usable', async t => {
  for (const at of ['m:hold', 'g:rate']) {
    const { q, lose } = setup(t)
    await q.createGroup('customer:a', 40)
    await q.createConsumerGroup(1, 'a')
    const primary = q.engine.nodes[0], run = primary.run
    primary.run = async function (op, ...rest) {
      if (op === at) {
        primary.run = run
        await lose(0)
      }
      return run.call(this, op, ...rest)
    }
    await q.setGroupRate('customer:a', 20)
    assert.equal(primary.run, run)
    assert.equal(await q.publishEvents(1, jobs(64)), 64)
    assert.equal((await drain(q, 1, 'a')).length, 64)
    await q.setGroupRate('customer:a', 12)
    assert.equal((await q.groupInfo('customer:a')).capacity, 12n)
  }
})
