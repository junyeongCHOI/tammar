import assert from 'node:assert/strict'
import { createHash, randomBytes, randomUUID } from 'node:crypto'
import { test as nodeTest } from 'node:test'
import { Queue } from '../dist/index.js'

const test = process.env.TAMMAR_TEST_CONTAINER === '1' ? nodeTest : nodeTest.skip

const key = 'customer:shared'
const group = 'workers'
const namespace = () => 'groups' + randomBytes(12).toString('hex')
const job = (scheduled = false) => ({
  eventId: randomUUID(), type: 'job', payload: randomBytes(32),
  scheduledAt: scheduled ? new Date(1700000000000) : null
})

function open(t, name = namespace(), sink) {
  const queue = new Queue({
    url: 'redis://127.0.0.1:6379', namespace: name, maintenanceIntervalMs: 0,
    retention: sink ? { sink } : undefined
  })
  t.after(() => queue.close())
  return queue
}

test('a paused group accepts jobs and outstanding ACKs, then resumes its sleeping lane', async t => {
  const q = open(t)
  await q.createGroup(key)
  await q.attachGroup(1, key)
  await q.createConsumerGroup(1, group)
  assert.equal((await q.groupHibernation(key)).afterSeconds, 3600)
  await q.setGroupHibernation(key, 0)
  await q.publishEvent(1, job())
  const first = await q.consumeEvent(1, group)
  await q.pauseGroup(key)
  assert.equal(await q.ackEvent(1, group, first.receipt), true)
  await q.maintainGroups()
  assert.equal((await q.groupHibernation(key)).sleeping, 1n)
  const pending = [job(), job(true)]
  assert.equal(await q.publishEvents(1, pending), 2)
  for (const scheduled of [false, true]) {
    assert.equal(await q.consumeEvent(1, group, { scheduled }), null)
  }
  await q.resumeGroup(key)
  await q.maintainGroups()
  assert.equal((await q.groupHibernation(key)).sleeping, 0n)
  for (const expected of pending) {
    const row = await q.consumeEvent(1, group, { scheduled: !!expected.scheduledAt })
    assert.equal(row.eventId, expected.eventId)
    assert.deepEqual(row.payload, expected.payload)
    assert.equal(await q.ackEvent(1, group, row.receipt), true)
  }
})

test('two clients share one exact claim limit across immediate and scheduled lanes', async t => {
  const name = namespace()
  const a = open(t, name)
  const b = open(t, name)
  const seconds = 2147483647
  await a.createGroup(key, 3, seconds)
  const routes = [[a, 1, false], [b, 9007199254740993n, true]]
  const pending = new Set()
  for (const [, lane, scheduled] of routes) {
    await a.attachGroup(lane, key)
    await a.createConsumerGroup(lane, group)
    const events = Array.from({ length: 4 }, () => job(scheduled))
    assert.equal(await a.publishEvents(lane, events), events.length)
    for (const event of events) pending.add(event.eventId)
  }
  async function race(expected) {
    const counts = await Promise.all(routes.map(async ([client, lane, scheduled]) => {
      const rows = await client.consumeEvents(lane, group, 4, { scheduled })
      for (const row of rows) assert.ok(pending.delete(row.eventId), 'duplicate or unexpected job')
      if (rows.length) {
        assert.equal(await client.ackEvents(lane, group, rows.map(r => r.receipt)), rows.length)
      }
      return rows.length
    }))
    assert.equal(counts[0] + counts[1], expected)
    assert.equal((await b.groupInfo(key)).used, BigInt(8 - pending.size))
  }
  await race(3)
  await race(0)
  await b.setGroupRate(key, 5, seconds)
  await race(2)
  await race(0)
  await a.setGroupRate(key, 8, seconds)
  await race(3)
  assert.equal(pending.size, 0)
})

test('fair consumption splits a shared limit and holds lanes without exactly one child', async t => {
  const q = open(t)
  const [alpha, beta, gamma] = ['customer:alpha', 'customer:beta', 'customer:gamma']
  await q.setQuota(key, 2147483647, 101)
  for (const child of [alpha, beta, gamma]) await q.createGroup(child)
  const lanes = [[10, [alpha]], [20, [beta]], [30, []], [40, [alpha, beta]], [50, [gamma]]]
  for (const [lane, children] of lanes) {
    await q.setLaneQuotas(lane, [key])
    await q.setLaneGroups(lane, children)
    await q.createConsumerGroup(lane, group)
    assert.equal(await q.publishEvents(lane, Array.from({ length: 120 }, () => job())), 120)
  }
  // Without charges, replacing a child applies at once.
  await q.configureFairConsume(key, [alpha, gamma])
  await q.configureFairConsume(key, [alpha, beta])
  async function drain(lane) {
    let n = 0
    for (let rows; (rows = await q.consumeEvents(lane, group, 64)).length; n += rows.length)
      assert.equal(await q.ackEvents(lane, group, rows.map(r => r.receipt)), rows.length)
    return n
  }
  assert.deepEqual([await drain(30), await drain(40), await drain(50)], [0, 0, 0])
  assert.deepEqual([await drain(10), await drain(20)].sort(), [50, 51])
})

test('an archive checkpoint survives a lost upload reply and prevents a second write', async t => {
  const name = namespace()
  const event = job()
  let uploaded
  const sink = {
    async writePage(page) {
      assert.equal(uploaded, undefined, 'duplicate upload')
      const [record] = await Array.fromAsync(page.records)
      assert.equal(record.id, event.eventId)
      assert.deepEqual(Buffer.from(record.payload), event.payload)
      const length = record.payload.length
      const checksumSHA256 = createHash('sha256').update(record.payload).digest('base64')
      const checkpoint = {
        bucket: 'test', key: page.id, length, checksumSHA256,
        sourceLength: length, sourceChecksumSHA256: checksumSHA256
      }
      await page.beforeUpload(checkpoint)
      uploaded = checkpoint
      throw new Error('lost upload reply')
    },
    async recoverPage(checkpoint) {
      assert.deepEqual(checkpoint, uploaded)
      return uploaded
    }
  }
  const q = open(t, name, sink)
  await q.createConsumerGroup(1, group)
  await q.createConsumerGroup(1, 'other')
  await q.setRetention({ kind: 'consumer', lane: 1, group }, { action: 'archive', afterMs: 0 })
  await q.publishEvent(1, event)
  await q.pauseConsumerGroup(1, group)
  await assert.rejects(q.maintainRetention(1), /lost upload reply/)
  const peer = open(t, name, sink)
  assert.equal((await peer.maintainRetention(1)).archived, 1)
  await peer.resumeConsumerGroup(1, group)
  assert.equal(await peer.consumeEvent(1, group), null)
  const row = await peer.consumeEvent(1, 'other')
  assert.equal(row.eventId, event.eventId)
  assert.equal(await peer.ackEvent(1, 'other', row.receipt), true)
})

test('detached lanes leave no binding behind in the group index', async t => {
  const { Redis } = await import('ioredis')
  const redis = new Redis('redis://127.0.0.1:6379')
  t.after(() => redis.disconnect())
  const name = namespace()
  const queue = open(t, name)
  await queue.createGroup('campaign:1')
  await queue.setQuota(key, 1, 1000)
  const fields = async () => (await redis.hkeys(`{tammar:${name}}:groups`)).filter(field => /^l\d/.test(field)).sort()
  for (let lane = 1; lane <= 50; lane++) {
    await queue.attachGroup(lane, 'campaign:1')
    await queue.setLaneQuotas(lane, [key])
    await queue.detachGroup(lane, 'campaign:1')
    await queue.setLaneQuotas(lane, [])
  }
  assert.deepEqual(await fields(), [])
  // An explicit empty lane still rejects a conflicting second declaration.
  await queue.createLane(99, [])
  await queue.createLane(99, [])
  await assert.rejects(queue.createLane(99, [key]), /Conflicting/)
  await queue.attachGroup(1, 'campaign:1')
  assert.deepEqual(await queue.laneGroups(1), ['campaign:1'])
  assert.deepEqual(await fields(), ['l1', 'l99'])
})
