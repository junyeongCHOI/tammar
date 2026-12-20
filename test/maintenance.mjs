import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import { test as nodeTest } from 'node:test'
import { sdkScripts } from '../dist/engine.js'
import { Queue } from '../dist/index.js'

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
  await client.acl('SETUSER', namespace, 'reset', 'on', '>' + password, '~' + prefix + '*',
    '+evalsha', '+eval', '+time', '+hget', '+zrangebyscore', '+ping', '+quit')
  const q = new Queue({ namespace, url: `redis://${namespace}:${password}@127.0.0.1:6379`, maintenanceIntervalMs: 0 })
  try {
    assert.equal(await q.engine.maintenanceDue(), 0)
    await client.zadd(prefix + 'legacyHistory', 1, 'old')
    assert.equal(await q.engine.maintenanceDue(), 4)
    await client.zrem(prefix + 'legacyHistory', 'old')
    await client.acl('SETUSER', namespace, '+exists', '-zrangebyscore')
    assert.equal(await q.engine.maintenanceDue(), 7)
  } finally {
    await q.close()
    await client.acl('DELUSER', namespace)
  }
})

test('the standalone probe agrees with the SDK for mixed deadlines and a pending shard change', async t => {
  const q = open(t, { url: undefined, shards: [url, url] })
  await q.createConsumerGroup(1, 'g')
  const [first, other] = q.engine.nodes
  const { client, deadlineKeys, placement, prefix } = first
  const check = async expected => {
    assert.equal(await first.maintenanceDue(), expected)
    assert.equal(await client.eval(sdkScripts.sharded, deadlineKeys.length, ...deadlineKeys,
      'm:due', JSON.stringify({ layout: placement.layout })), expected)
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
