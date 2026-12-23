import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import { test as nodeTest } from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { Redis } from 'ioredis'
import { Queue } from '../dist/index.js'

const test = process.env.TAMMAR_TEST_CONTAINER === '1' ? nodeTest : nodeTest.skip
const url = 'redis://127.0.0.1:6379'
const payload = Buffer.from('body')
const jobs = (count, extra) => Array.from({ length: count }, () => ({ eventId: randomUUID(), type: 'job', payload, ...extra }))

function setup(t, shards, options = {}) {
  const namespace = 'resilience' + randomBytes(8).toString('hex')
  const settings = { namespace, maintenanceIntervalMs: 0, ...options, ...shards > 1 ? { shards: Array(shards).fill(url) } : { url } }
  const open = extra => {
    const q = new Queue({ ...settings, ...extra })
    t.after(() => q.close())
    return q
  }
  const client = new Redis(url)
  t.after(() => client.disconnect())
  const lose = async () => {
    const keys = await client.keys(`{tammar:${namespace}*`)
    if (keys.length) await client.del(...keys)
  }
  return { q: open(), open, lose, client }
}

async function drain(q, lane, name) {
  let count = 0
  for (let rows; (rows = await q.consumeEvents(lane, name, 64)).length; count += rows.length)
    await q.ackEvents(lane, name, rows.map(row => row.receipt))
  return count
}

for (const shards of [1, 4]) {
  const calls = {
    publishEvents: q => q.publishEvents(1, jobs(64)),
    publishEvent: q => q.publishEvent(1, jobs(1)[0]),
    'an automatic batch': q => q.publishEvent(1, jobs(1)[0]),
    consumeEvent: q => q.consumeEvent(1, 'a'),
    consumeEvents: q => q.consumeEvents(1, 'a', 64),
    ...shards === 1 && { consumeEventPages: q => q.consumeEventPages('a', [{ lane: 1n, scheduled: false }], 64) },
    setConsumerRate: q => q.setConsumerRate(1, 'a', 100),
  }
  test(`every call recreates the client's groups after a total loss, ${shards} shards`, async t => {
    for (const [name, call] of Object.entries(calls)) {
      const { q, lose } = setup(t, shards, { autoBatch: name === 'an automatic batch' })
      await q.createConsumerGroup(1, 'a', { filters: ['job'], ackTimeoutMs: 1234 })
      await q.createConsumerGroup(2, 'b')
      await q.setConsumerFilters(1, 'a', ['job', 'other'])
      await q.pauseConsumerGroup(2, 'b')
      await q.publishEvents(1, jobs(8))
      await lose()
      await call(q)
      await drain(q, 1, 'a')
      assert.equal(await q.publishEvents(1, [{ ...jobs(1)[0], type: 'other' }]), 1, name)
      assert.equal(await drain(q, 1, 'a'), 1, name)
      assert.equal(await q.publishEvents(2, jobs(3)), 3)
      assert.equal(await drain(q, 2, 'b'), 0, 'still paused')
      await q.resumeConsumerGroup(2, 'b')
      assert.equal(await drain(q, 2, 'b'), 3)
      // A second loss works as well.
      await lose()
      assert.equal(await q.publishEvents(1, jobs(5)), 5, name)
    }
  })

  test(`concurrent calls all succeed after a total loss, ${shards} shards`, async t => {
    const { q, lose } = setup(t, shards)
    await q.createConsumerGroup(1, 'a')
    await lose()
    const counts = await Promise.all(Array.from({ length: 20 }, () => q.publishEvents(1, jobs(3))))
    assert.deepEqual(counts, Array(20).fill(3))
    assert.equal(await drain(q, 1, 'a'), 60)
  })

  test(`a deleted group stays deleted, ${shards} shards`, async t => {
    const { q, open } = setup(t, shards)
    await q.createConsumerGroup(1, 'a')
    await q.createConsumerGroup(2, 'b')
    await open().deleteConsumerGroup(1, 'a')
    await assert.rejects(q.publishEvents(1, jobs(1)), /no subscriber/)
    await assert.rejects(q.consumeEvents(1, 'a', 1), /unknown consumer group/)
  })

  test(`dead letters continue past one page, ${shards} shards`, async t => {
    const { q } = setup(t, shards)
    await q.createConsumerGroup(1, 'a')
    const expected = new Set()
    for (let i = 0; i < 3; i++) {
      const page = jobs(900)
      await q.publishEvents(1, page)
      for (let rows; (rows = await q.consumeEvents(1, 'a', 500)).length;) {
        for (const row of rows) expected.add(row.eventId)
        assert.equal(await q.failEvents(1, 'a', rows.map(row => row.receipt), 'broken'), rows.length)
      }
    }
    // Expired packets keep their letters in shared frames.
    const expiring = jobs(200)
    await q.publishEvents(1, expiring, 1)
    await delay(5)
    for (const { eventId } of expiring) expected.add(eventId)
    for (const limit of [1000, 137]) {
      const seen = []
      for (let page, last; (page = await q.deadLetters(1, 'a', limit, last)).length; last = page.at(-1)) seen.push(...page)
      const ids = new Set(seen.map(row => row.eventId))
      assert.equal(ids.size, seen.length, 'no letter twice')
      assert.equal(seen.length, [...expected].filter(id => ids.has(id)).length)
      assert.ok(seen.length >= 2700, String(seen.length))
      for (let i = 1; i < seen.length; i++) assert.ok(seen[i - 1].failedAt >= seen[i].failedAt)
    }
  })

  test(`large dead letters continue past the byte limit, ${shards} shards`, async t => {
    const { q } = setup(t, shards)
    await q.createConsumerGroup(1, 'a')
    const rows = Array.from({ length: 24 }, () => ({ eventId: randomUUID(), type: 'job', payload: randomBytes(4000000) }))
    for (const row of rows) await q.publishEvent(1, row)
    for (let row; (row = await q.consumeEvent(1, 'a'));) await q.failEvent(1, 'a', row.receipt, 'broken')
    const seen = []
    for (let page, last; (page = await q.deadLetters(1, 'a', 1000, last)).length; last = page.at(-1)) {
      assert.ok(page.length < 24)
      seen.push(...page.map(row => row.eventId))
    }
    assert.deepEqual(seen.sort(), rows.map(row => row.eventId).sort())
  })

  test(`a pool survives failing handlers and lost data, ${shards} shards`, async t => {
    const { q, lose } = setup(t, shards)
    await q.createConsumerGroup(1, 'a', { maxRetries: 2, retryDelayMs: 1 })
    const stop = new AbortController(), done = new Set(), errors = []
    let calls = 0
    const pool = q.runEventWorkers(1, 'a', event => {
      if (++calls % 3 === 0) throw new Error('broken')
      done.add(event.eventId)
    }, { signal: stop.signal, limit: 8, idleMs: 1, maxIdleMs: 5, onError: error => { errors.push(error) } })
    const first = jobs(100)
    await q.publishEvents(1, first)
    const settled = async count => { while (done.size + (await q.storageStats()).dead < count) await delay(5) }
    await settled(100)
    assert.ok(errors.length)
    assert.ok(errors.every(error => error instanceof AggregateError && error.errors[0].cause.message === 'broken'))
    await lose()
    done.clear()
    await q.publishEvents(1, jobs(50))
    await settled(50)
    stop.abort()
    await pool
  })
}

test('a throwing onError and invalid arguments stop the pool', async t => {
  const { q } = setup(t, 1)
  await q.createConsumerGroup(1, 'a')
  await q.publishEvents(1, jobs(1))
  const stop = new Error('stop')
  await assert.rejects(q.runEventWorkers(1, 'a', () => { throw new Error('broken') }, { onError: () => { throw stop } }), stop)
  await assert.rejects(q.runEventWorkers(1, 'a', () => {}, { limit: 0 }), RangeError)
  await assert.rejects(q.runEventWorkers(1, 'a', () => {}, { maxInFlight: 0 }), RangeError)
  await assert.rejects(q.runEventWorkers(1, ' a', () => {}), TypeError)
})

test('errors without onError go to onIdleError', async t => {
  const errors = []
  const { q } = setup(t, 1, { onIdleError: error => { errors.push(error) } })
  await q.createConsumerGroup(1, 'a')
  await q.publishEvents(1, jobs(1))
  const stop = new AbortController()
  await q.runEventWorkers(1, 'a', () => { stop.abort(); throw new Error('broken') }, { signal: stop.signal })
  assert.equal(errors.length, 1)
})

test('a pool never holds more than maxInFlight', async t => {
  const { q } = setup(t, 1)
  await q.createConsumerGroup(1, 'a')
  await q.publishEvents(1, jobs(300))
  const stop = new AbortController()
  let done = 0, most = 0, parallel = 0, active = 0
  const { ready } = await q.storageStats()
  assert.equal(ready, 300)
  const pool = q.runEventWorkers(1, 'a', async () => {
    parallel = Math.max(parallel, ++active)
    const stats = await q.storageStats()
    most = Math.max(most, stats.timers)
    active--
    if (++done === 300) stop.abort()
  }, { signal: stop.signal, min: 4, max: 4, limit: 16, maxInFlight: 40, concurrency: 16 })
  await pool
  assert.ok(most <= 40, String(most))
  assert.ok(parallel > 16 && parallel <= 40, String(parallel))
})
