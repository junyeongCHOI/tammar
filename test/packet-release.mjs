import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { test as nodeTest } from 'node:test'
import { Queue } from '../dist/index.js'

const test = process.env.TAMMAR_TEST_CONTAINER === '1' ? nodeTest : nodeTest.skip

async function fixture(t, completionGraceMs, persistentHistory = false) {
  const q = new Queue({
    url: 'redis://127.0.0.1:6379', namespace: 'ack' + randomUUID(),
    maintenanceIntervalMs: 0, completionGraceMs, persistentHistory
  })
  t.after(() => q.close())
  await q.createConsumerGroup(1, 'g')
  const jobs = Array.from({ length: 192 }, (_, i) => ({
    eventId: randomUUID(), type: 'job', payload: Buffer.of(i)
  }))
  assert.equal(await q.publishEvents(1, jobs), 192)
  const rows = await q.consumeEvents(1, 'g', 192, { worker: 'worker "A"' })
  const ids = rows.map(row => row.receipt)
  assert.equal(ids.length, 192)
  return { q, jobs, ids }
}

for (const persistent of [false, true]) {
  test(`single and multi-frame ACKs keep replay history (persistent=${persistent})`, async t => {
    const { q, jobs, ids } = await fixture(t, 60000, persistent)
    await q.createConsumerGroup(1, 'other')
    const first = ids.slice(0, 64)
    assert.equal(await q.ackEvents(1, 'other', first), 0)
    assert.equal(await q.ackEvents(1, 'g', first), 64)
    assert.equal(await q.ackEvents(1, 'g', first), 64)
    assert.equal(await q.ackEvents(1, 'g', [first[52], first[1], first[11]]), 3)
    assert.equal(await q.ackEvents(1, 'other', first), 0)
    assert.equal(await q.engine.run('e:ack', {
      lane: '1', name: 'g', ids: [first[0].slice(0, 34) + '#64'], turn: true
    }), 0)
    const { history, bodies, timers } = await q.storageStats()
    assert.deepEqual([history, bodies, timers], [64, 2, 128])
    assert.equal(await q.ackEvents(1, 'g', ids.slice(64)), 128)
    assert.equal(await q.publishEvents(1, jobs), 0)
    await assert.rejects(q.publishEvent(1, { ...jobs[7], payload: Buffer.of(255) }), /conflicting/i)
    assert.equal(await q.ackEvents(1, 'g', ids), 192)
    const state = await q.storageStats()
    assert.deepEqual([state.history, state.bodies, state.timers], [192, 0, 0])
  })
}

test('a rejected turn leaves the first valid lease intact and zero-grace ACKs release only their own IDs', async t => {
  const { q, jobs, ids } = await fixture(t, 0)
  const frame = start => ids[start].slice(0, 34) + '#64'
  const result = await q.engine.run('e:claim', {
    lane: '1', name: 'g', limit: 64, expected: 128, seed: randomUUID(),
    ids: [frame(0), frame(0)], scheduled: false, decode: true
  })
  assert.equal(result, -4)
  assert.equal((await q.storageStats()).timers, 192)
  assert.equal(await q.ackEvents(1, 'g', ids.slice(0, 64)), 64)
  assert.equal(await q.ackEvents(1, 'g', ids.slice(0, 64)), 0)
  assert.equal(await q.publishEvents(1, jobs.slice(64)), 0)
  assert.equal(await q.publishEvents(1, jobs.slice(0, 64)), 64)
  assert.equal(await q.ackEvents(1, 'g', ids.slice(64)), 128)
  const last = await q.consumeEventBlocks(1, 'g', 64)
  assert.equal(await q.ackEventBlocks(1, 'g', last), 64)
  const { history, bodies, timers, ready } = await q.storageStats()
  assert.deepEqual([history, bodies, timers, ready], [0, 0, 0, 0])
  assert.equal(await q.publishEvents(1, jobs), 192)
})
