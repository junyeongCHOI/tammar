import assert from 'node:assert/strict'
import { test } from 'node:test'
import { AutoBatcher } from '../dist/auto-batch.js'
import { unpackBodies } from '../dist/arrays.js'
import { Engine, UnknownOutcomeError } from '../dist/engine.js'
import { shardIndex } from '../dist/shard-data.js'

const hex = n => (n >>> 0).toString(16).padStart(8, '0')
const uuid = (n, suffix = n) => hex(n) + '-abcd-4000-8000-0000' + hex(suffix)

test('mixed schedules and large lane IDs retain their original data and results', async () => {
  const lanes = [5, 5n + (1n << 32n), 5n - (1n << 32n), (1n << 63n) - 1n]
  const seen = new Set()
  const shards = 3
  const accept = i => i % 7 !== 0
  const batcher = new AutoBatcher({ maxItems: 512, adaptive: true }, async batch => {
    const rows = (batch.frames ?? [batch.bodies]).flatMap(frame => unpackBodies(frame, true))
    assert.equal(rows.length, batch.ids.length)
    return batch.ids.map((id, j) => {
      const n = rows[j].readUInt32BE()
      assert.equal(id, uuid(n))
      assert.equal(batch.shard, shardIndex(id, shards))
      assert.equal(batch.lane, lanes[n % 4])
      assert.equal(batch.commonType, 'job.' + (n % 2))
      assert.equal(batch.timestamps?.[j], n & 4 ? n : undefined)
      assert.equal(seen.has(n), false)
      seen.add(n)
      return accept(n)
    })
  }, true, shards)
  const payload = Buffer.alloc(4)
  const date = new Date(0)
  const tasks = Array.from({ length: 1600 }, (_, i) => {
    payload.writeUInt32BE(i)
    date.setTime(i)
    return batcher.push('event', lanes[i % 4], uuid(i), payload, i & 4 ? date : null, 60000, 'job.' + (i % 2))
  })
  await batcher.close()
  assert.deepEqual(await Promise.all(tasks), tasks.map((_, i) => accept(i)))
  assert.equal(seen.size, tasks.length)
})

test('repeated and colliding UUIDs keep independent insert results', async () => {
  for (const count of [1, 16, 17, 64, 65, 257, 999]) {
    const seen = new Set()
    const batcher = new AutoBatcher({ maxItems: 1000, adaptive: true }, async ({ ids }) => {
      assert.equal(new Set(ids).size, ids.length)
      return ids.map(id => {
        const inserted = !seen.has(id)
        seen.add(id)
        return inserted
      })
    }, true)
    const push = id => batcher.push('event', 1, id, Buffer.alloc(0), null, null, 'job')
    const ids = Array.from({ length: count }, (_, i) => uuid(i, 0xabcdef))
    const tasks = ids.map(push)
    tasks.push(push(ids.at(-1).toUpperCase()), push(ids[0]), push(uuid(count)))
    await batcher.close()
    assert.deepEqual(await Promise.all(tasks), [...Array(count).fill(true), false, false, true])
  }
})

test('a partial batch flushes automatically when no more jobs arrive', async () => {
  const batcher = new AutoBatcher({ maxItems: 64, maxWaitMs: 2 }, async () => [true])
  assert.equal(await batcher.push('event', 1, uuid(1), Buffer.of(1), null, null, 'job'), true)
  await batcher.close()
})

test('failed writes and malformed replies release capacity without reporting success', async () => {
  const first = Promise.withResolvers()
  const replies = [first.promise, [], [1], [true]]
  const batcher = new AutoBatcher({ maxItems: 1, maxPending: 1 }, async () => replies.shift())
  const push = i => batcher.push('event', 1, uuid(i), Buffer.of(i), null, null, 'job')
  const pending = push(1)
  assert.throws(() => push(2), { code: 'TAMMAR_CAPACITY' })
  first.reject(new Error('lost reply'))
  await assert.rejects(pending, /lost reply/)
  await assert.rejects(push(3), /result length/)
  await assert.rejects(push(4), /per-item/)
  assert.equal(await push(5), true)
  await batcher.close()
  assert.throws(() => push(6), /closed/)
})

function groupedAcks(t, reply) {
  const engine = new Engine({ url: 'redis://127.0.0.1:1', maintenanceIntervalMs: 0 })
  t.after(() => engine.close())
  const operations = []
  engine.request = async op => {
    operations.push(op)
    return op === 'e:acks' ? reply() : 2
  }
  const ack = i => engine.run('e:ack', {
    lane: String(i), name: 'workers', ids: [hex(i) + '-abcd-8000-8000-0000000000#2']
  })
  return { result: Promise.allSettled([ack(1), ack(2)]), operations }
}

test('grouped ACKs fall back to individual calls only after an explicit refusal', async t => {
  const { result, operations } = groupedAcks(t, () => -4)
  assert.deepEqual(await result, Array(2).fill({ status: 'fulfilled', value: 2 }))
  assert.deepEqual(operations, ['e:acks', 'e:ack', 'e:ack'])
})

test('an uncertain grouped ACK never triggers a second write', async t => {
  for (const reply of [() => 1, () => { throw new UnknownOutcomeError('e:acks', new Error('offline')) }]) {
    const { result, operations } = groupedAcks(t, reply)
    for (const row of await result) assert.ok(row.reason instanceof UnknownOutcomeError)
    assert.deepEqual(operations, ['e:acks'])
  }
})
