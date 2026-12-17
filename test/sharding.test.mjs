import assert from 'node:assert/strict'
import { test } from 'node:test'
import { elasticacheServerless, shardIndex, shardSlots } from '../dist/index.js'
import { Assignment, validateAssignment } from '../dist/assignment.js'
import { batchIds, partition, scatter } from '../dist/shard-data.js'

test('routing uses the unsigned UUID suffix for all supported shard counts', () => {
  for (const suffix of [0, 0xff, 0x7fffffff, 0x80000000, 0xabcdefed, 0xffffffff]) {
    const id = '01234567-abcd-4000-8000-0000' + suffix.toString(16).padStart(8, '0')
    for (let shards = 1; shards <= 256; shards++) {
      assert.equal(shardIndex(id, shards), suffix % shards)
      assert.equal(shardIndex(id.toUpperCase(), shards), suffix % shards)
    }
  }
  assert.throws(() => shardIndex('invalid', 8), /UUID/)
})

test('generated IDs are UUIDv4s on the chosen shard', () => {
  for (const width of [1, 3, 16, 255, 256]) {
    for (const n of [1, 65]) {
      const ids = batchIds(width - 1, width, n)
      assert.equal(new Set(ids).size, n)
      for (const id of ids) {
        assert.match(id, /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/)
        assert.equal(shardIndex(id, width), width - 1)
      }
    }
  }
})

test('partitioning retains original positions for interleaved shard replies', () => {
  const route = i => i % 3
  assert.equal(partition([1, 4, 7], route), undefined)
  assert.deepEqual([...partition([1, 4, 7, 5, 3, 2, 10], route)], [
    [1, [0, 1, 2, 6]], [2, [3, 5]], [0, [4]]
  ])
})

test('a partial write waits for every shard and identifies each failure', async () => {
  const last = Promise.withResolvers()
  const writes = scatter([2, 5, 7], async shard => {
    if (shard === 5) return 'committed'
    if (shard === 7) await last.promise
    throw new Error('offline')
  })
  const result = assert.rejects(writes, error => {
    assert.ok(error instanceof AggregateError)
    assert.deepEqual(error.errors.map(e => e.message), ['Request failed on shard 2', 'Request failed on shard 7'])
    assert.ok(error.errors.every(e => e.cause.message === 'offline'))
    return true
  })
  await new Promise(resolve => setImmediate(resolve))
  last.resolve()
  await result
})

test('worker leases enforce UTF-8 byte limits and cannot override a pinned shard', () => {
  const workerGroup = 'é'.repeat(64)
  assert.doesNotThrow(() => validateAssignment({ workerGroup, workerLeaseMs: 300 }))
  assert.throws(() => validateAssignment({ workerGroup: workerGroup + 'x' }), /workerGroup/)
  assert.throws(() => validateAssignment({ workerGroup, readShard: 0 }), /readShard/)
  for (const workerLeaseMs of [299, 300.5, 300001, Infinity]) {
    assert.throws(() => validateAssignment({ workerGroup, workerLeaseMs }), RangeError)
  }
})

test('refreshes share a request and closing during a refresh releases ownership once', async () => {
  const requests = []
  const store = {
    membership(key, member, lease) {
      const reply = Promise.withResolvers()
      requests.push({ member, lease, resolve: reply.resolve })
      return lease ? reply.promise : Promise.resolve('')
    }
  }
  const worker = new Assignment(store, 4, { workerGroup: 'workers', workerLeaseMs: 6000 })
  const first = worker.refresh()
  assert.equal(worker.refresh(), first)
  requests[0].resolve('1,3')
  await first
  assert.deepEqual(worker.active, [1, 3])
  const next = worker.refresh()
  const closing = worker.close()
  await assert.rejects(worker.refresh(), /closed/)
  assert.equal(requests.length, 2)
  requests[1].resolve('2')
  await Promise.all([next, closing])
  await worker.close()
  assert.deepEqual(worker.active, [])
  assert.deepEqual(requests.map(r => r.lease), [6000, 6000, 0])
  assert.equal(new Set(requests.map(r => r.member)).size, 1)
})

test('logical shards cover the slot ring evenly after namespace rotation', () => {
  for (const count of [2, 3, 14, 32, 255, 256]) {
    const slots = shardSlots(count, 'jobs')
    assert.deepEqual(slots, shardSlots(count, 'jobs'))
    assert.equal(new Set(slots).size, count)
    const gaps = slots.map((slot, i) => (slots[(i + 1) % count] - slot + 16384) % 16384)
    assert.equal(gaps.reduce((sum, gap) => sum + gap), 16384)
    assert.ok(Math.max(...gaps) - Math.min(...gaps) <= 1)
  }
})

test('ElastiCache settings enforce TLS and primary writes', () => {
  const host = 'jobs.serverless.use1.cache.amazonaws.com'
  const primary = 'rediss://' + host + ':6379'
  assert.deepEqual(elasticacheServerless(primary, 3), {
    cluster: true, persistentHistory: true, shards: [primary, primary, primary]
  })
  assert.throws(() => elasticacheServerless('redis://' + host, 3), /TLS/)
  assert.throws(() => elasticacheServerless('rediss://' + host + ':6380', 3), /primary/)
})
