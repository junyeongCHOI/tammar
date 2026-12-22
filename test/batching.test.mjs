import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Admission } from '../dist/admission.js'
import { AutoBatcher } from '../dist/auto-batch.js'
import { BufferedLane } from '../dist/buffered.js'
import { BulkBatcher } from '../dist/bulk.js'
import { FRAME_LIMIT, unpackBodies } from '../dist/arrays.js'
import { Engine, UnknownOutcomeError } from '../dist/engine.js'
import { claimedBlock } from '../dist/event-block.js'
import { Queue } from '../dist/index.js'
import { dueOrder } from '../dist/schedule.js'
import { shardIndex } from '../dist/shard-data.js'

const hex = n => (n >>> 0).toString(16).padStart(8, '0')
const uuid = (n, suffix = n) => hex(n) + '-abcd-4000-8000-0000' + hex(suffix)

test('plain publishes keep their wire shape and group requirements share one command per type', async t => {
  const q = new Queue({ url: 'redis://127.0.0.1:1', maintenanceIntervalMs: 0 })
  t.after(() => q.close())
  const calls = []
  q.engine.run = async (op, args) => {
    calls.push([op, args])
    return op === 'e:pack' ? 1 : args.items.map(() => 1)
  }
  const job = i => ({ eventId: uuid(i), type: 'job', payload: Buffer.of(i) })
  const batch = Array.from({ length: 512 }, (_, i) => job(i))
  assert.equal(await q.publishEvent(1, job(1)), true)
  assert.equal(await q.publishEvents(1, batch, 60_000), 512)
  assert.equal(await q.publishEvents(1, batch, { requiredGroups: [] }), 512)
  assert.deepEqual(calls.map(([op]) => op), ['e:publish', 'e:pack', 'e:pack'])
  for (const [, args] of calls) assert.equal('requiredGroups' in args, false)
  assert.equal(calls[0][1].items[0].length, 8)
  assert.equal(calls[1][1].ttl, 60_000)

  const names = ['b', 'a', 'a']
  const writes = [
    q.publishEvent(1, { ...job(1), requiredGroups: names }),
    q.publishEvent(1, job(2), { requiredGroups: ['a', 'b'] }),
    q.publishEvent(1, job(3)),
    q.publishEvent(1, job(4), { requiredGroups: ['a'] })
  ]
  names.length = 0
  await q.flush()
  assert.deepEqual(await Promise.all(writes), [true, true, true, true])
  assert.deepEqual(calls.slice(3).map(([op, args]) => [op, args.requiredGroups]), [
    ['e:pack', ['a', 'b']], ['e:publish', undefined]
  ])
  assert.deepEqual(calls[4][1].items.map(item => item.slice(8)), [[false, false], [['a'], false]])
  calls.length = 0
  batch[511].requiredGroups = ['b']
  await q.publishEvents(1, batch, { requiredGroups: ['a'], ttlMs: 100 })
  assert.equal(calls.length, 1)
  assert.equal(calls[0][0], 'e:pack')
  assert.deepEqual(calls[0][1].requiredGroups, ['a', 'b'])
  assert.equal(calls[0][1].ttl, 100)
})

test('malformed required groups fail before any publication', async t => {
  const q = new Queue({ url: 'redis://127.0.0.1:1', maintenanceIntervalMs: 0 })
  t.after(() => q.close())
  const event = { eventId: uuid(1), type: 'job', payload: Buffer.of(1) }
  let count = 0
  q.engine.run = async () => { count++; return [1] }
  for (const requiredGroups of ['a', null, {}, [''], [' x'], ['x\0y'], ['가'.repeat(43)], [42], Array(1)]) {
    await assert.rejects(q.publishEvent(1, { ...event, requiredGroups }), TypeError)
    await assert.rejects(q.publishEvents(1, [event], { requiredGroups }), TypeError)
    await assert.rejects(q.publishEvents(1, [{ ...event, requiredGroups }]), TypeError)
  }
  assert.equal(count, 0)
})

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

test('large automatic and multi-shard batches respect both frame limits and keep timestamps aligned', async () => {
  const part = Buffer.alloc(FRAME_LIMIT / 2 - 14, 5)
  const options = { maxBytes: FRAME_LIMIT * 2, maxWaitMs: 100 }
  const assertFrames = batch => {
    assert.deepEqual(batch.frames?.map(frame => frame.length), [FRAME_LIMIT, 25])
    assert.deepEqual(batch.frames.flatMap(frame => unpackBodies(frame)), [part, part, Buffer.of(9)])
    assert.deepEqual(batch.timestamps, [100, 110, 105])
    assert.deepEqual(batch.ids, [uuid(0), uuid(2), uuid(4)])
  }
  const auto = new AutoBatcher(options, async batch => {
    assertFrames(batch)
    return [true, false, true]
  }, true)
  const rows = [part, part, Buffer.of(9)]
  const times = [100, 110, 105]
  const tasks = rows.map((body, i) =>
    auto.push('event', 1, uuid(i * 2), body, new Date(times[i]), null, 'job'))
  const [result] = await Promise.all([Promise.all(tasks), auto.close()])
  assert.deepEqual(result, [true, false, true])

  // There is room for the last body but not the extra frame header.
  const maxBytes = FRAME_LIMIT - 15
  const sizes = []
  const tight = new AutoBatcher({ maxBytes }, async batch => {
    sizes.push((batch.frames ?? [batch.bodies]).reduce((n, frame) => n + frame.length, -20))
    return batch.ids.map(() => true)
  }, true)
  const requests = rows.map((body, i) => tight.push('event', 1, uuid(i), body, null, null, 'job'))
  await Promise.all([...requests, tight.close()])
  assert.deepEqual(sizes, [FRAME_LIMIT - 20, 5])

  // With 65 immediate rows, the last two already share a second frame.
  // Splitting the first must move the start of the scheduled frames as well.
  const bodies = [...rows, ...Array.from({ length: 64 }, (_, i) => Buffer.of(i))]
  const ids = bodies.map((_, i) => uuid(i * 2))
  const dates = new Array(65).concat(110, 105)
  const bulk = new BulkBatcher(options, 2, () => assert.fail('unexpected merged call'), async parts => {
    const batch = parts.get(0)
    assert.equal(batch.immediateFrames, 3)
    assert.deepEqual(batch.frames.map(frame => frame.readInt32BE(12)), [2, 61, 2, 2])
    assert.deepEqual(batch.frames.flatMap(frame => unpackBodies(frame)), bodies)
    assert.deepEqual(batch.timestamps, dates)
    assert.deepEqual(batch.ids, ids)
    assert.deepEqual(unpackBodies(parts.get(1).bodies), [Buffer.of(10)])
    return bodies.length + 1
  })
  const send = bulk.push(1, null, [...ids, uuid(1)], 'job', dates.concat(102),
    [...bodies, Buffer.of(10)], new Map([[0, ids.map((_, i) => i)], [1, [ids.length]]]))
  bulk.close()
  assert.equal(await send, bodies.length + 1)
})

test('mixed shard conflicts retry each original call with its own immediate and scheduled bodies', async () => {
  const retries = []
  const bulk = new BulkBatcher({}, 2, async (batch, checking) => {
    assert.equal(checking, true)
    if (new Set(batch.ids).size !== batch.ids.length) throw new Error('ERR duplicate ID in batch')
    return []
  }, async parts => {
    const rows = []
    for (const batch of parts.values()) {
      const bodies = (batch.frames ?? [batch.bodies]).flatMap(frame => unpackBodies(frame))
      batch.ids.forEach((id, i) => rows.push([id, batch.timestamps?.[i], bodies[i][0]]))
    }
    retries.push(rows)
    return retries.length === 1 ? 3 : 2
  })
  const push = n => bulk.push(1, null, [uuid(0), uuid(2 * n), uuid(2 * n + 1)], 'job', [0, undefined, n],
    [Buffer.of(0), Buffer.of(n), Buffer.of(10 + n)], new Map([[0, [0, 1]], [1, [2]]]))
  const tasks = [push(1), push(2)]
  bulk.close()
  assert.deepEqual(await Promise.all(tasks), [3, 2])
  assert.deepEqual(retries, [1, 2].map(n => [
    [uuid(2 * n), undefined, n], [uuid(0), 0, 0], [uuid(2 * n + 1), n, 10 + n]
  ]))
})

test('a conflicting ID rejects only its own call in an automatic batch', async () => {
  const stored = new Map()
  let lost
  const batcher = new AutoBatcher({ maxItems: 512, adaptive: true }, async batch => {
    const bodies = (batch.frames ?? [batch.bodies]).flatMap(frame => unpackBodies(frame, true))
    assert.equal(bodies.length, batch.ids.length)
    if (batch.ids.includes(uuid(77))) throw new Error('ERR conflicting event ID')
    if (batch.ids.includes(lost)) throw new Error('lost reply')
    return batch.ids.map((id, i) => {
      assert.equal(stored.has(id), false)
      stored.set(id, [bodies[i][0], batch.timestamps?.[i]])
      return true
    })
  }, true)
  const push = i => batcher.push('event', 1, uuid(i), Buffer.of(i), new Date(i), null, 'job')
  const results = Promise.allSettled(Array.from({ length: 200 }, (_, i) => push(i)))
  await assert.rejects(batcher.flush(), /Automatic batch failed/)
  for (const [i, result] of (await results).entries()) {
    if (i === 77) assert.match(result.reason.message, /conflicting event ID/)
    else assert.equal(result.value, true)
  }
  assert.equal(stored.size, 199)
  for (const [i, at] of stored.values()) assert.equal(i, at)

  // Only a refusal proves that nothing was written. An unconfirmed part is never sent again.
  stored.clear()
  lost = uuid(78)
  const partial = await Promise.allSettled(Array.from({ length: 80 }, (_, i) => push(i)))
  await batcher.close().catch(() => {})
  assert.equal(partial[0].value, true)
  assert.match(partial[77].reason.message, /conflicting event ID/)
  assert.match(partial[78].reason.message, /lost reply/)
  assert.equal(partial.filter(result => result.value).length, stored.size)
})

test('events alone in their window share commands and keep their own terms and results', async () => {
  const batches = []
  let refuse
  const batcher = new AutoBatcher({ maxItems: 32, maxWaitMs: 50 }, async batch => {
    const bodies = (batch.frames ?? [batch.bodies]).flatMap(frame => unpackBodies(frame, true))
    batches.push(batch.ids.length)
    if (refuse && batch.ids.includes(uuid(5))) throw refuse
    return batch.ids.map((id, i) => {
      const n = bodies[i].readUInt32BE()
      assert.equal(id, uuid(n))
      const { ttl, requiredGroups } = batch.each?.[i] ?? batch
      assert.equal(ttl, n % 3 ? 1000 + n : null)
      assert.deepEqual(requiredGroups, n % 2 ? ['g' + n] : undefined)
      assert.equal(batch.commonType ?? batch.types[i], 'job.' + n)
      assert.equal(batch.timestamps?.[i] ?? batch.dates?.[i]?.getTime(), n % 5 ? undefined : n)
      return n % 7 > 0
    })
  }, true)
  const publish = async count => {
    batches.length = 0
    const tasks = Array.from({ length: count }, (_, n) => {
      const body = Buffer.alloc(4)
      body.writeUInt32BE(n)
      return batcher.push('event', 1, uuid(n), body, n % 5 ? null : new Date(n), n % 3 ? 1000 + n : null, 'job.' + n, n,
        n % 2 ? ['g' + n] : undefined)
    })
    await batcher.flush().catch(() => {})
    return Promise.allSettled(tasks)
  }
  assert.deepEqual((await publish(100)).map(result => result.value), Array.from({ length: 100 }, (_, n) => n % 7 > 0))
  assert.deepEqual(batches, [32, 32, 32, 4])

  // A refusal wrote nothing. Find the event at fault without failing its neighbors.
  for (const message of ['conflicting event ID', 'no subscriber for event type', 'required consumer group missing or not subscribed']) {
    refuse = new Error('ERR ' + message)
    const results = await publish(8)
    assert.deepEqual(batches, [8, ...Array(8).fill(1)])
    assert.equal(results[5].reason, refuse)
    assert.deepEqual(results.toSpliced(5, 1).map(result => result.value), [false, true, true, true, true, true, false])
  }
  refuse = new Error('lost reply')
  assert.ok((await publish(8)).every(result => result.reason === refuse))
  assert.deepEqual(batches, [8])
})

test('a paired immediate and scheduled window is sent once, on flush and on the timer', async () => {
  for (const flush of [true, false]) {
    const admission = new Admission({ maxPending: 8, maxPendingBytes: 64 })
    const sent = []
    const batcher = new AutoBatcher({ maxWaitMs: 5 }, async batch => {
      sent.push(batch.ids.slice())
      return batch.ids.map(() => true)
    }, true, 1, admission, undefined, true, 25)
    const now = Date.now()
    // The first pair shares a type. The others find no partner in the same pass.
    const tasks = [
      batcher.push('event', 1, uuid(0), Buffer.of(0), null, null, 'job'),
      batcher.push('event', 1, uuid(1), Buffer.of(1), new Date(now), null, 'job'),
      batcher.push('event', 1, uuid(2), Buffer.of(2), new Date(now), null, 'other'),
      batcher.push('event', 1, uuid(3), Buffer.of(3), null, 1000, 'job')
    ]
    if (flush) await batcher.flush()
    assert.deepEqual(await Promise.all(tasks), [true, true, true, true])
    await batcher.flush()
    assert.deepEqual(sent, [[uuid(0), uuid(1)], [uuid(2)], [uuid(3)]])
    // Every reservation is returned exactly once.
    admission.reserve(8, 64)
    assert.throws(() => admission.reserve(1, 0), { code: 'TAMMAR_CAPACITY' })
    admission.release(8, 64)
    await batcher.close()
  }
})

test('merged scheduled calls are framed by due time while each call keeps its own count and rows', async () => {
  const batches = [], times = new Map(), own = new Map()
  let conflict = false
  const rows = batch => {
    const bodies = (batch.frames ?? [batch.bodies]).flatMap(frame => unpackBodies(frame))
    assert.equal(bodies.length, batch.ids.length)
    return batch.ids.map((id, i) => {
      const n = bodies[i].readUInt32BE()
      assert.equal(id, uuid(n))
      assert.equal(batch.timestamps?.[i], times.get(n))
      return n
    })
  }
  const bulk = new BulkBatcher({}, 2, async (batch, checking) => {
    if (checking) {
      batches.push(batch)
      if (conflict) throw new Error('ERR conflicting event ID')
    }
    return rows(batch).map(n => n % 3 > 0)
  }, async parts => {
    const seen = [...parts.values()].flatMap(rows)
    own.get(seen[0]).retried = seen.sort((a, b) => a - b)
    return seen.length
  })
  // The calls cover the same minute in a different order. Rows of a large call are also out of order among themselves.
  for (const [width, size] of [[8, 20], [2, 160]]) for (const immediate of [0, 1]) for (conflict of [false, true]) {
    batches.length = 0
    const calls = Array.from({ length: width }, (_, call) => {
      const ids = Array.from({ length: size + 4 * immediate }, (_, i) => call * 1000 + i)
      for (const [i, n] of ids.entries()) {
        times.set(n, i < size ? 1700000000000 + (i * 7 + call * 13) % 40 * 1000 : undefined)
        own.set(n, ids)
      }
      const body = n => { const data = Buffer.alloc(4); data.writeUInt32BE(n); return data }
      ids.result = bulk.push(1, null, ids.map(n => uuid(n)), 'job', ids.map(n => times.get(n)), ids.map(body),
        new Map([[0, ids.flatMap((_, i) => i % 2 ? [] : [i])], [1, ids.flatMap((_, i) => i % 2 ? [i] : [])]]))
      return ids
    })
    bulk.dispatchAll()
    for (const ids of calls) {
      assert.equal(await ids.result, conflict ? ids.length : ids.filter(n => n % 3 > 0).length)
      if (conflict) assert.deepEqual(ids.retried, [...ids])
    }
    assert.equal(batches.length, 2)
    for (const batch of batches) {
      const due = batch.timestamps.filter(at => at !== undefined)
      assert.equal(due.length, width * size / 2)
      assert.equal(batch.immediateFrames, immediate || undefined)
      assert.deepEqual(due, due.toSorted((a, b) => a - b))
    }
  }
})

test('due ordering keeps every row and leaves ordered batches alone', () => {
  for (const span of [67, 2 ** 22 - 3, 2 ** 22, 2 ** 42, 9e13]) {
    const times = Array.from({ length: 1000 }, (_, i) => i % 9 ? Math.floor((i * 389 % 1000) / 999 * span) : undefined)
    // Spans beyond 2^42 ms are ordered in steps of up to 23 ms.
    const at = i => times[i] === undefined ? -1 : span > 2 ** 42 ? Math.floor(times[i] / (span / 2 ** 42)) : times[i]
    for (const rows of [undefined, [...times.keys()].filter(i => i % 5)]) {
      const order = dueOrder(times, rows)
      assert.deepEqual(order, (rows ?? [...times.keys()]).toSorted((a, b) => at(a) - at(b) || a - b))
      if (span <= 2 ** 42) assert.equal(dueOrder(order.map(i => times[i])), undefined)
    }
    assert.equal(dueOrder(times.slice(0, 72)), undefined)
  }
})

test('bulk calls share a window only with the same required groups, also after a conflict', async () => {
  for (const conflict of [false, true]) {
    const checks = [], writes = [], retries = []
    const bulk = new BulkBatcher({}, 2, async (batch, checking) => {
      ;(checking ? checks : writes).push(batch.requiredGroups)
      if (conflict && checking) throw new Error('ERR conflicting event ID')
      return batch.ids.map(() => true)
    }, async parts => {
      let count = 0
      for (const batch of parts.values()) {
        retries.push(batch.requiredGroups)
        count += batch.ids.length
      }
      return count
    })
    const push = (n, guard) => bulk.push(1, null, [uuid(2 * n), uuid(2 * n + 1)], 'job', undefined,
      [Buffer.of(n), Buffer.of(n)], new Map([[0, [0]], [1, [1]]]), guard)
    const tasks = [push(1, ['a', 'b']), push(2), push(3, ['a', 'b']), push(4), push(5, ['a'])]
    bulk.close()
    assert.deepEqual(await Promise.all(tasks), Array(5).fill(2))
    const shared = [['a', 'b'], ['a', 'b'], undefined, undefined]
    assert.deepEqual(checks, shared)
    // A lone call checks and writes through the ordinary path.
    assert.deepEqual(writes, conflict ? [] : shared)
    assert.deepEqual(retries.sort(), conflict
      ? [['a'], ['a'], ...Array(4).fill(['a', 'b']), ...Array(4).fill(undefined)] : [['a'], ['a']])
  }
})

test('closing waits for accepted sends and releases shared capacity only after settlement', async () => {
  const admission = new Admission({ maxPending: 3, maxPendingBytes: 5 })
  const finish = Promise.withResolvers()
  const lane = new BufferedLane({
    closed: () => false, attach() {}, detach() {},
    send: () => finish.promise
  }, {}, admission)
  const auto = new AutoBatcher({}, async () => [true], true, 1, admission)
  const push = () => auto.push('event', 1, uuid(0), Buffer.alloc(2), null, null, 'job')
  const one = lane.enqueue(uuid(1), Buffer.alloc(3))
  const two = push()
  assert.throws(push, { code: 'TAMMAR_CAPACITY' })
  const closing = lane.close()
  await assert.rejects(lane.enqueue(uuid(2), Buffer.alloc(0)), /closed/)
  await auto.close()
  assert.equal(await two, true)
  assert.throws(() => admission.reserve(1, 3), { code: 'TAMMAR_CAPACITY' })
  finish.resolve([false])
  assert.equal(await one, false)
  await closing
  admission.reserve(3, 5)
})

test('a partial batch flushes automatically when no more jobs arrive', async () => {
  const batcher = new AutoBatcher({ maxItems: 64, maxWaitMs: 2 }, async () => [true])
  assert.equal(await batcher.push('event', 1, uuid(1), Buffer.of(1), null, null, 'job'), true)
  await batcher.close()
})

test('the default adaptive publisher releases a lone event and keeps a synchronous burst together', async () => {
  const batches = []
  const batcher = new AutoBatcher({}, async ({ ids }) => {
    batches.push(ids.slice())
    return ids.map(() => true)
  }, true)
  const push = i => batcher.push('event', 1, uuid(i), Buffer.of(i), null, null, 'job')
  const one = push(1)
  await Promise.resolve()
  assert.deepEqual(batches, [[uuid(1)]])
  assert.equal(await one, true)
  const burst = [push(2), push(3), push(4)]
  await Promise.resolve()
  assert.equal(batches.length, 1)
  await batcher.flush()
  assert.deepEqual(await Promise.all(burst), [true, true, true])
  assert.deepEqual(batches[1], [uuid(2), uuid(3), uuid(4)])
  await batcher.close()
})

test('an explicit wait window can still merge calls across microtasks', async () => {
  const sizes = []
  const batcher = new AutoBatcher({ maxWaitMs: 50 }, async ({ ids }) => {
    sizes.push(ids.length)
    return ids.map(() => true)
  }, true)
  const push = i => batcher.push('event', 1, uuid(i), Buffer.of(i), null, null, 'job')
  const first = push(1)
  await Promise.resolve()
  const second = push(2)
  await batcher.close()
  assert.deepEqual(await Promise.all([first, second]), [true, true])
  assert.deepEqual(sizes, [2])
})

test('buffered and multi-shard sends release idle callers and respect explicit waits', async () => {
  for (const options of [{}, { maxWaitMs: 50 }]) {
    const calls = []
    const lane = new BufferedLane({
      closed: () => false, attach() {}, detach() {},
      async send(ids) { calls.push(ids.length); return ids.map(() => true) }
    }, options)
    const bulk = new BulkBatcher(options, 2, () => assert.fail('unexpected merged call'), async parts => {
      calls.push(parts.size)
      return parts.size
    })
    const one = lane.enqueue(uuid(0), Buffer.of(0))
    const two = bulk.push(1, null, [uuid(1), uuid(2)], 'job', undefined,
      [Buffer.of(1), Buffer.of(2)], new Map([[0, [0]], [1, [1]]]))
    await Promise.resolve()
    assert.deepEqual(calls, options.maxWaitMs ? [] : [1, 2])
    await lane.close()
    bulk.close()
    assert.deepEqual(await Promise.all([one, two]), [true, 2])
    assert.deepEqual(calls, [1, 2])
  }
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

test('a turn rejects impossible per-lane ACK counts even when their sum matches', async t => {
  const q = new Queue({ url: 'redis://127.0.0.1:1', maintenanceIntervalMs: 0 })
  t.after(() => q.close())
  const routes = [1, 2].map(lane => ({ lane, scheduled: false }))
  const pages = routes.map(({ lane }) => ({
    lane, blocks: [claimedBlock(uuid(lane), [Buffer.of(lane)], 'job', 1, null, null, Date.now(), uuid(lane + 2))]
  }))
  const operations = []
  q.engine.run = async (op, args) => {
    operations.push(op)
    if (op !== 'e:ack') return []
    return args.lane === '1' ? 0 : 2
  }
  await assert.rejects(q.turnEventPages('g', pages, routes), /committed|outcome/i)
  assert.deepEqual(operations, ['e:ack', 'e:ack'])
  await assert.rejects(q.turnEventBlocks(2, 'g', pages[1].blocks, 1), UnknownOutcomeError)
  assert.deepEqual(operations, ['e:ack', 'e:ack', 'e:ack'])
})
