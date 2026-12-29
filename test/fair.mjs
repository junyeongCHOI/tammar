import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import { test as nodeTest } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import Redis from 'ioredis'
import { MemoryPersistenceStore, Queue } from '../dist/index.js'

const test = process.env.TAMMAR_TEST_CONTAINER === '1' ? nodeTest : nodeTest.skip
const url = 'redis://127.0.0.1:6379'
const lane = 7, group = 'workers'
const fair = { fair: true }

const job = (fairKey, cost, extra) => ({
  eventId: randomUUID(), type: 'job.run', payload: Buffer.from(fairKey ?? 'plain'), fairKey, cost, ...extra
})
const many = (n, key, cost, extra) => Array.from({ length: n }, () => job(key, cost, extra))
const keys = rows => rows.map(row => row.fairKey)
const count = rows => keys(rows).reduce((sums, key) => ({ ...sums, [key]: (sums[key] ?? 0) + 1 }), {})

// Tests of the exact order between events store each one on its own. The others also cover shared frames.
let strictFair = true
const both = (name, run) => {
  for (const mode of ['strict', 'bundled']) test(`${name}, ${mode}`, async t => {
    strictFair = mode === 'strict'
    try { await run(t) } finally { strictFair = true }
  })
}

async function open(t, options, consumer) {
  const namespace = 'fair' + randomBytes(12).toString('hex')
  const q = new Queue({ ...options?.shards ? {} : { url }, namespace, maintenanceIntervalMs: 0, strictFair, ...options })
  const redis = new Redis(url)
  t.after(async () => {
    await q.close()
    const found = await redis.keys('*tammar:' + namespace + '*')
    if (found.length) await redis.del(found)
    redis.disconnect()
  })
  await q.createConsumerGroup(lane, group, consumer)
  // Every key of the ring, over all shards.
  q.ring = async () => {
    const found = await redis.keys('*tammar:' + namespace + '*:fair*')
    return Object.fromEntries(await Promise.all(found.map(async key =>
      [key.slice(key.lastIndexOf(':') + 1), key.endsWith('fair') ? await redis.zcard(key) : await redis.hlen(key)])))
  }
  q.ringKey = async () => (await redis.keys('*tammar:' + namespace + '*:fair'))[0]
  // How many entries wait, a bundle being one.
  q.entries = async () => (await Promise.all((await redis.keys('*tammar:' + namespace + '*:ready')).map(key => redis.zcard(key))))
    .reduce((sum, size) => sum + size, 0)
  return q
}
const ack = (q, rows) => rows.length && q.ackEvents(lane, group, rows.map(row => row.receipt))
async function drain(q, limit = 100, options = fair) {
  const all = []
  for (let rows; (rows = await q.consumeEvents(lane, group, limit, options)).length;) {
    all.push(...rows)
    await ack(q, rows)
  }
  return all
}

for (const shards of [1, 4]) for (const read of [fair, {}]) {
  const key = read.fair && 'a'
  const name = `, ${shards} shards, ${key ? 'fair' : 'plain'} reads`
  const options = shards > 1 ? { shards: Array(shards).fill(url) } : undefined
  // Read inside one window.
  const claimed = async (q, limit) => {
    const all = []
    for (let i = 0; i < 40; i++) {
      const rows = await q.consumeEvents(lane, group, limit, read)
      all.push(...rows)
      await ack(q, rows)
    }
    return all
  }
  const spent = rows => rows.reduce((sum, row) => sum + (row.cost ?? 1), 0)

  both('a rate limit counts the cost of an event' + name, async t => {
    const modes = ['group', 'quota', 'customer'].flatMap(limited => [1, 100].map(limit => [limited, limit]))
    await Promise.all(modes.map(async ([limited, limit]) => {
      const q = await open(t, options, limited === 'group' ? { capacity: 100, windowSeconds: 86400 } : {})
      if (limited === 'quota') {
        await q.setQuota('customer:a', 86400, 100)
        await q.setLaneQuotas(lane, ['customer:a'])
      } else if (limited === 'customer') {
        await q.createGroup('customer:a', 100, 86400)
        await q.attachGroup(lane, 'customer:a')
      }
      await q.publishEvents(lane, many(40, key, 7))
      const rows = await claimed(q, limit)
      assert.equal(spent(rows), 98, `${limited} ${limit}`)
      assert.ok(rows.every(row => row.type === 'job.run' && row.cost === 7 && row.fairKey === (key || undefined)))
      assert.equal(Object.hasOwn(rows[0], 'fairKey'), !!key)
    }))
  })

  both('an event above the whole limit waits for an unused window' + name, async t => {
    const q = await open(t, options, { capacity: 10, windowSeconds: 1 })
    await q.publishEvents(lane, many(3, key, 25))
    const seen = []
    const start = performance.now()
    while (seen.length < 3 && performance.now() - start < 8000) {
      const rows = await q.consumeEvents(lane, group, 10, read)
      assert.ok(rows.length <= 1)
      if (rows.length) seen.push(performance.now())
      await ack(q, rows)
      await sleep(5)
    }
    assert.equal(seen.length, 3)
    assert.ok(seen[2] - seen[0] > 950, String(seen[2] - seen[0]))
  })
}

both('mixed costs share one limit with plain events and frames', async t => {
  const q = await open(t, undefined, { capacity: 200, windowSeconds: 86400 })
  await q.publishEvents(lane, many(64))
  await q.publishEvents(lane, many(3, undefined, 30))
  await q.publishEvents(lane, many(64))
  let total = 0, plain = 0
  for (let rows; (rows = await q.consumeEvents(lane, group, 1000)).length;) {
    total += rows.reduce((sum, row) => sum + (row.cost ?? 1), 0)
    plain += rows.filter(row => row.cost === undefined).length
    await ack(q, rows)
  }
  assert.equal(total, 200)
  assert.equal(plain, 110)
})

test('events with a cost reach every ordinary read', async t => {
  const reads = {
    consumeEvent: async q => { const row = await q.consumeEvent(lane, group); return row ? [row] : [] },
    consumeEventBlocks: async q => (await q.consumeEventBlocks(lane, group, 10)).map(block => ({ type: block.type })),
    consumeEventPages: async q => (await q.consumeEventPages(group, [{ lane: BigInt(lane), scheduled: false }], 10))
      .flatMap(page => page.blocks.map(block => ({ type: block.type }))),
  }
  for (const [name, read] of Object.entries(reads)) for (const autoBatch of [false, true]) {
    const q = await open(t, { autoBatch, compression: 'pack' })
    await Promise.all(many(3, undefined, 5).map(event => q.publishEvent(lane, event)))
    const rows = []
    for (let i = 0; i < 6; i++) rows.push(...await read(q))
    if (name === 'consumeEventPages' && !rows.length) rows.push(...await reads.consumeEventBlocks(q))
    assert.equal(rows.length, 3, name)
    assert.ok(rows.every(row => row.type === 'job.run' && (!row.cost || row.cost === 5)), name)
  }
  const q = await open(t, undefined, { maxRetries: 1, retryDelayMs: 0 })
  const at = new Date(Date.now() - 5)
  await q.publishEvents(lane, [job(undefined, 5, { scheduledAt: at }), job(undefined, 1)])
  const [row] = await q.consumeEvents(lane, group, 10, { scheduled: true })
  assert.equal(row.cost, 5)
  await q.failEvent(lane, group, row.receipt, 'broken')
  const [again] = await q.consumeEvents(lane, group, 10, { scheduled: true })
  assert.equal(again.attempt, 2)
  await q.failEvent(lane, group, again.receipt, 'broken')
  const [letter] = await q.deadLetters(lane, group)
  assert.deepEqual([letter.type, letter.cost, letter.fairKey], ['job.run', 5, undefined])
  assert.equal((await q.consumeEvents(lane, group, 10))[0].cost, undefined)
})

for (const compression of [undefined, false]) test('customers alternate however much one of them queued, compression ' + compression, async t => {
  const q = await open(t, { compression })
  const first = many(300, 'big')
  await q.publishEvents(lane, first)
  await q.publishEvents(lane, [...many(3, 'a'), ...many(3, '고객|2|b')])
  const rows = await q.consumeEvents(lane, group, 12, fair)
  assert.deepEqual(count(rows), { big: 6, a: 3, '고객|2|b': 3 })
  assert.equal(new Set(keys(rows.slice(0, 3))).size, 3)
  const [row] = rows.filter(row => row.fairKey === '고객|2|b')
  assert.equal(row.type, 'job.run')
  assert.equal(row.cost, 1)
  assert.equal(row.payload.toString(), '고객|2|b')
  await ack(q, rows)
  // A customer keeps its own order.
  const rest = await drain(q)
  const order = [...rows, ...rest].filter(row => row.fairKey === 'big').map(row => row.eventId)
  assert.deepEqual(order, first.map(event => event.eventId))
  assert.deepEqual(await q.ring(), {})
  assert.equal((await q.storageStats()).bodies, 0)
})

both('single reads alternate, and plain events stay separate', async t => {
  const q = await open(t)
  await Promise.all([...many(5, 'a'), ...many(5, 'b'), job(), job()].map(event => q.publishEvent(lane, event)))
  const seen = []
  for (let i = 0; i < 6; i++) seen.push((await q.consumeEvent(lane, group, fair)).fairKey)
  for (let i = 0; i < 6; i += 2) assert.notEqual(seen[i], seen[i + 1])
  const plain = await q.consumeEvents(lane, group, 100)
  assert.equal(plain.length, 2)
  assert.equal('fairKey' in plain[0], false)
})

test('shares follow the cost of each event', async t => {
  const q = await open(t)
  await q.publishEvents(lane, [...many(100, 'heavy', 10), ...many(400, 'light', 2)])
  const rows = await q.consumeEvents(lane, group, 120, fair)
  assert.deepEqual(count(rows), { heavy: 20, light: 100 })
  assert.equal(rows.find(row => row.fairKey === 'heavy').cost, 10)
  // The balance carries over between reads.
  const more = []
  for (let i = 0; i < 60; i++) more.push(...await q.consumeEvents(lane, group, 1, fair))
  assert.deepEqual(count(more), { heavy: 10, light: 50 })
})

test('an idle customer leaves its share to others and gains no credit', async t => {
  const q = await open(t)
  await q.publishEvents(lane, [...many(200, 'a'), ...many(1, 'b')])
  assert.deepEqual(count(await q.consumeEvents(lane, group, 100, fair)), { a: 99, b: 1 })
  await q.publishEvents(lane, many(100, 'b'))
  const next = count(await q.consumeEvents(lane, group, 40, fair))
  assert.ok(Math.abs(next.a - next.b) <= 2, JSON.stringify(next))
})

both('publishing one event at a time does not skip the ones that wait', async t => {
  const q = await open(t)
  await q.publishEvents(lane, many(50, 'steady', 1))
  let cost = 0
  for (let i = 0; i < 30; i++) {
    await q.publishEvent(lane, job('burst', 10))
    for (const row of await q.consumeEvents(lane, group, 1, fair)) if (row.fairKey === 'burst') cost += row.cost
  }
  assert.ok(cost <= 40, 'burst got ' + cost)
})

both('maxCost bounds a read, and a larger event is delivered alone', async t => {
  const q = await open(t)
  await q.publishEvents(lane, [...many(10, 'a', 30), ...many(10, 'b', 30)])
  const rows = await q.consumeEvents(lane, group, 100, { fair: true, maxCost: 100 })
  assert.equal(rows.length, 3)
  await drain(q)
  await q.publishEvents(lane, [job('a', 500), job('b', 1)])
  const sizes = []
  for (let i = 0; i < 2; i++) sizes.push((await q.consumeEvents(lane, group, 100, { fair: true, maxCost: 100 })).map(row => row.cost))
  assert.deepEqual(sizes.flat().sort(), [1, 500])
  assert.ok(sizes.every(read => read.length === 1))
  for (const options of [{ maxCost: 5 }, { fair: true, maxCost: 0 }, { fair: 1 }])
    await assert.rejects(async () => q.consumeEvents(lane, group, 1, options))
})

for (const how of ['release', 'fail', 'timeout']) test('work returned by ' + how + ' gives its cost back', async t => {
  const q = await open(t, undefined, { maxRetries: 3, retryDelayMs: 0, ackTimeoutMs: how === 'timeout' ? 40 : 60000 })
  await q.publishEvents(lane, [...many(20, 'a', 5), ...many(20, 'b', 5)])
  const rows = await q.consumeEvents(lane, group, 8, fair)
  const mine = rows.filter(row => row.fairKey === 'a')
  assert.equal(mine.length, 4)
  await ack(q, rows.filter(row => row.fairKey === 'b'))
  const receipts = mine.map(row => row.receipt)
  if (how === 'release') assert.equal(await q.releaseEvents(lane, group, receipts), 4)
  if (how === 'fail') assert.equal(await q.failEvents(lane, group, receipts, 'no'), 4)
  if (how === 'timeout') await sleep(60)
  const next = await q.consumeEvents(lane, group, 4, fair)
  assert.deepEqual(count(next), { a: 4 })
  if (how === 'timeout') await ack(q, next)
  const all = [...next, ...await drain(q)]
  const again = all.filter(row => receipts.length && mine.some(old => old.eventId === row.eventId))
  assert.equal(again.length, 4)
  assert.ok(again.every(row => row.attempt === (how === 'release' ? 1 : 2)))
})

both('work that times out during a publish still returns to its customer', async t => {
  const q = await open(t, undefined, { maxRetries: 3, retryDelayMs: 0, ackTimeoutMs: 30 })
  await q.publishEvents(lane, many(5, 'a'))
  assert.equal((await q.consumeEvents(lane, group, 10, fair)).length, 5)
  await sleep(50)
  await q.publishEvents(lane, many(5, 'b'))
  assert.deepEqual(count(await q.consumeEvents(lane, group, 10, fair)), { a: 5, b: 5 })
})

test('releaseEvents also returns plain and packed deliveries', async t => {
  const q = await open(t)
  await q.publishEvents(lane, many(10))
  const rows = await q.consumeEvents(lane, group, 10)
  assert.equal(await q.releaseEvents(lane, group, rows.map(row => row.receipt)), 10)
  const again = await q.consumeEvents(lane, group, 10)
  assert.equal(again.length, 10)
  assert.ok(again.every(row => row.attempt === 1))
  assert.equal(await q.releaseEvents(lane, group, rows.map(row => row.receipt)), 0)
})

test('scheduled events join their customers when due', async t => {
  const q = await open(t)
  const past = new Date(1700000000000), later = new Date(Date.now() + 300)
  await q.publishEvents(lane, [...many(30, 'a', 1, { scheduledAt: past }), ...many(3, 'b', 1, { scheduledAt: past }), job('c', 1, { scheduledAt: later })])
  const rows = await q.consumeEvents(lane, group, 6, fair)
  assert.deepEqual(count(rows), { a: 3, b: 3 })
  assert.deepEqual(rows[0].scheduledAt, past)
  assert.equal((await drain(q)).length, 27)
  await sleep(320)
  assert.deepEqual(keys(await drain(q)), ['c'])
})

both('expired events cost nothing', async t => {
  const q = await open(t)
  await q.publishEvents(lane, many(5, 'a'), 30)
  await q.publishEvents(lane, [job('b'), job('a')])
  await sleep(50)
  assert.deepEqual(keys(await q.consumeEvents(lane, group, 10, fair)).sort(), ['a', 'b'])
  assert.deepEqual(await q.consumeEvents(lane, group, 10, fair), [])
  assert.deepEqual(await q.ring(), {})
})

test('every subscription has its own shares, filters match the plain type', async t => {
  const q = await open(t)
  await q.createConsumerGroup(lane, 'other', { filters: ['job.*'] })
  await q.createConsumerGroup(lane, 'none', { filters: ['mail'] })
  await q.publishEvents(lane, [...many(20, 'a'), ...many(5, 'b')])
  await q.publishEvent(lane, job('b'))
  assert.deepEqual(count(await q.consumeEvents(lane, group, 10, fair)), { a: 5, b: 5 })
  assert.deepEqual(count(await q.consumeEvents(lane, 'other', 4, fair)), { a: 2, b: 2 })
  assert.deepEqual(await q.consumeEvents(lane, 'none', 4, fair), [])
})

both('retries of a publish are recognised, changed ones are refused', async t => {
  const q = await open(t)
  const event = job('a', 3)
  assert.equal(await q.publishEvent(lane, event), true)
  assert.equal(await q.publishEvent(lane, event), false)
  assert.equal(await q.publishEvents(lane, [event, job('b')]), 1)
  await assert.rejects(q.publishEvent(lane, { ...event, cost: 4 }), /conflicting/)
  await assert.rejects(q.publishEvent(lane, { ...event, fairKey: 'x' }), /conflicting/)
  await assert.rejects(q.publishEvent(lane, job('a', 0)))
  await assert.rejects(q.publishEvent(lane, job('a\n')))
  await assert.rejects(q.publishEvent(lane, job('')))
  await assert.rejects(q.publishEvents(lane, [job(undefined, 1000001)]))
  assert.equal((await drain(q)).length, 2)
})

both('dead letters keep the key and cost, and a redrive returns to the customer', async t => {
  const q = await open(t)
  await q.publishEvents(lane, many(2, '고객', 9))
  await q.failEvents(lane, group, (await q.consumeEvents(lane, group, 2, fair)).map(row => row.receipt), 'no')
  const dead = await q.deadLetters(lane, group)
  assert.deepEqual(dead.map(row => [row.type, row.fairKey, row.cost]), Array(2).fill(['job.run', '고객', 9]))
  assert.equal(await q.redriveEvents(lane, group, dead.map(row => row.eventId)), 2)
  assert.deepEqual(keys(await drain(q)), ['고객', '고객'])
})

both('rate limits apply to fair reads', async t => {
  const q = await open(t, undefined, { capacity: 5, windowSeconds: 2147483 })
  await q.publishEvents(lane, [...many(20, 'a'), ...many(20, 'b')])
  assert.equal((await q.consumeEvents(lane, group, 100, fair)).length, 5)
  assert.equal((await q.consumeEvents(lane, group, 100, fair)).length, 0)
})

both('many unregistered customers each get a turn and leave nothing behind', async t => {
  const q = await open(t)
  const names = Array.from({ length: 3000 }, (_, i) => 'customer-' + i)
  await q.publishEvents(lane, many(1000, 'first'))
  for (let i = 0; i < names.length; i += 1000) await q.publishEvents(lane, names.slice(i, i + 1000).map(name => job(name)))
  const rows = []
  for (let i = 0; i < 4; i++) rows.push(...await q.consumeEvents(lane, group, 1000, fair))
  const sums = count(rows)
  assert.ok(Object.keys(sums).length === 3001)
  await ack(q, rows.slice(0, 1000))
  assert.equal(await q.consumeEvents(lane, group, 1, fair).then(rows => rows.length), 0)
  for (let i = 0; i < 4; i++) await q.consumeEvents(lane, group, 1, fair)
  assert.deepEqual(await q.ring(), {})
})

test('one read gives everyone a turn, then those with more work another', async t => {
  for (const waiting of [100, 256, 257, 258, 513]) {
    const q = await open(t)
    const events = Array.from({ length: waiting }, (_, i) => job('c' + String(i).padStart(3, '0')))
    const more = events.slice(0, 60).map(event => job(event.fairKey))
    for (const batch of [events.slice(0, 500), events.slice(500), more]) if (batch.length) await q.publishEvents(lane, batch)
    const rows = await q.consumeEvents(lane, group, waiting + 40, fair)
    assert.deepEqual(keys(rows), keys([...events, ...more.slice(0, 40)]))
    await ack(q, rows)
    assert.deepEqual(keys(await drain(q)), keys(more.slice(40)))
    assert.deepEqual(await q.ring(), {})
  }
})

test('of two customers with the same share, the one already served in this read goes last', async t => {
  const q = await open(t)
  await q.publishEvents(lane, [job('b', 2), ...many(3, 'a')])
  assert.deepEqual(keys(await q.consumeEvents(lane, group, 2, fair)), ['a', 'b'])
  await q.publishEvents(lane, [job('b')])
  assert.deepEqual(keys(await q.consumeEvents(lane, group, 3, fair)), ['a', 'b', 'a'])
})

both('customers are served in the order they joined', async t => {
  const q = await open(t)
  const names = Array.from({ length: 60 }, (_, i) => 'c' + (99 - i))
  // One event, several of one customer, and next to events of a customer that already waits.
  for (const [i, name] of names.entries()) {
    if (i % 3 === 0) await q.publishEvent(lane, job(name, 1 + i))
    else await q.publishEvents(lane, [...many(i % 3 === 1 ? 1 : 3, name, 1 + i), ...many(i % 2, names[0], 9)])
  }
  const rows = []
  while (rows.length < 250) {
    const part = await q.consumeEvents(lane, group, 7, fair)
    if (!part.length) break
    rows.push(...part)
    await ack(q, part)
  }
  assert.deepEqual([...new Set(keys(rows))], names)
  assert.deepEqual(await q.ring(), {})
})

both('customers that keep joining hold up nobody', async t => {
  for (const cost of [1, 500]) {
    const q = await open(t)
    await q.publishEvent(lane, job('z', cost))
    await q.publishEvents(lane, many(200, 'z', cost))
    let joined = 0, served = 0
    const waits = []
    for (let i = 0; i < 24; i++) {
      await q.publishEvents(lane, Array.from({ length: 300 }, () => job('a' + (9999 - joined++), cost)))
      const rows = await q.consumeEvents(lane, group, 200, fair)
      for (const row of rows) if (row.fairKey === 'z') served++; else waits.push(joined - (9999 - +row.fairKey.slice(1)))
      await ack(q, rows)
    }
    assert.ok(served > 2 && served < 400, `${served} of the first customer at cost ${cost}`)
    // Nobody that joined later went first, apart from those of the same publish.
    assert.ok(Math.max(...waits) <= joined - (waits.length - 300), 'waited for ' + Math.max(...waits))
  }
})

test('drained customers with different tags share members and keep their own places', async t => {
  const q = await open(t), redis = new Redis(url)
  t.after(() => redis.disconnect())
  // Keys that go up, go down or do neither, so that one read of the queues covers many customers or one.
  const names = Array.from({ length: 300 }, (_, i) => (i < 100 ? 'a' + (100 + i) : i < 200 ? 'b' + (900 - i) : 'c' + i * 7919 % 1000))
  for (const [i, name] of names.entries()) await q.publishEvent(lane, job(name, 1 + i % 3))
  // Every tag of a drained customer needs a member that forgets it, not before its time.
  const places = async () => {
    const ring = await q.ringKey(), tags = await redis.hgetall(ring + 'Keys'), listed = new Map(), drained = []
    for (const member of await redis.zrange(ring, 0, -1)) {
      if (member[1] !== '}') continue
      drained.push(member)
      for (const key of member.slice(18).split('\x01').filter(Boolean)) listed.set(key, 'p' + member.slice(2, 18))
    }
    for (const [name, tag] of Object.entries(tags)) if (tag[0] === 'p') assert.ok(tag <= listed.get(name.slice(2)), name)
    return { tags, drained }
  }
  const seen = []
  const read = async limit => { const rows = await q.consumeEvents(lane, group, limit, fair); seen.push(...keys(rows)); await ack(q, rows) }
  await read(129)
  let { tags, drained } = await places()
  assert.deepEqual(seen, names.slice(0, 129))
  assert.equal(Object.values(tags).filter(tag => tag[0] === 'p').length, 129)
  assert.ok(drained.length <= 6, drained.length + ' members')
  // One that comes back takes its own place, not that of its group, and is not forgotten with the group.
  const before = tags['1|' + names[0]]
  await q.publishEvent(lane, job(names[0]))
  ;({ tags } = await places())
  assert.equal('p' + tags['1|' + names[0]], before)
  while (seen.length < 301) { await read(50); if (seen.length < 301) await places() }
  assert.deepEqual(seen, [...names, names[0]])
  assert.deepEqual(await q.consumeEvents(lane, group, 1, fair), [])
  assert.deepEqual(await q.ring(), {})
})

test('a customer that joins waits for a few turns of the others at most', async t => {
  const q = await open(t)
  await q.publishEvents(lane, many(10, 'busy'))
  for (let i = 0; i < 6; i++) await q.publishEvents(lane, Array.from({ length: 1000 }, (_, j) => job('c' + i + j)))
  await q.publishEvent(lane, job('late'))
  const order = keys(await drain(q, 1000))
  const before = order.slice(0, order.indexOf('late')).filter(key => key === 'busy').length
  assert.ok(before >= 3 && before <= 5, before + ' turns')
})

test('returned work does not wait for the customers that joined since', async t => {
  for (const how of ['releaseEvents', 'failEvents']) for (const waiting of [0, 1]) {
    const q = await open(t, undefined, { maxRetries: 3, retryDelayMs: 0 })
    await q.publishEvents(lane, [...many(1 + waiting, 'z', 3), job('zz')])
    const [row] = await q.consumeEvents(lane, group, 1, fair)
    await q.publishEvents(lane, Array.from({ length: 50 }, (_, i) => job('a' + i)))
    await q[how](lane, group, [row.receipt], 'no')
    assert.equal((await q.consumeEvents(lane, group, 1, fair))[0].fairKey, 'z', how)
  }
})

test('every way to publish gives customers the same places', async t => {
  const redis = new Redis(url)
  t.after(() => redis.disconnect())
  for (const strict of [true, false]) {
    // A backslash in the request leaves it to the full script.
    const places = await Promise.all(['/', '\\'].map(async last => {
      const q = await open(t, { strictFair: strict })
      const seen = []
      for (const cost of [1, 7]) {
        await q.publishEvents(lane, [job('x', 2), ...many(3, 'y', cost), job('z', cost), job(last)])
        await q.publishEvents(lane, [...many(5, 'y'), ...['d', 'c'].map(key => job(key, cost)), job(last)])
        await q.publishEvent(lane, job(cost + last, cost))
        await ack(q, await q.consumeEvents(lane, group, 4, fair))
        const ring = await q.ringKey()
        assert.ok(ring)
        seen.push(await redis.zrange(ring, 0, -1), await redis.hget(ring + 'Keys', '1'))
      }
      return JSON.stringify(seen).replaceAll('\\\\', '/')
    }))
    assert.equal(places[0], places[1])
  }
})

both('versions that only know the clock can work on the same data', async t => {
  const q = await open(t), redis = new Redis(url)
  t.after(() => redis.disconnect())
  const all = []
  for (let i = 0; i < 12; i++) {
    const names = Array.from({ length: 40 }, (_, j) => `${i % 4}-${j}`)
    await q.publishEvents(lane, names.flatMap(name => many(1 + i % 3, name, 1 + i)))
    const ring = await q.ringKey()
    // They read the clock as a number, move customers by the bare cost and write the clock alone.
    const [read, padded] = await redis.eval(`
      local saved=redis.call('HGET',KEYS[2],'1')
      local clock=string.format('%016.0f',tonumber(saved))
      if ARGV[1]~='0' then
        redis.call('HSET',KEYS[2],'1',string.rep('0',49)..clock)
        for i,member in ipairs(redis.call('ZRANGEBYLEX',KEYS[1],'[1|','(1}','LIMIT',0,9)) do
          local key,tag=string.sub(member,19),string.format('%016.0f',tonumber(string.sub(member,3,18))+i)
          redis.call('ZREM',KEYS[1],member); redis.call('ZADD',KEYS[1],0,'1|'..tag..key); redis.call('HSET',KEYS[2],'1|'..key,tag)
        end
      end
      return {clock,string.format('%016d',saved)}`, 2, ring, ring + 'Keys', i % 2)
    assert.equal(read, padded)
    assert.match(read, /^\d{16}$/)
    const rows = await q.consumeEvents(lane, group, 50, fair)
    if (i % 5 === 4) assert.equal(await q.releaseEvents(lane, group, rows.map(row => row.receipt)), rows.length)
    else { all.push(...rows); await ack(q, rows) }
  }
  all.push(...await drain(q))
  assert.equal(new Set(all.map(row => row.eventId)).size, 960)
  assert.equal(all.length, 960)
  assert.deepEqual(await q.ring(), {})
})

for (const strict of [true, false]) test(`many customers in one publish or ACK, ${strict ? 'strict' : 'bundled'}`, async t => {
  const q = await open(t, { strictFair: strict, completionGraceMs: 60000 })
  const text = i => String(i).repeat(i % 3 ? 5 : 400)
  const events = Array.from({ length: 700 }, (_, i) =>
    ({ ...job(i % 50 ? 'c' + i : '"\\가#|' + i, 1 + i % 3), payload: Buffer.from(text(i)), ...i % 90 === 1 && { type: 'other' } }))
  // One type, one cost, several types, and one changed event.
  assert.equal(await q.publishEvents(lane, events.filter(event => event.type === 'job.run' && event.cost === 1), 60000), 234)
  assert.equal(await q.publishEvents(lane, events), 700 - 234)
  assert.equal(await q.publishEvents(lane, events), 0)
  await assert.rejects(q.publishEvents(lane, [job('new'), { ...events[5], cost: 9 }]), /conflict/)
  await assert.rejects(q.publishEvents(lane, [job('new'), { ...events[5], fairKey: 'c6' }]), /conflict/)
  const rows = [...await q.consumeEvents(lane, group, 300, fair), ...await q.consumeEvents(lane, group, 500, fair)]
  assert.deepEqual(rows.map(row => row.eventId).sort(), events.map(event => event.eventId).sort())
  const sent = new Map(events.map(event => [event.eventId, event]))
  for (const row of rows) {
    const { fairKey, cost, type, payload } = sent.get(row.eventId)
    assert.deepEqual([row.fairKey, row.cost, row.type, row.attempt, row.payload.toString()], [fairKey, cost, type, 1, payload.toString()])
  }
  const receipts = rows.map(row => row.receipt)
  assert.equal(await q.releaseEvents(lane, group, receipts.slice(0, 10)), 10)
  assert.equal(await q.ackEvents(lane, group, receipts), 690)
  assert.equal(await q.ackEvents(lane, group, [...receipts.slice(10, 600), randomUUID()]), 590)
  assert.equal(await q.publishEvents(lane, events), 0)
  const last = await drain(q)
  assert.deepEqual(last.map(row => [row.eventId, row.attempt]).sort(), rows.slice(0, 10).map(row => [row.eventId, 1]).sort())
  const stats = await q.storageStats()
  assert.deepEqual([stats.ready, stats.bodies, stats.timers], [0, 0, 0])
  assert.deepEqual(await q.ring(), {})
})

both('a read finds the work left after thousands of customers expired', async t => {
  const q = await open(t)
  const customers = (from, n) => Array.from({ length: n }, (_, i) => job('c' + (from + i)))
  for (let i = 0; i < 4000; i += 1000) await q.publishEvents(lane, customers(i, 1000), 300)
  await sleep(320)
  while (await q.maintainConsumerEvents());
  await q.publishEvents(lane, [...customers(3900, 300), ...many(70, 'late')])
  const all = []
  for (const limit of [1, 100, 300]) {
    const rows = await q.consumeEvents(lane, group, limit, fair)
    assert.ok(rows.length >= Math.min(limit, 200), `${rows.length} of ${limit}`)
    all.push(...rows)
  }
  await ack(q, all)
  all.push(...await drain(q))
  assert.equal(new Set(all.map(row => row.eventId)).size, 370)
  assert.equal(all.length, 370)
  for (let i = 0; i < 6; i++) await q.consumeEvents(lane, group, 1, fair)
  assert.deepEqual(await q.ring(), {})
})

test('one event reaches more than 64 subscriptions', async t => {
  const q = await open(t)
  await Promise.all(Array.from({ length: 65 }, (_, i) => q.createConsumerGroup(lane, 'more' + i)))
  for (const fairKey of [undefined, 'a']) {
    const event = job(fairKey)
    assert.equal(await q.publishEvent(lane, event), true)
    assert.equal(await q.publishEvent(lane, event), false)
    const rows = await q.consumeEvents(lane, 'more64', 5, { fair: !!fairKey })
    assert.deepEqual(rows.map(row => row.eventId), [event.eventId])
  }
})

test('processEvents passes fair reads through', async t => {
  const q = await open(t)
  await q.publishEvents(lane, [...many(10, 'a', 2), ...many(10, 'b', 2)])
  const seen = []
  assert.equal(await q.processEvents(lane, group, event => { seen.push(event) }, { fair: true, maxCost: 8, limit: 50 }), 4)
  assert.deepEqual(count(seen), { a: 2, b: 2 })
})

both('several shards share the work fairly', async t => {
  const q = await open(t, { shards: Array(4).fill(url) })
  await q.publishEvents(lane, [...many(400, 'big'), ...many(40, 'a')])
  await Promise.all(many(40, 'b').map(event => q.publishEvent(lane, event)))
  const rows = []
  for (let i = 0; i < 8; i++) rows.push(...await q.consumeEvents(lane, group, 20, fair))
  const sums = count(rows)
  const least = strictFair ? 35 : 25
  assert.ok(sums.a >= least && sums.b >= least, JSON.stringify(sums))
  assert.equal(await q.releaseEvents(lane, group, rows.map(row => row.receipt)), 160)
  assert.equal((await drain(q)).length, 480)
  for (let i = 0; i < 4; i++) await q.consumeEvents(lane, group, 1, fair)
  assert.deepEqual(await q.ring(), {})
})

both('deleting a subscription drops its remaining tags', async t => {
  const q = await open(t, undefined, { ackTimeoutMs: 60000 })
  await q.publishEvents(lane, [...many(3, 'a'), job('b', 5)], 40)
  await q.consumeEvents(lane, group, 1, fair).then(rows => ack(q, rows))
  await sleep(60)
  await q.maintainConsumerEvents()
  assert.notDeepEqual(await q.ring(), {})
  await q.deleteConsumerGroup(lane, group)
  assert.deepEqual(await q.ring(), {})
})

test('saved customer queues come back after the shard loses its data', async t => {
  const store = new MemoryPersistenceStore()
  const namespace = 'fair' + randomBytes(12).toString('hex')
  const redis = new Redis(url)
  const options = { url, namespace, maintenanceIntervalMs: 0, strictFair: true, persistence: { store, ageMs: 1 } }
  const q = new Queue(options)
  t.after(async () => {
    await q.close()
    await redis.del(await redis.keys('*' + namespace + '*'))
    redis.disconnect()
  })
  await q.createConsumerGroup(lane, group)
  await q.maintainPersistence()
  await q.publishEvents(lane, [...many(30, '고객-가', 2), ...many(5, '고객-나', 2), ...many(2, 'z\u{1F600}', 1, { scheduledAt: new Date(1700000000000) }), ...many(2)])
  await sleep(10)
  await q.maintainPersistence()
  await q.publishEvents(lane, many(3, '고객-나', 2))
  await sleep(10)
  await q.maintainPersistence({ sweep: true })
  await redis.del(await redis.keys('*' + namespace + '*'))
  const next = new Queue(options)
  t.after(() => next.close())
  await next.createConsumerGroup(lane, group)
  await next.maintainPersistence()
  const rows = await next.consumeEvents(lane, group, 18, fair)
  const sums = count(rows)
  assert.ok(sums['고객-가'] === 8 && sums['고객-나'] === 8 && sums['z\u{1F600}'] === 2, JSON.stringify(sums))
  assert.equal(rows.find(row => row.fairKey === '고객-가').cost, 2)
  assert.equal((await drain(next)).length, 22)
  assert.equal((await next.consumeEvents(lane, group, 10)).length, 2)
})

const bundled = (t, options, consumer) => open(t, { strictFair: false, ...options }, consumer)

test('bundles take turns as a whole, and shares follow their total cost', async t => {
  const q = await bundled(t)
  await q.publishEvents(lane, many(1000, 'big'))
  await q.publishEvents(lane, [...many(128, 'a'), ...many(128, 'b'), ...many(64, 'heavy', 4)])
  assert.deepEqual(count(await q.consumeEvents(lane, group, 256, fair)), { big: 64, a: 64, b: 64, heavy: 64 })
  // The heavy customer has used four times its share.
  assert.deepEqual(count(await q.consumeEvents(lane, group, 256, fair)), { big: 128, a: 64, b: 64 })
  const rest = await drain(q, 1000)
  assert.equal(rest.length, 1000 - 192)
  assert.equal((await q.storageStats()).ready, 0)
})

for (const shards of [1, 3]) test(`the new events of a partly repeated publish are bundled as well, ${shards} shards`, async t => {
  const q = await bundled(t, { completionGraceMs: 60000, ...shards > 1 && { shards: Array(shards).fill(url) } })
  const events = [...many(200, 'a'), ...many(200, 'b', 2), job('c')]
  await q.publishEvents(lane, events.filter((_, i) => i % 40 === 0))
  const before = await q.entries()
  await assert.rejects(q.publishEvents(lane, [...events, { ...events[0], cost: 9 }].slice(1)), /conflict/)
  assert.equal(await q.entries(), before)
  assert.equal(await q.publishEvents(lane, events), 390)
  assert.ok(await q.entries() - before <= 20, 'stored one by one')
  assert.equal(await q.publishEvents(lane, events), 0)
  const rows = await drain(q)
  assert.deepEqual(rows.map(row => row.eventId).sort(), events.map(event => event.eventId).sort())
  assert.equal(await q.publishEvents(lane, events), 0)
})

test('an ACK counts the receipts that were settled before', async t => {
  for (const settled of [1, 2]) {
    const q = await open(t, { completionGraceMs: 60000 })
    await q.publishEvents(lane, Array.from({ length: 40 }, (_, i) => job('k' + i)))
    const rows = await q.consumeEvents(lane, group, 40, fair)
    assert.equal(await ack(q, rows.slice(0, settled)), settled)
    assert.equal(await ack(q, rows), 40)
    assert.equal(await ack(q, rows), 40)
  }
})

test('deleting a subscription forgets the customers that were served together', async t => {
  const q = await open(t)
  await q.publishEvents(lane, [...['a', 'b', 'c', 'd', 'e'].map(key => job(key, 3)), ...many(10, 'z')], 40)
  await q.consumeEvents(lane, group, 6, fair).then(rows => ack(q, rows))
  await sleep(60)
  await q.maintainConsumerEvents()
  // Six customers and the clock. The five that are done share a member of the ring.
  assert.deepEqual(await q.ring(), { fair: 2, fairKeys: 7 })
  await q.deleteConsumerGroup(lane, group)
  assert.deepEqual(await q.ring(), {})
})

test('a repeated event next to new bundles is not stored again for several subscriptions', async t => {
  const q = await bundled(t)
  await q.createConsumerGroup(lane, 'second')
  const known = job('lone')
  await q.publishEvents(lane, [known, ...many(3, 'a')])
  assert.equal(await q.publishEvents(lane, [...many(3, 'a'), job('b'), known]), 4)
  await assert.rejects(q.publishEvents(lane, [...many(3, 'a'), { ...known, cost: 7 }]), /conflict/)
  for (const name of [group, 'second']) {
    const rows = await q.consumeEvents(lane, name, 100, fair)
    assert.equal(rows.length, 8)
    assert.equal(new Set(rows.map(row => row.eventId)).size, 8)
  }
})

test('small reads split a bundle and still alternate', async t => {
  for (const limit of [1, 7, 10]) {
    const q = await bundled(t)
    const events = [...many(100, 'a'), ...many(100, 'b')]
    await q.publishEvents(lane, events)
    const rows = []
    for (let i = 0; i < 6; i++) rows.push(...await q.consumeEvents(lane, group, limit, fair))
    assert.deepEqual(count(rows), { a: 3 * limit, b: 3 * limit })
    await ack(q, rows)
    rows.push(...await drain(q, limit))
    for (const key of ['a', 'b']) assert.deepEqual(rows.filter(row => row.fairKey === key).map(row => row.eventId),
      events.filter(event => event.fairKey === key).map(event => event.eventId))
    assert.equal((await q.storageStats()).bodies, 0)
    assert.deepEqual(await q.ring(), {})
  }
})

test('maxCost and rate limits split a bundle by the cost of its events', async t => {
  const costs = Array.from({ length: 64 }, (_, i) => 1 + i % 7)
  const events = costs.map(cost => job('a', cost))
  const sum = rows => rows.reduce((total, row) => total + row.cost, 0)
  const q = await bundled(t)
  await q.publishEvents(lane, events)
  const seen = []
  for (let rows; (rows = await q.consumeEvents(lane, group, 100, { fair: true, maxCost: 20 })).length; seen.push(...rows))
    assert.ok(sum(rows) <= 20 && sum(rows) > 13, String(sum(rows)))
  assert.deepEqual(seen.map(row => [row.eventId, row.cost]), events.map(event => [event.eventId, event.cost]))
  const limited = await bundled(t, undefined, { capacity: 50, windowSeconds: 86400 })
  await limited.publishEvents(lane, many(64, 'a', 3))
  assert.equal((await limited.consumeEvents(lane, group, 100, fair)).length, 16)
  assert.equal((await limited.consumeEvents(lane, group, 100, fair)).length, 0)
})

test('returned and failed members of a bundle give their cost back', async t => {
  for (const how of ['releaseEvents', 'failEvents', 'timeout']) for (const part of [64, 10]) {
    const q = await bundled(t, undefined, { maxRetries: 3, retryDelayMs: 0, ackTimeoutMs: how === 'timeout' ? 60 : 60000 })
    await q.publishEvents(lane, [...many(64, 'a', 5), ...many(64, 'b', 5)])
    const rows = await q.consumeEvents(lane, group, 128, fair)
    const back = rows.filter(row => row.fairKey === 'a').slice(0, part)
    await ack(q, rows.filter(row => !back.includes(row)))
    if (how === 'timeout') await sleep(80)
    else assert.equal(await q[how](lane, group, back.map(row => row.receipt), 'no'), part)
    await q.publishEvents(lane, many(64, 'b', 5))
    const next = await q.consumeEvents(lane, group, part, fair)
    assert.deepEqual(count(next), { a: part }, how)
    assert.ok(next.every(row => row.cost === 5 && row.attempt === (how === 'releaseEvents' ? 1 : 2)))
    await ack(q, next)
    assert.equal((await drain(q)).length, 64)
    assert.equal((await q.storageStats()).bodies, 0)
  }
})

test('scheduled, expired and dead bundles keep the key and each cost', async t => {
  const q = await bundled(t, undefined, { required: true, maxRetries: 0 })
  const costed = (key, extra) => Array.from({ length: 20 }, (_, i) => job(key, i + 1, extra))
  const soon = new Date(Date.now() + 250)
  await q.publishEvents(lane, [...costed('past', { scheduledAt: new Date(1700000000000) }), ...costed('soon', { scheduledAt: soon })])
  const past = await q.consumeEvents(lane, group, 100, fair)
  assert.deepEqual(count(past), { past: 20 })
  assert.deepEqual(past[3].scheduledAt, new Date(1700000000000))
  await ack(q, past)
  await sleep(270)
  // One read takes a part of the frame that has just become due.
  const first = await q.consumeEvents(lane, group, 5, fair)
  assert.deepEqual(first.map(row => [row.fairKey, row.cost, +row.scheduledAt]), [1, 2, 3, 4, 5].map(cost => ['soon', cost, +soon]))
  assert.equal(await q.failEvents(lane, group, first.map(row => row.receipt), 'no'), 5)
  assert.equal((await drain(q)).length, 15)
  const failed = await q.deadLetters(lane, group)
  assert.deepEqual(failed.map(row => row.cost).sort(), [1, 2, 3, 4, 5])
  assert.equal(await q.redriveEvents(lane, group, failed.map(row => row.eventId)), 5)
  assert.deepEqual(count(await drain(q)), { soon: 5 })

  for (const scheduledAt of [undefined, new Date()]) {
    await q.publishEvents(lane, costed('late', { scheduledAt }), 30)
    await sleep(60)
    assert.deepEqual(await q.consumeEvents(lane, group, 100, fair), [])
    const dead = await q.deadLetters(lane, group)
    assert.deepEqual(dead.map(row => [row.type, row.fairKey, row.reason]), Array(20).fill(['job.run', 'late', 'expired']))
    assert.deepEqual(dead.map(row => row.cost).sort((a, b) => a - b), Array.from({ length: 20 }, (_, i) => i + 1))
    assert.equal(await q.discardEvents(lane, group, dead.map(row => row.eventId)), 20)
  }
  // A whole bundle can time out into the dead letters at once.
  const timed = await bundled(t, undefined, { maxRetries: 0, ackTimeoutMs: 40 })
  await timed.publishEvents(lane, costed('slow'))
  assert.equal((await timed.consumeEvents(lane, group, 100, fair)).length, 20)
  await sleep(60)
  await timed.maintainConsumerEvents()
  const dead = await timed.deadLetters(lane, group)
  assert.deepEqual(new Set(dead.map(row => [row.fairKey, row.cost, row.reason].join())).size, 20)
  assert.equal(await timed.redriveEvents(lane, group, dead.slice(0, 8).map(row => row.eventId)), 8)
  assert.deepEqual((await timed.consumeEvents(lane, group, 100, fair)).map(row => row.cost).sort(), dead.slice(0, 8).map(row => row.cost).sort())
})

for (const completionGraceMs of [0, 60000]) for (const shards of [1, 4])
  both(`retries of a mixed publish are recognised, grace ${completionGraceMs}, ${shards} shards`, async t => {
    const q = await open(t, { completionGraceMs, ...shards > 1 && { shards: Array(shards).fill(url) } })
    const events = [...many(30, 'a', 2), ...many(30, 'b', 3), job('c')]
    assert.equal(await q.publishEvents(lane, events), 61)
    assert.equal(await q.publishEvents(lane, events), 0)
    assert.equal(await q.publishEvents(lane, [...events, ...many(9, 'd')]), 9)
    assert.equal(await q.publishEvent(lane, events[4]), false)
    for (const change of [{ cost: 9 }, { fairKey: 'z' }, { fairKey: undefined, cost: undefined }, { payload: Buffer.from('?') }, { type: 'job.other' }])
      await assert.rejects(q.publishEvents(lane, [{ ...events[4], ...change }, ...many(3, 'a')]), /conflicting/, JSON.stringify(change))
    await assert.rejects(q.publishEvents(lane, [events[0], events[0]]), /duplicate/)
    const all = [];
    for (let i = 0; i < 12; i++) { const rows = await q.consumeEvents(lane, group, 50, fair); all.push(...rows); await ack(q, rows) }
    assert.deepEqual(count(all), { a: 30, b: 30, c: 1, d: 9 })
    if (completionGraceMs) assert.equal(await q.publishEvents(lane, events), 0)
  })

test('required groups and several subscriptions apply to bundles', async t => {
  const q = await bundled(t)
  await q.createConsumerGroup(lane, 'other', { filters: ['job.*'] })
  await q.createConsumerGroup(lane, 'mail', { filters: ['mail.*'] })
  const need = names => ({ requiredGroups: names })
  await assert.rejects(q.publishEvents(lane, [...many(5, 'a', 1, need(['mail'])), ...many(5, 'b')]), /required consumer group/)
  await assert.rejects(q.publishEvents(lane, many(5, 'a'), need(['mail'])), /required consumer group/)
  assert.equal(await q.publishEvents(lane, [...many(5, 'a', 1, need(['other'])), ...many(70, 'b', 2, need([group])), job('c')]), 76)
  assert.equal(await q.publishEvents(lane, many(3, 'm').map(event => ({ ...event, type: 'mail.send' }))), 3)
  const sums = async name => {
    const rows = []
    for (let next; (next = await q.consumeEvents(lane, name, 20, fair)).length; rows.push(...next))
      await q.ackEvents(lane, name, next.map(row => row.receipt))
    return count(rows)
  }
  assert.deepEqual([await sums('other'), await sums('mail'), await sums(group)],
    [{ a: 5, b: 70, c: 1 }, { m: 3 }, { a: 5, b: 70, c: 1, m: 3 }])
  assert.deepEqual(await q.ring(), {})
  assert.equal((await q.storageStats()).bodies, 0)
})

test('concurrent single publishes of one customer share a frame', async t => {
  const q = await bundled(t)
  const events = [...many(40, 'a', 3), ...many(1, 'b')]
  assert.ok((await Promise.all(events.map(event => q.publishEvent(lane, event)))).every(Boolean))
  assert.ok((await q.storageStats()).bodies <= 4)
  assert.deepEqual(count(await drain(q)), { a: 40, b: 1 })
})

test('large and incompressible bundles arrive intact', async t => {
  for (const [size, n] of [[200, 64], [9000, 64], [70000, 5]]) {
    const q = await bundled(t)
    const events = many(n, 'a', 2).map(event => ({ ...event, payload: randomBytes(size) }))
    await q.publishEvents(lane, [...events, job('b')])
    const rows = await drain(q)
    const saved = new Map(rows.map(row => [row.eventId, row.payload]))
    assert.equal(rows.length, n + 1)
    assert.ok(events.every(event => event.payload.equals(saved.get(event.eventId))))
  }
})

test('bundles come back after the shard loses its data', async t => {
  const store = new MemoryPersistenceStore(), redis = new Redis(url)
  const namespace = 'fair' + randomBytes(12).toString('hex')
  const options = { url, namespace, maintenanceIntervalMs: 0, persistence: { store, ageMs: 1 } }
  const q = new Queue(options)
  let next
  t.after(async () => {
    await Promise.all([q.close(), next?.close()])
    await redis.del(await redis.keys('*' + namespace + '*'))
    redis.disconnect()
  })
  await q.createConsumerGroup(lane, group)
  await q.maintainPersistence()
  const events = [...Array.from({ length: 80 }, (_, i) => job('가', 1 + i % 3)), ...many(30, '나', 1, { scheduledAt: new Date(1700000000000) })]
  await q.publishEvents(lane, events)
  // The rest of a frame in use is saved as well.
  const taken = await q.consumeEvents(lane, group, 10, fair)
  await ack(q, taken)
  await sleep(10)
  await q.maintainPersistence({ sweep: true })
  await redis.del(await redis.keys('*' + namespace + '*'))
  // Two live clients would share out the shards.
  next = new Queue(options)
  await next.createConsumerGroup(lane, group)
  await next.maintainPersistence()
  const rows = await drain(next)
  const costs = new Map(events.map(event => [event.eventId, event.fairKey + event.cost]))
  assert.equal(new Set([...taken, ...rows].map(row => row.eventId)).size, 110)
  assert.ok(rows.every(row => costs.get(row.eventId) === row.fairKey + row.cost))
})

for (const shards of [1, 3]) for (const seed of [1, 2, 3, 4, 5, 6]) test(`random use of ${seed > 4 ? 'many customers' : 'bundles'} loses and repeats nothing, ${shards} shards, seed ${seed}`, async t => {
  let state = seed * 7919
  const random = n => (state = (state * 48271) % 2147483647) % n
  const q = await bundled(t, { completionGraceMs: seed % 2 ? 0 : 60000, ...shards > 1 && { shards: Array(shards).fill(url) } },
    { maxRetries: 100, retryDelayMs: 0 })
  await q.createConsumerGroup(lane, 'second', { maxRetries: 100, retryDelayMs: 0 })
  const live = { [group]: new Map(), second: new Map() }, held = { [group]: [], second: [] }
  const settle = async (name, all) => {
    const rows = held[name], n = Math.min(1000, all ? rows.length : random(rows.length + 1))
    const part = random(2) ? rows.splice(0, n) : rows.splice(rows.length - n, n)
    if (!part.length) return
    const how = all ? 0 : random(4), receipts = part.map(row => row.receipt)
    const done = how === 3 ? await q.failEvents(lane, name, receipts, 'no') : how === 2 ? await q.releaseEvents(lane, name, receipts)
      : await q.ackEvents(lane, name, receipts)
    assert.equal(done, part.length)
    for (const row of part) {
      if (how < 2) live[name].delete(row.eventId)
      else live[name].get(row.eventId).held = false
    }
  }
  const read = async name => {
    const limit = [1, 5, 64, 100, 300][random(5)], maxCost = random(3) ? undefined : 1 + random(60)
    const rows = await q.consumeEvents(lane, name, limit, { fair: true, maxCost })
    const cost = rows.reduce((sum, row) => sum + row.cost, 0)
    assert.ok(rows.length <= limit)
    if (maxCost && shards === 1) assert.ok(cost <= maxCost || rows.length === 1, `${cost} of ${maxCost}`)
    for (const row of rows) {
      const event = live[name].get(row.eventId)
      assert.ok(event && !event.held, 'delivered twice')
      assert.deepEqual([row.fairKey, row.cost, row.payload.toString()], [event.fairKey, event.cost, event.eventId])
      event.held = true
    }
    held[name].push(...rows)
    return rows.length
  }
  for (let round = 0; round < 60; round++) {
    const events = Array.from({ length: random(4) }, () => {
      const key = 'c' + random(6), cost = random(2) ? 1 + random(9) : undefined
      return Array.from({ length: 1 + random(90) }, () => {
        const event = job(seed > 4 ? 'c' + random(300) : key, cost ?? 1 + random(9), random(5) ? undefined : { scheduledAt: new Date(1700000000000) })
        return { ...event, payload: Buffer.from(event.eventId) }
      })
    }).flat()
    if (events.length) assert.equal(await q.publishEvents(lane, events), events.length)
    for (const name of [group, 'second']) {
      for (const event of events) live[name].set(event.eventId, { ...event, held: false })
      await read(name)
      if (random(2)) await settle(name)
    }
  }
  for (const name of [group, 'second']) {
    let idle = 0
    while (idle < 3 * shards) idle = await read(name) ? 0 : idle + 1
    while (held[name].length) await settle(name, true)
    assert.equal(live[name].size, 0)
  }
  const stats = await q.storageStats()
  assert.deepEqual([stats.ready, stats.bodies, stats.timers], [0, 0, 0])
  assert.deepEqual(await q.ring(), {})
})

test('a | in a fair key cannot make two different events look identical', async t => {
  for (const fairStrict of [true, false]) {
    const q = await open(t, { strictFair: fairStrict })
    const eventId = randomUUID()
    const event = (fairKey, payload) => ({ eventId, type: 'job.run', payload: Buffer.from(payload), fairKey })
    assert.equal(await q.publishEvent(lane, event('a|false', 'x')), true)
    assert.equal(await q.publishEvent(lane, event('a|false', 'x')), false)
    await assert.rejects(q.publishEvent(lane, event('a', 'false|x')), /conflict/)
    await assert.rejects(q.publishEvents(lane, [event('a', 'false|x'), job('b')]), /conflict/)
  }
})
