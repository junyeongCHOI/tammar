import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import { test as nodeTest } from 'node:test'
import { gzipSync } from 'node:zlib'
import { archiveHeader, encodePage, pageMagic } from '../dist/archive-format.js'
import { MemoryPersistenceStore, Queue } from '../dist/index.js'

const test = process.env.TAMMAR_TEST_CONTAINER === '1' ? nodeTest : nodeTest.skip
const url = 'redis://127.0.0.1:6379'
const namespace = () => 'persist' + randomBytes(8).toString('hex')
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms))
const job = (at = null) => ({ eventId: randomUUID(), type: 'job', payload: randomBytes(48), scheduledAt: at })

function open(t, name, store, options = {}) {
  const queue = new Queue({
    url, namespace: name, maintenanceIntervalMs: 0, ...options,
    persistence: store && { store, ageMs: 20, intervalMs: 3_600_000, sweepMs: 3_600_000 },
  })
  t.after(() => queue.close())
  return queue
}

async function redis(t) {
  const { Redis } = await import('ioredis')
  const client = new Redis(url)
  t.after(() => client.disconnect())
  return client
}

// Lose every key of the namespace, as a failed cache node would.
async function wipe(client, name) {
  const keys = await client.keys(`{tammar:${name}}:*`)
  if (keys.length) await client.del(...keys)
}

async function drain(queue, lane, group) {
  const seen = []
  for (const scheduled of [false, true]) {
    for (let row; (row = await queue.consumeEvent(lane, group, { scheduled }));) {
      seen.push(row)
      assert.equal(await queue.ackEvent(lane, group, row.receipt), true)
    }
  }
  return seen
}

const ids = rows => rows.map(row => row.eventId).sort()

// Valkey memory held by a namespace and its shards.
const usage = (client, name) => client.eval(`local n=0
  for _,k in ipairs(redis.call('KEYS',ARGV[1])) do n=n+redis.call('MEMORY','USAGE',k,'SAMPLES',0) end
  return n`, 0, `{tammar:${name}*}:*`)

test('persistence is off by default and leaves no marker', async t => {
  const name = namespace()
  const client = await redis(t)
  const q = open(t, name)
  await q.createConsumerGroup(1, 'a')
  await q.publishEvent(1, job())
  assert.equal(await client.hget(`{tammar:${name}}:groups`, '#persist'), null)
  await assert.rejects(q.maintainPersistence(), /not configured/)
})

test('old jobs survive a lost namespace with their IDs, payloads and subscriptions', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = open(t, name, store)
  await q.createConsumerGroup(1, 'a', { maxRetries: 3, ackTimeoutMs: 60_000 })
  await q.createConsumerGroup(1, 'b')
  await q.createConsumerGroup(2, 'solo')
  const shared = [job(), job(), job()]
  const solo = [job(), job(new Date(Date.now() - 60_000))]
  for (const e of shared) await q.publishEvent(1, e)
  await q.publishEvent(2, solo[0])
  await q.maintainPersistence()
  assert.equal(store.objects.size, 0, 'young jobs are not saved')
  await q.publishEvent(2, solo[1])
  await sleep(40)
  await q.maintainPersistence()
  assert.equal(store.objects.size, 1)
  // A job finished before the loss can return, but none of the waiting ones may be lost.
  const [first] = await drain(q, 1, 'b').then(rows => rows.slice(0, 1))
  assert.ok(first)
  await q.maintainPersistence()
  assert.equal(store.objects.size, 1, 'a scan saves only new members')

  await wipe(client, name)
  const peer = open(t, name, store)
  await peer.maintainPersistence()
  const a = await drain(peer, 1, 'a')
  assert.deepEqual(ids(a), ids(shared))
  for (const row of a) assert.deepEqual(row.payload, shared.find(e => e.eventId === row.eventId).payload)
  assert.deepEqual(ids(await drain(peer, 1, 'b')), ids(shared))
  assert.deepEqual(ids(await drain(peer, 2, 'solo')), ids(solo))
  assert.equal(await client.hget(`{tammar:${name}}:groups`, '#persist') !== null, true)
})

test('a sweep saves a job that returned below the cursor, then deletes finished objects', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = open(t, name, store)
  await q.createConsumerGroup(1, 'a', { ackTimeoutMs: 10, maxRetries: 5, retryDelayMs: 0 })
  const early = job()
  await q.publishEvent(1, early)
  assert.equal((await q.consumeEvent(1, 'a')).eventId, early.eventId)
  await sleep(30)
  const late = job()
  await q.publishEvent(1, late)
  await sleep(40)
  await q.maintainPersistence()
  assert.equal(store.objects.size, 1)
  // The expired lease requeues the early job at its old deadline, behind the scan cursor.
  await q.maintainConsumerEvents()
  await q.maintainPersistence()
  assert.equal(store.objects.size, 1, 'a scan never looks behind its cursor')
  await q.maintainPersistence({ sweep: true })
  assert.equal(store.objects.size, 2)

  await wipe(client, name)
  const peer = open(t, name, store)
  await peer.maintainPersistence()
  const rows = await drain(peer, 1, 'a')
  assert.deepEqual(ids(rows), ids([early, late]))
  await sleep(40)
  await peer.maintainPersistence({ sweep: true })
  assert.equal(store.objects.size, 0, 'finished objects and the old epoch are deleted')
})

test('packed batches and future schedules', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = open(t, name, store)
  await q.createConsumerGroup(3, 'a')
  await q.createConsumerGroup(3, 'b')
  const batch = Array.from({ length: 50 }, () => job())
  await q.publishEvents(3, batch)
  // Items scheduled apart are saved one by one.
  const spread = Array.from({ length: 5 }, (_, i) => job(new Date(Date.now() - 1000 * (i + 1))))
  await q.publishEvents(3, spread)
  const later = job(new Date(Date.now() + 3_600_000))
  await q.publishEvent(3, later)
  // Part of a frame is already claimed. Only the rest is saved.
  const [claimed] = await q.consumeEvents(3, 'b', 1)
  assert.ok(claimed && await q.ackEvent(3, 'b', claimed.receipt))
  await sleep(40)
  await q.maintainPersistence()
  await wipe(client, name)
  const peer = open(t, name, store)
  await peer.maintainPersistence()
  assert.deepEqual(ids(await drain(peer, 3, 'a')), ids([...batch, ...spread]))
  assert.deepEqual(ids(await drain(peer, 3, 'b')), ids([...batch, ...spread].filter(e => e.eventId !== claimed.eventId)))
})

test('one holder per shard, and a new holder removes the previous epoch', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const a = open(t, name, store)
  await a.maintainPersistence()
  const b = open(t, name, store)
  await a.createConsumerGroup(1, 'a')
  for (let i = 0; i < 3; i++) await a.publishEvent(1, job())
  await sleep(40)
  await a.maintainPersistence()
  await b.maintainPersistence()
  assert.equal(store.objects.size, 1)
  const [old] = store.objects.keys()
  await a.close()
  await b.maintainPersistence()
  assert.equal(store.objects.size, 2)
  await sleep(40)
  await b.maintainPersistence({ sweep: true })
  assert.equal(store.objects.size, 1)
  assert.ok(!store.objects.has(old))
})

function memorySink() {
  const pages = new Map()
  return {
    pages,
    async writePage(page) {
      const records = await Array.fromAsync(page.records)
      const header = archiveHeader({ id: page.id, source: page.source })
      const chunks = await Array.fromAsync(encodePage({ ...page, records }, page.source, pageMagic, header, '.', 1 << 26))
      const key = 'page' + pages.size
      pages.set(key, gzipSync(Buffer.concat(chunks)))
      return { key, checksumSHA256: 'x'.repeat(43) + '=' }
    },
    async readPage(receipt) { return pages.get(receipt.key) }
  }
}

test('resume restores archived jobs ahead of newer ones, and finishes shared events later', async t => {
  const name = namespace()
  const sink = memorySink()
  const q = open(t, name, undefined, { retention: { sink } })
  await q.createConsumerGroup(1, 'a')
  await q.createConsumerGroup(1, 'b')
  await q.setRetention({ kind: 'consumer', lane: 1, group: 'a' }, { action: 'archive', afterMs: 0 })
  const archived = [job(), job(), job()]
  for (const e of archived) await q.publishEvent(1, e)
  const packed = Array.from({ length: 4 }, () => job())
  await q.publishEvents(1, packed)
  await q.pauseConsumerGroup(1, 'a')
  assert.equal((await q.maintainRetention(8)).archived, 7)
  const newer = job()
  await q.publishEvent(1, newer)
  await q.resumeConsumerGroup(1, 'a', { restore: true })
  // Packed events stay live for b, so they wait until b finishes them.
  const first = []
  for (let row; (row = await q.consumeEvent(1, 'a'));) {
    first.push(row.eventId)
    await q.ackEvent(1, 'a', row.receipt)
  }
  assert.deepEqual(first.slice(0, 3), archived.map(e => e.eventId))
  assert.equal(first.at(-1), newer.eventId)
  assert.equal(first.length, 4)
  assert.equal(new Set(ids(await drain(q, 1, 'b'))).size, 8)
  assert.deepEqual(await q.restoreConsumerGroup(1, 'a'), { restored: 4, pending: 0 })
  assert.deepEqual(ids(await drain(q, 1, 'a')), ids(packed))
  // Every page finished, so a later call restores nothing twice.
  assert.deepEqual(await q.restoreConsumerGroup(1, 'a'), { restored: 0, pending: 0 })
})

test('a page restored once is not restored again after its jobs finish', async t => {
  const name = namespace()
  const sink = memorySink()
  const q = open(t, name, undefined, { retention: { sink } })
  await q.createConsumerGroup(1, 'a')
  await q.setRetention({ kind: 'consumer', lane: 1, group: 'a' }, { action: 'archive', afterMs: 0 })
  const e = job()
  await q.publishEvent(1, e)
  await q.pauseConsumerGroup(1, 'a')
  assert.equal((await q.maintainRetention(8)).archived, 1)
  await q.resumeConsumerGroup(1, 'a', { restore: true })
  assert.deepEqual(ids(await drain(q, 1, 'a')), [e.eventId])
  assert.deepEqual(await q.restoreConsumerGroup(1, 'a'), { restored: 0, pending: 0 })
  assert.equal(await q.consumeEvent(1, 'a'), null)
  // A second pause archives into a new list that only the next resume restores.
  await q.pauseConsumerGroup(1, 'a')
  const next = job()
  await q.publishEvent(1, next)
  assert.equal((await q.maintainRetention(8)).archived, 1)
  await q.resumeConsumerGroup(1, 'a', { restore: true })
  assert.deepEqual(ids(await drain(q, 1, 'a')), [next.eventId])
})

// Mark the first saved payload as a packed frame, so that only its decoding fails.
function damagePayload(raw) {
  const start = 21, end = start + raw.readUInt32BE(17)
  const header = JSON.parse(raw.subarray(start, end))
  header.entries[0][0][9] = 0
  const json = Buffer.from(JSON.stringify(header)), size = Buffer.alloc(4)
  size.writeUInt32BE(json.length)
  return Buffer.concat([raw.subarray(0, 17), size, json, raw.subarray(end)])
}

for (const [kind, damage] of [['object', () => Buffer.from('not an object')], ['payload', damagePayload]])
test(`a damaged ${kind} is skipped and the rest still return`, async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = open(t, name, store)
  await q.createConsumerGroup(1, 'a')
  const first = job()
  await q.publishEvent(1, first)
  await sleep(40)
  await q.maintainPersistence()
  const second = job()
  await q.publishEvent(1, second)
  await sleep(40)
  await q.maintainPersistence()
  assert.equal(store.objects.size, 2)
  const [damaged] = store.objects.keys()
  store.objects.set(damaged, damage(store.objects.get(damaged)))
  await wipe(client, name)
  const errors = []
  const peer = open(t, name, store, { onIdleError: error => errors.push(error) })
  await peer.maintainPersistence()
  assert.deepEqual(ids(await drain(peer, 1, 'a')), [second.eventId])
  assert.match(errors[0].message, /damaged/)
})

test('restoring waits for resume, and a plain resume drops the receipts', async t => {
  const name = namespace()
  const sink = memorySink()
  const q = open(t, name, undefined, { retention: { sink } })
  await q.createConsumerGroup(1, 'a')
  await q.setRetention({ kind: 'consumer', lane: 1, group: 'a' }, { action: 'archive', afterMs: 0 })
  await q.publishEvent(1, job())
  await q.pauseConsumerGroup(1, 'a')
  assert.equal((await q.maintainRetention(8)).archived, 1)
  await assert.rejects(q.restoreConsumerGroup(1, 'a'), /resume the subscription/)
  await q.resumeConsumerGroup(1, 'a')
  assert.deepEqual(await q.restoreConsumerGroup(1, 'a'), { restored: 0, pending: 0 })
  assert.equal(await q.consumeEvent(1, 'a'), null)
  assert.equal(sink.pages.size, 1, 'the archive keeps the page')
})

test('deleting a subscription drops its page receipts', async t => {
  const name = namespace()
  const sink = memorySink()
  const client = await redis(t)
  const q = open(t, name, undefined, { retention: { sink } })
  await q.createConsumerGroup(1, 'a')
  await q.setRetention({ kind: 'consumer', lane: 1, group: 'a' }, { action: 'archive', afterMs: 0 })
  await q.publishEvent(1, job())
  await q.pauseConsumerGroup(1, 'a')
  assert.equal((await q.maintainRetention(8)).archived, 1)
  assert.equal((await client.keys(`{tammar:${name}}:archived:*`)).length, 1)
  await q.deleteConsumerGroup(1, 'a')
  assert.deepEqual(await client.keys(`{tammar:${name}}:archived:*`), [])
})

test('a scan moves past a full window of drained subscriptions', { timeout: 60_000 }, async t => {
  const store = new MemoryPersistenceStore()
  const q = open(t, namespace(), store)
  const bases = []
  for (let i = 0; i < 600; i++) bases.push([await q.createConsumerGroup(1, 'g' + i) + '|', 'g' + i])
  await q.publishEvent(1, job())
  await sleep(40)
  await q.maintainPersistence()
  assert.equal(store.objects.size, 1)
  // Only the subscription whose base sorts last keeps a waiting job.
  const last = bases.sort()[599][1]
  await q.publishEvent(1, job())
  for (const [, g] of bases) if (g !== last) await drain(q, 1, g)
  await sleep(40)
  await q.maintainPersistence()
  assert.equal(store.objects.size, 2)
})

test('an interrupted recovery continues without restoring an item twice', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = open(t, name, store)
  await q.createConsumerGroup(1, 'a')
  const jobs = Array.from({ length: 600 }, () => job())
  for (const x of jobs) await q.publishEvent(1, x)
  await sleep(40)
  await q.maintainPersistence()
  await wipe(client, name)
  const errors = []
  const peer = open(t, name, store, { onIdleError: error => errors.push(error) })
  // Fail every batch after the first 256 items until the connection returns.
  const run = peer.engine.run.bind(peer.engine)
  let calls = 0, failing = true
  peer.engine.run = (op, ...rest) => {
    if (op === 'e:restore' && failing && ++calls > 1) throw new Error('lost connection')
    return run(op, ...rest)
  }
  // The background pass or this call meets the failure. Either way the next pass continues.
  await peer.maintainPersistence().catch(error => errors.push(error))
  assert.match(errors.map(String).join(), /lost connection/)
  // Jobs finished in between must not return when the recovery continues.
  const first = await drain(peer, 1, 'a')
  assert.equal(first.length, 256)
  failing = false
  await peer.maintainPersistence()
  assert.deepEqual([...ids(first), ...ids(await drain(peer, 1, 'a'))].sort(), ids(jobs))
})

test('a lapsed lease keeps its epoch while no other worker took the shard', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = open(t, name, store)
  await q.createConsumerGroup(1, 'a')
  await q.publishEvent(1, job())
  await sleep(40)
  await q.maintainPersistence()
  const groups = `{tammar:${name}}:groups`
  const [marker, lease] = await client.hmget(groups, '#persist', '#persist:lease')
  // Expire the lease as a long pause between ticks would.
  await client.hset(groups, '#persist:lease', lease.replace(/\|\d+$/, '|1'))
  await q.publishEvent(1, job())
  await sleep(40)
  await q.maintainPersistence()
  assert.equal(await client.hget(groups, '#persist'), marker)
  assert.equal(store.objects.size, 2, 'only the new job is written')
  assert.ok([...store.objects.keys()].every(key => key.includes('/' + marker + '/')))
})

test('large payloads end a page before the object limit', async t => {
  const store = new MemoryPersistenceStore()
  const q = open(t, namespace(), store)
  await q.createConsumerGroup(1, 'a')
  for (let i = 0; i < 20; i++) await q.publishEvent(1, { ...job(), payload: randomBytes(1 << 20) })
  await sleep(40)
  await q.maintainPersistence()
  const sizes = [...store.objects.values()].map(b => b.length)
  assert.equal(sizes.length, 3)
  assert.ok(sizes.every(n => n <= 9 << 20), String(sizes))
})

test('a job saved by two epochs runs once after a loss', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const a = open(t, name, store)
  await a.createConsumerGroup(1, 'a')
  const x = job()
  await a.publishEvent(1, x)
  await sleep(40)
  await a.maintainPersistence()
  await a.close()
  const b = open(t, name, store)
  await b.maintainPersistence()
  assert.equal(store.objects.size, 2)
  await b.close()
  await wipe(client, name)
  const peer = open(t, name, store)
  const run = peer.engine.run.bind(peer.engine)
  const seen = []
  let first = true
  // The job finishes between the two objects.
  peer.engine.run = async (op, ...rest) => {
    const reply = await run(op, ...rest)
    if (op === 'e:restore' && first) {
      first = false
      seen.push(...await drain(peer, 1, 'a'))
    }
    return reply
  }
  await peer.maintainPersistence()
  seen.push(...await drain(peer, 1, 'a'))
  assert.deepEqual(ids(seen), [x.eventId])
})

test('a failed write after recovery keeps the recovered objects', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = open(t, name, store)
  await q.createConsumerGroup(1, 'a')
  await q.publishEvent(1, job())
  await sleep(40)
  await q.maintainPersistence()
  const saved = [...store.objects.keys()]
  await q.close()
  await wipe(client, name)
  // Restored jobs stay young for a minute, so only the recovered object holds them.
  const peer = new Queue({ url, namespace: name, maintenanceIntervalMs: 0,
    persistence: { store, ageMs: 60_000, intervalMs: 3_600_000, sweepMs: 3_600_000 } })
  t.after(() => peer.close())
  await peer.maintainPersistence()
  await peer.publishEvent(1, job(new Date(Date.now() - 120_000)))
  const put = store.put
  store.put = async () => {
    store.put = put
    throw new Error('put failed')
  }
  await assert.rejects(peer.maintainPersistence({ sweep: true }), /put failed/)
  await peer.maintainPersistence({ sweep: true })
  assert.ok(saved.every(key => store.objects.has(key)))
})

test('strays found by a sweep share objects', async t => {
  const store = new MemoryPersistenceStore()
  const q = open(t, namespace(), store)
  await q.createConsumerGroup(1, 'a')
  // One at a time, so each job is its own member.
  for (let i = 0; i < 3000; i++) await q.publishEvent(1, job())
  await sleep(40)
  await q.maintainPersistence({ sweep: true })
  assert.equal(store.objects.size, 1)
})

test('a second pause before a restore finishes is restored by the next resume', async t => {
  const name = namespace()
  const sink = memorySink()
  const client = await redis(t)
  const q = open(t, name, undefined, { retention: { sink } })
  await q.createConsumerGroup(1, 'a')
  await q.createConsumerGroup(1, 'b')
  await q.setRetention({ kind: 'consumer', lane: 1, group: 'a' }, { action: 'archive', afterMs: 0 })
  const packed = Array.from({ length: 4 }, () => job())
  await q.publishEvents(1, packed)
  await q.pauseConsumerGroup(1, 'a')
  await q.maintainRetention(8)
  // b still holds the packed events, so the restore waits.
  await q.resumeConsumerGroup(1, 'a', { restore: true })
  await q.pauseConsumerGroup(1, 'a')
  const second = [job(), job(), job()]
  for (const e of second) await q.publishEvent(1, e)
  await q.maintainRetention(8)
  await q.resumeConsumerGroup(1, 'a', { restore: true })
  const seen = await drain(q, 1, 'a')
  assert.deepEqual(ids(seen), ids(second))
  await drain(q, 1, 'b')
  await q.restoreConsumerGroup(1, 'a')
  seen.push(...await drain(q, 1, 'a'))
  assert.deepEqual(ids(seen), ids([...packed, ...second]))
  assert.equal(await client.exists(`{tammar:${name}}:archived:p:1:a`, `{tammar:${name}}:restores`), 0)
})

test('restoring onto a live event keeps the receipts of finished deliveries', async t => {
  const name = namespace()
  const sink = memorySink()
  const client = await redis(t)
  const q = open(t, name, undefined, { retention: { sink }, completionGraceMs: 0 })
  for (const g of ['a', 'b', 'c']) await q.createConsumerGroup(1, g)
  // A waiting job on another lane keeps the state hash.
  await q.createConsumerGroup(2, 'z')
  await q.publishEvent(2, job())
  await q.setRetention({ kind: 'consumer', lane: 1, group: 'a' }, { action: 'archive', afterMs: 0 })
  await q.publishEvent(1, job())
  await q.pauseConsumerGroup(1, 'a')
  await q.maintainRetention(8)
  const b = await q.consumeEvent(1, 'b')
  await q.ackEvent(1, 'b', b.receipt)
  await q.resumeConsumerGroup(1, 'a', { restore: true })
  await drain(q, 1, 'a')
  await drain(q, 1, 'c')
  const fields = Object.keys(await client.hgetall(`{tammar:${name}}:state`))
  assert.deepEqual(fields.filter(f => f.startsWith('t:')), [])
})

for (const grace of [0, 60_000]) test(`recovery restores frames as packets with their payloads (grace ${grace})`, async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = open(t, name, store, { completionGraceMs: grace })
  await q.createConsumerGroup(1, 'a')
  await q.createConsumerGroup(1, 'b')
  const batch = Array.from({ length: 200 }, () => job())
  await q.publishEvents(1, batch)
  // b read part of the first frame, so the packets split at its offset.
  for (const row of await q.consumeEvents(1, 'b', 10)) await q.ackEvent(1, 'b', row.receipt)
  await sleep(40)
  await q.maintainPersistence()
  const before = await usage(client, name)
  await wipe(client, name)
  const peer = open(t, name, store, { completionGraceMs: grace })
  await peer.maintainPersistence()
  assert.ok(await usage(client, name) < before * 1.5, 'frames stay packed')
  const payloads = new Map(batch.map(e => [e.eventId, e.payload.toString('hex')]))
  const a = await drain(peer, 1, 'a'), b = await drain(peer, 1, 'b')
  assert.equal(a.length, 200)
  assert.equal(b.length, 190)
  for (const row of [...a, ...b]) assert.equal(Buffer.from(row.payload).toString('hex'), payloads.get(row.eventId))
})

test('an interrupted packed recovery continues without restoring a job twice', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  // Without completion history, only the progress map stops a second restore.
  const q = open(t, name, store, { completionGraceMs: 0 })
  await q.createConsumerGroup(1, 'a')
  const batch = Array.from({ length: 3000 }, () => job())
  for (let i = 0; i < batch.length; i += 1000) await q.publishEvents(1, batch.slice(i, i + 1000))
  await sleep(40)
  await q.maintainPersistence()
  await wipe(client, name)
  const peer = open(t, name, store, { completionGraceMs: 0 })
  const run = peer.engine.run.bind(peer.engine)
  let packs = 0, failing = true
  peer.engine.run = (op, ...rest) => op === 'e:pack' && failing && ++packs > 1
    ? Promise.reject(new Error('lost connection')) : run(op, ...rest)
  await assert.rejects(peer.maintainPersistence(), /lost connection/)
  const seen = await drain(peer, 1, 'a')
  assert.equal(seen.length, 1000)
  failing = false
  await peer.maintainPersistence()
  seen.push(...await drain(peer, 1, 'a'))
  assert.deepEqual(ids(seen), ids(batch))
})

// With zero grace, only the plan stops the second epoch's copy.
for (const grace of [0, 60_000]) test(`a frame saved by two epochs runs once after a loss (grace ${grace})`, async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const a = open(t, name, store, { completionGraceMs: grace })
  await a.createConsumerGroup(1, 'a')
  const batch = Array.from({ length: 100 }, () => job())
  await a.publishEvents(1, batch)
  await sleep(40)
  await a.maintainPersistence()
  await a.close()
  const b = open(t, name, store, { completionGraceMs: grace })
  await b.maintainPersistence()
  await b.close()
  await wipe(client, name)
  const peer = open(t, name, store, { completionGraceMs: grace })
  const run = peer.engine.run.bind(peer.engine)
  const seen = []
  let first = true
  peer.engine.run = async (op, ...rest) => {
    const reply = await run(op, ...rest)
    if (op === 'e:pack' && first) {
      first = false
      seen.push(...await drain(peer, 1, 'a'))
    }
    return reply
  }
  await peer.maintainPersistence()
  seen.push(...await drain(peer, 1, 'a'))
  assert.deepEqual(ids(seen), ids(batch))
})

test('a packet whose subscriptions were saved in different objects reaches all of them', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = open(t, name, store)
  await q.createConsumerGroup(1, 'a')
  await q.createConsumerGroup(1, 'b')
  // 10 MiB of 64 KiB frames fill more than one object, so a's and b's frames land apart.
  const batch = Array.from({ length: 10000 }, () => ({ ...job(), payload: randomBytes(1000) }))
  for (let i = 0; i < batch.length; i += 1000) await q.publishEvents(1, batch.slice(i, i + 1000))
  await sleep(40)
  await q.maintainPersistence()
  assert.ok(store.objects.size >= 2)
  await wipe(client, name)
  const peer = open(t, name, store)
  await peer.maintainPersistence()
  assert.deepEqual(ids(await drain(peer, 1, 'a')), ids(batch))
  assert.deepEqual(ids(await drain(peer, 1, 'b')), ids(batch))
})

// The first object restores b's copies held in later objects, or with a ahead, waits for the object that restores its first packet.
for (const ahead of [false, true]) test(`a recovery interrupted between objects restores a split packet once per subscription (a ahead: ${ahead})`, async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  // Without completion history, only the progress marks stop a second restore.
  const q = open(t, name, store, { completionGraceMs: 0 })
  await q.createConsumerGroup(1, 'a')
  await q.createConsumerGroup(1, 'b')
  const batch = Array.from({ length: 10000 }, () => ({ ...job(), payload: randomBytes(1000) }))
  for (let i = 0; i < batch.length; i += 1000) await q.publishEvents(1, batch.slice(i, i + 1000))
  const read = new Set()
  if (ahead) for (const row of await q.consumeEvents(1, 'a', 10)) {
    read.add(row.eventId)
    await q.ackEvent(1, 'a', row.receipt)
  }
  await sleep(40)
  await q.maintainPersistence()
  const keys = await store.list('')
  assert.ok(keys.length >= 2)
  await wipe(client, name)
  const peer = open(t, name, store, { completionGraceMs: 0 })
  const run = peer.engine.run.bind(peer.engine)
  let failing = true
  // Stop when the second object starts. The first restored its packets for both subscriptions.
  peer.engine.run = (op, p, ...rest) => failing && op === 'p:progress' && p.field === keys[1] && !p.start && !p.finish
    ? Promise.reject(new Error('lost connection')) : run(op, p, ...rest)
  await assert.rejects(peer.maintainPersistence(), /lost connection/)
  const a = await drain(peer, 1, 'a'), b = await drain(peer, 1, 'b')
  assert.ok(b.length > 0)
  failing = false
  await peer.maintainPersistence()
  a.push(...await drain(peer, 1, 'a'))
  b.push(...await drain(peer, 1, 'b'))
  assert.deepEqual(ids(a), ids(batch.filter(e => !read.has(e.eventId))))
  assert.deepEqual(ids(b), ids(batch))
})

test('sharded recovery restores each shard\'s packets', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const shards = [url, url, url]
  const q = open(t, name, store, { shards, url: undefined })
  await q.createConsumerGroup(1, 'a')
  await q.createConsumerGroup(1, 'b')
  const batch = Array.from({ length: 2000 }, () => job())
  for (let i = 0; i < batch.length; i += 1000) await q.publishEvents(1, batch.slice(i, i + 1000))
  const read = new Set()
  for (const row of await q.consumeEvents(1, 'b', 10)) {
    read.add(row.eventId)
    await q.ackEvent(1, 'b', row.receipt)
  }
  await sleep(40)
  await q.maintainPersistence()
  const before = await usage(client, name)
  for (const key of await client.keys(`{tammar:${name}*}:*`)) await client.del(key)
  const peer = open(t, name, store, { shards, url: undefined })
  await peer.maintainPersistence()
  assert.ok(await usage(client, name) < before * 1.5, 'frames stay packed')
  assert.deepEqual(ids(await drain(peer, 1, 'a')), ids(batch))
  assert.deepEqual(ids(await drain(peer, 1, 'b')), ids(batch.filter(e => !read.has(e.eventId))))
})
