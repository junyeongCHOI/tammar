import assert from 'node:assert/strict'
import { randomBytes, randomUUID } from 'node:crypto'
import { test as nodeTest } from 'node:test'
import { gzipSync } from 'node:zlib'
import { archiveHeader, encodePage, pageMagic } from '../dist/archive-format.js'
import { MemoryPersistenceStore, Queue, S3PersistenceStore } from '../dist/index.js'
import { waitUntil } from './wait-until.mjs'

const test = process.env.TAMMAR_TEST_CONTAINER === '1' ? nodeTest : nodeTest.skip
const url = 'redis://127.0.0.1:6379'
const namespace = () => 'persist' + randomBytes(8).toString('hex')
const ageMs = 20
const waitForAge = (since = Date.now()) => waitUntil(since + ageMs)
const job = (at = null, payload = randomBytes(48)) => ({ eventId: randomUUID(), type: 'job', payload, scheduledAt: at })

function open(t, name, store, { persistenceAgeMs = ageMs, secret, ...options } = {}) {
  const queue = new Queue({
    url, namespace: name, maintenanceIntervalMs: 0, ...options,
    persistence: store && { store, ageMs: persistenceAgeMs, intervalMs: 3_600_000, sweepMs: 3_600_000, secret },
  })
  t.after(() => queue.close())
  return queue
}

// An opening scan may otherwise save the first jobs while a large test
// batch is still being published. Recovery peers must run their normal startup.
async function openFresh(t, name, store, options) {
  const queue = open(t, name, store, options)
  await queue.maintainPersistence()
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

async function drainPages(queue, lane, group) {
  const seen = []
  for (const scheduled of [false, true]) {
    for (let rows; (rows = await queue.consumeEvents(lane, group, 512, { scheduled })).length;) {
      seen.push(...rows)
      assert.equal(await queue.ackEvents(lane, group, rows.map(row => row.receipt)), rows.length)
    }
  }
  return seen
}

// The caller disables automatic batching to publish an independent member for each job.
async function publishSingles(queue, jobs) {
  for (let i = 0; i < jobs.length; i += 128) {
    const accepted = await Promise.all(jobs.slice(i, i + 128).map(event => queue.publishEvent(1, event)))
    assert.ok(accepted.every(Boolean))
  }
}

const ids = rows => rows.map(row => row.eventId).sort()

// Recovery runs once in the background when the queue opens. Check errors
// from that pass as well as the foreground rejection in the interrupted tests.
function interruptedPeer(t, name, store, options) {
  const errors = []
  const peer = open(t, name, store, { ...options, onIdleError: error => errors.push(error) })
  t.after(() => {
    for (const error of errors) assert.match(error.message, /lost connection/)
  })
  return peer
}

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

test('persistence skips jobs that are still young', async t => {
  const store = new MemoryPersistenceStore()
  const q = open(t, namespace(), store, { persistenceAgeMs: 60_000 })
  await q.createConsumerGroup(1, 'a')
  await q.publishEvent(1, job())
  await q.maintainPersistence()
  assert.equal(store.objects.size, 0)
  await q.maintainPersistence({ sweep: true })
  assert.equal(store.objects.size, 0)
})

test('old jobs survive a lost namespace with their IDs, payloads and subscriptions', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = await openFresh(t, name, store)
  await q.createConsumerGroup(1, 'a', { maxRetries: 3, ackTimeoutMs: 60_000 })
  await q.createConsumerGroup(1, 'b')
  await q.createConsumerGroup(2, 'solo')
  const shared = [job(), job(), job()]
  const solo = [job(), job(new Date(Date.now() - 60_000))]
  for (const e of shared) await q.publishEvent(1, e)
  await q.publishEvent(2, solo[0])
  const published = Date.now()
  await q.publishEvent(2, solo[1])
  await waitForAge(published)
  await q.maintainPersistence()
  assert.equal(store.objects.size, 1)
  // A job finished before the loss can return, but none of the waiting ones may be lost.
  const [first] = await drain(q, 1, 'b')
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
  const q = await openFresh(t, name, store)
  await q.createConsumerGroup(1, 'a', { ackTimeoutMs: 500, maxRetries: 5, retryDelayMs: 0 })
  const early = job()
  await q.publishEvent(1, early)
  const claimed = await q.consumeEvent(1, 'a')
  assert.equal(claimed.eventId, early.eventId)
  await waitUntil(+claimed.ackDueAt + 1)
  const late = job()
  await q.publishEvent(1, late)
  await waitForAge()
  await q.maintainPersistence()
  const scannedAt = Date.now()
  assert.equal(store.objects.size, 1)
  // The expired lease requeues the early job at its old deadline, behind the scan cursor.
  await q.maintainConsumerEvents()
  await waitForAge(scannedAt)
  await q.maintainPersistence()
  assert.equal(store.objects.size, 1, 'a scan never looks behind its cursor')
  await q.maintainPersistence({ sweep: true })
  assert.equal(store.objects.size, 2)

  await wipe(client, name)
  const peer = open(t, name, store)
  await peer.maintainPersistence()
  const recoveredAt = Date.now()
  const rows = await drain(peer, 1, 'a')
  assert.deepEqual(ids(rows), ids([early, late]))
  await waitForAge(recoveredAt)
  await peer.maintainPersistence({ sweep: true })
  assert.equal(store.objects.size, 0, 'finished objects and the old epoch are deleted')
})

test('packed batches and future schedules', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = await openFresh(t, name, store)
  await q.createConsumerGroup(3, 'a')
  await q.createConsumerGroup(3, 'b')
  const batch = Array.from({ length: 50 }, () => job())
  await q.publishEvents(3, batch)
  const published = Date.now()
  // Items scheduled apart are saved one by one.
  const spread = Array.from({ length: 5 }, (_, i) => job(new Date(Date.now() - 1000 * (i + 1))))
  await q.publishEvents(3, spread)
  const later = job(new Date(Date.now() + 3_600_000))
  await q.publishEvent(3, later)
  // Part of a frame is already claimed. Only the rest is saved.
  const [claimed] = await q.consumeEvents(3, 'b', 1)
  assert.ok(claimed && await q.ackEvent(3, 'b', claimed.receipt))
  await waitForAge(published)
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
  const a = await openFresh(t, name, store)
  const b = open(t, name, store)
  await a.createConsumerGroup(1, 'a')
  for (let i = 0; i < 3; i++) await a.publishEvent(1, job())
  await waitForAge()
  await a.maintainPersistence()
  await b.maintainPersistence()
  assert.equal(store.objects.size, 1)
  const [old] = store.objects.keys()
  await a.close()
  await b.maintainPersistence()
  assert.equal(store.objects.size, 2)
  await waitForAge()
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

function manifestOf(body) {
  const prefix = Buffer.byteLength('TAMMAR-PERSIST/1\n')
  return JSON.parse(body.toString('utf8', prefix + 4, prefix + 4 + body.readUInt32BE(prefix)))
}

// Mark the first saved payload as a packed frame, so that only its decoding fails.
function damagePayload(raw) {
  const end = 21 + raw.readUInt32BE(17)
  const header = manifestOf(raw)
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
  const q = await openFresh(t, name, store)
  await q.createConsumerGroup(1, 'a')
  const first = job()
  await q.publishEvent(1, first)
  await waitForAge()
  await q.maintainPersistence()
  const second = job()
  await q.publishEvent(1, second)
  await waitForAge()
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

test('with a secret, only objects signed for their key are restored', async t => {
  const name = namespace(), secret = 's'.repeat(32)
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const signed = options => open(t, name, store, { ...options, secret })
  const q = signed()
  await q.maintainPersistence()
  await q.createConsumerGroup(1, 'a')
  const jobs = Array.from({ length: 4 }, () => job())
  for (const e of jobs) {
    await q.publishEvent(1, e)
    await waitForAge()
    await q.maintainPersistence()
  }
  const keys = [...store.objects.keys()].sort()
  assert.equal(keys.length, 4)
  const forged = Buffer.from(store.objects.get(keys[0]))
  forged[forged.length - 1] ^= 1
  store.objects.set(keys[0], forged)
  store.objects.set(keys[1], store.objects.get(keys[1]).subarray(17 + 32))
  store.objects.set(keys[2], store.objects.get(keys[3]))
  await wipe(client, name)
  const errors = []
  await signed({ onIdleError: error => errors.push(error) }).maintainPersistence()
  assert.deepEqual(ids(await drain(q, 1, 'a')), [jobs[3].eventId])
  assert.equal(errors.length, 3)
  for (const error of errors) assert.match(error.cause.message, /no valid signature/)
})

test('a worker without the secret still restores signed objects', async t => {
  const name = namespace(), store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = open(t, name, store, { secret: Buffer.alloc(32, 1) })
  await q.maintainPersistence()
  await q.createConsumerGroup(1, 'a')
  const e = job()
  await q.publishEvent(1, e)
  await waitForAge()
  await q.maintainPersistence()
  await wipe(client, name)
  const peer = open(t, name, store)
  await peer.maintainPersistence()
  assert.deepEqual(ids(await drain(peer, 1, 'a')), [e.eventId])
  assert.throws(() => open(t, name, store, { secret: 'short' }), /secret/)
})

nodeTest('the S3 store refuses an object over 1 GiB', async () => {
  const store = new S3PersistenceStore({ bucket: 'test', client: { async send() {} } })
  store.send = async () => ({ ContentLength: 2 ** 30 + 1, Body: { transformToByteArray: () => assert.fail('read') } })
  await assert.rejects(store.get('key'), /exceeds 1 GiB/)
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
  const q = await openFresh(t, namespace(), store)
  const bases = await Promise.all(Array.from({ length: 600 }, async (_, i) => {
    const name = 'g' + i
    return [await q.createConsumerGroup(1, name) + '|', name]
  }))
  const jobs = [job(), job()]
  await q.publishEvent(1, jobs[0])
  await waitForAge()
  await q.maintainPersistence()
  assert.equal(store.objects.size, 1)
  // Only the subscription whose base sorts last keeps a waiting job.
  const drained = bases.sort().slice(0, -1)
  await q.publishEvent(1, jobs[1])
  const published = Date.now()
  const expected = ids(jobs)
  for (let i = 0; i < drained.length; i += 32) {
    await Promise.all(drained.slice(i, i + 32).map(async ([, group]) => {
      const rows = await q.consumeEvents(1, group, 3)
      assert.deepEqual(ids(rows), expected)
      assert.equal(await q.ackEvents(1, group, rows.map(row => row.receipt)), 2)
    }))
  }
  await waitForAge(published)
  await q.maintainPersistence()
  assert.equal(store.objects.size, 2)
})

test('an interrupted recovery continues without restoring an item twice', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = await openFresh(t, name, store, { autoBatch: false })
  await q.createConsumerGroup(1, 'a')
  const jobs = Array.from({ length: 600 }, () => job())
  await publishSingles(q, jobs)
  await waitForAge()
  await q.maintainPersistence()
  await wipe(client, name)
  const errors = []
  const peer = open(t, name, store, { onIdleError: error => errors.push(error) })
  // Fail every batch after the first 256 items until the connection returns.
  const run = peer.engine.run.bind(peer.engine)
  let calls = 0, sent = 0, failing = true
  peer.engine.run = (op, ...rest) => {
    if (op === 'e:restore' && failing && ++calls > 1) throw new Error('lost connection')
    if (op === 'e:restore') sent += rest[0].items.length
    return run(op, ...rest)
  }
  // The background pass or this call meets the failure. Either way the next pass continues.
  await peer.maintainPersistence().catch(error => errors.push(error))
  assert.match(errors.map(String).join(), /lost connection/)
  // Jobs finished in between must not return when the recovery continues.
  const first = await drainPages(peer, 1, 'a')
  assert.equal(first.length, 256)
  failing = false
  await peer.maintainPersistence()
  first.push(...await drainPages(peer, 1, 'a'))
  assert.deepEqual(ids(first), ids(jobs))
  assert.equal(sent, jobs.length, 'a restored job is not sent again')
})

test('a lapsed lease keeps its epoch while no other worker took the shard', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = await openFresh(t, name, store)
  await q.createConsumerGroup(1, 'a')
  await q.publishEvent(1, job())
  await waitForAge()
  await q.maintainPersistence()
  const groups = `{tammar:${name}}:groups`
  const [marker, lease] = await client.hmget(groups, '#persist', '#persist:lease')
  // Expire the lease as a long pause between ticks would.
  await client.hset(groups, '#persist:lease', lease.replace(/\|\d+$/, '|1'))
  await q.publishEvent(1, job())
  await waitForAge()
  await q.maintainPersistence()
  assert.equal(await client.hget(groups, '#persist'), marker)
  assert.equal(store.objects.size, 2, 'only the new job is written')
  assert.ok([...store.objects.keys()].every(key => key.includes('/' + marker + '/')))
})

test('large payloads end a page before the object limit', async t => {
  const store = new MemoryPersistenceStore()
  const q = await openFresh(t, namespace(), store)
  await q.createConsumerGroup(1, 'a')
  for (let i = 0; i < 20; i++) await q.publishEvent(1, job(null, randomBytes(1 << 20)))
  await waitForAge()
  await q.maintainPersistence()
  const sizes = [...store.objects.values()].map(b => b.length)
  assert.equal(sizes.length, 3)
  assert.ok(sizes.every(n => n <= 9 << 20), String(sizes))
})

test('a job saved by two epochs runs once after a loss', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const a = await openFresh(t, name, store)
  await a.createConsumerGroup(1, 'a')
  const x = job()
  await a.publishEvent(1, x)
  await waitForAge()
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
  const q = await openFresh(t, name, store)
  await q.createConsumerGroup(1, 'a')
  await q.publishEvent(1, job())
  await waitForAge()
  await q.maintainPersistence()
  const saved = [...store.objects.keys()]
  await q.close()
  await wipe(client, name)
  // Restored jobs stay young for a minute, so only the recovered object holds them.
  const peer = open(t, name, store, { persistenceAgeMs: 60_000 })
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
  const q = await openFresh(t, namespace(), store, { autoBatch: false })
  await q.createConsumerGroup(1, 'a')
  await publishSingles(q, Array.from({ length: 3000 }, () => job()))
  await waitForAge()
  assert.equal(store.objects.size, 0, 'the sweep must see all 3000 unsaved jobs')
  await q.maintainPersistence({ sweep: true })
  assert.equal(store.objects.size, 1)
  const [body] = store.objects.values()
  assert.equal(manifestOf(body).entries.length, 3000)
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

test('one scan page fetches its independent bodies in a single request', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const q = await openFresh(t, name, store, { compression: false })
  await q.createConsumerGroup(1, 'a')
  for (let i = 0; i < 2; i++) await q.publishEvents(1, Array.from({ length: 1000 }, () => job()))
  await waitForAge()
  const run = q.engine.run.bind(q.engine)
  const counts = []
  q.engine.run = (op, params, ...rest) => {
    if (op === 'p:bodies') counts.push(params.keys.length)
    return run(op, params, ...rest)
  }
  await q.maintainPersistence()
  assert.equal(counts.reduce((a, b) => a + b, 0), 2000)
  assert.equal(counts.length, 2)
  assert.equal(store.objects.size, 1)
})

test('saved packets share identical ID suffixes but keep distinct offsets', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = await openFresh(t, name, store)
  for (const group of ['a', 'b', 'c']) await q.createConsumerGroup(1, group)
  const batch = Array.from({ length: 64 }, () => job())
  await q.publishEvents(1, batch)
  const seen = await q.consumeEvents(1, 'b', 5)
  await q.ackEvents(1, 'b', seen.map(r => r.receipt))
  await waitForAge()
  await q.maintainPersistence()
  const [body] = store.objects.values()
  const manifest = manifestOf(body)
  assert.equal(manifest.frames.length, 3)
  assert.equal(new Set(manifest.frames.map(row => row[2])).size, 2)
  await wipe(client, name)
  const peer = open(t, name, store)
  await peer.maintainPersistence()
  for (const group of ['a', 'b', 'c']) {
    const rows = await drain(peer, 1, group)
    assert.deepEqual(ids(group === 'b' ? [...rows, ...seen] : rows), ids(batch))
  }
})

nodeTest('S3 retries only remaining keys in groups of 16 when multi-delete is unsupported', async () => {
  const keys = Array.from({ length: 2020 }, (_, i) => String(i))
  const signal = new AbortController().signal
  for (const httpStatusCode of [405, 501]) {
    const store = new S3PersistenceStore({ bucket: 'test', prefix: 'p/', client: { async send() {} } })
    const singles = []
    let batch = 0, active = 0, peak = 0
    store.send = async (cmd, input, cancellation) => {
      assert.equal(cancellation, signal)
      if (cmd === 'DeleteObjectsCommand') {
        if (++batch === 1) return {}
        throw Object.assign(new Error('unsupported'), { $metadata: { httpStatusCode } })
      }
      assert.equal(cmd, 'DeleteObjectCommand')
      singles.push(input.Key)
      peak = Math.max(peak, ++active)
      await Promise.resolve()
      active--
    }
    await store.deleteMany(keys, signal)
    assert.equal(batch, 2)
    assert.equal(peak, 16)
    assert.deepEqual(singles, keys.slice(1000).map(key => 'p/' + key))
  }
})

nodeTest('S3 propagates deletion errors other than unsupported multi-delete', async () => {
  const store = new S3PersistenceStore({ bucket: 'test', client: { async send() {} } })
  for (const httpStatusCode of [403, 500]) {
    const error = Object.assign(new Error('failed'), { $metadata: { httpStatusCode } })
    store.send = async cmd => {
      assert.equal(cmd, 'DeleteObjectsCommand')
      throw error
    }
    await assert.rejects(store.deleteMany(['a', 'b']), e => e === error)
  }
  store.send = async cmd => {
    if (cmd === 'DeleteObjectsCommand') throw { $metadata: { httpStatusCode: 405 } }
    throw new Error('single failed')
  }
  await assert.rejects(store.deleteMany(['a', 'b']), /single failed/)
})

nodeTest('S3 multi-delete respects custom delete hooks', async () => {
  const signal = new AbortController().signal
  const deleted = []
  class CustomStore extends S3PersistenceStore {
    async delete(key, cancellation) {
      assert.equal(cancellation, signal)
      deleted.push(key)
    }
  }
  const store = new CustomStore({ bucket: 'test', client: { async send() { assert.fail('bypassed delete') } } })
  await store.deleteMany(['a', 'b'], signal)
  assert.deepEqual(deleted, ['a', 'b'])
})

nodeTest('S3 deletes keys that XML cannot represent individually, including invalid prefixes', async () => {
  const unsafe = ['\0', '\x08', '\x0b', '\x0c', '\x0e', '\x1f', '\ufffe', '\uffff', '\ud800', '\udfff']
  const safe = ['한글', '🦘', 'a\tb', 'a\nb', 'a\rb', 'a&b']
  for (const prefix of ['prefix/', ...unsafe]) {
    const store = new S3PersistenceStore({ bucket: 'test', prefix, client: { async send() {} } })
    const singles = [], batched = []
    store.send = async (cmd, input) => {
      if (cmd === 'DeleteObjectsCommand') batched.push(...input.Delete.Objects.map(item => item.Key))
      else singles.push(input.Key)
      return {}
    }
    const keys = [...unsafe, ...safe]
    await store.deleteMany(keys)
    assert.deepEqual(singles, (prefix === 'prefix/' ? unsafe : keys).map(key => prefix + key))
    assert.deepEqual(batched, (prefix === 'prefix/' ? safe : []).map(key => prefix + key))
  }
})

test('S3 recovery overlaps small reads and retries a failed multi-object sweep', async t => {
  const name = namespace()
  const store = new S3PersistenceStore({ bucket: 'test', client: { async send() {} } })
  const objects = new Map()
  const overlapping = Promise.withResolvers()
  let readGuard
  let peak = 0, active = 0, attempts = 0
  store.send = async (cmd, input) => {
    if (cmd === 'PutObjectCommand') return objects.set(input.Key, input.Body)
    if (cmd === 'ListObjectsV2Command')
      return { Contents: [...objects].map(([Key, value]) => ({ Key, Size: value.length })) }
    if (cmd === 'GetObjectCommand') {
      peak = Math.max(peak, ++active)
      if (!readGuard) readGuard = setTimeout(() => overlapping.reject(new Error('S3 reads did not overlap')), 5000)
      if (active === 2) {
        clearTimeout(readGuard)
        overlapping.resolve()
      }
      try {
        await overlapping.promise
        return { Body: { transformToByteArray: () => objects.get(input.Key) } }
      } finally {
        active--
      }
    }
    // On a slow machine the peer saves the restored jobs again, and that object is deleted by itself.
    if (cmd === 'DeleteObjectCommand') return objects.delete(input.Key)
    assert.equal(cmd, 'DeleteObjectsCommand')
    if (++attempts === 1) return { Errors: [{ Code: 'InternalError' }] }
    for (const { Key } of input.Delete.Objects) objects.delete(Key)
    return {}
  }
  const client = await redis(t)
  const q = await openFresh(t, name, store)
  await q.createConsumerGroup(1, 'a')
  const batch = Array.from({ length: 3 }, () => job())
  for (const item of batch) {
    await q.publishEvent(1, item)
    await waitForAge()
    await q.maintainPersistence()
  }
  assert.equal(objects.size, 3)
  await wipe(client, name)
  const peer = open(t, name, store)
  await peer.maintainPersistence()
  const recoveredAt = Date.now()
  assert.ok(peak > 1 && peak <= 4)
  assert.deepEqual(ids(await drain(peer, 1, 'a')), ids(batch))
  await waitForAge(recoveredAt)
  await assert.rejects(peer.maintainPersistence({ sweep: true }), /InternalError/)
  assert.equal(objects.size, 3)
  await peer.maintainPersistence({ sweep: true })
  assert.equal(objects.size, 0)
  assert.equal(attempts, 2)
})

for (const grace of [0, 60_000]) test(`recovery restores frames as packets with their payloads (grace ${grace})`, async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = await openFresh(t, name, store, { completionGraceMs: grace })
  await q.createConsumerGroup(1, 'a')
  await q.createConsumerGroup(1, 'b')
  const batch = Array.from({ length: 200 }, () => job())
  await q.publishEvents(1, batch)
  // b read part of the first frame, so the packets split at its offset.
  for (const row of await q.consumeEvents(1, 'b', 10)) await q.ackEvent(1, 'b', row.receipt)
  await waitForAge()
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
  const q = await openFresh(t, name, store, { completionGraceMs: 0 })
  await q.createConsumerGroup(1, 'a')
  const batch = Array.from({ length: 3000 }, () => job())
  for (let i = 0; i < batch.length; i += 1000) await q.publishEvents(1, batch.slice(i, i + 1000))
  await waitForAge()
  await q.maintainPersistence()
  await wipe(client, name)
  const peer = interruptedPeer(t, name, store, { completionGraceMs: 0 })
  const run = peer.engine.run.bind(peer.engine)
  let packs = 0, failing = true
  peer.engine.run = (op, ...rest) => op === 'e:pack' && ++packs > 1 && failing
    ? Promise.reject(new Error('lost connection')) : run(op, ...rest)
  await assert.rejects(peer.maintainPersistence(), /lost connection/)
  const seen = await drainPages(peer, 1, 'a')
  assert.equal(seen.length, 1000)
  failing = false
  packs = 0
  await peer.maintainPersistence()
  assert.equal(packs, 2, 'a restored packet is not sent again')
  seen.push(...await drainPages(peer, 1, 'a'))
  assert.deepEqual(ids(seen), ids(batch))
})

// With zero grace, only the plan stops the second epoch's copy.
for (const grace of [0, 60_000]) test(`a frame saved by two epochs runs once after a loss (grace ${grace})`, async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const a = await openFresh(t, name, store, { completionGraceMs: grace })
  await a.createConsumerGroup(1, 'a')
  const batch = Array.from({ length: 100 }, () => job())
  await a.publishEvents(1, batch)
  await waitForAge()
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

const packetRecovery = [
  { title: 'a packet whose subscriptions were saved in different objects reaches all of them' },
  ...[false, true].map(ahead => ({ ahead, interrupt: true,
    title: `a recovery interrupted between objects restores a split packet once per subscription (a ahead: ${ahead})` }))
]
// The first object restores b's copies held in later objects, or with a ahead, waits for the object that restores its first packet.
for (const { title, interrupt, ahead } of packetRecovery) test(title, async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  // Without completion history, only the progress marks stop a second restore.
  const options = interrupt ? { completionGraceMs: 0 } : {}
  const q = await openFresh(t, name, store, options)
  await q.createConsumerGroup(1, 'a')
  await q.createConsumerGroup(1, 'b')
  // Enough incompressible frames to fill more than one object before b's copies are scanned.
  const bodies = randomBytes(10_000 * 1000)
  const batch = Array.from({ length: 10_000 }, (_, i) => job(null, bodies.subarray(i * 1000, (i + 1) * 1000)))
  for (let i = 0; i < batch.length; i += 1000) await q.publishEvents(1, batch.slice(i, i + 1000))
  const read = new Set()
  if (ahead) {
    const rows = await q.consumeEvents(1, 'a', 10)
    assert.equal(rows.length, 10)
    for (const row of rows) {
      read.add(row.eventId)
      assert.equal(await q.ackEvent(1, 'a', row.receipt), true)
    }
    assert.equal(read.size, rows.length)
  }
  await waitForAge()
  await q.maintainPersistence()
  const keys = await store.list('')
  assert.ok(keys.length >= 2)
  await wipe(client, name)
  const peer = interrupt ? interruptedPeer(t, name, store, options) : open(t, name, store, options)
  const a = [], b = []
  if (interrupt) {
    const run = peer.engine.run.bind(peer.engine)
    // Stop when the second object starts. The first restored its packets for both subscriptions.
    peer.engine.run = (op, p, ...rest) => op === 'e:pack' && p.restore.pages[0][0] === keys[1]
      ? Promise.reject(new Error('lost connection')) : run(op, p, ...rest)
    await assert.rejects(peer.maintainPersistence(), /lost connection/)
    peer.engine.run = run
    a.push(...await drainPages(peer, 1, 'a'))
    b.push(...await drainPages(peer, 1, 'b'))
    assert.ok(b.length > 0)
  }
  await peer.maintainPersistence()
  a.push(...await drainPages(peer, 1, 'a'))
  b.push(...await drainPages(peer, 1, 'b'))
  const expected = ids(batch)
  assert.deepEqual(ids(a), expected.filter(id => !read.has(id)))
  assert.deepEqual(ids(b), expected)
})

test('sharded recovery restores each shard\'s packets', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const shards = [url, url, url]
  const q = await openFresh(t, name, store, { shards, url: undefined })
  await q.createConsumerGroup(1, 'a')
  await q.createConsumerGroup(1, 'b')
  const batch = Array.from({ length: 2000 }, () => job())
  for (let i = 0; i < batch.length; i += 1000) await q.publishEvents(1, batch.slice(i, i + 1000))
  const read = new Set()
  for (const row of await q.consumeEvents(1, 'b', 10)) {
    read.add(row.eventId)
    await q.ackEvent(1, 'b', row.receipt)
  }
  await waitForAge()
  await q.maintainPersistence()
  const before = await usage(client, name)
  for (const key of await client.keys(`{tammar:${name}*}:*`)) await client.del(key)
  const peer = open(t, name, store, { shards, url: undefined })
  await peer.maintainPersistence()
  assert.ok(await usage(client, name) < before * 1.5, 'frames stay packed')
  const expected = ids(batch)
  assert.deepEqual(ids(await drainPages(peer, 1, 'a')), expected)
  assert.deepEqual(ids(await drainPages(peer, 1, 'b')), expected.filter(id => !read.has(id)))
})

// One subscription's retry is a separate job while another still has the packet that holds it.
for (const [packed, separate] of [['a', 'b'], ['b', 'a']]) {
  test(`recovery restores ${separate}'s retries and ${packed}'s packets of the same jobs`, async t => {
    const name = namespace()
    const store = new MemoryPersistenceStore()
    const client = await redis(t)
    const q = await openFresh(t, name, store)
    for (const group of ['a', 'b']) await q.createConsumerGroup(1, group, { maxRetries: 3, retryDelayMs: 1 })
    const batch = Array.from({ length: 256 }, () => job())
    await q.publishEvents(1, batch)
    const rows = await q.consumeEvents(1, separate, 100)
    const failed = rows.filter((_, i) => i % 10 === 0)
    await q.ackEvents(1, separate, rows.filter(row => !failed.includes(row)).map(row => row.receipt))
    await waitForAge()
    await q.maintainPersistence()
    await q.failEvents(1, separate, failed.map(row => row.receipt), 'retry')
    await waitForAge()
    await q.maintainConsumerEvents()
    await waitForAge()
    await q.maintainPersistence({ sweep: true })
    const before = await usage(client, name)
    await wipe(client, name)
    const peer = open(t, name, store)
    const run = peer.engine.run.bind(peer.engine)
    const seen = { a: [], b: [] }
    // A worker finishes whatever is back before recovery restores the next part.
    peer.engine.run = async (op, ...rest) => {
      const reply = await run(op, ...rest)
      if (op === 'e:pack' || op === 'e:restore') {
        peer.engine.run = run
        assert.ok(await usage(client, name) < before * 1.5, 'frames stay packed')
        for (const group of ['a', 'b']) seen[group].push(...await drainPages(peer, 1, group))
      }
      return reply
    }
    await peer.maintainPersistence()
    for (const group of ['a', 'b']) seen[group].push(...await drainPages(peer, 1, group))
    const expected = { [packed]: ids(batch), [separate]: ids(batch.filter(row =>
      !rows.some(r => r.eventId === row.eventId) || failed.some(r => r.eventId === row.eventId))) }
    for (const group of ['a', 'b'])
      assert.deepEqual([...new Set(ids(seen[group]))], expected[group], group)
  })
}

test('recovery merges subscriptions saved separately for one job', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = await openFresh(t, name, store, { autoBatch: false })
  for (const group of ['a', 'b']) await q.createConsumerGroup(1, group, { maxRetries: 3, retryDelayMs: 1 })
  const only = job()
  await q.publishEvent(1, only)
  const { receipt } = await q.consumeEvent(1, 'b')
  await waitForAge()
  await q.maintainPersistence()
  await q.failEvent(1, 'b', receipt, 'retry')
  await waitForAge()
  await q.maintainConsumerEvents()
  await waitForAge()
  await q.maintainPersistence()
  assert.equal((await store.list('')).length, 2)
  await wipe(client, name)
  const peer = open(t, name, store)
  const run = peer.engine.run.bind(peer.engine)
  const seen = []
  peer.engine.run = async (op, ...rest) => {
    const reply = await run(op, ...rest)
    if (op === 'e:restore') for (const group of ['a', 'b']) seen.push(...(await drain(peer, 1, group)).map(row => group + row.eventId))
    return reply
  }
  await peer.maintainPersistence()
  assert.deepEqual(seen, ['a' + only.eventId, 'b' + only.eventId])
})

// Each run stops recovery at a different call to Valkey or the store, before it is sent or before its reply arrives.
for (const groups of [['a'], ['a', 'b']]) for (const grace of [0, 3_600_000])
  test(`a recovery cut at any point neither loses nor repeats a job (groups ${groups}, grace ${grace})`, { timeout: 120_000 }, async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const options = { completionGraceMs: grace, autoBatch: false }
  const q = await openFresh(t, name, store, options)
  for (const group of groups) await q.createConsumerGroup(1, group, { maxRetries: 3, retryDelayMs: 1 })
  const jobs = Array.from({ length: 46 }, () => job())
  await publishSingles(q, jobs.slice(0, 2))
  await q.publishEvents(1, jobs.slice(2, 42))
  await publishSingles(q, jobs.slice(42))
  const finished = new Set()
  for (const row of await q.consumeEvents(1, 'a', 9)) {
    finished.add('a' + row.eventId)
    assert.equal(await q.ackEvent(1, 'a', row.receipt), true)
  }
  // These jobs return on their own, so a later object holds copies that the first one lacks.
  const held = await q.consumeEvents(1, groups.at(-1), 7)
  await waitForAge()
  await q.maintainPersistence()
  for (const row of held) await q.failEvent(1, groups.at(-1), row.receipt, 'retry')
  await waitForAge()
  await q.maintainConsumerEvents()
  await waitForAge()
  await q.maintainPersistence()
  await q.close()
  // A new epoch saves every waiting job again.
  const next = open(t, name, store, options)
  await next.maintainPersistence()
  await next.close()
  assert.equal(store.objects.size, 3)
  const expected = groups.flatMap(group => jobs.map(e => group + e.eventId)).filter(key => !finished.has(key)).sort()

  const reader = open(t, name, undefined, options)
  for (const resume of ['same', 'other', 'stalled']) for (const early of groups.map((_, i) => groups.slice(0, i + 1)))
    for (const reply of [false, true]) for (let at = 1, cut = true; cut; at++) {
    cut = false
    await wipe(client, name)
    const saved = new MemoryPersistenceStore()
    for (const [key, bytes] of store.objects) saved.objects.set(key, bytes)
    const errors = []
    const peer = open(t, name, saved, { ...options, onIdleError: error => errors.push(error) })
    let calls = 0, failing = true, stalled, go
    const stall = new Promise(resolve => { stalled = resolve })
    const wait = new Promise(resolve => { go = resolve })
    const guard = call => async (...args) => {
      const stop = async () => {
        cut = true
        if (resume !== 'stalled') throw new Error('lost connection')
        stalled()
        await wait
      }
      const n = ++calls
      if (failing && (n === at && !reply || n > at && resume !== 'stalled')) await stop()
      const result = await call(...args)
      if (failing && n === at && reply) await stop()
      return result
    }
    peer.engine.run = guard(peer.engine.run.bind(peer.engine))
    saved.get = guard(saved.get.bind(saved))
    const seen = []
    const consume = async names => {
      for (const group of names) seen.push(...(await drainPages(reader, 1, group).catch(error => {
        assert.match(error.message, /unknown consumer group/)
        return []
      })).map(row => group + row.eventId))
    }
    const pass = peer.maintainPersistence().catch(error => errors.push(error))
    await Promise.race([pass, stall])
    // A job that only one subscription finished stays in Valkey for the other.
    await consume(early)
    let last = peer
    if (resume !== 'same') {
      // The stopped worker's lease runs out.
      await client.hdel(`{tammar:${name}}:groups`, '#persist:lease')
      last = open(t, name, saved, options)
    }
    failing = false
    for (let i = 0; i < 4; i++) await last.maintainPersistence()
    await consume(groups)
    await last.close()
    go()
    await pass
    await consume(groups)
    await peer.close()
    for (const error of errors.flatMap(error => error.errors ?? error)) assert.match(error.message, /lost connection/)
    assert.deepEqual(seen.sort(), expected, `${resume}, ${early} read, call ${at}, ${reply ? 'after' : 'before'} the reply`)
  }
})

// Earlier versions finished an object once its own jobs were back. 1.7 restored only that object's copies of a job.
// 1.8 also restored those in later objects, and only the completion history shows that they are done.
for (const { version, completionGraceMs, again } of [
  { version: '1.7', completionGraceMs: 0, again: true },
  { version: '1.8', completionGraceMs: 3_600_000, again: false },
  // Known limit. Without history this looks like 1.7, where the copy is still needed.
  { version: '1.8', completionGraceMs: 0, again: true },
]) test(`a recovery that ${version} interrupted keeps what it finished with ${completionGraceMs} ms of history`, async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const options = { completionGraceMs, autoBatch: false }
  const q = await openFresh(t, name, store, options)
  for (const group of ['a', 'b']) await q.createConsumerGroup(1, group, { maxRetries: 3, retryDelayMs: 1 })
  const [held, ...jobs] = Array.from({ length: 12 }, () => job())
  await q.publishEvent(1, held)
  await q.publishEvents(1, jobs.slice(0, 5))
  const { receipt } = await q.consumeEvent(1, 'b')
  await waitForAge()
  await q.maintainPersistence()
  await q.failEvent(1, 'b', receipt, 'retry')
  await q.close()
  // The next epoch saves these jobs again, with newer ones and the copy that b was holding.
  const next = open(t, name, store, options)
  await next.publishEvent(1, jobs[5])
  await next.publishEvents(1, jobs.slice(6))
  await waitForAge()
  await next.maintainConsumerEvents()
  await waitForAge()
  await next.maintainPersistence()
  await next.close()
  const [first, ...later] = await store.list('')
  assert.ok(later.length)
  await wipe(client, name)
  if (version === '1.8') {
    const old = open(t, name, undefined, options)
    for (const group of ['a', 'b']) await old.createConsumerGroup(1, group)
    await old.publishEvents(1, [held, ...jobs.slice(0, 5)])
    for (const group of ['a', 'b']) assert.equal((await drainPages(old, 1, group)).length, 6)
  }
  await client.hset(`{tammar:${name}}:persist:restoring`, first, '+')
  const peer = open(t, name, store, options)
  await peer.maintainPersistence()
  assert.deepEqual(ids(await drainPages(peer, 1, 'a')), ids(jobs.slice(5)))
  assert.deepEqual(ids(await drainPages(peer, 1, 'b')), ids(again ? [held, ...jobs.slice(5)] : jobs.slice(5)))
})

// Each run empties shards at a different call of the recovery, before it is sent or after its reply, once or again and again.
for (const { title, count, lost, times } of [
  { title: 'the only shard', count: 1, lost: [0], times: 1 },
  { title: 'one of two shards', count: 2, lost: [0], times: 1 },
  { title: 'both shards', count: 2, lost: [0, 1], times: 3 },
]) test(`a recovery that loses ${title} again at any point starts over`, { timeout: 120_000 }, async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const options = { completionGraceMs: 0, autoBatch: false, shards: Array(count).fill(url), url: undefined }
  const q = await openFresh(t, name, store, options)
  for (const group of ['a', 'b']) await q.createConsumerGroup(1, group, { maxRetries: 3, retryDelayMs: 1 })
  const jobs = Array.from({ length: 46 }, () => job())
  await publishSingles(q, jobs.slice(0, 2))
  await q.publishEvents(1, jobs.slice(2, 42))
  await publishSingles(q, jobs.slice(42))
  const held = await q.consumeEvents(1, 'b', 7)
  await waitForAge()
  await q.maintainPersistence()
  await q.failEvents(1, 'b', held.map(row => row.receipt), 'retry')
  await waitForAge()
  await q.maintainConsumerEvents()
  await waitForAge()
  await q.maintainPersistence()
  await q.close()
  const expected = ['a', 'b'].flatMap(group => jobs.map(e => group + e.eventId)).sort()

  const lose = async shards => {
    for (const shard of shards) {
      const keys = await client.keys(q.engine.nodes[shard].prefix + '*')
      if (keys.length) await client.del(...keys)
    }
  }
  const all = q.engine.nodes.map((_, i) => i)
  for (const reply of [false, true]) for (let at = 1, more = true; more; at++) {
    more = false
    await lose(all)
    const saved = new MemoryPersistenceStore()
    for (const [key, bytes] of store.objects) saved.objects.set(key, bytes)
    const errors = []
    const peer = open(t, name, saved, { ...options, persistenceAgeMs: 1, onIdleError: error => errors.push(error) })
    let calls = 0, left = times
    const guard = call => async (...args) => {
      const n = ++calls
      const now = left > 0 && n >= at && (n - at) % 5 === 0
      if (now) {
        more = true
        left--
      }
      if (now && !reply) await lose(lost)
      const result = await call(...args)
      if (now && reply) await lose(lost)
      return result
    }
    for (const node of peer.engine.nodes) node.run = guard(node.run.bind(node))
    saved.get = guard(saved.get.bind(saved))
    for (let i = 0; i < times + 2; i++) await peer.maintainPersistence()
    left = 0
    // The new epoch replaces the saved objects. A loss after that shows whether it holds every job.
    for (let i = 0; i < 3; i++) {
      await waitUntil(Date.now() + 3)
      await peer.maintainPersistence({ sweep: true })
    }
    assert.ok(![...saved.objects.keys()].some(key => store.objects.has(key)), 'the old objects are gone')
    await peer.close()
    await lose(all)
    const last = open(t, name, saved, options)
    await last.maintainPersistence()
    const seen = []
    for (const group of ['a', 'b']) seen.push(...(await drainPages(last, 1, group)).map(row => group + row.eventId))
    await last.close()
    assert.deepEqual(errors, [])
    assert.deepEqual(seen.sort(), expected, `call ${at}, ${reply ? 'after' : 'before'} the reply`)
  }
})

// A replica that takes over can miss the last writes that were confirmed.
test('a recovery sends again what a failover dropped', async t => {
  const name = namespace()
  const store = new MemoryPersistenceStore()
  const client = await redis(t)
  const options = { completionGraceMs: 0, autoBatch: false }
  const q = await openFresh(t, name, store, options)
  await q.createConsumerGroup(1, 'a')
  const jobs = Array.from({ length: 1300 }, () => job())
  await q.publishEvents(1, jobs.slice(0, 1000))
  await publishSingles(q, jobs.slice(1000))
  await waitForAge()
  await q.maintainPersistence()
  await q.close()
  for (const dropped of ['e:pack', 'e:restore']) {
    await wipe(client, name)
    const peer = open(t, name, store, options)
    const run = peer.engine.run.bind(peer.engine)
    let sent = 0
    peer.engine.run = async (op, ...rest) => {
      if (op !== dropped || sent++) return run(op, ...rest)
      const keys = await client.keys(`{tammar:${name}}:*`)
      const values = await Promise.all(keys.map(key => client.dumpBuffer(key)))
      const reply = await run(op, ...rest)
      await wipe(client, name)
      await Promise.all(keys.map((key, i) => client.restore(key, 0, values[i])))
      return reply
    }
    await peer.maintainPersistence()
    await peer.maintainPersistence()
    assert.deepEqual(ids(await drainPages(peer, 1, 'a')), ids(jobs), dropped)
    await peer.close()
  }
})

// Another worker lists the objects right after the loss, and reads them once the old holder is done.
test('a holder that lost its shard during a sweep deletes nothing that the next recovery needs', async t => {
  const client = await redis(t)
  for (const reply of [false, true]) for (let at = 1, more = true; more; at++) {
    more = false
    const name = namespace(), store = new MemoryPersistenceStore()
    const q = await openFresh(t, name, store)
    await q.createConsumerGroup(1, 'a', { maxRetries: 3, retryDelayMs: 1 })
    const jobs = Array.from({ length: 3 }, () => job())
    await publishSingles(q, jobs)
    await waitForAge()
    await q.maintainPersistence()
    // The retries move to a new object, which leaves the first one without a job.
    await q.failEvents(1, 'a', (await q.consumeEvents(1, 'a', 3)).map(row => row.receipt), 'retry')
    await waitForAge()
    await q.maintainConsumerEvents()
    await waitForAge()
    let calls = 0, next, pass, go
    const wait = new Promise(resolve => { go = resolve })
    const lose = async () => {
      more = true
      await wipe(client, name)
      const late = Object.create(store)
      const listed = new Promise(resolve => {
        late.get = async key => {
          resolve()
          await wait
          return store.get(key)
        }
      })
      next = open(t, name, late)
      pass = next.maintainPersistence()
      await Promise.race([pass, listed])
    }
    const guard = call => async (...args) => {
      const now = ++calls === at
      if (now && !reply) await lose()
      const result = await call(...args)
      if (now && reply) await lose()
      return result
    }
    q.engine.run = guard(q.engine.run.bind(q.engine))
    for (const op of ['put', 'delete', 'list']) q.persistence.settings.store[op] = guard(store[op].bind(store))
    await q.maintainPersistence({ sweep: true })
    go()
    await pass
    if (more) {
      await next.maintainPersistence()
      assert.deepEqual(ids(await drainPages(next, 1, 'a')), ids(jobs), `call ${at}, ${reply ? 'after' : 'before'} the reply`)
      await next.close()
    }
    await q.close()
  }
})

test('a recovery makes a new plan when an object that it planned is gone', async t => {
  const name = namespace(), store = new MemoryPersistenceStore()
  const client = await redis(t)
  const q = await openFresh(t, name, store)
  await q.createConsumerGroup(1, 'a')
  // Too much to keep between the plan and the restore, so each object is read again.
  const jobs = Array.from({ length: 18_000 }, () => job(null, randomBytes(512)))
  for (let i = 0; i < jobs.length; i += 1000) await q.publishEvents(1, jobs.slice(i, i + 1000))
  await waitForAge()
  await q.maintainPersistence()
  await q.close()
  const old = [...store.objects.keys()]
  const next = open(t, name, store)
  await next.maintainPersistence()
  await next.close()
  const count = store.objects.size
  await wipe(client, name)
  const get = store.get.bind(store)
  let reads = 0
  store.get = async key => {
    if (++reads > count) for (const key of old) store.objects.delete(key)
    return get(key)
  }
  const peer = open(t, name, store)
  for (let i = 0; i < 2; i++) await peer.maintainPersistence()
  assert.ok(reads > count)
  assert.deepEqual(ids(await drainPages(peer, 1, 'a')), ids(jobs))
})
