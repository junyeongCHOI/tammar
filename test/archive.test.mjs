import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { mkdtemp, readFile, readdir, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Readable } from 'node:stream'
import { test } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { gunzipSync, gzipSync } from 'node:zlib'
import { S3ArchiveSink, readS3ArchiveBody } from '../dist/archive.js'
import { S3PersistenceStore, restorePages } from '../dist/persistence.js'
import { archiveHeader, bundleMagic, encodePage, pageMagic, readArchivePage } from '../dist/archive-format.js'
import { records } from '../dist/retention-data.js'

const source = { kind: 'dlq', namespace: 'jobs', queue: '7', group: 'a' }

test('S3 archive reads verify compressed bytes against the committed receipt', async () => {
  const wire = gzipSync('archive')
  const receipt = {
    key: 'page', length: wire.length, checksumSHA256: createHash('sha256').update(wire).digest('base64')
  }
  const read = bytes => readS3ArchiveBody(Readable.from([bytes.subarray(0, 4), bytes.subarray(4)]), receipt)
  assert.deepEqual(await read(wire), wire)
  await assert.rejects(read(wire.subarray(0, -1)), /length/)
  await assert.rejects(read(Buffer.concat([wire, Buffer.of(1)])), /length/)
  const changed = Buffer.from(wire)
  changed[4] ^= 1
  await assert.rejects(read(changed), /checksum/)
})

test('S3 reads copy each chunk before a stream can reuse its storage', async () => {
  const wire = Buffer.from('aabbcc')
  const receipt = { length: wire.length, checksumSHA256: createHash('sha256').update(wire).digest('base64') }
  async function* chunks() {
    const chunk = Buffer.alloc(2)
    for (const byte of [97, 98, 99]) yield chunk.fill(byte)
  }
  assert.deepEqual(await readS3ArchiveBody(chunks(), receipt), wire)
})

test('S3 persistence reads reject a truncated response before recovery can mark it complete', async () => {
  const store = new S3PersistenceStore({ bucket: 'test', client: { async send() {} } })
  const data = Buffer.from('saved')
  let length = data.length
  store.send = async () => {
    const Body = Readable.from([data.subarray(0, 2), data.subarray(2)])
    Body.transformToByteArray = async () => data
    return { Body, ContentLength: length }
  }
  assert.deepEqual(await store.get('key'), data)
  length++
  await assert.rejects(store.get('key'), /length/)
  length -= 2
  await assert.rejects(store.get('key'), /length/)
})

test('S3 persistence deletes in bounded batches and reports partial failures', async () => {
  const store = new S3PersistenceStore({ bucket: 'test', client: { async send() {} }, prefix: 'path/' })
  const keys = Array.from({ length: 1002 }, (_, i) => String(i))
  const requests = []
  store.send = async (name, input) => {
    assert.equal(name, 'DeleteObjectsCommand')
    assert.equal(input.Delete.Quiet, true)
    requests.push(input.Delete.Objects.map(o => o.Key))
    return {}
  }
  await store.deleteMany(keys)
  assert.deepEqual(requests.map(r => r.length), [1000, 2])
  assert.deepEqual(requests.flat(), keys.map(k => 'path/' + k))
  let attempts = 0
  store.send = async () => {
    attempts++
    return { Errors: [{ Key: 'path/2', Code: 'AccessDenied' }] }
  }
  await assert.rejects(store.deleteMany(keys), /AccessDenied/)
  assert.equal(attempts, 1)
})

test('S3 deletion keeps one request per thousand keys and uses DELETE for a lone key', async () => {
  const store = new S3PersistenceStore({ bucket: 'test', client: { async send() {} }, prefix: 'path/' })
  const requests = []
  const signal = new AbortController().signal
  store.send = async (name, input, cancellation) => {
    assert.equal(cancellation, signal)
    requests.push([name, input.Key ?? input.Delete.Objects.length])
    return {}
  }
  await store.deleteMany([], signal)
  await store.deleteMany(['only'], signal)
  await store.deleteMany(['a', 'b'], signal)
  await store.deleteMany(Array.from({ length: 1001 }, (_, i) => String(i)), signal)
  assert.deepEqual(requests, [
    ['DeleteObjectCommand', 'path/only'], ['DeleteObjectsCommand', 2],
    ['DeleteObjectsCommand', 1000], ['DeleteObjectCommand', 'path/1000']
  ])
  const failure = new Error('transport failed')
  store.send = async () => { throw failure }
  await assert.rejects(store.deleteMany(['a', 'b']), error => error === failure)
})

test('only loopback HTTP multi-delete requests can opt out of connection reuse', () => {
  const store = new S3PersistenceStore({ bucket: 'test', client: { async send() {} } })
  let handler
  const command = { middlewareStack: {
    add(fn, options) {
      assert.equal(options.step, 'build')
      handler = fn(args => args.request.headers)
    }
  } }
  store.prepareDelete(command)
  const headers = (protocol, hostname, headers = {}) => handler({ request: { protocol, hostname, headers } })
  for (const local of ['localhost', '127.0.0.1', '::1', '[::1]'])
    assert.deepEqual(headers('http:', local), { connection: 'close' })
  assert.deepEqual(headers('https:', '127.0.0.1'), {})
  assert.deepEqual(headers('http:', 'localhost.example.com'), {})
  assert.deepEqual(headers('http:', '127.0.0.1', { Connection: 'keep-alive' }), { Connection: 'keep-alive' })
  assert.deepEqual(headers('http:', 'localhost', { connection: 'keep-alive' }), { connection: 'keep-alive' })
})

test('restore reports a mismatched archive and retries transport failures', async () => {
  const page = JSON.stringify({ key: 'page', length: 1, checksumSHA256: Buffer.alloc(32).toString('base64') })
  const errors = []
  const ctx = {
    report: error => errors.push(error),
    async run(_op, { done }) { return done.includes(page) ? [] : [Buffer.from(page)] }
  }
  const sink = { readPage: receipt => readS3ArchiveBody(Readable.from([Buffer.of(1)]), receipt) }
  assert.deepEqual(await restorePages(ctx, sink, 0, '7', 'a', true), { restored: 0, pending: 0 })
  assert.equal(errors.length, 1)
  assert.match(errors[0].cause.message, /checksum/)
  sink.readPage = async () => { throw new Error('offline') }
  await assert.rejects(restorePages(ctx, sink, 0, '7', 'a', true), /offline/)
})

async function encode(records, format = bundleMagic) {
  const page = { id: 'page', source, records }
  const header = archiveHeader({ id: page.id, source })
  const chunks = await Array.fromAsync(encodePage(page, source, format, header, '.', 65536))
  return Buffer.concat(chunks)
}

test('retention metadata stays byte-stable with sorted archive keys', async () => {
  const entry = Buffer.from(JSON.stringify(['id', 'job', 10, 20, 3, 30, 'failed', 'worker', false, false, 'block', 0, 'error']))
  const [row] = records({ key: 'key', gid: '1' }, [null, [[entry, 1]], [Buffer.of(42)]])
  const raw = await encode([row], pageMagic)
  const start = pageMagic.length + 4 + raw.readUInt32BE(pageMagic.length)
  assert.equal(raw.toString('utf8', start + 8, start + 8 + raw.readUInt32BE(start)),
    '{"id":"id","metadata":{"attempt":3,"block":"block","error":"error","expiresAt":20,"failedAt":30,' +
    '"groupKey":"key","reason":"failed","scheduledAt":10,"slot":0,"type":"job","worker":"worker"}}')
  assert.equal(archiveHeader({ a: { z: '한글', b: 1 }, b: [{ f: 2, a: 0 }] }).toString(),
    '{"a":{"b":1,"z":"한글"},"b":[{"a":0,"f":2}]}')
  assert.equal(archiveHeader({ boxed: Object(42) }).toString(), '{"boxed":{}}')
})

test('synchronous and streamed archives preserve UTF-8 headers, byte limits and cancellation', async () => {
  const rows = [{ id: '작업', metadata: { z: '🦘', a: 1 }, payload: Buffer.from('payload') }]
  async function* stream() { yield* rows }
  const expected = await encode(rows, pageMagic)
  assert.deepEqual(await encode(stream(), pageMagic), expected)
  assert.deepEqual([...(await readArchivePage(gzipSync(expected))).records], rows)
  const oversized = { ...rows[0], metadata: { long: '문'.repeat(22000) } }
  await assert.rejects(encode([oversized], pageMagic), /64 KiB/)
  const signal = AbortSignal.abort()
  const page = { id: 'page', source, records: rows }
  await assert.rejects(Array.fromAsync(encodePage(page, source, pageMagic, archiveHeader({ id: page.id, source }),
    '.', 65536, signal)), { name: 'AbortError' })
})

test('S3 keeps a single small page in memory and streams larger pages and bundles to disk', async t => {
  const directory = await mkdtemp(join(tmpdir(), 'tammar-page-'))
  t.after(() => rm(directory, { recursive: true, force: true }))
  const sink = new S3ArchiveSink({ bucket: 'test', client: { async send() {} } })
  const header = archiveHeader({ id: 'page', source })
  const hash = bytes => createHash('sha256').update(bytes).digest('base64')
  const fits = 65536 - pageMagic.length - 4 - header.length - 8 - archiveHeader({ id: 'one' }).length
  for (const [size, bundle, inline] of [[128, false, true], [fits, false, true], [fits + 1, false, false],
    [131072, false, false], [128, true, false]]) {
    const row = { id: 'one', payload: Buffer.alloc(size, 42), ...(bundle && { source }) }
    const page = { id: 'page', source, bundle, records: [row] }
    const result = await sink.compress(page, source, header, directory, true)
    assert.equal(Buffer.isBuffer(result.body), inline)
    if (inline) assert.deepEqual(await readdir(directory), [])
    const compressed = inline ? result.body : await readFile(result.body)
    const decoded = gunzipSync(compressed)
    assert.equal(result.checksum, hash(compressed))
    assert.equal(result.uncompressedChecksum, hash(decoded))
    assert.equal(result.length, compressed.length)
    assert.equal(result.sourceLength, decoded.length)
    assert.deepEqual([...(await readArchivePage(compressed)).records], [row])
  }
})

for (const format of [pageMagic, bundleMagic]) test('archive encoding batches small records in ' + format.toString().trim(), async () => {
  const rows = Array.from({ length: 256 }, (_, i) => ({
    id: String(i), payload: Buffer.alloc(64, i), ...(format === bundleMagic && { source })
  }))
  const page = { id: 'page', source, records: rows }
  const header = archiveHeader({ id: page.id, source })
  const chunks = await Array.fromAsync(encodePage(page, source, format, header, '.', 65536))
  assert.equal(chunks.length, 1)
  assert.deepEqual([...(await readArchivePage(gzipSync(chunks[0]))).records], rows)
  await assert.rejects(Array.fromAsync(encodePage(page, source, format, header, '.', 4096)), /exceeds/)
})

test('S3 restore overlaps small object reads but commits them in order', async () => {
  const sink = new S3ArchiveSink({ bucket: 'test', client: { async send() {} } })
  const saved = []
  const pages = []
  for (let i = 0; i < 6; i++) {
    const row = { id: String(i), metadata: { type: 'job' }, payload: Buffer.of(i) }
    const page = { id: 'page', source: { ...source, kind: 'group' } }
    const bytes = gzipSync(Buffer.concat(await Array.fromAsync(encodePage({ ...page, records: [row] },
      page.source, pageMagic, archiveHeader(page), '.', 65536))))
    saved.push(bytes)
    pages.push(Buffer.from(JSON.stringify({ key: String(i), length: bytes.length })))
  }
  let peak = 0, active = 0
  const fetched = []
  sink.readPage = async receipt => {
    peak = Math.max(peak, ++active)
    if (receipt.key === '0') await setImmediate()
    else await Promise.resolve()
    fetched.push(receipt.key)
    active--
    return saved[Number(receipt.key)]
  }
  const restored = []
  const ctx = {
    async run(op, { done, items }) {
      if (op === 'p:pages') return done.length ? [] : pages
      restored.push(items[0][0])
      return [1, null]
    }
  }
  await restorePages(ctx, sink, 0, '7', 'a', true)
  assert.ok(peak > 1 && peak <= 4)
  assert.notEqual(fetched[0], '0')
  assert.deepEqual(restored, ['0', '1', '2', '3', '4', '5'])
})

test('restore respects the configured page limit and leaves an oversized receipt pending', async () => {
  const page = JSON.stringify({ key: 'page' })
  const bytes = gzipSync(await encode([{ id: 'one', payload: Buffer.alloc(8192) }], pageMagic))
  const sink = { maxPageBytes: 2048, readPage: async () => bytes }
  let removed = false
  const ctx = {
    async run(_op, { done }) {
      removed ||= done.includes(page)
      return removed ? [] : [Buffer.from(page)]
    }
  }
  await assert.rejects(restorePages(ctx, sink, 0, '7', 'a', true), RangeError)
  assert.equal(removed, false)
  sink.maxPageBytes = 16384
  await restorePages(ctx, sink, 0, '7', 'a', true)
  assert.equal(removed, true)
})

test('a bundle shares identical bytes across subscribers and restores independent copies', async () => {
  const record = (group, text) => ({
    id: 'one', source: { ...source, group }, payload: Buffer.from(text)
  })
  const rows = [record('a', 'alpha'), record('b', 'alpha'), record('c', 'beta')]
  const bytes = await encode(rows)
  assert.ok(bytes.includes('"payloadRef":0'))
  const page = await readArchivePage(gzipSync(bytes))
  const restored = [...page.records]
  assert.deepEqual(restored, rows)
  restored[0].payload.fill(0)
  assert.deepEqual(restored[1].payload, rows[1].payload)
})

test('archive references cannot point forward or cross namespaces', async () => {
  const row = { id: 'one', source, payload: Buffer.from('data') }
  const other = { ...source, group: 'b' }
  await assert.rejects(encode([row, { ...row, source: { ...other, namespace: 'other' } }]), /source/)
  const bytes = await encode([row, { ...row, source: other }])
  const ref = bytes.indexOf('"payloadRef":0')
  assert.ok(ref >= 0)
  bytes.write('"payloadRef":2', ref)
  const page = await readArchivePage(gzipSync(bytes))
  assert.throws(() => [...page.records], /payload reference/)
})

test('archive streams must match their declared length and stay within the page limit', async () => {
  async function* chunks() {
    yield Buffer.alloc(4096)
    yield Buffer.alloc(4096)
  }
  const stream = payloadLength => encode([{ id: 'one', payload: chunks(), payloadLength }], pageMagic)
  await assert.rejects(stream(8191), /exceeds/)
  await assert.rejects(stream(8193), /shorter/)
  const gzip = gzipSync(await stream(8192))
  await assert.rejects(readArchivePage(gzip, 2048), RangeError)
  const page = await readArchivePage(gzip)
  assert.equal([...page.records][0].payload.length, 8192)
})

test('archive encoding handles boundaries and refuses a payload changed by metadata', async () => {
  const page = { id: 'page', source }
  const header = archiveHeader(page)
  const encode = records => Array.fromAsync(encodePage({ ...page, records }, source, pageMagic, header, '.', 512 * 1024))
  const rows = [32, 65535, 65536, 65537, 0].map(size => ({ id: String(size), payload: Buffer.alloc(size, size) }))
  const chunks = await encode(rows)
  assert.ok(chunks.every(chunk => chunk.length <= 65536))
  assert.deepEqual([...(await readArchivePage(gzipSync(Buffer.concat(chunks)))).records], rows)
  const row = { id: 'x', payload: Buffer.alloc(64), metadata: { toJSON() { row.payload = Buffer.of(1) } } }
  await assert.rejects(encode([row]), /payload/)
})

test('persistence skips idle subscription scans and keeps earlier and later due times', async () => {
  const { MemoryPersistenceStore, PersistenceWorker, persistenceOptions } = await import('../dist/persistence.js')
  const store = new MemoryPersistenceStore()
  const settings = { ...persistenceOptions({ store }), namespace: 'quiet' }
  const ctx = {
    run: async (op, params) => {
      if (op === 'p:lease') return [1, params.epoch || false]
      assert.equal(op, 'p:scan')
      return [null, Buffer.alloc(0), Buffer.alloc(0), [], []]
    }
  }
  const worker = new PersistenceWorker(ctx, settings, () => [0])
  await worker.pass()
  const owner = worker.shards.get(0)
  const later = Date.now() + 120000
  const a = Buffer.from('1|0|'), b = Buffer.from('2|0|')
  owner.schedule([a, Buffer.from(String(later))])
  let walks = 0
  const entries = owner.dues.entries.bind(owner.dues)
  owner.dues[Symbol.iterator] = () => { walks++; return entries() }
  await worker.pass()
  assert.equal(walks, 0)
  owner.schedule([b, Buffer.from('1')])
  let reads = 0
  ctx.run = async (op, params) => {
    assert.equal(op, 'p:scan')
    assert.deepEqual(params.bases, [['2|0|', false]])
    reads++
    return [1, Buffer.alloc(0), Buffer.alloc(0), [], [b, Buffer.alloc(0)]]
  }
  await worker.pass()
  await worker.pass()
  assert.equal(reads, 1)
  assert.equal(walks, 1)
  assert.equal(owner.nextProbe, later + settings.age)
})

test('bundlers can follow the optional S3 SDK import', async () => {
  for (const file of ['archive', 'persistence']) {
    const source = await readFile(new URL(`../dist/${file}.js`, import.meta.url), 'utf8')
    // A computed name or an import outside try would leave the SDK out, or fail a build without it.
    assert.match(source, /try \{\s*(?:\/\/.*\s*)*return await import\('@aws-sdk\/client-s3'\)/)
    assert.doesNotMatch(source, /import\([^'"]/)
  }
})
