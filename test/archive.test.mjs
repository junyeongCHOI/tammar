import assert from 'node:assert/strict'
import { test } from 'node:test'
import { gzipSync } from 'node:zlib'
import { archiveHeader, bundleMagic, encodePage, pageMagic, readArchivePage } from '../dist/archive-format.js'

const source = { kind: 'dlq', namespace: 'jobs', queue: '7', group: 'a' }

async function encode(records, format = bundleMagic) {
  const page = { id: 'page', source, records }
  const header = archiveHeader({ id: page.id, source })
  const chunks = await Array.fromAsync(encodePage(page, source, format, header, '.', 65536))
  return Buffer.concat(chunks)
}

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
