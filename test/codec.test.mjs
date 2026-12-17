import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { test } from 'node:test'
import { crc32, zstdDecompressSync } from 'node:zlib'
import {
  bodyFrames, cacheFrame, leaseIds, packIds, readId, selectBodies, unpackBodies, unpackIds
} from '../dist/arrays.js'
import { eventSignature, PayloadCodec } from '../dist/codec.js'

test('UUIDs round-trip across native and JavaScript packing boundaries', () => {
  for (const count of [1, 16, 17, 63, 64, 65, 1000]) {
    const bytes = Buffer.alloc(16 * count + 3).subarray(3)
    for (let i = 0; i < bytes.length; i++) bytes[i] = i + (i >> 4) * 11
    const ids = Array.from({ length: count }, (_, i) => readId(bytes, 16 * i))
    const packed = packIds(ids.map((id, i) => i % 2 ? id.toUpperCase() : id))
    assert.deepEqual(packed, bytes)
    assert.equal(unpackIds(packed), ids.join(''))
    if (count > 1) {
      assert.equal(leaseIds(packed, [count - 1, 0]), ids.at(-1) + ids[0])
    }
  }
})

test('UUID packing rejects non-ASCII aliases, misplaced dashes and trailing data', () => {
  const id = '01234567-89ab-4def-8123-456789abcdef'
  for (const n of [1, 17]) {
    const pack = last => packIds([...Array(n - 1).fill(id), last])
    for (let i = 0; i < id.length; i++) {
      for (const char of [id[i] === '-' ? '0' : 'g', String.fromCharCode(id.charCodeAt(i) + 256)]) {
        assert.throws(() => pack(id.slice(0, i) + char + id.slice(i + 1)), /UUID/)
      }
    }
    assert.throws(() => pack(id + '\0'), /UUID/)
  }
  assert.throws(() => packIds(Array(1001).fill(id)), RangeError)
  assert.throws(() => unpackIds(Buffer.alloc(17)), /ID count/)
})

test('publish signatures match SHA-256 across the scratch buffer boundary', () => {
  const prefix = 'queue/日本語/'
  for (const size of [0, 65535, 65536, 65537, 13]) {
    const payload = Buffer.alloc(Math.max(0, size - Buffer.byteLength(prefix)), 0xff)
    const digest = createHash('sha256').update(prefix).update(payload).digest('base64url')
    assert.equal(eventSignature(prefix, payload), digest)
  }
})

test('packing avoids singleton tails and preserves mixed binary lengths', () => {
  for (const count of [2, 63, 64, 65, 129, 1000]) {
    const bodies = Array.from({ length: count }, (_, i) => Buffer.alloc(i % 17, i))
    const frames = bodyFrames(bodies)
    assert.equal(frames.length, Math.ceil(count / 64))
    const decoded = frames.map(frame => unpackBodies(frame, true))
    assert.ok(decoded.every(rows => rows.length >= 2 && rows.length <= 64))
    assert.deepEqual(decoded.flat(), bodies)
  }
})

test('partial reads neither expose unclaimed payloads nor mutate the cached frame', () => {
  const bodies = ['private-a', 'one', 'private-b', 'two'].map(value => Buffer.from(value))
  const [frame] = bodyFrames(bodies)
  const wire = new PayloadCodec().rawFrame(frame)
  assert.equal(cacheFrame(wire, frame, wire.length, null), undefined)
  const { plain } = cacheFrame(wire, frame, 4096, null)
  const selected = selectBodies(plain, bodies.length, [3, 1])
  assert.deepEqual(selected, [bodies[3], bodies[1]])
  for (const body of selected) {
    assert.equal(Buffer.from(body.buffer).includes('private'), false)
    body.fill(0)
  }
  assert.deepEqual(selectBodies(plain, bodies.length, [1]), [bodies[1]])
  assert.throws(() => selectBodies(frame.subarray(0, -1), bodies.length, [0]), /element/)
})

test('raw bytes and text starting with reserved prefixes are escaped', () => {
  const codec = new PayloadCodec()
  const bytes = Buffer.from('895047510d0a1a0a01010000', 'hex')
  assert.deepEqual(codec.decode(codec.encode(bytes)), bytes)
  assert.throws(() => codec.decodeFrame(codec.encode(bytes)))
  assert.deepEqual(codec.decodeFrame(codec.rawFrame(bytes)), bytes)
  for (const text of ['~pqz1:zabc', '~pqz1:r', '短い文字列', 'é'.repeat(4096)]) {
    assert.equal(codec.decodeText(codec.encodeText(text)), text)
  }
})

test('Zstandard frames reject corruption, trailing frames and oversized output', () => {
  const codec = new PayloadCodec({ thresholdBytes: 0 })
  for (const size of [255, 256, 65535, 65536, 1048577]) {
    const source = Buffer.alloc(size, 'repeat')
    const wire = codec.encode(source)
    const compressed = wire.subarray(14, -4)
    assert.deepEqual(zstdDecompressSync(compressed), source)
    assert.deepEqual(codec.decodeFrame(wire), source)
    assert.throws(() => new PayloadCodec({ maxBytes: size - 1 }).decodeFrame(wire), /maxBytes/)
    const extra = Buffer.concat([wire.subarray(0, -4), compressed, Buffer.alloc(4)])
    extra.writeUInt32BE(crc32(extra.subarray(0, -4)), extra.length - 4)
    assert.throws(() => codec.decodeFrame(extra), /Invalid (compressed payload|Zstandard frame size)/)
    wire[14] ^= 1
    assert.throws(() => codec.decodeFrame(wire), /checksum/)
  }
})
