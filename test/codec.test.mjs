import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { test } from 'node:test'
import { crc32, zstdDecompressSync } from 'node:zlib'
import { Command } from 'ioredis'
import {
  bodyFrames, cacheFrame, leaseIds, packIds, readId, selectBodies, unpackBodies, unpackIds
} from '../dist/arrays.js'
import { eventSignature, PayloadCodec, reservedRawFrame } from '../dist/codec.js'
import { singlePublish, singleTemplate, singleTurn } from '../dist/single-wire.js'
import { CommandDeadlines, EventCommand, Pipeline, template } from '../dist/wire.js'

test('UUIDs round-trip across native and JavaScript packing boundaries', () => {
  for (const count of [1, 7, 8, 16, 17, 63, 64, 65, 127, 128, 1000]) {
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
  for (const n of [1, 8, 128]) {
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
  for (const prefix of ['1|job|false|', 'queue/日本語/', '한'.repeat(192), 'a'.repeat(193)]) {
    for (const size of [0, 32, 65535, 65536, 65537]) {
      const payload = Buffer.alloc(Math.max(0, size - Buffer.byteLength(prefix)), 0xff)
      const digest = createHash('sha256').update(prefix).update(payload).digest('base64url')
      assert.equal(eventSignature(prefix, payload), digest)
    }
  }
})

test('binary commands match ioredis for UTF-8 metadata and decimal length boundaries', () => {
  const header = template('a'.repeat(40), ['{작업}:queue', '{작업}:data'], 'e:pack')
  const json = JSON.stringify({ worker: '東京🌏' })
  const frames = [0, 1, 9, 10, 99, 100, 999, 1000, 9999, 10000, 100000, 1000000]
    .map(n => Buffer.alloc(n, 0xff))
  for (const bodies of [[], frames.slice(0, 1), frames]) {
    const command = new EventCommand(header, json, bodies)
    const reference = new Command('evalsha', [...header.fields, json, ...bodies])
    assert.deepEqual(command.args, reference.args)
    assert.deepEqual(command.toWritable(), reference.toWritable())
    assert.equal(command.getSlot(), reference.getSlot())
  }
})

test('single publishes keep the original body across retries in either layout', () => {
  const id = '01234567-89ab-4def-8123-456789abcdef'
  for (const at of [false, 1700000000000]) {
    const header = singleTemplate('b'.repeat(40), ['a', 'b'], at ? 'S' : 'I',
      at ? 'group' : undefined, at ? '배치' : undefined)
    const data = Buffer.alloc(59, 0xff)
    const signature = eventSignature('1|job|' + at + '|', data)
    const command = singlePublish(header, id, signature, 'job', false, data, at)
    const row = Buffer.concat([Buffer.from((at || '') + id + '0\x03job'), data])
    const reference = new Command('evalsha', [...header.args, '', signature, row, ...(at ? [header.layout] : [])])
    data.fill(0)
    assert.deepEqual(command.args, reference.args)
    assert.deepEqual(command.toWritable(), reference.toWritable())
    assert.deepEqual(command.reissue().toWritable(), reference.toWritable())
  }
})

test('single turns retain exact wire arguments for first, repeated and fanout reads', () => {
  const id = '01234567-89ab-4def-8123-456789abcdef'
  for (const layout of [undefined, '배치']) {
    const header = singleTemplate('c'.repeat(40), ['a', 'b'], '@route', layout && 'group', layout)
    for (const previous of ['', id, id.repeat(2)]) for (const next of [id, id.repeat(2)]) {
      for (const worker of ['reader', '독자', '']) {
        const command = singleTurn(header, previous, next, worker)
        const reference = new Command('evalsha', [...header.args, previous, next, worker, ...(layout ? [layout] : [])])
        assert.deepEqual(command.args, reference.args)
        assert.equal(command.toWritable(), reference.toWritable())
      }
    }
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

test('large bodies split before exceeding the shared frame limit, including length words', () => {
  const part = Buffer.alloc(8 * 1024 * 1024 - 14, 5)
  const frames = bodyFrames([part, part, Buffer.of(9)])
  assert.deepEqual(frames.map(f => f.length), [16 * 1024 * 1024, 25])
  assert.deepEqual(unpackBodies(frames[0], true), [part, part])
  assert.deepEqual(unpackBodies(frames[1], true), [Buffer.of(9)])
})

test('consecutive commands reuse a timer without inheriting an earlier deadline', t => {
  const { timers } = t.mock
  timers.enable({ apis: ['setTimeout', 'Date'], now: 0 })
  t.mock.method(performance, 'now', () => Date.now())
  const deadlines = new CommandDeadlines()
  const first = { reject: () => assert.fail('completed command timed out') }
  const expired = []
  const next = { reject: error => expired.push(error) }
  deadlines.add(first, 40)
  const timer = deadlines.timer
  timers.tick(10)
  deadlines.delete(first)
  deadlines.add(next, 40)
  assert.equal(deadlines.timer, timer)
  timers.tick(10)
  deadlines.add(next, 40)
  assert.equal(next.expires, 50)
  timers.tick(29)
  assert.deepEqual(expired, [])
  timers.tick(1)
  assert.equal(expired.length, 1)
  assert.match(expired[0].message, /timed out/)
  assert.equal(deadlines.first, undefined)
})

test('explicit large batches can wrap private payloads in place without changing any adjacent frame', async () => {
  const { eventBatch, prepareEvents } = await import('../dist/events.js')
  const { FramePool } = await import('../dist/frame-pool.js')
  const pool = new FramePool(1024 * 1024, 16 * 1024 * 1024)
  const codec = new PayloadCodec()
  for (const n of [65, 128, 129, 512, 1000]) {
    const events = Array.from({ length: n }, (_, i) => ({
      type: 'job', eventId: readId(Buffer.from(i.toString(16).padStart(32, '0'), 'hex')), payload: Buffer.alloc(128 + i % 13, i)
    }))
    const batch = eventBatch(1, prepareEvents(events, codec), null, 1, true, undefined, pool)
    assert.ok(Buffer.isBuffer(batch.envelopes))
    const before = batch.frames.map(f => Buffer.from(f))
    const wires = batch.frames.map(f => reservedRawFrame(f, batch.envelopes))
    const bodies = []
    for (const [i, wire] of wires.entries()) {
      assert.equal(wire.buffer, batch.envelopes.buffer)
      assert.equal(wire.byteOffset + 14, batch.frames[i].byteOffset)
      assert.deepEqual(wire, codec.rawFrame(before[i]))
      bodies.push(...unpackBodies(codec.decodeFrame(wire)))
    }
    assert.deepEqual(bodies, events.map(e => e.payload))
    pool.put(batch.envelopes)
  }
  pool.close()
})

test('large raw writes place command fields around private frames without overwriting retries', async () => {
  const { eventBatch, prepareEvents } = await import('../dist/events.js')
  const { FramePool } = await import('../dist/frame-pool.js')
  const pool = new FramePool(1024 * 1024, 4 * 1024 * 1024)
  const header = template('a'.repeat(40), ['{작업}:queue'], 'e:pack')
  for (const count of [257, 512, 513, 1000]) {
    const rows = Array.from({ length: count }, (_, i) => ({
      eventId: readId(Buffer.from(i.toString(16).padStart(32, '0'), 'hex')),
      type: 'job', payload: Buffer.alloc(i < 64 ? 8 : 384, i)
    }))
    const batch = eventBatch(1, prepareEvents(rows), null, 1, true, undefined, pool)
    const storage = batch.envelopes
    const frames = batch.frames.map(f => reservedRawFrame(f, storage))
    const originals = frames.map(f => Buffer.from(f))
    for (const extra of [0, 8000, 0]) {
      const bodies = [packIds(batch.ids), ...frames, Buffer.alloc(32 * count, 17), Buffer.alloc(3 * count, 42)]
      const json = JSON.stringify({ lane: '1', worker: '서울', padding: 'x'.repeat(extra) })
      const command = new EventCommand(header, json, bodies, storage)
      const expected = new Command('evalsha', command.args).toWritable()
      const wire = command.toWritable()
      assert.equal(wire.buffer === storage.buffer, !extra)
      assert.deepEqual(wire, expected)
      assert.deepEqual(command.toWritable(), expected)
      assert.deepEqual(frames, originals)
    }
    pool.put(storage)
  }
  pool.close()
})

test('only an unanswered request narrows the shared publishing window', async () => {
  const pipeline = new Pipeline()
  const fail = error => assert.rejects(pipeline.send(() => Promise.reject(error)), error)
  const width = async () => {
    const reply = Promise.withResolvers()
    let started = 0
    const sends = Array.from({ length: 64 }, () => pipeline.send(() => { started++; return reply.promise }))
    const open = started
    reply.resolve()
    await Promise.all(sends)
    return open
  }
  const conflict = Object.assign(new Error('ERR conflicting event ID'), { name: 'ReplyError' })
  for (let i = 0; i < 5; i++) await fail(conflict)
  assert.equal(await width(), 16)
  await fail(new Error('Command timed out'))
  assert.ok(await width() < 16)
})
