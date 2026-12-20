import assert from 'node:assert/strict'
import { randomUUID } from 'node:crypto'
import { test } from 'node:test'
import { Queue } from '../dist/index.js'
import { byteaArray, packIds } from '../dist/arrays.js'
import { PayloadCodec } from '../dist/codec.js'

const codec = new PayloadCodec()
const queue = (maxBytes = 1024) => Object.assign(Object.create(Queue.prototype), {
  frame: codec, decoder: new PayloadCodec({ maxBytes })
})
const ids = Array.from({ length: 8 }, () => randomUUID())
const root = randomUUID().slice(0, 34)
const bodies = ids.map((_, i) => Buffer.alloc(i, 10 + i))
const row = (plain = byteaArray(bodies)) => [
  Buffer.from(JSON.stringify({ bin: true, root, due: 999, kind: 'job', at: 100, ex: 200 })),
  codec.rawFrame(plain), null, packIds(ids)
]

test('a full block validates eagerly and materializes only requested payloads', () => {
  const input = row()
  const q = queue()
  let views = 0
  q.frame = { decodeFrame(wire) {
    const bytes = codec.decodeFrame(wire)
    const frame = Buffer.allocUnsafeSlow(bytes.length)
    frame.set(bytes)
    frame.subarray = function (start, end) {
      views++
      return Buffer.prototype.subarray.call(this, start, end)
    }
    return frame
  } }
  const [block] = q.unpack([input], false, true)
  assert.equal(block.count, ids.length)
  assert.equal(block.eventId(7), ids[7])
  assert.equal(block.receipt(7), root + '07')
  assert.equal(views, 0)
  const body = block.payload(3)
  assert.equal(block.payload(3), body)
  assert.equal(views, 1)
  assert.notEqual(input[1].buffer, body.buffer)
  const copy = block.copyPayload(3)
  body.fill(0)
  assert.deepEqual(copy, bodies[3])
  assert.deepEqual(block.payload(3), Buffer.alloc(3))
  // A writable view must not allow changing the boundaries of future reads.
  new DataView(body.buffer).setInt32(body.byteOffset + body.length, 9999)
  assert.deepEqual(block.payload(4), bodies[4])
  assert.deepEqual(block.payload(0), bodies[0])
  assert.throws(() => block.payload(8), RangeError)
})

test('unread bodies are checked for length, count and trailing bytes', () => {
  for (const blocks of [true, false]) {
    assert.throws(() => queue(6).unpack([row()], false, blocks), /maxBytes/)
    assert.doesNotThrow(() => queue(7).unpack([row()], false, blocks))
    assert.throws(() => queue().unpack([row(byteaArray(bodies.slice(1)))], false, blocks), /Invalid/)
    const plain = byteaArray(bodies)
    assert.throws(() => queue().unpack([row(Buffer.concat([plain, Buffer.of(0)]))], false, blocks), /Trailing/)
    plain.writeInt32BE(-1, plain.length - 11)
    assert.throws(() => queue().unpack([row(plain)], false, blocks), /Invalid/)
  }
})

test('event data and dates remain independent across frames and claims', () => {
  const input = row()
  const events = queue().unpack([input, input], false)
  events[0].ackDueAt.setTime(1)
  events[0].expiresAt.setTime(1)
  events[0].scheduledAt.setTime(1)
  events[1].payload.fill(0)
  for (let i = 0; i < 8; i++) {
    const e = events[i + 8]
    assert.deepEqual(e.payload, bodies[i])
    assert.equal(e.eventId, ids[i])
    assert.equal(e.receipt, root + '0' + i)
    assert.deepEqual([+e.ackDueAt, +e.expiresAt, +e.scheduledAt], [999, 200, 100])
  }
})

test('partial retries reject repeated positions and detach unclaimed siblings', () => {
  const [_, wire] = row()
  const retry = (pos, data = null) => [Buffer.from(JSON.stringify({
    id: ids[pos], kind: 'job', body: 'frame', pos, at: false, ex: false, attempt: 2, receipt: randomUUID(), due: 900
  })), data]
  for (const blocks of [false, true]) {
    const q = queue()
    for (const pos of [1, 1.5, -1, 8]) {
      assert.throws(() => q.unpack([retry(1, wire), retry(pos)], false, blocks), /Invalid frame member/)
    }
    const [e] = q.unpack([retry(5, wire)], false, blocks)
    const payload = blocks ? e.payload(0) : e.payload
    assert.deepEqual(payload, bodies[5])
    assert.notEqual(payload.buffer.byteLength, byteaArray(bodies).length)
    assert.equal(e.attempt, 2)
  }
})

test('switching between full and sparse block access keeps views private and validates limits', () => {
  const q = queue(7)
  const input = row()
  for (let round = 0; round < 20; round++) {
    const [block] = q.unpack([input], false, true)
    for (let i = 7; i >= (round ? 6 : 0); i--) {
      assert.deepEqual(block.payload(i), bodies[i])
      assert.notEqual(input[1].buffer, block.payload(i).buffer)
    }
    block.payload(7).fill(1)
    assert.throws(() => q.unpack([row(byteaArray([...bodies.slice(0, -1), Buffer.alloc(8)]))], false, true), /maxBytes/)
  }
})
