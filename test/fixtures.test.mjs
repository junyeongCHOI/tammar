import { test } from 'node:test'
import assert from 'node:assert/strict'
import { DeliveryIndex, fixtureId } from '../bench/fixtures.mjs'

test('delivery verification distinguishes shared ID prefixes, duplicate IDs and reordered payloads', () => {
  const count = 1027, stride = 21
  const raw = Buffer.alloc(count * stride)
  for (let i = 0; i < count; i++) {
    raw.writeUInt32BE(i, i * stride + 8)
    raw.writeUInt32BE(i, i * stride + 16)
  }
  const index = new DeliveryIndex(raw, stride)
  assert.equal(index.get('not a UUID'), -1)
  assert.equal(index.get('00000000-0000-0000-0000-000000000001'), -1)
  for (let i = count - 1; i >= 0; i--) {
    const id = fixtureId(raw, i * stride)
    assert.equal(index.get(id), i)
    assert.equal(index.id(i), id)
    const body = raw.subarray(i * stride + 16, (i + 1) * stride)
    assert.equal(index.matches(i, body), true)
    assert.equal(index.matches(i, body.subarray(0, 4)), false)
    assert.equal(index.matches((i + 1) % count, body), false)
  }
  raw.copy(raw, stride * (count - 1), 0, 16)
  assert.throws(() => new DeliveryIndex(raw, stride), /duplicate/i)
})
