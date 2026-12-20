import assert from 'node:assert/strict'
import { test } from 'node:test'
import { ClaimedBlock, claimedBlock, scheduledBlock } from '../dist/event-block.js'

const root = i => i.toString(16).padStart(8, '0') + '-0000-8000-8000-0000000000'
function scheduled(i, n) {
  const meta = { root: root(i), ids: (root(i) + '00').repeat(n), kind: 'job', due: 1000, ttl: false }
  return Array.from({ length: n }, (_, j) => scheduledBlock(meta, Buffer.of(j), n - 1 - j, j, 100 + j))
}
const receipts = ClaimedBlock.receipts

test('ordinary ACK compacts successive scheduled prefixes by receipt rank', () => {
  const sizes = [64, 64, 64, 64, 64, 64, 64, 63, 1]
  const blocks = sizes.flatMap((n, i) => scheduled(i, n))
  assert.deepEqual(receipts(blocks), sizes.map((n, i) => root(i) + (n === 1 ? '00' : '#' + n)))
  assert.throws(() => receipts([...blocks, {}]), /Expected a claimed block/)
  assert.throws(() => receipts([...blocks, ...blocks]), RangeError)
})

test('ordinary ACK removes repeated receipts before compacting across claims', () => {
  const a = scheduled(1, 3), b = scheduled(2, 2)
  assert.deepEqual(receipts([...a, ...b, ...scheduled(1, 2)]), [root(1) + '#3', root(2) + '#2'])
  assert.deepEqual(receipts([...a.slice(0, 2), ...b, ...a]), [
    root(1) + '00', root(1) + '01', root(2) + '00', root(2) + '01', root(1) + '02'
  ])
})

test('a gap or reordering keeps exact receipts even for earlier complete runs', () => {
  const a = scheduled(1, 3), b = scheduled(2, 4)
  for (const tail of [[b[0], b[1], b[3]], [b[1], b[0]], [b[3], b[2]]]) {
    const blocks = [...a, ...tail]
    assert.deepEqual(receipts(blocks), blocks.map(block => block.receipt(0)))
  }
  const regular = claimedBlock('', [Buffer.of(1), Buffer.of(2)], 'job', 1, null, null, 1000, root(3))
  assert.deepEqual(receipts([...a, regular, ...b]), [root(1) + '#3', root(3) + '#2', root(2) + '#4'])
})

test('paged ACK detects overlaps at both ends of a scheduled range', () => {
  const a = scheduled(1, 64), b = scheduled(2, 64)
  const seen = new Map()
  assert.deepEqual(receipts([...a, ...b.slice(0, 63)], seen), [root(1) + '#64', root(2) + '#63'])
  assert.deepEqual(receipts([b[63]], seen), [root(2) + '3f'])
  for (const block of [a[0], a[31], a[32], a[63], b[62], b[63]]) {
    assert.throws(() => receipts([block], seen), /Repeated event block/)
  }
})
