import assert from 'node:assert/strict'
import { test } from 'node:test'
import { QuietPolls } from '../dist/quiet.js'

test('only a poll that has found nothing for a second starts with a check', t => {
  let now = 0
  t.mock.method(performance, 'now', () => now)
  const polls = new QuietPolls()
  const at = (ms, expected) => { now = ms; assert.equal(polls.has('a'), expected, `at ${ms}`) }
  at(0, false)
  polls.ran('a', false, false)
  at(999, false)
  polls.ran('a', false, false)
  at(1000, true)
  assert.equal(polls.has('b'), false)
  // The full script still runs now and then.
  at(30_998, true)
  at(31_000, false)
  polls.ran('a', false, false)
  at(31_001, true)
  polls.ran('a', true, false)
  at(31_002, false)
})

test('a check that keeps leading to nothing is left out for a while', t => {
  let now = 0
  t.mock.method(performance, 'now', () => now)
  const polls = new QuietPolls()
  polls.ran('a', false, false)
  now = 1000
  polls.ran('a', false, true)
  now = 30_999
  assert.equal(polls.has('a'), false)
  polls.ran('a', false, false)
  now = 31_000
  assert.equal(polls.has('a'), true)
})

test('quiet polls stay bounded', () => {
  const polls = new QuietPolls()
  for (let i = 0; i < 5000; i++) polls.ran(String(i), false, false)
  assert.equal(polls.polls.size, 4096)
  assert.ok(polls.polls.has('4999') && !polls.polls.has('0'))
})
