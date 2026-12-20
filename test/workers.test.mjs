import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setImmediate } from 'node:timers/promises'
import { runWorkers, workerShards } from '../dist/workers.js'

async function polls(t, options, steps, work = () => 0) {
  const { timers } = t.mock
  timers.enable({ apis: ['setTimeout', 'Date'], now: 0 })
  const now = t.mock.method(performance, 'now', () => Date.now())
  const times = [], stop = new AbortController()
  const run = runWorkers(async shard => {
    if (shard) return 0
    times.push(performance.now())
    return work(times.length)
  }, { ...options, signal: stop.signal })
  // Each eligible shard gets one immediate, then the worker arms the next timer.
  const turns = workerShards(0, 1).length + 1
  async function flush() {
    for (let i = 0; i < turns; i++) await setImmediate()
  }
  try {
    await flush()
    for (const [delay, expected] of steps) {
      timers.tick(delay)
      await flush()
      assert.equal(times.length, expected, `polls at ${Date.now()}ms`)
    }
    return times
  } finally {
    stop.abort()
    await run
    now.mock.restore()
    timers.reset()
  }
}

test('empty polls back off up to maxIdleMs', async t => {
  const fixed = await polls(t, { idleMs: 5, maxIdleMs: 5 }, [[4, 1], [1, 2], [5, 3], [5, 4]])
  assert.deepEqual(fixed, [0, 5, 10, 15])
  const backedOff = await polls(t, { idleMs: 5, maxIdleMs: 20 },
    [[4, 1], [1, 2], [9, 2], [1, 3], [19, 3], [1, 4], [19, 4], [1, 5]])
  assert.deepEqual(backedOff, [0, 5, 15, 35, 55])
})

test('a poll that finds work resets the wait', async t => {
  const times = await polls(t, { idleMs: 5, maxIdleMs: 80 },
    [[5, 2], [10, 3], [20, 4], [40, 5], [80, 7], [4, 7], [1, 8], [10, 9]], n => n === 6 ? 1 : 0)
  assert.deepEqual(times, [0, 5, 15, 35, 75, 155, 155, 160, 170])
})
