import assert from 'node:assert/strict'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { runWorkers } from '../dist/workers.js'

// Times shard 0 is polled within `ms`; `work(n)` is the result of its nth poll.
async function polls(options, ms, work = () => 0) {
  const times = [], stop = new AbortController()
  const run = runWorkers(async (shard) => {
    if (shard) return 0
    times.push(performance.now())
    return work(times.length)
  }, { ...options, signal: stop.signal })
  await sleep(ms)
  stop.abort()
  await run
  return times
}

test('empty polls back off up to maxIdleMs', async () => {
  assert.ok((await polls({ idleMs: 5, maxIdleMs: 5 }, 300)).length > 25)
  assert.ok((await polls({ idleMs: 5, maxIdleMs: 80 }, 300)).length < 12)
})

test('a poll that finds work resets the wait', async () => {
  const times = await polls({ idleMs: 5, maxIdleMs: 80 }, 300, (n) => n === 6 ? 1 : 0)
  assert.ok(times.length > 8)
  assert.ok(times[7] - times[5] < 40)
})
