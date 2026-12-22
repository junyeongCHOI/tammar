import assert from 'node:assert/strict'
import { fork } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import { test as nodeTest } from 'node:test'
import { Queue } from '../dist/index.js'

const test = process.env.TAMMAR_TEST_CONTAINER === '1' ? nodeTest : nodeTest.skip
const deployments = {
  standalone: { shards: ['redis://127.0.0.1:6379'] },
  cluster: { shards: ['redis://127.0.0.1:6380'], cluster: true, namespaceSlots: true, persistentHistory: true },
}

// Processes that start together finish each other's changes. The slow one finds its change finished and replaced.
async function start(t, options, timeouts) {
  const children = timeouts.map((_, i) => fork(new URL('concurrent-edits-process.mjs', import.meta.url), [i ? '0' : '5']))
  t.after(() => { for (const child of children) child.kill() })
  const reply = async child => (await once(child, 'message'))[0]
  return async () => {
    const settings = { ...options, namespace: 'start' + randomBytes(8).toString('hex'), maintenanceIntervalMs: 0 }
    const ready = children.map(reply)
    children.forEach((child, i) => child.send({ settings, ackTimeoutMs: timeouts[i] }))
    assert.deepEqual(await Promise.all(ready), timeouts.map(() => 'ready'))
    const results = children.map(reply)
    for (const child of children) child.send('go')
    return { settings, results: await Promise.all(results) }
  }
}

for (const [name, options] of Object.entries(deployments)) {
  test(`processes that start together with one policy all succeed (${name})`, { timeout: 60_000 }, async t => {
    const round = await start(t, options, [30_000, 30_000, 30_000])
    for (let i = 0; i < 30; i++) {
      const { settings, results } = await round()
      assert.deepEqual(results, results.map(() => ({ group: '1' })))
      const queue = new Queue(settings)
      try {
        assert.equal((await queue.consumeEvents(1, 'a', 10)).length, results.length)
      } finally { await queue.close() }
    }
  })

  test(`processes that start together with different policies keep the first (${name})`, { timeout: 60_000 }, async t => {
    const timeouts = [30_000, 40_000, 40_000]
    const round = await start(t, options, timeouts)
    for (let i = 0; i < 30; i++) {
      const { settings, results } = await round()
      const kept = timeouts.find((_, i) => results[i].group)
      results.forEach(({ error }, i) => {
        if (timeouts[i] === kept) assert.equal(error, undefined)
        else assert.match(error, /already has another policy/)
      })
      const queue = new Queue(settings)
      try {
        assert.equal(await queue.createConsumerGroup(1, 'a', { ackTimeoutMs: kept, filters: ['job'] }), 1n)
      } finally { await queue.close() }
    }
  })
}

const attached = async q => { for (const id of 'ghi') await q.createGroup('customer:' + id, 10, 60) }
const subscribed = q => q.createConsumerGroup(1, 'a')
const edits = {
  createConsumerGroup: [() => {}, q => q.createConsumerGroup(1, 'a', { filters: ['job'] })],
  setConsumerFilters: [subscribed, q => q.setConsumerFilters(1, 'a', ['job', 'other'])],
  setConsumerRate: [subscribed, q => q.setConsumerRate(1, 'a', 5n, 30)],
  pauseConsumerGroup: [subscribed, q => q.pauseConsumerGroup(1, 'a')],
  deleteConsumerGroup: [subscribed, q => q.deleteConsumerGroup(1, 'a')],
  createGroup: [() => {}, q => q.createGroup('customer:g', 10, 60)],
  setGroupRate: [attached, q => q.setGroupRate('customer:g', 20, 30)],
  setGroupState: [attached, q => q.setGroupState('customer:g', 'PAUSED')],
  setGroupHibernation: [attached, q => q.setGroupHibernation('customer:g', 120)],
  deleteGroup: [attached, q => q.deleteGroup('customer:g')],
  setQuota: [() => {}, q => q.setQuota('customer:q', 60, 10n)],
  deleteQuota: [q => q.setQuota('customer:q', 60, 10n), q => q.deleteQuota('customer:q')],
  createLane: [attached, q => q.createLane(1, ['customer:g', 'customer:h'])],
  attachGroup: [attached, q => q.attachGroup(1, 'customer:g')],
  detachGroup: [async q => { await attached(q); await q.attachGroup(1, 'customer:g') }, q => q.detachGroup(1, 'customer:g')],
  setLaneQuotas: [q => q.setQuota('customer:q', 60, 10n), q => q.setLaneQuotas(1, ['customer:q'])],
  configureGroupScale: [attached, q => q.configureGroupScale('customer:g', 5)],
  configureFairConsume: [attached, q => q.configureFairConsume('customer:g', ['customer:h', 'customer:i'])],
  setLaneGroups: [attached, q => q.setLaneGroups(1, ['customer:h'])],
  setRetention: [subscribed, q => q.setRetention({ kind: 'consumer', lane: 1, group: 'a' }, { action: 'discard', afterMs: 60_000 })],
}

// Another client makes the same edit, then a different one, before each call of the first client in turn.
for (const [name, [prepare, edit]] of Object.entries(edits)) {
  // Deleting what the other client already deleted has its own error.
  const make = q => edit(q).catch(error => { if (!name.startsWith('delete') || !/Unknown/.test(error.message)) throw error })
  test(`${name} succeeds when another client finishes the same change`, { timeout: 60_000 }, async () => {
    for (let at = 1, done = false; !done; at++) {
      const settings = { shards: Array(3).fill('redis://127.0.0.1:6379'), maintenanceIntervalMs: 0,
        namespace: 'edit' + randomBytes(8).toString('hex') }
      const [first, second] = [new Queue(settings), new Queue(settings)]
      try {
        await prepare(first)
        await second.warmup()
        const node = first.engine.nodes[0], run = node.run.bind(node)
        let calls = 0
        node.run = async (...args) => {
          if (++calls === at) {
            await make(second)
            await second.createGroup('customer:later', 1, 1)
          }
          return run(...args)
        }
        await make(first)
        done = calls < at
      } catch (error) {
        throw new Error('call ' + at, { cause: error })
      } finally {
        await first.close()
        await second.close()
      }
    }
  })
}
