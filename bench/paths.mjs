// Measure individual operations against the dedicated, otherwise idle bench server.
// Valkey's EVALSHA time separates server work from client scheduling and transport.
import { randomUUID } from 'node:crypto'
import assert from 'node:assert/strict'
import { Redis } from 'ioredis'
import { Queue } from '../dist/index.js'

if (process.env.TAMMAR_TEST_CONTAINER !== '1') throw Error('Run with npm run bench -- paths')
const url = 'redis://127.0.0.1:6379'
const monitor = new Redis(url)
const payload = Buffer.alloc(32, 65)
const median = values => values.sort((a, b) => a - b)[values.length >> 1]
const warmups = 2
const samples = 7
async function scriptTime() {
  const info = await monitor.info('commandstats')
  return Number(/cmdstat_evalsha:calls=\d+,usec=(\d+)/.exec(info)?.[1] ?? 0)
}

async function measure(name, count, run, prepare) {
  const wall = [], server = []
  for (let round = 0; round < warmups + samples; round++) {
    const fixture = prepare ? await prepare(count) : undefined
    const before = await scriptTime()
    const start = performance.now()
    for (let i = 0; i < count; i++) await run(i, fixture)
    const elapsed = performance.now() - start
    const duration = await scriptTime() - before
    if (round >= warmups) {
      wall.push(elapsed * 1000 / count)
      server.push(duration / count)
    }
  }
  console.log(name.padEnd(31), 'elapsed', median(wall).toFixed(1), 'us, Valkey', median(server).toFixed(1), 'us')
}

async function probe(options, run) {
  const q = new Queue({ namespace: randomUUID(), maintenanceIntervalMs: 0, ...options })
  try {
    await q.createConsumerGroup(1, 'g')
    await q.warmup()
    await run(q)
  } finally {
    await q.close()
  }
}

const job = (i = 0, scheduled = false) => ({
  eventId: randomUUID(), type: 'job', payload,
  scheduledAt: scheduled ? new Date(1700000000000 + i % 67) : null
})
const jobs = (n, scheduled) => Array.from({ length: n }, (_, i) => job(i, scheduled))
const batches = (count, width, scheduled) => Array.from({ length: count }, () => jobs(width, scheduled))

try {
  console.log(`Median per iteration (${samples} samples after ${warmups} warmups, serial Node.js client)`)
  await probe({ url }, async q => {
    await measure('empty poll', 128, async () => assert.equal((await q.consumeEvents(1, 'g', 64)).length, 0))
    await measure('storage stats', 128, async () => assert.equal((await q.storageStats()).ready, 0))
    await measure('idle maintenance', 64, async () => {
      await Promise.all([q.maintainConsumerEvents(), q.maintainGroups(), q.maintainLegacy()])
    })
    await measure('idle background tick', 64, () => q.maintenance())
    await measure('16 parallel empty polls', 32, async () => {
      const pages = await Promise.all(Array.from({ length: 16 }, () => q.consumeEvents(1, 'g', 64)))
      for (const page of pages) assert.equal(page.length, 0)
    })
    await measure('sequential publish', 32, async (i, fixture) => assert.ok(await q.publishEvent(1, fixture[i])), jobs)
  })
  await probe({ shards: [url, url, url] }, async q => {
    await measure('3 shards publish 32', 24, async (i, fixture) => {
      assert.equal(await q.publishEvents(1, fixture[i]), 32)
    }, count => batches(count, 32))
  })
  await probe({ url }, async q => {
    const duplicates = jobs(512)
    assert.equal(await q.publishEvents(1, duplicates), 512)
    await measure('duplicate publish 512', 8, async () => assert.equal(await q.publishEvents(1, duplicates), 0))
  })
  await probe({ url }, async q => {
    await measure('process 32 (preloaded)', 16, async () => {
      assert.equal(await q.processEvents(1, 'g', () => {}, { limit: 32, concurrency: 8 }), 32)
    }, async count => {
      assert.equal(await q.publishEvents(1, jobs(count * 32)), count * 32)
    })
  })
  await probe({ url, fanoutGroups: ['g', 'peer'], completionGraceMs: 0 }, async q => {
    await q.createConsumerGroup(1, 'peer')
    await measure('fanout round trip 256', 8, async (i, fixture) => {
      assert.equal(await q.publishEvents(1, fixture[i]), 256)
      const { blocks } = await q.consumeFanoutBlocks(1, 256)
      assert.equal(await q.ackFanoutBlocks(1, blocks), 256)
    }, count => batches(count, 256))
  })
  await probe({ url }, async q => {
    await measure('500 events in turns of 25', 4, async (iteration, fixture) => {
      assert.equal(await q.publishEvents(1, fixture[iteration]), 500)
      let previous = []
      for (let i = 0; i <= 20; i++) {
        const { acknowledged, blocks } = await q.turnEventBlocks(1, 'g', previous, 25)
        assert.equal(acknowledged, i ? 25 : 0)
        assert.equal(blocks.reduce((n, block) => n + block.count, 0), i < 20 ? 25 : 0)
        previous = blocks
      }
    }, count => batches(count, 500))
  })
  for (const scheduled of [false, true]) {
    await probe({ shards: [url] }, async q => {
      const label = scheduled ? 'scheduled' : 'immediate'
      for (const n of [4, 16, 64, 512, 1000]) {
        await measure(label + ' publish ' + n, 16, async (i, fixture) => {
          assert.equal(await q.publishEvents(1, fixture[i]), n)
        }, count => batches(count, n, scheduled))
        const receipts = []
        await measure(label + ' claim ' + n, 16, async () => {
          const rows = await q.consumeEvents(1, 'g', n, { scheduled })
          assert.equal(rows.length, n)
          receipts.push(rows.map(row => row.receipt))
        })
        let index = 0
        await measure(label + ' ACK ' + n, 16, async () => {
          assert.equal(await q.ackEvents(1, 'g', receipts[index++]), n)
        })
      }
    })
  }
  await probe({ url }, async q => {
    const n = 256
    const text = Array(n).fill('job')
    await measure('legacy text round trip 256', 8, async (i, fixture) => {
      assert.equal(await q.enqueueBatch(1, fixture[i], text), n)
      const rows = await q.consumeBatch(1, n)
      assert.equal(await q.ackBatch(rows.map(r => r.eventId), rows.map(r => r.receipt)), n)
    }, count => Array.from({ length: count }, () => Array.from({ length: n }, () => randomUUID())))
    const bodies = Array(n).fill(payload)
    await measure('legacy block round trip 256', 8, async (i, fixture) => {
      assert.ok(await q.enqueueBlock(1, fixture[i], bodies))
      const block = await q.consumeBlock(1, n)
      assert.equal(block.count, n)
      assert.ok(await q.ackBlock(block))
    }, count => Array.from({ length: count }, () => randomUUID()))
  })
} finally {
  monitor.disconnect()
}
