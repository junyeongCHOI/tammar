import { readFileSync } from 'node:fs'
import { DeliveryIndex, fixtureId } from './fixtures.mjs'
import { createInterface } from 'node:readline'

const { ROLE, MODE, WIDTH, SCHED, SHARDS, NS, LIBRARY, N, ROUNDS, SIZE } = process.env
const { Queue, PayloadCodec } = await import(process.versions.bun ? '../dist/bun.js' : '../dist/index.js')
if (!PayloadCodec.native) throw Error('Build the native codec before measuring')

const width = Number(WIDTH)
const count = Number(N)
const scheduled = SCHED === '1'
const subscriber = ROLE === 'sub'
const index = Number(process.env.INDEX ?? 0)
const parallel = Number(process.env.CONCURRENCY ?? 1)
const fanout = MODE === 'fanout'
const fast = MODE === 'fast' || MODE === 'split'
const single = MODE === 'single' || fast
const legacy = MODE === 'legacy'
if (single && width !== 1) throw Error('Expected width 1 for single-event modes')
const raw = readFileSync(`/input/jobs${index}.bin`)
const stride = 16 + Number(SIZE)
const total = width + count * Number(ROUNDS)
if (raw.length !== total * stride) throw Error(`Expected ${total * stride} fixture bytes, got ${raw.length}`)
const events = []
const ids = subscriber ? new DeliveryIndex(raw, stride) : undefined
const seen = subscriber ? new Uint8Array(total) : undefined
function dueSlot(i) {
  // Legacy blocks have one due time, including a short final block.
  const pos = legacy ? (i < width ? 0 : i - ((i - width) % count) % width) : i
  return pos % 67
}
const dueBase = 1700000000000
if (!subscriber) {
  const dates = scheduled ? Array.from({ length: 67 }, (_, i) => new Date(dueBase + i)) : null
  for (let i = 0; i < total; i++) {
    const p = i * stride
    events.push({
      eventId: fixtureId(raw, p), type: 'job', payload: raw.subarray(p + 16, p + stride),
      scheduledAt: dates ? dates[dueSlot(i)] : null
    })
  }
}

const queue = new Queue({
  shards: SHARDS.split(','), namespace: NS, maintenanceIntervalMs: 0,
  readShard: SHARDS.includes(',') ? index : undefined,
  fanoutGroups: fanout ? ['bench', 'other'] : undefined,
  fastSingle: fast || undefined,
  autoBatch: single ? false : MODE === 'auto' ? { maxItems: width, maxWaitMs: 2 } : true,
  completionGraceMs: LIBRARY === 'tammar' || fast ? 0 : 60_000
})

async function runWorkers(jobs, work) {
  const workers = Math.min(parallel, Math.ceil(jobs / width))
  if (workers === 1) await work()
  else await Promise.all(Array.from({ length: workers }, work))
}

async function publish(first, end) {
  let cursor = first
  await runWorkers(end - first, async () => {
    while (cursor < end) {
      const start = cursor
      cursor += width
      if (single) {
        if (!await queue.publishEvent(1, events[start])) throw Error('Incomplete publish')
        continue
      }
      const batch = events.slice(start, Math.min(start + width, end))
      let n
      if (legacy) {
        const bodies = batch.map(job => job.payload)
        const accepted = scheduled
          ? await queue.sendAtBlock(1, batch[0].eventId, bodies, batch[0].scheduledAt)
          : await queue.enqueueBlock(1, batch[0].eventId, bodies)
        n = accepted ? batch.length : 0
      } else if (MODE === 'auto') {
        const accepted = await Promise.all(batch.map(job => queue.publishEvent(1, job)))
        n = accepted.every(Boolean) ? batch.length : 0
      } else n = await queue.publishEvents(1, batch)
      if (n !== batch.length) throw Error('Incomplete publish')
    }
  })
}

async function consume(first, end) {
  let left = end - first
  function check(id, type, payload, at, i = ids.get(id)) {
    if (!(i >= first && i < end) || seen[i] || type !== 'job' ||
        !ids.matches(i, payload) || at?.getTime() !== (scheduled ? dueBase + dueSlot(i) : undefined)) {
      throw Error('Unexpected delivery ' + id)
    }
    seen[i] = 1
    left--
  }

  const options = { scheduled }
  await runWorkers(end - first, async () => {
    if (MODE === 'fast') {
      let receipt = null
      while (left > 0 || receipt) {
        const { event, acknowledged } = await queue.turnEvent(1, 'bench', receipt, options)
        if (acknowledged !== !!receipt) throw Error('Incomplete turn')
        receipt = event?.receipt ?? null
        if (event) {
          if (!receipt) throw Error('Missing receipt')
          check(event.eventId, event.type, event.payload, event.scheduledAt)
        }
      }
      return
    }
    let previous = [], pending = 0
    while (left > 0) {
      const limit = Math.min(width, left)
      if (legacy) {
        const block = scheduled ? await queue.consumeScheduled(1, limit, undefined, false) : await queue.consumeBlock(1, limit)
        if (!block) continue
        const offset = ids.get(block.blockId)
        if (offset < first || offset >= end || (offset - first) % width || block.first < 0 ||
            block.count < 1 || block.first + block.count > Math.min(width, end - offset))
          throw Error('Invalid block')
        for (let j = 0; j < block.count; j++)
          check(block.blockId, 'job', block.body(j), block.scheduledAt, offset + block.first + j)
        if (!await queue.ackBlock(block)) throw Error('Incomplete block ACK')
      } else if (fanout || MODE === 'turn') {
        const result = fanout
          ? await queue.turnFanoutBlocks(1, previous, limit, options)
          : await queue.turnEventBlocks(1, 'bench', previous, limit, options)
        if (result.fallback || result.acknowledged !== pending) throw Error('Incomplete turn')
        previous = result.blocks
        pending = 0
        for (const block of previous) {
          pending += block.count
          for (let j = 0; j < block.count; j++)
            check(block.eventId(j), block.type, block.payload(j), fanout ? block.scheduledAt(j) : block.scheduledAt)
        }
      } else {
        const rows = await queue.consumeEvents(1, 'bench', limit, options)
        if (!rows.length) continue
        for (const row of rows) check(row.eventId, row.type, row.payload, row.scheduledAt)
        if (await queue.ackEvents(1, 'bench', rows.map(row => row.receipt)) !== rows.length)
          throw Error('Incomplete ACK')
      }
    }
    if (pending) {
      const acked = fanout ? await queue.ackFanoutBlocks(1, previous) : await queue.ackEventBlocks(1, 'bench', previous)
      if (acked !== pending) throw Error('Incomplete final ACK')
    }
  })
  if (left) throw Error('Incomplete delivery')
}

const input = createInterface({ input: process.stdin })
try {
  if (subscriber && index === 0) {
    await queue.createConsumerGroup(1, 'bench')
    if (fanout) await queue.createConsumerGroup(1, 'other')
  }
  await queue.warmup()
  let start = 0
  console.log('READY')
  for await (const line of input) {
    if (line !== 'GO') throw Error('Missing start signal')
    const end = start ? start + count : width
    await (subscriber ? consume : publish)(start, end)
    console.log('DONE')
    if (end === total) break
    start = end
  }
} finally {
  input.close()
  process.stdin.pause()
  await queue.close()
}
