import { readFileSync } from 'node:fs'
import { createInterface } from 'node:readline'

const { ROLE, MODE, WIDTH, SCHED, SHARDS, NS, LIBRARY, N, ROUNDS, SIZE } = process.env
const { Queue, PayloadCodec } = await import(process.versions.bun ? '../dist/bun.js' : '../dist/index.js')
if (!PayloadCodec.native) throw Error('Build the native codec before measuring')

const width = Number(WIDTH)
const scheduled = SCHED === '1'
const subscriber = ROLE === 'sub'
const raw = readFileSync('/input/jobs0.bin')
const stride = 16 + Number(SIZE)
const total = width + N * ROUNDS
const events = []
const ids = new Map()
const seen = new Uint8Array(total)
for (let i = 0; i < total; i++) {
  const p = i * stride
  const hex = raw.toString('hex', p, p + 16)
  const eventId = [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join('-')
  events.push({
    eventId, type: 'job', payload: raw.subarray(p + 16, p + stride),
    scheduledAt: scheduled ? new Date(1700000000000 + i % 67) : null
  })
  if (subscriber) ids.set(eventId, i)
}
if (raw.length !== total * stride || (subscriber && ids.size !== total)) throw Error('Invalid input')

const queue = new Queue({
  shards: SHARDS.split(','), namespace: NS, maintenanceIntervalMs: 0,
  autoBatch: MODE === 'single' ? false : MODE === 'auto' ? { maxItems: width, maxWaitMs: 2 } : true,
  completionGraceMs: LIBRARY === 'tammar' ? 0 : 60_000
})

async function publish(first, end) {
  for (let i = first; i < end; i += width) {
    const batch = events.slice(i, Math.min(i + width, end))
    let n
    if (MODE === 'bulk') n = await queue.publishEvents(1, batch)
    else if (MODE === 'auto') n = (await Promise.all(batch.map(job => queue.publishEvent(1, job)))).filter(Boolean).length
    else n = Number(await queue.publishEvent(1, batch[0]))
    if (n !== batch.length) throw Error('Incomplete publish')
  }
}

async function consume(first, end) {
  let left = end - first
  while (left > 0) {
    const rows = await queue.consumeEvents(1, 'bench', Math.min(width, left), { scheduled })
    if (!rows.length) continue
    const receipts = []
    for (const row of rows) {
      const i = ids.get(row.eventId)
      const expected = events[i]
      if (!(i >= first && i < end) || seen[i] || row.type !== expected.type ||
          !row.payload.equals(expected.payload) || row.scheduledAt?.getTime() !== expected.scheduledAt?.getTime()) {
        throw Error('Unexpected delivery ' + row.eventId)
      }
      seen[i] = 1
      receipts.push(row.receipt)
    }
    if (await queue.ackEvents(1, 'bench', receipts) !== rows.length) throw Error('Incomplete ACK')
    left -= rows.length
  }
}

const input = createInterface({ input: process.stdin })
try {
  if (subscriber) await queue.createConsumerGroup(1, 'bench')
  await queue.warmup()
  let start = 0
  console.log('READY')
  for await (const line of input) {
    if (line !== 'GO') throw Error('Missing start signal')
    const end = start ? start + Number(N) : width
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
