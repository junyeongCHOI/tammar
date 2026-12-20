// Run after npm run build with node bench/receive.mjs. Each case gets its
// own V8 heap. The byte counter excludes external Buffer storage and sockets.
import { execFileSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { writeSync } from 'node:fs'
import { Queue } from '../dist/index.js'
import { byteaArray, packIds } from '../dist/arrays.js'
import { PayloadCodec } from '../dist/codec.js'

const modes = ['events', 'blocks', 'one', 'all', 'retry']
const mode = process.argv[2]
const iterations = 1536
const count = iterations * 512

function measure(mode) {
  const trace = execFileSync(process.execPath, [
    '--expose-gc', '--trace-gc-nvp', import.meta.filename, mode
  ], { encoding: 'utf8', maxBuffer: 8 * 1024 * 1024 })
  const [, sample, elapsed] = /BEGIN\n([\s\S]*)END ([\d.]+)/.exec(trace)
  const allocations = Array.from(sample.matchAll(/\ballocated=(\d+)/g), m => Number(m[1]))
  if (!allocations.length) throw Error('V8 did not report allocation counts')
  // Include allocation since the last automatic collection, exclude the forced pause.
  const pauses = Array.from(sample.matchAll(/\bpause=([\d.]+)/g), m => Number(m[1])).slice(0, -1)
  const sum = values => values.reduce((a, b) => a + b, 0)
  console.log(JSON.stringify({
    mode, count, eventsPerSecond: Math.round(count * 1000 / Number(elapsed)),
    heapBytesPerEvent: +(sum(allocations) / count).toFixed(1),
    collections: pauses.length, pauseMs: +sum(pauses).toFixed(1)
  }))
}

function receive(mode) {
  const frame = new PayloadCodec()
  const queue = Object.assign(Object.create(Queue.prototype), { frame, decoder: frame })
  const wire = frame.rawFrame(byteaArray(Array.from({ length: 64 }, (_, i) => Buffer.alloc(32, i))))
  const due = Date.now()
  const rows = mode === 'retry'
    ? Array.from({ length: 512 }, () => [
        Buffer.from(JSON.stringify({ id: randomUUID(), kind: 'job', due, pos: false, attempt: 2,
          at: false, ex: false, receipt: randomUUID() })), Buffer.alloc(32)
      ])
    : Array.from({ length: 8 }, () => [
        Buffer.from(JSON.stringify({ kind: 'job', bin: true, due, at: false, ex: false, root: randomUUID().slice(0, 34) })),
        wire, null, packIds(Array.from({ length: 64 }, () => randomUUID()))
      ])
  const blocks = mode !== 'events' && mode !== 'retry'
  function run(n) {
    let check = 0
    for (let i = 0; i < n; i++) {
      const result = queue.unpack(rows, false, blocks)
      check += result.length
      if (mode === 'all') for (const block of result) for (let j = 0; j < block.count; j++) check += block.payload(j)[0]
      if (mode === 'one') for (const block of result) check += block.payload(0).length
    }
    const perRead = mode === 'all' ? 8 + 8 * 2016 : mode === 'one' ? 8 + 8 * 32 : blocks ? 8 : 512
    if (check !== n * perRead) throw Error('Incomplete read')
  }
  run(400)
  global.gc()
  writeSync(1, 'BEGIN\n')
  const start = performance.now()
  run(iterations)
  const elapsed = performance.now() - start
  global.gc()
  writeSync(1, 'END ' + elapsed + '\n')
}

if (mode && modes.includes(mode) && global.gc) receive(mode)
else for (const name of modes) measure(name)
