import assert from 'node:assert/strict'
import { closeSync, openSync, readSync } from 'node:fs'
import { createInterface } from 'node:readline'

const { LIBRARY, MODE, SCHED, ROLE, NS, SHARDS, WIDTH, ROUNDS, SIZE, N } = process.env
const bull = LIBRARY === 'bullmq'
const sub = ROLE === 'sub'
const width = Number(WIDTH), count = Number(N), rounds = Number(ROUNDS), size = Number(SIZE)
assert(bull || LIBRARY === 'bee-queue')
assert(MODE === 'bulk' && SCHED === '0' && (sub || ROLE === 'pub'))
const endpoint = new URL(SHARDS)
const connection = { host: endpoint.hostname, port: Number(endpoint.port || 6379) }
const name = NS + '-job'

function load() {
  const stride = 16 + size
  const raw = Buffer.allocUnsafe(stride * (width + count * rounds))
  const fd = openSync('/input/jobs0.bin', 'r')
  try {
    assert.equal(readSync(fd, raw), raw.length)
  } finally {
    closeSync(fd)
  }
  const jobs = []
  for (let i = 0; i < raw.length; i += stride) {
    const hex = raw.toString('hex', i, i + 16)
    const id = [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join('-')
    const data = raw.toString('latin1', i + 16, i + stride)
    assert(/^[ -~]+$/.test(data), 'Expected printable ASCII')
    jobs.push({ id, data })
  }
  return jobs
}

const jobs = load()
const ids = new Map()
const state = new Uint8Array(jobs.length)
const gates = Array.from({ length: rounds + 1 }, (_, i) => ({
  ...Promise.withResolvers(), remaining: i ? count : width
}))
if (sub) {
  jobs.forEach(({ id }, i) => ids.set(id, i))
  assert.equal(ids.size, jobs.length)
}

async function handle(job) {
  const i = ids.get(job.id)
  assert.equal(state[i], 0, 'Unexpected or duplicate delivery')
  if (bull) assert.equal(job.name, 'job')
  assert.equal(job.data, jobs[i].data)
  state[i] = 1
}

// Both local events fire after Valkey confirms completion and job removal.
function completed(job) {
  const i = ids.get(job.id)
  assert.equal(state[i], 1, 'Unexpected completion')
  state[i] = 2
  const gate = gates[i < width ? 0 : 1 + Math.floor((i - width) / count)]
  if (--gate.remaining === 0) gate.resolve()
}

let queue, worker
const failure = Promise.withResolvers()
async function setup() {
  if (bull) {
    const { Queue, Worker } = await import('bullmq')
    queue = new Queue(name, { connection })
    queue.on('error', failure.reject)
    await queue.waitUntilReady()
    if (sub) {
      worker = new Worker(name, handle, { connection, concurrency: 64, autorun: false })
      worker.on('error', failure.reject)
      worker.on('completed', completed)
      await worker.waitUntilReady()
    }
  } else {
    const { default: Bee } = await import('bee-queue')
    queue = new Bee(name, {
      redis: connection, isWorker: sub, storeJobs: false, removeOnSuccess: true,
      getEvents: false, sendEvents: false, stallInterval: 30000
    })
    queue.on('error', failure.reject)
    await queue.ready()
    if (sub) worker = queue.on('succeeded', completed)
  }
  if (sub) {
    worker.on('failed', (_, error) => failure.reject(error))
    if (bull) worker.run().catch(failure.reject)
    else worker.process(64, handle)
  }
}

async function publish(batch) {
  let saved
  if (bull) {
    saved = await queue.addBulk(batch.map(({ id, data }) => ({
      name: 'job', data, opts: { jobId: id, attempts: 1, removeOnComplete: true }
    })))
  } else {
    saved = batch.map(({ id, data }) => queue.createJob(data).setId(id).retries(0))
    const errors = await queue.saveAll(saved)
    if (errors.size) throw errors.values().next().value
  }
  assert.equal(saved.length, batch.length)
  for (let i = 0; i < saved.length; i++) assert.equal(saved[i].id, batch[i].id)
}

const input = createInterface({ input: process.stdin })
async function run() {
  await setup()
  console.log('READY')
  let start = 0
  const lines = input[Symbol.asyncIterator]()
  for (let r = 0; r <= rounds; r++) {
    assert.equal((await lines.next()).value, 'GO')
    const end = width + r * count
    if (sub) await gates[r].promise
    else for (let i = start; i < end; i += width) await publish(jobs.slice(i, Math.min(i + width, end)))
    start = end
    console.log('DONE')
  }
  if (sub) {
    const fields = ['waiting', 'active', 'failed', 'delayed', bull ? 'completed' : 'succeeded']
    const health = bull ? await queue.getJobCounts(...fields) : await queue.checkHealth()
    for (const field of fields) assert.equal(health[field], 0, field)
  }
}

try {
  await Promise.race([run(), failure.promise])
} finally {
  input.close()
  process.stdin.pause()
  if (worker && bull) await worker.close()
  await queue?.close()
}
