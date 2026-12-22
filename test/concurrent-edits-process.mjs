import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { setTimeout as sleep } from 'node:timers/promises'
import { Queue } from '../dist/index.js'

// One process of concurrent-edits.mjs. Each message starts it again on an empty namespace.
const delay = Number(process.argv[2])
for (;;) {
  const [message] = await once(process, 'message')
  if (!message) break
  const { settings, ackTimeoutMs } = message
  const queue = new Queue(settings)
  let result = {}
  try {
    await queue.warmup()
    const node = queue.engine.nodes[0], run = node.run.bind(node)
    if (delay) node.run = async (...args) => { await sleep(delay); return run(...args) }
    process.send('ready')
    await once(process, 'message')
    // The slow process begins its change before the others start.
    if (!delay) await sleep(8)
    result.group = String(await queue.createConsumerGroup(1, 'a', { ackTimeoutMs, filters: ['job'] }))
    await queue.setConsumerFilters(1, 'a', ['job'])
    await queue.publishEvent(1, { eventId: randomUUID(), type: 'job', payload: Buffer.from('body') })
  } catch (error) {
    result.error = error.message
  }
  await queue.close()
  process.send(result)
}
process.disconnect()
