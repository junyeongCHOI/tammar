import assert from 'node:assert/strict'
import { once } from 'node:events'
import { createServer } from 'node:net'
import { test } from 'node:test'
import { Engine } from '../dist/engine.js'

// Answers each RESP command with an encoded reply. A function reply receives the socket.
async function serve(t, reply) {
  const sockets = new Set()
  const server = createServer(socket => {
    sockets.add(socket)
    let input = ''
    socket.on('error', () => {}).on('close', () => sockets.delete(socket)).on('data', data => {
      input += data.toString('latin1')
      for (;;) {
        const count = /^\*(\d+)\r\n/.exec(input)
        if (!count) return
        let at = count[0].length
        const args = []
        while (args.length < Number(count[1])) {
          const size = /^\$(\d+)\r\n/.exec(input.slice(at, at + 16))
          if (!size || input.length < at + size[0].length + Number(size[1]) + 2) return
          at += size[0].length
          args.push(input.slice(at, at += Number(size[1])))
          at += 2
        }
        input = input.slice(at)
        const answer = reply(args, socket)
        if (answer !== undefined) socket.write(answer)
      }
    })
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(() => { server.close(); for (const socket of sockets) socket.destroy() })
  return { sockets, port: server.address().port }
}

const bulk = value => `$${value.length}\r\n${value}\r\n`
const scripts = args => `*${args.length - 2}\r\n` + ':1\r\n'.repeat(args.length - 2)

function open(t, port, options) {
  const errors = []
  const engine = new Engine({ url: 'redis://127.0.0.1:' + port, onIdleError: e => errors.push(e), ...options })
  t.after(() => engine.close())
  return engine
}

test('a cluster client reconnects to its primary instead of running scripts on a replica', async t => {
  let primary, replica
  const slots = () => '*1\r\n*4\r\n:0\r\n:16383\r\n' + [primary, replica].map(({ port }) =>
    '*2\r\n' + bulk('127.0.0.1') + `:${port}\r\n`).join('')
  let misrouted = 0, stall = false
  const answer = args => {
    switch (args[0].toLowerCase()) {
      case 'cluster': return slots()
      case 'script': return scripts(args)
      case 'evalsha': return ':0\r\n'
      default: return '+OK\r\n'
    }
  }
  primary = await serve(t, args => stall && args[0] === 'evalsha' ? undefined : answer(args))
  replica = await serve(t, args => {
    if (args[0] !== 'evalsha') return answer(args)
    misrouted++
    return '-ERR Attempted to access a non local key in a cluster node\r\n'
  })
  const engine = open(t, primary.port, { cluster: true, commandTimeoutMs: 200 })
  await engine.warmup()
  assert.equal(await engine.run('m:due', {}), 0)
  const dropped = Promise.all(Array.from(primary.sockets, socket => once(socket, 'close')))
  for (const socket of primary.sockets) socket.destroy()
  await dropped
  while (engine.client.nodes('master').length) await new Promise(setImmediate)
  assert.deepEqual(await Promise.all([1, 2, 3].map(() => engine.run('m:due', {}))), [0, 0, 0])
  stall = true
  await assert.rejects(engine.run('m:due', {}), { code: 'TAMMAR_UNKNOWN_OUTCOME' })
  stall = false
  while (engine.client.nodes('master').length) await new Promise(setImmediate)
  assert.equal(await engine.run('m:due', {}), 0)
  assert.equal(misrouted, 0)
})

test('a client leaves a demoted primary', async t => {
  let demoted = true
  const server = await serve(t, args => {
    if (args[0] === 'script') return scripts(args)
    if (args[0] !== 'evalsha' || !demoted) return ':0\r\n'
    return "-READONLY You can't write against a read only replica. script: 1, on @user_script:1.\r\n"
  })
  const engine = open(t, server.port)
  await engine.warmup()
  const [socket] = server.sockets
  const closed = once(socket, 'close')
  await assert.rejects(engine.run('m:due', {}), { code: 'TAMMAR_UNKNOWN_OUTCOME' })
  await closed
  demoted = false
  assert.equal(await engine.run('m:due', {}), 0)
})

test('a cluster client starts again from its endpoint when no other node answers', async t => {
  let port
  const primary = await serve(t, args => {
    switch (args[0].toLowerCase()) {
      // Nothing listens on the replica's port.
      case 'cluster': return '*1\r\n*4\r\n:0\r\n:16383\r\n' + [port, 1].map(n => '*2\r\n' + bulk('127.0.0.1') + `:${n}\r\n`).join('')
      case 'script': return scripts(args)
      default: return ':0\r\n'
    }
  })
  port = primary.port
  const engine = open(t, port, { cluster: true })
  await engine.warmup()
  for (const socket of primary.sockets) socket.destroy()
  while (engine.client.nodes('master').length) await new Promise(setImmediate)
  assert.equal(await engine.run('m:due', {}), 0)
})

test('a standalone client keeps reconnecting after a socket closes during its handshake', async t => {
  let refuse = false, refused = 0
  const server = await serve(t, (args, socket) => {
    if (refuse) { refused++; refuse = false; socket.destroy(); return }
    return args[0] === 'script' ? scripts(args) : ':0\r\n'
  })
  const engine = open(t, server.port, { connectTimeoutMs: 1000 })
  await engine.warmup()
  refuse = true
  for (const socket of server.sockets) socket.destroy()
  let value
  for (let i = 0; value !== 0 && i < 20; i++) {
    value = await engine.run('m:due', {}).catch(() => {})
    await new Promise(resolve => setTimeout(resolve, 50))
  }
  assert.equal(refused, 1)
  assert.equal(value, 0)
})
