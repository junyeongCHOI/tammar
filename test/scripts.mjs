import assert from 'node:assert/strict'
import { test as nodeTest } from 'node:test'
import { Redis } from 'ioredis'
import { texts } from '../dist/lua.js'
import { scripts } from '../dist/scripts.js'

const test = process.env.TAMMAR_TEST_CONTAINER === '1' ? nodeTest : nodeTest.skip

/** What the server compiles text to, without the names and line numbers that only its errors use. */
async function compiled(client, text) {
  const raw = await client.callBuffer('EVAL', 'return string.dump(assert(loadstring(ARGV[1])))', 0, text)
  assert.equal(raw.toString('hex', 0, 12), '1b4c7561510001040804' + '0800')
  let at = 12
  const int = () => raw.readInt32LE((at += 4) - 4)
  const take = size => raw.toString('latin1', at, at += size)
  const string = () => take(Number(raw.readBigUInt64LE((at += 8) - 8)))
  const list = read => Array.from({ length: int() }, read)
  const constant = () => {
    const type = take(1).charCodeAt()
    return [type, type === 4 ? string() : take([0, 1, 0, 8][type])]
  }
  const body = () => {
    string(); int(); int()
    const code = [take(4), take(4 * int()), list(constant), list(body)]
    take(4 * int()); list(() => [string(), int(), int()]); list(string)
    return code
  }
  return body()
}

test('shortened scripts compile to the same code', async t => {
  const client = new Redis('redis://127.0.0.1:6379')
  t.after(() => client.disconnect())
  for (const [name, text] of Object.entries(texts)) {
    assert.ok(scripts[name].text.length < text.length)
    assert.deepStrictEqual(await compiled(client, scripts[name].text), await compiled(client, text), name)
  }
})
