import assert from 'node:assert/strict'
import { test } from 'node:test'
import { linkSignals } from '../dist/workers.js'

test('linked signals follow either source and detach on dispose', () => {
  const a = new AbortController(), b = new AbortController()
  const first = linkSignals(a.signal, b.signal)
  b.abort('stop')
  assert.equal(first.signal.aborted, true)
  assert.equal(first.signal.reason, 'stop')

  const c = new AbortController()
  const second = linkSignals(a.signal, c.signal)
  second.dispose()
  a.abort('late')
  assert.equal(second.signal.aborted, false)

  const third = linkSignals(a.signal, new AbortController().signal)
  assert.equal(third.signal, a.signal)
})
