import { test } from 'node:test'
import assert from 'node:assert/strict'
import { minify } from '../scripts/minify-lua.mjs'

const same = (lua, short) => assert.equal(minify(lua), short)

test('shortening drops comments and spaces but keeps strings and separators', () => {
  same("local a = 'x  --y' -- note\n--[[ long\n]]\nreturn a .. \"b\\\"c\"", "local a='x  --y'return a..\"b\\\"c\"")
  same('return 1 .. 2, a - -b, {[ [[k]] ]=1}, not x', 'return 1 ..2,a- -b,{[ [[k]]]=1},not x')
  same("f('a')\nf({ b = 1, })\n;(g or h)()", "f'a'f{b=1};(g or h)()")
  same('local n = 1000000 return n, 0x10, 1e3', 'local a=1e6\nreturn a,16,1e3')
})

test('shortening renames locals without capturing globals, fields or outer names', () => {
  same('local first = a\nlocal function second(third) return first.first, third, b end', 'local a=a\nlocal function c(c)return a.first,c,b end')
  same('local x = 1 do local x = x + 1 use(x) end return x', 'local a=1\ndo\nlocal a=a+1\nuse(a)end\nreturn a')
  same('for i, v in ipairs(t) do v.i = i end', 'for a,b in ipairs(t)do\nb.i=a end')
  same('repeat local done = f() until done', 'repeat\nlocal a=f()until a')
})

test('shortening joins neighboring locals only if no value uses them', () => {
  same('local a = 1 local b = 2 local c = b', 'local a,a=1,2\nlocal a=a')
  same('local a local b local c = f() local d = g()', 'local a,a\nlocal a,a=f(),g()')
})
