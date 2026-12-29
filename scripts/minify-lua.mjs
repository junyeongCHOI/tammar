// Shortens Lua 5.1 without changing what it compiles to: no comments or spaces, short names for
// locals, and one statement for neighboring locals. A test compares the compiled code.
const KEYWORDS = new Set(('and break do else elseif end false for function if in local nil not or repeat return ' +
  'then true until while').split(' '))
const TOKEN = /\s+|--\[(=*)\[[^]*?\]\1\]|--[^\n]*|([A-Za-z_]\w*)|(0x[\da-fA-F]+|(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?)|('(?:\\[^]|[^'\\])*'|"(?:\\[^]|[^"\\])*"|\[(=*)\[[^]*?\]\5\])|\.\.\.|\.\.|[=~<>]=|[-+*\/%^#<>=(){}[\];:,.]/y
const FIRST = 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_', REST = FIRST + '0123456789'
const BINARY = new Set(['+', '-', '*', '/', '^', '%', '..', '<', '<=', '>', '>=', '==', '~=', 'and', 'or'])

function* shortNames() {
  yield* FIRST
  for (const a of FIRST) for (const b of REST) if (!KEYWORDS.has(a + b)) yield a + b
}

function tokenize(text) {
  const tokens = []
  TOKEN.lastIndex = 0
  while (TOKEN.lastIndex < text.length) {
    const at = TOKEN.lastIndex, m = TOKEN.exec(text)
    if (!m) throw new Error('Unexpected character in Lua: ' + text.slice(at, at + 40))
    if (/^(\s|--)/.test(m[0])) continue
    const type = m[2] ? KEYWORDS.has(m[2]) ? 'keyword' : 'name' : m[3] ? 'number' : m[4] ? 'string' : 'symbol'
    tokens.push({ type, text: type === 'number' ? shortNumber(m[0]) : m[0] })
  }
  return tokens
}

function shortNumber(text) {
  const value = Number(text), forms = [text, String(value), value.toExponential().replace('e+', 'e')]
  return forms.filter(f => Number(f) === value).sort((a, b) => a.length - b.length)[0]
}

export function minify(text) {
  const tokens = tokenize(text), locals = [], active = [], statements = new Map(), dropped = new Set(), starts = new Set()
  let i = 0
  const is = value => tokens[i]?.text === value && tokens[i].type !== 'string'
  const accept = value => is(value) && ++i
  const expect = value => { if (!accept(value)) throw new Error(`Expected ${value} but got ${tokens[i]?.text} in Lua`) }

  const declare = at => {
    const local = { name: tokens[at].text, tokens: [at], rivals: new Set(), taken: new Set() }
    locals.push(local)
    active.push(local)
    return local
  }
  // Every local that is visible here and declared later must get another name.
  const refer = at => {
    let k = active.length - 1
    while (k >= 0 && active[k].name !== tokens[at].text) k--
    const local = active[k]
    for (let j = k + 1; j < active.length; j++) {
      if (local) { local.rivals.add(active[j]); active[j].rivals.add(local) } else active[j].taken.add(tokens[at].text)
    }
    local?.tokens.push(at)
  }
  const scope = run => { const depth = active.length; run(); active.length = depth }
  const nameList = () => { const at = []; do { at.push(i++) } while (accept(',')); return at }
  const list = () => { do expression(); while (accept(',')) }

  function block() {
    let last
    while (i < tokens.length && !['end', 'else', 'elseif', 'until'].some(is)) {
      const at = i
      starts.add(at)
      if (is('local') && tokens[i + 1].text !== 'function') last = localStatement(last)
      else { last = undefined; statement() }
      if (is(';')) {
        // A parenthesis after a statement would continue it.
        if (tokens[i + 1]?.text !== '(') dropped.add(i)
        i++
      }
    }
  }
  // Join a statement to the one before it unless it uses its names.
  function localStatement(last) {
    const at = i++, names = nameList()
    const from = accept('=') ? i : undefined
    let count = 0
    const before = locals.length, used = last && last.bindings.map(b => b.tokens.length)
    if (from) do { expression(); count++ } while (accept(','))
    const free = last && last.bindings.every((b, k) => b.tokens.length === used[k])
    const bindings = names.map(declare)
    const values = from ? [[from, i]] : []
    if (free && (last.count === last.names.length && from || !last.count && !from)) {
      last.names.push(...names)
      last.values.push(...values)
      last.bindings.push(...bindings)
      last.count += count
      last.end = i
      return last
    }
    const node = { names, values, bindings, count, end: i }
    statements.set(at, node)
    return node
  }
  function statement() {
    if (accept('if')) {
      expression(); expect('then'); scope(block)
      while (accept('elseif')) { expression(); expect('then'); scope(block) }
      if (accept('else')) scope(block)
      expect('end')
    } else if (accept('while')) { expression(); expect('do'); scope(block); expect('end')
    } else if (accept('do')) { scope(block); expect('end')
    } else if (accept('for')) {
      const names = nameList()
      if (!accept('=')) expect('in')
      list(); expect('do')
      scope(() => { names.forEach(declare); scope(block) })
      expect('end')
    } else if (accept('repeat')) scope(() => { block(); expect('until'); expression() })
    else if (accept('function')) {
      refer(i++)
      while (accept('.')) i++
      if (is(':')) throw new Error('Methods are not supported')
      body()
    } else if (accept('local')) { i++; declare(i++); body()
    } else if (accept('return')) { if (i < tokens.length && !['end', 'else', 'elseif', 'until', ';'].some(is)) list()
    } else if (!accept('break')) {
      primary()
      if (is('=') || is(',')) { while (accept(',')) primary(); expect('='); list() }
    }
  }
  function body() {
    expect('(')
    scope(() => {
      if (!is(')')) do { if (!accept('...')) declare(i++) } while (accept(','))
      expect(')'); scope(block); expect('end')
    })
  }
  function table() {
    expect('{')
    while (!is('}')) {
      if (accept('[')) { expression(); expect(']'); expect('=') }
      else if (tokens[i].type === 'name' && tokens[i + 1].text === '=') i += 2
      expression()
      if (!accept(',') && !accept(';')) break
      if (is('}')) dropped.add(i - 1)
    }
    expect('}')
  }
  function primary() {
    if (accept('(')) { expression(); expect(')') } else if (tokens[i].type === 'name') refer(i++)
    else throw new Error('Unexpected ' + tokens[i].text + ' in Lua')
    for (;;) {
      if (accept('.')) i++
      else if (accept('[')) { expression(); expect(']') }
      else if (accept(':')) i++
      else if (tokens[i]?.type === 'string') i++
      else if (is('{')) table()
      else if (is('(')) {
        const open = i++
        // One string or table needs no parentheses.
        const alone = tokens[i].type === 'string' && tokens[i + 1].text === ')'
        const from = i
        if (!is(')')) list()
        if (alone || tokens[from].text === '{' && closes(from) === i) dropped.add(open).add(i)
        expect(')')
      } else return
    }
  }
  // The index after the bracket that closes the one at from.
  function closes(from) {
    let depth = 0
    for (let k = from; ; k++) {
      if (tokens[k].type === 'string') continue
      if (tokens[k].text === '{') depth++
      else if (tokens[k].text === '}' && --depth === 0) return k + 1
    }
  }
  function expression() {
    while (['not', '-', '#'].some(is)) i++
    if (['number', 'string'].includes(tokens[i].type) || ['nil', 'true', 'false', '...'].some(is)) i++
    else if (is('{')) table()
    else if (accept('function')) body()
    else primary()
    if (tokens[i]?.type !== 'string' && BINARY.has(tokens[i]?.text)) { i++; expression() }
  }
  block()
  if (i !== tokens.length) throw new Error('Unexpected ' + tokens[i].text + ' in Lua')

  // The most used locals choose first.
  const names = [...shortNames()]
  for (const local of locals.sort((a, b) => b.tokens.length - a.tokens.length)) {
    const taken = new Set(local.taken)
    for (const rival of local.rivals) if (rival.short) taken.add(rival.short)
    local.short = names.find(n => !taken.has(n))
    for (const at of local.tokens) tokens[at].text = local.short
  }

  let out = '', previous
  const put = (token, separator) => {
    const a = previous?.text.at(-1), b = token.text[0]
    const joins = previous && (/\w/.test(a) && /\w/.test(b) && previous.type !== 'string' && token.type !== 'string' ||
      previous.type === 'number' && b === '.' || a === '-' && b === '-' || a === '.' && b === '.' || a === '[' && b === '[')
    out += (joins ? separator : '') + token.text
    previous = token
  }
  const symbol = text => ({ type: 'symbol', text })
  const print = (from, to) => {
    for (let k = from; k < to; k++) {
      const node = statements.get(k)
      if (!node) { if (!dropped.has(k)) put(tokens[k], starts.has(k) ? '\n' : ' '); continue }
      put(tokens[k], '\n')
      node.names.forEach((n, j) => { if (j) put(symbol(','), ''); put(tokens[n], ' ') })
      node.values.forEach(([a, b], j) => { put(symbol(j ? ',' : '='), ''); print(a, b) })
      k = node.end - 1
    }
  }
  print(0, tokens.length)
  return out
}
