export function fixtureId(raw, offset) {
  const hex = raw.toString('hex', offset, offset + 16)
  return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join('-')
}

// Keep only page strings and integer offsets alive on the subscriber. With
// hundreds of thousands of inputs, retaining every publication object and
// Buffer view makes collection pauses dominate the measured delivery time.
const PAGE = 1024

function hash(id) {
  // The prefix alone isn't random on multi-shard fixtures.
  let h = 0
  for (let i = 19; i < 36; i++) h = Math.imul(h ^ id.charCodeAt(i), 16777619)
  return h
}

export class DeliveryIndex {
  constructor(raw, stride) {
    this.raw = raw
    this.stride = stride
    const count = raw.length / stride
    if (!Number.isSafeInteger(count) || count < 1) throw Error('Invalid fixture size')
    this.pages = []
    this.table = new Uint32Array(2 ** Math.ceil(Math.log2(2 * count)))
    const mask = this.table.length - 1
    for (let start = 0; start < count; start += PAGE) {
      const page = []
      const end = Math.min(start + PAGE, count)
      for (let i = start; i < end; i++) {
        const id = fixtureId(raw, i * stride)
        let slot = hash(id) & mask
        while (this.table[slot]) {
          const prior = this.table[slot] - 1
          if ((prior < start ? this.id(prior) : page[prior - start]) === id)
            throw Error('Duplicate fixture ID')
          slot = (slot + 1) & mask
        }
        this.table[slot] = i + 1
        page.push(id)
      }
      this.pages.push(page.join(''))
    }
  }

  id(i) {
    const offset = (i % PAGE) * 36
    return this.pages[Math.floor(i / PAGE)].slice(offset, offset + 36)
  }

  get(id) {
    if (typeof id !== 'string' || id.length !== 36) return -1
    const mask = this.table.length - 1
    let slot = hash(id) & mask
    while (this.table[slot]) {
      const i = this.table[slot] - 1
      if (this.pages[Math.floor(i / PAGE)].startsWith(id, (i % PAGE) * 36)) return i
      slot = (slot + 1) & mask
    }
    return -1
  }

  matches(i, body) {
    const start = i * this.stride
    return body.compare(this.raw, start + 16, start + this.stride) === 0
  }
}
