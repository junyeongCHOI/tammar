import { randomUUID } from 'node:crypto';
import type { PayloadCodec } from './codec.js';
import { cacheFrame, checkIndex, leaseIds, SCATTERED_ID_LIMIT, indexFrame, selectBodies, copyRange } from './arrays.js';
import { ordinals } from './event-block.js';
import { eventLimit } from './events.js';
import { MAX_FANOUT } from './fanout.js';
import { scheduleWord } from './schedule.js';

/** One claimed range shared by all configured groups, in delivery order. */
export interface FanoutBlock {
  readonly count: number;
  readonly type: string;
  readonly attempt: number;
  readonly ackDueAt: Date;
  eventId(index: number): string;
  payload(index: number): Buffer;
  copyPayload(index: number): Buffer;
  scheduledAtMs(index: number): number | null;
  expiresAtMs(index: number): number | null;
  scheduledAt(index: number): Date | null;
  expiresAt(index: number): Date | null;
  receipt(groupIndex: number, index: number): string;
}

/** One lane and delivery mode from a ready-shard poll. */
export interface FanoutPage {
  readonly lane: bigint;
  readonly scheduled: boolean;
  readonly blocks: readonly FanoutBlock[];
  readonly fallback: boolean;
}

interface Claim {
  roots: string;
  first: number;
  count: number;
  kind: string;
  due: number;
  at: number | false;
  ex: number | false;
  ttl?: number | false;
  times?: number[];
  map?: number[];
  separate?: boolean;
}

// Only partial claims use these bytes. selectBodies copies each leased range.
const PARTIAL_LIMIT = 1 << 20;

type CachedFrame = NonNullable<ReturnType<typeof cacheFrame>>;

export class PartialFrames {
  // Checksums index compressed bytes. A frame reference indexes its original ID vector.
  private readonly entries = new Map<number | string, CachedFrame>();
  private held = 0;
  private window?: string;
  private active = false;
  private saturated = false;
  private ticks = 0;
  private timer?: NodeJS.Timeout;

  // Interleaved due times can rotate through many frames before any one finishes.
  scheduledWindow() {
    if (!this.saturated && this.entries.size < 160) return this.window ??= randomUUID();
  }

  // In-flight reads pin only the advertised frames until their replies arrive.
  frames(lane: string, scheduled: boolean, ordinary = false) {
    const scope = lane + (scheduled ? '|1|' : '|0|');
    const snapshot = new Map<string, CachedFrame>();
    for (const [key, entry] of this.entries)
      if (typeof key === 'string' && key.startsWith(scope) && (key[scope.length] === 'r') === ordinary) {
        snapshot.set(key, entry);
        if (snapshot.size === 16) break;
      }
    return snapshot;
  }

  clear() {
    clearTimeout(this.timer);
    this.timer = undefined;
    this.entries.clear();
    this.window = undefined;
    this.active = this.saturated = false;
    this.ticks = this.held = 0;
  }

  peek(key: string) {
    const entry = this.entries.get(key);
    if (entry && this.entries.size > 16) this.active = true;
    return entry;
  }

  private expire() {
    if (!this.active || this.saturated || ++this.ticks >= 8) return this.clear();
    this.active = false;
    this.timer?.refresh();
  }

  take(key: number | string) {
    const entry = this.entries.get(key);
    if (entry) {
      this.entries.delete(key);
      this.held -= entry.wire.buffer.byteLength + entry.plain.length;
    }
    return entry;
  }

  keep(key: number | string, wire: Buffer, data: Buffer, schedule?: Buffer | null) {
    const scheduled = typeof key === 'string' && key.includes('|1|r');
    const mixed = scheduled && schedule;
    const bytes = mixed ? 3 * PARTIAL_LIMIT : PARTIAL_LIMIT;
    if (this.entries.has(key)) return;
    const max = mixed ? 160 : typeof key === 'string' ? 16 : 8;
    const entry = this.entries.size < max && cacheFrame(wire, data, bytes - this.held, schedule);
    if (scheduled && (!entry || data.length > 65536)) this.saturated = true;
    if (!entry) return;
    this.entries.set(key, entry);
    this.held += entry.wire.buffer.byteLength + entry.plain.length;
    this.timer ??= setTimeout(() => this.expire(), 250).unref();
    return entry.plain;
  }

  decode(codec: PayloadCodec, wire: Buffer, last: boolean) {
    if (wire[9] !== 1 || wire.length < 18) return codec.decodeFrame(wire);
    // The checksum selects a candidate. Require byte-for-byte equality.
    const key = wire.readUInt32BE(wire.length - 4);
    const item = this.entries.get(key);
    if (item && item.wire.equals(wire)) {
      if (last) this.take(key);
      return item.plain;
    }
    const data = codec.decodeFrame(wire);
    // Keep admitted frames until the last lease or timeout to avoid round-robin churn.
    if (last || item || data.length < 4096) return data;
    return this.keep(key, wire, data) ?? data;
  }
}

const proof = Symbol();

function source(map: number[] | undefined, schedule: Buffer | null, rank: number) {
  if (schedule) return schedule[rank * 3 + 2] & 63;
  return map ? map[rank] - 1 : rank;
}

function slotMask(count: number) {
  return count <= 0 ? 0 : count >= 32 ? -1 : -1 >>> (32 - count);
}

// With n entries, covering the first n bits also proves uniqueness.
function scheduleOrder(data: Buffer, n: number, words: boolean) {
  const order = new Array<number>(n);
  let low = 0, high = 0;
  for (let i = 0; i < n; i++) {
    const word = words ? scheduleWord(data, i) : data[3 * i + 2];
    const slot = word & 63;
    order[i] = words ? word : slot;
    if (slot < 32) low |= 1 << slot;
    else high |= 1 << slot;
  }
  if (low !== slotMask(n) || high !== slotMask(n - 32))
    throw new Error('Invalid fanout order');
  return order;
}

// Validate the whole permutation even when the lease spans only one slot.
export function packetSlots(n: number, start: number, count: number, map?: number[], schedule: Buffer | null = null) {
  if (schedule && start === 0 && count === n) return scheduleOrder(schedule, n, false);
  const slots = count ? new Array<number>(count) : undefined;
  if (!map && !schedule) {
    for (let i = 0; i < count; i++) slots![i] = start + i;
    return slots;
  }
  let low = 0, high = 0;
  for (let i = 0; i < n; i++) {
    const slot = source(map, schedule, i);
    const bit = 1 << slot;
    if (!Number.isInteger(slot) || slot < 0 || slot >= n || ((slot < 32 ? low : high) & bit))
      throw new Error('Invalid fanout order');
    if (slot < 32) low |= bit;
    else high |= bit;
    if (i >= start && i < start + count) slots![i - start] = slot;
  }
  return slots;
}

interface ReceiptPage {
  seen?: Map<number | string, string>;
  tag?: number;
  shards: number;
  owner: number;
  total: number;
}

class JointBlock implements FanoutBlock {
  readonly #claim: Claim;
  readonly #ranked: boolean;
  readonly #rankedIds: boolean;
  #prefixes?: string[];
  readonly #bodies: (Buffer | undefined)[];
  readonly #frame?: ReturnType<typeof indexFrame>;
  readonly #ids: string;
  readonly #schedule?: number[];
  readonly attempt = 1;
  readonly ackDueAt: Date;

  constructor(key: symbol, m: Claim, bodies: Buffer[] | Buffer, ids: string, schedule: Buffer | null, ranked: boolean, limits?: PayloadCodec) {
    if (key !== proof) throw new TypeError('Expected a claimed fanout block');
    this.#claim = m;
    if (Buffer.isBuffer(bodies)) {
      this.#frame = indexFrame(bodies, m.count);
      if (limits) {
        const { offsets } = this.#frame;
        for (let i = 0; i < m.count; i++) limits.checkLength(offsets[i + 1] - offsets[i] - 4);
      }
      this.#bodies = new Array<Buffer | undefined>(m.count).fill(undefined);
    } else {
      if (bodies.length !== m.count) throw new Error('Invalid fanout frame');
      if (limits) for (const body of bodies) limits.checkLength(body.length);
      this.#bodies = bodies;
    }
    this.#ids = ids;
    // Keep only the leased words so a small schedule cannot pin a whole socket read.
    if (schedule && !ranked) this.#schedule = scheduleOrder(schedule, m.count, true);
    else if (schedule) {
      this.#schedule = new Array<number>(m.count);
      for (let i = 0; i < m.count; i++) this.#schedule[i] = scheduleWord(schedule, m.first - 1 + i);
    }
    this.#ranked = ranked;
    this.#rankedIds = ranked && ids.length === m.count * 36;
    this.ackDueAt = new Date(m.due);
  }

  get count() { return this.#claim.count; }
  get type() { return this.#claim.kind; }

  private position(index: number) {
    const m = this.#claim;
    if (this.#schedule) return this.#schedule[index] & 63;
    return source(m.map, null, m.first - 1 + index);
  }

  eventId(index: number) {
    checkIndex(index, this.count);
    const start = 36 * (this.#rankedIds ? index : this.position(index));
    return this.#ids.slice(start, start + 36);
  }

  payload(index: number) {
    checkIndex(index, this.count);
    const slot = this.#ranked ? index : this.position(index);
    const body = this.#bodies[slot];
    if (body) return body;
    const { data, offsets } = this.#frame!;
    return this.#bodies[slot] = data.subarray(offsets[slot] + 4, offsets[slot + 1]);
  }

  copyPayload(index: number) {
    return Buffer.from(this.payload(index));
  }

  private time(index: number) {
    const m = this.#claim;
    if (this.#schedule) return (m.at as number) + (this.#schedule[index] >>> 6);
    return m.times ? m.times[this.position(index)] : m.at;
  }

  scheduledAtMs(index: number) {
    checkIndex(index, this.count);
    const at = this.time(index);
    return at === false ? null : at;
  }

  expiresAtMs(index: number) {
    checkIndex(index, this.count);
    const m = this.#claim;
    if (m.ttl && m.at !== false) return (this.time(index) as number) + m.ttl;
    return m.ex === false ? null : m.ex;
  }

  scheduledAt(index: number) {
    const at = this.scheduledAtMs(index);
    return at === null ? null : new Date(at);
  }

  expiresAt(index: number) {
    const at = this.expiresAtMs(index);
    return at === null ? null : new Date(at);
  }

  receipt(groupIndex: number, index: number) {
    const roots = this.#claim.roots;
    checkIndex(groupIndex, roots.length / 34);
    checkIndex(index, this.count);
    const parts = this.#prefixes ??= [];
    return (parts[groupIndex] ??= roots.slice(groupIndex * 34, groupIndex * 34 + 34)) + ordinals[index];
  }

  static receipts(blocks: readonly FanoutBlock[], width: number, page?: ReceiptPage) {
    if (!Array.isArray(blocks)) throw new TypeError('Expected claimed fanout blocks');
    eventLimit(blocks.length);
    const unique = page?.seen ?? (blocks.length > 1 ? new Map<number | string, string>() : undefined);
    const tokens: string[] = [];
    let total = 0;
    for (const block of blocks) {
      if (!(block instanceof JointBlock) || block.#claim.roots.length !== width * 34)
        throw new TypeError('Expected a claimed fanout block for this group count');
      const { count, roots } = block.#claim;
      total += count;
      const token = roots + count;
      if (unique) {
        // Skip the shard byte. A prefix collision falls back to the full receipt and count.
        const key = (roots.charCodeAt(2) << 21) | (roots.charCodeAt(3) << 14) |
          (roots.charCodeAt(4) << 7) | roots.charCodeAt(5);
        const first = unique.get(key);
        if (first === token || (first !== undefined && unique.has(token))) {
          if (page?.seen) throw new Error('Repeated fanout block');
          continue;
        }
        unique.set(first === undefined ? key : token, token);
      }
      if (page) {
        const tag = (roots.charCodeAt(0) << 16) | roots.charCodeAt(1);
        if (tag !== page.tag) {
          const owner = Number.parseInt(roots.slice(0, 2), 16) % page.shards;
          if (page.owner !== -1 && page.owner !== owner) throw new Error('Expected pages from one shard');
          page.tag = tag;
          page.owner = owner;
        }
        page.total += count;
      }
      tokens.push(token);
    }
    eventLimit(total);
    return tokens;
  }
}

export const fanoutReceipts = JointBlock.receipts;

export function fanoutBlock(m: Claim, input: Buffer[] | Buffer, ids: string | Buffer, schedule: Buffer | null, limits?: PayloadCodec): FanoutBlock {
  const n = ids.length / (typeof ids === 'string' ? 36 : 16), width = m.roots.length / 34;
  if (!Number.isInteger(n) || n < 1 || n > 64 || !Number.isInteger(width) || width < 2 || width > MAX_FANOUT ||
      !Number.isInteger(m.first) || !Number.isInteger(m.count) || m.first < 1 || m.count < 1 ||
      m.first + m.count - 1 > n ||
      (schedule && (schedule.length !== 3 * n || m.at === false || m.times || m.map)) ||
      (m.times && m.times.length !== n) || (m.map && m.map.length !== n))
    throw new Error('Invalid fanout frame');

  // Partial leases must not pin an entire decoded frame.
  const partial = m.count < n;
  const ranked = partial || !!m.separate;
  const slots = ranked || m.map
    ? packetSlots(n, m.first - 1, ranked ? m.count : 0, m.map, schedule) : undefined;
  let bodies = input;
  if (slots && !m.separate) {
    if (Buffer.isBuffer(input)) bodies = selectBodies(input, n, slots);
    else {
      if (input.length !== n) throw new Error('Invalid fanout frame');
      bodies = slots.map(i => copyRange(input[i], 0, input[i].length));
    }
  }
  const projection = !m.separate && (schedule || m.map) && m.count > SCATTERED_ID_LIMIT ? undefined : slots;
  return new JointBlock(proof, m, bodies, leaseIds(ids, projection), schedule, ranked, limits);
}
