import { checkIndex, type blockFrame } from './arrays.js';
import { eventLimit } from './events.js';

/** A claim with shared metadata and indexed access to its events. */
export interface EventBlock {
  readonly count: number;
  readonly type: string;
  readonly attempt: number;
  readonly scheduledAt: Date | null;
  readonly expiresAt: Date | null;
  readonly ackDueAt: Date;
  eventId(index: number): string;
  payload(index: number): Buffer;
  /** Keep one body without retaining the rest of its frame. */
  copyPayload(index: number): Buffer;
  receipt(index: number): string;
}

export const ordinals = Array.from({ length: 64 }, (_, i) => i.toString(16).padStart(2, '0'));

// A run only covers consecutive receipt positions starting at zero.
export function receiptSpan(ids: readonly string[], first: number, root: string) {
  let n = 1;
  while (n < 64 && first + n < ids.length) {
    const next = ids[first + n];
    if (typeof next !== 'string' || next.length !== 36 ||
        next.indexOf(root) !== 0 || !next.endsWith(ordinals[n])) break;
    n++;
  }
  return n;
}

// Mixed times expose one block per timestamp. Preserve the exact selection
// when a handler returns a subset, reorders blocks or combines claims.
function compactBlocks(ids: string[]) {
  const runs: string[] = [];
  for (let i = 0; i < ids.length;) {
    const id = ids[i];
    if (id[34] === '#' || id[14] !== '8') {
      runs.push(id);
      i++;
      continue;
    }
    if (!id.endsWith('00')) return ids;
    const root = id.slice(0, 34);
    const n = receiptSpan(ids, i, root);
    runs.push(n > 1 ? root + '#' + n : id);
    i += n;
  }
  return runs;
}

const claim = Symbol();

// Track positions 0..63 and complete frame sizes separately under the same
// receipt root, avoiding a second hash of the formatted wire token.
const frameMasks = Array.from({ length: 65 }, (_, n) => 1n << BigInt(64 + n));
const positionMasks = Array.from({ length: 65 }, (_, n) => 1n << BigInt(n));
const prefixMasks = positionMasks.map(bit => bit - 1n);

// A mixed claim can be split across pages. Detect overlap without allocating
// a token for every event in an intact prefix.
function remember(seen: Map<string, bigint>, key: string, mask: bigint) {
  const old = seen.get(key);
  if (old !== undefined) {
    if (old & mask) throw new Error('Repeated event block');
    mask |= old;
  }
  seen.set(key, mask);
}

type BlockBodies = Buffer[] | Buffer | ReturnType<typeof blockFrame>;

export function claimedBlock(
  ids: string, bodies: BlockBodies, type: string, attempt: number, at: Date | number | null,
  expires: Date | number | null, due: Date | number, token: string
) {
  return new ClaimedBlock(claim, ids, bodies, type, attempt, at, expires, due, token);
}

interface ScheduledClaim {
  ids: string;
  kind: string;
  ttl: number | false;
  due: number;
  root: string;
}

export function scheduledBlock(m: ScheduledClaim, body: Buffer, position: number, rank: number, at: number) {
  return new ClaimedBlock(claim, m.ids, body, m.kind, 1, at, m.ttl ? at + m.ttl : null, m.due, m.root, position, rank);
}

export class ClaimedBlock implements EventBlock {
  readonly #bodies: (Buffer | number)[] | Buffer;
  readonly #frame?: ReturnType<typeof blockFrame>;
  readonly #token: string;
  readonly #count: number;
  readonly #rank: number;
  readonly #ids: string;
  readonly #position: number;
  #at: Date | number | null;
  #expires: Date | number | null;
  #due: Date | number;

  constructor(
    proof: symbol,
    ids: string,
    bodies: BlockBodies,
    readonly type: string,
    readonly attempt: number,
    at: Date | number | null,
    expires: Date | number | null,
    due: Date | number,
    token: string,
    position = 0,
    rank = -1
  ) {
    if (proof !== claim) throw new TypeError('Expected a claimed block');
    this.#ids = ids;
    this.#position = position;
    this.#at = at;
    this.#expires = expires;
    this.#due = due;
    this.#token = token;
    this.#rank = rank;
    if (Array.isArray(bodies) || Buffer.isBuffer(bodies)) {
      this.#bodies = bodies;
      this.#count = Array.isArray(bodies) ? bodies.length : 1;
    } else {
      this.#frame = bodies;
      this.#count = bodies.slots.length;
      this.#bodies = bodies.slots;
    }
  }

  get count() { return this.#count; }
  get scheduledAt() { return typeof this.#at === 'number' ? this.#at = new Date(this.#at) : this.#at; }
  get expiresAt() { return typeof this.#expires === 'number' ? this.#expires = new Date(this.#expires) : this.#expires; }
  get ackDueAt() { return typeof this.#due === 'number' ? this.#due = new Date(this.#due) : this.#due; }

  eventId(index: number) {
    checkIndex(index, this.#count);
    const start = (this.#position + index) * 36;
    return this.#ids.slice(start, start + 36);
  }

  payload(index: number) {
    checkIndex(index, this.#count);
    const bodies = this.#bodies;
    if (!Array.isArray(bodies)) return bodies;
    const body = bodies[index];
    if (typeof body !== 'number') return body;
    return this.#view(body, index);
  }

  #view(body: number, index: number) {
    const frame = this.#frame!;
    // After a full scan prefer the tight eager decoder for the next 16 frames.
    if (++frame.read === this.#count) frame.hint.eager = 16;
    const data = frame.data;
    const stride = data.length + 1;
    const start = Math.floor(body / stride);
    return frame.slots[index] = data.subarray(start, body - start * stride);
  }

  copyPayload(index: number) {
    return Buffer.from(this.payload(index));
  }

  receipt(index: number) {
    checkIndex(index, this.#count);
    if (this.#rank >= 0) return this.#token + ordinals[this.#rank];
    return this.#count === 1 ? this.#token : this.#token + ordinals[index];
  }

  static receipts(blocks: readonly EventBlock[], seen?: Map<string, bigint>) {
    if (!Array.isArray(blocks)) throw new TypeError('Expected claimed blocks');
    eventLimit(blocks.length);
    const tokens: string[] = [];
    let runs: Map<string, number> | undefined;
    let total = 0, mixed = false;
    for (let i = 0; i < blocks.length;) {
      const block = blocks[i++];
      if (!(block instanceof ClaimedBlock)) throw new TypeError('Expected a claimed block');
      const root = block.#token, rank = block.#rank;
      // A page can contain several intact mixed frames. Validate every ordinal
      // before using a range. Arbitrary subsets keep their individual receipts.
      if (rank === 0 && root[14] === '8' && (seen || !tokens.length)) {
        let n = 1;
        while (i + n <= blocks.length && n < 64) {
          const next = blocks[i + n - 1];
          if (!(next instanceof ClaimedBlock) || next.#rank !== n || next.#token !== root) break;
          n++;
        }
        // A longer repeat must preserve the position of its new suffix.
        const previous = runs?.get(root);
        if (!previous || n <= previous) {
          if (seen || n === blocks.length) {
            if (seen) remember(seen, root, prefixMasks[n]);
            tokens.push(n === 1 ? root + '00' : root + '#' + n);
          } else if (!previous) (runs ??= new Map()).set(root, n);
          total += n;
          i += n - 1;
          continue;
        }
      }
      // Ordinary ACKs deduplicate individual receipts before compaction.
      // Expand deferred runs only if the selection is irregular.
      if (runs) {
        for (const [key, n] of runs) {
          for (let j = 0; j < n; j++) tokens.push(key + ordinals[j]);
        }
        runs = undefined;
        mixed = true;
      }
      const count = block.#count;
      const token = rank >= 0 ? root + ordinals[rank] : count === 1 ? root : root + '#' + count;
      if (seen) {
        if (rank >= 0) remember(seen, root, positionMasks[rank]);
        else remember(seen, root, frameMasks[count]);
      }
      if (count === 1 && token[14] === '8') mixed = true;
      total += count;
      tokens.push(token);
    }
    eventLimit(total);
    if (runs) {
      for (const [key, n] of runs) tokens.push(n === 1 ? key + '00' : key + '#' + n);
      return tokens;
    }
    if (seen || tokens.length === 1) return tokens;
    const ids = [...new Set(tokens)];
    return mixed ? compactBlocks(ids) : ids;
  }
}
