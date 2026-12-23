import { FramePool, type FrameBudget } from './frame-pool.js';
import type { PayloadCodec } from './codec.js';
import { Admission, QueueCapacityError } from './admission.js';
import { laneParam, type LaneId } from './lane.js';
import { millis } from './types.js';
import { bodyFrames, byteaArray, FRAME_LIMIT, splitLargeFrame, unpackBodies, writeArrayHeader } from './arrays.js';
import { routeId } from './shard-data.js';

export interface AutoBatchOptions {
  /** Adapt single-event batching to demand. Defaults to true unless maxItems is specified. */
  readonly adaptive?: boolean;
  /** Per-shard limit. For single-event calls, packing above 64 requires adaptive: true. */
  readonly maxItems?: number;
  /** Timer from the first event, not reset by later events. */
  readonly maxWaitMs?: number;
  /** Body array bytes per request (before compression for events). A larger single event is sent alone. */
  readonly maxBytes?: number;
  /** Explicit limits also cap the total queued and in-flight messages across publication APIs. */
  readonly maxPending?: number;
  readonly maxPendingBytes?: number;
}

type Kind = 's1' | 'event' | 'keyed' | 'text' | 'scheduled';
/** One type of a mixed batch. Its frames are immediate up to one index and scheduled up to the next. */
export interface Section {
  type: string;
  first: number;
  immediate: number;
  end: number;
}
export interface Batch {
  kind: Kind;
  lane: LaneId;
  ttl: number | null;
  ids: string[];
  types?: string[];
  commonType?: string;
  requiredGroups?: string[];
  requiredByType?: Map<string, Set<string>>;
  packedIds?: Buffer;
  dates?: (Date | null)[];
  timestamps?: number[];
  bodies: Buffer;
  frames?: Buffer[];
  /** Reserved only for an explicit batch sent to one shard. */
  envelopes?: Buffer;
  immediateFrames?: number;
  /** Set when a packed batch holds several types. */
  sections?: Section[];
  /** Returned by identity only when the packed command declined without writing. */
  splitOnRetry?: boolean[];
  /** Lifetimes and requirements of single events that only share a command. */
  each?: Pick<Batch, 'ttl' | 'requiredGroups'>[];
  /** Some events have a fair key. Those keep records of their own. */
  keyed?: boolean;
  /** The new events, found by a read-only check of a partial replay. */
  fresh?: boolean[];
}
const MAX_ITEMS = 1000;
// A divided batch can hold an error for a caller and results for its neighbors.
type Outcome = boolean | Error;
interface BatchResult { mask: Outcome[]; offset: number }

// Each caller receives its own bit. Share selectors across windows and shards.
const selectResult = Array.from({ length: MAX_ITEMS }, (_, i) =>
  ({ mask, offset }: BatchResult) => {
    const outcome = mask[offset + i];
    if (typeof outcome !== 'boolean') throw outcome;
    return outcome;
  });

const conflicting = (error: unknown) =>
  error instanceof Error && /^(ERR )?conflicting (event|message) ID$/.test(error.message);
// Nothing was written, and another event of the command may be at fault.
const refused = (error: unknown) => conflicting(error) || (error instanceof Error &&
  /^ERR (duplicate ID in batch|no subscriber for event type|required consumer group missing or not subscribed)$/.test(error.message));

// Copy selected rows into frames of their own. Immediate rows stay ahead of scheduled ones.
export function selectRows(b: Batch, indexes: number[], bodies = (b.frames ?? [b.bodies]).flatMap(data => unpackBodies(data))): Batch {
  const pick = <T>(values: T[]) => indexes.map(i => values[i]);
  const rows = pick(bodies);
  const due = b.immediateFrames ? indexes.findIndex(i => b.timestamps![i] !== undefined) : 0;
  const frames = b.kind !== 'event' ? [byteaArray(rows)] : bodyFrames(due > 0 ? rows.slice(0, due) : rows);
  const immediateFrames = due > 0 ? frames.length : undefined;
  if (due > 0) frames.push(...bodyFrames(rows.slice(due)));
  return { kind: b.kind, keyed: b.keyed, lane: b.lane, ttl: b.ttl, commonType: b.commonType, requiredGroups: b.requiredGroups,
    requiredByType: b.requiredByType, ids: pick(b.ids), types: b.types && pick(b.types), dates: b.dates && pick(b.dates),
    timestamps: b.timestamps && due >= 0 ? pick(b.timestamps) : undefined,
    bodies: frames[0], frames: frames.length > 1 ? frames : undefined, immediateFrames };
}

interface Bucket extends Batch, FrameBudget {
  key?: string;
  guardKey?: string;
  shard: number;
  tuning: number;
  timeBucket: number | undefined;
  cacheIndex: number;
  size: number;
  bytes: number;
  inputBytes: number;
  hints: number;
  unique?: Uint16Array | Set<string>;
  deadline: number;
  limit: number;
  cuts?: number[];
  tail?: number;
  result: PromiseWithResolvers<BatchResult>;
}

// Index UUID positions instead of retaining a hash set per route. Compare full IDs
// on every collision, switching to a Set if an ID pattern clusters heavily.
function duplicate(b: Bucket, id: string, spare: Uint16Array[]): boolean {
  const n = b.ids.length;
  // Short windows need only a bit mask. A match always checks the full UUID.
  if (n < 16) {
    const bit = 1 << hash(id);
    const match = b.hints & bit;
    b.hints |= bit;
    return !!match && b.ids.includes(id);
  }
  if (b.unique instanceof Set) return b.unique.add(id).size === n;
  let first = n;
  // Keep the index at most half full. Most interleaved shards stay below 256 IDs.
  if (!b.unique || n === 256) {
    b.unique = n < 256 ? spare.pop() ?? new Uint16Array(512) : new Uint16Array(2048);
    first = 0;
  }
  const table = b.unique;
  const mask = table.length - 1;
  for (let i = first; i <= n; i++) {
    const key = i === n ? id : b.ids[i];
    let slot = hash(key) & mask;
    for (let j = 0; table[slot]; j++) {
      if (b.ids[table[slot] - 1] === key) return true;
      if (j === 11) {
        b.unique = new Set(b.ids);
        return b.unique.add(id).size === n;
      }
      slot = (slot + 1) & mask;
    }
    table[slot] = i + 1;
  }
  return false;
}

function hash(key: string) {
  return key.charCodeAt(33) * 61 + key.charCodeAt(35) * 23 + key.charCodeAt(12) * 109 + key.charCodeAt(31);
}

// Probe the larger bucket's existing UUID index without inserting into it.
function overlap(a: Bucket, b: Bucket): boolean {
  if (a.ids.length < b.ids.length) return overlap(b, a);
  const table = a.unique;
  if (!table) {
    if (!(a.hints & b.hints)) return false;
    for (const id of b.ids) if ((a.hints & (1 << hash(id))) && a.ids.includes(id)) return true;
    return false;
  }
  if (table instanceof Set) return b.ids.some(id => table.has(id));
  const mask = table.length - 1;
  for (const id of b.ids) {
    let slot = hash(id) & mask;
    while (table[slot]) {
      if (a.ids[table[slot] - 1] === id) return true;
      slot = (slot + 1) & mask;
    }
  }
  return false;
}

const HEADER = 20;
const MAX_ARRAY = 0x3fffffff;

// maxBytes excludes the first header. Above one frame, leave room for
// additional headers at seal time, at most one per remaining body.
export function packedByteLimit(bytes: number, items: number) {
  return bytes <= FRAME_LIMIT - HEADER ? bytes
    : Math.max(FRAME_LIMIT - HEADER, bytes - HEADER * (items - 1));
}

export function finishFrames(b: Batch & { size: number; cuts?: number[]; tail?: number }) {
  const cuts = b.cuts;
  const data = b.bodies;
  if (!cuts) {
    writeArrayHeader(data, b.ids.length);
    b.bodies = data.subarray(0, b.size);
    if (b.commonType && b.size > FRAME_LIMIT && b.ids.length > 1) {
      b.frames = splitLargeFrame(b.bodies);
      b.bodies = b.frames[0];
    }
    return;
  }
  const remainder = b.ids.length % 64;
  // Move one body into the final frame to avoid a singleton.
  if (remainder === 1) {
    const tail = b.tail!;
    data.copyWithin(tail + HEADER, tail, cuts[cuts.length - 1]);
    cuts[cuts.length - 1] = tail;
  }
  const frames = new Array<Buffer>(cuts.length + 1);
  let start = 0;
  for (let i = 0; i < frames.length; i++) {
    const end = cuts[i] ?? b.size;
    const frame = data.subarray(start, end);
    let count = 64;
    if (i === cuts.length) count = Math.max(2, remainder || 64);
    else if (remainder === 1 && i === cuts.length - 1) count = 63;
    writeArrayHeader(frame, count);
    frames[i] = frame;
    start = end;
  }
  b.frames = b.size <= FRAME_LIMIT ? frames : frames.flatMap(splitLargeFrame);
  b.bodies = b.frames[0];
}

// Leave immediate slots empty. Only scheduled timestamps need a copy.
export function mixedTimes(immediate: number, due: number[]) {
  const times = new Array<number>(immediate + due.length);
  for (let i = 0; i < due.length; i++) times[immediate + i] = due[i];
  return times;
}

function bound(n: number, max: number, name: string): number {
  if (!Number.isSafeInteger(n) || n < 1 || n > max) throw new RangeError('Invalid autoBatch.' + name);
  return n;
}

export function validateMask(mask: boolean[], count: number): void {
  if (!Array.isArray(mask) || mask.length !== count) throw new Error('Invalid queue insert result length');
  for (const value of mask) {
    if (typeof value !== 'boolean') throw new Error('Invalid per-item insert result');
  }
}

/** Snapshot each submission directly into the outgoing frame. */
export class AutoBatcher {
  private readonly items: number;
  private readonly immediateItems: number;
  private readonly targets?: Uint16Array;
  private readonly wait: number;
  private readonly releaseSingle: boolean;
  private readonly bytes: number;
  private readonly packedBytes: number;
  private readonly maxPendingBytes: number;
  private lastLane: LaneId = 0;
  private laneSlot = 0;
  private readonly laneSlots = new Map<bigint, number>();
  private readonly recent = new Map<number, Bucket | Map<string, Bucket>>();
  private timer?: NodeJS.Timeout;
  private pendingBytes = 0;
  private queued = 0;
  private checking = false;
  private closed = false;
  private readonly buckets = new Set<Bucket>();
  private readonly indexes: Uint16Array[] = [];
  readonly pool: FramePool;
  private readonly preferred: Uint32Array;
  get retained() { return this.pool.retained; }
  private sends = new Set<Promise<void>>();

  constructor(
    options: AutoBatchOptions,
    private readonly send: (batch: Batch) => Promise<boolean[]>,
    private readonly pack = false,
    private readonly shards = 1,
    private readonly admission = new Admission(options),
    private readonly codec?: PayloadCodec,
    private readonly joint = false,
    private readonly coalesceMs = 0
  ) {
    if (!Number.isInteger(shards) || shards < 1 || shards > 256) throw new RangeError('Invalid shard count');
    const slots = joint && pack ? shards * 4 : shards;
    this.preferred = new Uint32Array(slots);
    this.items = bound(options.maxItems ?? 64, MAX_ITEMS, 'maxItems');
    // Larger requests keep 64-event frames. Don't stall partial scheduled frames.
    this.immediateItems = joint && pack && shards > 1 && options.maxItems === undefined
      ? Math.min(512, admission.max) : this.items;
    if (options.adaptive !== undefined && typeof options.adaptive !== 'boolean')
      throw new TypeError('Invalid autoBatch.adaptive');
    if (options.adaptive ?? (options.maxItems === undefined))
      this.targets = new Uint16Array(slots).fill(Math.min(64, this.items));
    this.wait = bound(options.maxWaitMs ?? 2, 2147483647, 'maxWaitMs');
    this.releaseSingle = !!this.targets && options.maxWaitMs === undefined && !joint;
    this.bytes = bound(options.maxBytes ?? 1048576, MAX_ARRAY - HEADER, 'maxBytes');
    this.packedBytes = packedByteLimit(this.bytes, Math.max(this.items, this.immediateItems));
    if (options.maxPending !== undefined && bound(options.maxPending, 1000000, 'maxPending') < this.items)
      throw new RangeError('autoBatch.maxPending must cover maxItems');
    this.maxPendingBytes = options.maxPendingBytes ?? Math.max(admission.maxBytes, 67108864);
    this.pool = new FramePool(this.bytes, Math.min(this.maxPendingBytes, admission.maxBytes));
  }

  push(
    kind: Kind,
    lane: LaneId,
    uuid: string,
    body: Buffer | string,
    at: Date | null,
    ttl: number | null,
    type?: string,
    typeHash = 0,
    requiredGroups?: string[]
  ): Promise<boolean> {
    if (this.closed) throw new Error('Queue closed');
    const route = routeId(uuid, this.shards);
    const id = route & 256 ? uuid.toLowerCase() : uuid;
    const time = at === null ? undefined : millis(at);
    const shard = route & 255;
    const grouped = this.pack && kind === 'event';
    // Only a packing hint. The server clock decides when each event becomes visible.
    let timeBucket: number | undefined;
    if (grouped && time !== undefined) {
      if (this.joint) {
        const now = Date.now();
        // Center opt-in coalescing on now, preserving the original calendar buckets by default.
        const stamp = this.coalesceMs ? time - now + 120000 : time;
        timeBucket = Math.floor(stamp / 240000) * 2 + Number(time > now + this.coalesceMs);
      } else timeBucket = Math.floor(time / 60000) * 2;
    }
    if (this.lastLane !== lane) {
      this.laneSlot = this.slotFor(lane);
      this.lastLane = lane;
    }
    // Spread mixed TTLs and types. The full route below determines equality.
    const expiry = ttl ?? 0;
    const stamp = Math.imul(expiry, 0x85ebca6b) ^ Math.floor(expiry / 0x100000000);
    const slot = ((this.laneSlot + shard) ^ stamp ^ (grouped ? typeHash : 0)) & 0x3fffffff;
    const cacheIndex = slot ^ Math.imul(timeBucket ?? -1, 65537);
    if (kind === 'scheduled' && !at) throw new TypeError('Expected valid Date');
    if (typeof body === 'string' && (body.includes('\0') || !body.isWellFormed())) throw new TypeError('Expected text without NUL or unpaired surrogates');
    const length = typeof body === 'string' ? Buffer.byteLength(body) : body.length;
    if (!length && typeof body !== 'string') body.subarray(0, 0);
    this.codec?.checkLength(length);
    const charge = length + 24 + (type ? type.length + 4 : 0) + (at ? 12 : 0);
    if (
      this.pendingBytes + charge > this.maxPendingBytes ||
      length + HEADER + 4 > MAX_ARRAY
    )
      throw new QueueCapacityError();

    // Avoid building and hashing a string key when the slot has one route.
    // A failed condition must never reject another caller's independent publication.
    const guardKey = requiredGroups && type + '\0' + requiredGroups.join('\0');
    const previous = this.recent.get(cacheIndex);
    let bucket: Bucket | undefined, key: string | undefined;
    let collisions: Map<string, Bucket> | undefined;
    if (previous instanceof Map) collisions = previous;
    else if (previous) {
      // A safe integer and its bigint equivalent refer to the same lane.
      if (previous.shard === shard && previous.kind === kind && previous.lane == lane && previous.ttl === ttl &&
          previous.guardKey === guardKey &&
          (!grouped || (previous.timeBucket === timeBucket && previous.commonType === type))) bucket = previous;
      else {
        collisions = new Map();
        previous.key = this.key(previous.shard, previous.kind, previous.lane, previous.ttl, previous.commonType, previous.timeBucket, previous.guardKey);
        collisions.set(previous.key, previous);
        this.recent.set(cacheIndex, collisions);
      }
    }
    if (collisions) {
      key = this.key(shard, kind, lane, ttl, type, timeBucket, guardKey);
      bucket = collisions.get(key);
    }
    // Separate repeated IDs so each call gets its own result.
    this.admission.reserve(1, length);
    let boundary = grouped && !!bucket && bucket.ids.length % 64 === 0;
    if (bucket && (bucket.size + 4 + length - (boundary ? 0 : HEADER) > (grouped ? this.packedBytes : this.bytes) ||
        duplicate(bucket, id, this.indexes))) {
      this.dispatch(bucket);
      bucket = undefined;
      boundary = false;
    }
    if (!bucket) {
      const size = Math.max(HEADER + length + 4, Math.min(this.bytes + HEADER, 256));
      // Keep immediate, due, future and ordinary traffic independent.
      let tuning = shard;
      if (this.joint && this.pack) {
        if (!grouped) tuning += 3 * this.shards;
        else if (timeBucket !== undefined) tuning += this.shards * (1 + (timeBucket & 1));
      }
      const limit = this.targets
        ? Math.min(this.targets[tuning], grouped && time === undefined ? this.immediateItems : this.items)
        : grouped ? Math.min(64, this.items) : this.items;
      const preferred = this.preferred[tuning];
      const bodies = this.pool.borrow(preferred, size, size * limit * 2) ?? this.pool.allocate(size);
      bucket = {
        kind, lane, ttl, key, bodies, shard, tuning, timeBucket, cacheIndex, ids: [], size: HEADER, bytes: 0, inputBytes: 0, limit,
        deadline: 0, forecast: 0, result: Promise.withResolvers<BatchResult>(), commonType: grouped ? type : undefined,
        types: undefined, timestamps: undefined, dates: undefined, hints: 1 << hash(id), unique: undefined,
      };
      if (requiredGroups) {
        bucket.requiredGroups = requiredGroups;
        bucket.guardKey = guardKey;
      }
      this.buckets.add(bucket);
      if (collisions) {
        collisions.set(key!, bucket);
        this.recent.set(cacheIndex, collisions);
      } else this.recent.set(cacheIndex, bucket);
    }
    const b = bucket;
    const next = b.size + length + 4 + (boundary ? HEADER : 0);
    if (b.bodies.length < next) {
      const active = this.buckets.size + this.sends.size;
      // Limit speculative growth to 32 active frames (at most 4 MiB).
      const projected = grouped && b.ids.length >= 4 && active <= 32
        ? Math.min(131072, next * 6, Math.ceil(next * b.limit / (b.ids.length + 1))) : 0;
      const busy = grouped && active > 32;
      let target = grouped ? this.preferred[b.tuning] : 0;
      if (busy && b.ids.length >= 6)
        target = Math.max(target, this.pool.estimate(next, b.ids.length + 1, b.limit));
      const growth = this.pool.capacity(b.bodies.length, next, target, busy ? b : undefined);
      const size = Math.min(this.bytes + HEADER, Math.max(next, growth, projected));
      // Busy windows can reuse nearby sizes even when the exact size is in flight.
      const spare = grouped && !projected && size <= 131072
        ? this.pool.borrow(size, b.forecast ? size : next, Math.min(size * 2, this.bytes + HEADER)) : undefined;
      b.bodies = this.pool.grow(b.bodies, spare ?? this.pool.allocate(size), b.size);
    }
    if (boundary) {
      (b.cuts ??= []).push(b.size);
      b.size += HEADER;
    }
    if (grouped && b.limit > 64 && b.ids.length % 64 === 63) b.tail = b.size;
    b.bodies.writeInt32BE(length, b.size);
    if (typeof body === 'string') b.bodies.write(body, b.size + 4, length, 'utf8');
    else b.bodies.set(body, b.size + 4);
    b.size = next;
    b.bytes += charge;
    b.inputBytes += length;
    if (!grouped && type !== undefined) (b.types ??= []).push(type);
    if (grouped && time !== undefined) (b.timestamps ??= []).push(time);
    else if (at && !b.dates) b.dates = new Array<Date | null>(b.ids.length).fill(null);
    if (b.dates) {
      const first = b.dates[0];
      b.dates.push(
        time === undefined ? null : first && first.getTime() === time ? first : new Date(time)
      );
    }
    b.ids.push(id);
    this.queued++;
    this.pendingBytes += charge;
    const promise = b.result.promise.then(selectResult[b.ids.length - 1]);
    if (b.ids.length === b.limit || next - HEADER >= this.bytes) {
      if (this.targets && b.ids.length === b.limit)
        this.targets[b.tuning] = Math.min(grouped && time === undefined ? this.immediateItems : this.items, b.limit * 2);
      this.dispatch(b);
    } else if (!b.deadline) {
      b.deadline = Math.floor(performance.now()) + this.wait;
      this.timer ??= setTimeout(this.expire, this.wait);
      if (this.releaseSingle && this.queued === 1 && !this.sends.size)
        queueMicrotask(this.flushSingle);
    }
    if (grouped && this.shards > 1 && !this.checking && this.queued >= this.items &&
        this.buckets.size > 1 && this.buckets.size <= this.shards) {
      this.checking = true;
      queueMicrotask(this.flushBurst);
    }
    return promise;
  }

  // A sequential publisher awaiting its only send cannot fill a window. Give
  // synchronous bursts the whole turn and leave active producers on the timer.
  private readonly flushSingle = () => {
    if (this.queued !== 1 || this.sends.size) return;
    const b = this.buckets.values().next().value;
    if (b) this.dispatch(b);
  };

  // Let synchronous callers fill shard frames before releasing a complete logical batch.
  private readonly flushBurst = () => {
    this.checking = false;
    if (this.queued < this.items || this.buckets.size > this.shards) return;
    let first: Bucket | undefined;
    for (const b of this.buckets) {
      first ??= b;
      if (b.kind !== 'event' || b.lane != first.lane || b.commonType !== first.commonType ||
          b.ttl !== first.ttl || b.timeBucket !== first.timeBucket) return;
    }
    for (const b of this.buckets) this.dispatch(b);
  };

  // Cache validated bigint IDs for interleaved campaigns. Buckets still compare every route field.
  private slotFor(lane: LaneId): number {
    if (typeof lane === 'bigint') {
      const slot = this.laneSlots.get(lane);
      if (slot !== undefined) return slot;
    }
    laneParam(lane);
    const low = typeof lane === 'bigint' ? Number(BigInt.asIntN(32, lane)) : lane;
    const high = Math.trunc(Number(lane) / 0x100000000);
    const slot = Math.imul(low ^ Math.imul(high, 0x9e3779b1), this.shards);
    if (typeof lane === 'bigint') {
      if (this.laneSlots.size === 512) this.laneSlots.clear();
      this.laneSlots.set(lane, slot);
    }
    return slot;
  }

  private key(shard: number, kind: Kind, lane: LaneId, ttl: number | null, type?: string, bucket?: number, guard?: string) {
    return shard + '/' + kind + '/' + lane + '/' + (ttl ?? '') +
      (this.pack && kind === 'event' ? '/' + type + '/' + (bucket ?? '') : '') + (guard ? '/' + guard : '');
  }

  // One timer serves every window. The Set preserves first arrival order.
  private readonly expire = () => {
    this.timer = undefined;
    let now = 0;
    const ready: Bucket[] = [];
    for (const b of this.buckets.values()) {
      if (b.deadline > now) now = Math.floor(performance.now());
      const remaining = b.deadline - now;
      if (remaining > 0) {
        this.timer = setTimeout(this.expire, remaining);
        break;
      }
      if (this.targets) {
        // Leave headroom for shard skew. A quiet lane should not fragment other campaigns.
        this.targets[b.tuning] = this.joint && this.pack && b.kind === 'event'
          ? 64 * Math.ceil(b.ids.length / 48)
          : 16 * Math.ceil(b.ids.length / 16);
      }
      ready.push(b);
    }
    this.release(ready);
  };

  // A lone event keeps its own record. Lifetimes, types, due times and requirements may
  // differ within a command, so events that found no company still share round trips.
  private release(buckets: Iterable<Bucket>) {
    const lanes = new Map<string, Bucket[]>();
    for (const b of buckets) {
      // Its partner may have taken it along already.
      if (!this.buckets.has(b)) continue;
      if (b.kind !== 'event' || b.ids.length > 1 || this.joint) {
        this.dispatch(b);
        continue;
      }
      const key = b.shard + '/' + b.lane;
      const peers = lanes.get(key);
      if (peers) peers.push(b);
      else lanes.set(key, [b]);
    }
    for (const peers of lanes.values()) {
      for (let start = 0; start < peers.length;) {
        let end = start, size = 0;
        while (end < peers.length && end - start < this.items && (end === start || size + peers[end].size <= this.bytes))
          size += peers[end++].size;
        this.dispatchTogether(peers.slice(start, end));
        start = end;
      }
    }
  }

  private dispatchTogether(peers: Bucket[]) {
    if (peers.length === 1) return this.dispatch(peers[0]);
    const storage = peers.map(b => this.seal(b));
    const [{ kind, lane, shard, bodies }] = peers;
    const batch = {
      kind, lane, shard, ttl: null, each: peers, ids: peers.map(b => b.ids[0]), types: peers.map(b => b.commonType ?? b.types![0]),
      dates: peers.map(b => b.timestamps ? new Date(b.timestamps[0]) : b.dates?.[0] ?? null),
      bodies, frames: peers.map(b => b.bodies),
    };
    const joined = this.send(batch).then(mask => {
      validateMask(mask, peers.length);
      return mask;
    });
    for (const [i, b] of peers.entries()) this.track(this.commit(b, storage[i], joined, i));
  }

  private companion(b: Bucket) {
    if (!this.joint || !this.coalesceMs || !this.targets || !b.commonType || (b.timeBucket ?? 0) !== 0) return;
    // Near-now and immediate routes differ only by the slot salt.
    const expected = b.timeBucket === undefined ? 0 : undefined;
    const slot = this.recent.get(b.cacheIndex ^ -65537);
    const p = slot instanceof Map ? slot.get(this.key(b.shard, b.kind, b.lane, b.ttl, b.commonType, expected, b.guardKey)) : slot;
    if (!p || p.timeBucket !== expected || p.guardKey !== b.guardKey ||
        p.shard !== b.shard || p.lane != b.lane || p.ttl !== b.ttl || p.commonType !== b.commonType ||
        p.ids.length + b.ids.length > this.items || p.size + b.size > Math.min(this.bytes + HEADER, 16 << 20) ||
        overlap(p, b)) return;
    return p;
  }

  private dispatch(b: Bucket): void {
    const other = this.companion(b);
    const storage = this.seal(b);
    if (!other) return this.track(this.commit(b, storage));
    const storage2 = this.seal(other);
    const [now, later] = b.timeBucket === undefined ? [b, other] : [other, b];
    const joined = this.sendPair(now, later);
    this.track(this.commit(b, storage, joined, b === now ? 0 : now.ids.length));
    this.track(this.commit(other, storage2, joined, other === now ? 0 : now.ids.length));
  }

  // Preserve exact timestamps and frame boundaries without copying body bytes.
  private async sendPair(now: Bucket, later: Bucket) {
    const first = now.frames ?? [now.bodies];
    const splitOnRetry: boolean[] = [];
    const pair = {
      kind: now.kind, commonType: now.commonType, lane: now.lane, shard: now.shard, ttl: now.ttl,
      requiredGroups: now.requiredGroups,
      ids: now.ids.concat(later.ids), timestamps: mixedTimes(now.ids.length, later.timestamps!),
      bodies: now.bodies, frames: first.concat(later.frames ?? [later.bodies]), immediateFrames: first.length,
      splitOnRetry,
    };
    const mask = await this.send(pair);
    if (mask === splitOnRetry) return;
    validateMask(mask, pair.ids.length);
    return mask;
  }

  private seal(b: Bucket) {
    const active = this.recent.get(b.cacheIndex);
    if (active instanceof Map) {
      active.delete(b.key!);
      if (!active.size) this.recent.delete(b.cacheIndex);
    } else this.recent.delete(b.cacheIndex);
    this.buckets.delete(b);
    this.queued -= b.ids.length;
    const storage = b.bodies;
    if (b.ids.length >= 16 || (storage.length >= 4096 && !this.preferred[b.tuning])) this.preferred[b.tuning] = b.size;
    finishFrames(b);
    // Pair selection has finished. Keep at most 16 KiB of cleared positions.
    if (!this.closed && b.unique instanceof Uint16Array && b.unique.length === 512 && this.indexes.length < 16)
      this.indexes.push(b.unique.fill(0));
    b.unique = undefined;
    return storage;
  }

  private track(send: Promise<void>): void {
    this.sends.add(send);
    const remove = () => {
      this.sends.delete(send);
      // A burst can fill several windows before the first write finishes.
      if (!this.sends.size && !this.buckets.size) this.disarm();
    };
    void send.then(remove, remove);
  }

  private async attempt(b: Batch): Promise<Outcome[]> {
    try {
      const mask = await this.send(b);
      validateMask(mask, b.ids.length);
      return mask;
    } catch (error) {
      if (!conflicting(error) || b.ids.length === 1) throw error;
    }
    // The store refuses a conflict before writing. Halve the batch until only that call fails.
    const indexes = [...b.ids.keys()];
    const middle = indexes.length >> 1;
    const outcomes = await Promise.all([indexes.slice(0, middle), indexes.slice(middle)].map(half =>
      this.attempt(selectRows(b, half)).catch((error): Outcome[] => new Array(half.length).fill(error))));
    return outcomes.flat();
  }

  private async commit(b: Bucket, storage: Buffer, joined?: Promise<boolean[] | undefined>, offset = 0): Promise<void> {
    try {
      let mask: Outcome[] | undefined = joined && await joined.catch((error): undefined => {
        if (!refused(error)) throw error;
      });
      if (!mask) {
        mask = await this.attempt(b);
        offset = 0;
      }
      // Reuse only fully sent buffers. Never recycle a failed or pending write.
      this.pool.put(storage);
      b.result.resolve({ mask, offset });
      const failure = mask.find(outcome => typeof outcome !== 'boolean');
      if (failure) throw failure;
    } catch (error) {
      b.result.reject(error);
      throw error;
    } finally {
      this.pool.release(b);
      this.pendingBytes -= b.bytes;
      this.admission.release(b.ids.length, b.inputBytes);
    }
  }

  private disarm() {
    if (!this.timer) return;
    clearTimeout(this.timer);
    this.timer = undefined;
  }

  async flush(): Promise<void> {
    this.release(this.buckets);
    this.disarm();
    const results = await Promise.allSettled(this.sends);
    const errors = results.filter((r) => r.status === 'rejected');
    if (errors.length)
      throw new AggregateError(
        errors.map((r) => r.reason),
        'Automatic batch failed'
      );
  }

  close(): Promise<void> {
    this.closed = true;
    this.laneSlots.clear();
    this.indexes.length = 0;
    this.pool.close();
    return this.flush();
  }
}
