import { FramePool, type FrameBudget } from './frame-pool.js';
import type { LaneId } from './lane.js';
import { finishFrames, mixedTimes, packedByteLimit, selectRows, validateMask, type AutoBatchOptions, type Batch } from './auto-batch.js';
import { unpackBodies } from './arrays.js';
import { dueOrder } from './schedule.js';

type Call = { resolve(n: number): void; reject(error: unknown): void; added: number; failure?: unknown; writes?: Error[] };
type Slice = { call: Call; end: number; due: number };
interface Stream extends Batch {
  size: number;
  cuts?: number[];
  tail?: number;
  /** Submission order of the scheduled rows, if several calls had to be sorted together. */
  order?: number[];
}
interface Part extends Stream {
  later?: Stream;
  slices: Slice[];
}
interface Window extends FrameBudget {
  key: string;
  parts: Map<number, Part>;
  calls: Call[];
  deadline?: number;
  count: number;
  bytes: number;
  borrowed: number;
}

type Commit = (batch: Batch, check?: boolean) => Promise<boolean[]>;
const HEADER = 20;
const EMPTY = Buffer.alloc(0);

function required(stream: Stream | undefined, n: number, bytes: number) {
  const used = stream?.ids.length ?? 0;
  return (stream?.size ?? 0) + bytes + HEADER * (Math.ceil((used + n) / 64) - Math.ceil(used / 64));
}

function finish(stream: Stream, storage: Buffer[]) {
  storage.push(stream.bodies);
  finishFrames(stream);
  const order = stream.timestamps && dueOrder(stream.timestamps);
  if (order) Object.assign(stream, selectRows(stream, order), { order });
}

// Join metadata only. Each mode was written directly into its outgoing frames.
function seal(part: Part, storage: Buffer[]) {
  const due = part.later;
  if (part.ids.length) finish(part, storage);
  if (!due) return;
  finish(due, storage);
  if (!part.ids.length) {
    Object.assign(part, due);
  } else {
    const frames = part.frames ?? [part.bodies];
    part.immediateFrames = frames.length;
    frames.push(...(due.frames ?? [due.bodies]));
    part.frames = frames;
    part.timestamps = mixedTimes(part.ids.length, due.timestamps!);
    part.ids.push(...due.ids);
    part.order = due.order;
  }
  part.later = undefined;
}

// Name the submitting call of each row, in the order of the sealed frames.
function callers({ slices, order }: Part): Call[] {
  const now: Call[] = [], due: Call[] = [];
  for (const { call, end, due: last } of slices) {
    while (now.length < end) now.push(call);
    while (due.length < last) due.push(call);
  }
  if (!order) return now.concat(due);
  // A window of scheduled calls alone keeps its rows in the first stream.
  return due.length ? now.concat(order.map(i => due[i])) : order.map(i => now[i]);
}

// A window groups compatible requests. Each shard keeps the original response boundaries.
export class BulkBatcher {
  private readonly windows = new Map<string, Window>();
  private readonly pool: FramePool;
  get retained() { return this.pool.retained; }
  private closed = false;
  private pending = 0;
  private pendingBytes = 0;
  private readonly maxItems: number;
  private readonly maxBytes: number;
  private readonly maxPending: number;
  private readonly maxPendingBytes: number;
  private readonly target: number;
  private readonly sizes: Uint32Array;
  private readonly dueSizes: Uint32Array;
  private readonly dueCounts: Uint16Array;
  private readonly wait: number;
  private readonly releaseSingle: boolean;
  private timer?: NodeJS.Timeout;
  private preferred = 0;
  private borrowed = 0;

  constructor(
    options: AutoBatchOptions, shards: number, private readonly commit: Commit,
    private readonly original: (parts: Map<number, Batch>) => Promise<number>,
    private readonly joint = false, pool?: FramePool
  ) {
    this.sizes = new Uint32Array(shards);
    this.dueSizes = new Uint32Array(shards);
    this.dueCounts = new Uint16Array(shards);
    this.maxItems = options.maxItems ?? 512;
    this.maxBytes = packedByteLimit(options.maxBytes ?? 1048576, this.maxItems);
    this.maxPending = options.maxPending ?? 16384;
    this.maxPendingBytes = options.maxPendingBytes ?? 67108864;
    this.target = Math.min(Math.ceil(this.maxPending / 2), shards * Math.min(384, this.maxItems));
    this.wait = options.maxWaitMs ?? 2;
    this.releaseSingle = options.maxWaitMs === undefined && !joint;
    this.pool = pool ?? new FramePool(this.maxBytes, this.maxPendingBytes);
  }

  push(lane: LaneId, ttl: number | null, ids: string[], types: string[] | string, times: number[] | undefined,
       payloads: Buffer[], groups: Map<number, number[]>, requiredGroups?: string[]): Promise<number> | undefined {
    const commonType = typeof types === 'string' ? types : types[0];
    if (Array.isArray(types) && types.some(t => t !== commonType)) return;
    // Compute sizes while classifying schedules, before mutating a pending window.
    const span = this.joint ? 240000 : 60000;
    let bucket: number | undefined;
    let mixed = false, wide = false, bytes = 0;
    const limit = this.maxBytes + HEADER;
    for (const [shard, indices] of groups) {
      let size = 0, dueSize = 0, due = 0;
      for (let j = 0; j < indices.length; j++) {
        const i = indices[j];
        const body = payloads[i];
        // A detached buffer reports zero length but throws on copy.
        if (!body.length) body.subarray(0, 0);
        const at = times?.[i];
        if (at === undefined) {
          size += body.length + 4;
          if (times) mixed = true;
        } else {
          dueSize += body.length + 4;
          due++;
          const slot = Math.floor(at / span);
          bucket ??= slot;
          if (bucket !== slot) wide = true;
        }
      }
      if (size + dueSize > limit) return;
      bytes += size + dueSize;
      this.sizes[shard] = size;
      this.dueSizes[shard] = dueSize;
      this.dueCounts[shard] = due;
    }
    if (!mixed && wide) return;
    const charge = bytes + ids.length * (64 + commonType.length);
    // Oversize explicit calls retain their original immediate execution path.
    if (charge > this.maxPendingBytes || ids.length > this.maxPending) return;
    // A missing group must not refuse a caller that never required it.
    const key = lane + '/' + (ttl ?? '') + '/' + commonType + '/' + (mixed ? 'mixed' : bucket ?? '') +
      (requiredGroups ? '\0' + requiredGroups.join('\0') : '');
    let w = this.windows.get(key);
    if (this.pending + ids.length > this.maxPending || this.pendingBytes + charge > this.maxPendingBytes) {
      this.dispatchAll();
      return;
    }
    for (const [shard, indices] of groups) {
      const due = mixed ? this.dueCounts[shard] : 0;
      const dueSize = mixed ? this.dueSizes[shard] : 0;
      const size = this.sizes[shard] + (mixed ? 0 : this.dueSizes[shard]);
      const n = indices.length - due;
      if (indices.length > this.maxItems || required(undefined, n, size) + required(undefined, due, dueSize) > limit) return;
      this.sizes[shard] = size;
      const part = w?.parts.get(shard);
      if (part && (part.ids.length + (part.later?.ids.length ?? 0) + indices.length > this.maxItems ||
          required(part, n, size) + required(part.later, due, dueSize) > limit)) {
        this.dispatch(w!);
        w = undefined;
      }
    }
    if (!w) {
      const created: Window = { key, parts: new Map(), calls: [], count: 0, bytes: 0, borrowed: 0, forecast: 0 };
      this.windows.set(key, created);
      // A full caller batch can share this turn, but never waits for the timer.
      if (ids.length < this.target) {
        if (mixed || ids.length >= this.maxItems) queueMicrotask(() => { if (this.windows.get(key) === created) this.dispatch(created); });
        else {
          created.deadline = Math.floor(performance.now()) + this.wait;
          this.timer ??= setTimeout(this.expire, this.wait);
          // A caller already provided a complete batch. Only wait for more
          // submissions when another request shares this collection window.
          if (this.releaseSingle && !this.pending) queueMicrotask(() => {
            if (created.calls.length === 1 && this.windows.get(key) === created) this.dispatch(created);
          });
        }
      }
      w = created;
    }
    const window = w;
    return new Promise<number>((resolve, reject) => {
      const call: Call = { resolve, reject, added: 0 };
      window.calls.push(call);
      window.count += ids.length;
      window.bytes += charge;
      this.pending += ids.length;
      this.pendingBytes += charge;
      for (const [shard, indices] of groups) {
        let part = window.parts.get(shard);
        const due = mixed ? this.dueCounts[shard] : 0;
        if (!part) {
          part = { kind: 'event', lane, ttl, ids: [], commonType, requiredGroups,
            timestamps: !mixed && times ? [] : undefined, bodies: EMPTY, size: 0, slices: [] };
          window.parts.set(shard, part);
        }
        if (due) {
          const later = part.later ??= { kind: 'event', lane, ttl, ids: [], commonType, requiredGroups,
            timestamps: [], bodies: EMPTY, size: 0 };
          this.reserve(window, later, due, this.dueSizes[shard], true);
        }
        if (indices.length > due) this.reserve(window, part, indices.length - due, this.sizes[shard], mixed);
        // Write the rows of a call in due-time order, so a window of one call needs no second copy.
        const rows = times && dueOrder(times, indices) || indices;
        for (let j = 0; j < rows.length; j++) {
          const i = rows[j];
          const stream = due && times![i] !== undefined ? part.later! : part;
          const payload = payloads[i];
          const n = stream.ids.length;
          const boundary = n > 0 && n % 64 === 0;
          if (boundary) {
            (stream.cuts ??= []).push(stream.size);
            stream.size += HEADER;
          }
          if (n % 64 === 63) stream.tail = stream.size;
          stream.bodies.writeInt32BE(payload.length, stream.size);
          stream.bodies.set(payload, stream.size + 4);
          stream.size += 4 + payload.length;
          stream.ids.push(ids[i]);
          if (stream.timestamps) stream.timestamps.push(times![i]);
        }
        part.slices.push({ call, end: part.ids.length, due: part.later?.ids.length ?? 0 });
      }
      if (window.count >= this.target) this.dispatch(window);
    });
  }

  // Borrow a previous window's completed storage while appending short slices.
  private storage(window: Window, need: number) {
    const idle = this.pool.borrow(this.preferred, need, Math.min(need * 64, this.pool.limit - this.borrowed));
    if (!idle) return this.pool.allocate(need);
    window.borrowed += idle.length;
    this.borrowed += idle.length;
    return idle;
  }

  private reserve(window: Window, stream: Stream, n: number, bytes: number, mixed: boolean) {
    const need = required(stream, n, bytes);
    if (stream.size === 0) {
      stream.bodies = this.storage(window, need);
      stream.size = HEADER;
    } else if (need > stream.bodies.length) {
      // Before a mixed burst has a size history, forecast only on repeated appends.
      const target = this.preferred || (mixed && window.calls.length >= 3 && stream.ids.length >= 8
        ? this.pool.estimate(need, stream.ids.length + n, this.maxItems) : 0);
      const growth = this.pool.capacity(stream.bodies.length, need, target, window);
      const size = Math.max(need, Math.min(this.maxBytes + HEADER, growth));
      stream.bodies = this.pool.grow(stream.bodies, this.storage(window, size), stream.size);
    }
  }

  // Fixed wait times keep deadlines in insertion order. Mixed windows flush in a microtask.
  private readonly expire = () => {
    this.timer = undefined;
    let now = 0;
    for (const w of this.windows.values()) {
      if (w.deadline === undefined) continue;
      if (w.deadline > now) now = Math.floor(performance.now());
      const remaining = w.deadline - now;
      if (remaining > 0) {
        this.timer ??= setTimeout(this.expire, remaining);
        break;
      }
      this.dispatch(w);
    }
  };

  private disarm() {
    if (!this.timer) return;
    clearTimeout(this.timer);
    this.timer = undefined;
  }

  dispatchAll() {
    for (const w of this.windows.values()) this.dispatch(w);
    this.disarm();
  }

  close() {
    this.closed = true;
    this.pool.close();
    this.dispatchAll();
  }

  private dispatch(w: Window) {
    this.windows.delete(w.key);
    // The queue tracks the original call promises through flush and close.
    void this.run(w);
  }

  private async run(w: Window) {
    const storage: Buffer[] = [];
    try {
      const parts = [...w.parts.values()];
      let largest = 0;
      for (const part of parts) {
        largest = Math.max(largest, part.size, part.later?.size ?? 0);
        seal(part, storage);
      }
      if (w.calls.length === 1) {
        w.calls[0].added = await this.original(w.parts);
      } else {
        // Only failed read-only validation may fall back to per-call submission.
        const checks = await Promise.allSettled(parts.map((part) => this.commit(part, true)));
        let split = false;
        for (const check of checks) {
          if (check.status === 'fulfilled') continue;
          const reason = check.reason;
          if (!(reason instanceof Error) ||
              !/^(ERR )?(duplicate ID in batch|conflicting event ID|no subscriber for event type)$/.test(reason.message))
            throw reason;
          split = true;
        }
        if (split) await this.isolate(w);
        else await Promise.all(Array.from(w.parts, ([shard, part], i) => {
          const check = checks[i];
          if (check.status === 'fulfilled' && check.value.length === part.ids.length && !check.value.some(Boolean)) return;
          return this.write(shard, part);
        }));
      }
      let failed = false;
      for (const call of w.calls) {
        if (call.writes)
          call.failure = new AggregateError(call.writes, 'Some shards may have committed. Check before retrying.');
        if ('failure' in call) failed = true;
      }
      if (failed || this.closed) return;
      if (w.calls.length > 1) this.preferred = largest;
      for (const data of storage) this.pool.put(data);
    } catch (error) {
      for (const call of w.calls) if (!('failure' in call)) call.failure = error;
    } finally {
      this.pool.release(w);
      this.borrowed -= w.borrowed;
      this.pending -= w.count;
      if (!this.pending && !this.windows.size) this.disarm();
      this.pendingBytes -= w.bytes;
      for (const call of w.calls) {
        if ('failure' in call) call.reject(call.failure);
        else call.resolve(call.added);
      }
    }
  }

  private async write(shard: number, part: Part) {
    try {
      const mask = await this.commit(part);
      validateMask(mask, part.ids.length);
      for (const [i, call] of callers(part).entries()) if (mask[i]) call.added++;
    } catch (error) {
      const failure = new Error('Request failed on shard ' + shard, { cause: error });
      for (const { call } of part.slices) (call.writes ??= []).push(failure);
    }
  }

  private async isolate(w: Window) {
    const requests = new Map(w.calls.map((call) => [call, new Map<number, Batch>()]));
    for (const [shard, part] of w.parts) {
      const bodies = (part.frames ?? [part.bodies]).flatMap((data) => unpackBodies(data));
      const rows = new Map<Call, number[]>();
      for (const [i, call] of callers(part).entries()) {
        const own = rows.get(call);
        if (own) own.push(i);
        else rows.set(call, [i]);
      }
      for (const [call, indexes] of rows) requests.get(call)!.set(shard, selectRows(part, indexes, bodies));
    }
    for (const [call, parts] of requests) {
      try { call.added = await this.original(parts); }
      catch (error) { call.failure = error; }
    }
  }
}
