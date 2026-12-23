import { createHash, hash, randomUUID } from 'node:crypto';
import { isSharedArrayBuffer } from 'node:util/types';
import { setTimeout as sleep } from 'node:timers/promises';
import { checkIndex, unpackBodies, uuidParam, type Block, type ScheduledBlock } from './arrays.js';
import type { Batch } from './auto-batch.js';
import { BufferedLane, type BufferedOptions } from './buffered.js';
import { GroupQueue } from './group-ops.js';
import { laneParam, type LaneId } from './lane.js';
import { linkSignals } from './workers.js';
import {
  DEFAULT_ACK_TIMEOUT_MS,
  MAX_MS,
  millis,
  ttl,
  type Message,
  type OneTurn,
  type ScheduledTurn,
  type ScheduledWaitOptions,
  type ShardBlock,
  type ShardOptions,
  type Ticket,
  type Turn,
} from './types.js';

const indexes = ['legacy:ready', 'legacy:dead'];
type Mode = 't' | 'o' | 'O' | 'b' | 'B' | 'u' | 'U';
type Publication = 't' | 'o' | 'b' | 'u';
type Job = {
  id?: string;
  b?: string;
  i?: number;
  s: number;
  m: Mode;
  r: string;
  exp?: number;
  due: number;
  at?: number;
  enc?: boolean;
  failed: number;
  reason: LegacyDeadLetter['reason'];
  err?: string;
};
type Delivery = [Job, Buffer];

export interface LegacyDeadLetter {
  readonly id: string;
  readonly eventId: string | null;
  readonly blockId: string | null;
  readonly index: number | null;
  readonly reason: 'ack_timeout' | 'failed' | 'expired';
  readonly error: string | null;
  readonly payload: Buffer | string | null;
  readonly scheduledAt: Date | null;
  readonly expiresAt: Date | null;
  readonly ackDueAt: Date | null;
  readonly failedAt: Date;
}

function uuid(value: string) {
  return uuidParam(value).toLowerCase();
}
function bytes(value: string) {
  return Buffer.from(value.replaceAll('-', ''), 'hex');
}
function shardOf(id: string): number {
  return hash('sha256', bytes(id), 'buffer')[0] & 15;
}
export function shardFor(value: string): number {
  return shardOf(uuid(value));
}
function shardId(value: number) {
  if (!Number.isInteger(value) || value < 0 || value > 15) throw new RangeError('Expected shard 0..15');
  return value;
}
function bounded(n: number, max: number) {
  if (!Number.isSafeInteger(n) || n < 1 || n > max) throw new RangeError('Expected 1..' + max);
  return n;
}
function date(ms?: number) {
  return ms === undefined ? null : new Date(ms);
}
function textBytes(text: string) {
  if (typeof text !== 'string' || (text.includes('\0') || !text.isWellFormed())) throw new TypeError('Expected text without NUL or unpaired surrogates');
  return Buffer.from(text);
}
function messageId(m: 'o' | 't', id: string, receipt: string) {
  return { d: m + ':' + uuid(id), r: uuid(receipt) };
}
function range(block: Block, index?: number) {
  if (!Number.isInteger(block.first) || block.first < 0) throw new TypeError('Invalid range offset');
  return { b: uuid(block.blockId), i: block.first, r: uuid(block.receipt), index };
}
function reason(value: string) {
  if (typeof value !== 'string' || !value.trim() || !value.isWellFormed() || value.includes('\0'))
    throw new TypeError('Expected failure reason');
  return value.slice(0, 1024).toWellFormed();
}
function mode(scheduled: boolean, buffered: boolean): Mode {
  if (typeof scheduled !== 'boolean' || typeof buffered !== 'boolean')
    throw new TypeError('Expected boolean mode');
  return scheduled ? (buffered ? 'U' : 'B') : buffered ? 'u' : 'b';
}
function timing(j: Job) {
  return { receipt: j.r, expiresAt: date(j.exp), ackDueAt: new Date(j.due) };
}

export class LegacyQueue extends GroupQueue {
  private legacy(op: string, params: object, bodies?: Buffer[]) {
    return this.engine.run('l:' + op, params, bodies, indexes);
  }

  protected override async commitBatch(b: Batch): Promise<boolean[]> {
    if (b.kind === 'event' || b.kind === 'keyed') throw new TypeError('Expected a non-event batch');
    return this.publishLegacy(
      b.lane,
      b.kind === 's1' ? 'o' : b.kind === 'text' ? 't' : 'u',
      b.ids,
      unpackBodies(b.bodies),
      b.dates,
      b.ttl ?? undefined,
      true
    );
  }

  private async publishLegacy(
    lane: LaneId,
    kind: Publication,
    ids: readonly string[],
    bodies: readonly Buffer[],
    dates?: readonly (Date | null)[],
    ttlMs?: number,
    owned = false
  ): Promise<boolean[]> {
    const l = String(laneParam(lane));
    ttl(ttlMs);
    const fixed = kind === 'b';
    const n = bounded(bodies.length, kind === 't' ? 10000 : 1000);
    if (ids.length !== (fixed ? 1 : n) || (dates && dates.length !== n))
      throw new RangeError('Mismatched message arrays');
    if (!owned) {
      let size = 0;
      for (const body of bodies) {
        if (!Buffer.isBuffer(body)) throw new TypeError('Expected a Buffer payload');
        this.decoder?.checkSize(body);
        size += body.length;
      }
      return this.submit(n, size, () => this.writeLegacy(l, kind, ids, bodies, dates, ttlMs, false));
    }
    return this.writeLegacy(l, kind, ids, bodies, dates, ttlMs, true);
  }

  private async writeLegacy(
    l: string,
    kind: Publication,
    ids: readonly string[],
    bodies: readonly Buffer[],
    dates: readonly (Date | null)[] | undefined,
    ttlMs: number | undefined,
    owned: boolean
  ): Promise<boolean[]> {
    const fixed = kind === 'b';
    const n = bodies.length;
    const blockId = fixed ? uuid(ids[0]) : undefined;
    const blocks = new Map<number | undefined, { id: string; shard: number }>();
    const encoded: Buffer[] = [];
    let prefix = '';
    let previous: number | undefined;
    const rows = Array.from({ length: n }, (_, i) => {
      const id = blockId ?? uuid(ids[i]);
      const input = bodies[i];
      if (!Buffer.isBuffer(input)) throw new TypeError('Expected a Buffer payload');
      if (!input.length) input.subarray(0, 0);
      // Hash and encode the same snapshot even if a worker holds the shared memory.
      const raw = !owned && isSharedArrayBuffer(input.buffer) ? Buffer.from(input) : input;
      const at = !dates || dates[i] === null ? undefined : millis(dates[i]!);
      const m = at === undefined ? kind : kind.toUpperCase();
      let group;
      if (fixed || kind === 'u') {
        group = blocks.get(at);
        if (!group) {
          const key = blockId ?? randomUUID();
          group = { id: key, shard: shardOf(key) };
          blocks.set(at, group);
        }
      }
      if (!prefix || previous !== at) {
        prefix = JSON.stringify([l, m, at]);
        previous = at;
      }
      const sig = createHash('sha256').update(prefix).update(raw).digest('base64');
      const wire = !this.encoder ? raw : kind === 't' ? this.encoder.encodeTextBytes(raw) : this.encoder.encode(raw);
      encoded.push(wire === input && !owned && kind !== 't' ? Buffer.from(wire) : wire);
      return {
        d: kind + ':' + id,
        sig,
        m,
        b: group?.id,
        s: group?.shard ?? shardOf(id),
        id: fixed ? undefined : id,
        at,
        enc: wire === raw ? undefined : true,
      };
    });
    if (fixed) {
      const digest = createHash('sha256');
      for (const row of rows) digest.update(row.sig);
      rows[0].sig = digest.digest('base64');
    }
    const mask: number[] = await this.legacy(
      'put',
      {
        lane: l,
        rows: fixed ? rows.map(({ enc }) => ({ enc })) : rows,
        fixed: fixed ? rows[0] : undefined,
        ttl: ttlMs,
      },
      encoded
    );
    return mask.map(Boolean);
  }

  async putOne(lane: LaneId, id: string, body: Buffer, at: Date | null = null, ttlMs?: number): Promise<boolean> {
    if (!Buffer.isBuffer(body)) throw new TypeError('Expected a Buffer payload');
    if (this.auto) return this.auto.push('s1', lane, id, body, at, ttl(ttlMs));
    return (await this.publishLegacy(lane, 'o', [id], [body], [at], ttlMs))[0];
  }

  async enqueue(lane: LaneId, eventId: string, payload: string, ttlMs?: number): Promise<boolean> {
    if (typeof payload !== 'string') throw new TypeError('Expected text without NUL or unpaired surrogates');
    if (this.auto) return this.auto.push('text', lane, eventId, payload, null, ttl(ttlMs));
    return this.submit(1, Buffer.byteLength(payload), async () =>
      (await this.publishLegacy(lane, 't', [eventId], [textBytes(payload)], undefined, ttlMs, true))[0]
    );
  }

  async enqueueBatch(
    lane: LaneId,
    ids: readonly string[],
    payloads: readonly string[],
    ttlMs?: number
  ): Promise<number> {
    const n = bounded(payloads.length, 10000);
    let size = 0;
    for (const payload of payloads) size += Buffer.byteLength(payload);
    return this.submit(n, size, async () =>
      (await this.publishLegacy(lane, 't', ids, payloads.map(textBytes), undefined, ttlMs, true)).filter(Boolean).length
    );
  }

  async enqueueBuffered(
    lane: LaneId,
    ids: readonly string[],
    bodies: readonly Buffer[],
    ttlMs?: number
  ): Promise<number> {
    return (await this.publishLegacy(lane, 'u', ids, bodies, undefined, ttlMs)).filter(Boolean).length;
  }

  async enqueueBlock(lane: LaneId, blockId: string, bodies: readonly Buffer[], ttlMs?: number): Promise<boolean> {
    return (await this.publishLegacy(lane, 'b', [blockId], bodies, undefined, ttlMs))[0];
  }

  async sendAt(lane: LaneId, id: string, body: Buffer, at: Date, ttlMs?: number): Promise<boolean> {
    if (!Buffer.isBuffer(body)) throw new TypeError('Expected a Buffer payload');
    millis(at);
    if (this.auto) return this.auto.push('scheduled', lane, id, body, at, ttl(ttlMs));
    return (await this.publishLegacy(lane, 'u', [id], [body], [at], ttlMs))[0];
  }

  async sendAtBatch(
    lane: LaneId,
    ids: readonly string[],
    bodies: readonly Buffer[],
    at: Date | readonly Date[],
    ttlMs?: number
  ): Promise<number> {
    const dates = at instanceof Date ? bodies.map(() => at) : at;
    if (!Array.isArray(dates)) throw new TypeError('Expected date array');
    dates.forEach(millis);
    return (await this.publishLegacy(lane, 'u', ids, bodies, dates, ttlMs)).filter(Boolean).length;
  }

  async sendAtBlock(
    lane: LaneId,
    blockId: string,
    bodies: readonly Buffer[],
    at: Date,
    ttlMs?: number
  ): Promise<boolean> {
    millis(at);
    return (
      await this.publishLegacy(
        lane,
        'b',
        [blockId],
        bodies,
        bodies.map(() => at),
        ttlMs
      )
    )[0];
  }

  private async claimLegacy(
    lane: LaneId,
    m: Mode,
    limit: number,
    timeout: number,
    shard?: number,
    prev?: object,
    leaseClock?: true
  ): Promise<{ acknowledged: boolean; rows: Delivery[]; clockOffset?: number }> {
    bounded(timeout, MAX_MS);
    bounded(limit, m === 't' ? 10000 : 1000);
    const tokens = Array.from({ length: m === 't' ? limit : 1 }, () => randomUUID());
    const [ack, values, clockOffset]: [number, [Buffer, Buffer][], number?] = await this.legacy('get', {
      lane: String(laneParam(lane)),
      m,
      scheduled: m === m.toUpperCase(),
      limit,
      timeout,
      tokens,
      shard: shard === undefined ? undefined : shardId(shard),
      prev,
      decode: !!this.decoder,
      brief: limit > 1 || undefined,
      leaseClock,
    });
    const rows: Delivery[] = [];
    for (const [info, data] of values) {
      if (info[0] === 123) {
        rows.push([JSON.parse(info.toString()), data]);
        continue;
      }
      // The first full header carries the common deadline. Text rows with
      // a different expiry also arrive in full and never replace the first.
      const first = rows[0]?.[0];
      if (!first || (info[0] !== 48 && info[0] !== 49) ||
          info.length !== (m === 't' ? 73 : first.id ? 37 : 1))
        throw new Error('Invalid legacy delivery header');
      const id = info.length > 1 ? info.toString('ascii', 1, 37) : undefined;
      const r = m === 't' ? info.toString('ascii', 37) : first.r;
      rows.push([{ ...first, id, r, enc: info[0] === 49, i: first.i === undefined ? undefined : first.i + rows.length }, data]);
    }
    return { acknowledged: Boolean(ack), clockOffset, rows };
  }

  private decodeLegacy(j: Job, payload: Buffer) {
    if (j.enc) {
      if (!this.decoder) throw new Error('Compressed message requires a decoder');
      return j.m === 't' ? this.decoder.decodeText(payload.toString()) : this.decoder.decode(payload);
    }
    this.decoder?.checkSize(payload);
    return j.m === 't' ? payload.toString() : payload;
  }

  async turnOne(
    lane: LaneId,
    shard: number,
    scheduled: boolean,
    previous: Ticket | null,
    timeoutMs = DEFAULT_ACK_TIMEOUT_MS
  ): Promise<OneTurn> {
    if (typeof scheduled !== 'boolean') throw new TypeError('Expected boolean scheduled flag');
    const { acknowledged, rows } = await this.claimLegacy(
      lane,
      scheduled ? 'O' : 'o',
      1,
      timeoutMs,
      shardId(shard),
      previous === null ? undefined : messageId('o', previous.eventId, previous.receipt)
    );
    if (!rows.length) return { acknowledged, message: null };
    const [j, data] = rows[0];
    return {
      acknowledged,
      message: {
        ...timing(j),
        eventId: j.id!,
        scheduledAt: date(j.at),
        payload: this.decodeLegacy(j, data) as Buffer,
      },
    };
  }

  private textMessage([j, data]: Delivery): Message {
    return { ...timing(j), eventId: j.id!, payload: this.decodeLegacy(j, data) as string };
  }

  private async textTurn(lane: LaneId, previous: Ticket | null, timeoutMs: number, shard?: number): Promise<Turn> {
    const { acknowledged, rows } = await this.claimLegacy(
      lane,
      't',
      1,
      timeoutMs,
      shard,
      previous === null ? undefined : messageId('t', previous.eventId, previous.receipt)
    );
    return { acknowledged, message: rows.length ? this.textMessage(rows[0]) : null };
  }

  async turn(lane: LaneId, previous: Ticket | null, timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<Turn> {
    return this.textTurn(lane, previous, timeoutMs);
  }

  async turnShard(
    lane: LaneId,
    shard: number,
    previous: Ticket | null,
    timeoutMs = DEFAULT_ACK_TIMEOUT_MS
  ): Promise<Turn> {
    return this.textTurn(lane, previous, timeoutMs, shardId(shard));
  }

  async consume(lane: LaneId, timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<Message | null> {
    return (await this.turn(lane, null, timeoutMs)).message;
  }

  async consumeBatch(lane: LaneId, limit: number, timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<Message[]> {
    const { rows } = await this.claimLegacy(lane, 't', limit, timeoutMs);
    return rows.map((row) => this.textMessage(row));
  }

  private block(rows: Delivery[]): ShardBlock | null {
    if (!rows.length) return null;
    const [j] = rows[0];
    const count = rows.length;
    return {
      ...timing(j),
      blockId: j.b!,
      first: j.i!,
      count,
      shard: j.s,
      scheduledAt: date(j.at),
      eventId(i) {
        checkIndex(i, count);
        return rows[i][0].id ?? null;
      },
      body: (i) => {
        checkIndex(i, count);
        const [meta, data] = rows[i];
        return this.decodeLegacy(meta, data) as Buffer;
      },
    };
  }

  async turnBlockShard(
    lane: LaneId,
    shard: number,
    previous: Block | null,
    options: ShardOptions = {}
  ): Promise<{ acknowledged: boolean; group: ShardBlock | null }> {
    const { scheduled = false, buffered = true, limit = 1, timeoutMs = DEFAULT_ACK_TIMEOUT_MS } = options;
    const { acknowledged, rows } = await this.claimLegacy(
      lane,
      mode(scheduled, buffered),
      limit,
      timeoutMs,
      shardId(shard),
      previous === null ? undefined : range(previous)
    );
    return { acknowledged, group: this.block(rows) };
  }

  async consumeBlock(lane: LaneId, limit = 1000, timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<Block | null> {
    return this.block((await this.claimLegacy(lane, 'b', limit, timeoutMs)).rows);
  }

  async consumeScheduled(
    lane: LaneId,
    limit = this.fastSingle ? 1 : 1000,
    timeoutMs = DEFAULT_ACK_TIMEOUT_MS,
    buffered = true,
    shard?: number
  ): Promise<ScheduledBlock | null> {
    return (await this.turnScheduled(lane, null, limit, timeoutMs, buffered, shard)).group;
  }

  async turnScheduled(
    lane: LaneId,
    previous: ScheduledBlock | null,
    limit = this.fastSingle ? 1 : 1000,
    timeoutMs = DEFAULT_ACK_TIMEOUT_MS,
    buffered = true,
    shard?: number
  ): Promise<ScheduledTurn> {
    const { acknowledged, rows } = await this.claimLegacy(
      lane,
      mode(true, buffered),
      limit,
      timeoutMs,
      shard,
      previous === null ? undefined : range(previous)
    );
    return { acknowledged, group: this.block(rows) as ScheduledBlock | null };
  }

  async scheduleWaitMs(lane: LaneId, buffered = true, shard?: number, maxPollMs = 200): Promise<number> {
    return this.legacy('wait', {
      lane: String(laneParam(lane)),
      m: mode(true, buffered),
      scheduled: true,
      shard: shard === undefined ? undefined : shardId(shard),
      limit: bounded(maxPollMs, 1000),
    });
  }

  async waitScheduled(lane: LaneId, options: ScheduledWaitOptions = {}): Promise<ScheduledBlock | null> {
    const { limit, timeoutMs, buffered, shard, maxPollMs = 200 } = options;
    bounded(maxPollMs, 1000);
    const stop = (this.stopWorkers ??= new AbortController()).signal;
    const linked = options.signal ? linkSignals(options.signal, stop) : null;
    const signal = linked?.signal ?? stop;
    try {
      while (!signal.aborted && !this.closing) {
        const group = await this.consumeScheduled(lane, limit, timeoutMs, buffered, shard);
        if (group || signal.aborted || this.closing) return group;
        const delay = await this.scheduleWaitMs(lane, buffered, shard, maxPollMs);
        try {
          await sleep(Math.max(1, delay), undefined, { signal });
        } catch (error) {
          if (signal.aborted && error instanceof Error && error.name === 'AbortError') return null;
          throw error;
        }
      }
      return null;
    } finally {
      linked?.dispose();
    }
  }

  buffered(lane: LaneId, options: BufferedOptions = {}): BufferedLane {
    return this.makeBuffered(lane, options);
  }

  bufferedAt(lane: LaneId, at: Date, options: BufferedOptions = {}): BufferedLane {
    return this.makeBuffered(lane, options, new Date(millis(at)));
  }

  private makeBuffered(lane: LaneId, options: BufferedOptions, at?: Date) {
    if (this.closing) throw new Error('Queue closed');
    laneParam(lane);
    const ttlMs = options.ttlMs;
    ttl(ttlMs);
    const timeout = bounded(options.timeoutMs ?? DEFAULT_ACK_TIMEOUT_MS, MAX_MS);
    const channel: BufferedLane = new BufferedLane(
      {
        send: (ids, bodies) =>
          this.publishLegacy(lane, 'u', ids, bodies, at && new Array<Date>(ids.length).fill(at), ttlMs, true),
        receive: async (limit) => {
          const { rows, clockOffset } = await this.claimLegacy(lane, at ? 'U' : 'u', limit, timeout, undefined, undefined, true);
          const block = this.block(rows);
          if (!block) return null;
          if (clockOffset === undefined || !Number.isFinite(clockOffset)) throw new Error('Invalid claim clock');
          return { block, deadline: clockOffset + block.ackDueAt.getTime() };
        },
        ackBlock: (block) => this.ackBlock(block),
        settleItem: (block, index, error) => error === undefined
          ? this.ackItem(block, index) : this.failItem(block, index, error),
        settle: async (block, failed) => Boolean(await this.legacy('settle', { block: range(block), failed })),
        // Only active lanes need to participate in flush and close.
        closed: () => !!this.closing,
        attach: () => this.channels.add(channel),
        detach: () => this.channels.delete(channel),
      },
      options,
      this.admission,
      this.decoder
    );
    return channel;
  }

  async ackOne(id: string, receipt: string): Promise<boolean> {
    return Boolean(await this.legacy('settle', { rows: [messageId('o', id, receipt)] }));
  }
  async failOne(id: string, receipt: string, error: string): Promise<boolean> {
    return Boolean(await this.legacy('settle', { rows: [messageId('o', id, receipt)], reason: reason(error) }));
  }
  async ack(eventId: string, receipt: string): Promise<boolean> {
    return Boolean(await this.legacy('settle', { rows: [messageId('t', eventId, receipt)] }));
  }
  async fail(eventId: string, receipt: string, error: string): Promise<boolean> {
    return Boolean(
      await this.legacy('settle', { rows: [messageId('t', eventId, receipt)], reason: reason(error) })
    );
  }

  async ackBatch(ids: readonly string[], receipts: readonly string[]): Promise<number> {
    if (ids.length !== receipts.length) throw new RangeError('Mismatched receipt arrays');
    const unique = new Map<string, string>();
    const n = bounded(ids.length, 10000);
    for (let i = 0; i < n; i++) {
      const { d, r } = messageId('t', ids[i], receipts[i]);
      if (unique.has(d) && unique.get(d) !== r) throw new TypeError('Conflicting receipts for the same ID');
      unique.set(d, r);
    }
    return this.legacy('settle', { rows: Array.from(unique, ([d, r]) => ({ d, r })) });
  }

  async ackBlock(block: Block): Promise<boolean> {
    return Boolean(await this.legacy('settle', { block: range(block) }));
  }
  async ackItem(block: Block, index: number): Promise<boolean> {
    checkIndex(index, block.count);
    return Boolean(await this.legacy('settle', { block: range(block, index) }));
  }
  async failItem(block: Block, index: number, error: string): Promise<boolean> {
    checkIndex(index, block.count);
    return Boolean(await this.legacy('settle', { block: range(block, index), reason: reason(error) }));
  }

  async maintainLegacy(limit = 1000): Promise<number> {
    return this.legacy('tick', { limit: bounded(limit, 5000) });
  }

  async legacyDeadLetters(lane: LaneId, limit = 100): Promise<LegacyDeadLetter[]> {
    const rows: [Buffer, Buffer, Buffer][] = await this.legacy('dead', {
      lane: String(laneParam(lane)),
      limit: bounded(limit, 1000),
    });
    return rows.map(([key, info, data]) => {
      const j: Job = JSON.parse(info.toString());
      return {
        id: key.toString(),
        eventId: j.id ?? null,
        blockId: j.b ?? null,
        index: j.i ?? null,
        reason: j.reason,
        error: j.err ?? null,
        payload: j.reason === 'expired' ? null : this.decodeLegacy(j, data),
        scheduledAt: date(j.at),
        expiresAt: date(j.exp),
        ackDueAt: date(j.due),
        failedAt: new Date(j.failed),
      };
    });
  }

  async discardLegacy(lane: LaneId, id: string): Promise<boolean> {
    if (typeof id !== 'string' || !id) throw new TypeError('Expected dead letter ID');
    return Boolean(await this.legacy('discard', { lane: String(laneParam(lane)), key: id }));
  }
}
