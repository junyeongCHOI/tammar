import type { AutoBatchOptions } from './auto-batch.js';
import { PackedWrites } from './packed-writes.js';
import type { Assignment } from './assignment.js';
import { randomBytes, randomUUID } from 'node:crypto';
import { normalizedUuid } from './arrays.js';
import { native } from './native.js';

function checkCount(count: number): void {
  if (!Number.isInteger(count) || count < 1 || count > 256)
    throw new RangeError('Expected 1..256 shards');
}

// Canonical ASCII hex digits carry 0..9 in their low nibble, letters carry 1..6.
function digit(code: number) {
  return (code & 15) + 9 * (code >>> 6);
}

/** Route canonical IDs independently of lane, delivery time and batch order. */
export function owner(id: string, count: number): number {
  if (count === 1) return 0;
  const end = id.length;
  if ((count & (count - 1)) === 0) {
    let value = digit(id.charCodeAt(end - 1));
    if (count > 16) value |= digit(id.charCodeAt(end - 2)) << 4;
    return value & (count - 1);
  }
  let suffix = 0;
  for (let i = end - 8; i < end; i++) suffix = (suffix << 4) | digit(id.charCodeAt(i));
  return (suffix >>> 0) % count;
}

// The low byte is the shard. Bit 8 requests case normalization. On Bun,
// checking one ID in JS is cheaper than crossing Node-API for every event.
export const routeId = (process.versions.bun ? undefined : native?.routeId) ?? ((id: string, count: number) => {
  const lower = normalizedUuid(id);
  return owner(lower, count) | (id === lower ? 0 : 256);
});

export function shardIndex(id: string, count: number): number {
  checkCount(count);
  return routeId(id, count) & 255;
}

/** Generate a new UUIDv4 on one shard, keeping the version and variant bits. */
export function generateShardId(index: number, count: number): string {
  checkCount(count);
  if (!Number.isInteger(index) || index < 0 || index >= count) throw new RangeError('Invalid shard index');
  const id = randomUUID();
  const suffix = Number.parseInt(id.slice(-8), 16);
  const routed = suffix - (suffix % count) + index;
  return id.slice(0, -8) + (routed > 0xffffffff ? routed - count : routed).toString(16).padStart(8, '0');
}

const hexPair = Uint16Array.from({ length: 256 }, (_, byte) => {
  const pair = byte.toString(16).padStart(2, '0');
  return pair.charCodeAt(0) | (pair.charCodeAt(1) << 8);
});

/** Fill many UUIDs from one CSPRNG read. Only the routing suffix is constrained. */
export function batchIds(index: number, width: number, count: number): string[] {
  if (count === 1) return [width === 1 ? randomUUID() : generateShardId(index, width)];
  const bytes = randomBytes(16 * count);
  const ascii = Buffer.allocUnsafe(36);
  ascii[8] = ascii[13] = ascii[18] = ascii[23] = 45;
  const ids = new Array<string>(count);
  const powerOfTwo = (width & (width - 1)) === 0;
  for (let i = 0, pos = 0; i < count; i++, pos += 16) {
    bytes[pos + 6] = (bytes[pos + 6] & 15) | 64;
    bytes[pos + 8] = (bytes[pos + 8] & 63) | 128;
    if (powerOfTwo) bytes[pos + 15] = (bytes[pos + 15] & ~(width - 1)) | index;
    else {
      const suffix = bytes.readUInt32BE(pos + 12);
      const routed = suffix - suffix % width + index;
      bytes.writeUInt32BE(routed > 0xffffffff ? routed - width : routed, pos + 12);
    }
    for (let j = 0, at = 0; j < 16; j++, at += 2) {
      if (j === 4 || j === 6 || j === 8 || j === 10) at++;
      const pair = hexPair[bytes[pos + j]];
      ascii[at] = pair;
      ascii[at + 1] = pair >>> 8;
    }
    ids[i] = ascii.toString('latin1');
  }
  return ids;
}

// Keep the common single-shard batch intact.
export function partition<T>(items: readonly T[], route: (item: T) => number): Map<number, number[]> | undefined {
  if (items.length < 2) return;
  const first = route(items[0]);
  let groups: Map<number, number[]> | undefined;
  for (let i = 1; i < items.length; i++) {
    const shard = route(items[i]);
    if (!groups) {
      if (shard === first) continue;
      groups = new Map([[first, Array.from({ length: i }, (_, j) => j)]]);
    }
    const group = groups.get(shard);
    if (group) group.push(i);
    else groups.set(shard, [i]);
  }
  return groups;
}

/** Wait for all writes, including those that outlive an error on another shard. */
export async function scatter<T>(shards: number[], send: (shard: number) => Promise<T>): Promise<T[]> {
  const results = await Promise.allSettled(shards.map(async (shard) => send(shard)));
  const errors: Error[] = [];
  const values: T[] = [];
  for (const [i, result] of results.entries()) {
    if (result.status === 'fulfilled') values.push(result.value);
    else errors.push(new Error('Request failed on shard ' + shards[i], { cause: result.reason }));
  }
  if (errors.length) throw new AggregateError(errors, 'Some shards may have committed. Check before retrying.');
  return values;
}

type LegacyPublication = { d: string };
type DeadRow = [Buffer, Buffer, Buffer];

export abstract class ShardData {
  protected assignment?: Assignment;
  private readonly initial: number[];
  private cursor = 0;
  private probe = 0;
  private recentWrite?: { lane: string; scheduled: boolean; shard: number };
  private hinted = 0;
  private readonly jointTurns = new Map<string, number>();
  private readonly idleDispatch: number[] = [];
  private spread = 0;
  private readonly empty: {
    issued: number;
    lane: string;
    name: string;
    scheduled: boolean;
    decode: boolean;
    limit: number;
  }[] = [];
  protected readonly tags: string[];

  protected readonly writes?: PackedWrites;

  constructor(readonly shardCount: number, readonly readShard?: number, autoBatch?: boolean | AutoBatchOptions) {
    checkCount(shardCount);
    if (autoBatch !== false)
      this.writes = new PackedWrites(autoBatch, (shard, p, bodies) => this.local(shard, 'e:pack', p, bodies));
    if (readShard !== undefined && (!Number.isInteger(readShard) || readShard < 0 || readShard >= shardCount))
      throw new RangeError('Invalid readShard');
    this.initial = readShard === undefined ? Array.from({ length: shardCount }, (_, i) => i) : [readShard];
    this.tags = Array.from({ length: shardCount }, (_, i) => i.toString(16).padStart(2, '0'));
  }

  protected get active(): readonly number[] {
    return this.assignment?.active ?? this.initial;
  }

  assignedShards(): number[] {
    return this.active.slice();
  }

  protected abstract local(
    shard: number,
    op: string,
    params: any,
    bodies?: Buffer[],
    indexes?: string[]
  ): Promise<any>;

  protected receiptOwner(receipt: string): number {
    return Number.parseInt(receipt.slice(0, 2), 16) % this.shardCount;
  }

  protected nextOffset(count: number): number {
    if (count < 2) return 0;
    const offset = this.cursor % count;
    this.cursor = (offset + 1) % count;
    return offset;
  }

  // Interleaved lanes and delivery modes must not spend each other's turns.
  private jointOffset(prior: number, count: number, lane: string, scheduled: boolean) {
    if (count < 2) return 0;
    const key = scheduled ? 's' + lane : lane;
    const turns = this.jointTurns.get(key) ?? 0;
    if (turns === 7 || (!turns && this.jointTurns.size >= 4096)) {
      this.jointTurns.delete(key);
      return (prior + 1) % count;
    }
    this.jointTurns.set(key, turns + 1);
    return prior;
  }

  protected retryShift(count: number): number {
    return this.assignment ? this.spread++ % (count - 1) : 0;
  }

  // Try a confirmed local write once. Reserve regular turns for other producers.
  private readOffset(active: readonly number[], p: any) {
    const hint = this.recentWrite;
    if (hint && p.limit === 1 && p.lane === hint.lane && p.scheduled === hint.scheduled) {
      this.recentWrite = undefined;
      const offset = active.indexOf(hint.shard);
      if (offset >= 0 && (++this.hinted & 7)) return offset;
    }
    return this.nextOffset(active.length);
  }

  private async read(op: string, p: any, indexes: string[]): Promise<any> {
    const events = op === 'e:claim';
    const previous = events ? p.previous : p.prev?.r;
    const active = this.active;
    const count = active.length;
    const first = previous ? this.receiptOwner(previous) : -1;
    const offset = previous ? active.indexOf(first) : events ? this.readOffset(active, p) : this.nextOffset(count);
    // A handed-off receipt can still be acknowledged, but cannot admit more work.
    const settleOnly = offset < 0;
    if (!count && !previous) return events ? [] : [0, []];
    const start = this.probe;
    const rotating = events && count > 1 && !settleOnly;
    const probes = settleOnly ? 1 : count;
    let shift = 0;
    const seed = events ? p.seed.slice(2) : '';
    for (let i = 0; ; i++) {
      if (i && this.assignment && active !== this.active) return events ? [] : [previous ? 1 : 0, []];
      // Spread concurrent retries instead of walking the same empty slots together.
      if (i === 1 && rotating) shift = this.retryShift(count);
      const distance = i && shift ? 1 + (shift + i - 1) % (count - 1) : i;
      const shard = settleOnly ? first : active[(offset + distance) % count];
      if (rotating && i > 0) {
        const last = this.empty[shard];
        if (last && last.issued > start && last.lane === p.lane && last.name === p.name &&
            last.scheduled === p.scheduled && last.decode === p.decode && last.limit === p.limit) {
          if (i + 1 === count) return [];
          continue;
        }
      }
      const tag = this.tags[shard];
      // The claim parameters belong to this call. Probes run sequentially.
      const request = events ? p : { ...p, tokens: p.tokens.map((token: string) => tag + token.slice(2)) };
      if (events) request.seed = tag + seed;
      if (previous && i > 0) {
        if (events) request.previous = undefined;
        else request.prev = undefined;
      }
      if (settleOnly) request.limit = 0;
      const issued = rotating ? ++this.probe : 0;
      const rows = await this.local(shard, op, request, [], indexes);
      if (rows === -1 && events) return rows;
      if (rotating && rows && !rows.length && (!request.previous || request.decode)) {
        this.empty[shard] = {
          issued, lane: p.lane, name: p.name, scheduled: p.scheduled, decode: p.decode, limit: p.limit,
        };
      }
      if (previous && i === 0 && (events ? rows === null : rows[0] !== 1)) return rows;
      if (previous && i > 0 && !events) rows[0] = 1;
      if (i + 1 === probes || (events ? rows.length : rows[1].length)) return rows;
    }
  }

  private async putLegacy(p: any, bodies: Buffer[], indexes: string[]): Promise<number[]> {
    const rows: LegacyPublication[] = p.rows;
    const route = (row: LegacyPublication) => owner(row.d, this.shardCount);
    const groups = p.fixed ? undefined : partition(rows, route);
    if (!groups) return this.local(route(p.fixed ?? rows[0]), 'l:put', p, bodies, indexes);
    const shards = [...groups.keys()];
    const requests = new Map(shards.map((shard) => {
      const indices = groups.get(shard)!;
      return [shard, { ...p, rows: indices.map((i) => rows[i]) }];
    }));
    await Promise.all(shards.map((shard) =>
      this.local(shard, 'l:put', { ...requests.get(shard), validateOnly: true }, [], indexes)
    ));
    const mask = new Array<number>(rows.length);
    await scatter(shards, async (shard) => {
      const indices = groups.get(shard)!;
      const added = await this.local(shard, 'l:put', requests.get(shard), indices.map((i) => bodies[i]), indexes);
      for (let i = 0; i < indices.length; i++) mask[indices[i]] = added[i];
    });
    return mask;
  }

  private async settle<T>(
    op: string, p: any, field: 'ids' | 'rows', route: (item: T) => number, indexes: string[]
  ): Promise<number> {
    const items: T[] = p[field];
    const groups = partition(items, route);
    if (!groups) return this.local(route(items[0]), op, p, [], indexes);
    const values = await scatter([...groups.keys()], (shard) =>
      this.local(shard, op, { ...p, [field]: groups.get(shard)!.map((i) => items[i]) }, [], indexes)
    );
    return values.reduce((total, value) => total + value, 0);
  }

  protected async runData(op: string, p: any, bodies: Buffer[], indexes: string[]): Promise<any> {
    switch (op) {
      case 'e:publish':
      case 'e:pack': {
        const id = op === 'e:pack' ? p.ids[0] : p.items[0][0];
        const shard = owner(id, this.shardCount);
        if (this.writes) {
          if (op === 'e:pack' && !p.restore) return this.writes.run(shard, p, bodies);
          this.writes.beforeDirect(shard, !!p.validateOnly);
        }
        const result = await this.local(shard, op, p, bodies, indexes);
        if (!this.writes && op === 'e:publish' && !p.validateOnly && p.items.length === 1 &&
            result[0] === 1 && this.active.length > 1) {
          this.recentWrite = { lane: p.lane, scheduled: p.items[0][3] !== false, shard };
        }
        return result;
      }
      case 'e:ready': {
        const active = this.active;
        if (p.readShard !== undefined)
          return active.includes(p.readShard) ? [[p.readShard, await this.local(p.readShard, op, p)]] : [];
        // A shared cursor could skip the same lanes forever when callers alternate groups.
        const pages: [number, number[]][] = [];
        for (let i = 0; i < active.length; i += 16) {
          const shards = active.slice(i, i + 16);
          const replies = await scatter(shards, shard => this.local(shard, op, p));
          for (let j = 0; j < shards.length; j++) {
            if (replies[j].length) pages.push([shards[j], replies[j]]);
          }
        }
        return pages;
      }
      case 'e:dispatch':
      case 'e:joint': {
        const dispatch = op === 'e:dispatch';
        const fixed = p.readShard;
        if (fixed !== undefined) p.readShard = undefined;
        const active = this.active;
        const count = fixed === undefined ? active.length : active.includes(fixed) ? 1 : 0;
        const owner = p.pages ? this.receiptOwner(p.pages[0][2][0]) : -1;
        const prior = !dispatch && owner >= 0 ? active.indexOf(owner) : -1;
        const offset = prior < 0 ? this.nextOffset(count) : this.jointOffset(prior, count, p.lane, p.scheduled);
        const first = fixed ?? active[offset];
        if (p.pages && (!count || owner !== first)) {
          // Settle on the original owner even when its assignment has expired.
          const n = await this.local(owner, 'e:jointAck', { groups: p.groups, pages: p.pages });
          if (n !== p.expected) return n;
          p.pages = p.expected = undefined;
        }
        const rotating = dispatch && count > 1;
        const start = this.probe;
        let fallback = false;
        for (let i = 0; i < count; i++) {
          if (i && this.assignment && active !== this.active) break;
          const shard = i ? active[(offset + i) % count] : first;
          // Only an empty scan issued after this poll began can cover a retry.
          if (rotating && i && this.idleDispatch[shard] > start) continue;
          const issued = rotating ? ++this.probe : 0;
          p.seed = this.tags[shard] + p.seed.slice(2);
          const page = await this.local(shard, op, p, [], indexes);
          if (p.pages) {
            // A short ACK claims nothing. Its count can be partial for several blocks.
            if (typeof page === 'number' && (dispatch || page >= 0)) return page;
            p.pages = p.expected = undefined;
          }
          if (page === -11 && p.probe && count === 1) return page;
          if (rotating && Array.isArray(page) && !page.length) this.idleDispatch[shard] = issued;
          if (op === 'e:dispatch' && page[0]?.[2] === -7) {
            if (this.assignment && !this.active.includes(shard)) break;
            const route = page[0];
            const request = { ...p, pages: undefined, expected: undefined, lane: route[0].toString(), scheduled: !!route[1] };
            route[2] = await this.local(shard, 'e:joint', request, [], indexes);
          }
          if (page === -4) fallback = true;
          else if (page.length) return page;
        }
        return fallback ? -4 : [];
      }
      case 'e:pages':
      case 'e:claim':
        if (p.readShard !== undefined) {
          if (!this.active.includes(p.readShard)) return p.ids ? -4 : [];
          p.seed = this.tags[p.readShard] + p.seed.slice(2);
          return this.local(p.readShard, op, p);
        }
        return this.read(op, p, indexes);
      case 'l:get':
        return this.read(op, p, indexes);
      case 'e:acks':
        return this.local(this.receiptOwner(p.ids[0]), op, p);
      case 'e:jointAck':
      case 'e:ack':
      case 'e:fail':
        if (p.pages) return this.local(this.receiptOwner(p.pages[0][2][0]), op, p, [], indexes);
        return this.settle(op, p, 'ids', (id: string) => this.receiptOwner(id), indexes);
      case 'e:redrive':
      case 'e:discard':
        return this.settle(op, p, 'ids', (id: string) => owner(id, this.shardCount), indexes);
      case 'l:put':
        return this.putLegacy(p, bodies, indexes);
      case 'l:settle':
        if (p.block) return this.local(this.receiptOwner(p.block.r), op, p, [], indexes);
        return this.settle(op, p, 'rows', (row: { r: string }) => this.receiptOwner(row.r), indexes);
      case 'l:wait': {
        const active = this.active;
        if (!active.length) return p.limit;
        if (active.length === 1) return this.local(active[0], op, p, [], indexes);
        return Math.min(...await Promise.all(active.map((i) => this.local(i, op, p, [], indexes))));
      }
      case 'l:dead': {
        const pages: DeadRow[][] = await Promise.all(this.tags.map((_, i) => this.local(i, op, p, [], indexes)));
        const rows = pages.flatMap((page, shard) => page.map((row) => ({ row, shard })));
        rows.sort((a, b) => a.row[0].compare(b.row[0]));
        return rows.slice(0, p.limit).map(({ row, shard }) => [Buffer.from(shard + ':' + row[0]), row[1], row[2]]);
      }
      case 'l:discard': {
        const parts = /^(\d{1,3}):(.+)$/.exec(p.key);
        if (!parts || Number(parts[1]) >= this.shardCount) return 0;
        return this.local(Number(parts[1]), op, { ...p, key: parts[2] }, [], indexes);
      }
      default:
        throw new Error('Unknown sharded operation');
    }
  }
}
