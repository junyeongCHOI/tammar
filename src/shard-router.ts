import { createHash, randomUUID } from 'node:crypto';
import { CommandDeadlines } from './wire.js';
import { checkNamespace, endpoint as parseEndpoint } from './endpoint.js';
import keySlot from 'cluster-key-slot';
import { Engine, GroupReads, assignmentLost, checkGroupRows, lostShard, LOST_SHARD, pollsShard, type ConnectionOptions } from './engine.js';
import { fanoutTicket, type FanoutRoute } from './fanout.js';
import { EVENT_PAGE_BYTES } from './events.js';
import { Assignment, validateAssignment } from './assignment.js';
import type { AutoBatchOptions } from './auto-batch.js';
import { Backoff } from './backoff.js';
import { ShardBudget } from './shard-budget.js';
import { owner, ShardData } from './shard-data.js';
import { DeclaredGroups } from './declared-groups.js';
import { repairShards } from './shard-repair.js';

const edits = new Set([
  'g:retention', 'g:delete', 'g:deleteQuota', 'g:deleteConsumer',
  'g:lane', 'g:quota', 'g:quotas', 'g:create', 'g:rate', 'g:state', 'g:scale', 'g:delay',
  'g:groups', 'g:attach', 'g:detach', 'e:create', 'e:pause', 'e:rate', 'e:filters',
]);

// An error must not start another maintenance cycle while other shards are busy.
export async function finishMaintenance<T>(tasks: Promise<T>[]): Promise<T[]> {
  try {
    return await Promise.all(tasks);
  } catch (error) {
    await Promise.allSettled(tasks);
    throw error;
  }
}

/** Slots in logical shard order. Supply the namespace only with namespaceSlots enabled. */
export function shardSlots(count: number, namespace?: string): number[] {
  if (!Number.isInteger(count) || count < 1 || count > 256) throw new RangeError('Invalid shard count');
  let offset = 0;
  if (namespace !== undefined) {
    checkNamespace(namespace);
    offset = createHash('sha256').update(namespace).digest().readUInt16BE();
  }
  return Array.from({ length: count }, (_, i) => (Math.floor(16384 * (i + 0.5) / count) + offset) % 16384);
}

const tagCache = new Map<string, string[]>();

// CRC16 is linear. A zero-padded prefix XOR a fixed-width suffix gives the
// same slot as hashing their concatenation. Store the first decimal match.
function digitIndex(width: number, first: number) {
  const index = new Uint16Array(16384);
  const end = 10 ** width;
  for (let i = first; i < end; i++) {
    const slot = keySlot(String(i).padStart(width, '0'));
    if (index[slot] === 0) index[slot] = i + 1;
  }
  return index;
}

let digits: Uint16Array[] | undefined;
function tags(name: string, slots: number[]): string[] {
  const key = name + ':' + slots.length + ':' + slots[0];
  const cached = tagCache.get(key);
  if (cached) return cached;
  const tables = digits ??= [digitIndex(1, 0), digitIndex(2, 10), digitIndex(3, 100), digitIndex(3, 0)];
  const base = 'tammar:' + name + '~';
  const result = new Array<string>(slots.length);
  let remaining = slots.length;

  function match(prefix: string, width: number, index: Uint16Array) {
    const offset = keySlot(prefix + '\0'.repeat(width));
    for (let i = 0; i < slots.length; i++) {
      if (result[i] !== undefined) continue;
      const n = index[slots[i] ^ offset];
      if (n) {
        result[i] = prefix + String(n - 1).padStart(width, '0');
        remaining--;
      }
    }
  }

  // Choose the shortest decimal suffix for each target slot.
  for (let width = 1; width <= 3 && remaining; width++) match(base, width, tables[width - 1]);
  for (let prefix = 1; remaining; prefix++) match(base + prefix, 3, tables[3]);
  if (tagCache.size >= 128) tagCache.delete(tagCache.keys().next().value!);
  tagCache.set(key, result);
  return result;
}

function identity(url: string) {
  const endpoint = parseEndpoint(url);
  return endpoint.hostname.toLowerCase() + ':' + (endpoint.port || '6379');
}

const parse = (v: Buffer | null) => v == null ? null : JSON.parse(v.toString());

export class ShardRouter extends ShardData {
  readonly grace: number;
  private readonly nodes: Engine[];
  private readonly pools: Engine[];
  private readonly control: ShardBudget;
  private readonly chunk: number;
  private readonly manifest: string;
  private readonly layout: string;
  private readonly rotate: boolean;
  private readonly pending = new Set<Promise<unknown>>();
  private startup?: Promise<void>;
  readonly declared = new DeclaredGroups((op, params) => this.run(op, params));
  private initialized = false;
  private readonly observations = new GroupReads(keys => this.readGroups(keys));
  private recovery?: Promise<unknown>;
  private repairing?: Promise<void>;
  private readonly idle: Backoff[] = [];
  private closed = false;

  constructor(options: ConnectionOptions & { autoBatch?: boolean | AutoBatchOptions }) {
    super(options.shards!.length, options.readShard, options.autoBatch);
    if (!Array.isArray(options.shards) || options.url !== undefined || options.connectionString !== undefined)
      throw new TypeError('Specify shards as an array instead of a single endpoint');
    validateAssignment(options);
    this.chunk = options.quotaBatchSize ?? 32768;
    if (!Number.isInteger(this.chunk) || this.chunk < 1 || this.chunk > 65536)
      throw new RangeError('Expected quotaBatchSize 1..65536');
    const name = options.namespace ?? 'default';
    checkNamespace(name);
    const { namespaceSlots = false } = options;
    if (typeof namespaceSlots !== 'boolean') throw new TypeError('Expected boolean namespaceSlots');
    const slots = shardSlots(this.shardCount, namespaceSlots ? name : undefined);
    const addresses = Array.from(options.shards, identity);
    const topology = namespaceSlots ? [addresses, slots] : addresses;
    const layout = (namespaceSlots ? 'v2-' : 'v1-') + createHash('sha256').update(JSON.stringify(topology)).digest('hex').slice(0, 24);
    this.manifest = '{tammar:' + name + '}:layout';
    this.layout = layout;
    this.rotate = namespaceSlots;
    const labels = tags(name, slots);
    const pools = new Map<string, Engine>();
    const deadlines = new CommandDeadlines();
    this.nodes = options.shards.map((url, index) => {
      const shared = pools.get(url);
      const owns = options.workerGroup === undefined ? undefined : () => this.active.includes(index);
      const engine = new Engine({ ...options, url }, { index, tag: labels[index], layout, owns }, shared, deadlines);
      if (!shared) pools.set(url, engine);
      return engine;
    });
    this.pools = [...pools.values()];
    this.grace = this.nodes[0].grace;
    this.control = new ShardBudget(this.nodes, namespaceSlots, layout + ':' + name + ':');
    if (options.workerGroup !== undefined) this.assignment = new Assignment(this.nodes[0], this.shardCount, options);
  }

  private async initialize() {
    await this.configure();
    await this.assignment?.refresh();
    this.initialized = true;
  }

  // Data loss can take some shards and leave others. Only a namespace without any configuration starts empty.
  private async configure() {
    const manifests = (value?: string) => Promise.all(this.pools.map((node) => node.manifest(this.manifest, value)));
    const read = () => Promise.all(this.nodes.map((node) => node.revision()));
    const layouts = await manifests();
    let revisions = await read();
    if (revisions.some((row) => !row)) {
      // Older clients create missing shards while the layout is marked as unfinished.
      if (revisions.every((row) => !row)) await manifests('+' + this.layout);
      await repairShards(this.nodes, revisions, this.layout, this.rotate);
      revisions = await read();
    }
    if (layouts.some((value) => value !== this.layout)) await manifests(this.layout);
    const seq = revisions[0]?.seq;
    if (revisions.some((row) => !row || row.pending || !row.active || row.done !== seq)) await this.recover('startup');
  }

  // The caller sends a refused call again once its shard is repaired.
  private async repair(error: unknown) {
    if (!lostShard(error)) throw error;
    try {
      await (this.repairing ??= this.configure().finally(() => { this.repairing = undefined; }));
    } catch (cause) {
      throw new Error('Missing shard configuration', { cause });
    }
  }

  private async change(request: Parameters<ShardBudget['change']>[0]) {
    for (let resent = false;;) {
      try { return await this.control.change(request); }
      catch (error) {
        if (!resent && await this.declared.recover(error)) resent = true;
        else await this.repair(error);
      }
    }
  }

  async refreshAssignment(): Promise<void> {
    if (this.closed) throw new Error('Queue closed');
    await this.ready();
    await this.assignment?.refresh();
  }

  private async recover(mode: 'startup' | 'retry') {
    // Startup needs a stable revision. A blocked call rechecks its own gate after one pass.
    do {
      const head = await this.nodes[0].revision();
      if (!head) throw new Error(LOST_SHARD);
      if (head.pending) {
        await this.control.change();
        continue;
      }
      const rows = await Promise.all(this.nodes.map((node) => node.revision()));
      if (rows.every((r) => r?.active && r.done === head.seq)) return;
      if (rows.some((r) => !r)) throw new Error(LOST_SHARD);
      if ((await this.nodes[0].revision())?.seq !== head.seq) continue;
      throw new Error('Shard revisions diverged. Restore a consistent snapshot.');
    } while (mode === 'startup');
  }

  private ready() {
    return this.startup ??= this.initialize().catch((error) => {
      this.startup = undefined;
      throw error;
    });
  }

  async warmup() {
    if (this.closed) throw new Error('Queue closed');
    await Promise.all(this.pools.map((node) => node.warmup()));
    await this.ready();
  }

  offer(route: string, id: string, signature: string, kind: string, encoded: boolean, body: Buffer, at: number | false) {
    if (this.closed) throw new Error('Queue closed');
    this.observations.flush();
    const node = this.nodes[owner(id, this.shardCount)];
    if (this.initialized) return node.offer(route, id, signature, kind, encoded, body, at);
    const snapshot = encoded ? body : Buffer.from(body);
    return this.ready().then(() => node.offer(route, id, signature, kind, encoded, snapshot, at));
  }

  async turn(route: string, previous: string, next: string, worker: string) {
    if (this.closed) throw new Error('Queue closed');
    if (!this.initialized) await this.ready();
    this.observations.flush();
    const active = this.active;
    const count = active.length;
    const offset = previous ? active.indexOf(this.receiptOwner(previous)) : this.nextOffset(count);
    // The ordinary claim settles a handed-off receipt with limit zero.
    if (offset < 0) return { row: -4, seed: next, acknowledged: false };
    if (!count) return { row: 0, seed: next, acknowledged: false };
    const suffix = next.slice(2);
    let seed = this.tags[active[offset]] + suffix;
    let row = await this.nodes[active[offset]].turn(route, previous, seed, worker);
    const acknowledged = !!previous && (row === 0 || Buffer.isBuffer(row));
    if (row !== 0) return { row, seed, acknowledged };
    for await (const shard of this.dueShards(active, offset, route)) {
      seed = this.tags[shard] + suffix;
      row = await this.nodes[shard].turn(route, '', seed, worker);
      if (row !== 0) return { row, seed, acknowledged };
    }
    return { row: 0, seed: next, acknowledged };
  }

  async fanout(route: FanoutRoute, previous: string, worker: string) {
    if (this.closed) throw new Error('Queue closed');
    if (!this.initialized) await this.ready();
    this.observations.flush();
    const active = this.active;
    const count = active.length;
    const owner = previous ? this.receiptOwner(previous) : -1;
    const offset = previous ? active.indexOf(owner) : this.nextOffset(count);
    if (offset < 0) {
      const row = await this.local(owner, 'e:fanout', { ...route, previous, force: true });
      return { row, acknowledged: row === 1, ticket: undefined };
    }
    if (!count) return { row: 0, acknowledged: false, ticket: undefined };
    const poll = async (shard: number, prior: string) => {
      const ticket = fanoutTicket(route.groups.length, shard);
      let row = await this.nodes[shard].turn(route.who, prior, ticket.token, worker, 2);
      if (row === -1 || row === -4)
        row = await this.local(shard, 'e:fanout', { ...route, previous: prior || undefined, force: row === -4 });
      return { row, ticket };
    };
    const first = await poll(active[offset], previous);
    const acknowledged = !!previous && (first.row === 0 || first.row === 1 || Buffer.isBuffer(first.row));
    if (first.row !== 0) return { ...first, acknowledged };
    for await (const shard of this.dueShards(active, offset, route.who)) {
      const next = await poll(shard, '');
      if (next.row !== 0) return { ...next, acknowledged };
    }
    return { ...first, acknowledged };
  }

  protected mayClaim(shard: number, route: string, subscription?: string) {
    return this.nodes[shard].mayClaim(route, subscription);
  }

  protected async local(
    shard: number, op: string, params: any, bodies: Buffer[] = [], indexes: string[] = []
  ): Promise<any> {
    let transferred = false;
    let rechecked = false;
    let resent = false;
    const previous = params.prev || params.previous;
    // Let one local edit finish before encoding the next write. Other clients still use the store gate.
    if (op === 'e:pack' || op === 'e:publish') {
      const edit = this.control.writeBarrier;
      if (edit) await edit;
    }
    for (;;) {
      // Ownership can change while waiting for a fence or borrowed quota. ACKs remain routable.
      if (this.assignment && pollsShard(op) && !this.active.includes(shard)) {
        if ((op === 'e:claim' && params.previous) || (op === 'l:get' && params.prev)) {
          params = { ...params, limit: 0 };
        } else {
          if (op === 'l:get') return [previous ? 1 : 0, []];
          if ((op === 'e:pages' || op === 'e:claim') && params.ids) return -4;
          if (params.pages) return this.local(shard, 'e:jointAck', { groups: params.groups, pages: params.pages });
          return [];
        }
      }
      let result;
      try {
        result = await this.nodes[shard].run(op, params, bodies, indexes);
        if (result === -8) {
          await (this.control.barrier ?? (this.recovery ??= this.recover('retry').finally(() => { this.recovery = undefined; })));
          continue;
        }
      } catch (error) {
        if (!resent && await this.declared.recover(error)) resent = true;
        else await this.repair(error);
        continue;
      }
      if (result === assignmentLost) continue;
      if (result === -10 && op === 'e:claim' && !params.rebalanced) {
        // A peer started a refill on this shard. The preceding ACK is already durable.
        await this.control.waitForRefill(shard);
        params = { ...params, rebalanced: true, previous: undefined };
        delete params.ids;
        delete params.expected;
        continue;
      }
      if (result !== -7) {
        if (transferred && previous && op === 'l:get') result[0] = 1;
        return result;
      }
      if (transferred) return op === 'e:joint' ? -4 : op === 'l:get' ? [previous ? 1 : 0, []] : [];
      transferred = true;
      // The script already accepted the preceding ACK before checking limits.
      params = { ...params, rebalanced: true, previous: undefined, prev: undefined, pages: undefined, expected: undefined };
      if (op === 'e:claim') delete params.ids;
      const groups = op === 'e:joint' ? params.groups : undefined;
      // A single fanout can cost more than an entire transfer quantum.
      for (let pass = 0; pass < (groups?.length ?? 1); pass++) {
        const result = await this.change({
          id: randomUUID(), op: 'm:credit',
          params: { lane: params.lane, name: params.name, groups, target: shard, chunk: this.chunk,
            required: params.limit, scheduled: op === 'e:claim' ? !!params.scheduled : undefined,
            rechecked: rechecked || undefined },
        });
        if (result === 'recheck') {
          rechecked = true;
          transferred = false;
        }
        if (result !== 'more') break;
      }
    }
  }

  // A fixed readShard limits polling only. Worker assignments also scope maintenance.
  // The timer passes its interval and visits a quiet shard less often.
  async maintainAssigned(intervalMs?: number): Promise<void> {
    await this.ready();
    this.observations.flush();
    this.writes?.flush();
    const shards = this.assignment ? this.active : this.nodes.map((_, i) => i);
    await finishMaintenance(shards.map(async index => {
      const idle = intervalMs ? this.idle[index] ??= new Backoff(intervalMs) : undefined;
      if (idle?.resting) return;
      const [due, nextMs] = await this.nodes[index].deadline();
      if (due) idle?.reset();
      else idle?.rest(nextMs);
      if (this.assignment && shards !== this.active) return;
      const tasks: Promise<unknown>[] = [];
      if (due & 1) tasks.push(this.sweepAssigned(index, shards));
      if (due & 2) tasks.push(this.local(index, 'g:maintain', { limit: 256, background: true }));
      if (due & 4) tasks.push(this.local(index, 'l:tick', { limit: 1000 }, [], ['legacy:ready', 'legacy:dead']));
      await finishMaintenance(tasks);
    }));
  }

  private async sweepAssigned(index: number, shards: readonly number[]): Promise<void> {
    for (let work = 0; work < 2048;) {
      if (this.assignment && shards !== this.active) break;
      const n = await this.local(index, 'e:sweep', { limit: 256 });
      if (n < 256) break;
      work += n;
    }
  }

  private async sweepShard(shard: number, limit: number): Promise<number> {
    const key = 'sweep|' + shard;
    const quiet = this.quiet.has(key);
    if (quiet && !await this.nodes[shard].maySweep()) return 0;
    const count = await this.local(shard, 'e:sweep', { limit });
    this.quiet.ran(key, count > 0, quiet);
    return count;
  }

  // Follow full pages only. The server may stop at 256 costly deliveries.
  private async sweep(shards: number[], limit: number): Promise<number> {
    let count = 0;
    while (count < limit && shards.length) {
      const step = Math.min(1024, limit - count);
      const counts = await finishMaintenance(shards.map(i => this.sweepShard(i, step)));
      let live = 0;
      for (let i = 0; i < counts.length; i++) {
        count += counts[i];
        if (counts[i] >= Math.min(256, step)) shards[live++] = shards[i];
      }
      shards.length = live;
    }
    return count;
  }

  // Only the primary sends policies. Never sum counts across a configuration change.
  private async readGroups(keys: string[], retry = true): Promise<unknown[]> {
    const replies = await Promise.all(this.nodes.map((_, i) => this.local(i, 'g:info', { keys, totals: i > 0 })));
    const rows = replies.map(row => {
      checkGroupRows(row, keys.length + 1);
      return row;
    });
    const revision = rows[0][keys.length];
    if (!revision || rows.some(row => !row[keys.length]?.equals(revision))) {
      if (retry) return this.readGroups(keys, false);
      throw new Error('Group configuration changed during the read. Retry the status check.');
    }
    return keys.map((_, i) => {
      const policy = parse(rows[0][i]);
      let used = policy ? BigInt(policy.used) : 0n;
      for (let j = 1; j < rows.length; j++) {
        const count = rows[j][i];
        if ((count === null) !== (policy === null))
          throw new Error('Group configuration differs across shards. Retry the status check.');
        if (count) used += BigInt(count.toString());
      }
      if (policy) policy.used = used;
      return policy;
    });
  }

  private async route(op: string, p: any, bodies: Buffer[], indexes: string[]) {
    if (!this.initialized) await this.ready();
    if (op !== 'e:pack') this.writes?.flush();
    if (op === 'g:info') return this.observations.get(p.key);
    this.observations.flush();
    if (edits.has(op)) {
      const reply = await this.change({ id: randomUUID(), op, params: p });
      return Buffer.from(reply!);
    }
    const all = () => Promise.all(this.nodes.map((_, i) => this.local(i, op, p, bodies, indexes)));
    switch (op) {
      case 'r:chunk': case 'r:stage': case 'r:cancel':
      case 'r:next': case 'r:release': case 'r:policy': case 'r:due': case 'r:defer': case 'r:deleted':
      case 'e:retire': case 'l:retire': case 'e:restore':
      case 'p:lease': case 'p:scan': case 'p:sources': case 'p:bodies': case 'p:names': case 'p:pages': case 'p:restores': case 'p:progress':
        return this.local(p.shard, op, p, bodies, indexes);
      case 'g:maintain':
        return (await all()).find(Boolean) ?? null;
      case 'g:sleep': {
        // Membership is replicated. Report the slowest shard without summing its lanes.
        const replies = await all();
        let index = 0;
        let slow = parse(replies[0]);
        for (let i = 1; i < replies.length; i++) {
          const row = parse(replies[i]);
          if (row?.state !== slow?.state || row?.lanes !== slow?.lanes || row?.afterSeconds !== slow?.afterSeconds)
            throw new Error('Group configuration differs across shards. Retry the status check.');
          if (row && (row.pending > slow.pending || (row.phase === 'PAUSED' && slow.phase === 'HIBERNATED'))) {
            slow = row;
            index = i;
          }
        }
        return replies[index];
      }
      case 'e:born':
      case 'g:members':
      case 'g:list':
        return this.local(0, op, p);
      case 'e:stats': {
        const total: Record<string, number> = {};
        for (const row of (await all()).map(parse)) {
          for (const key of Object.keys(row)) total[key] = (total[key] ?? 0) + row[key];
        }
        return Buffer.from(JSON.stringify(total));
      }
      case 'e:sweep':
        return this.sweep(this.nodes.map((_, i) => i), p.limit);
      case 'l:tick':
        return (await all()).reduce((a, b) => a + b, 0);
      case 'e:dead': {
        if (this.nodes.length === 1) return this.local(0, op, p);
        // Merge lightweight headers first so the byte budget spans all shards.
        type Entry = [string, number, number];
        const newest: { owner: number; key: string; at: number; bytes: number }[] = [];
        for (let start = 0; start < this.nodes.length; start += 16) {
          const heads = await Promise.all(this.nodes.slice(start, start + 16).map((_, j) =>
            this.local(start + j, op, { ...p, peek: true })));
          for (const [j, head] of heads.entries()) {
            const rows: Entry[] = parse(head);
            for (const [key, at, bytes] of rows) newest.push({ owner: start + j, key, at, bytes });
          }
          // The index order, so that the last letter of a page continues every shard.
          newest.sort((a, b) => a.key < b.key ? 1 : -1);
          if (newest.length > p.limit) newest.length = p.limit;
        }
        const pages = new Map<number, { keys: string[]; budget: number }>();
        let remaining = EVENT_PAGE_BYTES;
        for (const { owner, key, bytes } of newest) {
          if (bytes > remaining && pages.size) break;
          let page = pages.get(owner);
          if (!page) pages.set(owner, page = { keys: [], budget: 0 });
          page.keys.push(key);
          page.budget += bytes;
          remaining -= bytes;
        }
        // Decode each page once in Queue, then merge by failure time.
        return Promise.all(Array.from(pages, ([i, page]) => this.local(i, op, { ...p, ...page })));
      }
      default:
        return this.runData(op, p, bodies, indexes);
    }
  }

  async run(op: string, params: object, bodies: Buffer[] = [], indexes: string[] = []): Promise<any> {
    if (this.closed) throw new Error('Queue closed');
    const job = this.route(op, params, bodies, indexes);
    this.pending.add(job);
    try { return await job; }
    finally { this.pending.delete(job); }
  }

  async json(op: string, params: object, indexes: string[] = []): Promise<any> {
    const data = await this.run(op, params, [], indexes);
    return op === 'g:info' ? data : parse(data);
  }

  async close() {
    this.closed = true;
    await Promise.allSettled(this.pending);
    try { await this.assignment?.close(); }
    finally { await Promise.all(this.pools.map((node) => node.close())); }
  }
}
