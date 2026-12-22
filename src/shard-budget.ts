import { setTimeout as wait } from 'node:timers/promises';
import { createHash } from 'node:crypto';
import { MAX_FANOUT } from './fanout.js';
import type { Engine } from './engine.js';

interface Policy {
  index?: number;
  key: string;
  consumer: boolean;
  capacity?: string | false;
  seconds: number;
  start?: number;
  used: string;
  hold?: number;
  fair?: string;
}

interface Change {
  op: string;
  params: Record<string, any>;
  id: string;
}

interface PendingEdits {
  scope: 'lane' | 'policy' | 'consumer';
  statesOnly: boolean;
  targets: Set<string>;
  edits: Change[];
  results: Promise<string[]>;
}

// Wake local contenders on settlement. Only the store can authorize a claim.
const refills = new Map<string, Promise<void>>();

const subscriptionEdits = new Set(['e:create', 'e:pause', 'e:filters', 'e:rate']);
const policyEdits = new Set(['g:create', 'g:quota', 'g:rate', 'g:delay', 'g:scale']);
const laneEdits = new Set(['g:lane', 'g:groups', 'g:quotas', 'g:attach', 'g:detach']);

interface Transfer {
  key: string;
  consumer: boolean;
  start: number;
  units: number;
  empty?: boolean;
  more?: boolean;
}

interface Quote {
  needs?: Transfer[];
  donor?: number;
}

interface Snapshot {
  now: number;
  policies: Policy[];
  ready?: boolean;
  blocked?: string;
  removal?: string;
  retention?: string;
}

interface Adjustment {
  key: string;
  consumer: boolean;
  start?: number;
  used: string;
  credit?: string;
  jointMax?: number;
  slice?: string;
  hold?: number;
}

const sum = (values: bigint[]) => values.reduce((a, b) => a + b, 0n);
const nonnegative = (value: bigint) => value < 0n ? 0n : value;

// Distribute remainder permits without changing the sum or event ownership.
// The donor hint in m:quote uses the same policy identity and hash prefix.
export function origin(name: string | Buffer, count: number) {
  return createHash('sha1').update(name).digest().readUInt32BE() % count;
}

export function share(capacity: bigint, count: number, index: number, start: number): bigint {
  index = (index + count - start) % count;
  const width = BigInt(count);
  return capacity / width + (BigInt(index) < capacity % width ? 1n : 0n);
}

function plan(change: Change, snapshots: Snapshot[], now: number, offsets: readonly number[]) {
  const { op } = change;
  const size = snapshots.length;
  const changes: Adjustment[][] = snapshots.map(() => []);
  const reset = op === 'g:rate' || op === 'e:rate' || op === 'g:batch' || op === 'e:batch';
  if (!reset) return changes;
  if (snapshots.some(s => s.policies.length !== snapshots[0].policies.length))
    throw new Error('Inconsistent quota count');
  for (const [i, q] of snapshots[0].policies.entries()) {
    const params = q.index === undefined ? change.params : change.params.items[q.index].params;
    const rows = snapshots.map((s) => s.policies[i]);
    if (rows.some((r) => !r || r.index !== q.index || r.key !== q.key || r.consumer !== q.consumer ||
        r.seconds !== q.seconds || r.capacity !== q.capacity || r.fair !== q.fair))
      throw new Error('Inconsistent quota configuration');
    const width = params.seconds * 1000;
    const changed = width !== q.seconds * 1000;
    const aligned = now - now % width;
    // A backwards clock step must not reopen an already charged window.
    const start = changed ? aligned : Math.max(aligned, ...rows.map((row) => row.start ?? 0));
    const used = rows.map((row) => !changed && row.start === start ? BigInt(row.used) : 0n);
    const total = params.capacity;
    const capacity = total ? BigInt(total) : undefined;
    const left = capacity === undefined ? 0n : nonnegative(capacity - sum(used));
    const offset = offsets[q.index ?? 0];
    let hold = Math.max(...rows.map((r) => r.hold ?? 0));
    const started = rows.some((r) => r.start !== undefined);
    if (changed && (hold > now || started))
      hold = Math.max(hold, start + width);
    if (q.fair && total !== q.capacity && used.some(value => value > 0n))
      hold = Math.max(hold, start + width);
    // An edit sees the global unspent balance before any shard can claim.
    const jointMax = started && capacity !== undefined && !q.consumer && left < MAX_FANOUT
      ? Number(left) : undefined;
    for (let j = 0; j < size; j++) {
      changes[j].push({
        key: q.key, consumer: q.consumer, jointMax, start: started ? start : undefined, used: String(used[j]),
        hold: hold > now ? hold : undefined,
        slice: capacity === undefined ? undefined : String(share(capacity, size, j, offset)),
        credit: capacity === undefined || !started ? undefined : String(used[j] + share(left, size, j, offset)),
      });
    }
  }
  return changes;
}

/** Serialize policy edits across processes. Normal claims never contact the coordinator. */
export class ShardBudget {
  private tail?: Promise<void>;
  private batch?: PendingEdits;
  private active?: Promise<void>;
  private edit?: Promise<void>;

  constructor(private readonly engines: Engine[], private readonly rotate = false, private readonly scope?: string) {}

  get barrier(): Promise<void> | undefined { return this.active; }
  get writeBarrier(): Promise<void> | undefined { return this.edit; }

  waitForRefill(target: number) {
    return refills.get(this.scope! + target) ?? wait(2);
  }

  private async refill(request: Change) {
    const key = this.scope! + request.params.target;
    const pending = refills.get(key);
    if (pending) {
      await pending;
      return 'recheck';
    }
    const { promise, resolve } = Promise.withResolvers<void>();
    refills.set(key, promise);
    // Delayed owners must never prevent another client from recovering the ticket.
    const release = () => {
      if (refills.get(key) === promise) refills.delete(key);
      resolve();
    };
    const timer = setTimeout(release, 16);
    try {
      return await this.serialize(request);
    } finally {
      clearTimeout(timer);
      release();
    }
  }

  async change(request?: Change): Promise<string | undefined> {
    const lanes = !!request && laneEdits.has(request.op) && (request.params.keys?.length ?? 0) <= 8;
    const policy = request && (policyEdits.has(request.op) ||
      (request.op === 'g:state' && ['ACTIVE', 'PAUSED'].includes(request.params.state)));
    const consumer = request && subscriptionEdits.has(request.op) &&
      (request.params.config?.filters ?? request.params.filters ?? []).length <= 8;
    if (!request || (!lanes && !policy && !consumer)) {
      this.batch = undefined;
      if (this.scope && request?.op === 'm:credit' && request.params.scheduled !== undefined && !request.params.rechecked)
        return this.refill(request);
      return this.serialize(request);
    }

    // A repeated target, dependency, transfer or recovery starts a new revision.
    const scope = lanes ? 'lane' : consumer ? 'consumer' : 'policy';
    const { lane, name, key } = request.params;
    const target: string = lanes ? lane : consumer ? lane + ':' + name : key;
    let batch = this.batch;
    // State changes have no per-shard rate plan or dependency on other targets.
    const state = request.op === 'g:state';
    const limit = state && batch?.statesOnly ? 512 : 32;
    if (!batch || batch.scope !== scope || batch.targets.has(target) || batch.edits.length >= limit) {
      const edits = [request];
      const results = this.serialize(request, edits).then(reply => {
        if (edits.length === 1) return [reply!];
        const values: unknown = JSON.parse(reply!);
        if (!Array.isArray(values) || values.length !== edits.length ||
            values.some(v => typeof v !== 'string' || (!v.startsWith('!') && (consumer ? !/^[1-9][0-9]*$/.test(v) : v !== 'true'))))
          throw new Error('Invalid group revision reply');
        return values as string[];
      });
      this.batch = batch = { scope, statesOnly: state, targets: new Set([target]), edits, results };
    } else {
      batch.statesOnly &&= state;
      batch.targets.add(target);
      batch.edits.push(request);
    }
    const index = batch.edits.length - 1;
    const value = (await batch.results)[index];
    if (value.startsWith('!')) throw new Error(value.slice(1));
    return value;
  }

  private async serialize(request?: Change, edits?: Change[]): Promise<string | undefined> {
    // Only one caller per router helps a durable revision.
    if (!request && this.active) {
      await this.active;
      return;
    }
    const prior = this.tail;
    let release!: () => void;
    const current = this.tail = new Promise<void>(resolve => { release = resolve; });
    if (prior || edits) await prior;
    if (edits && this.batch?.edits === edits) this.batch = undefined;
    this.active = current;
    if (edits) this.edit = current;
    try {
      if (edits && edits.length > 1) {
        const items = edits.map(({ op, params }) => ({ op, params }));
        const op = request!.op.startsWith('e:') ? 'e:batch' : 'g:batch';
        return await this.execute({ id: request!.id, op, params: { items } });
      }
      return await this.execute(request);
    } finally {
      this.active = this.edit = undefined;
      if (this.tail === current) this.tail = undefined;
      release();
    }
  }

  private async execute(request?: Change): Promise<string | undefined> {
    const primary = this.engines[0];
    const command = request && JSON.stringify(request);
    const borrow = request?.op === 'm:credit';
    let observed: string | undefined;
    for (;;) {
      const active = await primary.run('m:begin', { request: command, borrow, passive: !request || undefined });
      if (!active) return;
      if (typeof active === 'number') {
        await wait(active);
        return;
      }
      const rev = active[0].toString();
      const pending = active[1].toString();
      const ticket = active[2]?.toString();
      // Let the owner finish a live transfer before helping the same ticket.
      if (borrow && ticket && ticket !== observed && pending !== command) {
        observed = ticket;
        await wait(1 + Math.floor(Math.random() * 3));
        // A peer may have refilled this shard while we waited. Recheck the claim once.
        if (request.params.scheduled !== undefined && !request.params.rechecked &&
            JSON.parse(pending).params.target === request.params.target) return 'recheck';
        continue;
      }
      const saved: Change = request && pending === command ? request : JSON.parse(pending);
      if ((saved.op === 'm:credit') !== !!ticket) throw new Error('Inconsistent quota transfer ticket');
      const mine = request?.id === saved.id;
      const reply = ticket
        ? await this.transfer(rev, ticket, saved.params, active[3]?.toString())
        : await this.complete(rev, saved);
      if (mine) {
        if (reply === undefined && saved.op === 'm:credit') return;
        const answer = reply ?? String(await primary.run('m:check', { op: saved.op, params: saved.params }));
        if (answer.startsWith('!')) throw new Error(answer.slice(1));
        return answer;
      }
      if (!request) return;
    }
  }

  private async transfer(epoch: string, ticket: string, params: Change['params'], empty?: string) {
    const size = this.engines.length;
    const target = params.target;
    const owner = this.engines[target];
    const token = { epoch, ticket };
    const read = async (engine: Engine, op: string, args: object) => {
      const value = await engine.run(op, { ...token, ...args });
      if (value !== -9) return JSON.parse(value.toString());
      // A later ticket or epoch supersedes the retry only after this transfer finished.
      const active = await this.engines[0].run('m:begin', {});
      if (active?.[2]?.toString() === ticket) throw new Error('Shard transfer revision mismatch');
    };

    const quote: Quote | undefined = await read(owner, 'm:quote', { ...params, size, empty });
    if (!quote) return;
    let proof: unknown;
    let more = false;
    if (quote.needs) {
      const items = quote.needs;
      const grant = items.map((row) => ({ ...row, units: 0, empty: true }));
      // Only visit the next donor if the previous one could not meet demand.
      let donor = quote.donor ?? (target + size - 1) % size;
      for (let step = 0; step < size; step++) {
        if (donor !== target) {
          const paid: number[] | undefined = await read(this.engines[donor], 'm:credit', { items });
          if (!paid) return;
          let done = true;
          for (let i = 0; i < items.length; i++) {
            if (paid[i] < 0) grant[i].empty = false;
            else {
              items[i].units -= paid[i];
              grant[i].units += paid[i];
            }
            if (items[i].units) done = false;
          }
          if (done) {
            if (paid[items.length] === 1) donor = (donor + size - 1) % size;
            break;
          }
        }
        donor = (donor + size - 1) % size;
      }
      // An unfilled request proves every donor was checked in the same window.
      for (let i = 0; i < items.length; i++) if (!items[i].units) grant[i].empty = false;
      const receipt = await read(owner, 'm:credit', { items: grant, receive: true, donor });
      if (!receipt) return;
      proof = receipt.empty;
      // Retry a small quantum only if donors filled it and nobody proved exhaustion.
      more = !proof && items.some((item) => item.more && !item.units);
    }
    await this.engines[0].run('m:finish', { ticket, empty: JSON.stringify(proof) });
    return more ? 'more' : '1';
  }

  private async complete(rev: string, change: Change): Promise<string | undefined> {
    const { op, params } = change;
    const all = this.engines;
    const items: Omit<Change, 'id'>[] | undefined = params.items;
    const rates = items?.flatMap(({ op, params: { key, lane, name } }, index) =>
      op === 'g:rate' || op === 'e:rate' ? [{ index, key, lane, name }] : []);
    const lanes = op === 'g:batch' && items?.[0].params.lane !== undefined;
    const changes = items ?? [change];
    const hasState = changes.some(v => v.op === 'g:state');
    const timers = hasState || changes.some(v => v.op === 'g:delay' || v.params.resume);
    const parallel = changes.every(v => v.op === 'g:rate' ||
      (v.op === 'g:state' && (v.params.state === 'ACTIVE' || v.params.state === 'PAUSED')));
    const states = parallel && hasState ? changes.filter(v => v.op === 'g:state').map(v => 'q' + v.params.key) : undefined;
    const hold = { rev, op, rates, lanes, timers, parallel: parallel || undefined, states,
      lane: params.lane, key: params.key, name: params.name, children: params.children ?? undefined,
      policy: op === 'g:retention' ? params.policy : undefined };
    const holds = await Promise.all(all.map(engine => engine.run('m:hold', hold)));
    // Only a fully released revision has discarded its recovery snapshot.
    if (holds.some((h) => h === 0)) {
      await this.release(rev);
      const reply = await all[0].run(op, { rev });
      return reply === -9 ? undefined : reply.toString();
    }
    const snapshots: Snapshot[] = holds.map((value) => {
      const s = JSON.parse(value.toString());
      if (!Array.isArray(s.policies)) s.policies = [];
      return s;
    });
    const instant = Math.max(...snapshots.map((s) => s.now));
    const removal = snapshots[0].removal;
    const firstFair = op === 'g:fair' ? snapshots[0].policies[0] : undefined;
    const inconsistentFair = op === 'g:fair' && snapshots.some((s) => {
      const q = s.policies[0];
      return q?.capacity !== firstFair?.capacity || q?.seconds !== firstFair?.seconds || q?.fair !== firstFair?.fair;
    });
    const blocked = snapshots.find((s) => s.blocked)?.blocked ??
      (inconsistentFair ? 'Inconsistent fair quota configuration' : undefined) ??
      (snapshots.some((s) => s.removal !== removal) ? 'Inconsistent deletion target' : undefined) ??
      (op === 'g:retention' && snapshots.some((s) => s.retention !== snapshots[0].retention)
        ? 'Inconsistent retention subscription' : undefined);
    const latestCharge = firstFair ? Math.max(0, ...snapshots.map(({ policies: [q] }) =>
      q && q.start !== undefined && q.used !== '0' ? q.start + q.seconds * 1000 : 0)) : 0;
    const fairHold = snapshots.some(s => s.now < latestCharge) ? latestCharge : undefined;
    const concurrent = parallel && !blocked && snapshots.every(s => s.ready);
    const offsets = changes.map(({ params }) =>
      this.rotate && (params.capacity || params.config?.capacity)
        ? origin(params.key === undefined ? 'n:' + params.lane + ':' + params.name : 'q' + params.key, all.length) : 0);
    const adjustments = blocked ? [] : plan(change, snapshots, instant, offsets);
    const apply = async (i: number) => {
      const local = (op: string, args: Change['params'], index = 0) => {
        const total = op === 'e:create' ? args.config.capacity : args.capacity;
        return total ? { ...args, slice: String(share(BigInt(total), all.length, i, offsets[index])) } : args;
      };
      const payload = items
        ? { items: items.map((v, j) => ({ ...local(v.op, v.params, j), op: v.op })) }
        : local(op, params);
      const value = await all[i].run(op, { ...payload, rev, instant, blocked, removal, fairHold, shards: all.length, adjust: adjustments[i],
        open: concurrent && i > 0 || undefined });
      return value === -9 ? undefined : value.toString();
    };
    // All targets passed preflight. Peers reopen with their new credits and retain
    // the frozen inputs for recovery until the next revision replaces them.
    if (concurrent) {
      const [result, ...peers] = await Promise.all(all.map((_, i) => apply(i)));
      if (result !== undefined && peers.some(value => value !== undefined && value !== result))
        throw new Error('Shard configuration diverged');
      if (result?.includes('!')) await this.release(rev);
      else await all[0].run('m:finish', { rev });
      return result;
    }
    // Validate at the first shard before replicating the operation.
    const result = await apply(0);
    if (result !== undefined && !result.startsWith('!')) {
      await Promise.all(all.slice(1).map(async (_, i) => {
        const value = await apply(i + 1);
        if (value !== undefined && value !== result) throw new Error('Shard configuration diverged');
      }));
    }
    await this.release(rev);
    return result;
  }

  private async release(rev: string): Promise<void> {
    // The primary keeps its fence and recovery record until every peer is open.
    await Promise.all(this.engines.slice(1).map((engine) => engine.run('m:release', { rev })));
    await this.engines[0].run('m:finish', { rev });
  }
}
