import { createHash, randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import type { ArchiveCheckpoint, ArchiveReceipt, ArchiveSink, ArchiveSource } from './archive.js';
import { isChunked, records, streamRecords, type Preview } from './retention-data.js';
import { PayloadCodec } from './codec.js';
import type { Engine } from './engine.js';
import { consumerName } from './events.js';
import { groupKey, type GroupKey } from './groups.js';
import { laneParam, type LaneId } from './lane.js';

export type RetentionTarget =
  | { kind: 'group'; key: GroupKey }
  | { kind: 'consumer'; lane: LaneId; group: string }
  | { kind: 'dlq'; lane: LaneId; group?: string };

export type RetentionPolicy = { afterMs?: number } & (
  | { action: 'keep' | 'discard'; retentionHours?: never }
  | { action: 'archive'; retentionHours?: number }
);

export interface RetentionOptions {
  sink?: ArchiveSink;
  /** Records per source. Defaults to 512 for S3 bundles, 128 otherwise. */
  pageSize?: number;
  /** Target bytes per page. A single larger frame is processed alone. */
  pageBytes?: number;
  /** Maximum pages per automatic sweep. Defaults to 8. */
  pagesPerTick?: number;
  /** Process-local reservation budget across retention workers. Defaults to 64 MiB. */
  memoryBudgetBytes?: number;
}

export interface RetentionResult {
  scanned: number;
  archived: number;
  discarded: number;
  expiredObjects: number;
}

const indexes = ['legacy:ready', 'legacy:dead', 'retention:expiry'];
const HOUR = 3_600_000;
const MIB = 1024 * 1024;

function bounded(n: number, name: string, min: number, max: number) {
  if (!Number.isSafeInteger(n) || n < min || n > max) throw new RangeError('Invalid ' + name);
  return n;
}

export function retentionOptions(options: RetentionOptions = {}) {
  const { sink, pageSize = sink?.bundleBytes ? 512 : 128, pageBytes = 4 * MIB, pagesPerTick = 8 } = options;
  const memory = bounded(options.memoryBudgetBytes ?? 64 * MIB, 'memoryBudgetBytes', 24 * MIB, 1024 * MIB);
  if (sink !== undefined && (!sink || typeof sink.writePage !== 'function' ||
      (sink.deleteExpired !== undefined && typeof sink.deleteExpired !== 'function') ||
      (sink.writeStreamPage !== undefined && typeof sink.writeStreamPage !== 'function') ||
      (sink.recoverPage !== undefined && typeof sink.recoverPage !== 'function') ||
      (sink.readPage !== undefined && typeof sink.readPage !== 'function')))
    throw new TypeError('Expected an archive sink');
  if (sink?.bundleBytes !== undefined) bounded(sink.bundleBytes, 'bundleBytes', 0, 1024 * MIB);
  if (sink?.bundleWaitMs !== undefined) bounded(sink.bundleWaitMs, 'bundleWaitMs', 0, 30_000);
  if (sink?.maxPageBytes !== undefined) bounded(sink.maxPageBytes, 'maxPageBytes', 1, 1024 * MIB);
  return {
    sink, memory,
    limit: bounded(pageSize, 'pageSize', 1, 512),
    budget: Math.min(bounded(pageBytes, 'pageBytes', 1, 32 * MIB), Math.floor(memory / 4),
      sink?.bundleBytes || Infinity, sink?.maxPageBytes ?? Infinity),
    pages: bounded(pagesPerTick, 'pagesPerTick', 1, 1024),
  };
}

function identify(t: RetentionTarget) {
  if (t.kind === 'group') {
    const key = groupKey(t.key);
    return { id: 'g:' + key, key, kind: 'group' };
  }
  if (t.kind !== 'consumer' && t.kind !== 'dlq') throw new TypeError('Invalid retention target');
  const lane = String(laneParam(t.lane));
  if (t.kind === 'dlq' && t.group === undefined) return { id: 'l:' + lane, lane, kind: 'dlq' };
  const name = consumerName(t.group!);
  return { id: (t.kind === 'consumer' ? 'p:' : 'd:') + lane + ':' + name, lane, name,
    kind: t.kind === 'consumer' ? 'group' : 'dlq' };
}

interface Route { lane: string; name?: string; gid?: string }
interface Job extends Route {
  id: string; revision: string; page: string; generation?: string; key?: GroupKey;
  kind: 'group' | 'dlq'; action: 'archive' | 'discard'; duration?: number;
  sources?: Route[]; limit: number; budget: number; digest?: string; checkpoint?: ArchiveCheckpoint;
}
interface Lease { shard: number; id: string; token: string }

// Account for the wire page, decoded frames, buffers and stream workspace together.
let reserved = 0;
const waiters: (() => boolean)[] = [];
async function reserve(memory: number, budget: number) {
  const bytes = Math.min(memory, Math.max(32 * MIB, budget * 4));
  await new Promise<void>(resolve => {
    const acquire = () => {
      if (reserved + bytes > memory) return false;
      reserved += bytes;
      resolve();
      return true;
    };
    if (waiters.length || !acquire()) waiters.push(acquire);
  });
  return () => {
    reserved -= bytes;
    while (waiters[0]?.()) waiters.shift();
  };
}

export class RetentionWorker {
  private cursor = 0;
  private active?: Promise<RetentionResult>;
  private frame?: PayloadCodec;
  private readonly stopped = new AbortController();

  constructor(private readonly engine: Pick<Engine, 'run' | 'json'>,
    private readonly namespace: string, private readonly settings: ReturnType<typeof retentionOptions>,
    private readonly codec?: PayloadCodec) {}

  async configure(target: RetentionTarget, policy: RetentionPolicy) {
    const { action, afterMs = HOUR, retentionHours } = policy;
    if (action !== 'keep' && action !== 'discard' && action !== 'archive') throw new TypeError('Invalid retention action');
    bounded(afterMs, 'afterMs', 0, 3650 * 24 * HOUR);
    let duration: number | undefined;
    if (retentionHours !== undefined) {
      if (action !== 'archive' || typeof retentionHours !== 'number') throw new TypeError('Expected archive retentionHours');
      const ms = retentionHours * HOUR;
      const nearest = Math.round(ms);
      duration = bounded(nearest / HOUR === retentionHours ? nearest : ms, 'archive retention duration', 1, 49_999_999_999_999);
    }
    await this.engine.json('g:retention', { policy: {
      ...identify(target), revision: randomUUID(), action, afterMs, duration,
    } });
  }

  async policy(target: RetentionTarget): Promise<RetentionPolicy> {
    const saved = await this.engine.json('r:policy', { shard: 0, id: identify(target).id }, indexes);
    if (!saved) return { action: 'keep', afterMs: HOUR };
    const { action, afterMs, duration } = saved;
    return duration === undefined ? { action, afterMs } : { action, afterMs, retentionHours: duration / HOUR };
  }

  run(shards: number[], pages = this.settings.pages, automatic = false) {
    bounded(pages, 'maxPages', 1, 1024);
    return this.active ??= this.sweep(shards, pages, automatic).finally(() => { this.active = undefined; });
  }

  /** Stop after the current step. An interrupted page stays queued for the next worker. */
  stop() {
    this.stopped.abort(new Error('Queue closed'));
  }

  private signal(ms: number) {
    return AbortSignal.any([this.stopped.signal, AbortSignal.timeout(ms)]);
  }

  private async expire(sink: ArchiveSink, raw: string) {
    const receipt = JSON.parse(raw);
    const signal = this.signal(30_000);
    if (!receipt.uncommitted) return sink.deleteExpired!(receipt, signal);
    if (!sink.recoverPage) throw new Error('Archive cleanup requires the original sink');
    const found = await sink.recoverPage(receipt.uncommitted, undefined, signal);
    if (found) await sink.deleteExpired!({ ...found, expiresAt: Date.now() }, signal);
  }

  private async sweep(shards: number[], pages: number, automatic: boolean) {
    const { sink, limit, budget, memory } = this.settings;
    const result = { scanned: 0, archived: 0, discarded: 0, expiredObjects: 0 };
    const checked = new Set<number>();
    // Leave a shard after one full turn of its policies finds nothing.
    const left = shards.slice(), from = new Map<number, string>();
    let visits = 0, turns = 0;
    try {
      while (visits < pages && left.length && !this.stopped.signal.aborted) {
        const at = this.cursor++ % left.length;
        const shard = left[at];
        if (!checked.has(shard) && sink?.deleteExpired) {
          const due: Buffer[] = await this.engine.run('r:due', { shard, limit: 4 }, [], indexes);
          if (due.length < 4) checked.add(shard);
          for (const raw of due) {
            const receipt = raw.toString();
            try {
              await this.expire(sink, receipt);
            } catch (error) {
              await this.engine.run('r:defer', { shard, receipt }, [], indexes);
              throw error;
            }
            result.expiredObjects += await this.engine.run('r:deleted', { shard, receipt }, [], indexes);
          }
        }
        const release = await reserve(memory, sink?.writeStreamPage ? Math.max(16 * MIB, budget) : budget);
        try {
          const token = randomUUID();
          const job: Job & { from?: string } | null = await this.engine.json('r:next', {
            shard, token, archive: !!sink, bundle: !!sink?.bundleBytes, limit, budget, leaseMs: 120_000,
            from: from.get(shard) ?? '',
          }, indexes);
          if (!job?.id) {
            if (job?.from && ++turns < 1024) from.set(shard, job.from);
            else if (!sink?.deleteExpired || checked.has(shard)) left.splice(at, 1);
            continue;
          }
          result.scanned++;
          // Discarding uploads nothing, so it does not use up a timer sweep.
          if (!automatic || job.action === 'archive') visits++;
          const key = { shard, id: job.id, token };
          try {
            const count = await this.retire(job, key, automatic);
            if (job.action === 'archive') result.archived += count;
            else result.discarded += count;
            // Past the page limit, finish the current turn of the policies without starting another.
            if (count && result.scanned <= pages) from.delete(shard);
            else if (!from.has(shard)) from.set(shard, '\0' + job.id);
          } finally {
            await this.engine.run('r:release', key, [], indexes);
          }
        } finally {
          release();
        }
      }
    } catch (error) {
      if (!this.stopped.signal.aborted) throw error;
    }
    return result;
  }

  private async retire(job: Job, key: Lease, automatic: boolean): Promise<number> {
    const op = job.gid ? 'e:retire' : 'l:retire';
    const { sink } = this.settings;
    if (job.action === 'discard') return this.engine.run(op, key, [], indexes);
    if (!sink || (job.duration && !sink.deleteExpired) || (job.sources && !sink.bundleBytes && !job.checkpoint))
      throw new Error('Missing archive sink or expiry support');
    const signal = this.signal(90_000);
    const retentionHours = job.duration && job.duration / HOUR;
    const cancel = async () => {
      await this.engine.run('r:cancel', key, [], indexes);
      return 0;
    };
    const commit = async (receipt: ArchiveReceipt, stamp: string, count: number) => {
      if (!receipt?.key || !receipt.checksumSHA256 || (job.duration && !Number.isSafeInteger(receipt.expiresAt)))
        throw new Error('Invalid archive receipt');
      // A paused subscription's pages stay listed so that resuming can restore them.
      const restorable = job.id.startsWith('p:') && !!sink.readPage;
      const n: number = await this.engine.run(op, {
        ...key, stamp, count, expires: receipt.expiresAt, receipt: job.duration && JSON.stringify(receipt),
        archived: restorable ? JSON.stringify(receipt) : undefined,
      }, [], restorable ? [...indexes, 'archived:' + job.id] : indexes);
      return n || cancel();
    };
    if (job.checkpoint) {
      if (!sink.recoverPage) throw new Error('Archive retry requires the original sink');
      const found = await sink.recoverPage(job.checkpoint, retentionHours, signal);
      if (found) return commit(found, job.digest!, job.limit);
    }

    const read = { ...key, stream: !!sink.writeStreamPage, memory: sink.writeStreamPage && this.settings.memory };
    const wait = automatic && !job.digest && sink.bundleBytes && sink.bundleWaitMs;
    let data: Preview | number = await this.engine.run(op, { ...read, collect: !!wait }, [], indexes);
    if (wait && data === -1) {
      await delay(wait, undefined, { signal });
      data = await this.engine.run(op, read, [], indexes);
    }
    if (typeof data === 'number') return job.digest ? cancel() : 0;
    const [stamp, entries] = data;
    const digest = stamp.toString();
    if (job.digest && job.digest !== digest) return cancel();
    const id = createHash('sha256').update(JSON.stringify([
      job.id, job.revision, job.generation, job.page, digest,
    ])).digest('hex');
    const source = ({ lane, name }: Route): ArchiveSource => ({
      kind: job.kind, namespace: this.namespace, queue: lane, group: name, shard: key.shard,
    });
    const sources = job.sources?.map(source);
    const counts = sources?.map(() => 0);
    if (counts) for (const [, , i] of entries) counts[i! - 1]++;
    const stage = async (checkpoint?: ArchiveCheckpoint) => {
      if (job.checkpoint && (!checkpoint || job.checkpoint.key !== checkpoint.key ||
          job.checkpoint.bucket !== checkpoint.bucket || job.checkpoint.sourceChecksumSHA256 !== checkpoint.sourceChecksumSHA256))
        throw new Error('Archive retry changed its target or contents');
      const saved = await this.engine.run('r:stage', {
        ...key, digest, count: entries.length, counts, checkpoint,
      }, [], indexes);
      if (!saved) throw new Error('Archive lease or source changed before upload');
    };
    if (!sink.recoverPage) await stage();
    const page = {
      id, source: sources ? sources[entries[0][2]! - 1] : source(job), retentionHours, bundle: !!sources,
      beforeUpload: sink.recoverPage ? stage : undefined,
    };
    const frame = this.frame ??= new PayloadCodec();
    const context = { gid: job.gid, key: job.key, sources };
    const codec = this.codec ?? frame;
    let delivered = 0;
    let receipt: ArchiveReceipt;
    if (isChunked(data)) {
      if (!sink.writeStreamPage) throw new Error('Archive sink does not support chunked payloads');
      const rows = streamRecords(context, data, (stamp, index, offset, length) => {
        signal.throwIfAborted();
        return this.engine.run('r:chunk', { ...key, stamp, index, offset, length }, [], indexes);
      }, frame, codec);
      async function* stream() {
        for await (const row of rows) { delivered++; yield row; }
      }
      receipt = await sink.writeStreamPage({ ...page, records: stream() }, signal);
    } else {
      const rows = records(context, data, frame, codec);
      function* stream() {
        for (const row of rows) { delivered++; yield row; }
      }
      receipt = await sink.writePage({ ...page, records: stream() }, signal);
    }
    if (delivered !== entries.length) throw new Error('Archive sink did not read the complete page');
    return commit(receipt, digest, entries.length);
  }
}
