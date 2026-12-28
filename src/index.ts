import { RetentionWorker, retentionOptions, type RetentionTarget, type RetentionPolicy } from './retention.js';
import type { ArchiveSink } from './archive.js';
import { forgetPages, PersistenceWorker, persistenceOptions, restorePages, type RestoreContext, type RestoreResult } from './persistence.js';
export { MemoryPersistenceStore, S3PersistenceStore, type PersistenceOptions, type PersistenceStore,
  type RestoreResult, type S3PersistenceStoreOptions } from './persistence.js';
export type { RetentionTarget, RetentionPolicy, RetentionOptions, RetentionResult } from './retention.js';
export { S3ArchiveSink, readArchivePage, type S3ArchiveSinkOptions, type ArchiveSink, type ArchivePage,
  type ArchiveSource, type ArchiveRecord, type ArchiveReceipt, type ArchiveCheckpoint, type ArchiveReadPage,
  type ArchiveStreamPage, type ArchiveStreamRecord } from './archive.js';
import { PartialFrames, fanoutBlock, fanoutReceipts, packetSlots, type FanoutBlock, type FanoutPage } from './joint-block.js';
export type { FanoutBlock, FanoutPage } from './joint-block.js';
import { fanoutPrevious, fanoutTicket, type FanoutRoute, type FanoutTurn } from './fanout.js';
export type { FanoutEvent, FanoutTurn } from './fanout.js';
import { ackTotal, Engine, UnknownOutcomeError, type SharedClaim } from './engine.js';
import { compactSchedule, scheduleWord } from './schedule.js';
import { isSharedArrayBuffer } from 'node:util/types';
import { randomInt, randomUUID } from 'node:crypto';
import { SHA256_SIZE, signedType, signFrames } from './signatures.js';
import { idleReporter, type QueueOptions } from './base.js';
import { claimedBlock, scheduledBlock, ClaimedBlock, ordinals, receiptSpan, type EventBlock } from './event-block.js';
import { BulkBatcher } from './bulk.js';
import { selectRows, type Batch } from './auto-batch.js';
import { linkSignals, pollWorkers } from './workers.js';
import { eventSignature, PayloadCodec, pooledRawFrame, reservedRawFrame } from './codec.js';
import { LegacyQueue } from './legacy.js';
import { COMBINE_LIMIT, MAX_ROUTES, type FairEntry, type Replay, type Route } from './packed-writes.js';
import { packIds, unpackIds, leaseIds, SCATTERED_ID_LIMIT, FRAME_LIMIT, copyRange, blockFrame, readFrame, bodyFrames, unpackBodies, selectBodies, normalizedUuid } from './arrays.js';
import { finishMaintenance } from './shard-router.js';
import { batchIds, scatter } from './shard-data.js';
import { laneParam, type LaneId } from './lane.js';
import { rateParams } from './groups.js';
import { millis, ttl, type EventWorkerOptions, type ProcessEventsOptions } from './types.js';
import {
  consumerArgs,
  consumerName,
  groupNames,
  publishOptions,
  eventBatch,
  eventBuffer,
  prepareEvents,
  packTypes,
  PAGE_FRAMES,
  MAX_READY_PAGES,
  eventLimit,
  eventType,
  fairType,
  splitFair,
  eventFilters,
  eventUuids,
  failureReason,
  type EventToPublish,
  type PublishOptions,
  type ConsumerGroupOptions,
  type ConsumeEventOptions,
  type FairReadOptions,
  type DeliveredEvent,
  type DeadLetter,
} from './events.js';

export { createDeliveryHandler, createValkeyDeliveryFence, DeliveryUncertainError,
  type DeliveryFence, type DeliveryOptions } from './delivery.js';
export type { EventBlock } from './event-block.js';
export type { QueueOptions } from './base.js';
export { QueueCapacityError } from './admission.js';
export { UnknownOutcomeError };
export { elasticacheServerless } from './endpoint.js';
export type { LaneId, LanePage } from './lane.js';
export type {
  GroupKey,
  GroupState,
  GroupHibernation,
  GroupInfo,
  GroupMaintenance,
  GroupPhase,
  LanePhase,
} from './groups.js';
export type {
  EventToPublish,
  PublishOptions,
  ConsumerGroupOptions,
  ConsumeEventOptions,
  FairReadOptions,
  DeliveredEvent,
  DeadLetter,
} from './events.js';
export type { Block, ScheduledBlock } from './arrays.js';
export type { AutoBatchOptions } from './auto-batch.js';
export type { BufferedLane, BufferedOptions, Handler } from './buffered.js';
export { PayloadCodec, type CompressionOptions } from './codec.js';
export { shardFor, type LegacyDeadLetter } from './legacy.js';
export { generateShardId, shardIndex } from './shard-data.js';
export { shardSlots } from './shard-router.js';
export {
  DEFAULT_ACK_TIMEOUT_MS,
  type Ticket,
  type Message,
  type Turn,
  type OneMessage,
  type OneTurn,
  type ScheduledTurn,
  type ShardBlock,
  type ShardOptions,
  type ScheduledWaitOptions,
  type EventWorkerOptions,
  type ProcessEventsOptions,
} from './types.js';
export {
  AdaptiveWorkers, runWorkers, workersForCapacity, workerShards,
  type WorkerOptions, type WorkerPoolOptions, type WorkerSample, type WorkerLoad,
} from './workers.js';

type ReadyPage = FanoutPage & { blocks: FanoutBlock[] };
export interface ReadyOptions {
  worker?: string;
  /** Ready routes per poll, 1–32. Defaults to 8. Large busy turns may read 16. */
  maxPages?: number;
  /** Restrict this poll to one assigned logical shard. Other shards are never scanned. */
  readShard?: number;
}

export interface EventReadOptions extends ConsumeEventOptions, FairReadOptions {
  /** Restrict this read to one assigned shard returned by readyEventLanes. */
  readShard?: number;
}

export interface DiscoveryOptions extends Omit<EventReadOptions, 'worker' | keyof FairReadOptions> {
  /** Skip routes known to be paused or out of credit. A different shard may still lend credit. */
  eligibleOnly?: boolean;
}

/** Discover and claim due work for one subscription in the same shard. */
export interface EventScan {
  lanes: readonly LaneId[];
  readShard?: number;
  scheduled?: boolean;
  /** Up to 16 returned routes, sharing 1,000 events per call. Defaults to 8. */
  maxPages?: number;
}

export interface ReadyEventLane {
  lane: bigint;
  scheduled: boolean;
  readShard?: number;
}

/** A single subscription's claims for one lane and mode. */
export interface EventPage extends ReadyEventLane {
  readonly blocks: readonly EventBlock[];
  readonly fallback: boolean;
}

type EventRows = [Buffer, Buffer | Buffer[] | null, (Buffer | null)?, Buffer?, Buffer?, SharedClaim?][] & { cache?: ReturnType<PartialFrames['frames']> };

// The low six bits of a packed DLQ entry select the frame rank. The rest select the page row.
type DeadPage = ([Buffer, Buffer | null] | [Buffer, Buffer, Buffer, Buffer | null, number[]])[];

// Keep the existing request shape on the unguarded publication path.
function publication<T extends object>(args: T & { requiredGroups?: string[] }, groups?: string[]) {
  if (groups) args.requiredGroups = groups;
  return args;
}

// The customers with work, ordered by the cost served so far, and their positions.
const fairIndexes = ['fair', 'fairKeys'];
const plainType = (kind: string) => {
  const end = kind.indexOf('#');
  return end < 0 ? kind : kind.slice(0, end);
};

// A frame of one customer carries its key once, and a list of costs only if they differ.
function keyFrame(events: { fairKey?: string; cost?: number }[], base: number, count: number,
  { k, c }: { k: string; c: number | number[] }, first: number) {
  for (let i = 0; i < count; i++) {
    const cost = typeof c === 'number' ? c : c[first + i];
    if (typeof k !== 'string' || !Number.isInteger(cost)) throw new Error('Invalid customer frame');
    events[base + i].fairKey = k;
    events[base + i].cost = cost;
  }
}

function subscriber(lane: LaneId, group: string) {
  return { lane: String(laneParam(lane)), name: consumerName(group) };
}

// Compact consecutive UUIDv8 receipts starting at offset zero.
function receipts(ids: readonly string[]): string[] {
  if (!Array.isArray(ids)) throw new TypeError('Expected an array of UUIDs');
  eventLimit(ids.length);
  if (ids.length === 1) return [normalizedUuid(ids[0])];
  const runs: string[] = [];
  const seen = new Set<string>();
  for (let i = 0; i < ids.length; ) {
    const id = normalizedUuid(ids[i]);
    if (id[14] === '8' && id.endsWith('00')) {
      const root = id.slice(0, 34);
      // Overlapping runs need individual validation.
      if (seen.has(root)) return [...new Set(eventUuids(ids))];
      seen.add(root);
      const n = receiptSpan(ids, i, root);
      runs.push(root + '#' + n);
      i += n;
    } else {
      if (id[14] === '8') return [...new Set(eventUuids(ids))];
      if (!seen.has(id)) {
        seen.add(id);
        runs.push(id);
      }
      i++;
    }
  }
  return runs;
}

function receiptCount(ids: readonly string[]) {
  let count = 0;
  for (const id of ids) count += id[34] === '#' ? Number(id.slice(35)) : 1;
  return count;
}

function checkedAck(count: number, expected: number, operation = 'e:ack') {
  if (!Number.isInteger(count) || count < 0 || count > expected)
    throw new UnknownOutcomeError(operation, new Error('Invalid ACK count'));
  return count;
}

function digits(row: Buffer, offset: number, length = 13) {
  let n = 0;
  for (let i = offset; i < offset + length; i++) n = n * 10 + row[i] - 48;
  return n;
}

export class Queue extends LegacyQueue {
  static readonly supportsShardPolling = true;
  private readonly frame = this.decoder
    ? new PayloadCodec({ ...this.compressionSettings, maxBytes: FRAME_LIMIT })
    : undefined;

  // Mixed immediate and scheduled traffic uses independent, bounded route caches.
  private readonly streams: {
    lane: LaneId; key: string; kind: string; expiry: number | null; route: string; prefix: string;
  }[] = [];
  private readonly turns = new WeakMap<ConsumeEventOptions, {
    lane: LaneId; key: string; group: string; scheduled: boolean; worker: string | undefined; who: string;
  }>();
  // A hint only. Valkey redirects a regular claim if the compact route has returned.
  private regularReads = false;
  private lastType?: { name: string; hash: number };
  private readonly validTypes = new Map<string, { name: string; hash: number }>();
  private nextPublisherShard?: number;
  private readonly fanoutRoutes: { input: LaneId; value: FanoutRoute }[] = [];

  private readonly retention: RetentionWorker;
  private readonly archiveSink?: ArchiveSink;
  private readonly persistence?: PersistenceWorker;
  private readonly restoring: RestoreContext;

  async setRetention(target: RetentionTarget, policy: RetentionPolicy): Promise<void> {
    if (this.closing) throw new Error('Queue closed');
    await this.track(this.retention.configure(target, policy));
    this.retentionEnabled = true;
    this.retentionIdle.reset();
  }

  async getRetention(target: RetentionTarget) {
    if (this.closing) throw new Error('Queue closed');
    return this.track(this.retention.policy(target));
  }

  async maintainRetention(maxPages?: number) {
    if (this.closing) throw new Error('Queue closed');
    return this.track((async () => this.retention.run(await this.refreshAssignment(), maxPages))());
  }

  protected override async maintainRetentionTick() {
    const { scanned, expiredObjects } = await this.retention.run(this.assignedShards(), undefined, true);
    let busy = scanned + expiredObjects > 0;
    // Finish restores whose jobs waited for another subscription.
    for (const shard of this.archiveSink?.readPage ? this.assignedShards() : []) {
      const ids: Buffer[] = await this.engine.run('p:restores', { shard }, [], ['restores']);
      busy ||= ids.length > 0;
      for (const raw of ids) {
        const id = raw.toString();
        const split = id.indexOf(':', 2);
        if (this.closing) return;
        // A failed restore waits for its retry time. It does not hold up the others.
        await restorePages(this.restoring, this.archiveSink!, shard, id.slice(2, split), id.slice(split + 1), false)
          .catch(this.restoring.report);
      }
    }
    if (busy) this.retentionIdle.reset();
    else this.retentionIdle.rest();
  }

  /** Run one persistence pass now. A sweep also deletes objects whose jobs are gone. */
  async maintainPersistence(options: { sweep?: boolean } = {}): Promise<void> {
    if (this.closing) throw new Error('Queue closed');
    if (!this.persistence) throw new Error('Persistence is not configured');
    await this.track(this.persistence.pass(!!options.sweep));
  }

  /** Restore the jobs that the subscription's archive policy saved while it was paused. */
  async restoreConsumerGroup(lane: LaneId, group: string): Promise<RestoreResult> {
    if (this.closing) throw new Error('Queue closed');
    if (!this.archiveSink?.readPage) throw new Error('Restoring requires a retention sink with readPage');
    const { lane: key, name } = subscriber(lane, group);
    const result = { restored: 0, pending: 0 };
    for (let shard = 0; shard < this.shardCount; shard++) {
      const part = await this.track(restorePages(this.restoring, this.archiveSink, shard, key, name, true));
      result.restored += part.restored;
      result.pending += part.pending;
    }
    return result;
  }

  constructor(options: QueueOptions = {}) {
    const settings = retentionOptions(options.retention);
    const persistence = persistenceOptions(options.persistence);
    super(options);
    const namespace = options.namespace ?? 'default';
    this.retention = new RetentionWorker(this.engine, namespace, settings, this.decoder);
    this.archiveSink = settings.sink;
    this.restoring = {
      run: (op, p, bodies, indexes) => this.engine.run(op, p, bodies, indexes),
      encoder: this.encoder, decoder: this.decoder, shardCount: this.shardCount, grace: this.engine.grace,
      report: idleReporter(options.onIdleError), closing: () => !!this.closing,
    };
    if (persistence) {
      this.persistence = new PersistenceWorker(this.restoring,
        { ...persistence, namespace, report: this.restoring.report! }, () => this.assignedShards());
      this.persistence.start(loop => void this.track(loop));
    }
    if (this.auto && this.pack && this.shardCount > 1) {
      const limits = typeof options.autoBatch === 'object' ? options.autoBatch : {};
      this.bulk = new BulkBatcher(limits, this.shardCount,
        (part, check) => this.commitBatch(part, check), (parts) => this.publishPartitions(parts), !!this.fanoutGroups, this.auto.pool);
    }
  }

  /** Allocate fresh UUIDs for a single destination. Persist them before publishing. */
  newEventIds(count: number): string[] {
    eventLimit(count);
    const width = this.shardCount;
    const shard = this.nextPublisherShard ?? randomInt(width);
    this.nextPublisherShard = (shard + 1) % width;
    return batchIds(shard, width, count);
  }

  async createConsumerGroup(lane: LaneId, group: string, options: ConsumerGroupOptions = {}): Promise<bigint> {
    const definition = consumerArgs(lane, group, options);
    const result = await this.engine.run('e:create', definition);
    await this.engine.declared.add(definition);
    return BigInt(result.toString());
  }

  async setConsumerFilters(lane: LaneId, group: string, filters: readonly string[]): Promise<void> {
    await this.configureGroup('e:filters', lane, group, { filters: eventFilters(filters) });
  }

  async setConsumerRate(
    lane: LaneId,
    group: string,
    capacity: number | bigint | null,
    windowSeconds = 1
  ): Promise<void> {
    rateParams(capacity, windowSeconds);
    await this.configureGroup('e:rate', lane, group, {
      capacity: capacity === null ? false : String(capacity),
      seconds: windowSeconds,
    });
  }

  async pauseConsumerGroup(lane: LaneId, group: string): Promise<void> {
    await this.configureGroup('e:pause', lane, group, { paused: true });
  }

  private async configureGroup(op: string, lane: LaneId, group: string, edit: Record<string, unknown>) {
    const key = subscriber(lane, group);
    await this.engine.run(op, { ...key, ...edit });
    const declared = this.engine.declared.get(key.lane, key.name);
    if (declared) Object.assign(declared.config, edit);
  }

  /**
   * With restore, jobs archived during the pause return ahead of the jobs still waiting.
   * Without it, they stay only in the archive.
   */
  async resumeConsumerGroup(lane: LaneId, group: string, options: { restore?: boolean } = {}): Promise<void> {
    await this.configureGroup('e:pause', lane, group, { paused: false });
    if (options.restore) await this.restoreConsumerGroup(lane, group);
    else await this.forgetPages(lane, group);
  }

  override async deleteConsumerGroup(lane: LaneId, group: string): Promise<void> {
    await super.deleteConsumerGroup(lane, group);
    const { lane: key, name } = subscriber(lane, group);
    this.engine.declared.delete(key, name);
    // A deleted subscription cannot restore its archived pages.
    await this.forgetPages(lane, group);
  }

  private async forgetPages(lane: LaneId, group: string) {
    const { lane: key, name } = subscriber(lane, group);
    for (let shard = 0; shard < this.shardCount; shard++) await forgetPages(this.restoring, shard, key, name);
  }

  private checkedType(value: string) {
    if (this.lastType && value === this.lastType.name) return this.lastType;
    let entry = this.validTypes.get(value);
    if (!entry) {
      const name = eventType(value);
      let hash = 0;
      for (let i = 0; i < name.length; i++) hash = Math.imul(hash ^ name.charCodeAt(i), 16777619);
      entry = { name, hash };
      if (this.validTypes.size === 128) this.validTypes.clear();
      this.validTypes.set(value, entry);
    }
    return this.lastType = entry;
  }

  publishEvent(lane: LaneId, event: EventToPublish, ttlMs?: number | PublishOptions): Promise<boolean> {
    try {
      const names = event.requiredGroups;
      let requiredGroups = names === undefined ? undefined : groupNames(names);
      if (typeof ttlMs === 'object') {
        const options = publishOptions(ttlMs);
        ttlMs = options.ttlMs;
        if (options.groups) requiredGroups = requiredGroups
          ? [...new Set(requiredGroups.concat(options.groups))].sort() : options.groups;
      }
      const body = eventBuffer(event.payload);
      const life = ttl(ttlMs);
      const type = this.checkedType(event.type);
      const kind = event.fairKey === undefined && event.cost === undefined ? type.name
        : fairType(type.name, event.fairKey, event.cost);
      if (kind !== type.name) {
        if (this.auto) return this.auto.push('keyed', lane, event.eventId, body, event.scheduledAt ?? null, life, kind, 0, requiredGroups);
        return this.publishEvents(lane, [event], { ttlMs: life ?? undefined, requiredGroups }).then(n => n === 1);
      }
      if (!this.auto) return this.submit(1, body.length, () => this.publishSingle(lane, event, body, life, requiredGroups));
      const id = event.eventId;
      const scheduled = event.scheduledAt ?? null;
      return this.auto.push('event', lane, id, body, scheduled, life, type.name, type.hash, requiredGroups);
    } catch (error) {
      return Promise.reject(error);
    }
  }

  private async publishSingle(lane: LaneId, event: EventToPublish, input: Buffer, expiry: number | null, requiredGroups?: string[]): Promise<boolean> {
    const id = normalizedUuid(event.eventId);
    const kind = this.checkedType(event.type).name;
    const scheduledAt = event.scheduledAt;
    const at = scheduledAt == null ? false : millis(scheduledAt);
    const scheduled = at !== false;
    const index = scheduled ? 1 : 0;
    let stream = this.streams[index];
    if (!stream || stream.lane !== lane || stream.kind !== kind || stream.expiry !== expiry) {
      const key = String(laneParam(lane));
      // Immediate events on this route share the entire signature prefix.
      stream = this.streams[index] = { lane, key, kind, expiry, prefix: key + '|' + kind + (scheduled ? '|' : '|false|'),
        route: (scheduled ? 'S' : 'I') + JSON.stringify(this.fanoutGroups
          ? [key, kind, scheduled, expiry ?? false, this.fanoutGroups]
          : [key, kind, scheduled, expiry ?? false]) };
    }
    if (input.length > 0x3fffffff - 24) throw new RangeError('Message array is too large');
    // Keep the signature and wire bytes consistent even with concurrent writers.
    const shared = isSharedArrayBuffer(input.buffer);
    if (shared) this.encoder?.checkSize(input);
    const body = shared ? Buffer.from(input) : input;
    const encoded = this.encoder?.encode(body) ?? body;
    const signature = eventSignature(at === false ? stream.prefix : stream.prefix + at + '|', body);
    let wire: Buffer;
    if (this.fastSingle && !requiredGroups && !this.engine.grace && encoded.length <= 4096 &&
        (at === false || (at >= 1000000000000 && at < 9000000000000)) && (!expiry || expiry < 1000000000000)) {
      // The fast path snapshots the payload directly into the command.
      const result = await this.engine.offer(stream.route, id, signature, kind, encoded !== body, encoded, at);
      if (typeof result === 'number') return result > 0;
      this.regularReads = true;
      wire = result;
    } else wire = encoded === body && !shared ? Buffer.from(body) : encoded;
    const result = await this.engine.run('e:publish', publication({
      lane: stream.key, ttl: expiry ?? false, items: [[id, signature, kind, at, 1, false, encoded !== body]],
    }, requiredGroups), [wire]);
    if (result[0] === -2) {
      // An intact shared frame has no per-item digest until expanded.
      const [, frame, [[, pos]]] = result[1][0];
      const codec = this.frame ?? new PayloadCodec({ maxBytes: FRAME_LIMIT });
      const original = unpackBodies(codec.decodeFrame(frame), true)[pos];
      if (!original?.equals(encoded === body ? wire : this.encoder!.decode(wire)))
        throw new Error('conflicting event ID');
      return false;
    }
    if (result.length !== 1 || (result[0] !== 0 && result[0] !== 1)) throw new Error('Invalid publish result');
    return result[0] === 1;
  }

  async publishEvents(lane: LaneId, events: readonly EventToPublish[], ttlMs?: number | PublishOptions): Promise<number> {
    if (this.closing) throw new Error('Queue closed');
    let requiredGroups: string[] | undefined;
    if (typeof ttlMs === 'object') {
      const options = publishOptions(ttlMs);
      ttlMs = options.ttlMs;
      requiredGroups = options.groups;
    }
    // Large single-shard requests go straight to packIds, which validates
    // the whole vector. Smaller writes may be combined with other callers.
    const vectorAbove = this.pack ? (this.auto ? COMBINE_LIMIT : 64) : Infinity;
    const input = prepareEvents(events, this.encoder, this.shardCount, vectorAbove, requiredGroups);
    return this.submit(input.ids.length, input.bytes, () => {
      const batch = eventBatch(lane, input, ttl(ttlMs), this.shardCount, this.pack, this.bulk, this.auto?.pool);
      if (batch instanceof Promise) return batch;
      return batch instanceof Map ? this.publishPartitions(batch) : this.accepted(batch, true);
    });
  }

  private async accepted(batch: Batch, explicit = false): Promise<number> {
    const result = await this.commitBatch(batch, undefined, explicit);
    let count = 0;
    for (let i = 0; i < result.length; i++) if (result[i]) count++;
    return count;
  }

  private async publishPartitions(parts: Map<number, Batch>): Promise<number> {
    // Catch conflicting IDs and missing subscriptions before dispatching any writes.
    const checks = await Promise.allSettled(Array.from(parts.values(), (part) => this.commitBatch(part, true)));
    const pending: number[] = [];
    let i = 0;
    for (const [shard, part] of parts) {
      const check = checks[i++];
      if (check.status === 'rejected') throw check.reason;
      if (check.value.length !== part.ids.length || check.value.some(Boolean)) pending.push(shard);
    }
    if (!pending.length) return 0;
    const counts = await scatter(pending, (shard) => this.accepted(parts.get(shard)!));
    return counts.reduce((total, n) => total + n, 0);
  }

  protected override async commitBatch(b: Batch, validateOnly?: boolean, explicit = false): Promise<boolean[]> {
    if (b.kind !== 'event' && b.kind !== 'keyed') return super.commitBatch(b);
    const lane = String(laneParam(b.lane));
    const count = b.ids.length;
    let views: Buffer[] | undefined;
    const bodies = () => {
      if (views) return views;
      if (!b.frames) return views = unpackBodies(b.bodies);
      views = [];
      for (const frame of b.frames) views.push(...unpackBodies(frame));
      return views;
    };
    const kind = b.commonType ?? b.types![0];
    const typeAt = (i: number) => b.commonType ?? b.types![i];
    const timeAt = (i: number) => b.timestamps?.[i] ?? b.dates?.[i]?.getTime() ?? false;
    const at = timeAt(0);
    let uniform = true;
    const keyed = b.keyed || b.kind === 'keyed';
    let packable = !b.each && !keyed;
    // Immediate and scheduled streams each start at a frame boundary.
    if (b.commonType && ((!b.timestamps && !b.dates) || this.fanoutGroups)) {
      if (b.immediateFrames) uniform = false;
      else if (b.timestamps) {
        for (let i = 1; i < count; i++) {
          if ((b.timestamps[i] ?? false) !== at) { uniform = false; break; }
        }
      }
    } else if (b.sections) uniform = false;
    else {
      for (let i = 1; i < count; i++) {
        const t = timeAt(i);
        if (typeAt(i) !== kind || (!b.immediateFrames && (t === false) !== (at === false))) {
          uniform = packable = false;
          break;
        }
        if (t !== at) uniform = false;
      }
    }
    const times = () => {
      if (uniform || !packable || (!b.timestamps && !b.dates)) return;
      if (b.timestamps && !b.immediateFrames && !b.sections) return b.timestamps;
      return b.ids.map((_, i) => timeAt(i) || 0);
    };
    const timestamp = (i: number) => uniform ? at : timeAt(i);
    let requiredGroups = b.requiredGroups;
    const guard = (type: string) => {
      const names = b.requiredByType?.get(type);
      return names ? [...new Set([...b.requiredGroups ?? [], ...names])] : b.requiredGroups;
    };
    if (packable && !b.sections) requiredGroups = guard(kind);
    // Each type of a mixed batch is a route of one command, so a shard still accepts all or nothing.
    const routes = b.sections?.map((s): Route => {
      const names = guard(s.type);
      const route: Route = [lane, s.type, timestamp(s.first), s.immediate, s.end];
      if (names) route.push(names);
      return route;
    });
    let hashes: Buffer | undefined;
    const signatures = () => (hashes ??= signFrames(b.frames ?? [b.bodies], count,
      lane, b.commonType ?? typeAt, timestamp, uniform, bodies));
    let verified: string[] | undefined;
    const send = async (wireBodies: Buffer[], packed: boolean, items: unknown[][], checking = validateOnly) => {
      if ((!packable || b.sections) && b.requiredByType) {
        // Carry each type's requirements once, including on mixed replay retries.
        const sent = new Set<string>();
        for (let i = 0; i < items.length; i++) {
          const type = typeAt(i);
          const names = b.requiredByType.get(type);
          if (names && !sent.has(type)) {
            items[i][8] = [...names];
            sent.add(type);
          }
        }
      }
      const args = publication({ lane, items, packed, batch: packed ? randomUUID() : undefined,
        ttl: b.ttl ?? false, validateOnly: checking, ...keyed && { fair: true } }, requiredGroups);
      for (let round = 0; round <= items.length; round++) {
        const result = await this.engine.run('e:publish', args, wireBodies, keyed ? fairIndexes : undefined);
        if (!Array.isArray(result) || result[0] !== -2) return result;
        // Verify immutable frames before accepting a mixed batch of retries and new events.
        const codec = this.frame ?? new PayloadCodec({ maxBytes: FRAME_LIMIT });
        for (const [key, wire, slots] of result[1]) {
          const original = unpackBodies(codec.decodeFrame(wire), true);
          const frameId = key.toString();
          for (const [index, position] of slots) {
            if (!original[position]?.equals(bodies()[index - 1])) throw new Error('conflicting event ID');
            verified ??= [];
            verified[index - 1] = frameId;
            const item = items[index - 1];
            while (item.length < 7) item.push(false);
            item[7] = frameId;
          }
        }
        if (result[2] === 0) return new Array(items.length).fill(0);
      }
      throw new Error('Event IDs changed during duplicate verification');
    };
    const item = (i: number, ix: number, pos: number | false, enc: boolean) => [
      normalizedUuid(b.ids[i]),
      // Vector signing takes short ASCII prefixes only.
      keyed ? eventSignature(lane + '|' + signedType(typeAt(i)) + '|' + timestamp(i) + '|', bodies()[i])
        : signatures().toString('base64url', SHA256_SIZE * i, SHA256_SIZE * (i + 1)),
      typeAt(i),
      timestamp(i),
      ix,
      ...pos !== false || enc || verified || b.each || b.requiredByType ? [pos, enc, verified?.[i]] : [],
      ...b.each ? [b.each[i].requiredGroups ?? false, b.each[i].ttl ?? false] : [],
    ];
    const mask = (a: unknown): boolean[] => {
      if (!Array.isArray(a) || a.length !== count || !a.every((x) => x === 0 || x === 1))
        throw new Error('Invalid publish result');
      return a.map(Boolean);
    };
    function verifyReplay(replies: Replay[], codec: PayloadCodec) {
      // The store matched each live ID, lane and type. Verify exact times and uncompressed bytes.
      const seen = new Uint8Array(count);
      let checked = 0;
      for (const [r, reply] of replies.entries()) for (const [wire, slots] of reply) {
        const original = unpackBodies(codec.decodeFrame(wire), true);
        for (const [index, position, when] of slots) {
          // Each route counts from its own first event.
          const i = index + (b.sections?.[r].first ?? 0);
          if (!Number.isInteger(i) || seen[i] !== 0 || !Number.isInteger(position) || !original[position])
            throw new Error('Invalid publication replay');
          if ((when === null ? false : when) !== timestamp(i) || !original[position].equals(bodies()[i]))
            throw new Error('conflicting event ID');
          seen[i] = 1;
          checked++;
        }
      }
      if (checked !== count) throw new Error('Incomplete publication replay');
      return new Array<boolean>(count).fill(false);
    }
    if (validateOnly && packable && (!routes || routes.length <= MAX_ROUTES)) {
      // The sealed shard keeps the same ID order for validation and commit.
      if (this.shardCount > 1) b.packedIds ??= packIds(b.ids);
      const result = await this.engine.run('e:pack', publication({
        lane, ids: b.ids, packedIds: b.packedIds, kind, validateOnly,
        ...routes && { routes, sizes: b.sections!.map((s, i) => (b.sections![i + 1]?.first ?? count) - s.first) }
      }, routes ? undefined : requiredGroups));
      if (result === 1) return [];
      if (Array.isArray(result))
        return verifyReplay(routes ? result : [result], this.frame ?? new PayloadCodec({ maxBytes: FRAME_LIMIT }));
    }
    const checkItems = async () => {
      const fresh = mask(await send([], false, b.ids.map((_, i) => item(i, i + 1, false, false)), true));
      if (fresh.includes(true) && fresh.includes(false)) b.fresh = fresh;
      return fresh;
    };
    // A replay mixed with new events would store each new one separately. Pack only those.
    const commitFresh = async (fresh: boolean[]) => {
      const indexes = [...fresh.keys()].filter(i => fresh[i]);
      const added = await this.commitBatch(b.sections
        ? packTypes(b.lane, b.ttl, b.ids, b.types!, b.timestamps, bodies(), indexes, b.requiredGroups, b.requiredByType)
        : selectRows(b, indexes, bodies()));
      const result = new Array<boolean>(count).fill(false);
      for (const [i, index] of indexes.entries()) result[index] = added[i];
      return result;
    };
    if (b.fresh && !validateOnly) return commitFresh(b.fresh);
    if (keyed && this.packFair) {
      const packed = await this.commitFair(lane, b, bodies(), typeAt, timeAt, guard, validateOnly);
      if (packed) return packed;
      if (packed === false) {
        const fresh = await checkItems();
        if (validateOnly || !fresh.includes(true)) return fresh;
        if (b.fresh) return commitFresh(b.fresh);
      }
    }
    let plain = 0;
    // A frame of one event costs more than its own record.
    if (this.pack && this.frame && packable && (this.fanoutGroups || count >= 2 * (routes ? b.frames!.length : 1)) &&
        (!routes || routes.length <= MAX_ROUTES)) {
      const frames: Buffer[] = [];
      const groups: [string, number][] = [];
      const source = b.frames ?? [b.bodies];
      // Keep the caller's immutable snapshot until adjacent writes can share compression.
      const ceiling = this.fanoutGroups ? 1048576 : 65536;
      // Independent readers often turn one explicit page at a time. Keep larger pages
      // intact so one ACK retains one history entry, even in a shared write command.
      const mergeLimit = this.fanoutGroups || !this.engine.grace ? 32 : 15;
      const pending = explicit && this.auto && !b.frames && count <= mergeLimit && b.bodies.length <= ceiling && !requiredGroups
        ? { codec: this.frame, dates: b.timestamps, ceiling } : undefined;
      for (const group of source) {
        if (group.length > FRAME_LIMIT) break;
        const size = group.readInt32BE(12);
        if (size > 64) break;
        const wire = pending ? group : this.frame.encode(group);
        if (!pending && wire === group) plain += size;
        frames.push(wire);
        groups.push([randomUUID(), size]);
      }
      // Keep small raw frames on the page path. Avoid large read amplification for single claims.
      if (frames.length === source.length &&
          (plain < count || b.immediateFrames || this.fanoutGroups || frames.every(frame => frame.length <= 64 * 1024))) {
        // A raw frame shares the same offsets, ID list and ACK path as its compressed peers.
        const pool = this.auto?.pool;
        let storage: Buffer[] | undefined;
        if (plain) for (let i = 0; i < frames.length; i++) {
          if (frames[i] !== source[i]) continue;
          frames[i] = b.envelopes ? reservedRawFrame(source[i], b.envelopes)
            : pool && source[i].length >= 4096 && source[i].length <= 65536
            ? pooledRawFrame(source[i], pool, storage ??= [])
            : this.frame.rawFrame(source[i]);
        }
        const dates = b.timestamps ?? b.dates;
        const clock = !uniform && dates ? compactSchedule(dates, groups) : undefined;
        const accepted = await this.engine.run(
          'e:pack',
          publication({
            lane,
            ids: b.ids,
            packedIds: b.packedIds,
            envelopes: plain === count ? b.envelopes : undefined,
            signatures: this.engine.grace === 0 ? undefined : signatures(),
            kind,
            at,
            times: clock ? undefined : times(),
            ...clock,
            validateOnly,
            immediateFrames: b.immediateFrames,
            pending,
            coalesce: this.fanoutCoalesceMs,
            ttl: b.ttl ?? false,
            frames: groups,
            ...routes && { routes },
          }, routes ? undefined : requiredGroups),
          frames
        );
        // A fallback may still need the envelopes. Only recycle confirmed writes.
        if (!validateOnly && (accepted === 1 || accepted === 2)) {
          if (b.envelopes) pool!.put(b.envelopes);
          if (storage) for (const buf of storage) pool!.put(buf);
        }
        if (accepted === 1 && validateOnly) return [];
        if (accepted === 1 || accepted === 2) return new Array<boolean>(count).fill(accepted === 1);
        if (Array.isArray(accepted)) return b.splitOnRetry ?? verifyReplay([accepted], this.frame);
        if (accepted === 0 && b.splitOnRetry) return b.splitOnRetry;
        const fresh = await checkItems();
        if (validateOnly || !fresh.includes(true)) return fresh;
        if (b.fresh) return commitFresh(b.fresh);
        // Check duplicate IDs across the full request before writing.
        const packedItems: unknown[][] = [];
        for (const [i, [, n]] of groups.entries()) {
          for (let j = 0; j < n; j++) packedItems.push(item(packedItems.length, i + 1, j, true));
        }
        const result = await send(frames, true, packedItems);
        if (!Array.isArray(result) || result.length !== 1 || result[0] !== -1) return mask(result);
        // No writes occurred. Retry with individual bytes so a replay cannot retain unrelated data.
      }
    }
    if (validateOnly) return checkItems();
    // Avoid up to 64 redundant zstd calls per incompressible frame.
    const raw = bodies();
    const encoded = plain === count ? raw : raw.map((v) => this.encoder?.encode(v) ?? v);
    const enc = encoded[0] !== raw[0];
    if (packable && !routes && !b.immediateFrames && raw.length >= 2 && encoded.every((v, i) => (v !== raw[i]) === enc)) {
      // Share delivery metadata even if the bodies cannot benefit from compression.
      const frames: [string, number][] = [];
      for (let left = raw.length; left > 0; ) {
        const n = left === 65 ? 63 : Math.min(64, left);
        frames.push([randomUUID(), n]);
        left -= n;
      }
      const ok = await this.engine.run(
        'e:pack',
        publication({
          lane,
          ids: b.ids,
          packedIds: b.packedIds,
          signatures: signatures(),
          kind,
          at,
          times: times(),
          ttl: b.ttl ?? false,
          frames,
          separate: true,
          enc,
        }, requiredGroups),
        encoded
      );
      if (ok === 1) return new Array<boolean>(raw.length).fill(true);
      const fresh = await checkItems();
      if (!fresh.includes(true)) return fresh;
      if (b.fresh) return commitFresh(b.fresh);
    }
    return mask(
      await send(
        encoded,
        false,
        encoded.map((v, i) => item(i, i + 1, false, v !== raw[i]))
      )
    );
  }

  /**
   * Give each customer's events frames of their own. Resolves to false if some of them are stored already,
   * and to nothing if they need individual handling.
   */
  private async commitFair(
    lane: string, b: Batch, bodies: Buffer[], typeAt: (i: number) => string, timeAt: (i: number) => number | false,
    guard: (type: string) => string[] | undefined, validateOnly?: boolean
  ): Promise<boolean[] | false | undefined> {
    const count = b.ids.length;
    const groups = new Map<string, { type: string; key: string; at: number | false; rows: number[]; costs: number[]; names?: Set<string> }>();
    for (let i = 0; i < count; i++) {
      const event: { type: string; fairKey?: string; cost?: number } = { type: typeAt(i) };
      const names = b.requiredByType && guard(event.type);
      splitFair(event);
      if (event.fairKey === undefined) return;
      const at = timeAt(i), id = at + '#' + event.type + '#' + event.fairKey;
      let group = groups.get(id);
      if (!group) groups.set(id, group = { type: event.type, key: event.fairKey, at, rows: [], costs: [] });
      group.rows.push(i);
      group.costs.push(event.cost!);
      if (names) for (const name of names) (group.names ??= new Set()).add(name);
    }
    if (groups.size === count) return;
    const required = b.requiredByType ? undefined : b.requiredGroups;
    if (validateOnly) {
      const fair = [...groups.values()].map((g): FairEntry => [g.type, g.key, 1, g.at, g.names ? [...g.names] : false]);
      const ok = await this.engine.run('e:pack', publication({ lane, ids: b.ids, packedIds: b.packedIds, validateOnly, fair }, required), [], fairIndexes);
      return ok === 1 ? [] : Array.isArray(ok) ? false : undefined;
    }
    const frames: Buffer[] = [], sizes: [string, number][] = [], fair: FairEntry[] = [], order: number[] = [];
    const lone: [number, FairEntry][] = [];
    const sign = (i: number) => eventSignature(lane + '|' + signedType(typeAt(i)) + '|' + timeAt(i) + '|', bodies[i]);
    for (const { type, key, at, rows, costs, names } of groups.values()) {
      const needs = names ? [...names] : false;
      let start = 0;
      for (const plain of rows.length > 1 ? bodyFrames(rows.map(i => bodies[i])) : [undefined]) {
        const n = plain ? plain.readInt32BE(12) : 1, first = start;
        start += n;
        if (plain && n > 1) {
          const wire = this.frame!.encode(plain);
          // Large raw frames would be read as a whole for a few events.
          if (wire !== plain || plain.length <= 65536) {
            const part = costs.slice(first, start);
            frames.push(wire === plain ? this.frame!.rawFrame(plain) : wire);
            sizes.push([randomUUID(), n]);
            fair.push([type, key, part.every(cost => cost === part[0]) ? part[0] : part, at, needs]);
            for (let i = first; i < start; i++) order.push(rows[i]);
            continue;
          }
        }
        for (let i = first; i < start; i++) lone.push([rows[i], [type, key, costs[i], at, needs]]);
      }
    }
    if (!frames.length) return;
    for (const [i, entry] of lone) {
      const wire = this.encoder!.encode(bodies[i]);
      entry.push(wire !== bodies[i], sign(i));
      frames.push(wire);
      fair.push(entry);
      order.push(i);
    }
    const accepted = await this.engine.run('e:pack', publication({
      lane, ids: order.map(i => b.ids[i]), ttl: b.ttl ?? false, frames: sizes, fair,
      signatures: this.engine.grace ? Buffer.concat(order.map(i => Buffer.from(sign(i), 'base64url'))) : undefined,
    }, required), frames, fairIndexes);
    return accepted === 1 ? new Array<boolean>(count).fill(true) : Array.isArray(accepted) ? false : undefined;
  }

  // Only selectBodies may expose bytes from a cached frame.
  private partialFrame(wire: Buffer, last: boolean) {
    return this.closing ? this.frame!.decodeFrame(wire)
      : (this.#partial ??= new PartialFrames()).decode(this.frame!, wire, last);
  }

  private decodeBodies(wire: Buffer, shared?: SharedClaim['source']) {
    if (shared) {
      // Decode once. Each subscriber gets a writable frame of its own.
      const plain = shared.plain ??= this.frame!.decodeFrame(wire);
      return --shared.remaining ? copyRange(plain, 0, plain.length) : plain;
    }
    return this.frame!.decodeFrame(wire);
  }

  private readBodies(wire: Buffer, n = 0, slots?: number[], last = false, shared?: SharedClaim['source'], plain?: Buffer) {
    const decoded = plain ?? (slots ? this.partialFrame(wire, last) : this.decodeBodies(wire, shared));
    return this.checkedBodies(decoded, n, slots);
  }

  private checkedBodies(decoded: Buffer, n = 0, slots?: number[]) {
    const bodies = slots ? selectBodies(decoded, n, slots) : unpackBodies(decoded, true);
    // Each validated body fits when the entire decoded frame fits.
    if (decoded.length > this.decoder!.max) {
      for (const body of bodies) this.decoder!.checkLength(body.length);
    }
    return bodies;
  }

  // Keep only a count, never a reference to a previously returned block.
  private blockReads?: { eager: number };

  private unpack(rows: EventRows, dead: boolean, blocks = false) {
    type Frame = { bodies: (Buffer | undefined)[]; used: ({ payload: Buffer } | Buffer[])[] };
    let frames: Map<string, Frame> | undefined;
    type Result = DeliveredEvent | DeadLetter | ClaimedBlock;
    const output = new Array<Result>(rows.length);
    let written = 0;
    for (let j = 0; j < rows.length; j++) {
      const row = rows[j];
      const data = row[1], id = row[2];
      const m = JSON.parse(row[0].toString());
      const shared = row[5]?.source;
      if (row[5]) {
        m.root = row[5].root;
        m.due = row[5].due;
      }
      if (id) {
        if (dead || !Array.isArray(m) || !Buffer.isBuffer(data)) throw new Error('Invalid single event');
        if (m[4] && !this.decoder) throw new Error('Compressed events require a decoder');
        if (!m[4]) this.decoder?.checkSize(data);
        const payload = m[4] ? this.decoder!.decode(data) : data;
        if (blocks) output[written++] = claimedBlock(id.toString(), payload, plainType(m[1]), 1, m[2] === false ? null : m[2],
          m[3] === false ? null : m[3], m[7], m[6]);
        else {
          const event = {
            eventId: id.toString(), type: m[1], payload,
            scheduledAt: m[2] === false ? null : new Date(m[2]),
            expiresAt: m[3] === false ? null : new Date(m[3]),
            attempt: 1, receipt: m[6], ackDueAt: new Date(m[7]),
          };
          splitFair(event);
          output[written++] = event;
        }
        continue;
      }
      const cached = !data && m.frame ? rows.cache?.get(m.frame) : undefined;
      const vector = cached?.wire ?? row[3];
      if (vector && m.bin && !Buffer.isBuffer(vector)) throw new Error('Invalid packet ID count');
      const ids = vector ? (m.bin ? vector : vector.toString()) : m.ids;
      if (ids) {
        if ((!data && !cached) || dead || typeof m.root !== 'string' || m.root.length !== 34)
          throw new Error('Invalid packed event');
        const n = ids.length / (typeof ids === 'string' ? 36 : 16);
        const count = m.count ?? n, start = (m.first ?? 1) - 1;
        if ((typeof ids !== 'string' && !Buffer.isBuffer(ids)) || !Number.isInteger(n) || n < 1 || n > 64 ||
            !Number.isInteger(count) || count < 1 || !Number.isInteger(start) || start < 0 || start + count > n ||
            (m.map && (!Array.isArray(m.map) || m.map.length !== n)) ||
            (m.times && (!Array.isArray(m.times) || m.times.length !== n)))
          throw new Error('Invalid packet range');
        const schedule = cached?.schedule ?? row[4] ?? null;
        if (schedule && (!Buffer.isBuffer(schedule) || schedule.length !== 3 * n ||
            !Number.isSafeInteger(m.at) || m.times || m.map || m.separate))
          throw new Error('Invalid packed schedule');
        const slots = schedule || m.map || count < n
          ? packetSlots(n, start, count, m.map, schedule) : undefined;
        let bodies: Buffer[];
        const mixed = schedule || m.times;
        const project = count < n && (!(schedule || m.map) || count <= SCATTERED_ID_LIMIT);
        const text = shared ? (shared.ids ??= leaseIds(ids)) : leaseIds(ids, project || !mixed ? slots : undefined);
        if (m.separate) {
          if (!Array.isArray(data) || data.length !== count || !data.every(Buffer.isBuffer))
            throw new Error('Invalid packet bodies');
          if (m.enc && !this.decoder) throw new Error('Compressed events require a decoder');
          bodies = m.enc ? data.map((v) => this.decoder!.decode(v)) : data;
          if (!m.enc && this.decoder) for (const body of bodies) this.decoder.checkLength(body.length);
        } else {
          if (!this.frame || (!Buffer.isBuffer(data) && !(cached && count < n))) throw new Error('Invalid frame');
          const wire = data as Buffer;
          if (count < n) {
            const last = start + count === n;
            let plain = cached?.plain;
            if (typeof m.frame === 'string' && vector && !this.closing) {
              const cache = this.#partial ??= new PartialFrames();
              plain ??= cache.peek(m.frame)?.plain;
              if (last) cache.take(m.frame);
              else if (!plain) {
                plain = this.frame.decodeFrame(wire);
                plain = cache.keep(m.frame, vector, plain, schedule) ?? plain;
              }
            }
            bodies = this.readBodies(wire, n, slots!, last, undefined, plain);
          } else if (!mixed && !slots) {
            if (text.length !== 36 * n) throw new Error('Invalid packet ID count');
            const decoded = this.decodeBodies(wire, shared);
            if (!blocks) {
              const base = written;
              if (j === 0 && n === 64) output.length = Math.min(1000, rows.length * n);
              readFrame(decoded, n, this.decoder!, (payload, i) => {
                output[base + i] = {
                  eventId: text.slice(36 * i, 36 * i + 36), payload, type: m.kind, attempt: 1,
                  scheduledAt: m.at === false ? null : new Date(m.at),
                  expiresAt: m.ex === false ? null : new Date(m.ex),
                  receipt: m.root + ordinals[i], ackDueAt: new Date(m.due),
                };
              });
              if (m.fair) keyFrame(output as DeliveredEvent[], base, n, m.fair, 0);
              written += n;
              continue;
            }
            const hint = this.blockReads ??= { eager: 0 };
            if (hint.eager === 0) {
              const indexed = blockFrame(decoded, n, this.decoder!, hint);
              output[written++] = claimedBlock(text, indexed, m.kind, 1, m.at === false ? null : m.at,
                m.ex === false ? null : m.ex, m.due, n === 1 ? m.root + '00' : m.root);
              continue;
            }
            hint.eager--;
            bodies = this.checkedBodies(decoded);
          } else {
            const raw = this.readBodies(wire, 0, undefined, false, shared);
            if (raw.length !== n) throw new Error('Invalid packet ID count');
            bodies = slots && !mixed ? slots.map(pos => raw[pos]) : raw;
          }
        }
        if (mixed) {
          if (blocks) m.ids = text;
          for (let i = 0; i < count; i++) {
            const pos = slots ? slots[i] : start + i;
            const at = schedule ? m.at + (scheduleWord(schedule, start + i) >>> 6) : m.times[pos];
            const payload = bodies[m.separate || count < n ? i : pos];
            const id = project ? i : pos;
            if (blocks) output[written++] = scheduledBlock(m, payload, id, i, at);
            else output[written++] = {
              eventId: text.slice(36 * id, 36 * id + 36), payload, type: m.kind, attempt: 1,
              scheduledAt: new Date(at), expiresAt: m.ttl ? new Date(at + m.ttl) : null,
              receipt: m.root + ordinals[i], ackDueAt: new Date(m.due)
            };
          }
          continue;
        }
        if (text.length !== 36 * bodies.length) throw new Error('Invalid packet ID count');
        if (blocks) {
          output[written++] = claimedBlock(text, bodies, m.kind, 1, m.at === false ? null : m.at,
            m.ex === false ? null : m.ex, m.due, bodies.length === 1 ? m.root + '00' : m.root);
          continue;
        }
        if (m.fair && m.map) throw new Error('Invalid packet range');
        const base = written;
        for (let i = 0; i < bodies.length; i++) {
          output[written++] = {
            eventId: text.slice(36 * i, 36 * i + 36),
            payload: bodies[i],
            type: m.kind,
            attempt: 1,
            scheduledAt: m.at === false ? null : new Date(m.at),
            expiresAt: m.ex === false ? null : new Date(m.ex),
            receipt: m.root + ordinals[i],
            ackDueAt: new Date(m.due),
          };
        }
        if (m.fair) keyFrame(output as DeliveredEvent[], base, bodies.length, m.fair, start);
        continue;
      }
      if (Array.isArray(data)) throw new Error('Unexpected body array');
      let payload: Buffer;
      let frame: Frame | undefined;
      if (m.pos === false) {
        if (!data) throw new Error('Missing event body');
        if (m.enc && !this.decoder) throw new Error('Compressed events require a decoder');
        if (!m.enc) this.decoder?.checkSize(data);
        payload = m.enc ? this.decoder!.decode(data) : data;
      } else {
        if (!this.frame) throw new Error('Compressed events require a decoder');
        frames ??= new Map();
        if (data) {
          if (frames.has(m.body)) throw new Error('Duplicate frame');
          const bodies = this.readBodies(data);
          frames.set(m.body, { bodies, used: [] });
        }
        frame = frames.get(m.body);
        if (!frame || !Number.isInteger(m.pos) || m.pos < 0 || m.pos >= frame.bodies.length || !frame.bodies[m.pos])
          throw new Error('Invalid frame member');
        // A claimed slot cannot appear twice in the same response.
        payload = frame.bodies[m.pos]!;
        frame.bodies[m.pos] = undefined;
      }
      if (blocks) {
        const bodies = frame ? [payload] : payload;
        output[written++] = claimedBlock(m.id, bodies, plainType(m.kind), Number(m.attempt), m.at === false ? null : m.at,
          m.ex === false ? null : m.ex, m.due, m.receipt);
        if (Array.isArray(bodies)) frame!.used.push(bodies);
        continue;
      }
      const attempt = Number(m.attempt);
      const scheduledAt = m.at === false ? null : new Date(m.at);
      const expiresAt = m.ex === false ? null : new Date(m.ex);
      const delivered = dead
        ? { eventId: m.id, type: m.kind, payload, attempt, scheduledAt, expiresAt,
            reason: m.reason, failedAt: new Date(m.failed), worker: m.worker ?? null }
        : { eventId: m.id, type: m.kind, payload, attempt, scheduledAt, expiresAt,
            receipt: m.receipt, ackDueAt: new Date(m.due) };
      splitFair(delivered);
      output[written++] = delivered;
      frame?.used.push(delivered);
    }
    if (frames) for (const { bodies, used } of frames.values()) {
      if (used.length === bodies.length) continue;
      for (const event of used) {
        if (Array.isArray(event)) event[0] = Buffer.from(event[0]);
        else event.payload = Buffer.from(event.payload);
      }
    }
    output.length = written;
    return output;
  }

  private checkReadShard(shard?: number) {
    if (shard !== undefined && (this.engine instanceof Engine || !Number.isInteger(shard) ||
        shard < 0 || shard >= this.shardCount)) throw new RangeError('Expected a configured read shard');
  }

  private readonly scanLists = new WeakMap<readonly LaneId[], { values: LaneId[]; ids: string[]; joined: string }>();

  private scanLanes(lanes: readonly LaneId[], scheduled?: boolean) {
    const count = Array.isArray(lanes) ? lanes.length : 0;
    if (!Number.isInteger(count) || count < 1 || count > 256) throw new RangeError('Expected 1..256 lanes');
    if (scheduled !== undefined && typeof scheduled !== 'boolean') throw new TypeError('Expected boolean scheduled');
    // Read each slot once. A changed list must not alter an in-flight poll.
    const prior = this.scanLists.get(lanes);
    let values = prior?.values.length === count ? prior.values : new Array<LaneId>(count);
    for (let i = 0; i < count; i++) {
      const id = lanes[i];
      if (values === prior?.values) {
        if (values[i] === id) continue;
        values = values.slice();
      }
      values[i] = laneParam(id);
    }
    if (prior && values === prior.values) return prior;
    const ids = values.map(String);
    if (new Set(ids).size !== count) throw new TypeError('Expected distinct lanes');
    const list = { values, ids, joined: ids.join(',') };
    this.scanLists.set(lanes, list);
    return list;
  }

  /** Due heads for one subscription across assigned shards. The subsequent claim enforces policy. */
  async readyEventLanes(
    lanes: readonly LaneId[], group: string, { scheduled, readShard, eligibleOnly }: DiscoveryOptions = {}
  ): Promise<ReadyEventLane[]> {
    if (this.closing) throw new Error('Queue closed');
    const { ids } = this.scanLanes(lanes, scheduled);
    this.checkReadShard(readShard);
    if (eligibleOnly !== undefined && typeof eligibleOnly !== 'boolean') throw new TypeError('Expected boolean eligibleOnly');
    const reply = await this.engine.run('e:ready', { lanes: ids, name: consumerName(group), scheduled, readShard, eligibleOnly: eligibleOnly || undefined });
    const pages = this.engine instanceof Engine ? [[undefined, reply]] : reply;
    const result: ReadyEventLane[] = [];
    for (const [owner, hits] of pages) {
      for (const hit of hits) result.push({
        lane: BigInt(ids[Math.abs(hit) - 1]), scheduled: hit < 0, readShard: owner,
      });
    }
    return result;
  }

  async consumeEvent(
    lane: LaneId,
    group: string,
    options: EventReadOptions = {}
  ): Promise<DeliveredEvent | null> {
    if (options.readShard === undefined && this.fastSingle && this.decoder && !options.fair)
      return (await this.turnEvent(lane, group, null, options)).event;
    return (await this.claim(lane, group, 1, options))![0] ?? null;
  }

  async consumeEvents(
    lane: LaneId,
    group: string,
    limit: number,
    options: EventReadOptions = {}
  ): Promise<DeliveredEvent[]> {
    // A general claim would expand the entire compact queue for one item.
    if (limit === 1 && this.fastSingle && this.decoder && options.readShard === undefined && !options.fair) {
      const { event } = await this.turnEvent(lane, group, null, options);
      return event ? [event] : [];
    }
    return (await this.claim(lane, group, limit, options))!;
  }

  /** Read shared metadata once per frame. Limits still count individual events. */
  async consumeEventBlocks(
    lane: LaneId, group: string, limit: number, options: EventReadOptions = {}
  ): Promise<EventBlock[]> {
    if (options.fair) throw new TypeError('Blocks cannot hold events of several customers');
    const rows = await this.claimRows(lane, group, limit, options);
    return this.eventBlocks(rows);
  }

  private eventBlocks(rows: EventRows) {
    return this.unpack(rows, false, true) as ClaimedBlock[];
  }

  async ackEventBlocks(lane: LaneId, group: string, blocks: readonly EventBlock[]): Promise<number> {
    return this.engine.run('e:ack', { ...subscriber(lane, group), ids: ClaimedBlock.receipts(blocks) });
  }

  /** Settle a completed block batch before claiming the next one. A short ACK stops the turn. */
  async turnEventBlocks(
    lane: LaneId, group: string, previous: readonly EventBlock[], limit: number,
    { scheduled = false, worker, readShard, fair }: EventReadOptions = {}
  ): Promise<{ acknowledged: number; blocks: EventBlock[] }> {
    if (fair) throw new TypeError('Blocks cannot hold events of several customers');
    if (this.closing) throw new Error('Queue closed');
    if (!Array.isArray(previous)) throw new TypeError('Expected previous blocks');
    if (typeof scheduled !== 'boolean') throw new TypeError('Expected boolean scheduled');
    eventLimit(limit);
    this.checkReadShard(readShard);
    const route = subscriber(lane, group);
    const label = worker === undefined ? undefined : consumerName(worker);
    const ids = previous.length ? ClaimedBlock.receipts(previous, new Map()) : [];
    const expected = receiptCount(ids);
    // A combined claim must run on the owner of every prior receipt.
    const fixed = readShard ?? (this.engine instanceof Engine ? undefined : this.engine.readShard);
    if (expected && limit > 1 && this.frame && ids.length <= PAGE_FRAMES &&
        ids.every(id => id[34] === '#' && (this.shardCount === 1 ||
          Number.parseInt(id.slice(0, 2), 16) % this.shardCount === fixed))) {
      const frames = limit < 64 && this.#partial?.frames(route.lane, scheduled, true);
      const cache = frames && frames.size ? frames : undefined;
      const rows = await this.engine.run('e:claim', {
        ...route, ids, expected, limit, scheduled, worker: label, seed: randomUUID(), decode: true,
        readShard: this.engine instanceof Engine ? undefined : fixed ?? 0,
        cache: cache && Array.from(cache.keys())
      });
      if (Array.isArray(rows)) {
        if (cache && rows.length) Object.assign(rows, { cache });
        return { acknowledged: expected, blocks: this.eventBlocks(rows) };
      }
      if (Number.isInteger(rows) && rows >= 0 && rows < expected) return { acknowledged: rows, blocks: [] };
      if (rows !== -4) throw new Error('Unexpected block turn reply');
    }
    const acknowledged = expected ? checkedAck(await this.engine.run('e:ack', { ...route, ids, turn: true }), expected) : 0;
    if (acknowledged !== expected) return { acknowledged, blocks: [] };
    const blocks = await this.consumeEventBlocks(lane, group, limit, { scheduled, worker: label, readShard });
    return { acknowledged, blocks };
  }

  private readonly scanOffsets = new Map<string, number>();
  private readonly scanPositions = new WeakMap<EventScan, { key: string; cursor: number }>();

  /** Read explicit routes or scan for eligible routes atomically on one shard. */
  async consumeEventPages(
    group: string, routes: readonly ReadyEventLane[] | EventScan, limitPerRoute?: number, options: Pick<EventReadOptions, 'worker'> = {}
  ): Promise<EventPage[]> {
    return (await this.readPages(group, undefined, routes, limitPerRoute, options)).pages;
  }

  /** Confirm successful pages and claim more work. A short ACK stops the turn. */
  async turnEventPages(
    group: string, previous: readonly EventPage[], routes: readonly ReadyEventLane[] | EventScan,
    limitPerRoute?: number, options: Pick<EventReadOptions, 'worker'> = {}
  ): Promise<{ acknowledged: number; pages: EventPage[] }> {
    if (!Array.isArray(previous)) throw new TypeError('Expected previous pages');
    return this.readPages(group, previous, routes, limitPerRoute, options);
  }

  private async readPages(
    group: string, previous: readonly EventPage[] | undefined, routes: readonly ReadyEventLane[] | EventScan,
    limitPerRoute: number | undefined, { worker }: Pick<EventReadOptions, 'worker'>
  ): Promise<{ acknowledged: number; pages: EventPage[] }> {
    if (this.closing) throw new Error('Queue closed');
    if (!this.frame) throw new TypeError('Packed pages require a decoder');
    const name = consumerName(group);
    const hints: string[] = [];
    let ids: string[] | undefined;
    let joined = '';
    let scheduled: boolean | undefined;
    let readShard: number | undefined;
    let pagesWanted: number;
    if (Array.isArray(routes)) {
      if (!routes.length || routes.length > 16) throw new RangeError('Expected 1..16 routes');
      readShard = routes[0].readShard;
      for (const { lane, scheduled, readShard: shard } of routes) {
        if (shard !== readShard) throw new TypeError('Expected routes from one shard');
        if (typeof scheduled !== 'boolean') throw new TypeError('Expected boolean scheduled');
        hints.push((scheduled ? '1' : '0') + String(laneParam(lane)));
      }
      if (new Set(hints).size !== hints.length) throw new TypeError('Expected distinct routes');
      pagesWanted = hints.length;
      limitPerRoute ??= Math.min(64, Math.floor(1000 / pagesWanted));
    } else {
      const scan = routes as EventScan;
      if (!scan || typeof scan !== 'object') throw new TypeError('Expected routes or a lane scan');
      scheduled = scan.scheduled;
      readShard = scan.readShard;
      const list = this.scanLanes(scan.lanes, scheduled);
      ids = list.ids;
      joined = list.joined;
      const cap = scan.maxPages ?? 8;
      if (!Number.isInteger(cap) || cap < 1 || cap > 16) throw new RangeError('Expected 1..16 pages');
      pagesWanted = Math.min(cap, ids.length * (scheduled === undefined ? 2 : 1));
      limitPerRoute ??= 256;
    }
    this.checkReadShard(readShard);
    if (!(this.engine instanceof Engine) && readShard === undefined) throw new TypeError('Expected a read shard');
    const demand = eventLimit(limitPerRoute) * pagesWanted;
    const limit = ids ? Math.min(1000, demand) : eventLimit(demand);
    const key = ids ? readShard + ':' + scheduled + ':' + joined + ':' + name : '';
    let cursor = 0;
    if (ids) {
      const saved = this.scanPositions.get(routes as EventScan);
      const position = this.scanOffsets.get(key) ?? (saved?.key === key ? saved.cursor : undefined);
      // Vary the starting route for new scans under sustained cache churn.
      if (position !== undefined) cursor = position;
      else if (this.scanOffsets.size >= 256)
        cursor = scheduled === undefined ? randomInt(2 * ids.length) : 2 * randomInt(ids.length);
    }
    const request = {
      groups: [name], routes: hints, readShard, limit, perRoute: limitPerRoute,
      worker: worker === undefined ? undefined : consumerName(worker), seed: randomUUID(),
      ...(ids && { scan: ids, scheduled, maxPages: pagesWanted, cursor })
    };
    const prior = previous?.length ? this.eventReceipts(name, previous, true) : undefined;
    const expected = prior?.total ?? 0;
    let reply;
    if (prior && expected) {
      const combine = prior.packed && prior.owner === (readShard ?? 0);
      if (combine) {
        reply = await this.engine.run('e:pages', { ...request, ids: prior.ids, lanes: prior.lanes, expected });
        if (Number.isInteger(reply) && reply >= 0 && reply <= expected)
          return { acknowledged: reply, pages: [] };
      }
      // A preflight refusal leaves every old receipt untouched.
      if (!combine || reply === -4) {
        const acknowledged = await this.settlePages(name, prior, !combine);
        if (acknowledged !== expected) return { acknowledged, pages: [] };
        reply = await this.engine.run('e:pages', request);
      }
    } else reply = await this.engine.run('e:pages', request);
    if (!Array.isArray(reply) || reply.length > pagesWanted) throw new Error('Invalid page reply');
    const pages: EventPage[] = [];
    for (const [index, rows] of reply) {
      const hint = ids ? undefined : hints[index - 1];
      const lane = ids ? ids[Math.abs(index) - 1] : hint?.slice(1);
      if (!lane || !Number.isInteger(index)) throw new Error('Invalid page route');
      pages.push({ lane: BigInt(lane), scheduled: ids ? index < 0 : hint![0] === '1', readShard,
        fallback: rows === -4, blocks: rows === -4 ? [] : this.eventBlocks(rows) });
    }
    if (ids && reply.length) {
      // Advance past the last returned mode, including a fallback on a busy lane.
      const last = reply[reply.length - 1][0];
      if (this.scanOffsets.size >= 256 && !this.scanOffsets.has(key))
        this.scanOffsets.delete(this.scanOffsets.keys().next().value!);
      cursor = 2 * Math.abs(last) - Number(last > 0 && scheduled === undefined);
      this.scanOffsets.set(key, cursor);
      this.scanPositions.set(routes as EventScan, { key, cursor });
    }
    return { acknowledged: expected, pages };
  }

  /** Confirm completed pages for a single subscriber. Other subscribers keep their own receipts. */
  async ackEventPages(group: string, pages: readonly EventPage[]): Promise<number> {
    const name = consumerName(group);
    return this.settlePages(name, this.eventReceipts(name, pages));
  }

  private eventReceipts(name: string, pages: readonly EventPage[], turn?: boolean) {
    if (!Array.isArray(pages) || pages.length > 16) throw new RangeError('Expected at most sixteen pages');
    const entries: { lane: string; name: string; ids: string[]; turn?: boolean }[] = [];
    const seen = new Map<string, bigint>();
    const lanes: string[] = [], ids: string[] = [];
    let total = 0, owner = -1;
    for (const { lane, blocks } of pages) {
      const key = String(laneParam(lane));
      if (!Array.isArray(blocks)) throw new TypeError('Invalid event page');
      if (!blocks.length) continue;
      const tokens = ClaimedBlock.receipts(blocks, seen);
      for (const token of tokens) {
        const shard = Number.parseInt(token.slice(0, 2), 16) % this.shardCount;
        if (owner !== -1 && shard !== owner) throw new Error('Expected pages from one shard');
        owner = shard;
        total += token[34] === '#' ? Number(token.slice(35)) : 1;
        lanes.push(key);
        ids.push(token);
      }
      entries.push({ lane: key, name, ids: tokens, turn });
    }
    if (entries.length) eventLimit(total);
    const packed = ids.length <= PAGE_FRAMES && ids.every(t => t[34] === '#');
    return { entries, ids, lanes, total, owner, packed };
  }

  private async settlePages(name: string, prior: ReturnType<Queue['eventReceipts']>, batch = true): Promise<number> {
    const { entries, ids, lanes, packed } = prior;
    if (!entries.length) return 0;
    if (batch && entries.length > 1 && packed) {
      const count = await this.engine.run('e:acks', { name, lanes, ids });
      if (count !== -4) return checkedAck(count, prior.total, 'e:acks');
    }
    // Only a preflight refusal can fall back. Never replay an uncertain write.
    if (entries.length === 1) return checkedAck(await this.engine.run('e:ack', entries[0]), prior.total);
    // Check each lane before adding. An overcount must not hide a short ACK elsewhere.
    const results = await Promise.allSettled(entries.map(async entry => {
      const count = await this.engine.run('e:ack', { ...entry, individual: true });
      return checkedAck(count, receiptCount(entry.ids));
    }));
    let total = 0;
    const errors: unknown[] = [];
    for (const result of results) {
      if (result.status === 'rejected') errors.push(result.reason);
      else total += result.value;
    }
    if (errors.length) throw new AggregateError(errors, 'Some pages may have committed. Check before retrying.');
    return total;
  }

  /** Claim originals once, with independent receipts for each configured group. */
  async consumeFanoutBlocks(lane: LaneId, limit: number, options: ConsumeEventOptions = {}):
    Promise<{ blocks: FanoutBlock[]; fallback: boolean }> {
    if (this.closing) throw new Error('Queue closed');
    const groups = this.fanoutGroups;
    if (!groups) throw new TypeError('Configure fanoutGroups on the queue');
    const { scheduled = false, worker } = options;
    if (typeof scheduled !== 'boolean') throw new TypeError('Expected boolean scheduled');
    const page = await this.readFanout(String(laneParam(lane)), groups, eventLimit(limit), scheduled,
      worker === undefined ? undefined : consumerName(worker));
    if (!page) throw new Error('Invalid fanout response');
    return page;
  }

  private async readFanout(
    lane: string, groups: readonly string[], limit: number, scheduled: boolean, worker?: string, roots?: string
  ) {
    const { rows, frames } = await this.jointRead(lane, groups, limit, scheduled, worker,
      roots ? { pages: [[lane, scheduled, [roots + '1']]], expected: 1 } : undefined);
    if (roots && rows === 0) return null;
    return this.fanoutPage(rows, groups.length, frames);
  }

  /** One joint claim, optionally after an ACK of whole receipts in the same script. */
  private async jointRead(
    lane: string, groups: readonly string[], limit: number, scheduled: boolean, worker: string | undefined,
    ack?: { pages: [string, boolean | null, string[]][]; expected: number }
  ) {
    const frames = limit < 64 ? (this.#partial ??= new PartialFrames()).frames(lane, scheduled) : undefined;
    const rows = await this.engine.run('e:joint', {
      lane, groups, limit, scheduled, worker, seed: randomUUID(), cache: frames && Array.from(frames.keys()), ...ack
    });
    return { rows, frames };
  }

  /** Read one due lane per call. A null lane means there was no ready hint on this poll. */
  async consumeReadyFanoutBlocks(limit: number, options: Pick<ReadyOptions, 'worker' | 'readShard'> = {}):
    Promise<{ lane: bigint | null; scheduled: boolean; blocks: FanoutBlock[]; fallback: boolean }> {
    const [page] = await this.consumeReadyFanoutPages(limit, { worker: options.worker, readShard: options.readShard, maxPages: 1 });
    return page ?? { lane: null, scheduled: false, blocks: [], fallback: false };
  }

  /** Read ready routes on one shard. The limit is shared by all pages. */
  async consumeReadyFanoutPages(limit: number, options: ReadyOptions = {}): Promise<ReadyPage[]> {
    return (await this.dispatch(undefined, limit, options)).pages;
  }

  /** Settle intact pages and read again. A short ACK never claims more work. */
  async turnReadyFanoutPages(previous: readonly FanoutPage[], limit: number, options: ReadyOptions = {}) {
    if (!Array.isArray(previous)) throw new TypeError('Expected previous pages');
    return this.dispatch(previous, limit, options);
  }

  // Only calls made before the same shard probe is sent may share its idle result.
  private readonly probes: (PromiseWithResolvers<boolean> | null | undefined)[] = [];
  private readonly busy: boolean[] = [];

  private async dispatch(previous: readonly FanoutPage[] | undefined, limit: number, options: ReadyOptions):
    Promise<{ acknowledged: number; pages: ReadyPage[] }> {
    if (this.closing) throw new Error('Queue closed');
    const groups = this.fanoutGroups;
    if (!groups || !this.readyFanout) throw new TypeError('Enable readyFanout on all clients in this namespace');
    limit = eventLimit(limit);
    // Eight full frames cover 512 originals. Widen only after a busy turn.
    const { worker, maxPages = limit > 512 && previous && previous.length >= 8 ? 16 : 8, readShard } = options;
    this.checkReadShard(readShard);
    if (!Number.isInteger(maxPages) || maxPages < 1 || maxPages > MAX_READY_PAGES) throw new RangeError('Expected 1..32 pages');
    const prior = previous?.length ? this.pageReceipts(previous, groups.length, true) : undefined;
    const expected = prior?.total ?? 0;
    const name = worker === undefined ? undefined : consumerName(worker);
    const shard = readShard ?? (this.engine instanceof Engine ? 0 : this.engine.readShard);
    let probe: PromiseWithResolvers<boolean> | undefined;
    if (!expected && shard !== undefined && !this.busy[shard]) {
      // A lone reader needs no promise for followers.
      if (this.probes[shard] === undefined) {
        this.probes[shard] = null;
        await Promise.resolve();
        probe = this.probes[shard] ?? undefined;
        this.probes[shard] = undefined;
      } else {
        const pending = this.probes[shard] ??= Promise.withResolvers<boolean>();
        if (await pending.promise) return { acknowledged: 0, pages: [] };
      }
    }
    let rows;
    try {
      rows = await this.engine.run('e:dispatch', {
        groups, limit, seed: randomUUID(), maxPages, readShard, worker: name,
        probe: probe && true, ...(expected ? { pages: prior!.entries, expected } : {})
      });
    } finally {
      probe?.resolve(rows === -11);
    }
    if (rows === -11 || (Array.isArray(rows) && !rows.length)) await this.engine.declared.checkIdle();
    if (!expected && shard !== undefined && rows === -11) return { acknowledged: 0, pages: [] };
    if (shard !== undefined && Array.isArray(rows)) this.busy[shard] = !!expected || rows.length > 0;
    if (expected && Number.isInteger(rows) && rows >= 0 && rows <= expected)
      return { acknowledged: rows, pages: [] };
    if (!Array.isArray(rows) || rows.length > maxPages) throw new Error('Invalid dispatch reply');
    const pages = rows.map(([lane, scheduled, frames]) => ({
      lane: BigInt(lane.toString()), scheduled: !!scheduled, ...this.fanoutPage(frames, groups.length)
    }));
    return { acknowledged: expected, pages };
  }

  /** Settle intact pages from one poll. Empty fallback pages have no receipts. */
  async ackReadyFanoutPages(pages: readonly FanoutPage[]): Promise<number> {
    const groups = this.fanoutGroups;
    if (!groups || !this.readyFanout) throw new TypeError('Enable readyFanout on all clients in this namespace');
    const { entries, total } = this.pageReceipts(pages, groups.length);
    return entries.length ? this.engine.run('e:jointAck', { groups, pages: entries, [ackTotal]: total }) : 0;
  }

  private pageReceipts(pages: readonly FanoutPage[], width: number, strict = false) {
    if (!Array.isArray(pages) || pages.length > MAX_READY_PAGES) throw new RangeError('Expected at most 32 pages');
    const entries: [string, boolean, string[]][] = [];
    const page = { seen: strict ? new Map<number | string, string>() : undefined, shards: this.shardCount, owner: -1, total: 0 };
    for (const { lane, scheduled, blocks } of pages) {
      const key = String(laneParam(lane));
      if (!Array.isArray(blocks) || typeof scheduled !== 'boolean') throw new TypeError('Invalid fanout page');
      if (!blocks.length) continue;
      entries.push([key, scheduled, fanoutReceipts(blocks, width, page)]);
    }
    const { total } = page;
    if (entries.length) eventLimit(total);
    return { entries, total };
  }

  #partial?: PartialFrames;

  override close() {
    this.#partial?.clear();
    this.persistence?.stop();
    this.retention.stop();
    return super.close();
  }

  private fanoutPage(rows: unknown, width: number, frames?: ReturnType<PartialFrames['frames']>) {
    if (rows === -4) return { blocks: [], fallback: true };
    if (!Array.isArray(rows)) throw new Error('Invalid fanout response');
    const blocks = new Array<FanoutBlock>(rows.length);
    for (let i = 0; i < rows.length; i++) {
      const [header, data, raw, times] = rows[i];
      const meta = JSON.parse(header.toString());
      const cached = rows[i].length === 1 ? frames?.get(meta.frame) : undefined;
      const ids = cached ? cached.wire : raw;
      if (!this.frame || (!cached && !Buffer.isBuffer(data)) || !Buffer.isBuffer(ids) || meta.roots.length !== width * 34 ||
          (cached && (!meta.bin || meta.separate || meta.count * 16 >= ids.length)))
        throw new Error('Invalid fanout claim');
      const vector = meta.bin ? ids : ids.toString();
      const schedule = cached ? cached.schedule : times;
      const n = vector.length / (meta.bin ? 16 : 36);
      const partial = meta.count < n && !meta.separate;
      const last = meta.first - 1 + meta.count >= n;
      const retain = frames && typeof meta.frame === 'string' && partial && meta.bin && !this.closing;
      const decoded = cached?.plain ?? (partial && !retain ? this.partialFrame(data, last) : this.frame.decodeFrame(data));
      const limits = decoded.length > this.decoder!.max ? this.decoder : undefined;
      const block = fanoutBlock(meta, decoded, vector, schedule, limits);
      if (retain && last) this.#partial!.take(meta.frame);
      else if (retain && !cached) this.#partial!.keep(meta.frame, ids, decoded, schedule);
      blocks[i] = block;
    }
    return { blocks, fallback: false };
  }

  /** Confirm intact blocks only. The result counts originals, regardless of group count. */
  async ackFanoutBlocks(lane: LaneId, blocks: readonly FanoutBlock[]): Promise<number> {
    const groups = this.fanoutGroups;
    if (!groups) throw new TypeError('Configure fanoutGroups on the queue');
    return this.engine.run('e:jointAck', {
      lane: String(laneParam(lane)), groups, ids: fanoutReceipts(blocks, groups.length)
    });
  }

  /**
   * Confirm intact blocks from this lane and claim more in the same Valkey call.
   * A short ACK claims nothing: `acknowledged` then counts what was confirmed.
   */
  async turnFanoutBlocks(lane: LaneId, previous: readonly FanoutBlock[], limit: number, options: ConsumeEventOptions = {}):
    Promise<{ acknowledged: number; blocks: FanoutBlock[]; fallback: boolean }> {
    if (this.closing) throw new Error('Queue closed');
    const groups = this.fanoutGroups;
    if (!groups) throw new TypeError('Configure fanoutGroups on the queue');
    const { scheduled = false, worker } = options;
    if (typeof scheduled !== 'boolean') throw new TypeError('Expected boolean scheduled');
    if (!Array.isArray(previous)) throw new TypeError('Expected previous blocks');
    const key = String(laneParam(lane));
    limit = eventLimit(limit);
    const name = worker === undefined ? undefined : consumerName(worker);
    const ids = previous.length ? fanoutReceipts(previous, groups.length) : [];
    // fanoutReceipts drops repeated blocks, so count its tokens.
    let expected = 0;
    for (const token of ids) expected += Number(token.slice(34 * groups.length));
    const { rows, frames } = await this.jointRead(key, groups, limit, scheduled, name,
      expected ? { pages: [[key, null, ids]], expected } : undefined);
    // A count instead of rows: the ACK settled this many and nothing was claimed.
    if (expected && typeof rows === 'number' && rows >= 0) {
      if (!Number.isInteger(rows) || rows > expected) throw new Error('Invalid fanout response');
      return { acknowledged: rows, blocks: [], fallback: false };
    }
    return { acknowledged: expected, ...this.fanoutPage(rows, groups.length, frames) };
  }

  /** ACK the previous live receipt and claim at most one event in the same call. */
  turnEvent(
    lane: LaneId,
    group: string,
    previous: string | null,
    options: ConsumeEventOptions = {}
  ): Promise<{ acknowledged: boolean; event: DeliveredEvent | null }> {
    if (this.closing) return Promise.reject(new Error('Queue closed'));
    const result = this.executeTurn(lane, group, previous, options);
    return this.fastSingle ? this.track(result) : result;
  }

  /** Confirm one successful original across all configured groups and claim at most one more. */
  turnFanout(lane: LaneId, previous: string | null, options: ConsumeEventOptions = {}): Promise<FanoutTurn> {
    if (this.closing) return Promise.reject(new Error('Queue closed'));
    return this.track(this.executeFanout(lane, previous, options));
  }

  private async executeFanout(lane: LaneId, previous: string | null, options: ConsumeEventOptions): Promise<FanoutTurn> {
    const groups = this.fanoutGroups;
    if (!groups) throw new TypeError('Configure fanoutGroups on the queue');
    const { scheduled = false, worker } = options;
    if (typeof scheduled !== 'boolean') throw new TypeError('Expected boolean scheduled');
    const index = scheduled ? 1 : 0;
    const entry = this.fanoutRoutes[index];
    let route = entry?.value;
    if (!route || entry.input !== lane) {
      const key = String(laneParam(lane));
      const who = '!' + key + (scheduled ? '|1|' : '|0|') + groups.join('\n');
      route = { lane: key, groups, scheduled, who };
      this.fanoutRoutes[index] = { input: lane, value: route };
    }
    const name = worker === undefined ? '' : consumerName(worker);
    const token = fanoutPrevious(previous, groups.length);
    if ((!token && this.auto && this.pack) || token[14] === '8') {
      let roots = '';
      for (let i = 0; i < token.length; i += 36) {
        if (token.slice(i + 34, i + 36) !== '00') return { acknowledged: false, event: null, fallback: true };
        roots += token.slice(i, i + 34);
      }
      const page = await this.readFanout(route.lane, groups, 1, scheduled, name || undefined, roots);
      if (!page) return { acknowledged: false, event: null, fallback: true };
      const { blocks: [block], fallback } = page;
      if (!block) return { acknowledged: !!token, event: null, fallback };
      const receipts = groups.map((_, i) => block.receipt(i, 0));
      return { acknowledged: !!token, fallback: false, event: {
        eventId: block.eventId(0), type: block.type, payload: block.payload(0), attempt: block.attempt,
        scheduledAt: block.scheduledAt(0), expiresAt: block.expiresAt(0), ackDueAt: block.ackDueAt,
        receipt: receipts.join(''), receipts
      } };
    }
    let ticket: ReturnType<typeof fanoutTicket> | undefined;
    let row: number | Buffer;
    let acknowledged: boolean;
    if (this.engine instanceof Engine) {
      ticket = fanoutTicket(groups.length);
      row = await this.engine.turn(route.who, token, ticket.token, name, 2);
      if (row === -1 || row === -4)
        row = await this.engine.run('e:fanout', { ...route, previous: token || undefined, force: row === -4 });
      acknowledged = !!token && (row === 0 || row === 1 || Buffer.isBuffer(row));
    } else {
      ({ row, ticket, acknowledged } = await this.engine.fanout(route, token, name));
    }
    if (!Buffer.isBuffer(row)) {
      if (row !== 0 && row !== 1 && row !== -2 && row !== -4) throw new Error('Unexpected fanout reply');
      return { acknowledged, event: null, fallback: row !== 0 };
    }
    if (!ticket) throw new Error('Missing fanout ticket');
    const event = this.singleEvent(row, ticket.token, scheduled);
    return { acknowledged, event: Object.assign(event, { receipts: ticket.receipts }), fallback: false };
  }

  private singleEvent(row: Buffer, seed: string, scheduled: boolean): DeliveredEvent {
    // Claim time, TTL, timeout, due time, UUID, codec, type and payload.
    const end = 86 + row[85];
    if (row.length < 87 || row.length < end || !row[85] || row[85] > 128 || (row[84] !== 48 && row[84] !== 49))
      throw new Error('Invalid delivery');
    const body = row.subarray(end);
    if (row[84] !== 49) this.decoder!.checkSize(body);
    const at = digits(row, 35);
    const ttlMs = digits(row, 13);
    return {
      eventId: row.toString('latin1', 48, 84), type: row.toString('latin1', 86, end),
      payload: row[84] === 49 ? this.decoder!.decode(body) : body,
      receipt: seed, attempt: 1,
      scheduledAt: scheduled ? new Date(at) : null,
      expiresAt: ttlMs ? new Date(at + ttlMs) : null,
      ackDueAt: new Date(digits(row, 0) + digits(row, 26, 9))
    };
  }

  private async executeTurn(lane: LaneId, group: string, previous: string | null, options: ConsumeEventOptions) {
    let token = previous === null ? undefined : normalizedUuid(previous);
    let confirmed = false;
    let cold = false;
    if (this.fastSingle && this.decoder) {
      const { scheduled = false, worker } = options;
      if (typeof scheduled !== 'boolean') throw new TypeError('Expected boolean scheduled');
      let route = this.turns.get(options);
      if (!route || route.lane !== lane || route.group !== group || route.scheduled !== scheduled || route.worker !== worker) {
        const key = String(laneParam(lane));
        const who = key + (scheduled ? '|1|' : '|0|') + consumerName(group);
        if (worker !== undefined) consumerName(worker);
        route = { lane, key, group, scheduled, who, worker };
        if (typeof options === 'object') this.turns.set(options, route);
      }
      options = route;
      if (this.regularReads) {
        const rows = await this.claimRows(lane, group, 1, route, token, token ? 'turn' : 'probe');
        if (rows === null) return { acknowledged: false, event: null };
        if (rows !== -1) {
          const event = this.unpack(rows, false)[0] as DeliveredEvent | undefined;
          return { acknowledged: !!token, event: event ?? null };
        }
        this.regularReads = false;
      }
      const { who } = route;
      const name = worker ?? '';
      let seed: string = randomUUID();
      let row: number | Buffer;
      if (this.engine instanceof Engine) row = await this.engine.turn(who, token ?? '', seed, name);
      else {
        const result = await this.engine.turn(who, token ?? '', seed, name);
        row = result.row;
        seed = result.seed;
        confirmed = result.acknowledged;
        if (confirmed) token = undefined;
      }
      if (row === -2 || row === 0) return { acknowledged: confirmed || (row === 0 && !!token), event: null };
      if (Buffer.isBuffer(row)) return { acknowledged: confirmed || !!token, event: this.singleEvent(row, seed, scheduled) };
      if (row !== -1 && row !== -4) throw new Error('Unexpected claim result');
      if (row === -1) this.regularReads = true;
      cold = row === -1 && (this.engine instanceof Engine || this.engine.readShard !== undefined);
    }
    const rows = await this.claim(lane, group, 1, options, token, cold);
    return { acknowledged: confirmed || (!!token && rows !== null), event: rows?.[0] ?? null };
  }

  private async claim(
    lane: LaneId, group: string, limit: number, options: ConsumeEventOptions, previous?: string, cold?: boolean
  ): Promise<DeliveredEvent[] | null> {
    const rows = await this.claimRows(lane, group, limit, options, previous, cold, undefined, true);
    if (rows?.single) return [rows.single as DeliveredEvent];
    return rows === null ? null : (this.unpack(rows, false) as DeliveredEvent[]);
  }

  private claimRows(
    lane: LaneId, group: string, limit: number,
    { scheduled = false, worker, readShard, fair, maxCost }: EventReadOptions, previous?: string, cold?: boolean | 'probe' | 'turn',
    leaseClock?: true, single?: true,
  ) {
    if (readShard !== undefined) {
      this.checkReadShard(readShard);
      if (previous) throw new TypeError('A turn must follow its receipt shard');
    }
    if (typeof scheduled !== 'boolean') throw new TypeError('Expected boolean scheduled');
    eventLimit(limit);
    const route = subscriber(lane, group);
    if (fair !== undefined && typeof fair !== 'boolean') throw new TypeError('Expected boolean fair');
    if (maxCost !== undefined && (!fair || !Number.isSafeInteger(maxCost) || maxCost < 1))
      throw new RangeError('Expected a positive maxCost with fair');
    if (fair) {
      return this.engine.run('e:claim', { ...route, limit, fair, maxCost, decode: !!this.decoder,
        worker: worker === undefined ? undefined : consumerName(worker), seed: randomUUID(), readShard, leaseClock,
      }, [], fairIndexes);
    }
    const window = scheduled && limit === 1 && this.decoder
      ? (this.#partial ??= new PartialFrames()).scheduledWindow() : undefined;
    const reference = window ? (rows: EventRows, key: string) => {
      const hit = this.#partial?.peek(key);
      if (!hit) return false;
      rows.cache = new Map([[key, hit]]);
      return true;
    } : undefined;
    const frames = !window && limit < 64 && this.#partial?.frames(route.lane, scheduled, true);
    const cache = frames && frames.size ? frames : undefined;
    const split = single && limit === 1 && this.auto && !cold && this.decoder && this.decoder.max >= FRAME_LIMIT ? (rows: EventRows) => {
      if (cache) rows.cache = cache;
      const events = this.unpack(rows, false) as DeliveredEvent[];
      return events.map(event => ({ ...event, payload: copyRange(event.payload, 0, event.payload.length) }));
    } : undefined;
    const reply = this.engine.run('e:claim', {
      ...route, split, window, reference, cache: cache && Array.from(cache.keys()),
      limit,
      scheduled,
      decode: !!this.decoder,
      worker: worker === undefined ? undefined : consumerName(worker),
      seed: randomUUID(),
      previous, cold, readShard, leaseClock,
    });
    if (!cache) return reply;
    return reply.then(rows => {
      if (Array.isArray(rows) && rows.length) Object.assign(rows, { cache });
      return rows;
    });
  }

  private deadPage(rows: DeadPage): DeadLetter[] {
    const ordinary: EventRows = [];
    const out: DeadLetter[] = [];
    let count = 0;
    for (const row of rows) {
      if (row.length === 2) {
        ordinary.push(row);
        count++;
        continue;
      }
      const [head, data, raw, schedule, ranks] = row;
      if (!this.frame || !Buffer.isBuffer(data) || !Buffer.isBuffer(raw) || !Array.isArray(ranks)) throw new Error('Invalid expired frame');
      const m = JSON.parse(head.toString());
      const ids = m.bin ? unpackIds(raw) : raw.toString();
      const bodies = this.readBodies(data);
      const n = bodies.length;
      if (n < 1 || n > 64 || ids.length !== 36 * n || !ranks.length || ranks.length > n ||
          (schedule && (schedule.length !== 3 * n || m.times || m.map)) ||
          (m.times && m.times.length !== n) || (m.map && m.map.length !== n))
        throw new Error('Invalid expired frame layout');
      const timeout = m.timeout;
      if (timeout !== undefined && (!Number.isSafeInteger(timeout?.due) ||
          (timeout.worker != null && typeof timeout.worker !== 'string'))) throw new Error('Invalid ACK timeout');
      const slots = packetSlots(n, 0, n, m.map, schedule)!;
      let low = 0, high = 0;
      for (const code of ranks) {
        const offset = code >>> 6, rank = code & 63;
        const bit = 1 << rank;
        if (!Number.isInteger(code) || code < 0 || code >= 64000 || rank >= n || out[offset] ||
            ((rank < 32 ? low : high) & bit))
          throw new Error('Invalid expired event position');
        if (rank < 32) low |= bit;
        else high |= bit;
        const pos = slots[rank];
        const at = schedule ? m.at + (scheduleWord(schedule, rank) >>> 6) : m.times ? m.times[pos] : m.at;
        const ex = m.ttl ? at + m.ttl : m.ex;
        if ((at !== false && !Number.isSafeInteger(at)) || (!(timeout && ex === false) && !Number.isSafeInteger(ex)))
          throw new Error('Invalid expired event time');
        out[offset] = {
          eventId: ids.slice(pos * 36, pos * 36 + 36), type: m.kind, attempt: timeout ? 1 : 0,
          reason: timeout ? 'ack_timeout' : 'expired', worker: timeout?.worker ?? null,
          payload: ranks.length === n ? bodies[pos] : Buffer.from(bodies[pos]),
          scheduledAt: at === false ? null : new Date(at), expiresAt: ex === false ? null : new Date(ex),
          failedAt: new Date(timeout?.due ?? ex),
        };
        if (m.fair) keyFrame(out, offset, 1, m.fair, pos);
        count++;
      }
    }
    if (!out.length) return this.unpack(ordinary, true) as DeadLetter[];
    if (out.length > count) throw new Error('Missing expired event');
    let next = 0;
    for (const event of this.unpack(ordinary, true) as DeadLetter[]) {
      while (out[next]) next++;
      out[next++] = event;
    }
    return out;
  }

  /** Newest first. Pass the last letter of a page as before to read the next one. An empty page is the end. */
  async deadLetters(
    lane: LaneId, group: string, limit = 100, before?: Pick<DeadLetter, 'eventId' | 'failedAt'>
  ): Promise<DeadLetter[]> {
    const rows = await this.engine.run('e:dead', { ...subscriber(lane, group), limit: eventLimit(limit),
      before: before && [millis(before.failedAt), normalizedUuid(before.eventId)] });
    if (this.shardCount === 1) return this.deadPage(rows);
    return (rows as DeadPage[]).flatMap(page => this.deadPage(page)).sort((a, b) =>
      +b.failedAt - +a.failedAt || (a.eventId < b.eventId ? 1 : -1));
  }

  /**
   * Keep polling after handler, settlement and connection errors, which go to onError. Drain handlers and
   * measurements on abort. Await close() outside worker callbacks.
   */
  async runEventWorkers(
    lane: LaneId,
    group: string,
    handler: (event: DeliveredEvent) => void | PromiseLike<void>,
    options: EventWorkerOptions = {}
  ): Promise<void> {
    if (this.closing) throw new Error('Queue closed');
    const { onError = this.report, maxInFlight } = options;
    if (typeof handler !== 'function' || typeof onError !== 'function') throw new TypeError('Expected worker callbacks');
    if (maxInFlight !== undefined && (!Number.isSafeInteger(maxInFlight) || maxInFlight < 1))
      throw new RangeError('Expected a positive maxInFlight');
    const limit = eventLimit(options.limit ?? 64);
    let free = maxInFlight ?? Infinity;
    const stop = this.stopWorkers ??= new AbortController();
    const linked = options.signal ? linkSignals(stop.signal, options.signal) : null;
    const signal = linked?.signal ?? stop.signal;
    const poll = async (_: number, wake: () => void) => {
      // Reserve before the claim, then keep only what it returned.
      let held = Math.min(limit, free);
      free -= held;
      try {
        return await this.processBatch(lane, group, handler, { ...options, limit: held }, onError, count => {
          if (count === held) return;
          free += held - count;
          held = count;
          wake();
        });
      } finally { free += held; }
    };
    try {
      await this.track(pollWorkers(poll, { ...options, signal }, false, { onError, ready: () => free > 0 }));
    } finally {
      linked?.dispose();
    }
  }

  /** Process one batch and propagate handler and ACK errors. */
  async processEvents(
    lane: LaneId,
    group: string,
    handler: (event: DeliveredEvent) => void | PromiseLike<void>,
    options: ProcessEventsOptions = {}
  ): Promise<number> {
    if (this.closing) throw new Error('Queue closed');
    return this.track(this.processBatch(lane, group, handler, options));
  }

  private async processBatch(
    lane: LaneId,
    group: string,
    handler: (event: DeliveredEvent) => void | PromiseLike<void>,
    options: ProcessEventsOptions,
    onError?: (error: Error) => unknown,
    claimed?: (count: number) => void,
  ): Promise<number> {
    if (typeof handler !== 'function') throw new TypeError('Expected an event handler');
    const limit = eventLimit(options.limit ?? 64);
    const concurrency = eventLimit(options.concurrency ?? 1);
    const rows = await this.claimRows(lane, group, limit, options, undefined, undefined, true);
    if (!rows.length) {
      claimed?.(0);
      return 0;
    }
    const leaseClock = rows.pop();
    if (typeof leaseClock !== 'number' || !Number.isFinite(leaseClock)) throw new Error('Invalid claim clock');
    const events = this.unpack(rows, false) as DeliveredEvent[];
    claimed?.(events.length);
    // Snapshot before invoking handlers, which may mutate their event objects.
    const deadlines = new Array<number>(events.length);
    const tickets = new Array<string>(events.length);
    let earliest = Infinity;
    for (let i = 0; i < events.length; i++) {
      const event = events[i];
      tickets[i] = event.receipt;
      deadlines[i] = leaseClock + event.ackDueAt.getTime();
      earliest = Math.min(earliest, deadlines[i]);
    }
    const rejected: string[] = [];
    // Most failures share the first reason. Name only the receipts that differ.
    let firstReason = '';
    const reasons: Record<string, string> = {};
    const errors: unknown[] = [];
    let successes = new Array<string>(events.length);
    let timer: NodeJS.Timeout | undefined;
    let earlyAck: Promise<void> | undefined;
    const acknowledge = async (ids: string[]) => {
      if (!ids.length) return;
      try {
        if ((await this.ackEvents(lane, group, ids)) !== ids.length)
          throw new Error('One or more event ACKs were rejected');
      } catch (error) {
        errors.push(error);
      }
    };
    const flushBeforeDeadline = () => {
      if (timer) return;
      const remaining = earliest - performance.now();
      if (remaining <= 1) return;
      const headroom = Math.min(1000, remaining / 4);
      timer = setTimeout(() => {
        const completed = successes.filter(Boolean);
        successes = new Array<string>(events.length);
        earlyAck = acknowledge(completed);
      }, remaining - headroom).unref();
    };
    let next = 0, skipped = 0;
    const work = async () => {
      while (next < events.length) {
        const i = next++;
        if (!(performance.now() < deadlines[i])) {
          skipped++;
          continue;
        }
        try {
          const result = handler(events[i]);
          if (result) {
            flushBeforeDeadline();
            await result;
          }
          successes[i] = tickets[i];
        } catch (cause) {
          const message = typeof cause === 'string' ? cause : cause instanceof Error ? cause.message : '';
          const reason = String(message).slice(0, 512).toWellFormed().replaceAll('\0', '').trim() || 'Event handler failed';
          firstReason ||= reason;
          if (reason !== firstReason) reasons[tickets[i]] = reason;
          rejected.push(tickets[i]);
          errors.push(new Error('Handler failed for ' + events[i].eventId, { cause }));
        }
      }
    };
    try {
      // A synchronous handler can drain the batch in the first call.
      const first = work();
      if (concurrency === 1 || next === events.length) await first;
      else {
        const active = [first];
        while (active.length < concurrency && next < events.length) active.push(work());
        await Promise.all(active);
      }
    } finally {
      clearTimeout(timer);
    }
    if (earlyAck) await earlyAck;
    if (skipped) errors.push(new Error('ACK deadline passed before starting ' + skipped + ' event handler(s)'));
    await acknowledge(earlyAck || rejected.length || skipped ? successes.filter(Boolean) : successes);
    if (rejected.length) {
      try {
        const count = await this.engine.run('e:fail',
          { ...subscriber(lane, group), ids: rejected, reason: firstReason, reasons });
        if (count !== rejected.length) throw new Error('One or more event failure receipts were rejected');
      } catch (error) {
        errors.push(error);
      }
    }
    if (errors.length) {
      const failure = new AggregateError(errors, 'Consumer group processing failed');
      if (!onError) throw failure;
      await onError(failure);
    }
    return events.length;
  }

  async ackEvent(lane: LaneId, group: string, id: string): Promise<boolean> {
    return (await this.engine.run('e:ack', {
      lane: String(laneParam(lane)), name: consumerName(group), ids: [normalizedUuid(id)],
    })) === 1;
  }

  async ackEvents(lane: LaneId, group: string, ids: readonly string[]): Promise<number> {
    return this.engine.run('e:ack', { ...subscriber(lane, group), ids: receipts(ids) });
  }

  async failEvent(lane: LaneId, group: string, id: string, reason: string): Promise<boolean> {
    return (await this.failEvents(lane, group, [id], reason)) === 1;
  }

  async failEvents(lane: LaneId, group: string, ids: readonly string[], reason: string): Promise<number> {
    return this.engine.run('e:fail', {
      ...subscriber(lane, group),
      ids: receipts(ids),
      reason: failureReason(reason),
    });
  }

  /** Give back deliveries that were not processed. They become ready at once and use no attempt. */
  async releaseEvents(lane: LaneId, group: string, ids: readonly string[]): Promise<number> {
    return this.engine.run('e:fail', { ...subscriber(lane, group), ids: receipts(ids), reason: false });
  }

  async redriveEvent(lane: LaneId, group: string, id: string): Promise<boolean> {
    return (await this.redriveEvents(lane, group, [id])) === 1;
  }

  async redriveEvents(lane: LaneId, group: string, ids: readonly string[]): Promise<number> {
    return this.engine.run('e:redrive', { ...subscriber(lane, group), ids: [...new Set(eventUuids(ids))] });
  }

  async discardEvent(lane: LaneId, group: string, id: string): Promise<boolean> {
    return (await this.discardEvents(lane, group, [id])) === 1;
  }

  async discardEvents(lane: LaneId, group: string, ids: readonly string[]): Promise<number> {
    return this.engine.run('e:discard', { ...subscriber(lane, group), ids: [...new Set(eventUuids(ids))] });
  }
  async maintainConsumerEvents(limit = 5000): Promise<number> {
    if (!Number.isInteger(limit) || limit < 1 || limit > 50000) throw new RangeError('Expected limit of 1..50000');
    if (!(this.engine instanceof Engine)) return this.engine.run('e:sweep', { limit });
    let count = 0;
    // Stop after a short page. Lua checks the work budget between whole packets.
    while (count < limit) {
      const step = Math.min(1024, limit - count);
      const n = await this.engine.run('e:sweep', { limit: step });
      count += n;
      if (n < Math.min(256, step)) break;
    }
    return count;
  }

  async storageStats(): Promise<{
    ready: number;
    dead: number;
    bodies: number;
    history: number;
    timers: number;
    legacyBodies: number;
    legacyHistory: number;
  }> {
    return this.engine.json('e:stats', {});
  }

  protected override async maintenance(): Promise<void> {
    if (!(this.engine instanceof Engine)) return this.engine.maintainAssigned();
    const due = await this.engine.maintenanceDue();
    if (!due) return;
    const tasks: Promise<unknown>[] = [];
    if (due & 1) tasks.push(this.maintainConsumerEvents(2048));
    if (due & 2) tasks.push(this.engine.run('g:maintain', { limit: 256, background: true }));
    if (due & 4) tasks.push(this.maintainLegacy(1000));
    await finishMaintenance(tasks);
  }
}
