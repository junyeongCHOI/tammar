import { millis } from './types.js';
import type { BulkBatcher } from './bulk.js';
import type { Batch, Section } from './auto-batch.js';
import { owner, partition, routeId } from './shard-data.js';
import type { PayloadCodec } from './codec.js';
import { bodyFrames, byteaArray, FRAME_LIMIT, normalizedUuid, reserveFrames } from './arrays.js';
import type { FramePool } from './frame-pool.js';
import { rateParams } from './groups.js';
import { laneParam, type LaneId } from './lane.js';
import { dueOrder } from './schedule.js';

export const MAX_READY_PAGES = 32;
export const PAGE_FRAMES = 96;
export const MIN_HINT_LANES = 4;
// Bound each response by uncompressed bytes. One oversized event can still make progress.
export const EVENT_PAGE_BYTES = 64 * 1024 * 1024;

/** Subscription and delivery policy, scoped to one lane and one group name. */
export interface ConsumerGroupOptions {
  /** Exact event types, a dotted prefix ending in .* or *. Empty disables new deliveries. */
  readonly filters?: readonly string[];
  /** 1..604800000 milliseconds from claim. Defaults to 15 minutes. */
  readonly ackTimeoutMs?: number;
  /** Automatic retries after the initial delivery, 0..100. Defaults to zero. */
  readonly maxRetries?: number;
  /** Initial interval after a failure or timeout. Defaults to one second. */
  readonly retryDelayMs?: number;
  /** Ceiling for exponential retry intervals. Defaults to five minutes. */
  readonly retryMaxMs?: number;
  /** Retain unresolved originals even after expiry until explicitly resolved. */
  readonly required?: boolean;
  /** Additional cap per group in each fixed time window. Default null is unlimited. */
  readonly capacity?: number | bigint | null;
  readonly windowSeconds?: number;
}

export interface EventToPublish {
  /** Stable UUID for this event across all retries and consumer groups. */
  readonly eventId: string;
  readonly type: string;
  readonly payload: Buffer | Uint8Array | ArrayBuffer;
  /** Null or omitted for immediate delivery. TTL starts at the scheduled instant. */
  readonly scheduledAt?: Date | null;
  /** All named subscriptions must match this type at publication. */
  readonly requiredGroups?: readonly string[];
  /** Customer that this event belongs to, 1..128 UTF-8 bytes. Only reads with fair: true return it. */
  readonly fairKey?: string;
  /** Size charged to rate limits and to fairKey, an integer of 1..1000000. Defaults to 1. */
  readonly cost?: number;
}

export interface PublishOptions {
  readonly ttlMs?: number;
  /** Applies in addition to each event's own requirements. */
  readonly requiredGroups?: readonly string[];
}

export function eventBuffer(bytes: EventToPublish['payload']): Buffer {
  if (Buffer.isBuffer(bytes)) return bytes;
  if (bytes instanceof Uint8Array) return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (bytes instanceof ArrayBuffer) return Buffer.from(bytes);
  throw new TypeError('Expected a binary payload');
}

export interface ConsumeEventOptions {
  /** False reads immediate events, true reads due scheduled events. */
  readonly scheduled?: boolean;
  /** Optional worker label for diagnostics. It does not define the subscription. */
  readonly worker?: string;
}

export interface FairReadOptions {
  /** Read only events with a fairKey, the least served customer first. Ignores scheduled. */
  readonly fair?: boolean;
  /** Total cost of one read. A larger event is still delivered, alone. */
  readonly maxCost?: number;
}

interface EventBody {
  readonly eventId: string;
  readonly type: string;
  readonly payload: Buffer;
  readonly attempt: number;
  readonly scheduledAt: Date | null;
  readonly expiresAt: Date | null;
  readonly fairKey?: string;
  /** Set only for events published with a fairKey or a cost above 1. */
  readonly cost?: number;
}

export interface DeliveredEvent extends EventBody {
  /** This group's token for this attempt only. */
  readonly receipt: string;
  readonly ackDueAt: Date;
}

export interface DeadLetter extends EventBody {
  readonly reason: string;
  readonly failedAt: Date;
  readonly worker: string | null;
}

export function consumerName(value: string): string {
  if (
    typeof value !== 'string' ||
    value.length === 0 ||
    !value.isWellFormed() ||
    value.trim() !== value ||
    /\p{Cc}/u.test(value) ||
    Buffer.byteLength(value) > 128
  ) {
    throw new TypeError('Expected a trimmed consumer or worker name of 1..128 UTF-8 bytes without controls');
  }
  return value;
}

// Take a snapshot before any batching or shard preflight can yield.
export function groupNames(names: readonly string[]): string[] | undefined {
  if (!Array.isArray(names)) throw new TypeError('Expected an array of required groups');
  if (!names.length) return;
  if (names.length === 1) return [consumerName(names[0])];
  const unique = new Set<string>();
  for (const name of names) unique.add(consumerName(name));
  return [...unique].sort();
}

export function publishOptions(options: PublishOptions) {
  if (!options || Array.isArray(options)) throw new TypeError('Expected publication options');
  const { ttlMs, requiredGroups } = options;
  return { ttlMs, groups: requiredGroups === undefined ? undefined : groupNames(requiredGroups) };
}

const typePattern = /^[a-zA-Z0-9_-]+(?:\.[a-zA-Z0-9_-]+)*$/;

export function eventType(value: string): string {
  if (typeof value !== 'string' || value.length > 128 || !typePattern.test(value)) {
    throw new TypeError('Expected a dotted event type of 1..128 ASCII characters');
  }
  return value;
}

const MAX_COST = 1000000;

/** The stored type carries the key and cost. Event types cannot contain #. */
export function fairType(type: string, key?: string, cost = 1): string {
  if (!Number.isInteger(cost) || cost < 1 || cost > MAX_COST) throw new RangeError('Expected a cost of 1..1000000');
  if (key === undefined) return cost === 1 ? type : type + '#' + cost + '#';
  return type + '#' + cost + '#' + consumerName(key);
}

export function splitFair(event: { type: string; fairKey?: string; cost?: number }) {
  const { type } = event;
  const first = type.indexOf('#');
  if (first < 0) return;
  const second = type.indexOf('#', first + 1);
  event.type = type.slice(0, first);
  if (second + 1 < type.length) event.fairKey = type.slice(second + 1);
  event.cost = Number(type.slice(first + 1, second));
}

/** New events of one type for a customer each. The script stores such columns faster than separate items. */
export function publishColumns({ items, fair, packed }: { items: unknown[][]; fair?: boolean; packed?: boolean }) {
  if (!fair || packed || items.length < 2) return;
  const ids: string[] = [], costs: string[] = [], keys: string[] = [], enc: boolean[] = [];
  let sigs = '', type: string | undefined;
  for (const [id, sig, kind, at, , pos, encoded, verified, ...rest] of items as [string, string, string, ...unknown[]][]) {
    const first = kind.indexOf('#'), second = kind.indexOf('#', first + 1);
    if (first < 0 || second + 1 === kind.length || at !== false || pos || verified || rest.length) return;
    if (type === undefined) type = kind.slice(0, first);
    else if (first !== type.length || !kind.startsWith(type)) return;
    ids.push(id);
    sigs += sig;
    costs.push(kind.slice(first + 1, second));
    keys.push(kind.slice(second + 1));
    enc.push(encoded === true);
  }
  // Duplicate IDs need the error of the general path.
  if (new Set(ids).size !== ids.length) return;
  const common = <T>(values: T[]) => values.every((value) => value === values[0]) ? values[0] : undefined;
  const cost = common(costs);
  return { ids, rows: { ids: ids.join(''), sigs, type, keys, cost, costs: cost === undefined ? costs : undefined, enc: common(enc) ?? enc } };
}

export function eventFilters(filters: readonly string[]): string[] {
  if (!Array.isArray(filters) || filters.length > 256) throw new RangeError('Expected 0..256 event filters');
  for (const filter of filters) {
    if (filter === '*') continue;
    if (typeof filter !== 'string' || filter.length > 128) throw new TypeError('Invalid event filter');
    eventType(filter.endsWith('.*') ? filter.slice(0, -2) : filter);
  }
  return [...new Set(filters)].sort();
}

export function consumerArgs(lane: LaneId, group: string, options: ConsumerGroupOptions) {
  const {
    filters = ['*'],
    ackTimeoutMs = 900000,
    maxRetries = 0,
    retryDelayMs = 1000,
    retryMaxMs = 300000,
    required = false,
    capacity = null,
    windowSeconds = 1,
  } = options;
  const week = 7 * 24 * 60 * 60 * 1000;
  if (!Number.isInteger(ackTimeoutMs) || ackTimeoutMs < 1 || ackTimeoutMs > week) {
    throw new RangeError('Expected ackTimeoutMs of 1..604800000');
  }
  if (!Number.isInteger(maxRetries) || maxRetries < 0 || maxRetries > 100) {
    throw new RangeError('Expected maxRetries of 0..100');
  }
  if (
    !Number.isInteger(retryDelayMs) ||
    !Number.isInteger(retryMaxMs) ||
    retryDelayMs < 0 ||
    retryMaxMs < retryDelayMs ||
    retryMaxMs > week
  ) {
    throw new RangeError('Expected 0 <= retryDelayMs <= retryMaxMs <= 604800000');
  }
  if (typeof required !== 'boolean') throw new TypeError('Expected a boolean required flag');
  rateParams(capacity, windowSeconds);
  return {
    lane: String(laneParam(lane)),
    name: consumerName(group),
    config: {
      filters: eventFilters(filters),
      ackTimeoutMs,
      maxRetries,
      retryDelayMs,
      retryMaxMs,
      required,
      capacity: capacity === null ? false : String(capacity),
      seconds: windowSeconds,
      paused: false,
      used: '0',
    },
  };
}

export function eventLimit(count: number): number {
  if (!Number.isInteger(count) || count < 1 || count > 1000) throw new RangeError('Expected 1..1000 events');
  return count;
}

export function eventUuids(ids: readonly string[]): string[] {
  if (!Array.isArray(ids)) throw new TypeError('Expected an array of UUIDs');
  eventLimit(ids.length);
  const normalized = new Array<string>(ids.length);
  for (let i = 0; i < normalized.length; i++) normalized[i] = normalizedUuid(ids[i]);
  return normalized;
}

export function failureReason(error: string): string {
  if (typeof error !== 'string' || !error || !error.isWellFormed() || error.includes('\0') || Buffer.byteLength(error) > 2048) {
    throw new TypeError('Expected an error of 1..2048 UTF-8 bytes without NUL');
  }
  return error;
}

/** Read each event once so admission and encoding use the same payloads. */
export function prepareEvents(events: readonly EventToPublish[], codec?: PayloadCodec, width = 1, vectorAbove = Infinity,
  requiredGroups?: string[]) {
  if (!Array.isArray(events)) throw new TypeError('Expected an array of events');
  const length = eventLimit(events.length);
  const vector = width === 1 && length > vectorAbove;
  let bytes = 0;
  const ids = new Array<string>(length);
  let firstType = '', lastType = '';
  let keyed = false;
  let types: string[] | undefined;
  let requiredByType: Map<string, Set<string>> | undefined;
  const payloads = new Array<Buffer>(length);
  let times: number[] | undefined;
  // Direct lookup per row. Preserve the first-seen shard order for submission.
  const slots = width > 1 && length > 1 ? new Array<number[]>(width) : undefined;
  const groups = slots && new Map<number, number[]>();
  for (let i = 0; i < length; i++) {
    const event = events[i];
    const uuid = event.eventId;
    // A direct packet validates its UUID vector in one native call before dispatch.
    const route = vector ? 0 : routeId(uuid, width);
    ids[i] = route & 256 ? uuid.toLowerCase() : uuid;
    if (slots) {
      const shard = route & 255;
      const group = slots[shard];
      if (group) group.push(i);
      else {
        slots[shard] = [i];
        groups!.set(shard, slots[shard]);
      }
    }
    let type = event.type;
    if (!i || type !== lastType) eventType(lastType = type);
    if (event.fairKey !== undefined || event.cost !== undefined) {
      const plain = type;
      type = fairType(type, event.fairKey, event.cost);
      keyed ||= type !== plain;
    }
    if (!i) firstType = type;
    else if (type !== firstType) {
      types ??= new Array<string>(length).fill(firstType);
      types[i] = type;
    }
    const names = event.requiredGroups;
    if (names !== undefined) {
      if (!Array.isArray(names)) throw new TypeError('Expected an array of required groups');
      if (names.length) {
        // Subscribers depend only on lane and type, even across delivery modes.
        requiredByType ??= new Map();
        let set = requiredByType.get(type);
        if (!set) requiredByType.set(type, set = new Set());
        for (const name of names) set.add(consumerName(name));
      }
    }
    const body = eventBuffer(event.payload);
    const size = body.length;
    if (!size) body.subarray(0, 0);
    codec?.checkLength(size);
    bytes += size;
    payloads[i] = body;
    const at = event.scheduledAt;
    if (at != null) {
      times ??= new Array<number>(length);
      times[i] = millis(at);
    }
  }
  // One type needs one list. Only a mixed batch carries requirements by type.
  if (requiredByType && !types) {
    requiredGroups = [...new Set([...requiredGroups ?? [], ...requiredByType.get(firstType)!])].sort();
    requiredByType = undefined;
  }
  return { ids, firstType, types, payloads, times, bytes, width, requiredGroups, requiredByType, keyed,
    groups: groups && groups.size > 1 ? groups : undefined };
}

export function eventBatch(
  lane: LaneId,
  input: ReturnType<typeof prepareEvents>,
  ttl: number | null,
  shards = 1,
  pack = false,
  bulk?: BulkBatcher,
  pool?: FramePool
): Batch | Map<number, Batch> | Promise<number> {
  laneParam(lane);
  const { ids, firstType, payloads, times } = input;
  let { types } = input;
  const length = ids.length;
  const groups = input.width === shards ? input.groups : shards > 1 && partition(ids, (id) => owner(id, shards));
  if (input.keyed) pack = false;
  else if (groups && bulk && !types) {
    const joined = bulk.push(lane, ttl, ids, firstType, times, payloads, groups, input.requiredGroups);
    if (joined) return joined;
  }

  if (!pack) types ??= new Array<string>(length).fill(firstType);
  const snapshot = (indices?: number[]): Batch => {
    let requiredGroups = input.requiredGroups;
    let kind: string[] | string = firstType;
    if (types) {
      const first = types[indices?.[0] ?? 0];
      const rows = indices ?? [...types.keys()];
      if (pack && rows.some(i => types![i] !== first))
        return packTypes(lane, ttl, ids, types, times, payloads, rows, requiredGroups, input.requiredByType);
      kind = pack ? first : indices ? indices.map(i => types![i]) : types;
      const names = pack && input.requiredByType?.get(first);
      if (names) requiredGroups = [...new Set([...requiredGroups ?? [], ...names])].sort();
    }
    const n = indices?.length ?? length;
    let immediate = 0;
    if (pack && times) {
      for (let j = 0; j < n; j++) if (times[indices ? indices[j] : j] === undefined) immediate++;
      indices = dueOrder(times, indices) ?? indices;
    }
    const mixed = immediate > 0 && immediate < n;
    let keys = ids, rows = payloads, timestamps = times;
    const later = mixed ? new Array<Buffer>(n - immediate) : undefined;
    if (indices || mixed) {
      keys = new Array<string>(n);
      rows = new Array<Buffer>(mixed ? immediate : n);
      timestamps = times && new Array<number>(n);
      // Route once, keeping the order within each mode and a single shard ID check.
      for (let j = 0, next = 0, due = 0; j < n; j++) {
        const i = indices ? indices[j] : j;
        let slot: number;
        if (later && times![i] !== undefined) {
          slot = immediate + due;
          later[due++] = payloads[i];
        } else {
          slot = next++;
          rows[slot] = payloads[i];
        }
        keys[slot] = ids[i];
        if (timestamps) timestamps[slot] = times![i];
      }
    }
    const envelopes = pool && pack && !groups && !later && n > 64
      ? reserveFrames(pool, n, input.bytes) : undefined;
    const batch = packEventBatch(lane, ttl, keys, kind, timestamps, rows, later, pack, input.bytes, envelopes);
    if (input.keyed) batch.keyed = true;
    if (requiredGroups) batch.requiredGroups = requiredGroups;
    if (!pack && input.requiredByType) batch.requiredByType = input.requiredByType;
    return batch;
  };
  if (!groups) return snapshot();
  const parts = new Map<number, Batch>();
  for (const [shard, indices] of groups) parts.set(shard, snapshot(indices));
  return parts;
}

// Give each type its own frames, immediate ones first. One command can still store them all.
export function packTypes(
  lane: LaneId, ttl: number | null, ids: string[], types: string[], times: number[] | undefined, payloads: Buffer[],
  indices: number[], requiredGroups?: string[], requiredByType?: Map<string, Set<string>>
): Batch {
  const byType = new Map<string, number[]>();
  for (const i of indices) {
    const rows = byType.get(types[i]);
    if (rows) rows.push(i);
    else byType.set(types[i], [i]);
  }
  const frames: Buffer[] = [], order: number[] = [], sections: Section[] = [];
  for (const [type, rows] of byType) {
    const first = order.length, start = frames.length;
    const now = times ? rows.filter(i => times[i] === undefined) : rows;
    const later = times && now.length < rows.length ? rows.filter(i => times[i] !== undefined) : [];
    if (now.length) frames.push(...bodyFrames(now.map(i => payloads[i])));
    const immediate = later.length ? frames.length : start;
    if (later.length) {
      const due = dueOrder(times!, later) ?? later;
      frames.push(...bodyFrames(due.map(i => payloads[i])));
      order.push(...now, ...due);
    } else order.push(...now);
    sections.push({ type, first, immediate, end: frames.length });
  }
  return { kind: 'event', lane, ttl, ids: order.map(i => ids[i]), types: order.map(i => types[i]),
    timestamps: times && order.map(i => times[i]), bodies: frames[0], frames, sections, requiredGroups, requiredByType };
}

function packEventBatch(
  lane: LaneId, ttl: number | null, ids: string[], types: string[] | string, timestamps: number[] | undefined,
  rows: Buffer[], later: Buffer[] | undefined, pack: boolean, bytes = rows.reduce((n, row) => n + row.length, 0),
  envelopes?: Buffer
): Batch {
  const frames = pack && (rows.length > 64 || later || bytes + 20 + rows.length * 4 > FRAME_LIMIT)
    ? bodyFrames(rows, envelopes) : undefined;
  const immediateFrames = later ? frames!.length : undefined;
  if (later) frames!.push(...bodyFrames(later));
  const commonType = typeof types === 'string' ? types : undefined;
  return { kind: 'event', lane, ttl, ids, commonType, types: Array.isArray(types) ? types : undefined,
    timestamps, bodies: frames?.[0] ?? byteaArray(rows), frames, envelopes, immediateFrames };
}
