import { BaseQueue } from './base.js';
import { consumerName } from './events.js';
import { laneParam, readLane, type LaneId, type LanePage } from './lane.js';
import {
  groupKey,
  groupState,
  rateParams,
  type GroupKey,
  type GroupState,
  type GroupInfo,
  type GroupHibernation,
  type GroupMaintenance,
} from './groups.js';

function quotaKey(key: string): string {
  if (typeof key !== 'string' || !key.trim() || /[\0\uD800-\uDFFF]/u.test(key) || Buffer.byteLength(key) > 256)
    throw new TypeError('Invalid quota key');
  return key;
}

function keysOf<T extends string>(keys: readonly T[], validate: (k: T) => T): T[] {
  if (!Array.isArray(keys)) throw new TypeError('Expected a key array');
  const copy = Array.from(keys, validate);
  if (new Set(copy).size !== copy.length) throw new RangeError('Repeated quota or group key');
  return copy;
}

function rate(capacity: number | bigint | null, seconds: number) {
  rateParams(capacity, seconds);
  return { capacity: capacity === null ? null : String(capacity), seconds };
}

// Decimal order is exact across INT64_MIN..INT64_MAX, including values beyond 2^53.
function ordinal(lane: LaneId): string {
  return (BigInt(laneParam(lane)) + (1n << 63n)).toString().padStart(20, '0');
}
function route(lane: LaneId) {
  return { lane: String(laneParam(lane)), ordinal: ordinal(lane) };
}

export abstract class GroupQueue extends BaseQueue {
  async createLane(lane: LaneId, keys: readonly string[] = []): Promise<void> {
    await this.engine.json('g:lane', { ...route(lane), keys: keysOf(keys, quotaKey) });
  }

  async setQuota(key: string, windowSeconds: number, capacity: number | bigint): Promise<void> {
    if (capacity == null) throw new TypeError('Expected a positive quota');
    await this.engine.json('g:quota', { key: quotaKey(key), ...rate(capacity, windowSeconds) });
  }

  async deleteQuota(key: string): Promise<void> {
    await this.engine.json('g:deleteQuota', { key: quotaKey(key) });
  }

  /** Reserve equal fixed-window shares of a shared quota for the listed groups. */
  async configureFairConsume(parent: string, children: readonly GroupKey[] | null): Promise<void> {
    const key = quotaKey(parent);
    const keys = children === null ? null : keysOf(children, groupKey).sort();
    if (keys && (keys.length < 2 || keys.length > 128 || keys.some(child => child === key))) {
      throw new RangeError('Expected 2..128 different child groups excluding the parent');
    }
    await this.engine.json('g:fair', { key, children: keys });
  }

  async setLaneQuotas(lane: LaneId, keys: readonly string[]): Promise<void> {
    await this.engine.json('g:quotas', { ...route(lane), keys: keysOf(keys, quotaKey) });
  }

  async createGroup(key: GroupKey, capacity: number | bigint | null = null, windowSeconds = 1): Promise<void> {
    await this.engine.json('g:create', { key: groupKey(key), ...rate(capacity, windowSeconds) });
  }

  /** Detach all lanes and wait for the last charged rate window to close. */
  async deleteGroup(key: GroupKey): Promise<void> {
    await this.engine.json('g:delete', { key: groupKey(key) });
  }

  /** Requires every ready, scheduled, in-flight and dead delivery to be settled. */
  async deleteConsumerGroup(lane: LaneId, group: string): Promise<void> {
    await this.engine.json('g:deleteConsumer', { lane: String(laneParam(lane)), name: consumerName(group) });
  }

  async setGroupRate(key: GroupKey, capacity: number | bigint | null, windowSeconds = 1): Promise<void> {
    await this.engine.json('g:rate', { key: groupKey(key), ...rate(capacity, windowSeconds) });
  }

  async configureGroupScale(key: GroupKey, quantum: number): Promise<void> {
    if (!Number.isInteger(quantum) || quantum < 0 || quantum > 65536) {
      throw new RangeError('Expected a group quantum of 0..65536 whole messages');
    }
    await this.engine.json('g:scale', { key: groupKey(key), quantum });
  }

  async setGroupState(key: GroupKey, state: GroupState): Promise<void> {
    await this.engine.json('g:state', { key: groupKey(key), state: groupState(state) });
  }

  async pauseGroup(key: GroupKey): Promise<void> {
    return this.setGroupState(key, 'PAUSED');
  }

  /** Apply an optional rate change in the same revision as the resume. */
  async resumeGroup(key: GroupKey, limit?: { capacity: number | bigint | null; windowSeconds?: number }): Promise<void> {
    if (limit === undefined) return this.setGroupState(key, 'ACTIVE');
    const { capacity, windowSeconds = 1 } = limit;
    await this.engine.json('g:rate', { key: groupKey(key), ...rate(capacity, windowSeconds), resume: true });
  }

  async setGroupHibernation(key: GroupKey, afterSeconds: number | null = 3600): Promise<void> {
    if (
      afterSeconds !== null &&
      (!Number.isInteger(afterSeconds) || afterSeconds < 0 || afterSeconds > 2147483647)
    ) {
      throw new RangeError('Expected a hibernation delay of 0..2147483647 whole seconds or null');
    }
    await this.engine.json('g:delay', { key: groupKey(key), afterSeconds });
  }

  async groupHibernation(key: GroupKey): Promise<GroupHibernation | null> {
    const row = await this.engine.json('g:sleep', { key: groupKey(key) });
    return row
      ? {
          groupKey: key,
          state: row.state,
          afterSeconds: row.afterSeconds ?? null,
          pausedAt: row.pausedAt == null ? null : new Date(row.pausedAt),
          dueAt: row.dueAt == null ? null : new Date(row.dueAt),
          phase: row.phase,
          lanes: BigInt(row.lanes),
          sleeping: BigInt(row.sleeping),
          pending: BigInt(row.pending),
        }
      : null;
  }

  async maintainGroups(limit = 1000): Promise<GroupMaintenance | null> {
    if (!Number.isInteger(limit) || limit < 1 || limit > 10000) {
      throw new RangeError('Expected a maintenance limit of 1..10000 lanes');
    }
    const row = await this.engine.json('g:maintain', { limit });
    return row ? { laneId: readLane(row.laneId), phase: row.phase, changed: row.changed } : null;
  }

  async attachGroup(lane: LaneId, key: GroupKey): Promise<void> {
    await this.engine.json('g:attach', { ...route(lane), key: groupKey(key) });
  }

  async detachGroup(lane: LaneId, key: GroupKey): Promise<void> {
    await this.engine.json('g:detach', { ...route(lane), key: groupKey(key) });
  }

  async setLaneGroups(lane: LaneId, keys: readonly GroupKey[]): Promise<void> {
    await this.engine.json('g:groups', { ...route(lane), keys: keysOf(keys, groupKey) });
  }

  async groupInfo(key: GroupKey): Promise<GroupInfo | null> {
    const row = await this.engine.json('g:info', { key: groupKey(key) });
    return row
      ? {
          groupKey: key,
          state: row.state,
          capacity: row.capacity == null ? null : BigInt(row.capacity),
          windowSeconds: row.seconds,
          used: BigInt(row.used),
          holdUntil: row.hold == null ? null : new Date(row.hold),
        }
      : null;
  }

  async laneGroups(lane: LaneId): Promise<GroupKey[]> {
    const rows = await this.engine.json('g:list', { lane: String(laneParam(lane)) });
    return Array.isArray(rows) ? rows : [];
  }

  async groupLanes(key: GroupKey, page?: LanePage): Promise<LaneId[]> {
    if (page !== undefined && (!Number.isInteger(page.limit) || page.limit < 1 || page.limit > 10000)) {
      throw new RangeError('Expected a page limit of 1..10000 lanes');
    }
    const lanes: LaneId[] = [];
    let after = page?.after;
    const limit = page?.limit ?? 10000;
    for (;;) {
      const rows = await this.engine.json('g:members', {
        key: groupKey(key),
        limit,
        after: after === undefined ? null : ordinal(after),
      });
      if (!Array.isArray(rows)) break;
      for (const id of rows) lanes.push(readLane(id));
      if (page || rows.length < limit) break;
      after = lanes[lanes.length - 1];
    }
    return lanes;
  }
}
