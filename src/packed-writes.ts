import { writeArrayHeader } from './arrays.js';
import type { PayloadCodec } from './codec.js';
import { compactSchedule } from './schedule.js';
import type { AutoBatchOptions } from './auto-batch.js';

type Frame = [id: string, count: number, ttl?: number | false];

// Larger calls validate their own UUID vector before submission.
export const COMBINE_LIMIT = 256;
// The most destinations that one command accepts.
export const MAX_ROUTES = 32;

export interface Packet {
  lane: string;
  kind: string;
  requiredGroups?: string[];
  ids: string[];
  packedIds?: Buffer;
  separate?: boolean;
  signatures?: Buffer;
  envelopes?: Buffer;
  times?: number[];
  pending?: { codec: PayloadCodec; dates?: number[]; ceiling: number };

  at?: number | false;
  ttl?: number | false;
  coalesce?: number;
  validateOnly?: boolean;
  frames?: Frame[];
  immediateFrames?: number;
  schedule?: Buffer;
  mins?: number[];
  maxes?: number[];
  routes?: Route[];
  sizes?: number[];
  fair?: FairEntry[];
}

/** One customer's frame, with a cost for each event if they differ, or a lone event with its own record. */
export type FairEntry = [type: string, key: string, cost: number | number[], at: number | false, requiredGroups: string[] | false,
  encoded?: boolean, signature?: string];

/** Lane, type, first due time, end of its immediate frames, end of its frames and required groups. */
export type Route = [lane: string, kind: string, at?: number | false, immediate?: number, end?: number, requiredGroups?: string[]];

export type Replay = [Buffer, [number, number, number | null][]][];
interface SlotWrite {
  packet: Packet;
  fold: boolean;
  bodies: Buffer[];
  result: PromiseWithResolvers<number | Replay>;
}

// Finalize an isolated write or a split retry just before dispatch.
export function sealBody(packet: Packet, bodies: Buffer[]) {
  if (!packet.pending) return;
  const { codec } = packet.pending;
  const raw = bodies[0];
  const wire = codec.encode(raw);
  bodies[0] = wire === raw ? codec.rawFrame(raw) : wire;
  packet.pending = undefined;
}

// Preserve the original requests until the store accepts the combined frame.
function joinFrames(writes: SlotWrite[], start: number) {
  const first = writes[start], p = first.packet;
  let end = start + 1, count = p.ids.length, size = first.bodies[0].length;
  while (end < writes.length) {
    const next = writes[end];
    if (!next.fold || !next.packet.pending || next.packet.ttl !== p.ttl || count + next.packet.ids.length > 64) break;
    const bytes = size + next.bodies[0].length - 20;
    if (bytes > p.pending!.ceiling) break;
    count += next.packet.ids.length;
    size = bytes;
    end++;
  }
  if (end === start + 1) return;

  const frames: [string, number][] = [[p.frames![0][0], count]];
  const ids: string[] = [], dates: number[] = [];
  let variable = false;
  for (let i = start; i < end; i++) {
    const q = writes[i].packet;
    ids.push(...q.ids);
    if (q.pending!.dates) dates.push(...q.pending!.dates);
    if (q.schedule) variable = true;
  }
  const clock = variable ? compactSchedule(dates, frames) : undefined;
  if (variable && !clock) return;
  const raw = Buffer.allocUnsafe(size);
  writeArrayHeader(raw, count);
  let offset = 20;
  for (let i = start; i < end; i++) offset += writes[i].bodies[0].copy(raw, offset, 20);
  const packet = { ...p, ids, frames, ...clock };
  return { packet, bodies: [raw], end };
}

interface Send {
  (shard: number, packet: Packet & { routes: Route[] }, bodies: Buffer[]): Promise<number | Replay[]>;
  (shard: number, packet: Packet, bodies: Buffer[]): Promise<number | Replay>;
}

// Collect compatible writes for one event-loop turn without adding a timer.
export class PackedWrites {
  private readonly maxPackItems: number;
  private readonly maxPackBytes: number;

  constructor(options: boolean | AutoBatchOptions | undefined, private readonly send: Send) {
    const limits = typeof options === 'object' ? options : {};
    this.maxPackItems = limits.maxItems ?? 512;
    this.maxPackBytes = Math.min(1048576, limits.maxBytes ?? 1048576);
  }

  run(shard: number, p: Packet, bodies: Buffer[]) {
    if (p.ids.length < this.maxPackItems &&
        (p.ids.length <= COMBINE_LIMIT || (p.packedIds && 2 * p.ids.length <= this.maxPackItems)) &&
        !p.separate && !p.times && !p.routes &&
        (p.validateOnly ? !p.frames && p.packedIds && !bodies.length : p.frames))
      return this.enqueuePack(shard, p, bodies);
    this.beforeDirect(shard, !!p.validateOnly);
    return this.send(shard, p, bodies);
  }

  beforeDirect(shard: number, checking: boolean) {
    if (!this.packs.size) return;
    if (this.checking !== checking) this.flush();
    else this.flushShard(shard);
  }

  private checking = false;
  private scheduled = false;
  private readonly packs = new Map<number, { writes: SlotWrite[]; routes: number; count: number; bytes: number }>();

  private flushShard(shard: number) {
    const group = this.packs.get(shard);
    if (!group) return;
    this.packs.delete(shard);
    void this.writePacks(shard, group.writes);
  }

  flush() {
    for (const shard of this.packs.keys()) this.flushShard(shard);
  }

  // Combine compatible requests in this turn only.
  private enqueuePack(shard: number, packet: Packet, bodies: Buffer[]) {
    // Flush before switching between read-only checks and writes.
    const check = !!packet.validateOnly;
    if (this.checking !== check) {
      this.flush();
      this.checking = check;
    }
    let group = this.packs.get(shard);
    let bytes = 0, fold = false, same = false;
    if (packet.pending) bytes = bodies[0].length;
    else for (const body of bodies) bytes += body.readUInt32BE(10);
    if (group) {
      const a = group.writes[0].packet;
      const prev = group.writes[group.writes.length - 1].packet;
      // Equal destinations share a filter lookup even when schedules need distinct ranges.
      same = prev.lane === packet.lane && prev.kind === packet.kind &&
        prev.requiredGroups?.join('\0') === packet.requiredGroups?.join('\0');
      fold = same && !check && !prev.immediateFrames && !packet.immediateFrames &&
        (prev.at === packet.at || (!!prev.schedule && !!packet.schedule));
      if (!!a.signatures !== !!packet.signatures || group.count + packet.ids.length > this.maxPackItems ||
          group.bytes + bytes > this.maxPackBytes ||
          group.writes.length >= MAX_ROUTES || (!same && group.routes >= 8) || a.coalesce !== packet.coalesce) {
        this.flushShard(shard);
        group = undefined;
      }
    }
    if (bytes >= this.maxPackBytes) return this.send(shard, packet, bodies);
    if (!group) {
      if (!this.scheduled) {
        this.scheduled = true;
        queueMicrotask(() => {
          this.scheduled = false;
          this.flush();
        });
      }
      fold = same = false;
      this.packs.set(shard, group = { writes: [], routes: 0, count: 0, bytes: 0 });
    }
    const result = Promise.withResolvers<number | Replay>();
    group.writes.push({ packet, bodies, fold, result });
    if (!same) group.routes++;
    group.count += packet.ids.length;
    group.bytes += bytes;
    return result.promise;
  }

  private async writePacks(shard: number, writes: SlotWrite[]) {
    if (writes.length > 1) {
      try {
        const first = writes[0].packet;
        const ids: string[] = [], frames: Frame[] = [], bodies: Buffer[] = [];
        const clock = writes.some(w => w.packet.schedule)
          ? { schedule: Buffer.alloc(writes.reduce((n, w) => n + w.packet.ids.length * 3, 0)), mins: [] as number[], maxes: [] as number[] }
          : undefined;
        const routes: Route[] = [];
        const guard = (route: Route, names?: string[]) => {
          if (names) route[5] = names;
          return route;
        };
        for (let i = 0; i < writes.length; i++) {
          const w = writes[i];
          const joined = w.packet.pending && joinFrames(writes, i);
          if (joined) i = joined.end - 1;
          const { packet: p, bodies: data } = joined ?? w;
          if (p.pending) sealBody(p, data);
          if (!p.frames) {
            ids.push(...p.ids);
            routes.push(guard([p.lane, p.kind, false, 0, 0], p.requiredGroups));
            continue;
          }
          const immediate = frames.length + (p.immediateFrames ?? 0);
          if (clock) {
            if (p.schedule) {
              p.schedule.copy(clock.schedule, ids.length * 3);
              clock.mins.push(...p.mins!);
              clock.maxes.push(...p.maxes!);
            } else {
              // Uniform frames need only their time. Keep vector offsets aligned with IDs.
              for (let i = 0; i < p.frames.length; i++) {
                clock.mins.push(p.at || 0);
                clock.maxes.push(p.at || 0);
              }
            }
          }
          ids.push(...p.ids);
          // Reuse the common TTL. Keep differing lifetimes on separate frames, including no expiry.
          if (p.ttl === first.ttl) frames.push(...p.frames);
          else for (const [id, count] of p.frames) frames.push([id, count, p.ttl ?? false]);
          bodies.push(...data);
          if (w.fold) routes[routes.length - 1][4] = frames.length;
          else routes.push(guard([p.lane, p.kind, p.at, immediate, frames.length], p.requiredGroups));
        }
        const batch = {
          kind: first.kind,
          lane: first.lane, ttl: first.ttl, coalesce: first.coalesce, ids, routes,
          sizes: first.validateOnly ? writes.map(w => w.packet.ids.length) : undefined,
          validateOnly: first.validateOnly, frames: first.validateOnly ? undefined : frames,
          packedIds: writes.every(w => w.packet.packedIds) ? Buffer.concat(writes.map(w => w.packet.packedIds!)) : undefined,
          signatures: first.signatures ? Buffer.concat(writes.map(w => w.packet.signatures!)) : undefined,
          ...clock,
        };
        const status = await this.send(shard, batch, bodies);
        if (status === 1) {
          for (const w of writes) w.result.resolve(1);
          return;
        }
        if (first.validateOnly && Array.isArray(status) && status.length === writes.length && status.every(Array.isArray)) {
          for (let i = 0; i < writes.length; i++) writes[i].result.resolve(status[i]);
          return;
        }
        if (status !== 0) throw new Error('Invalid grouped publication result');
      } catch (error) {
        // Never replay ambiguous writes after a connection failure.
        for (const w of writes) w.result.reject(error);
        return;
      }
    }
    // A zero reply guarantees no frames were published. Resolve each conflict independently.
    for (const w of writes) w.result.resolve(this.send(shard, w.packet, w.bodies));
  }
}
