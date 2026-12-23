import type { WorkerPoolOptions } from './workers.js';
import type { Block, ScheduledBlock } from './arrays.js';
import type { ConsumeEventOptions, FairReadOptions } from './events.js';
export interface Ticket {
  readonly eventId: string;
  readonly receipt: string;
}

export interface Message extends Ticket {
  readonly payload: string;
  readonly expiresAt: Date | null;
  readonly ackDueAt: Date;
}

export interface Turn {
  readonly acknowledged: boolean;
  readonly message: Message | null;
}

export interface OneMessage extends Ticket {
  readonly payload: Buffer;
  readonly scheduledAt: Date | null;
  readonly expiresAt: Date | null;
  readonly ackDueAt: Date;
}

export interface OneTurn {
  readonly acknowledged: boolean;
  readonly message: OneMessage | null;
}

export interface ScheduledTurn {
  /** True only when this call newly acknowledged the previous range. */
  readonly acknowledged: boolean;
  readonly group: ScheduledBlock | null;
}

export interface ShardBlock extends Block {
  readonly scheduledAt: Date | null;
  readonly shard: number;
  eventId(index: number): string | null;
}

export interface ShardOptions {
  scheduled?: boolean;
  buffered?: boolean;
  limit?: number;
  timeoutMs?: number;
}

export const DEFAULT_ACK_TIMEOUT_MS = 15 * 60_000;

export interface ScheduledWaitOptions {
  limit?: number;
  timeoutMs?: number;
  /** True for per-event UUIDs, false for sendAtBlock. */
  buffered?: boolean;
  /** Omit to consume any shard, otherwise 0..15. */
  shard?: number;
  /** Only caps idle sleep. Network and handler time are separate. */
  maxPollMs?: number;
  signal?: AbortSignal;
}

// Valkey cjson keeps 14 significant digits. Allow exact addition of time + TTL.
export const MAX_MS = 49_999_999_999_999;

export function millis(at: Date): number {
  const ms = at instanceof Date ? Date.prototype.getTime.call(at) : NaN;
  if (!(Math.abs(ms) <= MAX_MS)) {
    throw new TypeError('Expected valid Date within the millisecond range');
  }
  return ms;
}

export function ttl(ms?: number): number | null {
  if (ms === undefined) return null;
  if (!Number.isSafeInteger(ms) || ms < 1 || ms > MAX_MS) throw new RangeError('Invalid TTL in milliseconds');
  return ms;
}

export interface EventWorkerOptions extends WorkerPoolOptions, ProcessEventsOptions {
  /** Most deliveries held by the whole pool. Unlimited by default. */
  readonly maxInFlight?: number;
  /** Receives every error of a poll. The pool goes on unless this throws. Defaults to onIdleError. */
  readonly onError?: (error: Error) => void | PromiseLike<void>;
}

export interface ProcessEventsOptions extends ConsumeEventOptions, FairReadOptions {
  /** Maximum number of committed deliveries claimed by this call. */
  readonly limit?: number;
  /** Maximum handlers running in parallel within this batch. */
  readonly concurrency?: number;
}
