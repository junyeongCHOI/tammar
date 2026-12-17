import { randomFillSync } from 'node:crypto';
import { unpackIds, uuidFlags } from './arrays.js';
import { native } from './native.js';
import type { DeliveredEvent } from './events.js';

export const MAX_FANOUT = 16;

export interface FanoutEvent extends DeliveredEvent {
  /** Independent group receipts in fanoutGroups order. Use receipt for all-success only. */
  readonly receipts: readonly string[];
}

export interface FanoutTurn {
  readonly acknowledged: boolean;
  readonly event: FanoutEvent | null;
  /** Continue with independent turns for a partial or incompatible route. */
  readonly fallback: boolean;
}

export interface FanoutRoute {
  lane: string;
  groups: readonly string[];
  scheduled: boolean;
  who: string;
}

// Cache only entropy, never message data or outstanding receipts. Each UUID
// has fresh random bits and the same owner byte as a normal group receipt.
const entropy = Buffer.allocUnsafeSlow(8 * 1024);
const pages = Array.from({ length: 8 }, (_, i) => entropy.subarray(i * 1024, (i + 1) * 1024));
let next = 0;
const pools: { text: string; position: number }[] = [];

export function fanoutTicket(count: number, shard = 256) {
  let pool = pools[shard];
  const length = 36 * count;
  if (!pool || pool.position + length > pool.text.length) {
    // Refill eight pages at once. Each string pool still holds at most 64 UUIDs.
    if (!next) randomFillSync(entropy);
    const random = pages[next];
    next = (next + 1) % pages.length;
    for (let i = 0; i < random.length; i += 16) {
      if (shard !== 256) random[i] = shard;
      random[i + 6] = (random[i + 6] & 15) | 64;
      random[i + 8] = (random[i + 8] & 63) | 128;
    }
    try {
      pools[shard] = pool = { text: unpackIds(random), position: 0 };
    } finally {
      random.fill(0);
    }
  }
  const start = pool.position;
  const token = pool.text.slice(start, pool.position += length);
  const receipts = new Array<string>(count);
  for (let i = 0; i < count; i++) receipts[i] = token.slice(i * 36, i * 36 + 36);
  return { token, receipts };
}

export function fanoutPrevious(value: string | null, count: number): string {
  if (value === null) return '';
  if (typeof value !== 'string' || value.length !== count * 36 || !Number.isInteger(count) || count < 2 || count > MAX_FANOUT)
    throw new TypeError('Invalid fanout receipt');
  let flags = 0;
  if (native) flags = native.receiptFlags(value);
  else for (let i = 0; i < value.length; i += 36) flags |= uuidFlags(value, i);
  if (flags & 32) throw new TypeError('Invalid fanout receipt');
  return flags & 16 ? value.toLowerCase() : value;
}
