import { hash } from 'node:crypto';
import type { Cluster, Redis } from 'ioredis';
import { normalizedUuid } from './arrays.js';
import { checkNamespace } from './endpoint.js';
import { consumerName, type DeliveredEvent } from './events.js';
import { laneParam, type LaneId } from './lane.js';

export interface DeliveryFence {
  /** Atomically reserve a new key. Resolve only after the reservation is durable. */
  reserve(key: string): PromiseLike<'reserved' | 'pending' | 'completed'>;
  /** Durably mark the reserved send successful. Repeated completion must be safe. */
  complete(key: string): PromiseLike<void>;
}

export type DeliveryOptions = {
  /** Match the queue namespace across workers and replays. */
  readonly namespace: string;
  readonly lane: LaneId;
  readonly group: string;
  /** Stable route identifier, including provider account and endpoint when needed. */
  readonly destination: string;
} & (
  | { readonly mode: 'idempotency-key' }
  | { readonly mode: 'fenced'; readonly fence: DeliveryFence }
);

export class DeliveryUncertainError extends Error {
  readonly code = 'TAMMAR_DELIVERY_UNCERTAIN';
  constructor(readonly key: string) {
    super('Previous send is unresolved. Reconcile the destination before redrive.');
    this.name = 'DeliveryUncertainError';
  }
}

function checkDeadline(event: DeliveredEvent) {
  if (!(+event.ackDueAt > Date.now())) throw new Error('Delivery lease expired before send');
}

/**
 * Use with processEvents or runEventWorkers to ACK after this handler resolves.
 * In idempotency-key mode the callback must send the key to a deduplicating provider.
 * In fenced mode use maxRetries: 0 for manual resolution of incomplete sends.
 * Keep fence records and provider deduplication for the full replay window.
 */
export function createDeliveryHandler(
  options: DeliveryOptions,
  send: (event: DeliveredEvent, idempotencyKey: string) => void | PromiseLike<void>,
): (event: DeliveredEvent) => Promise<void> {
  checkNamespace(options.namespace);
  const { destination, mode } = options;
  if (typeof destination !== 'string' || !destination || destination !== destination.trim() ||
      !destination.isWellFormed() || /\p{Cc}/u.test(destination) || Buffer.byteLength(destination) > 512)
    throw new TypeError('Expected a destination identifier of 1..512 UTF-8 bytes without controls');
  if (typeof send !== 'function') throw new TypeError('Expected a send callback');
  if (mode !== 'idempotency-key' && mode !== 'fenced') throw new TypeError('Invalid delivery mode');
  const fence = mode === 'fenced' ? options.fence : undefined;
  if (mode === 'fenced' && (!fence || typeof fence.reserve !== 'function' || typeof fence.complete !== 'function'))
    throw new TypeError('Expected a durable delivery fence');
  const scope = JSON.stringify([
    'tammar-delivery-v1', options.namespace, String(laneParam(options.lane)), consumerName(options.group), destination,
  ]);

  return async (event) => {
    checkDeadline(event);
    const key = hash('sha256', scope + normalizedUuid(event.eventId), 'hex');
    if (fence) {
      let state: Awaited<ReturnType<DeliveryFence['reserve']>>;
      try {
        state = await fence.reserve(key);
      } catch (cause) {
        throw new Error('Delivery reservation failed', { cause });
      }
      if (state === 'completed') return;
      if (state === 'pending') throw new DeliveryUncertainError(key);
      if (state !== 'reserved') throw new Error('Invalid delivery reservation result');
      checkDeadline(event);
    }
    try {
      await send(event, key);
    } catch (cause) {
      throw new Error('Delivery send failed', { cause });
    }
    if (fence) {
      try {
        await fence.complete(key);
      } catch (cause) {
        throw new Error('Delivery completion could not be recorded', { cause });
      }
    }
  };
}

/**
 * Use a Valkey 9+ primary with durable writes and protected keys. The caller owns
 * the connection. Pending reservations have no TTL and require reconciliation.
 */
export function createValkeyDeliveryFence(
  client: Pick<Redis | Cluster, 'call'>,
  options: {
    readonly namespace: string;
    /** Optional TTL on completed reservations only. Must cover all possible redrives and replays. */
    readonly retentionMs?: number;
  },
): DeliveryFence {
  checkNamespace(options.namespace);
  const { retentionMs } = options;
  if (retentionMs !== undefined && (!Number.isSafeInteger(retentionMs) || retentionMs < 1))
    throw new RangeError('Expected a positive completed reservation retention in milliseconds');
  const ttl = retentionMs === undefined ? [] : ['PX', String(retentionMs)];
  const prefix = 'tammar:delivery:' + options.namespace + ':';
  function keyFor(key: string) {
    if (typeof key !== 'string' || !/^[a-f0-9]{64}$/.test(key)) throw new TypeError('Invalid delivery key');
    return prefix + key;
  }
  return {
    async reserve(key) {
      const previous = await client.call('SET', keyFor(key), 'pending', 'NX', 'GET');
      if (previous === null) return 'reserved';
      if (previous === 'pending' || previous === 'completed') return previous;
      throw new Error('Invalid delivery fence state');
    },
    async complete(key) {
      const previous = await client.call('SET', keyFor(key), 'completed', 'IFEQ', 'pending', 'GET', ...ttl);
      if (previous !== 'pending' && previous !== 'completed') throw new Error('Delivery reservation missing or invalid');
    },
  };
}
