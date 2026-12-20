import { type Admission, QueueCapacityError } from './admission.js';
import { validateMask } from './auto-batch.js';
import { uuidParam, type Block } from './arrays.js';
import type { PayloadCodec } from './codec.js';
import type { ShardBlock } from './types.js';

export interface BufferedOptions {
  maxItems?: number;
  maxWaitMs?: number;
  maxPending?: number;
  maxPendingBytes?: number;
  ttlMs?: number;
  timeoutMs?: number;
}

export type Handler = (eventId: string, payload: Buffer) => void | PromiseLike<void>;

interface Transport {
  send(ids: string[], bodies: Buffer[]): Promise<boolean[]>;
  receive(limit: number): Promise<{ block: ShardBlock; deadline: number } | null>;
  ackBlock(block: Block): Promise<boolean>;
  settle(block: Block, failed: [number, string][]): Promise<boolean>;
  settleItem(block: Block, index: number, error?: string): Promise<boolean>;
  closed(): boolean;
  attach(): void;
  detach(): void;
}

class Pending {
  readonly ids: string[] = [];
  readonly bodies: Buffer[] = [];
  readonly resolve: ((inserted: boolean) => void)[] = [];
  readonly reject: ((error: unknown) => void)[] = [];
  bytes = 0;
}

function errorText(error: unknown): string {
  const text = error instanceof Error ? error.message : typeof error === 'string' ? error : '';
  return text.slice(0, 1024).toWellFormed().replaceAll('\0', '').trim() || 'Worker handler failed';
}

function positive(value: number, name: string): number {
  if (!Number.isSafeInteger(value) || value < 1) throw new RangeError(name + ' must be a positive integer');
  return value;
}

/** Bounded grouping of individual producer calls for a single lane. */
export class BufferedLane {
  private readonly maxItems: number;
  private readonly maxWaitMs: number;
  private readonly releaseSingle: boolean;
  private readonly maxPending: number;
  private readonly maxPendingBytes: number;
  private queued = new Pending();
  private pending = 0;
  private pendingBytes = 0;
  private readonly sends = new Set<Promise<void>>();
  private timer?: NodeJS.Timeout;
  private active?: Promise<number>;
  private closing?: Promise<void>;

  constructor(
    private readonly transport: Transport,
    options: BufferedOptions,
    private readonly admission?: Admission,
    private readonly codec?: PayloadCodec
  ) {
    this.maxItems = positive(options.maxItems ?? 256, 'maxItems');
    this.maxWaitMs = positive(options.maxWaitMs ?? 2, 'maxWaitMs');
    this.releaseSingle = options.maxWaitMs === undefined;
    this.maxPending = positive(options.maxPending ?? this.maxItems * 4, 'maxPending');
    this.maxPendingBytes = positive(options.maxPendingBytes ?? 64 * 1024 * 1024, 'maxPendingBytes');
    if (this.maxItems > 1000 || this.maxWaitMs > 2147483647 || this.maxPending < this.maxItems) {
      throw new RangeError('Expected maxItems <= 1000, maxPending >= maxItems and a valid timer interval');
    }
  }

  /** Resolve after Valkey accepts the batch. Reject when full. */
  enqueue(eventId: string, payload: Buffer): Promise<boolean> {
    if (this.closing || this.transport.closed()) return Promise.reject(new Error('Buffered lane closed'));
    if (!Buffer.isBuffer(payload)) return Promise.reject(new TypeError('Expected a Buffer payload'));
    if (this.pending >= this.maxPending || this.pendingBytes + payload.length > this.maxPendingBytes) {
      return Promise.reject(new QueueCapacityError());
    }
    let copy: Buffer;
    try {
      uuidParam(eventId);
      this.codec?.checkSize(payload);
      if (!payload.length) payload.subarray(0, 0);
      this.admission?.reserve(1, payload.length);
      try { copy = Buffer.from(payload); }
      catch (error) {
        this.admission?.release(1, payload.length);
        throw error;
      }
    } catch (error) {
      return Promise.reject(error);
    }
    if (!this.pending && !this.active) this.transport.attach();
    this.pending++;
    this.pendingBytes += copy.length;
    return new Promise((resolve, reject) => {
      const batch = this.queued;
      batch.ids.push(eventId);
      batch.bodies.push(copy);
      batch.resolve.push(resolve);
      batch.reject.push(reject);
      batch.bytes += copy.length;
      if (batch.ids.length === this.maxItems) this.dispatch();
      else if (!this.timer) {
        this.timer = setTimeout(() => this.dispatch(), this.maxWaitMs);
        if (this.releaseSingle && this.pending === 1) queueMicrotask(() => {
          if (this.queued === batch && batch.ids.length === 1) this.dispatch();
        });
      }
    });
  }

  private dispatch(): void {
    if (!this.queued.ids.length) return;
    clearTimeout(this.timer);
    this.timer = undefined;
    const entries = this.queued;
    this.queued = new Pending();
    const send = this.commit(entries);
    this.sends.add(send);
    const remove = () => {
      this.sends.delete(send);
    };
    void send.then(remove, remove);
  }

  private async commit(batch: Pending): Promise<void> {
    try {
      const mask = await this.transport.send(batch.ids, batch.bodies);
      validateMask(mask, batch.ids.length);
      for (let i = 0; i < mask.length; i++) batch.resolve[i](mask[i]);
    } catch (error) {
      for (const reject of batch.reject) reject(error);
      throw error;
    } finally {
      this.pending -= batch.ids.length;
      this.pendingBytes -= batch.bytes;
      this.admission?.release(batch.ids.length, batch.bytes);
      if (!this.pending && !this.active) this.transport.detach();
    }
  }

  /** Flush pending sends and wait for every group already submitted. */
  async flush(): Promise<void> {
    this.dispatch();
    const results = await Promise.allSettled(this.sends);
    const rejected = results.filter((r) => r.status === 'rejected');
    if (rejected.length)
      throw new AggregateError(
        rejected.map((r) => r.reason),
        'Buffered send failed'
      );
  }

  /** Process one range, invoking the handler once per item. */
  async process(handler: Handler): Promise<number> {
    if (this.closing || this.transport.closed()) throw new Error('Buffered lane closed');
    if (this.active) throw new Error('A receive is already in progress on this lane');
    if (typeof handler !== 'function') throw new TypeError('Expected a message handler');
    if (!this.pending) this.transport.attach();
    this.active = this.handleRange(handler);
    try {
      return await this.active;
    } finally {
      this.active = undefined;
      if (!this.pending) this.transport.detach();
    }
  }

  private async handleRange(handler: Handler): Promise<number> {
    const claim = await this.transport.receive(this.maxItems);
    if (!claim) return 0;
    const { block, deadline } = claim;
    const failures: [number, string][] = [];
    const errors: Error[] = [];
    for (let i = 0; i < block.count; i++) {
      const id = block.eventId(i);
      if (!id) throw new Error('Missing buffered event ID');
      const payload = block.body(i);
      if (!(performance.now() < deadline)) {
        errors.push(new Error('ACK deadline passed before starting ' + (block.count - i) + ' buffered handler(s)'));
        const reasons = new Map(failures);
        const outcomes = await Promise.allSettled(Array.from({ length: i }, async (_, index) => {
          if (!(await this.transport.settleItem(block, index, reasons.get(index))))
            throw new Error('Buffered settlement rejected at index ' + index);
        }));
        for (const outcome of outcomes) if (outcome.status === 'rejected') errors.push(outcome.reason);
        throw new AggregateError(errors, 'Buffered processing failed');
      }
      try {
        const work = handler(id, payload);
        if (work) await work;
      } catch (error) {
        failures.push([i, errorText(error)]);
        errors.push(new Error('Handler failed for ' + id, { cause: error }));
      }
    }
    if (!failures.length) {
      if (!(await this.transport.ackBlock(block))) throw new Error('Buffered range ACK rejected');
      return block.count;
    }
    try {
      if (!(await this.transport.settle(block, failures))) throw new Error('Buffered settlement rejected');
    } catch (error) {
      errors.push(new Error('Buffered settlement failed', { cause: error }));
    }
    throw new AggregateError(errors, 'Buffered processing failed');
  }

  /** Stop accepting new work and settle all accepted operations. */
  close(): Promise<void> {
    this.closing ??= this.drain();
    return this.closing;
  }

  private async drain(): Promise<void> {
    const results = await Promise.allSettled([this.flush(), this.active]);
    for (const result of results) {
      if (result.status === 'rejected') throw result.reason;
    }
  }
}
