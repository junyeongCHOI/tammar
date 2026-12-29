import { randomUUID } from 'node:crypto';
import { warnIdle, type Engine } from './engine.js';

interface Options {
  workerGroup?: string;
  workerLeaseMs?: number;
  readShard?: number;
  onIdleError?: (error: Error) => void;
}

export function validateAssignment(options: Options) {
  const { workerGroup, workerLeaseMs, readShard } = options;
  if (workerGroup === undefined) {
    if (workerLeaseMs !== undefined) throw new TypeError('workerLeaseMs requires workerGroup');
    return;
  }
  if (readShard !== undefined) throw new TypeError('Choose workerGroup or readShard');
  if (typeof workerGroup !== 'string' || !workerGroup.trim() || !workerGroup.isWellFormed() ||
      Buffer.byteLength(workerGroup) > 128) throw new TypeError('Invalid workerGroup');
  if (workerLeaseMs !== undefined &&
      (!Number.isInteger(workerLeaseMs) || workerLeaseMs < 300 || workerLeaseMs > 300000))
    throw new RangeError('Expected workerLeaseMs of 300..300000');
}

const none: readonly number[] = [];

/** Assignment directs polling. The atomic claim and receipt still decide delivery. */
export class Assignment {
  private readonly member = randomUUID();
  private readonly key: string;
  private readonly lease: number;
  private readonly onError: (error: Error) => void;
  private shards: readonly number[] = none;
  private encoded = '';
  private until = 0;
  private timer?: NodeJS.Timeout;
  private pending?: Promise<void>;
  private closed = false;

  constructor(private readonly primary: Engine, private readonly count: number, options: Options) {
    this.key = 'workers:' + Buffer.from(options.workerGroup!).toString('base64url');
    this.lease = options.workerLeaseMs ?? 6000;
    this.onError = options.onIdleError ?? warnIdle;
  }

  get active(): readonly number[] {
    return performance.now() < this.until ? this.shards : none;
  }

  refresh(): Promise<void> {
    if (this.closed) return Promise.reject(new Error('Queue closed'));
    if (this.pending) return this.pending;
    clearTimeout(this.timer);
    const start = performance.now();
    const delay = Math.floor(this.lease / 3);
    return this.pending = this.primary.membership(this.key, this.member, this.lease, this.count)
      .then((value) => {
        if (value !== this.encoded) {
          this.shards = value ? value.split(',').map(Number) : none;
          this.encoded = value;
        }
        this.until = start + this.lease;
      })
      .finally(() => {
        this.pending = undefined;
        if (!this.closed) {
          const after = Math.max(20, delay - (performance.now() - start));
          this.timer = setTimeout(() => void this.refresh().catch(this.onError), after).unref();
        }
      });
  }

  async close() {
    this.closed = true;
    clearTimeout(this.timer);
    await this.pending?.catch(() => {});
    const joined = this.until > 0;
    this.until = 0;
    if (joined) await this.primary.membership(this.key, this.member, 0, this.count);
  }
}
