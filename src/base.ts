import { Admission, type PublishLimits } from './admission.js';
import { AutoBatcher, type AutoBatchOptions, type Batch } from './auto-batch.js';
import { Backoff } from './backoff.js';
import type { BulkBatcher } from './bulk.js';
import type { BufferedLane } from './buffered.js';
import { PayloadCodec, type CompressionOptions } from './codec.js';
import { Engine, warnIdle, type ConnectionOptions } from './engine.js';
import { consumerName } from './events.js';
import { MAX_FANOUT } from './fanout.js';
import type { PersistenceOptions } from './persistence.js';
import type { RetentionOptions } from './retention.js';
import { ShardRouter } from './shard-router.js';

export interface QueueOptions extends ConnectionOptions, PublishLimits {
  compression?: boolean | 'decode' | 'pack' | (CompressionOptions & { mode?: 'individual' | 'pack' });
  autoBatch?: boolean | AutoBatchOptions;
  /**
   * Store every event with a fairKey on its own, so that customers alternate event by event. By default up to 64
   * events of one customer in a publish command share a frame, which takes its turn as a whole.
   */
  strictFair?: boolean;
  /** Optimize one event route per shard with autoBatch off. Also sets legacy scheduled reads to one by default. */
  fastSingle?: boolean;
  /** Ordered subscriptions co-located on one worker. Uses automatic packing by default. */
  fanoutGroups?: readonly string[];
  /** Optional extra wait for mixed reservations in a packed frame, 0..25 ms. */
  fanoutCoalesceMs?: number;
  /** Set to 0 to disable periodic maintenance. Reads still validate due times. */
  maintenanceIntervalMs?: number;
  retention?: RetentionOptions;
  /** Save ready jobs older than ageMs to an object store and restore them after data loss. Off by default. */
  persistence?: PersistenceOptions;
}

export function idleReporter(observer?: ConnectionOptions['onIdleError']) {
  if (observer === undefined) return warnIdle;
  if (typeof observer !== 'function') throw new TypeError('Expected an onIdleError callback');
  const failed = () => process.emitWarning('onIdleError callback failed', { code: 'TAMMAR_IDLE_HANDLER' });
  return (error: Error) => {
    try {
      void Promise.resolve(observer(error)).catch(failed);
    } catch {
      failed();
    }
  };
}

export abstract class BaseQueue {
  protected readonly engine: Engine | ShardRouter;
  protected readonly shardCount: number;
  protected readonly admission: Admission;
  protected readonly encoder?: PayloadCodec;
  protected readonly decoder?: PayloadCodec;
  protected bulk?: BulkBatcher;
  protected readonly auto?: AutoBatcher;
  protected readonly pack: boolean;
  protected readonly packFair: boolean;
  protected readonly compressionSettings: CompressionOptions;
  protected readonly fastSingle: boolean;
  protected readonly fanoutCoalesceMs?: number;
  protected readonly readyFanout: boolean;
  protected readonly fanoutGroups?: readonly string[];
  protected retentionEnabled: boolean;
  protected readonly retentionIdle: Backoff;
  protected readonly channels = new Set<BufferedLane>();
  protected readonly report: (error: Error) => void;
  private readonly publications = new Set<Promise<unknown>>();
  protected readonly processing = new Set<Promise<unknown>>();
  protected closing?: Promise<void>;
  protected stopWorkers?: AbortController;
  private timer?: NodeJS.Timeout;

  constructor(options: QueueOptions = {}) {
    this.retentionEnabled = options.retention !== undefined;
    const groups = options.fanoutGroups;
    const { compression = 'pack', autoBatch = true, maintenanceIntervalMs = 500,
      fastSingle = groups !== undefined } = options;
    this.readyFanout = options.readyFanout ?? false;
    if (typeof this.readyFanout !== 'boolean' || (this.readyFanout && (!groups || !autoBatch)))
      throw new TypeError('readyFanout requires fanoutGroups and automatic batching');
    const window = options.fanoutCoalesceMs ?? 0;
    if (!Number.isInteger(window) || window < 0 || window > 25 || (window && groups === undefined))
      throw new RangeError('Expected fanoutGroups and 0..25 ms for fanoutCoalesceMs');
    this.fanoutCoalesceMs = window || undefined;
    if (groups !== undefined) {
      if (!Array.isArray(groups) || groups.length < 2 || groups.length > MAX_FANOUT ||
          new Set(groups).size !== groups.length || (!fastSingle && !autoBatch) || compression === false)
        throw new TypeError(`Expected 2..${MAX_FANOUT} distinct fanout groups, decoding and either batching or fastSingle`);
      this.fanoutGroups = Object.freeze(Array.from(groups, consumerName));
    }
    if (
      !Number.isInteger(maintenanceIntervalMs) ||
      maintenanceIntervalMs < 0 ||
      maintenanceIntervalMs > 2147483647
    ) {
      throw new RangeError('Invalid maintenanceIntervalMs');
    }
    if (
      typeof fastSingle !== 'boolean' ||
      (typeof autoBatch !== 'boolean' && (!autoBatch || typeof autoBatch !== 'object' || Array.isArray(autoBatch)))
    )
      throw new TypeError('Invalid queue options');
    this.fastSingle = fastSingle;
    this.pack = compression === 'pack' || (typeof compression === 'object' && (compression?.mode ?? 'pack') === 'pack');
    if (
      typeof compression === 'object' &&
      compression?.mode !== undefined &&
      !['pack', 'individual'].includes(compression.mode)
    )
      throw new TypeError('Invalid compression mode');
    if (options.strictFair !== undefined && typeof options.strictFair !== 'boolean') throw new TypeError('Expected boolean strictFair');
    this.packFair = this.pack && !options.strictFair;
    if (this.readyFanout && !this.pack) throw new TypeError('readyFanout requires packed compression');
    this.compressionSettings =
      compression === 'pack' || compression === 'decode' || typeof compression === 'boolean' ? {} : compression;
    if (compression !== false) {
      this.decoder = new PayloadCodec(this.compressionSettings);
      if (compression !== 'decode') this.encoder = this.decoder;
    }
    if (options.shards !== undefined && !Array.isArray(options.shards)) throw new TypeError('Invalid shards');
    if (options.shards === undefined && (options.readShard !== undefined || options.quotaBatchSize !== undefined ||
        options.workerGroup !== undefined || options.workerLeaseMs !== undefined))
      throw new TypeError('readShard, workerGroup and quotaBatchSize require shards');
    this.shardCount = options.shards?.length ?? 1;
    this.admission = new Admission(options, typeof autoBatch === 'object' ? autoBatch : {});
    if (autoBatch)
      this.auto = new AutoBatcher(
        autoBatch === true ? {} : autoBatch, (b) => this.commitBatch(b), this.pack, this.shardCount, this.admission, this.decoder, !!groups, window
      );
    const onIdleError = this.report = idleReporter(options.onIdleError);
    const connection = { ...options, onIdleError };
    this.engine = options.shards === undefined ? new Engine(connection) : new ShardRouter(connection);
    this.retentionIdle = new Backoff(maintenanceIntervalMs);
    if (maintenanceIntervalMs) {
      let retaining = false;
      const next = () => {
        if (!this.closing)
          this.timer = setTimeout(() => {
            this.track((async () => {
              if (this.engine instanceof ShardRouter) await this.engine.maintainAssigned(maintenanceIntervalMs);
              else await this.maintenance();
              // An object-store upload must not delay lease and expiry maintenance.
              if (!this.closing && this.retentionEnabled && !retaining && !this.retentionIdle.resting) {
                retaining = true;
                this.track(this.maintainRetentionTick()).catch(onIdleError).finally(() => { retaining = false; });
              }
            })())
              .catch(onIdleError)
              .finally(next);
          }, maintenanceIntervalMs).unref();
      };
      next();
    }
  }

  protected abstract commitBatch(b: Batch): Promise<boolean[]>;
  protected async maintenance(): Promise<void> {}
  protected async maintainRetentionTick(): Promise<void> {}

  protected async track<T>(promise: Promise<T>): Promise<T> {
    this.processing.add(promise);
    try {
      return await promise;
    } finally {
      this.processing.delete(promise);
    }
  }

  /** Retained for subclasses that manage their own sends. */
  protected submitEvents<T>(events: readonly { readonly payload: Buffer }[], send: () => Promise<T>): Promise<T> {
    if (!Array.isArray(events) || events.length < 1 || events.length > 1000)
      throw new RangeError('Expected 1..1000 events');
    let bytes = 0;
    for (let i = 0; i < events.length; i++) {
      const body = events[i].payload;
      if (!Buffer.isBuffer(body)) throw new TypeError('Expected a Buffer payload');
      if (!body.length) body.subarray(0, 0);
      bytes += body.length;
    }
    return this.submit(events.length, bytes, send);
  }

  protected async submit<T>(count: number, bytes: number, send: () => Promise<T>): Promise<T> {
    if (this.closing) throw new Error('Queue closed');
    this.admission.reserve(count, bytes);
    let pending: Promise<T> | undefined;
    try {
      pending = send();
      this.publications.add(pending);
      return await pending;
    } finally {
      if (pending) this.publications.delete(pending);
      this.admission.release(count, bytes);
    }
  }

  /** Connect and load scripts before accepting traffic. */
  async warmup(): Promise<void> {
    if (this.closing) throw new Error('Queue closed');
    await this.track(this.engine.warmup());
  }

  /** Current polling assignment. A standby or expired worker has no shards. */
  assignedShards(): number[] {
    return this.engine instanceof ShardRouter ? this.engine.assignedShards() : [0];
  }

  async refreshAssignment(): Promise<number[]> {
    if (this.closing) throw new Error('Queue closed');
    if (this.engine instanceof ShardRouter) await this.track(this.engine.refreshAssignment());
    return this.assignedShards();
  }

  async flush(): Promise<void> {
    // Explicit batches, including coalesced ones, are tracked by submit().
    this.bulk?.dispatchAll();
    const results = await Promise.allSettled([
      this.auto?.flush(),
      ...Array.from(this.channels, (c) => c.flush()),
      ...this.publications,
    ]);
    const errors = results.filter((r) => r.status === 'rejected').map((r) => r.reason);
    if (errors.length) throw new AggregateError(errors, 'Queue flush failed');
  }

  close(): Promise<void> {
    return (this.closing ??= this.drain());
  }

  private async drain(): Promise<void> {
    clearTimeout(this.timer);
    this.stopWorkers?.abort();
    this.bulk?.close();
    const pending = await Promise.allSettled([
      this.auto?.close(),
      ...Array.from(this.channels, (c) => c.close()),
      ...this.publications,
      ...this.processing,
    ]);
    await this.engine.close();
    const errors = pending.filter((r) => r.status === 'rejected').map((r) => r.reason);
    if (errors.length) throw new AggregateError(errors, 'Queue close failed');
  }
}
