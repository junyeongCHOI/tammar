export interface PublishLimits {
  /** Total queued and in-flight messages, including explicit batches. Default 16,384. */
  maxPending?: number;
  /** Total outstanding input payload bytes before compression. Default 64 MiB. */
  maxPendingBytes?: number;
}

/** The rejected request did not reach Valkey. */
export class QueueCapacityError extends RangeError {
  readonly code = 'TAMMAR_CAPACITY';
  constructor() {
    super('Publish capacity exceeded');
    this.name = 'QueueCapacityError';
  }
}

function limit(value: number | undefined, secondary: number | undefined, fallback: number): number {
  for (const n of [value, secondary]) {
    if (n !== undefined && (!Number.isSafeInteger(n) || n < 1)) throw new RangeError('Invalid publish capacity');
  }
  return value === undefined ? secondary ?? fallback : Math.min(value, secondary ?? value);
}

/** One budget per Queue. Bulk, automatic and buffered sends share it. */
export class Admission {
  private count = 0;
  private bytes = 0;
  readonly max: number;
  readonly maxBytes: number;

  constructor(options: PublishLimits, auto: PublishLimits = {}) {
    this.max = limit(options.maxPending, auto.maxPending, 16384);
    this.maxBytes = limit(options.maxPendingBytes, auto.maxPendingBytes, 64 * 1024 * 1024);
  }

  reserve(count: number, bytes: number): void {
    if (count > this.max - this.count || bytes > this.maxBytes - this.bytes) throw new QueueCapacityError();
    this.count += count;
    this.bytes += bytes;
  }

  release(count: number, bytes: number): void {
    this.count -= count;
    this.bytes -= bytes;
  }
}
