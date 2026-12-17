// Concurrent publishers share storage only after the previous send has settled.
const STEP = 8192;
const MAX = 1 << 20;

function slot(n: number) {
  return n < STEP ? 31 - Math.clz32(n) : 12 + n / STEP;
}

export interface FrameBudget { forecast: number }

export class FramePool {
  private forecast = 0;
  private largest = 0;
  private readonly free: Buffer[][] = [];
  readonly limit: number;
  private readonly ceiling: number;
  private timer?: NodeJS.Timeout;
  private readonly idle: number[] = [];
  private closed = false;
  retained = 0;

  constructor(maxBytes: number, pending: number) {
    this.limit = Math.min(16 * MAX, pending / 4);
    this.ceiling = Math.min(MAX, maxBytes + 20);
  }

  take(size: number): Buffer | undefined {
    const i = slot(size);
    const data = this.free[i]?.pop();
    if (data) {
      this.retained -= data.length;
      if (this.idle[i] > this.free[i].length) this.idle[i] = this.free[i].length;
    }
    return data;
  }

  // Shard skew changes frame sizes from one burst to the next.
  borrow(hint: number, min: number, max: number): Buffer | undefined {
    if (!hint || min > max || this.retained < min) return;
    const low = Math.max(min, hint / 2);
    const high = Math.min(this.retained, max, hint * 4, this.ceiling);
    // Lower the upper bound lazily when a size class runs dry.
    for (let n = Math.min(this.largest, Math.floor(high / STEP) * STEP); n >= low; n -= STEP) {
      const data = this.take(n);
      if (data) return data;
      if (n === this.largest) this.largest -= STEP;
    }
    if (hint < STEP && low <= STEP / 2 && high >= STEP / 2) return this.take(STEP / 2);
  }

  allocate(size: number): Buffer {
    if (size > this.ceiling) return Buffer.allocUnsafe(size);
    const n = size < STEP ? 1 << (32 - Math.clz32(size - 1)) : Math.ceil(size / STEP) * STEP;
    if (n > this.ceiling) return Buffer.allocUnsafe(size);
    return this.take(n) ?? Buffer.allocUnsafe(n);
  }

  release(owner: FrameBudget) {
    this.forecast -= owner.forecast;
    owner.forecast = 0;
  }

  // Estimate a cold frame only after several appends. Sparse lanes stay small.
  estimate(need: number, count: number, limit: number) {
    return Math.min(12 * STEP, this.ceiling, need * limit / count);
  }

  capacity(n: number, need: number, target: number, owner?: FrameBudget) {
    // Bound extra headroom across concurrent automatic and explicit batches.
    if (owner && n >= STEP && n * 2 <= target && target >= 8 * STEP && target <= 24 * STEP) {
      const size = Math.min(need * 20, 24 * STEP, Math.ceil(Math.max(target, need) * 9 / 8));
      const extra = Math.ceil(size / STEP) * STEP - need;
      if (extra > 0 && this.forecast + extra <= this.limit) {
        this.forecast += extra;
        owner.forecast += extra;
        return size;
      }
    }
    // Rebuild a busy frame from its new size when a warm pool runs dry.
    if (n >= STEP / 2 && n < 4 * STEP && target >= 4 * STEP && target <= 16 * STEP)
      return Math.min(need * 2, 8 * STEP);
    if (n >= 32 * STEP && target >= need) return Math.min(n * 2, Math.ceil(target * 17 / 16));
    if (n >= 4 * STEP && n < 16 * STEP && target <= 16 * STEP)
      return Math.min(16 * STEP, n * 1.5);
    return n * 2;
  }

  // Only private, unsealed frames can be reused immediately after growth.
  grow(data: Buffer, next: Buffer, used: number): Buffer {
    data.copy(next, 0, 0, used);
    const n = data.length;
    if (n < STEP || (n < 4 * STEP && !this.free[slot(n)]?.length)) this.put(data);
    return next;
  }

  put(data: Buffer) {
    const n = data.length;
    if (this.closed || n < 256 || n > this.ceiling || (n < STEP ? n & (n - 1) : n % STEP) ||
        this.retained + n > this.limit) return;
    const pool = this.free[slot(n)] ??= [];
    // Up to 64 lanes × 8 shards × two schedules can share this size class.
    if (pool.length >= (n === STEP ? 1024 : 512)) return;
    this.retained += n;
    if (n >= STEP && n > this.largest) this.largest = n;
    pool.push(data);
    if (!this.timer && this.retained > 2 * MAX) {
      this.timer = setTimeout(this.trim, 1000).unref();
    }
  }

  // Discard the untouched bottom of each stack, even if other sizes stay busy.
  private readonly trim = () => {
    for (let i = 0; i < this.free.length; i++) {
      const pool = this.free[i];
      if (!pool) continue;
      const stale = this.idle[i] ?? 0;
      if (stale) {
        this.retained -= pool[0].length * stale;
        pool.splice(0, stale);
      }
      this.idle[i] = pool.length;
    }
    if (this.retained > 2 * MAX) this.timer!.refresh();
    else this.timer = undefined;
  };

  close() {
    this.closed = true;
    clearTimeout(this.timer);
    this.timer = undefined;
    this.free.length = this.idle.length = 0;
    this.largest = this.retained = 0;
  }
}
