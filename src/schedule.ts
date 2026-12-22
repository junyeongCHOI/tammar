// The encoder is synchronous. Sort only the entries in this frame.
const bySize = Array.from({ length: 65 }, (_, n) => new Int32Array(n));

// Immediate frames use zero deltas and identity order.
const immediate = Buffer.alloc(64 * 3);
for (let i = 0; i < 64; i++) immediate[3 * i + 2] = i;

const millis = (date: number | Date) => typeof date === 'number' ? date : Date.prototype.getTime.call(date);

// Sort by exact due millisecond, preserving input order on ties. Each word
// holds an 18-bit delta from the frame minimum and a 6-bit source index.
export function compactSchedule(dates: number[] | (Date | null)[], groups: [string, number][]) {
  const schedule = Buffer.allocUnsafe(dates.length * 3);
  const mins = new Array<number>(groups.length);
  const maxes = new Array<number>(groups.length);
  let start = 0;
  for (let i = 0; i < groups.length; i++) {
    const n = groups[i][1];
    if (!Number.isInteger(n) || n < 1 || n > 64 || start + n > dates.length)
      throw new Error('Invalid schedule frame size');
    if (dates[start] == null) {
      immediate.copy(schedule, 3 * start, 0, 3 * n);
      mins[i] = maxes[i] = 0;
      start += n;
      continue;
    }
    // Keep signed deltas from the first timestamp, then rebase on emission.
    const words = bySize[n];
    const origin = millis(dates[start]!);
    let low = origin, high = origin, ordered = true;
    words[0] = 0;
    for (let j = 1; j < n; j++) {
      const time = millis(dates[start + j]!);
      if (time < low) low = time;
      if (time < high) ordered = false;
      else high = time;
      words[j] = (time - origin) * 64 + j;
    }
    if (high - low > 0x3ffff) return undefined;
    mins[i] = low;
    maxes[i] = high;
    if (!ordered) words.sort();
    const bias = (origin - low) * 64;
    for (let j = 0, at = start * 3; j < n; j++) {
      const word = words[j] + bias;
      schedule[at++] = word >>> 16;
      schedule[at++] = word >>> 8;
      schedule[at++] = word;
    }
    start += n;
  }
  if (start !== dates.length) throw new Error('Inconsistent schedule size');
  return { schedule, mins, maxes };
}

/**
 * Order rows by due time, so a frame holds neighbors in time and a claim never reads far ahead.
 * Immediate rows lead and ties keep their order. A single frame ranks its own schedule.
 */
export function dueOrder(times: (number | undefined)[], rows?: number[]): number[] | undefined {
  const n = rows ? rows.length : times.length;
  let low = Infinity, high = -Infinity, due = 0, ordered = true;
  for (let j = 0; j < n; j++) {
    const at = times[rows ? rows[j] : j];
    if (at === undefined) continue;
    if (at < low) low = at;
    if (at < high) ordered = false;
    else high = at;
    due++;
  }
  if (ordered || due <= 64) return;
  // Sort numbers, not rows. The low 10 bits hold the row and immediate rows count as zero.
  // Beyond 2^42 ms the order is only approximate, so that a key stays a safe integer.
  const unit = Math.max(1, (high - low) / 2 ** 42);
  const keys = high - low < 2 ** 22 - 2 ? new Uint32Array(n) : new Float64Array(n);
  for (let j = 0; j < n; j++) {
    const at = times[rows ? rows[j] : j];
    keys[j] = (at === undefined ? 0 : Math.floor((at - low) / unit) + 1) * 1024 + j;
  }
  keys.sort();
  const order = new Array<number>(n);
  for (let j = 0; j < n; j++) {
    const row = keys[j] & 1023;
    order[j] = rows ? rows[row] : row;
  }
  return order;
}

/** The caller checks the frame length and rank once per block. */
export function scheduleWord(raw: Buffer, rank: number): number {
  const i = rank * 3;
  return (raw[i] << 16) | (raw[i + 1] << 8) | raw[i + 2];
}
