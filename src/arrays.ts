import { native } from './native.js';
import { FRAME_HEADER_BYTES, FRAME_OVERHEAD, type PayloadCodec } from './codec.js';
import type { FramePool } from './frame-pool.js';
import { digits } from './wire.js';

// Each frame is a length-prefixed array of binary payloads.
const HEADER = 20;
const BYTEA = 17;
export const FRAME_LIMIT = 16 * 1024 * 1024;

export function writeArrayHeader(data: Buffer, count: number): void {
  data.writeInt32BE(1, 0);
  data.writeInt32BE(0, 4);
  data.writeInt32BE(BYTEA, 8);
  data.writeInt32BE(count, 12);
  data.writeInt32BE(1, 16);
}

function encodeRange(values: readonly Buffer[], start: number, end: number, storage?: Buffer, offset = 0, command = false): Buffer {
  let size = 0;
  for (let i = start; i < end; i++) {
    const value = values[i];
    if (!Buffer.isBuffer(value)) throw new TypeError('Expected a Buffer for each body');
    size += value.length;
  }
  const count = end - start;
  size += HEADER + count * 4;
  if (size > 0x3fffffff) throw new RangeError('Message array is too large');
  // CRLF after the preceding argument, then $length and CRLF before this one.
  if (command) offset += 5 + digits(size + FRAME_OVERHEAD);
  const data = storage ? storage.subarray(offset, offset + size) : Buffer.allocUnsafe(size);
  writeArrayHeader(data, count);
  let pos = HEADER;
  for (let i = start; i < end; i++) {
    const value = values[i];
    data.writeInt32BE(value.length, pos);
    data.set(value, pos + 4);
    pos += value.length + 4;
  }
  if (pos !== size) throw new Error('Array changed during encoding');
  return data;
}

export function byteaArray(values: readonly Buffer[]): Buffer {
  if (values.length < 1 || values.length > 1000) throw new RangeError('Expected 1..1000 bodies');
  return encodeRange(values, 0, values.length);
}

// A UTF-16 lookup includes all possible charCodeAt values. Bits 4 and 5
// record upper-case and invalid digits while the low nibble holds the value.
const hex = new Uint8Array(65536).fill(32);
for (let i = 0; i < 16; i++) {
  const digit = i.toString(16);
  hex[digit.toUpperCase().charCodeAt(0)] = i | 16;
  hex[digit.charCodeAt(0)] = i;
}

function hexWord(s: string, i: number) {
  return hex[s.charCodeAt(i)] | hex[s.charCodeAt(i + 1)] | hex[s.charCodeAt(i + 2)] | hex[s.charCodeAt(i + 3)];
}

// The caller checks the string bounds. Match both ordinary IDs and receipt lists.
export function uuidFlags(value: string, i: number) {
  if (value[i + 8] !== '-' || value[i + 13] !== '-' || value[i + 18] !== '-' || value[i + 23] !== '-') return 32;
  return hexWord(value, i) | hexWord(value, i + 4) | hexWord(value, i + 9) | hexWord(value, i + 14) |
    hexWord(value, i + 19) | hexWord(value, i + 24) | hexWord(value, i + 28) | hexWord(value, i + 32);
}

function checkUuid(value: string) {
  const flags = typeof value === 'string' && value.length === 36 ? uuidFlags(value, 0) : 32;
  if (flags & 32) throw new TypeError('Expected a canonical UUID');
  return flags;
}

export function uuidParam(value: string): string {
  checkUuid(value);
  return value;
}

export function normalizedUuid(value: string): string {
  return checkUuid(value) & 16 ? value.toLowerCase() : value;
}

const DIGITS = [0, 4, 9, 14, 19, 24, 28, 32];

/** Write a canonical UUID as four words. */
export function uuidWords(id: string, words: Uint32Array) {
  for (let i = 0; i < 8; i++) {
    const at = DIGITS[i];
    let half = 0;
    for (let j = at; j < at + 4; j++) half = half << 4 | hex[id.charCodeAt(j)] & 15;
    words[i >> 1] = words[i >> 1] << 16 | half;
  }
}

// Bun has a higher per-call cost at the Node-API boundary.
const NATIVE_PACK_MIN = process.versions.bun ? 128 : 8;

/** Compact UUIDs for the queue wire format. The logical IDs remain unchanged. */
export function packIds(ids: readonly string[]): Buffer {
  if (!Array.isArray(ids) || !ids.length || ids.length > 1000)
    throw new RangeError('Expected 1..1000 UUIDs');
  // Avoid native argument and allocation overhead for short ID lists.
  if (native && ids.length >= NATIVE_PACK_MIN) return native.packMany.apply(undefined, ids);
  const count = ids.length;
  const bytes = Buffer.allocUnsafe(count * 16);
  for (let i = 0, dst = 0; i < count; i++) {
    const id = ids[i];
    if (typeof id !== 'string' || id.length !== 36 ||
        id[8] !== '-' || id[13] !== '-' || id[18] !== '-' || id[23] !== '-')
      throw new TypeError('Expected a canonical UUID');
    for (let j = 0, p = 0; j < 8; j++) {
      if (j >= 2 && j <= 5) p++;
      const a = hex[id.charCodeAt(p++)], b = hex[id.charCodeAt(p++)];
      const c = hex[id.charCodeAt(p++)], d = hex[id.charCodeAt(p++)];
      if ((a | b | c | d) & 32) throw new TypeError('Expected a canonical UUID');
      bytes[dst++] = ((a & 15) << 4) | (b & 15);
      bytes[dst++] = ((c & 15) << 4) | (d & 15);
    }
  }
  return bytes;
}

// One page holds 64 UUIDs. Write the hex digits directly between the dashes.
function uuidPageEncoder() {
  const hex = Buffer.from('0123456789abcdef');
  const digits = [0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34];
  const offsets = Uint16Array.from({ length: 1024 }, (_, i) => 36 * (i >> 4) + digits[i & 15]);
  const page = Buffer.alloc(64 * 36, 45);
  return (bytes: Buffer) => {
    let text = '';
    try {
      for (let base = 0; base < bytes.length; base += offsets.length) {
        const count = Math.min(offsets.length, bytes.length - base);
        for (let i = 0; i < count; i++) {
          const at = offsets[i], value = bytes[base + i];
          page[at] = hex[value >> 4];
          page[at + 1] = hex[value & 15];
        }
        text += page.toString('latin1', 0, count / 16 * 36);
      }
      return text;
    } finally {
      page.fill(45);
    }
  };
}

const uuidText = native?.unpackIds ?? uuidPageEncoder();

/** Return canonical UUIDs concatenated in frame order. */
export function unpackIds(bytes: Buffer): string {
  if (!Buffer.isBuffer(bytes) || !bytes.length || bytes.length > 16000 || bytes.length % 16)
    throw new Error('Invalid packet ID count');
  return uuidText(bytes);
}

// Gathering scattered UUIDs costs more than decoding the full vector for larger reads.
export const SCATTERED_ID_LIMIT = 8;

// The caller validates the complete permutation before selecting UUIDs.
export function leaseIds(ids: Buffer | string, slots?: number[]): string {
  if (!slots) return typeof ids === 'string' ? ids : unpackIds(ids);
  const first = slots[0], n = slots.length;
  let i = 1;
  while (i < n && slots[i] === first + i) i++;
  if (typeof ids === 'string') {
    if (i === n) return ids.slice(36 * first, 36 * (first + n));
    return slots.map(pos => ids.slice(36 * pos, 36 * pos + 36)).join('');
  }
  if (i === n) return unpackIds(ids.subarray(16 * first, 16 * (first + n)));
  const bytes = Buffer.allocUnsafe(16 * n);
  for (let j = 0; j < n; j++) {
    const from = 16 * slots[j];
    if (ids.copy(bytes, 16 * j, from, from + 16) !== 16) throw new Error('Invalid packet ID count');
  }
  return unpackIds(bytes);
}

export interface Block {
  readonly blockId: string;
  /** Zero-based offset of this range inside the original block. */
  readonly first: number;
  readonly receipt: string;
  readonly count: number;
  readonly expiresAt: Date | null;
  readonly ackDueAt: Date;
  /** Index relative to this range, starting at zero. */
  body(index: number): Buffer;
}

export function checkIndex(index: number, count: number): void {
  if (!Number.isInteger(index) || index < 0 || index >= count) {
    throw new RangeError('Item index outside the received range');
  }
}

export interface ScheduledBlock extends Block {
  readonly scheduledAt: Date;
  readonly shard: number;
  /** Null for immutable fixed blocks, where (blockId, first + index) is the key. */
  eventId(index: number): string | null;
}

export function readId(body: Buffer, offset = 0): string {
  if (body.length - offset < 16) throw new Error('Missing buffered event ID');
  const hex = body.toString('hex', offset, offset + 16);
  return (
    hex.slice(0, 8) +
    '-' +
    hex.slice(8, 12) +
    '-' +
    hex.slice(12, 16) +
    '-' +
    hex.slice(16, 20) +
    '-' +
    hex.slice(20)
  );
}

// Count the header and length words. A single oversized body must advance
// to take the separate-body path at commit.
function frameEnd(values: Buffer[], start: number, end: number) {
  let bytes = HEADER + 4 + values[start].length;
  for (let i = start + 1; i < end; i++) {
    bytes += 4 + values[i].length;
    if (bytes > FRAME_LIMIT) return i;
  }
  return end;
}

// Leave room for the command prefix, UUIDs, optional signatures and schedule.
// Oversized metadata and compressed frames use the ordinary serializer.
function commandSpace(count: number, size: number) {
  if (count <= 256 || size < 65536) return 0;
  const extra = 2048 + 51 * count + 12 * Math.ceil(count / 64) + 32;
  return size + extra <= 1048576 ? extra : 0;
}

export function reserveFrames(pool: FramePool, count: number, bytes: number) {
  const size = bytes + 4 * count + (HEADER + FRAME_OVERHEAD) * Math.ceil(count / 64);
  if (size >= 4096 && size <= 1048576) return pool.allocate(size + commandSpace(count, size));
}

/** Build independent compression frames without an intermediate payload copy. */
export function bodyFrames(values: Buffer[], envelopes?: Buffer): Buffer[] {
  const frames: Buffer[] = [];
  let size = HEADER + values.length * 4;
  for (const value of values) size += value.length;
  if (size > 0x3fffffff) throw new RangeError('Message array is too large');
  const slab = envelopes ?? (size <= 1048576 ? Buffer.allocUnsafe(size + HEADER * (Math.ceil(values.length / 64) - 1)) : undefined);
  const reserved = size - HEADER + (HEADER + FRAME_OVERHEAD) * Math.ceil(values.length / 64);
  const extra = envelopes && commandSpace(values.length, reserved);
  const command = !!extra && envelopes!.length >= reserved + extra;
  let offset = command ? 2048 + 16 * values.length + FRAME_HEADER_BYTES : envelopes ? FRAME_HEADER_BYTES : 0;
  for (let i = 0; i < values.length; ) {
    let end = values.length - i === 65 ? i + 63 : Math.min(i + 64, values.length);
    if (size > FRAME_LIMIT) end = frameEnd(values, i, end);
    const frame = encodeRange(values, i, end, slab, offset, command);
    frames.push(frame);
    if (slab) offset = frame.byteOffset - slab.byteOffset + frame.length + (envelopes ? FRAME_OVERHEAD : 0);
    i = end;
  }
  return frames;
}

/** Split a private, already assembled frame. Keep its first range in place. */
export function splitLargeFrame(data: Buffer): Buffer[] {
  if (data.length <= FRAME_LIMIT) return [data];
  const values = unpackBodies(data);
  if (values.some(body => body.length + HEADER + 4 > FRAME_LIMIT)) return [data];
  const end = frameEnd(values, 0, values.length);
  const cut = values[end].byteOffset - data.byteOffset - 4;
  writeArrayHeader(data, end);
  return [data.subarray(0, cut), ...bodyFrames(values.slice(end))];
}

function bodyCount(data: Buffer, framed: boolean) {
  if (data.length < HEADER || data.readInt32BE(16) !== 1) throw new Error('Invalid array bounds');
  const count = data.readInt32BE(12);
  if (framed && (count < 1 || count > 64)) throw new Error('Invalid frame count');
  if (count < 1 || count > 1000 || data.readInt32BE(0) !== 1 ||
      data.readInt32BE(4) !== 0 || data.readInt32BE(8) !== BYTEA) throw new Error('Invalid array header');
  return count;
}

function bodyEnd(data: Buffer, pos: number) {
  if (pos + 4 > data.length) throw new Error('Invalid array element');
  const length = (data[pos] << 24) | (data[pos + 1] << 16) | (data[pos + 2] << 8) | data[pos + 3];
  const end = pos + 4 + length;
  if (length < 0 || end > data.length) throw new Error('Invalid array element');
  return end;
}

// A raw frame can share a socket read with unrelated replies.
function ownFrame(data: Buffer) {
  return data.length === data.buffer.byteLength ? data : copyRange(data, 0, data.length);
}

// Each slot starts as a validated (start, end) pair and becomes a Buffer
// on first access. A 16 MiB frame fits exactly within JS integer precision.
export function blockFrame(data: Buffer, count: number, limits: PayloadCodec, hint: { eager: number }) {
  if (data.length > FRAME_LIMIT || bodyCount(data, true) !== count) throw new Error('Invalid packet ID count');
  data = ownFrame(data);
  const slots = new Array<number | Buffer>(count);
  const stride = data.length + 1;
  let pos = HEADER;
  for (let i = 0; i < count; i++) {
    const end = bodyEnd(data, pos);
    if (data.length > limits.max) limits.checkLength(end - pos - 4);
    slots[i] = (pos + 4) * stride + end;
    pos = end;
  }
  if (pos !== data.length) throw new Error('Trailing bytes in array');
  return { data, slots, hint, read: 0 };
}

// Full ordinary claims can construct each event as its body is decoded.
export function readFrame(data: Buffer, count: number, limits: PayloadCodec, visit: (body: Buffer, i: number) => void) {
  if (bodyCount(data, true) !== count) throw new Error('Invalid packet ID count');
  data = ownFrame(data);
  let pos = HEADER;
  for (let i = 0; i < count; i++) {
    const end = bodyEnd(data, pos);
    if (data.length > limits.max) limits.checkLength(end - pos - 4);
    visit(data.subarray(pos + 4, end), i);
    pos = end;
  }
  if (pos !== data.length) throw new Error('Trailing bytes in array');
}

/** Count the bodies of a frame after checking its layout. */
export function countBodies(data: Buffer): number {
  const count = bodyCount(data, true);
  let pos = HEADER;
  for (let i = 0; i < count; i++) pos = bodyEnd(data, pos);
  if (pos !== data.length) throw new Error('Trailing bytes in array');
  return count;
}

/** Return views into a single validated frame. */
export function unpackBodies(data: Buffer, framed = false): Buffer[] {
  const count = bodyCount(data, framed);
  if (framed) data = ownFrame(data);
  const bodies = new Array<Buffer>(count);
  let pos = HEADER;
  for (let i = 0; i < count; i++) {
    const end = bodyEnd(data, pos);
    bodies[i] = data.subarray(pos + 4, end);
    pos = end;
  }
  if (pos !== data.length) throw new Error('Trailing bytes in array');
  return bodies;
}

export function copyRange(data: Buffer, from: number, to: number) {
  const bytes = Buffer.allocUnsafeSlow(to - from);
  if (data.copy(bytes, 0, from, to) !== bytes.length) throw new Error('Invalid body range');
  return bytes;
}

// Index only private cache copies. Caller-owned buffers can change between reads.
const boundaries = new WeakMap<Buffer, Uint32Array>();

function indexBodies(data: Buffer, offsets: Uint32Array | number[]) {
  let pos = HEADER;
  offsets[0] = pos;
  for (let i = 1; i < offsets.length; i++) {
    pos = bodyEnd(data, pos);
    offsets[i] = pos;
  }
  if (pos !== data.length) throw new Error('Trailing bytes in array');
}

// Snapshot all boundaries before exposing any writable view of the frame.
export function indexFrame(data: Buffer, count: number, limits?: PayloadCodec) {
  if (bodyCount(data, true) !== count) throw new Error('Invalid fanout frame');
  const offsets = new Array<number>(count + 1);
  data = ownFrame(data);
  indexBodies(data, offsets);
  if (limits && data.length > limits.max) {
    for (let i = 0; i < count; i++) limits.checkLength(offsets[i + 1] - offsets[i] - 4);
  }
  return { data, offsets };
}

export function cacheFrame(wire: Buffer, data: Buffer, remaining: number, schedule?: Buffer | null) {
  const words = bodyCount(data, true) + 1;
  const prefix = words * Uint32Array.BYTES_PER_ELEMENT;
  const bytes = prefix + wire.length + (schedule?.length ?? 0);
  if (bytes + data.length > remaining) return;
  // Keep offsets and the immutable wire bytes in one private allocation.
  const storage = Buffer.allocUnsafeSlow(bytes);
  const offsets = new Uint32Array(storage.buffer, 0, words);
  indexBodies(data, offsets);
  const plain = ownFrame(data);
  storage.set(wire, prefix);
  boundaries.set(plain, offsets);
  const end = prefix + wire.length;
  if (schedule) storage.set(schedule, end);
  return { wire: storage.subarray(prefix, end), plain, schedule: schedule ? storage.subarray(end) : null };
}

/** Validate the whole frame. Only leased slots can be reached via the backing buffer. */
export function selectBodies(data: Buffer, count: number, indices: number[]) {
  const saved = boundaries.get(data);
  if ((saved ? saved.length - 1 : bodyCount(data, true)) !== count) throw new Error('Invalid fanout frame');
  const first = indices[0], size = indices.length;
  if (size === 1) {
    if (saved) return [copyRange(data, saved[first] + 4, saved[first + 1])];
    let pos = HEADER, start = 0, end = 0;
    for (let i = 0; i < count; i++) {
      const next = bodyEnd(data, pos);
      if (i === first) { start = pos + 4; end = next; }
      pos = next;
    }
    if (pos !== data.length) throw new Error('Trailing bytes in array');
    return [copyRange(data, start, end)];
  }
  const offsets = saved ?? new Array<number>(count + 1);
  if (!saved) indexBodies(data, offsets);

  // A contiguous claim needs one bulk copy, including the length words between bodies.
  let bytes = 0, contiguous = true;
  for (let i = 0; i < size; i++) {
    const slot = indices[i];
    if (slot !== first + i) contiguous = false;
    bytes += offsets[slot + 1] - offsets[slot] - 4;
  }
  const bodies = new Array<Buffer>(size);
  if (contiguous) {
    const start = offsets[first] + 4;
    const copy = copyRange(data, start, offsets[first + size]);
    for (let i = 0; i < size; i++)
      bodies[i] = copy.subarray(offsets[first + i] + 4 - start, offsets[first + i + 1] - start);
  } else {
    const copy = Buffer.allocUnsafeSlow(bytes);
    let pos = 0;
    for (let j = 0; j < size; j++) {
      const i = indices[j];
      const end = pos + data.copy(copy, pos, offsets[i] + 4, offsets[i + 1]);
      bodies[j] = copy.subarray(pos, end);
      pos = end;
    }
    if (pos !== bytes) throw new Error('Invalid body range');
  }
  return bodies;
}
