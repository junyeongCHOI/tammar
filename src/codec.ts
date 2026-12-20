import { createHash, hash } from 'node:crypto';
import { native, NATIVE_LIMIT } from './native.js';
import type { FramePool } from './frame-pool.js';
import { isUtf8 } from 'node:buffer';
import * as zlib from 'node:zlib';

// Keep small event signatures on the one-shot hash path without retaining large payloads.
let signingBytes: Buffer | undefined;

export function eventSignature(prefix: string, payload: Buffer): string {
  if (native?.eventSignature && prefix.length <= 192 && payload.length && payload.length <= 0xffffffff)
    return native.eventSignature(prefix, payload);
  const start = Buffer.byteLength(prefix);
  const size = start + payload.length;
  if (size > 65536) return createHash('sha256').update(prefix).update(payload).digest('base64url');
  const bytes = signingBytes ??= Buffer.allocUnsafeSlow(65536);
  try {
    bytes.write(prefix, 0, start);
    bytes.set(payload, start);
    return hash('sha256', bytes.subarray(0, size), 'base64url');
  } finally {
    bytes.fill(0, 0, size);
  }
}

export interface CompressionOptions {
  /** Native Zstandard compression level, 1..9. Default 1. */
  readonly level?: number;
  /** At level 1, trade larger frames for faster compression and decoding. Default false. */
  readonly favorSpeed?: boolean;
  /** Skip compression below this many bytes. Default 512. */
  readonly thresholdBytes?: number;
  /** Minimum reduction including framing overhead. Default 32 bytes. */
  readonly minSavingsBytes?: number;
  /** Maximum uncompressed size for one message, on both reads and writes. Default 16 MiB. */
  readonly maxBytes?: number;
}

// Big-endian envelope: magic[8], version[1], kind[1], size[4], body, CRC32[4].
// The checksum covers the header and body.
const MAGIC_HIGH = 0x89504751;
const MAGIC_LOW = 0x0d0a1a0a;
const VERSION = 1;
const ESCAPED = 0;
const ZSTD = 1;
const RAW_FRAME = 2;
const HEADER = 14;
const OVERHEAD = HEADER + 4;
export { HEADER as FRAME_HEADER_BYTES, OVERHEAD as FRAME_OVERHEAD };
// Skip compression when even the smallest checksummed block cannot meet the savings target.
const EMPTY_ZSTD_FRAME = Buffer.from('28b52ffd240001000099e9d851', 'hex');
const MIN_FRAME = OVERHEAD + EMPTY_ZSTD_FRAME.length;
const MIN_TEXT = 7 + 4 * Math.ceil(MIN_FRAME / 3);
const MAX_BYTES = 0x3fffffff - OVERHEAD;

function marked(body: Buffer): boolean {
  return body.length >= 8 && body.readUInt32BE(0) === MAGIC_HIGH && body.readUInt32BE(4) === MAGIC_LOW;
}

export function pooledRawFrame(data: Buffer, pool: FramePool, blocks: Buffer[]): Buffer {
  const size = OVERHEAD + data.length;
  const storage = pool.allocate(size);
  blocks.push(storage);
  return frame(RAW_FRAME, data.length, data, storage.subarray(0, size));
}

function frame(kind: number, size: number, body: Buffer, wire: Buffer = Buffer.allocUnsafe(OVERHEAD + body.length)): Buffer {
  wire.set(body, HEADER);
  return seal(kind, size, wire);
}

/** A private publication slab reserves the header and checksum around each body. */
export function reservedRawFrame(data: Buffer, storage: Buffer): Buffer {
  const offset = data.byteOffset - storage.byteOffset - HEADER;
  const end = offset + data.length + OVERHEAD;
  if (data.buffer !== storage.buffer || offset < 0 || end > storage.length)
    throw new RangeError('Invalid frame storage');
  return seal(RAW_FRAME, data.length, storage.subarray(offset, end));
}

function seal(kind: number, size: number, wire: Buffer): Buffer {
  wire.writeUInt32BE(MAGIC_HIGH, 0);
  wire.writeUInt32BE(MAGIC_LOW, 4);
  wire[8] = VERSION;
  wire[9] = kind;
  wire.writeUInt32BE(size, 10);
  wire.writeUInt32BE(zlib.crc32(wire.subarray(0, -4)), wire.length - 4);
  return wire;
}

function bounded(key: string, value: number, min: number, max: number): number {
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new RangeError(`Expected ${key} in ${min}..${max}`);
  }
  return value;
}

// Require one complete zstd frame with known size, checksum and no dictionary.
function validFrame(body: Buffer, expected: number): boolean {
  if (body.length < 13 || body.readUInt32LE(0) !== 0xfd2fb528) return false;
  const descriptor = body[4];
  if ((descriptor & 0x1f) !== 4) return false;
  const single = (descriptor & 0x20) !== 0;
  const flag = descriptor >>> 6;
  if (flag === 3 || (!flag && !single)) return false;
  let pos = single ? 5 : 6;
  const n = 1 << flag;
  if (body.readUIntLE(pos, n) + (n === 2 ? 256 : 0) !== expected) return false;
  pos += n;
  const end = body.length - 4; // native content checksum
  while (pos + 3 <= end) {
    const header = body.readUIntLE(pos, 3);
    const type = (header >>> 1) & 3;
    if (type === 3) return false;
    pos += 3 + (type === 1 ? 1 : header >>> 3);
    if (header & 1) return pos === end;
  }
  return false;
}

/** Return unframed payloads by reference. */
export class PayloadCodec {
  static readonly native = !!native;
  static readonly supportsFavorSpeed = typeof zlib.constants.ZSTD_c_targetLength === 'number';
  private readonly level: number;
  private readonly fast: boolean;
  private readonly threshold: number;
  private readonly textThreshold: number;
  private readonly savings: number;
  readonly max: number;
  private readonly compress: Record<number, number>;
  private readonly decompress: Record<number, number>;

  constructor(options: CompressionOptions = {}) {
    if (typeof zlib.zstdCompressSync !== 'function' || typeof zlib.zstdDecompressSync !== 'function') {
      throw new Error('Compression requires native Zstandard support in node:zlib');
    }
    if (!options || typeof options !== 'object' || Array.isArray(options)) {
      throw new TypeError('Expected compression options');
    }
    const { level = 1, favorSpeed = false, thresholdBytes = 512, minSavingsBytes = 32, maxBytes = 16 * 1024 * 1024 } = options;
    const threshold = bounded('thresholdBytes', thresholdBytes, 0, MAX_BYTES);
    this.savings = bounded('minSavingsBytes', minSavingsBytes, 0, MAX_BYTES);
    this.threshold = Math.max(threshold, MIN_FRAME + this.savings);
    this.textThreshold = Math.max(this.threshold, MIN_TEXT + this.savings);
    this.max = bounded('maxBytes', maxBytes, 1, MAX_BYTES);
    this.level = bounded('level', level, 1, 9);
    if (typeof favorSpeed !== 'boolean' || (favorSpeed && level !== 1))
      throw new TypeError('favorSpeed requires a boolean and compression level 1');
    if (favorSpeed && !PayloadCodec.supportsFavorSpeed) throw new Error('This runtime lacks Zstandard targetLength');
    this.fast = favorSpeed;
    this.compress = {
      [zlib.constants.ZSTD_c_compressionLevel]: this.level,
      [zlib.constants.ZSTD_c_checksumFlag]: 1,
    };
    if (favorSpeed) this.compress[zlib.constants.ZSTD_c_targetLength] = 4;
    this.decompress = {
      [zlib.constants.ZSTD_d_windowLogMax]: Math.max(10, Math.ceil(Math.log2(this.max))),
    };
  }

  /** Keep raw text if base64 would erase the savings. */
  encodeText(input: string): string {
    if (typeof input !== 'string' || (input.includes('\0') || !input.isWellFormed())) throw new TypeError('Expected text without NUL or unpaired surrogates');
    const length = Buffer.byteLength(input);
    this.checkLength(length);
    if (length >= this.textThreshold) {
      const compressed = this.compressedText(Buffer.from(input));
      if (compressed) return compressed;
    }
    return input.startsWith('~pqz1:') ? '~pqz1:r' + input : input;
  }

  private compressedText(bytes: Buffer): string | undefined {
    const wire = this.encode(bytes);
    if (wire !== bytes && 7 + 4 * Math.ceil(wire.length / 3) + this.savings <= bytes.length)
      return '~pqz1:z' + wire.toString('base64');
  }

  /** The producer already validated UTF-8 before batching. */
  encodeTextBytes(input: Buffer): Buffer {
    this.checkSize(input);
    if (input.length >= this.textThreshold) {
      const compressed = this.compressedText(input);
      if (compressed) return Buffer.from(compressed);
    }
    return input[0] === 126 && input.toString('utf8', 0, 6) === '~pqz1:'
      ? Buffer.concat([Buffer.from('~pqz1:r'), input]) : input;
  }

  decodeText(input: string): string {
    if (typeof input !== 'string' || (input.includes('\0') || !input.isWellFormed())) throw new TypeError('Expected text without NUL or unpaired surrogates');
    if (input.startsWith('~pqz1:z')) {
      const bytes = input.slice(7);
      if (bytes.length > 4 * Math.ceil((this.max + OVERHEAD) / 3))
        throw new RangeError('Message exceeds maxBytes');
      const wire = Buffer.from(bytes, 'base64');
      if (wire.toString('base64') !== bytes) throw new Error('Invalid compressed text');
      if (!marked(wire) || wire[9] !== ZSTD) throw new Error('Invalid compressed text');
      const plain = this.decode(wire);
      if (!isUtf8(plain) || plain.includes(0)) throw new Error('Invalid UTF-8 text payload');
      return plain.toString('utf8');
    }
    if (input.startsWith('~pqz1:')) {
      if (!input.startsWith('~pqz1:r~pqz1:')) throw new Error('Invalid escaped text');
      input = input.slice(7);
    }
    if (Buffer.byteLength(input) > this.max) throw new RangeError('Message exceeds maxBytes');
    return input;
  }

  checkSize(input: Buffer): void {
    if (!Buffer.isBuffer(input)) throw new TypeError('Expected a Buffer payload');
    this.checkLength(input.length);
  }

  checkLength(length: number): void {
    if (length > this.max) throw new RangeError('Message exceeds maxBytes');
  }

  encode(input: Buffer): Buffer {
    this.checkSize(input);
    const size = input.length;
    if (size >= this.threshold) {
      if (native && size <= NATIVE_LIMIT) {
        const wire = this.fast ? native.compress(input, 1, this.savings, true)
          : native.compress(input, this.level, this.savings);
        if (wire) return wire;
      } else {
        // Allow room for zstd's own header, block and checksum. Otherwise an
        // incompressible frame always spills into a second output allocation.
        const chunkSize = size >= 262144 ? 65536 : Math.min(size, 8192) + 64;
        let compressed = zlib.zstdCompressSync(input, {
          params: this.compress,
          pledgedSrcSize: size,
          chunkSize,
        });
        // Node can append an empty frame when the last output chunk fills exactly.
        const tail = EMPTY_ZSTD_FRAME.length;
        if (compressed.length > chunkSize && compressed.length % chunkSize === tail &&
            compressed.subarray(-tail).equals(EMPTY_ZSTD_FRAME)) {
          const first = compressed.subarray(0, -tail);
          if (validFrame(first, size)) compressed = first;
        }
        if (compressed.length + OVERHEAD + this.savings <= size) return frame(ZSTD, size, compressed);
      }
    }
    return marked(input) ? frame(ESCAPED, size, input) : input;
  }

  /** Preserve the block layout when only some frames compress. */
  rawFrame(data: Buffer): Buffer {
    this.checkSize(data);
    return frame(RAW_FRAME, data.length, data);
  }

  decodeFrame(wire: Buffer): Buffer {
    if (!Buffer.isBuffer(wire) || !marked(wire) || (wire[9] !== ZSTD && wire[9] !== RAW_FRAME))
      throw new Error('Invalid shared frame');
    return this.read(wire, true);
  }

  decode(wire: Buffer): Buffer {
    if (!Buffer.isBuffer(wire)) throw new TypeError('Expected a Buffer payload');
    if (!marked(wire)) {
      if (wire.length > this.max) throw new RangeError('Message exceeds maxBytes');
      return wire;
    }
    return this.read(wire, false);
  }

  private read(wire: Buffer, shared: boolean): Buffer {
    const raw = shared ? RAW_FRAME : ESCAPED;
    if (wire.length < OVERHEAD || wire[8] !== VERSION || (wire[9] !== raw && wire[9] !== ZSTD)) {
      throw new Error('Invalid payload envelope');
    }
    const size = wire.readUInt32BE(10);
    if (size > this.max || wire.length > this.max + OVERHEAD) throw new RangeError('Message exceeds maxBytes');
    if (native && wire[9] === ZSTD && size <= NATIVE_LIMIT && wire.length <= size && (wire[HEADER + 4] & 0x20))
      return native.decompress(wire, size, true);
    if (wire.readUInt32BE(wire.length - 4) !== zlib.crc32(wire.subarray(0, -4))) {
      throw new Error('Invalid payload checksum');
    }
    const body = wire.subarray(HEADER, -4);
    if (wire[9] === raw) {
      if (body.length !== size || (!shared && !marked(body))) throw new Error('Invalid escaped payload');
      return body;
    }
    if (size < wire.length || !validFrame(body, size)) {
      throw new Error('Invalid compressed payload');
    }
    // Each eight steps of the window descriptor double the history size from 1 KiB.
    if (!(body[4] & 0x20) && body[5] > (this.decompress[zlib.constants.ZSTD_d_windowLogMax] - 10) * 8)
      throw new Error('Invalid compressed window');
    if (native && size <= NATIVE_LIMIT) return native.decompress(body, size);
    const decoded = zlib.zstdDecompressSync(body, {
      params: this.decompress,
      maxOutputLength: size,
      chunkSize: Math.max(64, Math.min(262144, size + 1)),
    });
    if (decoded.length !== size) throw new Error('Compressed payload length mismatch');
    return decoded;
  }
}
