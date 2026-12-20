import { createHash } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { promisify } from 'node:util';
import { gunzip } from 'node:zlib';
import { streamOrigins } from './retention-data.js';
import type { ArchiveRecord, ArchiveSource, ArchiveStreamPage, ArchiveStreamRecord } from './archive.js';

export const pageMagic = Buffer.from('TAMMAR-ARCHIVE/1\n');
export const bundleMagic = Buffer.from('TAMMAR-ARCHIVE/2\n');
const maxHeaderBytes = 64 * 1024;
const chunkBytes = 64 * 1024;
const referenceWindow = 8192;
export const defaultMaxPageBytes = 64 * 1024 * 1024 + 2 * maxHeaderBytes + 32;
export class ArchivePageLimitError extends RangeError {}

type StreamRecord = ArchiveRecord | ArchiveStreamRecord;
type RecordHeader = Omit<ArchiveRecord, 'payload'> & { payloadRef?: number };
interface PayloadLocation {
  readonly index: number;
  readonly group: string | undefined;
}

export function validatePageLimit(maxPageBytes: number): void {
  if (!Number.isSafeInteger(maxPageBytes) || maxPageBytes < 1 || maxPageBytes > 1024 * 1024 * 1024) {
    throw new RangeError('Expected maxPageBytes from 1 byte to 1 GiB');
  }
}

export function archiveSource(value: unknown): ArchiveSource {
  if (!value || typeof value !== 'object') throw new TypeError('Invalid archive source');
  const { kind, namespace, queue, group, shard } = value as ArchiveSource;
  if ((kind !== 'group' && kind !== 'dlq') || typeof namespace !== 'string' || typeof queue !== 'string' ||
      (group !== undefined && typeof group !== 'string') ||
      (shard !== undefined && (!Number.isSafeInteger(shard) || shard < 0))) {
    throw new TypeError('Invalid archive source');
  }
  return { kind, namespace, queue, ...(group !== undefined && { group }), ...(shard !== undefined && { shard }) };
}

function headerText(value: unknown): string {
  return JSON.stringify(value, (_key, item: unknown) => {
    if (item === null || typeof item !== 'object' || Array.isArray(item)) return item;
    const keys = Object.keys(item);
    if (Object.getPrototypeOf(item) === Object.prototype) {
      let i = 1;
      while (i < keys.length && keys[i - 1] <= keys[i]) i++;
      if (i >= keys.length) return item;
    }
    const sorted = Object.create(null) as Record<string, unknown>;
    for (const key of keys.sort()) sorted[key] = (item as Record<string, unknown>)[key];
    return sorted;
  });
}

function headerSize(json: string): number {
  const bytes = Buffer.byteLength(json);
  if (bytes > maxHeaderBytes) throw new RangeError('Archive header exceeds 64 KiB');
  return bytes;
}

export function archiveHeader(value: unknown): Buffer {
  const json = headerText(value);
  headerSize(json);
  return Buffer.from(json);
}

function checkSource(first: ArchiveSource, source: ArchiveSource, index: number): void {
  if (first.namespace !== source.namespace || first.shard !== source.shard || first.kind !== source.kind ||
      (index === 0 && (first.queue !== source.queue || first.group !== source.group))) {
    throw new TypeError('Invalid archive bundle record source');
  }
}

function payloadSize(record: StreamRecord, maxPageBytes: number): number {
  const { id, payload } = record;
  if (typeof id !== 'string' || !id) throw new TypeError('Archive records require a nonempty ID');
  if (payload instanceof Uint8Array) {
    if (payload.byteLength > maxPageBytes) throw new RangeError(`Archive stream exceeds ${maxPageBytes} bytes`);
    return payload.byteLength;
  }
  const { payloadLength } = record as ArchiveStreamRecord;
  if (!Number.isSafeInteger(payloadLength) || payloadLength < 0 ||
      typeof payload?.[Symbol.asyncIterator] !== 'function') {
    throw new TypeError('Archive records require a byte payload with a declared length');
  }
  if (payloadLength > maxPageBytes) throw new RangeError(`Archive stream exceeds ${maxPageBytes} bytes`);
  return payloadLength;
}

function* bytesOf(bytes: Uint8Array): Generator<Buffer> {
  for (let offset = 0; offset < bytes.byteLength; offset += chunkBytes) {
    yield Buffer.from(bytes.buffer, bytes.byteOffset + offset, Math.min(bytes.byteLength - offset, chunkBytes));
  }
}

async function* payloadBytes(record: StreamRecord, length: number, signal?: AbortSignal): AsyncGenerator<Buffer> {
  const { payload } = record;
  if (payload instanceof Uint8Array) {
    if (payload.byteLength !== length) throw new RangeError('Archive payload changed during encoding');
    yield* bytesOf(payload);
    return;
  }
  let received = 0;
  for await (const chunk of payload) {
    signal?.throwIfAborted();
    if (!(chunk instanceof Uint8Array)) throw new TypeError('Archive payload chunks must contain bytes');
    received += chunk.byteLength;
    if (received > length) throw new RangeError('Archive payload exceeds its declared length');
    yield* bytesOf(chunk);
  }
  if (received !== length) throw new RangeError('Archive payload is shorter than its declared length');
}

function* recordHeader(header: Buffer, length: number): Generator<Buffer> {
  const framing = Buffer.allocUnsafe(8);
  framing.writeUInt32BE(header.length, 0);
  framing.writeUInt32BE(length, 4);
  yield framing;
  yield header;
}

async function* encodeBundle(page: ArchiveStreamPage, first: ArchiveSource, directory: string, maxPageBytes: number,
  signal?: AbortSignal): AsyncGenerator<Buffer> {
  const locations = new Map<string, Map<string, PayloadLocation>>();
  const verified = new WeakMap<object, string>();
  const recent = new Array<{ identity: string; checksum: string } | undefined>(referenceWindow);
  const candidatePath = join(directory, 'candidate');
  let index = 0;
  for await (const record of page.records) {
    signal?.throwIfAborted();
    const length = payloadSize(record, maxPageBytes);
    const source = archiveSource(record.source);
    checkSource(first, source, index);
    const row = { id: record.id, metadata: record.metadata, source };
    const header = archiveHeader(row);
    const ringIndex = index % referenceWindow;
    const old = recent[ringIndex];
    if (old) {
      const variants = locations.get(old.identity)!;
      variants.delete(old.checksum);
      if (variants.size === 0) locations.delete(old.identity);
      recent[ringIndex] = undefined;
    }

    if (length === 0) {
      yield* recordHeader(header, 0);
      // Streamed empty payloads still have to match the declared length.
      yield* payloadBytes(record, length, signal);
      index++;
      continue;
    }

    const identity = createHash('sha256').update(archiveHeader([source.queue, record.id])).digest('base64');
    let variants = locations.get(identity);
    const origin = streamOrigins.get(record as ArchiveStreamRecord);
    const prior = origin && verified.get(origin);
    const shared = prior && variants?.get(prior);
    if (shared && shared.group !== source.group &&
        header.length + Buffer.byteLength(`,"payloadRef":${shared.index}`) <= maxHeaderBytes) {
      yield* recordHeader(archiveHeader({ ...row, payloadRef: shared.index }), 0);
      index++;
      continue;
    }
    const hash = createHash('sha256');
    const streamedCandidate = !!variants && !(record.payload instanceof Uint8Array);
    let checksum: string;
    if (record.payload instanceof Uint8Array) {
      checksum = hash.update(record.payload).digest('base64');
    } else if (streamedCandidate) {
      // A one-shot stream may differ from the earlier record. Spool this candidate
      // while hashing it so it can still be written without a second read from Redis.
      const chunks = (async function* () {
        for await (const chunk of payloadBytes(record, length, signal)) {
          hash.update(chunk);
          yield chunk;
        }
      })();
      await pipeline(Readable.from(chunks, { objectMode: false }),
        createWriteStream(candidatePath, { mode: 0o600 }), { signal });
      checksum = hash.digest('base64');
    } else {
      yield* recordHeader(header, length);
      for await (const chunk of payloadBytes(record, length, signal)) {
        hash.update(chunk);
        yield chunk;
      }
      checksum = hash.digest('base64');
    }

    if (streamedCandidate || record.payload instanceof Uint8Array) {
      const match = variants?.get(checksum);
      if (match && match.group !== source.group &&
          header.length + Buffer.byteLength(`,"payloadRef":${match.index}`) <= maxHeaderBytes) {
        yield* recordHeader(archiveHeader({ ...row, payloadRef: match.index }), 0);
      } else {
        yield* recordHeader(header, length);
        if (streamedCandidate) yield* createReadStream(candidatePath, { signal });
        else yield* payloadBytes(record, length, signal);
      }
    }
    if (origin) verified.set(origin, checksum);
    if (!variants) locations.set(identity, variants = new Map());
    if (!variants.has(checksum)) {
      variants.set(checksum, { index, group: source.group });
      recent[ringIndex] = { identity, checksum };
    }
    index++;
  }
}

// Framing, JSON and short payloads otherwise each require a separate gzip write.
// Hold at most one output chunk, and pass complete large chunks through directly.
export async function* encodePage(page: ArchiveStreamPage, source: ArchiveSource, format: Buffer, header: Buffer,
  directory: string, maxPageBytes: number, signal?: AbortSignal): AsyncGenerator<Buffer> {
  const capacity = Math.min(maxPageBytes, chunkBytes);
  let pending: Buffer | undefined;
  let used = 0, total = 0;
  function count(bytes: number) {
    total += bytes;
    if (total > maxPageBytes) throw new RangeError(`Archive stream exceeds ${maxPageBytes} bytes`);
  }
  function* write(chunk: Buffer) {
    count(chunk.length);
    if (pending && used + chunk.length > capacity) {
      yield pending.subarray(0, used);
      pending = undefined;
      used = 0;
    }
    if (chunk.length >= capacity) yield chunk;
    else {
      pending ??= Buffer.allocUnsafe(capacity);
      used += chunk.copy(pending, used);
    }
  }

  async function* spill(record: StreamRecord, row: string, length: number) {
    for (const chunk of recordHeader(Buffer.from(row), length)) yield* write(chunk);
    for await (const chunk of payloadBytes(record, length, signal)) yield* write(chunk);
  }

  function append(record: StreamRecord) {
    signal?.throwIfAborted();
    const length = payloadSize(record, maxPageBytes);
    const row = headerText({ id: record.id, metadata: record.metadata });
    const bytes = headerSize(row);
    const size = 8 + bytes + length;
    const { payload } = record;
    if (!pending || used + size > capacity || !(payload instanceof Uint8Array)) return spill(record, row, length);
    if (payload.byteLength !== length) throw new RangeError('Archive payload changed during encoding');
    count(size);
    pending.writeUInt32BE(bytes, used);
    pending.writeUInt32BE(length, used + 4);
    pending.write(row, used + 8, bytes);
    pending.set(payload, used + 8 + bytes);
    used += size;
  }

  const headerLength = Buffer.allocUnsafe(4);
  headerLength.writeUInt32BE(header.length);
  yield* write(format);
  yield* write(headerLength);
  yield* write(header);
  if (format === bundleMagic) {
    for await (const chunk of encodeBundle(page, source, directory, maxPageBytes, signal)) yield* write(chunk);
  } else if (Symbol.asyncIterator in page.records) {
    for await (const record of page.records) {
      const extra = append(record);
      if (extra) yield* extra;
    }
  } else {
    // In-memory retention pages need no promises or header buffers per row.
    for (const record of page.records) {
      const extra = append(record);
      if (extra) yield* extra;
    }
  }
  if (pending) yield pending.subarray(0, used);
}

export interface ArchiveReadPage {
  readonly id: string;
  readonly version: 1 | 2;
  readonly source: ArchiveSource;
  readonly records: Iterable<ArchiveRecord>;
}

const unzip = promisify(gunzip);
const utf8 = new TextDecoder('utf-8', { fatal: true });

/**
 * Read a gzip-compressed v1 page or v2 bundle with a bounded decoded size.
 * Bundles preserve each record's source and metadata. A payloadRef is the zero-based
 * index of an earlier inline payload from the same queue and ID in another subscriber.
 * The reader resolves each reference and yields independent payload bytes.
 */
export async function readArchivePage(compressed: Uint8Array, maxPageBytes = defaultMaxPageBytes)
  : Promise<ArchiveReadPage> {
  return decodeArchivePage(compressed, maxPageBytes, true);
}

// Internal restore only reads the payloads and can retain views of the decoded page.
export async function decodeArchivePage(compressed: Uint8Array, maxPageBytes = defaultMaxPageBytes, copy = false)
  : Promise<ArchiveReadPage> {
  validatePageLimit(maxPageBytes);
  if (compressed.byteLength > 2 * maxPageBytes + 64) throw new ArchivePageLimitError('Compressed archive exceeds page limits');
  let data: Buffer;
  try {
    data = await unzip(compressed, { maxOutputLength: maxPageBytes });
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ERR_BUFFER_TOO_LARGE')
      throw new ArchivePageLimitError(`Archive exceeds maxPageBytes (${maxPageBytes})`, { cause: error });
    throw error;
  }
  const magic = data.subarray(0, pageMagic.length);
  const version = magic.equals(pageMagic) ? 1 : magic.equals(bundleMagic) ? 2 : undefined;
  if (!version || data.length < magic.length + 4) throw new Error('Invalid archive format');
  const headerLength = data.readUInt32BE(magic.length);
  const headerStart = magic.length + 4;
  const { id, source: rawSource } = readHeader<{ id: string; source: unknown }>(data, headerStart, headerLength);
  if (typeof id !== 'string' || !id) throw new TypeError('Invalid archive page identity');
  const source = archiveSource(rawSource);
  const outputSource = archiveSource(source);
  return {
    id, version, source: outputSource,
    records: {
      *[Symbol.iterator]() {
        let offset = headerStart + headerLength;
        let index = 0;
        const recent = version === 2 ? new Array<{
          id: string; source: ArchiveSource; index: number; start: number; end: number;
        } | undefined>(referenceWindow) : undefined;
        while (offset < data.length) {
          if (data.length - offset < 8) throw new Error('Truncated archive record framing');
          const length = data.readUInt32BE(offset + 4);
          const rowHeaderLength = data.readUInt32BE(offset);
          const row = readHeader<RecordHeader>(data, offset + 8, rowHeaderLength);
          const start = offset + 8 + rowHeaderLength;
          const end = start + length;
          if (end > data.length) throw new Error('Truncated archive payload');
          if (typeof row.id !== 'string' || !row.id) throw new TypeError('Invalid archive record identity');
          const ringIndex = index % referenceWindow;
          const recordSource = recent ? archiveSource(row.source) : undefined;
          const ref = row.payloadRef;
          let payload = data.subarray(start, end);
          if (recordSource && recent) {
            checkSource(source, recordSource, index);
            recent[ringIndex] = undefined;
            if (ref === undefined) {
              if (length !== 0) recent[ringIndex] = { id: row.id, source: recordSource, index, start, end };
            } else {
              const original = recent[ref % referenceWindow];
              if (length !== 0 || !Number.isSafeInteger(ref) || ref < 0 || ref >= index ||
                  !original || original.index !== ref || original.id !== row.id ||
                  original.source.queue !== recordSource.queue || original.source.group === recordSource.group) {
                throw new Error('Invalid archive payload reference');
              }
              payload = data.subarray(original.start, original.end);
            }
          }
          const result: ArchiveRecord = { id: row.id, payload: copy ? Buffer.from(payload) : payload,
            ...(row.metadata !== undefined && { metadata: row.metadata }) };
          yield recordSource ? { ...result, source: archiveSource(recordSource) } : result;
          offset = end;
          index++;
        }
      },
    },
  };
}

function readHeader<T>(data: Buffer, start: number, length: number): T {
  if (length > maxHeaderBytes) throw new RangeError('Archive header exceeds 64 KiB');
  if (length === 0 || start + length > data.length) throw new Error('Truncated archive header');
  const value = JSON.parse(utf8.decode(data.subarray(start, start + length))) as unknown;
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new TypeError('Invalid archive header');
  return value as T;
}
