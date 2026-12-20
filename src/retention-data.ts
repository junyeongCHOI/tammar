import { createHash } from 'node:crypto';
import type { ArchiveRecord, ArchiveSource, ArchiveStreamRecord } from './archive.js';
import { unpackBodies } from './arrays.js';
import type { PayloadCodec } from './codec.js';
import type { GroupKey } from './groups.js';

interface RecordJob {
  key?: GroupKey;
  gid?: string;
  sources?: readonly ArchiveSource[];
}

type Entry = [header: Buffer, index: number, sourceIndex?: number];
type Descriptor = [size: number, digest: Buffer, cost: number];
export type Preview = [stamp: Buffer, entries: Entry[], bodies: Buffer[], bytes: number, descriptors: Descriptor[]];
type ReadChunk = (stamp: string, index: number, offset: number, length: number) => Promise<unknown>;

const CHUNK_BYTES = 2 * 1024 * 1024;
// Only raw streams from one immutable preview may share an already verified body.
export const streamOrigins = new WeakMap<ArchiveStreamRecord, object>();

export function isChunked([, entries, bodies, , descriptors]: Preview) {
  return entries.length > 0 && bodies.length === 0 && descriptors.length > 0;
}

function entryRecord(job: RecordJob, header: Buffer | unknown[], sourceIndex: number | undefined) {
  if (!Buffer.isBuffer(header) && !Array.isArray(header)) throw new Error('Invalid archive record');
  const [id, type, at, expires, attempt, failed, reason, worker, encoded, pos, block, slot, error, missing] =
    Buffer.isBuffer(header) ? JSON.parse(header.toString()) : header;
  const source = sourceIndex === undefined ? undefined : job.sources?.[sourceIndex - 1];
  if (typeof id !== 'string' || !id || (sourceIndex !== undefined && !source))
    throw new Error('Invalid archive record');
  return {
    // Archive headers sort keys. Emit metadata in that order to avoid a second copy.
    record: { id, ...(source && { source }), metadata: {
      attempt, block: block || undefined, error: error || undefined,
      expiresAt: expires === false ? undefined : expires, failedAt: failed === false ? undefined : failed,
      groupKey: job.key, payloadExpired: missing || undefined, reason: reason || undefined,
      scheduledAt: at === false ? undefined : at, slot: slot === false ? undefined : slot,
      type, worker: worker || undefined,
    } },
    pos: pos as number | false,
    encoded: !!encoded && !missing,
    text: (source ? !source.group : !job.gid) && (type === 't' || type === 'T'),
  };
}

function framePart(parts: Buffer[], pos: number) {
  if (!Number.isInteger(pos) || !parts[pos]) throw new Error('Invalid archive frame position');
  return parts[pos];
}

function decode(wire: Buffer, codec: PayloadCodec, text: boolean) {
  return text ? Buffer.from(codec.decodeText(wire.toString())) : codec.decode(wire);
}

// Persistence headers have already been decoded as part of the object manifest.
type SavedRows = [null, [unknown[], number, number][], Buffer[]];
export function* records(job: RecordJob, [, entries, bodies]: Preview | SavedRows, frame: PayloadCodec, codec: PayloadCodec): Generator<ArchiveRecord> {
  const frames = new Map<number, Buffer[]>();
  for (const [header, index, sourceIndex] of entries) {
    const { record, pos, encoded, text } = entryRecord(job, header, sourceIndex);
    let payload = bodies[index - 1];
    if (!Buffer.isBuffer(payload)) throw new Error('Invalid archive record');
    if (pos !== false) {
      let parts = frames.get(index);
      if (!parts) {
        parts = unpackBodies(frame.decodeFrame(payload), true);
        frames.set(index, parts);
      }
      payload = framePart(parts, pos);
    } else if (encoded) {
      payload = decode(payload, codec, text);
    }
    yield { ...record, payload };
  }
}

async function* chunks(read: ReadChunk, stamp: string, index: number, size: number,
  digest: Buffer): AsyncGenerator<Buffer> {
  const hash = createHash('sha1');
  for (let offset = 0; offset < size; offset += CHUNK_BYTES) {
    const length = Math.min(size - offset, CHUNK_BYTES);
    const bytes = await read(stamp, index, offset, length);
    if (!Buffer.isBuffer(bytes) || bytes.length !== length) throw new Error('Archive payload changed while streaming');
    hash.update(bytes);
    yield bytes;
  }
  if (hash.digest('hex') !== digest.toString()) throw new Error('Archive payload changed while streaming');
}

async function readEncoded(source: AsyncIterable<Buffer>, size: number) {
  const wire = Buffer.allocUnsafe(size);
  let offset = 0;
  for await (const chunk of source) offset += chunk.copy(wire, offset);
  if (offset !== size) throw new Error('Missing archive payload bytes');
  return wire;
}

export async function* streamRecords(job: RecordJob, data: Preview, read: ReadChunk,
  frame: PayloadCodec, codec: PayloadCodec): AsyncGenerator<ArchiveRecord | ArchiveStreamRecord> {
  if (!isChunked(data)) {
    yield* records(job, data, frame, codec);
    return;
  }
  const [rawStamp, entries, , , descriptors] = data;
  const stamp = rawStamp.toString();
  let lastFrame: { index: number; parts: Buffer[] } | undefined;
  for (const [header, index, sourceIndex] of entries) {
    const { record, pos, encoded, text } = entryRecord(job, header, sourceIndex);
    const descriptor = descriptors[index - 1];
    if (!descriptor) throw new Error('Missing archive payload descriptor');
    const [size, digest] = descriptor;
    if (!Number.isSafeInteger(size) || size < 0 || !Buffer.isBuffer(digest) || !/^[0-9a-f]{40}$/.test(digest.toString()))
      throw new Error('Invalid archive payload descriptor');
    const source = () => chunks(read, stamp, index, size, digest);
    if (pos !== false) {
      if (lastFrame?.index !== index) {
        if (size > frame.max + 18) throw new RangeError('Archive frame exceeds maxBytes');
        const wire = await readEncoded(source(), size);
        lastFrame = { index, parts: unpackBodies(frame.decodeFrame(wire), true) };
      }
      yield { ...record, payload: framePart(lastFrame.parts, pos) };
    } else if (encoded) {
      if (size > (text ? 7 + 4 * Math.ceil((codec.max + 18) / 3) : codec.max + 18))
        throw new RangeError('Archive payload exceeds maxBytes');
      yield { ...record, payload: decode(await readEncoded(source(), size), codec, text) };
    } else {
      const row = { ...record, payload: source(), payloadLength: size };
      if (job.sources) streamOrigins.set(row, descriptor);
      yield row;
    }
  }
}
