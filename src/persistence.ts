import { createHash, createHmac, randomBytes, randomUUID, timingSafeEqual } from 'node:crypto';
import { Readable } from 'node:stream';
import { setTimeout as delay } from 'node:timers/promises';
import { ArchiveIntegrityError, readS3Bytes, S3ArchiveSink,
  type ArchiveReceipt, type ArchiveSink } from './archive.js';
import { ArchivePageLimitError, decodeArchivePage } from './archive-format.js';
import { byteaArray, countBodies, packIds, unpackBodies, unpackIds, uuidWords } from './arrays.js';
import { eventSignature, PayloadCodec } from './codec.js';
import { consumerArgs } from './events.js';
import { native } from './native.js';
import { SHA256_SIZE, signedType } from './signatures.js';
import { owner } from './shard-data.js';

type Run = (op: string, params: object, bodies?: Buffer[], indexes?: string[]) => Promise<any>;

export interface PersistenceStore {
  /** Write a new object. The worker never reuses a key. */
  put(key: string, body: Buffer, signal?: AbortSignal): Promise<void>;
  /** Resolve undefined when the object is absent. */
  get(key: string, signal?: AbortSignal): Promise<Uint8Array | undefined>;
  /** Every key under the prefix. */
  list(prefix: string, signal?: AbortSignal): Promise<string[]>;
  /** Succeed when the object is already gone. */
  delete(key: string, signal?: AbortSignal): Promise<void>;
}

export interface PersistenceOptions {
  readonly store: PersistenceStore;
  /** Save ready jobs that have waited this long. Defaults to 1 minute. */
  readonly ageMs?: number;
  /** Scan interval. A scan writes at most one object per shard below 8 MiB. Defaults to 5 seconds. */
  readonly intervalMs?: number;
  /** Minimum interval of the full check that deletes finished objects. Defaults to 30 seconds. */
  readonly sweepMs?: number;
  /** Sign objects with this secret of 32 bytes or more, and restore only signed ones. Share it between all workers. */
  readonly secret?: string | Uint8Array;
}

export interface RestoreResult {
  restored: number;
  /** Jobs waiting for another subscription to finish the same event. Maintenance retries them. */
  pending: number;
}

const MIB = 1024 * 1024;
const OBJECT_BYTES = 8 * MIB;
const SCAN_ENTRIES = 1024;
const S3_READS = 4;
// Recovery reads an object once to plan and again to restore it, unless all of them fit in memory in between.
const CACHE_BYTES = 16 * MIB;
const S3_DELETE_LIMIT = 1000;
const OBJECT_LIMIT = 1024 * MIB;
// XML 1.0 excludes these characters. Unicode mode accepts paired surrogates.
const INVALID_XML = /[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]/u;
// List responses already include the size. Retain a hint without keeping a second list of keys.
const smallObjects = new WeakSet<string[]>();
function smallObject(size: number | undefined) {
  return size !== undefined && Number.isSafeInteger(size) && size > 0 && size <= OBJECT_BYTES / S3_READS;
}
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const MAGIC = Buffer.from('TAMMAR-PERSIST/1\n');
// A signed object is this prefix, an HMAC-SHA256 of its key and content, and then the content.
const SIGNED = Buffer.from('TAMMAR-PERSIST/2\n');
const PROGRESS = ['persist:restoring'];
const NONE = 0xffffffff;
// Each fair key orders its own members, so it is part of their base.
const BASE = /^\d+\|(?:[013]\||2\|[^\x01]*\x01)/;
// Cursors hold member bytes as latin1, which keeps the server's order. Parameters are UTF-8.
const wire = (key: string) => /[^\0-\x7f]/.test(key) ? Buffer.from(key, 'latin1').toString() : key;

function bounded(n: number, name: string, min: number, max: number) {
  if (!Number.isSafeInteger(n) || n < min || n > max) throw new RangeError('Invalid persistence ' + name);
  return n;
}

export function persistenceOptions(options?: PersistenceOptions) {
  if (options === undefined) return undefined;
  const { store, ageMs = 60_000, intervalMs = 5_000, sweepMs = 30_000, secret } = options;
  if (!store || ['put', 'get', 'list', 'delete'].some(m => typeof (store as any)[m] !== 'function'))
    throw new TypeError('Expected a persistence store');
  if (secret !== undefined && ((typeof secret !== 'string' && !(secret instanceof Uint8Array)) || Buffer.byteLength(secret) < 32))
    throw new TypeError('Expected a persistence secret of at least 32 bytes');
  const interval = bounded(intervalMs, 'intervalMs', 100, 3_600_000);
  return {
    store, interval, secret: secret === undefined ? undefined : Buffer.from(secret as Uint8Array),
    age: bounded(ageMs, 'ageMs', 1, 7 * 24 * 3_600_000),
    sweep: bounded(sweepMs, 'sweepMs', interval, 24 * 3_600_000),
    ttl: Math.max(30_000, 5 * interval),
  };
}

export class MemoryPersistenceStore implements PersistenceStore {
  readonly objects = new Map<string, Buffer>();
  async put(key: string, body: Buffer) { this.objects.set(key, Buffer.from(body)); }
  async get(key: string) { return this.objects.get(key); }
  async list(prefix: string) { return [...this.objects.keys()].filter(k => k.startsWith(prefix)).sort(); }
  async delete(key: string) { this.objects.delete(key); }
}

export interface S3PersistenceStoreOptions {
  /** An AWS SDK v3 S3Client. A Standard or Express One Zone bucket keeps short-lived objects cheapest. */
  readonly client: { send(command: object, options?: { abortSignal?: AbortSignal }): Promise<unknown> };
  readonly bucket: string;
  /** Defaults to tammar/persist/v1/. */
  readonly prefix?: string;
}

// A literal name inside a try block lets bundlers include the optional package, or leave it out if it is absent.
async function commands(): Promise<Record<string, new (input: object) => object>> {
  try {
    // @ts-ignore The package may be absent.
    return await import('@aws-sdk/client-s3');
  } catch (cause) {
    throw new Error('S3 persistence requires @aws-sdk/client-s3', { cause });
  }
}

function absent(error: any) {
  return error?.$metadata?.httpStatusCode === 404 || error?.name === 'NoSuchKey' || error?.name === 'NotFound';
}

async function deleteIndividually(store: PersistenceStore, keys: readonly string[], signal?: AbortSignal, start = 0) {
  for (let i = start; i < keys.length; i += 16) {
    signal?.throwIfAborted();
    await Promise.all(keys.slice(i, i + 16).map(key => store.delete(key, signal ?? AbortSignal.timeout(30_000))));
  }
}

type S3Request = { request: { protocol: string; hostname: string; headers: Record<string, string> } };

// Local HTTP stores can pause between the headers and the small DeleteResult
// body on a reused connection. Leave HTTPS, remote connections and explicit
// transport settings alone. An individual DELETE has no response body.
function localDelete(next: (args: S3Request) => unknown) {
  return (args: S3Request) => {
    const { protocol, hostname, headers } = args.request;
    if (protocol === 'http:' && (hostname === 'localhost' || hostname === '127.0.0.1' ||
        hostname === '::1' || hostname === '[::1]') &&
        !Object.keys(headers).some(key => key.toLowerCase() === 'connection')) headers.connection = 'close';
    return next(args);
  };
}

export class S3PersistenceStore implements PersistenceStore {
  private readonly client: S3PersistenceStoreOptions['client'];
  private readonly bucket: string;
  private readonly prefix: string;

  constructor({ client, bucket, prefix = 'tammar/persist/v1/' }: S3PersistenceStoreOptions) {
    if (!client || typeof client.send !== 'function' || typeof bucket !== 'string' || !bucket || typeof prefix !== 'string')
      throw new TypeError('Expected an S3 client, bucket and prefix');
    this.client = client;
    this.bucket = bucket;
    this.prefix = prefix;
  }

  private async send(name: string, input: object, signal?: AbortSignal): Promise<any> {
    const Command = (await commands())[name];
    const command = new Command({ Bucket: this.bucket, ...input });
    if (name === 'DeleteObjectsCommand') this.prepareDelete(command);
    return this.client.send(command, { abortSignal: signal });
  }

  private prepareDelete(command: object) {
    const { middlewareStack } = command as { middlewareStack?: { add(fn: typeof localDelete, options: object): void } };
    middlewareStack?.add(localDelete, { step: 'build', priority: 'low', name: 'tammarLocalDelete' });
  }

  async put(key: string, body: Buffer, signal?: AbortSignal) {
    await this.send('PutObjectCommand', { Key: this.prefix + key, Body: body, ContentLength: body.length }, signal);
  }

  async get(key: string, signal?: AbortSignal): Promise<Uint8Array | undefined> {
    try {
      const { Body, ContentLength } = await this.send('GetObjectCommand', { Key: this.prefix + key }, signal);
      if (ContentLength > OBJECT_LIMIT) {
        if (Body instanceof Readable) Body.destroy();
        throw new RangeError('Persistence object ' + key + ' exceeds 1 GiB');
      }
      if (Body instanceof Readable) return await readS3Bytes(Body, ContentLength, OBJECT_LIMIT);
      return await Body.transformToByteArray() as Uint8Array;
    } catch (error) {
      if (absent(error)) return undefined;
      throw error;
    }
  }

  async list(prefix: string, signal?: AbortSignal) {
    const keys: string[] = [];
    let token: string | undefined;
    let small = true;
    do {
      const page = await this.send('ListObjectsV2Command',
        { Prefix: this.prefix + prefix, ContinuationToken: token }, signal);
      for (const item of page.Contents ?? []) {
        keys.push(item.Key.slice(this.prefix.length));
        small &&= smallObject(item.Size);
      }
      token = page.IsTruncated ? page.NextContinuationToken : undefined;
    } while (token);
    if (small) smallObjects.add(keys);
    return keys.sort();
  }

  async delete(key: string, signal?: AbortSignal) {
    await this.send('DeleteObjectCommand', { Key: this.prefix + key }, signal);
  }

  async deleteMany(keys: readonly string[], signal?: AbortSignal) {
    if (this.delete !== S3PersistenceStore.prototype.delete || INVALID_XML.test(this.prefix))
      return deleteIndividually(this, keys, signal);
    for (let i = 0; i < keys.length; i += S3_DELETE_LIMIT) {
      signal?.throwIfAborted();
      const deadline = signal ?? AbortSignal.timeout(30_000);
      if (keys.length - i === 1) return this.delete(keys[i], deadline);
      const end = Math.min(i + S3_DELETE_LIMIT, keys.length);
      const Objects = [], singles = [];
      for (let j = i; j < end; j++) {
        if (INVALID_XML.test(keys[j])) singles.push(keys[j]);
        else Objects.push({ Key: this.prefix + keys[j] });
      }
      if (Objects.length < 2) {
        await deleteIndividually(this, keys.slice(i, end), signal);
        continue;
      }
      let reply;
      try {
        reply = await this.send('DeleteObjectsCommand', { Delete: { Objects, Quiet: true } }, deadline);
      } catch (error) {
        const status = (error as { $metadata?: { httpStatusCode?: number } })?.$metadata?.httpStatusCode;
        if (status !== 405 && status !== 501) throw error;
        // Earlier batches are complete. Replay only this batch and the remaining keys.
        return deleteIndividually(this, keys, signal, i);
      }
      // A successful HTTP response may still report failed keys.
      if (reply.Errors?.length) throw new Error('S3 delete failed: ' + reply.Errors[0].Code);
      if (singles.length) await deleteIndividually(this, singles, signal);
    }
  }
}

// 64-bit fingerprints of ready-index members, mapped to the object that saved each one.
let ha = 0, hb = 0;
function hash(bytes: Buffer, start: number, end: number) {
  let a = 0x811c9dc5, b = end - start;
  for (let i = start; i < end; i++) {
    const c = bytes[i];
    a = Math.imul(a ^ c, 0x01000193);
    b = Math.imul(b ^ c, 0x5bd1e995);
    b ^= b >>> 15;
  }
  ha = a | 0;
  hb = b | 0;
}

class Fingerprints {
  private keys = new Int32Array(2048);
  private values = new Uint32Array(1024);
  private size = 0;

  private slot(a: number, b: number) {
    const mask = this.values.length - 1;
    let i = (a ^ Math.imul(b, 0x9e3779b1)) & mask;
    while (this.values[i] && (this.keys[2 * i] !== a || this.keys[2 * i + 1] !== b)) i = (i + 1) & mask;
    return i;
  }

  get(a: number, b: number) { return this.values[this.slot(a, b)]; }

  set(a: number, b: number, value: number) {
    if ((this.size + 1) * 4 > this.values.length * 3) {
      const { keys, values } = this;
      this.keys = new Int32Array(keys.length * 2);
      this.values = new Uint32Array(values.length * 2);
      this.size = 0;
      for (let i = 0; i < values.length; i++) if (values[i]) this.set(keys[2 * i], keys[2 * i + 1], values[i]);
    }
    const i = this.slot(a, b);
    if (!this.values[i]) this.size++;
    this.keys[2 * i] = a;
    this.keys[2 * i + 1] = b;
    this.values[i] = value;
  }
}

// Visit each newline-separated member with the end of its subscription prefix.
function walk(bytes: Buffer, visit: (start: number, end: number, base: number) => void) {
  for (let start = 0; start < bytes.length;) {
    let end = bytes.indexOf(10, start);
    if (end < 0) end = bytes.length;
    const first = bytes.indexOf(124, start);
    const second = first < 0 || first >= end ? -1 : bytes.indexOf(124, first + 1);
    let base = second < 0 || second >= end ? end : second + 1;
    if (base < end && bytes[first + 1] === 50) base = bytes.indexOf(1, base) + 1;
    visit(start, end, base);
    start = end + 1;
  }
}

type Source = [lane: string, name: string, row: string, filters: string | false] | null;

type Fetch = (keys: string[]) => Promise<(Buffer | null)[]>;

// One object under construction. Each body is fetched once, and a finished job's body is gone.
class Draft {
  readonly entries: string[] = [];
  readonly frames: string[] = [];
  readonly dues: Buffer[] = [];
  readonly bodies: Buffer[] = [];
  readonly gids: string[] = [];
  readonly marks: number[] = [];
  readonly cursors = new Map<string, string>();
  private readonly sources = new Map<string, number>();
  private readonly index = new Map<string, number>();
  private readonly lists = new Map<number, number>();
  bytes = 0;

  private source(gid: string) {
    let n = this.sources.get(gid);
    if (n === undefined) this.sources.set(gid, n = this.gids.push(gid));
    return n;
  }

  private entry(text: string) {
    this.entries.push(text);
    this.bytes += text.length;
  }

  async add(members: Buffer, lines: Buffer, packs: Buffer[], dues: Buffer[], fetch: Fetch) {
    for (const due of dues) this.dues.push(due);
    if (!members.length && !lines.length && !packs.length) return;
    const rows = lines.length ? lines.toString().split('\n') : [];
    const wanted = new Set<string>();
    const want = (key: string) => { if (!this.index.has(key)) wanted.add(key); };
    const parsed = rows.map(row => {
      const a = row.indexOf('|'), b = row.indexOf('|', a + 1);
      const key = row.slice(a + 1, b);
      want(key);
      return [row.slice(0, a), key, row.slice(b + 1)];
    });
    const frames: string[][] = [];
    for (let i = 0; i < packs.length; i += 2) {
      const desc = packs[i].toString().split('|');
      want(desc[1]);
      frames.push(desc);
    }
    // The scan already bounds the page to 1024 entries plus the tail of one
    // 64-job packet. Fetch it in one HMGET, including the final partial packet.
    if (wanted.size) {
      const keys = [...wanted];
      const found = await fetch(keys);
      for (let j = 0; j < found.length; j++) {
        const body = found[j];
        this.index.set(keys[j], body ? this.bodies.push(body) : 0);
        if (body) this.bytes += body.length;
      }
    }
    for (const [gid, key, head] of parsed) {
      const n = this.index.get(key);
      if (n) this.entry(`[${head},${n},${this.source(gid)}]`);
    }
    // Subscribers at the same offset in a frame can reference one raw ID list.
    for (let i = 0; i < frames.length; i++) {
      const [gid, key, old, width, at, ex, enc, ...kind] = frames[i];
      const n = this.index.get(key);
      if (!n) continue;
      const ids = packs[2 * i + 1];
      const suffix = n * 64 + Number(old);
      let list = this.lists.get(suffix);
      if (!list || !this.bodies[list - 1].equals(ids)) {
        this.lists.set(suffix, list = this.bodies.push(ids));
        this.bytes += ids.length;
      }
      const text = `[${n},${this.source(gid)},${list},${width},${old},${at},${ex},${enc},${kind.join('|')}]`;
      this.frames.push(text);
      this.bytes += text.length;
    }
    if (!members.length) return;
    let last = '', lastStart = 0, lastEnd = 0;
    walk(members, (start, end, base) => {
      hash(members, start, end);
      this.marks.push(ha, hb);
      const prefix = members.toString('latin1', start, base);
      if (prefix !== last && last) this.cursors.set(last, members.toString('latin1', lastStart, lastEnd));
      last = prefix;
      lastStart = start;
      lastEnd = end;
    });
    if (last) this.cursors.set(last, members.toString('latin1', lastStart, lastEnd));
  }
}

function encodeObject(shard: number, sources: Source[], draft: Draft) {
  const header = Buffer.from(`{"shard":${shard},"sources":${JSON.stringify(sources)},"sizes":${
    JSON.stringify(draft.bodies.map(b => b.length))},"entries":[${draft.entries.join(',')}],"frames":[${
    draft.frames.join(',')}]}`);
  const size = Buffer.alloc(4);
  size.writeUInt32BE(header.length);
  return Buffer.concat([MAGIC, size, header, ...draft.bodies]);
}

function objectMac(secret: Buffer, key: string, content: Uint8Array) {
  return createHmac('sha256', secret).update(key + '\0').update(content).digest();
}

function sealObject(content: Buffer, key: string, secret?: Buffer) {
  return secret ? Buffer.concat([SIGNED, objectMac(secret, key, content), content]) : content;
}

// Without a secret, signed objects are read unverified, so workers can receive the secret one by one.
function openObject(bytes: Uint8Array, key: string, secret?: Buffer): Uint8Array {
  const start = SIGNED.length + SHA256_SIZE;
  const signed = bytes.length >= start && SIGNED.equals(bytes.subarray(0, SIGNED.length));
  const content = signed ? bytes.subarray(start) : bytes;
  if (secret && !(signed && timingSafeEqual(objectMac(secret, key, content), bytes.subarray(SIGNED.length, start))))
    throw new Error('Persistence object has no valid signature');
  return content;
}

interface Pack {
  lane: string; name: string; body: number; raw: Buffer; first: number; count: number; ids: Buffer;
  at: number | false; ex: number | false; kind: string; slot: number;
}

interface SavedObject {
  sources: Source[];
  bodies: Buffer[];
  /** The separately saved jobs as JSON rows. */
  entries: Buffer;
  /** Frames stay packed. Each holds the unread suffix of one subscription's packet. */
  packs: Pack[];
  /** Slots that the frames take after those of the entries. */
  packed: number;
}

function decodeObject(bytes: Uint8Array): SavedObject {
  const data = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (data.length < MAGIC.length + 4 || !data.subarray(0, MAGIC.length).equals(MAGIC))
    throw new Error('Invalid persistence object');
  const start = MAGIC.length + 4;
  const end = start + data.readUInt32BE(MAGIC.length);
  const header = data.subarray(start, end);
  // Every SDK writes these keys in this order without spaces. Quotes inside a string are escaped.
  const from = header.indexOf('"entries":[') + 11, to = header.indexOf('],"frames":[', from);
  if (from < 11 || to < 0) throw new Error('Invalid persistence object');
  const { sources, sizes, frames } = JSON.parse(header.toString('utf8', 0, from) + header.toString('utf8', to));
  const bodies: Buffer[] = [];
  let at = end;
  for (const n of sizes) {
    bodies.push(data.subarray(at, at += n));
  }
  if (at !== data.length || !Array.isArray(sources) || !Array.isArray(frames))
    throw new Error('Invalid persistence object');
  const packs: Pack[] = [], lists = new Map<number, Buffer>();
  let packed = 0;
  for (const [body, source, list, w, first, at, ex, , kind] of frames) {
    const raw = bodies[body - 1], count = bodies[list - 1]?.length / w;
    if (!raw || (w !== 16 && w !== 36) || !Number.isInteger(count) || count < 1 || !Number.isInteger(first) || first < 0 ||
        first + count > 64 || typeof kind !== 'string') throw new Error('Invalid persistence object');
    let ids = lists.get(list);
    if (!ids) lists.set(list, ids = w === 16 ? bodies[list - 1] : packIds(idList(bodies[list - 1].toString('latin1'))));
    const s = sources[source - 1];
    if (s) packs.push({ lane: s[0], name: s[1], body, raw, first, count, ids, at, ex, kind, slot: packed });
    packed += count;
  }
  return { sources, bodies, entries: header.subarray(from, to), packs, packed };
}

function idList(text: string) {
  return Array.from({ length: text.length / 36 }, (_, i) => text.slice(36 * i, 36 * i + 36));
}

// A large object can hold tens of thousands of entries. Parse them in parts, so only a few exist at a time.
function* entryRows(text: Buffer): Generator<[unknown[], number, number]> {
  let from = 0, depth = 0, quoted = false;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (c === 34) quoted = !quoted;
    else if (quoted) i += +(c === 92);
    else if (c === 91) depth++;
    else if (c === 93) depth--;
    else if (c === 44 && !depth && i - from >= 65536) {
      yield* JSON.parse('[' + text.toString('utf8', from, i) + ']');
      from = i + 1;
    }
  }
  yield* JSON.parse('[' + text.toString('utf8', from) + ']');
}

/** Decode the separately saved jobs one at a time, with undefined for one whose subscription is unknown. */
function* savedJobs(ctx: RestoreContext, { sources, entries, bodies }: SavedObject) {
  const codec = new PayloadCodec(), decoder = ctx.decoder ?? ctx.encoder ?? codec;
  const frames = new Map<number, Buffer[]>();
  let slot = 0;
  for (const [[id, type, at, expires, , , , , encoded, pos], body, number] of entryRows(entries)) {
    const source = sources[number - 1];
    let payload: Buffer | undefined = bodies[body - 1];
    if (typeof id !== 'string' || !UUID.test(id) || source === undefined || !payload) throw new Error('Invalid persistence object');
    if (pos !== false) {
      let parts = frames.get(body);
      if (!parts) {
        parts = unpackBodies(codec.decodeFrame(payload), true);
        // Neighbors usually share a frame.
        if (frames.size === 16) frames.delete(frames.keys().next().value!);
        frames.set(body, parts);
      }
      payload = parts[pos as number];
      if (!payload) throw new Error('Invalid persistence object');
    } else if (encoded) payload = decoder.decode(payload);
    const item: RestoreItem | undefined = source && typeof type === 'string'
      ? { id, type, at: time(at), expires: time(expires), payload, targets: [], slot } : undefined;
    yield { number, lane: source?.[0] ?? '', item };
    slot++;
  }
}

export interface RestoreContext {
  run: Run;
  encoder?: PayloadCodec;
  decoder?: PayloadCodec;
  shardCount: number;
  /** Completion grace. Packets restored under a positive grace carry digests, as published ones do. */
  grace?: number;
  report?: (error: Error) => void;
  closing?: () => boolean;
}

export interface RestoreItem {
  id: string;
  type: string;
  at: number | false;
  expires: number | false;
  payload: Uint8Array;
  /** One-based indexes into the call's subscription names. */
  targets: number[];
  slot?: number;
}

interface RestorePage {
  index: string;
  key: string;
  size: number;
  /** The lease token of a recovery. */
  recover?: string;
  /** During a recovery, a bit for each restored slot of every object. */
  marks?: Map<string, Buffer>;
}

function isMarked({ key, marks }: RestorePage, slot: number, count: number) {
  const map = marks?.get(key);
  if (!map) return false;
  for (let i = slot; i < slot + count; i++) if (!(map[i >> 3] & 1 << (i & 7))) return false;
  return true;
}

function mark({ marks }: RestorePage, key: string, slot: number, count: number) {
  const map = marks?.get(key);
  // An object that an earlier version finished takes no marks.
  if (map && !isFinished(map)) for (let i = slot; i < slot + count; i++) map[i >> 3] |= 1 << (i & 7);
}

const isFinished = (map: Buffer) => map.length === 1 && map[0] === 0x2b; // '+'

function time(value: unknown): number | false {
  if (typeof value === 'number' && Number.isSafeInteger(value)) return value;
  const ms = typeof value === 'string' ? Date.parse(value) : NaN;
  return Number.isSafeInteger(ms) ? ms : false;
}

/**
 * Restore jobs under their original IDs. With a page, each item applies once.
 * Statuses: 0 present, 1 restored, 2 busy, 3 no subscription, 4 expired, 5 conflicting ID, 6 lane closed.
 * Undefined means the page is already finished, or that a recovery lost its shard.
 */
export async function restoreItems(ctx: RestoreContext, shard: number, lane: string, names: string[],
  items: RestoreItem[], page?: RestorePage, front?: { due?: number }) {
  const statuses: number[] = [];
  const batches = new Map<number, number[]>();
  for (let i = 0; i < items.length; i++) {
    if (page && isMarked(page, items[i].slot!, 1)) continue;
    const to = ctx.shardCount > 1 ? owner(items[i].id, ctx.shardCount) : shard;
    let list = batches.get(to);
    if (!list) batches.set(to, list = []);
    list.push(i);
  }
  for (const [to, indexes] of batches) {
    // A reshard moves ID ownership. Those items cannot share the page's progress map.
    const local = to === shard && page;
    for (let first = 0; first < indexes.length;) {
      const args: unknown[][] = [];
      const bodies: Buffer[] = [];
      const batch = first;
      let bytes = 0;
      for (; first < indexes.length && args.length < 256 && bytes < 4 * MIB; first++) {
        const item = items[indexes[first]];
        const raw = Buffer.isBuffer(item.payload) ? item.payload :
          Buffer.from(item.payload.buffer, item.payload.byteOffset, item.payload.byteLength);
        const wire = ctx.encoder?.encode(raw) ?? raw;
        args.push([item.id, eventSignature(lane + '|' + signedType(item.type) + '|' + item.at + '|', raw), item.type,
          item.at, item.expires, wire !== raw, item.targets, local ? item.slot ?? false : false]);
        bodies.push(wire);
        bytes += wire.length;
      }
      const reply: (number | null)[] = await ctx.run('e:restore', {
        shard: to, lane, names, items: args, page: local ? page.key : undefined, size: local ? page.size : undefined,
        front: !!front, due: front?.due, recover: page?.recover,
      }, bodies, local ? [page.index] : []);
      if (!reply.length) return undefined;
      const due = reply.pop();
      if (front && typeof due === 'number') front.due = due;
      for (let j = 0; j < reply.length; j++) {
        const i = indexes[batch + j];
        statuses[i] = reply[j]!;
        if (local && reply[j] !== 2) mark(page, page.key, items[i].slot!, 1);
      }
    }
  }
  return statuses;
}

function groupOptions(row: any, filters: string | false) {
  return {
    filters: filters ? JSON.parse(filters) : row.filters ?? ['*'],
    ackTimeoutMs: row.ackTimeoutMs, maxRetries: row.maxRetries, retryDelayMs: row.retryDelayMs,
    retryMaxMs: row.retryMaxMs, required: row.required,
    capacity: row.capacity === false || row.capacity == null ? null : BigInt(row.capacity), windowSeconds: row.seconds,
  };
}

async function ensureSubscriptions(run: Run, sources: Source[], ensured: Set<string>) {
  for (const source of sources) {
    if (!source || ensured.has(source[0] + '|' + source[1])) continue;
    ensured.add(source[0] + '|' + source[1]);
    const [lane, name, row, filters] = source;
    try {
      await run('e:create', consumerArgs(BigInt(lane), name, groupOptions(JSON.parse(row), filters)));
    } catch (error) {
      if (!/already has/.test(String((error as Error)?.message))) throw error;
    }
  }
}

/** Check that every payload decodes. Returns the four ID words and the source of each separately saved job. */
function checkObject(ctx: RestoreContext, object: SavedObject) {
  const counts = new Map<number, number>();
  const codec = new PayloadCodec();
  for (const { body, raw, first, count } of object.packs) {
    let n = counts.get(body);
    if (!n) counts.set(body, n = countBodies(codec.decodeFrame(raw)));
    if (first + count !== n) throw new Error('Invalid persistence object');
  }
  let jobs = new Uint32Array(5 * 1024), size = 0;
  for (const { number, item } of savedJobs(ctx, object)) {
    if (5 * size === jobs.length) {
      const all = new Uint32Array(2 * jobs.length);
      all.set(jobs);
      jobs = all;
    }
    // A skipped job still takes a slot.
    if (item) {
      textKey(item.id, number);
      jobs.set(key, 5 * size);
    }
    size++;
  }
  return jobs.subarray(0, 5 * size);
}

// The ID that IdMap reads and writes: its four words and a scope.
const key = new Uint32Array(5);
const KEY_WORDS = 6;
const BLOCK = 8192;

function textKey(id: string, scope: number) {
  uuidWords(id, key);
  key[4] = scope;
}

function rawKey(ids: Buffer, i: number, scope: number) {
  for (let j = 0; j < 4; j++) key[j] = ids.readUInt32BE(16 * i + 4 * j);
  key[4] = scope;
}

function keyHash(words: Uint32Array, at: number) {
  let h = 0;
  for (let i = at; i < at + 5; i++) {
    h = Math.imul(h ^ words[i], 0x5bd1e995);
    h ^= h >>> 15;
  }
  return h;
}

/** Integers by scoped ID, for a shard with millions of waiting jobs. An entry takes about 30 bytes. */
class IdMap {
  // Each entry holds a key and its value. Growing copies only the index.
  private readonly blocks: Uint32Array[] = [];
  private index = new Uint32Array(1024);
  private size = 0;

  private find() {
    const { blocks, index } = this, mask = index.length - 1;
    for (let i = keyHash(key, 0) & mask; ; i = (i + 1) & mask) {
      const n = index[i] - 1;
      if (n < 0) return i;
      const block = blocks[Math.floor(n / BLOCK)], at = n % BLOCK * KEY_WORDS;
      if (block[at] === key[0] && block[at + 1] === key[1] && block[at + 2] === key[2] && block[at + 3] === key[3] &&
          block[at + 4] === key[4]) return i;
    }
  }

  /** The value of the current key, or 0. */
  get() {
    const n = this.index[this.find()] - 1;
    return n < 0 ? 0 : this.blocks[Math.floor(n / BLOCK)][n % BLOCK * KEY_WORDS + 5];
  }

  set(value: number) {
    const i = this.find();
    let n = this.index[i] - 1;
    if (n < 0) {
      n = this.size++;
      this.index[i] = this.size;
      if (n % BLOCK === 0) this.blocks.push(new Uint32Array(BLOCK * KEY_WORDS));
      this.blocks[Math.floor(n / BLOCK)].set(key, n % BLOCK * KEY_WORDS);
    }
    this.blocks[Math.floor(n / BLOCK)][n % BLOCK * KEY_WORDS + 5] = value;
    if (this.size * 4 > this.index.length * 3) this.grow();
  }

  private grow() {
    const index = this.index = new Uint32Array(this.index.length * 2), mask = index.length - 1;
    for (let n = 0; n < this.size; n++) {
      let i = keyHash(this.blocks[Math.floor(n / BLOCK)], n % BLOCK * KEY_WORDS) & mask;
      while (index[i]) i = (i + 1) & mask;
      index[i] = n + 1;
    }
  }
}

/** Subscriptions that saved one job. Jobs with the same subscriptions share an entry. */
interface Audience { names: string[]; waiting: string[]; next: Map<string, number> }
interface Copy { name: string; object: string; slot: number; count: number }
const COPY_WORDS = 5;
const TAKEN = 1;

/**
 * Every saved copy of every job, found before any is restored. The first copy of a separately saved job restores
 * it for all its subscriptions. A packet is known by its last ID. The object holding its longest suffix restores
 * it for every subscription and marks each copy, so no other object restores it again.
 */
class Plan {
  readonly sizes = new Map<string, number>();
  private readonly objects: string[] = [];
  private readonly names: string[] = [];
  private readonly numbers = new Map<string, number>();
  private readonly lanes = new Map<string, number>();
  // A lane's number scopes its separate jobs. Scope 0 holds packets.
  private readonly ids = new IdMap();
  private readonly audiences: Audience[] = Array.from({ length: 2 }, () => ({ names: [], waiting: [], next: new Map() }));
  // Name, object, slot, count and the packet's previous copy.
  private copies = new Uint32Array(COPY_WORDS * 256);
  private copied = 0;

  /** With finished, an earlier version already restored everything in this object. */
  add(object: string, { sources, packs, packed }: SavedObject, jobs: Uint32Array, finished: boolean) {
    const entries = jobs.length / 5;
    this.sizes.set(object, entries + packed);
    this.objects.push(object);
    for (let i = 0; i < jobs.length; i += 5) {
      if (!jobs[i + 4]) continue;
      const [lane, name] = sources[jobs[i + 4] - 1]!;
      for (let j = 0; j < 4; j++) key[j] = jobs[i + j];
      key[4] = position(this.lanes, lane);
      this.join(name, finished);
    }
    for (const { lane, name, ids, count, slot } of packs) {
      for (let i = 0; finished && i < count; i++) {
        rawKey(ids, i, position(this.lanes, lane));
        this.join(name, true);
      }
      const number = position(this.numbers, name), at = COPY_WORDS * this.copied++;
      this.names[number - 1] = name;
      if (at === this.copies.length) {
        const { copies } = this;
        this.copies = new Uint32Array(2 * at);
        this.copies.set(copies);
      }
      rawKey(ids, count - 1, 0);
      this.copies.set([number, this.objects.length, entries + slot, finished ? NONE : count, this.ids.get()], at);
      this.ids.set(this.copied);
    }
  }

  private join(name: string, finished: boolean) {
    const { names, waiting, next } = this.audiences[this.ids.get()];
    if (names.includes(name)) return;
    const step = (finished ? '+' : '-') + name;
    let to = next.get(step);
    if (to === undefined) {
      to = this.audiences.push({ names: [...names, name], waiting: finished ? waiting : [...waiting, name], next: new Map() }) - 1;
      next.set(step, to);
    }
    this.ids.set(to);
  }

  /** The number of a lane with separately saved jobs. */
  scope(lane: string) { return this.lanes.get(lane); }

  /** Subscriptions whose separate copies of the current key are not back yet. */
  waiting() { return this.audiences[this.ids.get()].waiting; }

  /** The same, for the caller to restore. A later copy finds none. */
  take() {
    const waiting = this.waiting();
    if (waiting.length) this.ids.set(TAKEN);
    return waiting;
  }

  /** A packet's copies in saved order. */
  packet({ ids, count }: Pack) {
    const found: Copy[] = [];
    rawKey(ids, count - 1, 0);
    for (let n = this.ids.get(); n;) {
      const at = COPY_WORDS * (n - 1);
      found.push({ name: this.names[this.copies[at] - 1], object: this.objects[this.copies[at + 1] - 1],
        slot: this.copies[at + 2], count: this.copies[at + 3] });
      n = this.copies[at + 4];
    }
    return found.reverse();
  }
}

function position(names: Map<string, number>, name: string) {
  let n = names.get(name);
  if (!n) names.set(name, n = names.size + 1);
  return n;
}

/** Jobs of one object that go back one by one, sent in parts so that their payloads never pile up. */
class Separate {
  private readonly lanes = new Map<string, { names: Map<string, number>; items: RestoreItem[] }>();
  private count = 0;
  private bytes = 0;

  constructor(private readonly ctx: RestoreContext, private readonly shard: number, private readonly page: RestorePage) {}

  /** Returns whether the caller should send now. */
  add(lane: string, item: RestoreItem, waiting: string[]) {
    let batch = this.lanes.get(lane);
    if (!batch) this.lanes.set(lane, batch = { names: new Map(), items: [] });
    for (const name of waiting) item.targets.push(position(batch.names, name));
    batch.items.push(item);
    this.bytes += item.payload.length;
    return ++this.count >= 4096 || this.bytes >= 4 * MIB;
  }

  async send() {
    for (const [lane, { names, items }] of this.lanes)
      await restoreItems(this.ctx, this.shard, lane, [...names.keys()], items, this.page);
    this.lanes.clear();
    this.count = this.bytes = 0;
  }
}

/** Restore the separately saved jobs of one object that no packet or earlier object restored. */
async function restoreJobs(ctx: RestoreContext, shard: number, page: RestorePage, object: SavedObject, plan: Plan) {
  const separate = new Separate(ctx, shard, page);
  for (const { lane, item } of savedJobs(ctx, object)) {
    if (!item) continue;
    textKey(item.id, plan.scope(lane)!);
    const waiting = plan.take();
    if (waiting.length && separate.add(lane, item, waiting)) await separate.send();
  }
  await separate.send();
}

/** A run of packet positions for the subscriptions that have not read it, with the saved slots it covers. */
interface Segment { pack: Pack; from: number; to: number; names: string[]; marks: [string, number, number][]; slot: number }

function segmentIds({ pack, from, to }: Segment) {
  return idList(unpackIds(pack.ids.subarray(16 * (from - pack.first), 16 * (to - pack.first))));
}

/**
 * Restore saved frames as packets. Subscriptions at different offsets split a packet into segments,
 * so no ID lands in two packets. A packet cannot take another delivery of its jobs, so a job that
 * another subscription saved separately stays out of it. A declined call restores its jobs one by one.
 */
async function restorePacks(ctx: RestoreContext, shard: number, page: RestorePage, { packs }: SavedObject, plan: Plan) {
  const calls = new Map<string, Segment[]>();
  const fallback: Segment[] = [];
  for (const packed of Map.groupBy(packs, p => p.body).values()) {
    packed.sort((a, b) => a.first - b.first);
    const head = packed[0], n = head.first + head.count, copies = plan.packet(head);
    const longest = copies.reduce((a, b) => b.count > a.count ? b : a);
    if (longest.object !== page.key || longest.count !== head.count) continue;
    // Every saved suffix must be the tail of the longest one.
    const same = packed.every(p => p.lane === head.lane && p.kind === head.kind && p.at === head.at && p.ex === head.ex &&
      (p.ids === head.ids || p.ids.equals(head.ids.subarray(-16 * p.count))));
    let owned = true;
    for (let i = 0; ctx.shardCount > 1 && i < head.count; i++)
      owned &&= head.ids.readUInt32BE(16 * i + 12) % ctx.shardCount === shard;
    const targets = new Map<string, number>();
    for (const { name, count } of copies) targets.set(name, Math.min(targets.get(name) ?? n, n - count));
    const firsts = [...new Set(targets.values())].sort((a, b) => a - b);
    const scope = plan.scope(head.lane);
    for (let i = 0; i < firsts.length; i++) {
      const from = firsts[i], to = firsts[i + 1] ?? n;
      const names = [...targets].filter(([, first]) => first <= from).map(([name]) => name);
      const add = (from: number, to: number, packed: boolean) => {
        const marks: [string, number, number][] = [];
        for (const { object, slot, count } of copies) {
          const start = Math.max(from, n - count);
          if (start < to) marks.push([object, slot + start - (n - count), to - start]);
        }
        // This object's copy holds the whole segment.
        const slot = marks.find(([object, , count]) => object === page.key && count === to - from)![1];
        if (packed && isMarked(page, slot, to - from)) return;
        const segment = { pack: head, from, to, names, marks, slot };
        if (!packed) {
          fallback.push(segment);
          return;
        }
        const call = JSON.stringify([head.lane, head.kind, head.at, names]);
        let list = calls.get(call);
        if (!list) calls.set(call, list = []);
        list.push(segment);
      };
      let start = from;
      for (let pos = from; scope && pos < to; pos++) {
        rawKey(head.ids, pos - head.first, scope);
        if (!plan.waiting().length) continue;
        if (start < pos) add(start, pos, same && owned);
        add(pos, pos + 1, false);
        start = pos + 1;
      }
      if (start < to) add(start, to, same && owned);
    }
  }
  const codec = new PayloadCodec();
  let opened: Pack | undefined, plain: Buffer;
  const open = (pack: Pack) => {
    if (pack !== opened) plain = codec.decodeFrame(pack.raw);
    opened = pack;
    return plain;
  };
  for (const segments of calls.values()) {
    for (let i = 0; i < segments.length;) {
      const batch: Segment[] = [];
      let ids = 0, bytes = 0;
      for (; i < segments.length && batch.length < 96 && bytes < 4 * MIB; i++) {
        const size = segments[i].to - segments[i].from;
        if (ids + size > 1000) break;
        batch.push(segments[i]);
        ids += size;
        bytes += segments[i].pack.raw.length;
      }
      const { lane, kind, at } = batch[0].pack;
      // A partly read packet gets a new frame holding only its unread payloads.
      const frames: Buffer[] = [];
      const bodies = batch.map(({ pack, from, to }) => {
        const whole = from === 0 && to === pack.first + pack.count;
        if (whole && !ctx.grace) return pack.raw;
        const frame = whole ? open(pack) : byteaArray(unpackBodies(open(pack)).slice(from, to));
        frames.push(frame);
        return whole ? pack.raw : codec.rawFrame(frame);
      });
      let signatures: Buffer | undefined;
      if (ctx.grace) {
        const prefix = Buffer.from(lane + '|' + signedType(kind) + '|' + at + '|');
        if (native?.sha256Frames && prefix.length <= 192)
          signatures = native.sha256Frames(ids, true, prefix, ...frames);
        else {
          const seed = createHash('sha256').update(prefix);
          signatures = Buffer.allocUnsafe(ids * SHA256_SIZE);
          let offset = 0;
          for (const frame of frames) for (const part of unpackBodies(frame)) {
            seed.copy().update(part).digest().copy(signatures, offset);
            offset += SHA256_SIZE;
          }
        }
      }
      const pages = new Map<string, number[]>([[page.key, []]]);
      for (const { marks } of batch) {
        for (const [object, start, count] of marks) {
          let slots = pages.get(object);
          if (!slots) pages.set(object, slots = []);
          slots.push(start, count);
        }
      }
      const reply = await ctx.run('e:pack', {
        shard, lane, kind, at, signatures,
        ids: batch.flatMap(segmentIds),
        frames: batch.map(({ from, to }) => [randomUUID(), to - from]),
        restore: { token: page.recover, names: batch[0].names, expires: batch.map(s => s.pack.ex),
          pages: [...pages].map(([key, slots]) => [key, plan.sizes.get(key), slots]) },
      }, bodies, [page.index]);
      if (reply !== 1 && reply !== 3) fallback.push(...batch);
      else for (const { marks } of batch) for (const copy of marks) mark(page, ...copy);
    }
  }
  // Declined segments go item by item, which handles existing IDs, closed lanes and other shards.
  const separate = new Separate(ctx, shard, page);
  for (const segment of fallback) {
    // Only this object's copy can be marked here.
    const { pack, from, names, slot } = segment;
    const scope = plan.scope(pack.lane), parts = unpackBodies(open(pack));
    for (const [i, id] of segmentIds(segment).entries()) {
      if (scope) textKey(id, scope);
      const waiting = scope ? [...new Set([...names, ...plan.take()])] : names;
      if (separate.add(pack.lane, { id, type: pack.kind, at: pack.at, expires: pack.ex, payload: parts[from + i],
        targets: [], slot: slot + i }, waiting)) await separate.send();
    }
  }
  await separate.send();
}

/** Drop the receipts of archived pages. The pages stay in the archive. */
export async function forgetPages(ctx: RestoreContext, shard: number, lane: string, name: string) {
  const id = 'p:' + lane + ':' + name;
  await ctx.run('p:pages', { shard, id, forget: true }, [], ['archived:' + id, 'restoring:' + id, 'restores', 'fair', 'fairKeys']);
}

// Only the built-in S3 sink opts into concurrent reads. Restore still commits
// in receipt order, including when a later response fails before an earlier one.
async function* readPages(sink: ArchiveSink, pages: Buffer[]) {
  for (let i = 0; i < pages.length;) {
    const batch: { page: string; receipt: ArchiveReceipt }[] = [];
    while (i < pages.length && batch.length < S3_READS) {
      const page = pages[i].toString();
      const receipt = JSON.parse(page) as ArchiveReceipt;
      const small = sink instanceof S3ArchiveSink && smallObject(receipt.length);
      if (!small && batch.length) break;
      batch.push({ page, receipt });
      i++;
      if (!small) break;
    }
    const reads = await Promise.allSettled(batch.map(async ({ receipt }) =>
      sink.readPage!(receipt, AbortSignal.timeout(60_000))));
    for (let j = 0; j < batch.length; j++) yield { page: batch[j].page, read: reads[j] };
  }
}

/** Restore archived pages of one paused subscription in commit order. */
export async function restorePages(ctx: RestoreContext, sink: ArchiveSink, shard: number, lane: string, name: string,
  start: boolean): Promise<RestoreResult> {
  if (typeof sink.readPage !== 'function') throw new TypeError('Archive restore requires a sink with readPage');
  const id = 'p:' + lane + ':' + name;
  const indexes = ['archived:' + id, 'restoring:' + id, 'restores'];
  const front: { due?: number } = {};
  const result = { restored: 0, pending: 0 };
  let offset = 0;
  let done: string[] = [];
  for (;;) {
    const pages: Buffer[] = await ctx.run('p:pages', { shard, id, lane, name, offset, start, done }, [], indexes);
    done = [];
    // Another worker's timer continues a restore that nobody waits for.
    if (!pages.length || (!start && ctx.closing?.())) return result;
    for await (const { page, read } of readPages(sink, pages)) {
      let bytes: Uint8Array | undefined;
      if (read.status === 'fulfilled') bytes = read.value;
      else {
        const error = read.reason;
        // Leave transient read failures pending for the next restore attempt.
        if (!(error instanceof ArchiveIntegrityError)) throw error;
        ctx.report?.(new Error('Skipped damaged archive page ' + page, { cause: error }));
      }
      let left = 0, items: RestoreItem[] | undefined, slot = 0;
      if (bytes) try {
        const archive = await decodeArchivePage(bytes, sink.maxPageBytes);
        items = [];
        for (const record of archive.records) {
          const source = record.source ?? archive.source;
          const m = record.metadata ?? {};
          if (source.kind === 'group' && source.queue === lane && source.group === name && typeof m.type === 'string')
            items.push({ id: record.id, type: m.type, at: time(m.scheduledAt), expires: time(m.expiresAt),
              payload: record.payload, targets: [1], slot });
          slot++;
        }
      } catch (error) {
        // A reader can have a smaller limit than the original writer. Keep the receipt for retry.
        if (error instanceof ArchivePageLimitError) throw error;
        // Retrying cannot repair a damaged page. Report it and restore the rest.
        ctx.report?.(new Error('Skipped damaged archive page ' + page, { cause: error }));
        items = undefined;
      }
      if (items) {
        const statuses = await restoreItems(ctx, shard, lane, [name], items,
          { index: indexes[1], key: page, size: slot }, front);
        for (const s of statuses ?? []) {
          if (s === 1) result.restored++;
          else if (s === 2) left++;
        }
      }
      if (left) {
        result.pending += left;
        offset++;
      } else done.push(page);
    }
  }
}

interface Settings extends NonNullable<ReturnType<typeof persistenceOptions>> {
  namespace: string;
  report: (error: Error) => void;
}

// Save ready jobs older than the age limit for one logical shard.
class ShardPersister {
  private readonly token = randomUUID();
  private readonly prefix: string;
  private held = false;
  private epoch = '';
  private started = 0;
  private seq = 0;
  private table = new Fingerprints();
  private readonly objects = new Map<number, string>();
  private cursors = new Map<string, string>();
  // When each subscription's next member turns old. Discovery finds the rest at least once per age.
  private readonly dues = new Map<string, number>();
  // A lower bound. Moving or removing the earliest subscription may cause
  // one early check, never a late check.
  private nextProbe = Infinity;
  private discover = 0;
  private readonly sources = new Map<string, Source>();
  private names?: Map<string, [string, string]>;
  private nextSweep = 0;
  private cleanups = 0;
  private orphaned = false;
  private recovery?: string[];
  private renewAt = 0;

  constructor(private readonly ctx: RestoreContext, private readonly settings: Settings, readonly shard: number) {
    this.prefix = settings.namespace + '/' + shard + '/';
  }

  // A tick that finds nothing due sends no command. Renew the lease before it lapses.
  async renew(now = false) {
    if (!this.held || this.recovery || (!now && Date.now() < this.renewAt)) return true;
    const [granted, marker] = await this.lease();
    if (granted && marker === this.epoch) this.renewAt = Date.now() + this.settings.ttl / 3;
    else this.reset();
    return this.held;
  }

  async step(sweep: boolean) {
    if (!this.held && !await this.acquire()) return;
    try {
      if (!await this.renew()) return;
      if (this.recovery) await this.recover();
      else if (sweep || Date.now() >= this.nextSweep) await this.sweep();
      else if (Date.now() >= this.discover) await this.scan();
      else if (Date.now() >= this.nextProbe) await this.probe();
    } catch (error) {
      this.discover = 0;
      throw error;
    }
  }

  async release() {
    if (!this.held) return;
    this.reset();
    await this.ctx.run('p:lease', { shard: this.shard, token: this.token, release: true });
  }

  private reset() {
    this.held = false;
    this.epoch = '';
    this.table = new Fingerprints();
    this.objects.clear();
    this.cursors.clear();
    this.dues.clear();
    this.nextProbe = Infinity;
    this.discover = 0;
    this.sources.clear();
    this.names = undefined;
    this.recovery = undefined;
  }

  private async lease(extra: object = {}, maps?: Buffer[]): Promise<[boolean, string | false]> {
    const [granted, marker] = await this.ctx.run('p:lease',
      { shard: this.shard, token: this.token, ttl: this.settings.ttl, held: true, ...extra }, maps, maps && PROGRESS);
    return [granted === 1, marker ? marker.toString() : false];
  }

  private async acquire() {
    const [granted, marker] = await this.lease({ held: false });
    if (!granted) return false;
    // A missing marker with saved objects means the shard lost its data.
    if (!marker) {
      const keys = await this.settings.store.list(this.prefix);
      if (keys.length) {
        this.held = true;
        this.recovery = keys;
        return true;
      }
    }
    return this.begin(marker);
  }

  /** With marks, this ends a recovery. The shard must still hold everything that was restored. */
  private async begin(expect: string | false, marks?: Map<string, Buffer>) {
    const epoch = Date.now().toString(36).padStart(9, '0') + randomBytes(3).toString('hex');
    const [granted, marker] = await this.lease({ epoch, expect, fields: marks && [...marks.keys()] }, marks && [...marks.values()]);
    if (!granted || marker !== epoch) return false;
    this.held = true;
    this.epoch = epoch;
    this.started = Date.now();
    this.seq = 0;
    this.renewAt = this.started + this.settings.ttl / 3;
    // Older epochs stay until this one has saved everything old enough.
    this.cleanups = expect || marks ? 2 : 0;
    this.nextSweep = this.started + this.settings.sweep;
    return true;
  }

  private async recover() {
    const { store, secret } = this.settings;
    const keys = this.recovery!;
    const states: Buffer[] = await this.ctx.run('p:progress', { shard: this.shard, fields: keys }, [], PROGRESS);
    const marks = new Map(keys.map((key, i) => [key, states[i]]));
    const left = keys.filter(key => !isFinished(marks.get(key)!));
    // Only an earlier version finishes one object before the others. Plan what it restored first.
    const finished = left.length ? keys.length - left.length : 0;
    const order = finished ? [...keys.filter(key => isFinished(marks.get(key)!)), ...left] : left;
    // A job's subscriptions can be saved in different objects. Find every copy before restoring any.
    const plan = new Plan(), ensured = new Set<string>(), cached = new Map<string, Uint8Array>();
    const packed: string[] = [], separate: string[] = [];
    let bytesRead = 0;
    const read = (key: string) => store.get(key, AbortSignal.timeout(60_000));
    const batch = smallObjects.has(keys) ? S3_READS : 1;
    for (let i = 0; i < order.length; i += batch) {
      const [granted] = await this.lease();
      if (!granted) return this.reset();
      const reads = await Promise.allSettled(order.slice(i, i + batch).map(async key => read(key)));
      for (let j = 0; j < reads.length; j++) {
        const key = order[i + j], result = reads[j];
        if (result.status === 'rejected') throw result.reason;
        const bytes = result.value;
        if (!bytes) continue;
        let object, jobs;
        try {
          object = decodeObject(openObject(bytes, key, secret));
          jobs = checkObject(this.ctx, object);
        } catch (error) {
          // Retrying cannot repair a damaged object. Report it and restore the rest.
          this.settings.report(new Error('Skipped damaged persistence object ' + key, { cause: error }));
          continue;
        }
        plan.add(key, object, jobs, i + j < finished);
        if (i + j < finished) continue;
        const map = Buffer.alloc(Math.max(2, Math.ceil(plan.sizes.get(key)! / 8)));
        map.set(marks.get(key)!);
        marks.set(key, map);
        // A planned job can reach subscriptions listed only in a later object.
        await ensureSubscriptions(this.ctx.run, object.sources, ensured);
        if (object.packs.length) packed.push(key);
        if (jobs.length) separate.push(key);
        bytesRead += bytes.length;
        if (bytesRead <= CACHE_BYTES) cached.set(key, bytes);
        else cached.clear();
      }
    }
    for (const [list, restore] of [[packed, restorePacks], [separate, restoreJobs]] as const) {
      for (const key of list) {
        const [granted] = await this.lease();
        if (!granted) return this.reset();
        const bytes = cached.get(key) ?? await read(key);
        // Its jobs were planned from this object. Without it, their other copies need a new plan.
        if (!bytes) return this.reset();
        const page = { index: PROGRESS[0], key, size: plan.sizes.get(key)!, recover: this.token, marks };
        await restore(this.ctx, this.shard, page, decodeObject(openObject(bytes, key, secret)), plan);
      }
    }
    // Finish every object at once. A job can have copies in several, and each still needs the mark of the one restored.
    this.recovery = undefined;
    if (!await this.begin(false, marks)) this.reset();
  }

  private schedule(dues: Buffer[]) {
    for (let i = 0; i < dues.length; i += 2) {
      const base = dues[i].toString('latin1'), at = dues[i + 1].length ? Number(dues[i + 1].toString()) : NaN;
      if (at === at) {
        const next = at + this.settings.age;
        this.dues.set(base, next);
        if (next < this.nextProbe) this.nextProbe = next;
      } else this.dues.delete(base);
    }
  }

  private async page(params: object, draft: Draft): Promise<Buffer | number | null | false> {
    const reply = await this.ctx.run('p:scan', {
      shard: this.shard, token: this.token, epoch: this.epoch, age: this.settings.age, ttl: this.settings.ttl,
      entries: SCAN_ENTRIES, bytes: OBJECT_BYTES - draft.bytes, ...params,
    });
    if (reply[0] === -1) {
      this.reset();
      return false;
    }
    this.renewAt = Date.now() + this.settings.ttl / 3;
    const [after, members, lines, packs, dues] = reply;
    await draft.add(members, lines, packs, dues, keys => this.ctx.run('p:bodies', { shard: this.shard, keys }));
    return after;
  }

  // Read only the subscriptions whose next member has turned old.
  private async probe() {
    const now = Date.now();
    const bases: string[] = [];
    let next = Infinity;
    for (const [base, at] of this.dues) {
      if (at <= now) bases.push(base);
      else if (at < next) next = at;
    }
    if (!bases.length) {
      this.nextProbe = next;
      return;
    }
    let draft = new Draft();
    for (let i = 0; i < bases.length;) {
      const batch = bases.slice(i, i + 256).map(b => {
        const cursor = draft.cursors.get(b) ?? this.cursors.get(b);
        return [wire(b), cursor === undefined ? false : wire(cursor)];
      });
      const done = await this.page({ bases: batch, read: true, limit: 4096 }, draft);
      if (done === false) return;
      i += done as number;
      if (draft.bytes >= OBJECT_BYTES) {
        await this.flush(draft, this.table);
        draft = new Draft();
      }
    }
    await this.flush(draft, this.table);
    // Only advance after all pages and uploads succeeded. The server may
    // have moved or removed any of the subscriptions that were just due.
    for (const base of bases) next = Math.min(next, this.dues.get(base) ?? Infinity);
    this.nextProbe = next;
  }

  // Visit every subscription with ready jobs and save members that became old since its cursor.
  private async scan() {
    const started = Date.now();
    const sorted = [...this.cursors.keys()].sort();
    let from = '', at = 0;
    let draft = new Draft();
    for (;;) {
      const cursors: Record<string, string> = {};
      const stop = Math.min(sorted.length, at + 512);
      for (let i = at; i < stop; i++) cursors[wire(sorted[i])] = wire(this.cursors.get(sorted[i])!);
      const reply = await this.page({
        from: wire(from), cursors, upto: stop < sorted.length ? wire(sorted[stop - 1]) : undefined, read: true, limit: 4096, steps: 1024,
      }, draft);
      if (reply === false) return;
      const after = reply ? (reply as Buffer).toString('latin1') : null;
      if (draft.bytes >= OBJECT_BYTES) {
        await this.flush(draft, this.table);
        draft = new Draft();
      }
      if (after === null) break;
      // No progress means every base up to the window's end is empty. Move the window.
      if (after === from) {
        at = stop;
        continue;
      }
      from = after;
      const key = from.endsWith('~') ? from : BASE.exec(from)?.[0] ?? from;
      while (at < sorted.length && sorted[at] < key) at++;
    }
    await this.flush(draft, this.table);
    this.discover = started + this.settings.age;
  }

  // Write one object, then record its members. A failed write leaves cursors and dues unchanged.
  private async flush(draft: Draft, table: Fingerprints, live?: Set<number>) {
    let n = NONE;
    if (draft.entries.length || draft.frames.length) {
      const sources = await this.resolve(draft.gids);
      const key = this.prefix + this.epoch + '/' + String(++this.seq).padStart(10, '0');
      try {
        const { store, secret } = this.settings;
        await store.put(key, sealObject(encodeObject(this.shard, sources, draft), key, secret), AbortSignal.timeout(60_000));
      } catch (error) {
        this.orphaned = true;
        throw error;
      }
      n = this.seq;
      this.objects.set(n, key);
      live?.add(n);
    }
    const marks = draft.marks;
    for (let i = 0; i < marks.length; i += 2) table.set(marks[i], marks[i + 1], n);
    if (table !== this.table) return;
    for (const [base, member] of draft.cursors) this.cursors.set(base, member);
    this.schedule(draft.dues);
  }

  private async resolve(gids: string[]): Promise<Source[]> {
    const missing = gids.filter(gid => !this.sources.has(gid));
    if (missing.length) {
      const rows: [Buffer | null, Buffer | null][] = await this.ctx.run('p:sources', { shard: this.shard, gids: missing });
      for (let i = 0; i < missing.length; i++) {
        const [raw, filters] = rows[i];
        const row = raw && JSON.parse(raw.toString());
        let lane: string | undefined = row?.lane;
        if (row && lane === undefined) {
          if (!this.names?.has(missing[i])) await this.loadNames();
          lane = this.names!.get(missing[i])?.[0];
        }
        this.sources.set(missing[i], row && lane !== undefined && row.name
          ? [lane, row.name, raw!.toString(), filters ? filters.toString() : false] : null);
      }
    }
    return gids.map(gid => this.sources.get(gid)!);
  }

  // Subscriptions created before lanes were stored in their rows.
  private async loadNames() {
    const names = new Map<string, [string, string]>();
    let cursor = '0';
    do {
      const [next, flat]: [Buffer, Buffer[]] = await this.ctx.run('p:names', { shard: this.shard, cursor });
      cursor = next.toString();
      for (let i = 0; i < flat.length; i += 2) {
        const field = flat[i].toString();
        const split = field.indexOf(':', 2);
        names.set(flat[i + 1].toString(), [field.slice(2, split), field.slice(split + 1)]);
      }
    } while (cursor !== '0');
    this.names = names;
  }

  // Reconcile every old member: save stragglers, then delete objects with no live member.
  private async sweep() {
    const started = Date.now();
    const table = new Fingerprints();
    const cursors = new Map<string, string>();
    const live = new Set<number>();
    let stray: string[] = [];
    let from = '';
    let draft = new Draft();
    for (;;) {
      const reply = await this.ctx.run('p:scan', {
        shard: this.shard, token: this.token, epoch: this.epoch, age: this.settings.age,
        ttl: this.settings.ttl, from: wire(from), limit: 8192, steps: 2048, entries: 1,
      });
      if (reply[0] === -1) return this.reset();
      const [after, members, , , dues] = reply as [Buffer | null, Buffer, Buffer, Buffer[], Buffer[]];
      this.schedule(dues);
      let last = '', lastStart = 0, lastEnd = 0;
      walk(members, (start, end, base) => {
        hash(members, start, end);
        const n = this.table.get(ha, hb);
        if (n) {
          table.set(ha, hb, n);
          live.add(n);
        } else stray.push(members.toString('latin1', start, end));
        const prefix = members.toString('latin1', start, base);
        if (prefix !== last && last) cursors.set(last, members.toString('latin1', lastStart, lastEnd));
        last = prefix;
        lastStart = start;
        lastEnd = end;
      });
      if (last) cursors.set(last, members.toString('latin1', lastStart, lastEnd));
      if (stray.length >= 1024 || !after) {
        // Strays share objects up to the size limit.
        while (stray.length) {
          const read = draft.marks.length;
          if (await this.page({ members: stray.slice(0, 4096).map(wire) }, draft) === false) return;
          stray = stray.slice((draft.marks.length - read) / 2);
          if (draft.bytes >= OBJECT_BYTES) {
            await this.flush(draft, table, live);
            draft = new Draft();
          }
        }
      }
      if (!after) break;
      from = after.toString('latin1');
    }
    await this.flush(draft, table, live);
    this.table = table;
    this.cursors = cursors;
    this.discover = started + this.settings.age;
    this.nextSweep = Date.now() + Math.max(this.settings.sweep, 10 * (Date.now() - started));
    const dead = [...this.objects].filter(([n]) => !live.has(n));
    // This sweep may have moved their jobs to newer objects. A recovery that began meanwhile does not know those.
    if (dead.length && !await this.renew(true)) return;
    // A failed delete keeps the rest listed, so the next sweep retries them.
    await this.remove(dead.map(([, key]) => key));
    for (const [n] of dead) this.objects.delete(n);
    const aged = this.cleanups > 0 && started >= this.started + this.settings.age;
    if (aged || this.orphaned) {
      // Keys listed while this epoch still holds the marker cannot belong to a later epoch.
      const keys = await this.settings.store.list(this.prefix);
      if (!await this.renew(true)) return;
      const mine = new Set(this.objects.values()), own = this.prefix + this.epoch + '/';
      // Older epochs go only after this one has saved every job they hold.
      await this.remove(keys.filter(key => !mine.has(key) && (aged || key.startsWith(own))));
      this.orphaned = false;
      if (aged && !--this.cleanups) {
        await this.ctx.run('p:progress', { shard: this.shard, epoch: this.epoch, clear: true }, [], PROGRESS);
      }
    }
    this.sources.clear();
    this.names = undefined;
  }

  private async remove(keys: string[]) {
    const { store } = this.settings;
    if (store instanceof S3PersistenceStore && keys.length > 1) return store.deleteMany(keys);
    return deleteIndividually(store, keys);
  }
}

export class PersistenceWorker {
  private readonly shards = new Map<number, ShardPersister>();
  private readonly stopped = new AbortController();
  private chain = Promise.resolve();
  private loop?: Promise<void>;

  constructor(private readonly ctx: RestoreContext, private readonly settings: Settings,
    private readonly assigned: () => number[]) {}

  start(track: (promise: Promise<void>) => void) {
    track(this.loop ??= this.run());
  }

  stop() { this.stopped.abort(); }

  /** One pass over the assigned shards. Passes never overlap. */
  pass(sweep = false): Promise<void> {
    const pass = this.chain.then(() => this.once(sweep));
    this.chain = pass.catch(() => {});
    return pass;
  }

  private async once(sweep: boolean) {
    const assigned = new Set(this.stopped.signal.aborted ? [] : this.assigned());
    const errors: unknown[] = [];
    for (const [shard, persister] of this.shards) {
      if (assigned.has(shard)) continue;
      this.shards.delete(shard);
      await persister.release().catch(error => errors.push(error));
    }
    // A long step on one shard must not let the others lapse.
    for (const shard of assigned) await this.shards.get(shard)?.renew().catch(error => errors.push(error));
    for (const shard of assigned) {
      let persister = this.shards.get(shard);
      if (!persister) this.shards.set(shard, persister = new ShardPersister(this.ctx, this.settings, shard));
      await persister.step(sweep).catch(error => errors.push(error));
    }
    if (errors.length) throw errors.length === 1 ? errors[0] : new AggregateError(errors, 'Persistence failed');
  }

  private async run() {
    const { signal } = this.stopped;
    while (!signal.aborted) {
      const started = Date.now();
      await this.pass().catch(this.settings.report);
      await delay(Math.max(0, this.settings.interval - (Date.now() - started)), undefined, { signal }).catch(() => {});
    }
    // An empty assignment releases every lease.
    await this.pass().catch(this.settings.report);
  }
}
