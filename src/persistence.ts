import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { Readable } from 'node:stream';
import { setTimeout as delay } from 'node:timers/promises';
import { ArchiveIntegrityError, readS3Bytes, S3ArchiveSink,
  type ArchiveReceipt, type ArchiveSink, type ArchiveSource } from './archive.js';
import { ArchivePageLimitError, decodeArchivePage } from './archive-format.js';
import { byteaArray, unpackBodies, unpackIds } from './arrays.js';
import { eventSignature, PayloadCodec } from './codec.js';
import { consumerArgs } from './events.js';
import { native } from './native.js';
import { SHA256_SIZE } from './signatures.js';
import { records } from './retention-data.js';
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
const S3_DELETE_LIMIT = 1000;
// XML 1.0 excludes these characters. Unicode mode accepts paired surrogates.
const INVALID_XML = /[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]/u;
// List responses already include the size. Retain a hint without keeping a second list of keys.
const smallObjects = new WeakSet<string[]>();
function smallObject(size: number | undefined) {
  return size !== undefined && Number.isSafeInteger(size) && size > 0 && size <= OBJECT_BYTES / S3_READS;
}
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const MAGIC = Buffer.from('TAMMAR-PERSIST/1\n');
const PROGRESS = ['persist:restoring'];
const NONE = 0xffffffff;
const BASE = /^\d+\|[01]\|/;

function bounded(n: number, name: string, min: number, max: number) {
  if (!Number.isSafeInteger(n) || n < min || n > max) throw new RangeError('Invalid persistence ' + name);
  return n;
}

export function persistenceOptions(options?: PersistenceOptions) {
  if (options === undefined) return undefined;
  const { store, ageMs = 60_000, intervalMs = 5_000, sweepMs = 30_000 } = options;
  if (!store || ['put', 'get', 'list', 'delete'].some(m => typeof (store as any)[m] !== 'function'))
    throw new TypeError('Expected a persistence store');
  const interval = bounded(intervalMs, 'intervalMs', 100, 3_600_000);
  return {
    store, interval,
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
      if (Body instanceof Readable) return await readS3Bytes(Body, ContentLength);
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
    visit(start, end, second < 0 || second >= end ? end : second + 1);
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

function decodeObject(bytes: Uint8Array) {
  const data = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  if (data.length < MAGIC.length + 4 || !data.subarray(0, MAGIC.length).equals(MAGIC))
    throw new Error('Invalid persistence object');
  const start = MAGIC.length + 4;
  const end = start + data.readUInt32BE(MAGIC.length);
  const header = JSON.parse(data.toString('utf8', start, end));
  const bodies: Buffer[] = [];
  let at = end;
  for (const n of header.sizes) {
    bodies.push(data.subarray(at, at += n));
  }
  if (at !== data.length || !Array.isArray(header.sources) || !Array.isArray(header.entries) || !Array.isArray(header.frames))
    throw new Error('Invalid persistence object');
  return { sources: header.sources as Source[], entries: header.entries as [unknown[], number, number][], bodies,
    frames: header.frames as [number, number, number, number, number, number | false, number | false, boolean, string][] };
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

function time(value: unknown): number | false {
  if (typeof value === 'number' && Number.isSafeInteger(value)) return value;
  const ms = typeof value === 'string' ? Date.parse(value) : NaN;
  return Number.isSafeInteger(ms) ? ms : false;
}

/**
 * Restore jobs under their original IDs. With a page, each item applies once.
 * Statuses: 0 present, 1 restored, 2 busy, 3 no subscription, 4 expired, 5 conflicting ID, 6 lane closed.
 * Undefined means the page is already finished.
 */
export async function restoreItems(ctx: RestoreContext, shard: number, lane: string, names: string[],
  items: RestoreItem[], page?: { index: string; key: string; size: number; recover?: boolean }, front?: { due?: number }) {
  const statuses: number[] = [];
  const batches = new Map<number, number[]>();
  for (let i = 0; i < items.length; i++) {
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
        args.push([item.id, eventSignature(lane + '|' + item.type + '|' + item.at + '|', raw), item.type,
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
      for (let j = 0; j < reply.length; j++) statuses[indexes[batch + j]] = reply[j]!;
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

// Decode a saved object into items per lane. Throws when any part is damaged.
interface Pack {
  lane: string; name: string; body: number; raw: Buffer; plain: Buffer; parts: Buffer[]; first: number; ids: string[];
  at: number | false; ex: number | false; kind: string; slot: number;
}

function objectItems(namespace: string, decoder: PayloadCodec | undefined, bytes: Uint8Array) {
  const { sources, entries, bodies, frames } = decodeObject(bytes);
  const archived: ArchiveSource[] = sources.map(s => ({ kind: 'group', namespace, queue: s?.[0] ?? '', group: s?.[1] ?? '' }));
  const frame = new PayloadCodec();
  const lanes = new Map<string, { names: string[]; items: RestoreItem[] }>();
  let slot = 0;
  for (const record of records({ sources: archived }, [null, entries, bodies], frame, decoder ?? frame)) {
    const source = record.source!;
    const m = record.metadata ?? {};
    if (!UUID.test(record.id)) throw new Error('Invalid job ID');
    if (source.queue && typeof m.type === 'string') {
      let lane = lanes.get(source.queue);
      if (!lane) lanes.set(source.queue, lane = { names: [], items: [] });
      let target = lane.names.indexOf(source.group!) + 1;
      if (!target) target = lane.names.push(source.group!);
      lane.items.push({ id: record.id, type: m.type, at: time(m.scheduledAt), expires: time(m.expiresAt),
        payload: record.payload, targets: [target], slot });
    }
    slot++;
  }
  // Frames stay packed. Each holds the unread suffix of one subscription's packet.
  const packs: Pack[] = [], parts = new Map<number, { plain: Buffer; parts: Buffer[] }>();
  const lists = new Map<Buffer, string[]>();
  for (const [body, source, list, w, first, at, ex, , kind] of frames) {
    const ids = bodies[list - 1], raw = bodies[body - 1];
    const n = ids && (w === 16 || w === 36) ? ids.length / w : 0;
    if (!raw || !Number.isInteger(n) || n < 1 || !Number.isInteger(first) || first < 0 || first + n > 64)
      throw new Error('Invalid persistence object');
    let decoded = parts.get(body);
    if (!decoded) {
      const plain = frame.decodeFrame(raw);
      // Only restore sees these views, and already holds the complete object.
      parts.set(body, decoded = { plain, parts: unpackBodies(plain) });
    }
    if (first + n !== decoded.parts.length || typeof kind !== 'string')
      throw new Error('Invalid persistence object');
    let list2 = lists.get(ids);
    if (!list2 || list2.length !== n) {
      const text = w === 16 ? unpackIds(ids) : ids.toString('latin1');
      list2 = [];
      for (let k = 0; k < n; k++) {
        const id = text.slice(k * 36, k * 36 + 36);
        if (w === 36 && !UUID.test(id)) throw new Error('Invalid job ID');
        list2.push(id);
      }
      lists.set(ids, list2);
    }
    const s = sources[source - 1];
    if (s) packs.push({ lane: s[0], name: s[1], body, raw, plain: decoded.plain, parts: decoded.parts, first, ids: list2, at, ex, kind, slot });
    slot += n;
  }
  return { sources, lanes, packs, size: slot };
}

/**
 * Every saved copy of a packet, by its last ID. The object holding the longest suffix restores it
 * for every subscription and marks each copy, so no other object restores it again.
 */
interface Planned { object: string; first: number; targets: Map<string, number>; copies: [string, string, number, number][] }
interface Plan {
  packets: Map<string, Planned>;
  sizes: Map<string, number>;
  /** Subscriptions waiting for each separately saved job, by lane and ID. Its first restore takes them all. */
  jobs: Map<string, Map<string, string[]>>;
}

function planObject(plan: Plan, key: string, { lanes, packs, size }: ReturnType<typeof objectItems>) {
  plan.sizes.set(key, size);
  for (const [lane, { names, items }] of lanes) {
    let jobs = plan.jobs.get(lane);
    if (!jobs) plan.jobs.set(lane, jobs = new Map());
    const single = names.map(name => [name]);
    for (const { id, targets: [target] } of items) {
      const waiting = jobs.get(id);
      if (!waiting) jobs.set(id, single[target - 1]);
      else if (!waiting.includes(names[target - 1])) jobs.set(id, [...waiting, names[target - 1]]);
    }
  }
  for (const { ids, name, first, slot } of packs) {
    const last = ids[ids.length - 1];
    let packet = plan.packets.get(last);
    if (!packet) plan.packets.set(last, packet = { object: key, first, targets: new Map(), copies: [] });
    else if (first < packet.first) Object.assign(packet, { object: key, first });
    if (!(packet.targets.get(name)! <= first)) packet.targets.set(name, first);
    packet.copies.push([name, key, slot, first]);
  }
}

/** Restore the separately saved jobs of one object that no packet or earlier object restored. */
async function restoreJobs(ctx: RestoreContext, shard: number, page: { index: string; key: string; size: number; recover: boolean },
  lanes: ReturnType<typeof objectItems>['lanes'], plan: Plan) {
  for (const [lane, { items }] of lanes) {
    const jobs = plan.jobs.get(lane)!, names = new Map<string, number>(), left: RestoreItem[] = [];
    for (const item of items) {
      const waiting = jobs.get(item.id);
      if (!waiting) continue;
      jobs.delete(item.id);
      left.push({ ...item, targets: waiting.map(name => position(names, name)) });
    }
    await restoreItems(ctx, shard, lane, [...names.keys()], left, page);
  }
}

function position(names: Map<string, number>, name: string) {
  if (!names.has(name)) names.set(name, names.size + 1);
  return names.get(name)!;
}

/** A run of packet positions for the subscriptions that have not read it, with the saved slots it covers. */
interface Segment { pack: Pack; from: number; to: number; names: string[]; marks: [string, number, number][] }

/**
 * Restore saved frames as packets. Subscriptions at different offsets split a packet into segments,
 * so no ID lands in two packets. A packet cannot take another delivery of its jobs, so a job that
 * another subscription saved separately stays out of it. A declined call restores its jobs one by one.
 */
async function restorePacks(ctx: RestoreContext, shard: number, page: { index: string; key: string; size: number; recover: boolean },
  packs: Pack[], plan: Plan) {
  const calls = new Map<string, Segment[]>();
  const fallback: Segment[] = [];
  let sealer: PayloadCodec | undefined;
  for (const packed of Map.groupBy(packs, p => p.body).values()) {
    packed.sort((a, b) => a.first - b.first);
    const head = packed[0], n = head.parts.length;
    const planned = plan.packets.get(head.ids[head.ids.length - 1])!;
    if (planned.object !== page.key || planned.first !== head.first) continue;
    const jobs = plan.jobs.get(head.lane);
    // Every saved suffix must be the tail of the longest one.
    const same = packed.every(p => p.lane === head.lane && p.kind === head.kind && p.at === head.at && p.ex === head.ex &&
      (p.ids === head.ids || p.ids.every((id, k) => id === head.ids[p.first - head.first + k])));
    const owned = ctx.shardCount < 2 || head.ids.every(id => owner(id, ctx.shardCount) === shard);
    const firsts = [...new Set(planned.targets.values())].sort((a, b) => a - b);
    for (let i = 0; i < firsts.length; i++) {
      const from = firsts[i], to = firsts[i + 1] ?? n;
      const names = [...planned.targets].filter(([, first]) => first <= from).map(([name]) => name);
      const add = (from: number, to: number, packed: boolean) => {
        const marks: [string, number, number][] = [];
        for (const [, object, slot, first] of planned.copies) {
          const start = Math.max(from, first);
          if (start < to) marks.push([object, slot + start - first, to - start]);
        }
        const segment = { pack: head, from, to, names, marks };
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
      for (let pos = from; jobs && pos < to; pos++) {
        if (!jobs.has(head.ids[pos - head.first])) continue;
        if (start < pos) add(start, pos, same && owned);
        add(pos, pos + 1, false);
        start = pos + 1;
      }
      if (start < to) add(start, to, same && owned);
    }
  }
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
        const whole = from === 0 && to === pack.parts.length;
        const frame = whole ? pack.plain : byteaArray(pack.parts.slice(from, to));
        frames.push(frame);
        return whole ? pack.raw : (sealer ??= new PayloadCodec()).rawFrame(frame);
      });
      let signatures: Buffer | undefined;
      if (ctx.grace) {
        const prefix = Buffer.from(lane + '|' + kind + '|' + at + '|');
        if (native?.sha256Frames && prefix.length <= 192)
          signatures = native.sha256Frames(ids, true, prefix, ...frames);
        else {
          const seed = createHash('sha256').update(prefix);
          signatures = Buffer.allocUnsafe(ids * SHA256_SIZE);
          let offset = 0;
          for (const { pack, from, to } of batch) for (let j = from; j < to; j++) {
            seed.copy().update(pack.parts[j]).digest().copy(signatures, offset);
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
        ids: batch.flatMap(({ pack, from, to }) => pack.ids.slice(from - pack.first, to - pack.first)),
        frames: batch.map(({ from, to }) => [randomUUID(), to - from]),
        restore: { names: batch[0].names, expires: batch.map(s => s.pack.ex),
          pages: [...pages].map(([key, slots]) => [key, plan.sizes.get(key), slots]) },
      }, bodies, [page.index]);
      if (reply !== 1 && reply !== 3) fallback.push(...batch);
    }
  }
  // Declined segments go item by item, which handles existing IDs, closed lanes and other shards.
  for (const [lane, segments] of Map.groupBy(fallback, s => s.pack.lane)) {
    const jobs = plan.jobs.get(lane), names = new Map<string, number>(), items: RestoreItem[] = [];
    for (const { pack, from, to, names: dest } of segments) {
      // Only this object's copy can be marked here.
      const copy = plan.packets.get(pack.ids[pack.ids.length - 1])!.copies
        .find(([, object, , first]) => object === page.key && first <= from)!;
      for (let pos = from; pos < to; pos++) {
        const id = pack.ids[pos - pack.first];
        const waiting = new Set([...dest, ...jobs?.get(id) ?? []]);
        jobs?.delete(id);
        items.push({ id, type: pack.kind, at: pack.at, expires: pack.ex, payload: pack.parts[pos],
          targets: [...waiting].map(name => position(names, name)), slot: copy[2] + pos - copy[3] });
      }
    }
    await restoreItems(ctx, shard, lane, [...names.keys()], items, page);
  }
}

/** Drop the receipts of archived pages. The pages stay in the archive. */
export async function forgetPages(ctx: RestoreContext, shard: number, lane: string, name: string) {
  const id = 'p:' + lane + ':' + name;
  await ctx.run('p:pages', { shard, id, forget: true }, [], ['archived:' + id, 'restoring:' + id, 'restores']);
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
  private recovered = false;
  private recovery?: string[];
  private renewAt = 0;

  constructor(private readonly ctx: RestoreContext, private readonly settings: Settings, readonly shard: number) {
    this.prefix = settings.namespace + '/' + shard + '/';
  }

  // A tick that finds nothing due sends no command. Renew the lease before it lapses.
  async renew() {
    if (!this.held || this.recovery || Date.now() < this.renewAt) return true;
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

  private async lease(extra: object = {}): Promise<[boolean, string | false]> {
    const [granted, marker] = await this.ctx.run('p:lease',
      { shard: this.shard, token: this.token, ttl: this.settings.ttl, ...extra });
    return [granted === 1, marker ? marker.toString() : false];
  }

  private async acquire() {
    const [granted, marker] = await this.lease();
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

  private async begin(expect: string | false) {
    const epoch = Date.now().toString(36).padStart(9, '0') + randomBytes(3).toString('hex');
    const [granted, marker] = await this.lease({ epoch, expect });
    if (!granted || marker !== epoch) return false;
    this.held = true;
    this.epoch = epoch;
    this.started = Date.now();
    this.seq = 0;
    this.renewAt = this.started + this.settings.ttl / 3;
    // Older epochs stay until this one has saved everything old enough.
    this.cleanups = expect || this.recovered ? 2 : 0;
    this.nextSweep = this.started + this.settings.sweep;
    return true;
  }

  private async recover() {
    const { run } = this.ctx;
    const ensured = new Set<string>();
    const open = (bytes: Uint8Array) => objectItems(this.settings.namespace, this.ctx.decoder ?? this.ctx.encoder, bytes);
    // A job's subscriptions can be saved in different objects. Find every copy before restoring any.
    const plan: Plan = { packets: new Map(), sizes: new Map(), jobs: new Map() };
    const started: string[] = [], packed: string[] = [], separate = new Set<string>();
    const cached = new Map<string, Uint8Array>();
    let single: ReturnType<typeof objectItems> | undefined;
    let budget = 64 * MIB;
    const keys = this.recovery!;
    const batch = smallObjects.has(keys) ? S3_READS : 1;
    for (let i = 0; i < keys.length; i += batch) {
      const [granted] = await this.lease();
      if (!granted) return this.reset();
      const reads = await Promise.allSettled(keys.slice(i, i + batch).map(async key => {
        const state = await run('p:progress', { shard: this.shard, field: key, start: true }, [], PROGRESS);
        if (state?.toString() === '+') return null;
        return this.settings.store.get(key, AbortSignal.timeout(60_000));
      }));
      for (let j = 0; j < reads.length; j++) {
        const key = keys[i + j], read = reads[j];
        if (read.status === 'rejected') throw read.reason;
        const bytes = read.value;
        if (bytes === null) continue;
        started.push(key);
        if (!bytes) continue;
        let object;
        try {
          object = open(bytes);
        } catch (error) {
          // Retrying cannot repair a damaged object. Report it and restore the rest.
          this.settings.report(new Error('Skipped damaged persistence object ' + key, { cause: error }));
          continue;
        }
        // A planned job can reach subscriptions listed only in a later object.
        await ensureSubscriptions(run, object.sources, ensured);
        // With just one object, pass its decoded frames straight to restore.
        // Larger recoveries retain only the bounded compressed cache.
        if (keys.length === 1) single = object;
        else if (bytes.length <= budget) {
          budget -= bytes.length;
          cached.set(key, bytes);
        }
        planObject(plan, key, object);
        if (object.packs.length) packed.push(key);
        if (object.lanes.size) separate.add(key);
      }
    }
    const load = async (key: string) => {
      const bytes = single ? undefined : cached.get(key) ?? await this.settings.store.get(key, AbortSignal.timeout(60_000));
      return bytes ? open(bytes) : single;
    };
    const page = (key: string) => ({ index: PROGRESS[0], key, size: plan.sizes.get(key)!, recover: true });
    for (const key of packed) {
      const [granted] = await this.lease();
      if (!granted) return this.reset();
      const object = await load(key);
      if (!separate.has(key)) cached.delete(key);
      if (object) await restorePacks(this.ctx, this.shard, page(key), object.packs, plan);
    }
    // A packet can span objects. Finish them only after every packet is back.
    for (const key of started) {
      const [granted] = await this.lease();
      if (!granted) return this.reset();
      if (separate.has(key)) {
        const object = await load(key);
        cached.delete(key);
        if (object) await restoreJobs(this.ctx, this.shard, page(key), object.lanes, plan);
      }
      await run('p:progress', { shard: this.shard, field: key, finish: true }, [], PROGRESS);
    }
    this.recovery = undefined;
    this.recovered = true;
    if (!await this.begin(false)) this.reset();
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
      const batch = bases.slice(i, i + 256).map(b => [b, draft.cursors.get(b) ?? this.cursors.get(b) ?? false]);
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
      for (let i = at; i < stop; i++) cursors[sorted[i]] = this.cursors.get(sorted[i])!;
      const reply = await this.page({
        from, cursors, upto: stop < sorted.length ? sorted[stop - 1] : undefined, read: true, limit: 4096, steps: 1024,
      }, draft);
      if (reply === false) return;
      const after = reply ? reply.toString() : null;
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
        await this.settings.store.put(key, encodeObject(this.shard, sources, draft), AbortSignal.timeout(60_000));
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
        ttl: this.settings.ttl, from, limit: 8192, steps: 2048, entries: 1,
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
          if (await this.page({ members: stray.slice(0, 4096) }, draft) === false) return;
          stray = stray.slice((draft.marks.length - read) / 2);
          if (draft.bytes >= OBJECT_BYTES) {
            await this.flush(draft, table, live);
            draft = new Draft();
          }
        }
      }
      if (!after) break;
      from = after.toString();
    }
    await this.flush(draft, table, live);
    this.table = table;
    this.cursors = cursors;
    this.discover = started + this.settings.age;
    this.nextSweep = Date.now() + Math.max(this.settings.sweep, 10 * (Date.now() - started));
    const dead = [...this.objects].filter(([n]) => !live.has(n));
    // A failed delete keeps the rest listed, so the next sweep retries them.
    await this.remove(dead.map(([, key]) => key));
    for (const [n] of dead) this.objects.delete(n);
    const aged = this.cleanups > 0 && started >= this.started + this.settings.age;
    if (aged || this.orphaned) {
      // Keys listed while this epoch still holds the marker cannot belong to a later epoch.
      const keys = await this.settings.store.list(this.prefix);
      const [granted, marker] = await this.lease();
      if (!granted || marker !== this.epoch) return this.reset();
      const mine = new Set(this.objects.values()), own = this.prefix + this.epoch + '/';
      // Older epochs go only after this one has saved every job they hold.
      await this.remove(keys.filter(key => !mine.has(key) && (aged || key.startsWith(own))));
      this.orphaned = false;
      if (aged && !--this.cleanups) {
        await this.ctx.run('p:progress', { shard: this.shard, clear: true }, [], PROGRESS);
        this.recovered = false;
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
