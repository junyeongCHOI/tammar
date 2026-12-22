import { createHash } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable, Transform, Writable } from 'node:stream';
import { finished, pipeline } from 'node:stream/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import { createGunzip, createGzip, gzip } from 'node:zlib';
import { ArchivePageLimitError, archiveHeader, archiveSource, bundleMagic, defaultMaxPageBytes, encodePage, pageMagic,
  validatePageLimit } from './archive-format.js';

export { readArchivePage, type ArchiveReadPage } from './archive-format.js';

export interface ArchiveSource {
  readonly kind: 'group' | 'dlq';
  readonly namespace: string;
  readonly queue: string;
  readonly group?: string;
  readonly shard?: number;
}

export interface ArchiveRecord {
  readonly id: string;
  readonly payload: Uint8Array;
  readonly metadata?: Readonly<Record<string, unknown>>;
  /** Required on each record in a bundle. */
  readonly source?: ArchiveSource;
}

export interface ArchivePage {
  /** Immutable identity for this ordered set of records within the source. */
  readonly id: string;
  readonly source: ArchiveSource;
  readonly records: Iterable<ArchiveRecord> | AsyncIterable<ArchiveRecord>;
  readonly retentionHours?: number;
  readonly bundle?: boolean;
  /** Persist this exact upload identity before any S3 write is attempted. */
  readonly beforeUpload?: (checkpoint: ArchiveCheckpoint) => Promise<void>;
}

export interface ArchiveStreamRecord extends Omit<ArchiveRecord, 'payload'> {
  readonly payload: AsyncIterable<Uint8Array>;
  readonly payloadLength: number;
}

type StreamRecord = ArchiveRecord | ArchiveStreamRecord;
export interface ArchiveStreamPage extends Omit<ArchivePage, 'records'> {
  readonly records: Iterable<StreamRecord> | AsyncIterable<StreamRecord>;
}

export interface ArchiveCheckpoint {
  readonly bucket: string;
  readonly key: string;
  readonly length: number;
  readonly checksumSHA256: string;
  readonly sourceChecksumSHA256: string;
  readonly sourceLength: number;
}

export interface ArchiveReceipt {
  readonly key: string;
  readonly checksumSHA256: string;
  readonly expiresAt?: number;
  readonly bucket?: string;
  readonly etag?: string;
  readonly versionId?: string;
  readonly length?: number;
  readonly lastModified?: number;
}

export interface ArchiveSink {
  /** Soft target for grouping archive pages. Zero or omitted disables bundling. */
  readonly bundleBytes?: number;
  readonly bundleWaitMs?: number;
  readonly maxPageBytes?: number;
  /** Resolve only after this complete page is durable. The source can then commit the archive. */
  writePage(page: ArchivePage, signal?: AbortSignal): Promise<ArchiveReceipt>;
  /** Write a page whose large records supply byte chunks. */
  writeStreamPage?(page: ArchiveStreamPage, signal?: AbortSignal): Promise<ArchiveReceipt>;
  /** Return the receipt for a previously confirmed upload, or undefined if it is absent. */
  recoverPage?(checkpoint: ArchiveCheckpoint, retentionHours?: number, signal?: AbortSignal)
    : Promise<ArchiveReceipt | undefined>;
  /** Idempotently remove a durable page after its source commit and expiry. */
  deleteExpired?(receipt: ArchiveReceipt, signal?: AbortSignal): Promise<void>;
  /** Return the stored page bytes for readArchivePage, or undefined if the page is gone. Enables restore on resume. */
  readPage?(receipt: ArchiveReceipt, signal?: AbortSignal): Promise<Uint8Array | undefined>;
}

export interface S3ArchiveSinkOptions {
  /** An AWS SDK v3 S3Client configured with the desired region and credentials. */
  readonly client: {
    send(command: object, options?: { abortSignal?: AbortSignal }): Promise<unknown>;
  };
  readonly bucket: string;
  /** Defaults to tammar/archive/v1/. */
  readonly prefix?: string;
  /** Defaults to the operating system's temporary directory. */
  readonly temporaryDirectory?: string;
  /** Maximum encoded bytes per page before compression. Defaults to 64 MiB plus framing and headers. */
  readonly maxPageBytes?: number;
  /** Target uncompressed bytes per bundle. Defaults to 8 MiB. Set to zero to disable. */
  readonly bundleBytes?: number;
  /** Time automatic sweeps allow to form a bundle. Defaults to 25 ms. */
  readonly bundleWaitMs?: number;
}

type Command = new (input: Record<string, unknown>) => object;
interface S3Commands {
  readonly PutObjectCommand: Command;
  readonly HeadObjectCommand: Command;
  readonly GetObjectCommand: Command;
  readonly DeleteObjectCommand: Command;
}

interface ObjectHead {
  readonly ChecksumSHA256?: string;
  readonly ContentLength?: number;
  readonly ETag?: string;
  readonly LastModified?: Date;
  readonly VersionId?: string;
  readonly Metadata?: Record<string, string>;
}

interface EncodedPage {
  readonly length: number;
  readonly checksum: string;
  readonly uncompressedChecksum: string;
}

interface S3ArchiveReceipt extends ArchiveReceipt {
  readonly bucket: string;
  readonly etag: string;
  readonly length: number;
  readonly lastModified: number;
}

const TYPE = 'application/vnd.tammar.archive';
const SOURCE_CHECKSUM_FIELD = 'tammar-data-sha256';
const HOUR = 3_600_000;
const PAGE_PATH = /^(?:group|dlq|bundle)\/[a-f0-9]{64}\/[a-f0-9]{64}\.tma\.gz$/;
const SHA256 = /^[A-Za-z0-9+/]{43}=$/;
const ETAG = /^"[^"\r\n]+"$/;
const WRITE_ATTEMPTS = 3;
const zip = promisify(gzip);

// A literal name inside a try block lets bundlers include the optional package, or leave it out if it is absent.
async function s3Commands(): Promise<S3Commands> {
  try {
    // @ts-ignore The package may be absent.
    return await import('@aws-sdk/client-s3');
  } catch (cause) {
    throw new Error('S3 archives require @aws-sdk/client-s3 ^3.1000.0', { cause });
  }
}

function sha256(bytes: Buffer): string {
  return createHash('sha256').update(bytes).digest('hex');
}

function status(error: unknown): number | undefined {
  if (!error || typeof error !== 'object') return undefined;
  return (error as { $metadata?: { httpStatusCode?: number } }).$metadata?.httpStatusCode;
}

function retryable(error: unknown): boolean {
  const code = status(error);
  return code === undefined || code === 404 || code === 408 || code === 409 ||
    code === 412 || code === 425 || code === 429 || code >= 500;
}

function missing(error: unknown): boolean {
  const code = status(error);
  return code === 404 || code === 405; // A version-specific HEAD may find a delete marker.
}

function expiryDuration(hours: number | undefined): number | undefined {
  if (hours === undefined) return undefined;
  if (typeof hours !== 'number') throw new TypeError('Expected archive retentionHours as a number');
  const ms = Math.ceil(hours * HOUR);
  if (!Number.isSafeInteger(ms) || ms < 1 || ms > 49_999_999_999_999) {
    throw new RangeError('Invalid archive retentionHours');
  }
  return ms;
}

function hashStream(max: number) {
  const hash = createHash('sha256');
  let size = 0;
  const stream = new Transform({
    transform(chunk: Buffer, _encoding, callback) {
      size += chunk.length;
      if (size > max) {
        callback(new RangeError(`Archive stream exceeds ${max} bytes`));
        return;
      }
      hash.update(chunk);
      callback(null, chunk);
    },
  });
  return { stream, length: () => size, checksum: () => hash.digest('base64') };
}

export class ArchiveIntegrityError extends Error {}

// Copy a known-size response into one bounded allocation, releasing incoming
// chunks as they arrive. Older receipts need the length-independent path.
export async function readS3Bytes(body: Readable, expected: number | undefined, limit = Infinity): Promise<Buffer> {
  const chunks: Uint8Array[] = [];
  let size = 0;
  const target = expected !== undefined && Number.isSafeInteger(expected) && expected > 0 &&
    expected <= Math.min(limit, defaultMaxPageBytes) ? Buffer.allocUnsafeSlow(expected) : undefined;
  for await (const chunk of body) {
    if (!(chunk instanceof Uint8Array)) throw new TypeError('Expected S3 response bytes');
    size += chunk.length;
    if (expected !== undefined && size > expected)
      throw new ArchiveIntegrityError('S3 object exceeds expected length');
    if (size > limit) throw new ArchivePageLimitError('Compressed archive exceeds page limits');
    if (target) target.set(chunk, size - chunk.length);
    else chunks.push(chunk);
  }
  if (expected !== undefined && size !== expected)
    throw new ArchiveIntegrityError('S3 object length mismatch');
  return target ?? Buffer.concat(chunks, size);
}

// The SDK's checksum verifies the current response. The receipt identifies
// the exact bytes the queue committed before removing the archived jobs.
export async function readS3ArchiveBody(body: Readable, receipt: ArchiveReceipt, maxPageBytes = defaultMaxPageBytes): Promise<Buffer> {
  const bytes = await readS3Bytes(body, receipt.length, 2 * maxPageBytes + 64);
  if (createHash('sha256').update(bytes).digest('base64') !== receipt.checksumSHA256)
    throw new ArchiveIntegrityError('Archive object checksum mismatch');
  return bytes;
}

export class S3ArchiveSink implements ArchiveSink {
  readonly maxPageBytes: number;
  readonly bundleBytes: number;
  readonly bundleWaitMs: number;
  private readonly prefix: string;
  private readonly temporaryDirectory: string;
  private readonly bucket: string;
  private readonly client: S3ArchiveSinkOptions['client'];

  constructor(options: S3ArchiveSinkOptions) {
    const { bucket, client, prefix = 'tammar/archive/v1/', temporaryDirectory = tmpdir(),
      maxPageBytes = defaultMaxPageBytes, bundleBytes = 8 * 1024 * 1024, bundleWaitMs = 25 } = options;
    if (!bucket || typeof client?.send !== 'function') throw new TypeError('Expected an archive S3 bucket and client');
    this.prefix = prefix && !prefix.endsWith('/') ? prefix + '/' : prefix;
    if (Buffer.byteLength(this.prefix) + 142 > 1024) throw new RangeError('Archive prefix is too long');
    validatePageLimit(maxPageBytes);
    if (!Number.isSafeInteger(bundleBytes) || bundleBytes < 0) throw new RangeError('Invalid bundleBytes');
    if (!Number.isSafeInteger(bundleWaitMs) || bundleWaitMs < 0 || bundleWaitMs > 30_000) {
      throw new RangeError('Invalid bundleWaitMs');
    }
    this.bucket = bucket;
    this.client = client;
    this.temporaryDirectory = temporaryDirectory;
    this.maxPageBytes = maxPageBytes;
    this.bundleBytes = Math.min(bundleBytes, maxPageBytes);
    this.bundleWaitMs = bundleWaitMs;
  }

  writePage(page: ArchivePage, signal?: AbortSignal): Promise<ArchiveReceipt> {
    return this.write(page, true, signal);
  }

  writeStreamPage(page: ArchiveStreamPage, signal?: AbortSignal): Promise<ArchiveReceipt> {
    return this.write(page, false, signal);
  }

  private async write(page: ArchiveStreamPage, inline: boolean, signal?: AbortSignal): Promise<ArchiveReceipt> {
    signal?.throwIfAborted();
    const source = archiveSource(page.source);
    if (typeof page.id !== 'string' || !page.id) throw new TypeError('Invalid archive page identity');
    const header = archiveHeader({ id: page.id, source });
    const scope = page.bundle ? archiveHeader([source.namespace, source.shard]) : archiveHeader(source);
    const kind = page.bundle ? 'bundle' : source.kind;
    const key = `${this.prefix}${kind}/${sha256(scope)}/${sha256(header)}.tma.gz`;
    if (Buffer.byteLength(key) > 1024) throw new RangeError('Archive prefix is too long for this page');
    const duration = expiryDuration(page.retentionHours);
    const aws = await s3Commands();
    const directory = await mkdtemp(join(this.temporaryDirectory, 'tammar-archive-'));
    try {
      const encoded = await this.compress(page, source, header, directory, inline, signal);
      signal?.throwIfAborted();
      const target = { Bucket: this.bucket, Key: key };
      await page.beforeUpload?.({
        bucket: this.bucket, key, length: encoded.length, checksumSHA256: encoded.checksum,
        sourceChecksumSHA256: encoded.uncompressedChecksum, sourceLength: encoded.sourceLength,
      });
      let cause: unknown;
      for (let attempt = 0; attempt < WRITE_ATTEMPTS; ++attempt) {
        signal?.throwIfAborted();
        try {
          await this.put(aws, target, encoded.body, encoded, signal);
        } catch (error) {
          signal?.throwIfAborted();
          if (!retryable(error)) throw error;
          cause = error;
        }

        const head = await this.head(aws, target, signal).catch((error: unknown) => {
          signal?.throwIfAborted();
          if (!retryable(error)) throw error;
          cause = error;
          return undefined;
        });
        if (head) {
          const receipt = await this.verify(aws, target, head, encoded, signal);
          signal?.throwIfAborted();
          return this.withExpiry(receipt, duration);
        }
        if (attempt + 1 < WRITE_ATTEMPTS) {
          await delay(30 * 2 ** attempt + Math.random() * 20, undefined, { signal });
        }
      }
      throw new Error(`Could not confirm durable archive object ${key}`, { cause });
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  }

  async recoverPage(checkpoint: ArchiveCheckpoint, retentionHours?: number, signal?: AbortSignal)
    : Promise<ArchiveReceipt | undefined> {
    signal?.throwIfAborted();
    const { bucket, key, length, checksumSHA256, sourceChecksumSHA256 } = checkpoint;
    // A new write limit must not prevent recovery of a verified older object.
    const limit = checkpoint.sourceLength;
    validatePageLimit(limit);
    if (bucket !== this.bucket || !key.startsWith(this.prefix) || !PAGE_PATH.test(key.slice(this.prefix.length)) ||
        !Number.isSafeInteger(length) || length < 1 || length > 2 * limit + 64 ||
        !SHA256.test(checksumSHA256) || !SHA256.test(sourceChecksumSHA256)) {
      throw new TypeError('Invalid checkpoint for this archive sink');
    }
    const duration = expiryDuration(retentionHours);
    const aws = await s3Commands();
    const target = { Bucket: bucket, Key: key };
    const head = await this.head(aws, target, signal, false);
    signal?.throwIfAborted();
    if (!head) return undefined;
    const receipt = await this.verify(aws, target, head, {
      length, checksum: checksumSHA256, uncompressedChecksum: sourceChecksumSHA256,
    }, signal, limit);
    signal?.throwIfAborted();
    return this.withExpiry(receipt, duration);
  }

  private withExpiry(receipt: S3ArchiveReceipt, duration: number | undefined): ArchiveReceipt {
    if (duration === undefined) return receipt;
    // Recovery can follow a failed source commit. Keep the object for a full retention window.
    return { ...receipt, expiresAt: Math.max(receipt.lastModified, Date.now()) + duration };
  }

  async readPage(receipt: ArchiveReceipt, signal?: AbortSignal): Promise<Uint8Array | undefined> {
    const { key, versionId, etag } = receipt;
    if (receipt.bucket !== this.bucket || !key.startsWith(this.prefix) || !PAGE_PATH.test(key.slice(this.prefix.length)))
      throw new TypeError('Invalid receipt for this archive sink');
    const aws = await s3Commands();
    try {
      const { Body } = await this.client.send(new aws.GetObjectCommand({
        Bucket: this.bucket, Key: key, VersionId: versionId,
        IfMatch: versionId && versionId !== 'null' ? undefined : etag, ChecksumMode: 'ENABLED',
      }), { abortSignal: signal }) as { Body?: Readable };
      if (!(Body instanceof Readable)) throw new Error(`Could not read archive object ${key}`);
      return await readS3ArchiveBody(Body, receipt, this.maxPageBytes);
    } catch (error) {
      if (missing(error) || status(error) === 412) return undefined;
      throw error;
    }
  }

  async deleteExpired(receipt: ArchiveReceipt, signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    const { key, etag, versionId, checksumSHA256, length, lastModified, expiresAt } = receipt;
    if (receipt.bucket !== this.bucket || !key.startsWith(this.prefix) ||
        !PAGE_PATH.test(key.slice(this.prefix.length)) || !etag || !ETAG.test(etag) ||
        !SHA256.test(checksumSHA256) || length === undefined || !Number.isSafeInteger(length) || length < 1 ||
        lastModified === undefined || !Number.isSafeInteger(lastModified) || expiresAt === undefined ||
        !Number.isSafeInteger(expiresAt) || expiresAt <= lastModified) {
      throw new TypeError('Invalid expiry receipt for this archive sink');
    }
    if (expiresAt > Date.now()) throw new RangeError('Archive object has not expired');
    const aws = await s3Commands();
    const target = { Bucket: this.bucket, Key: key, VersionId: versionId };
    const head = await this.head(aws, target, signal);
    if (!head || head.ETag !== etag || head.ChecksumSHA256 !== checksumSHA256 ||
        head.ContentLength !== length || head.LastModified?.getTime() !== lastModified ||
        head.VersionId !== versionId) return;
    signal?.throwIfAborted();
    try {
      // S3 only evaluates ETag conditions on the current object version. A non-null
      // VersionId directly identifies the immutable version, even after a replacement.
      await this.client.send(new aws.DeleteObjectCommand({
        ...target, IfMatch: versionId && versionId !== 'null' ? undefined : etag,
      }), { abortSignal: signal });
    } catch (error) {
      if (!missing(error) && status(error) !== 412) throw error;
    }
  }

  private async compress(page: ArchiveStreamPage, source: ArchiveSource, header: Buffer, directory: string,
    inline: boolean, signal?: AbortSignal): Promise<EncodedPage & { body: Buffer | string; sourceLength: number }> {
    const format = page.bundle ? bundleMagic : pageMagic;
    const chunks = encodePage(page, source, format, header, directory, this.maxPageBytes, signal);
    const maxCompressed = 2 * this.maxPageBytes + 64;
    const input = Readable.from(chunks, { objectMode: false });
    // A single encoder chunk (at most 64 KiB) is already in memory. Keep its
    // gzip bytes for retries. Never prefetch from a user-supplied async stream.
    if (inline && !page.bundle && !(Symbol.asyncIterator in page.records)) {
      const first = await chunks.next();
      if (first.done) throw new Error('Missing archive header');
      const second = await chunks.next();
      if (second.done) {
        const plain = first.value;
        const body = await zip(plain, { level: 3, maxOutputLength: maxCompressed });
        return {
          body, length: body.length, sourceLength: plain.length,
          checksum: createHash('sha256').update(body).digest('base64'),
          uncompressedChecksum: createHash('sha256').update(plain).digest('base64'),
        };
      }
      input.unshift(second.value);
      input.unshift(first.value);
    }
    const path = join(directory, 'page.gz');
    const compressed = hashStream(maxCompressed);
    const uncompressed = hashStream(this.maxPageBytes);
    await pipeline(input, uncompressed.stream, createGzip({ level: 3 }), compressed.stream,
      createWriteStream(path, { mode: 0o600 }), { signal });
    return {
      body: path, length: compressed.length(), sourceLength: uncompressed.length(),
      checksum: compressed.checksum(), uncompressedChecksum: uncompressed.checksum(),
    };
  }

  private async put(aws: S3Commands, target: Record<string, string>, data: string | Buffer,
    encoded: EncodedPage, signal?: AbortSignal): Promise<void> {
    const body = typeof data === 'string' ? createReadStream(data, { signal }) : undefined;
    const closed = body && finished(body, { cleanup: true });
    // Observe failures both before and during the request without leaking the file descriptor.
    void closed?.catch(() => {});
    try {
      await this.client.send(new aws.PutObjectCommand({
        ...target,
        Body: body ?? data,
        IfNoneMatch: '*',
        ContentType: TYPE,
        ContentEncoding: 'gzip',
        ContentLength: encoded.length,
        ChecksumAlgorithm: 'SHA256',
        ChecksumSHA256: encoded.checksum,
        Metadata: { [SOURCE_CHECKSUM_FIELD]: encoded.uncompressedChecksum },
      }), { abortSignal: signal });
    } finally {
      body?.destroy();
      await closed?.catch(() => {});
    }
  }

  private async head(aws: S3Commands, target: Record<string, unknown>, signal?: AbortSignal, allowDeleteMarker = true)
    : Promise<ObjectHead | undefined> {
    try {
      return await this.client.send(new aws.HeadObjectCommand({
        ...target, ChecksumMode: 'ENABLED',
      }), { abortSignal: signal }) as ObjectHead;
    } catch (error) {
      if (status(error) !== 404 && !(allowDeleteMarker && status(error) === 405)) throw error;
      return undefined;
    }
  }

  private async verify(aws: S3Commands, target: Record<string, string>, head: ObjectHead,
    encoded: EncodedPage, signal?: AbortSignal, limit = this.maxPageBytes): Promise<S3ArchiveReceipt> {
    const { ChecksumSHA256: checksum, ContentLength: length, ETag: etag, VersionId: versionId } = head;
    const lastModified = head.LastModified?.getTime();
    if (!checksum || !SHA256.test(checksum) || !etag || !ETAG.test(etag) ||
        length === undefined || !Number.isSafeInteger(length) || length < 1 ||
        lastModified === undefined || !Number.isSafeInteger(lastModified)) {
      throw new Error(`S3 did not return verifiable archive metadata for ${target.Key}`);
    }
    if (checksum !== encoded.checksum || length !== encoded.length) {
      // gzip output may vary across zlib versions. Verify both the stored gzip and
      // the decoded page against their respective checksums before accepting it.
      if (head.Metadata?.[SOURCE_CHECKSUM_FIELD] !== encoded.uncompressedChecksum ||
          length > 2 * limit + 64) {
        throw new Error(`Archive object conflicts with page ${target.Key}`);
      }
      const { Body } = await this.client.send(new aws.GetObjectCommand({
        ...target, VersionId: versionId, IfMatch: etag, ChecksumMode: 'ENABLED',
      }), { abortSignal: signal }) as { Body?: Readable };
      if (!(Body instanceof Readable)) throw new Error(`Could not read archive object ${target.Key}`);
      const compressed = hashStream(length);
      const decoded = hashStream(limit);
      await pipeline(Body, compressed.stream, createGunzip(), decoded.stream,
        new Writable({ write(_chunk, _encoding, callback) { callback(); } }), { signal });
      if (compressed.length() !== length || compressed.checksum() !== checksum ||
          decoded.checksum() !== encoded.uncompressedChecksum) {
        throw new Error(`Archive object conflicts with page ${target.Key}`);
      }
    }
    return { key: target.Key, bucket: this.bucket, etag, versionId, checksumSHA256: checksum, length, lastModified };
  }
}
