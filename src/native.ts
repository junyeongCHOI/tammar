import { createRequire } from 'node:module';

interface Binding {
  readonly supportsFavorSpeed: true;
  compress(input: Buffer, level: number, minSavings: number, favorSpeed?: boolean): Buffer | null;
  decompress(input: Buffer, size: number): Buffer;
  decompress(input: Buffer, size: number, envelope: true): Buffer;
  receiptFlags(value: string): number;
  routeId(id: string, shards: number): number;
  packMany(...ids: readonly string[]): Buffer;
  uniqueVector(bytes: Buffer): boolean;
  eventSignature?(prefix: string, payload: Buffer): string;
  sha256Frames?(count: number, clock: boolean | Float64Array, prefixes: Buffer, ...frames: Buffer[]): Buffer;
  unpackIds(bytes: Buffer): string;
}

// Keep large compression workspaces out of the per-worker cache.
export const NATIVE_LIMIT = 1024 * 1024;
export const native: Binding | undefined = (() => {
  try {
    const addon = createRequire(import.meta.url)('./tammar-zstd.node');
    const api = ['compress', 'decompress', 'packMany', 'unpackIds', 'receiptFlags', 'routeId', 'uniqueVector'];
    if (addon.supportsFavorSpeed === true && api.every(key => typeof addon[key] === 'function') &&
        (addon.eventSignature === undefined || typeof addon.eventSignature === 'function') &&
        (addon.sha256Frames === undefined || typeof addon.sha256Frames === 'function')) return addon;
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    if (code !== 'MODULE_NOT_FOUND' && code !== 'ERR_DLOPEN_FAILED') throw error;
  }
})();
