import type { ConnectionOptions } from './engine.js';

export function checkNamespace(name: string): void {
  if (typeof name !== 'string' || !/^[A-Za-z0-9._-]{1,96}$/.test(name)) throw new TypeError('Invalid namespace');
}

export function endpoint(value: string): URL {
  let url: URL;
  try {
    if (typeof value !== 'string' || /[\s\\]/.test(value)) throw new TypeError();
    url = new URL(value);
    decodeURIComponent(url.username);
    decodeURIComponent(url.password);
  } catch {
    // URL errors can contain the original password.
    throw new TypeError('Invalid Valkey endpoint or credentials');
  }
  if (!['redis:', 'rediss:'].includes(url.protocol) || !url.hostname || url.port === '0' ||
      !['', '/', '/0'].includes(url.pathname) || url.search || url.hash)
    throw new TypeError('Use redis:// or rediss:// on database 0');
  return url;
}

export function isServerless(url: URL) {
  return /\.serverless\.[^.]+\.cache\.amazonaws\.com(?:\.cn)?\.?$/i.test(url.hostname);
}

export function checkWriter(url: URL) {
  if (url.protocol !== 'rediss:' || (url.port && url.port !== '6379'))
    throw new TypeError('ElastiCache Serverless requires the TLS primary endpoint on port 6379');
}

/** Choose a stable logical shard count once per namespace. Use a VPC endpoint. */
export function elasticacheServerless(primary: string, count: number): Pick<ConnectionOptions,
  'cluster' | 'persistentHistory' | 'shards'> {
  const url = endpoint(primary);
  checkWriter(url);
  if (!Number.isInteger(count) || count < 1 || count > 256)
    throw new RangeError('Expected 1..256 logical shards');
  return { cluster: true, persistentHistory: true, shards: Array(count).fill(primary) };
}
