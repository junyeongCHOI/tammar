import { existsSync, mkdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));
const headers = process.env.NODE_INCLUDE_DIR ?? resolve(dirname(process.execPath), '../include/node');
const zstd = process.env.ZSTD_PREFIX ?? (process.platform === 'darwin'
  ? ['/opt/homebrew/opt/zstd', '/usr/local/opt/zstd'].find((dir) => existsSync(dir))
  : undefined);
const openssl = process.platform === 'darwin' ? undefined
  : spawnSync('pkg-config', ['--cflags', '--libs', 'libcrypto'], { encoding: 'utf8' });
const cryptoFlags = openssl?.status === 0 ? openssl.stdout.trim().split(/\s+/) : [];
const args = [
  '-std=c++17', '-O3', '-fPIC', '-fvisibility=hidden', '-shared', '-I' + headers,
  ...(process.platform === 'darwin' ? ['-undefined', 'dynamic_lookup'] : []),
  ...(zstd ? ['-I' + zstd + '/include', '-L' + zstd + '/lib'] : []),
  ...(cryptoFlags.length ? ['-DTAMMAR_OPENSSL_SHA256'] : []),
  'native/zstd.cc', '-lzstd', '-lz', ...cryptoFlags, '-o', 'dist/tammar-zstd.node',
];
mkdirSync(resolve(root, 'dist'), { recursive: true });
const built = spawnSync(process.env.CXX ?? 'c++', args, { cwd: root, stdio: 'inherit' });
if (built.error) throw built.error;
if (built.status !== 0) process.exitCode = 1;
