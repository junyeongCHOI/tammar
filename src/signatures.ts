import { createHash, hash } from 'node:crypto';
import { native } from './native.js';

export const SHA256_SIZE = 32;

/** Fields are joined by |, so a | in a fair key becomes a control character, which no key can contain. */
export const signedType = (type: string) => type.replaceAll('|', '\x1f');

export function signFrames(
  frames: Buffer[],
  count: number,
  lane: string,
  type: string | ((i: number) => string),
  timeAt: (i: number) => number | false,
  uniform: boolean,
  bodies: () => Buffer[],
): Buffer {
  const head = typeof type === 'string' ? lane + '|' + type + '|' : undefined;
  if (native?.sha256Frames && head !== undefined && !uniform) {
    // A single type prefix is shared across both immediate and scheduled events.
    const times = new Float64Array(count);
    for (let i = 0; i < count; i++) {
      const at = timeAt(i);
      times[i] = at === false ? NaN : at;
    }
    return native.sha256Frames(count, times, Buffer.from(head, 'ascii'), ...frames);
  }
  const prefix = (i: number) =>
    (typeof type === 'string' ? head : lane + '|' + type(i) + '|') + String(timeAt(i)) + '|';
  if (native?.sha256Frames) {
    const prefixes = uniform ? prefix(0) : Array.from({ length: count }, (_, i) => prefix(i)).join('\0');
    return native.sha256Frames(count, uniform, Buffer.from(prefixes, 'ascii'), ...frames);
  }
  const raw = bodies();
  const out = Buffer.allocUnsafe(count * SHA256_SIZE);
  let size = 0;
  for (const body of raw) size = Math.max(size, body.length);
  // A lane, event type and timestamp fit in 192 ASCII bytes.
  const scratch = Buffer.allocUnsafeSlow(192 + Math.min(size, 65536));
  let offset = scratch.write(prefix(0), 'ascii');
  try {
    for (let i = 0; i < count; i++) {
      if (i && !uniform) offset = scratch.write(prefix(i), 'ascii');
      const body = raw[i];
      let digest: Buffer;
      if (body.length > 65536) {
        digest = createHash('sha256').update(scratch.subarray(0, offset)).update(body).digest();
      } else {
        scratch.set(body, offset);
        digest = hash('sha256', scratch.subarray(0, offset + body.length), 'buffer');
      }
      out.set(digest, i * SHA256_SIZE);
    }
    return out;
  } finally {
    scratch.fill(0);
  }
}
