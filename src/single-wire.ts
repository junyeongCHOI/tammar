import { TemplateCommand, digits, writeLength } from './wire.js';

const bulk = (value: string) => '$' + Buffer.byteLength(value) + '\r\n' + value + '\r\n';

/** Reuse one template per script, key pair and route. */
export function singleTemplate(sha: string, keys: readonly string[], route: string, groupKey?: string, layout?: string) {
  if (keys.length !== 2) throw new RangeError('Expected two single-event keys');
  const args = groupKey ? [sha, '3', keys[0], keys[1], groupKey, route] : [sha, '2', keys[0], keys[1], route];
  const text = '*' + (groupKey ? 11 : 9) + '\r\n$7\r\nevalsha\r\n' + args.map(bulk).join('');
  const tail = layout ? bulk(layout) : '';
  return {
    args, slot: undefined as number | undefined, layout, tail, text, turn: text + '$36\r\n',
    prefix: Buffer.from(text + '$0\r\n\r\n$43\r\n'),
    end: Buffer.from('\r\n' + tail), worker: new Map<string, string>()
  };
}

type Header = ReturnType<typeof singleTemplate>;

class SingleCommand extends TemplateCommand<Header> {
  constructor(h: Header, a: string, b: string, c: string | Buffer, private readonly wire: string | Buffer) {
    // Preserve the exact arguments for slot routing and NOSCRIPT recovery.
    const f = h.args;
    super(h);
    this.args = h.layout ? [f[0], f[1], f[2], f[3], f[4], f[5], a, b, c, h.layout] : [f[0], f[1], f[2], f[3], f[4], a, b, c];
  }

  // A declined offer can reuse the sealed bytes with a fresh promise and deadline.
  reissue(): SingleCommand {
    const n = this.header.args.length;
    return new SingleCommand(this.header, this.args[n] as string, this.args[n + 1] as string, this.args[n + 2] as Buffer, this.wire);
  }

  payload(length: number): Buffer {
    const row = this.args[this.header.args.length + 2] as Buffer;
    return row.subarray(row.length - length);
  }

  override toWritable(): string | Buffer {
    return this.wire;
  }
}

export function singlePublish(
  header: Header, id: string, signature: string, kind: string, encoded: boolean, payload: Buffer, at: number | false
): SingleCommand {
  if ((at !== false && (!Number.isSafeInteger(at) || at < 1e12 || at >= 1e13)) ||
      id.length !== 36 || Buffer.byteLength(id) !== 36 ||
      signature.length !== 43 || Buffer.byteLength(signature) !== 43 ||
      !kind.length || kind.length > 128 || Buffer.byteLength(kind) !== kind.length)
    throw new TypeError('Invalid event ID, signature, type or schedule');
  const extra = at === false ? 0 : 13;
  const size = extra + 38 + kind.length + payload.length;
  // The row already contains the ID. Leave its old argument empty so the
  // script can read it from the row without moving the optional shard gate.
  const digest = header.prefix.length;
  const offset = digest + 43 + 5 + digits(size);
  const wire = Buffer.allocUnsafe(offset + size + header.end.length);
  wire.set(header.prefix);
  wire.write(signature, digest, 'ascii');
  wire[digest + 43] = 13;
  wire[digest + 44] = 10;
  writeLength(wire, digest + 45, size);
  if (at !== false) wire.write(String(at), offset, 13, 'ascii');
  const row = offset + extra;
  wire.write(id, row, 36, 'ascii');
  wire[row + 36] = encoded ? 49 : 48;
  wire[row + 37] = kind.length;
  wire.write(kind, row + 38, kind.length, 'ascii');
  wire.set(payload, row + 38 + kind.length);
  wire.set(header.end, offset + size);
  return new SingleCommand(header, '', signature, wire.subarray(offset, offset + size), wire);
}

export function singleTurn(header: Header, previous: string, next: string, worker: string): SingleCommand {
  let suffix = header.worker.get(worker);
  if (!suffix) {
    suffix = '\r\n' + bulk(worker) + header.tail;
    if (header.worker.size >= 64) header.worker.clear();
    header.worker.set(worker, suffix);
  }
  // Both tokens have passed UUID validation and contain ASCII only.
  const wire = previous.length === 36 && next.length === 36
    ? header.turn + previous + '\r\n$36\r\n' + next + suffix
    : header.text + '$' + previous.length + '\r\n' + previous + '\r\n$' + next.length + '\r\n' + next + suffix;
  return new SingleCommand(header, previous, next, worker, wire);
}
