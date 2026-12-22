import { Command } from 'ioredis';

const CRLF = '\r\n';
const bulk = (s: string) => '$' + Buffer.byteLength(s) + CRLF + s + CRLF;
export function template(sha: string, keys: string[], op: string) {
  const fields = [sha, String(keys.length), ...keys, op];
  const encoded = CRLF + bulk('evalsha') + fields.map(bulk).join('');
  return { fields, slot: undefined as number | undefined, encoded, prefix: Buffer.from(encoded) };
}

// RESP integers are decimal ASCII. The command buffer already has room for
// the digits, so avoid constructing one temporary string per binary argument.
export function digits(value: number) {
  if (value < 1000) return value < 10 ? 1 : value < 100 ? 2 : 3;
  if (value < 1000000) return value < 10000 ? 4 : value < 100000 ? 5 : 6;
  return String(value).length;
}

function writeDecimal(buffer: Buffer, pos: number, value: number) {
  const end = pos + digits(value);
  let i = end;
  do {
    buffer[--i] = 48 + value % 10;
    value = Math.floor(value / 10);
  } while (i > pos);
  return end;
}

export function writeLength(buffer: Buffer, pos: number, value: number) {
  buffer[pos++] = 36; // $
  pos = writeDecimal(buffer, pos, value);
  buffer[pos++] = 13;
  buffer[pos++] = 10;
  return pos;
}

type TimedCommand = TemplateCommand<{ slot?: number }>;

// One timer per queue client. Commands have identical timeout durations,
// so insertion order is deadline order. Drop finished requests immediately.
export class CommandDeadlines {
  private first?: TimedCommand;
  private last?: TimedCommand;
  private timer?: NodeJS.Timeout;

  add(cmd: TimedCommand, ms: number): void {
    // A cluster redirect must not restart a pending or expired command.
    if (cmd.expires !== undefined) return;
    cmd.expires = performance.now() + ms;
    if (this.last) this.last.after = cmd;
    else this.first = cmd;
    cmd.before = this.last;
    this.last = cmd;
    this.timer ??= setTimeout(this.expire, ms).unref();
  }

  delete(cmd: TimedCommand): void {
    if (!cmd.expires) return;
    if (cmd.before) cmd.before.after = cmd.after;
    else this.first = cmd.after;
    if (cmd.after) cmd.after.before = cmd.before;
    else this.last = cmd.before;
    cmd.expires = 0;
    cmd.before = cmd.after = undefined;
    // All commands here use the same timeout. A pending wakeup is never
    // later than the next command's deadline. Let it recheck the list.
  }

  close(): void {
    if (!this.first && this.timer) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
  }

  private readonly expire = () => {
    this.timer = undefined;
    const now = performance.now();
    while (this.first) {
      const cmd = this.first;
      const expires = cmd.expires ?? 0;
      if (expires > now) {
        this.timer = setTimeout(this.expire, Math.ceil(expires - now)).unref();
        break;
      }
      this.delete(cmd);
      if (!cmd.isResolved) cmd.reject(new Error('Command timed out'));
    }
  };
}

// Cache only the hash slot. The cluster still resolves its current owner.
export abstract class TemplateCommand<T extends { slot?: number }> extends Command {
  declare before?: TimedCommand;
  declare after?: TimedCommand;
  declare deadlines?: CommandDeadlines;
  declare expires?: number;

  override setTimeout(ms: number): void {
    if (this.deadlines) this.deadlines.add(this, ms);
    else super.setTimeout(ms);
  }

  constructor(protected readonly header: T) {
    super('evalsha');
  }

  override getSlot(): number {
    return this.header.slot ??= super.getSlot();
  }
}

// Keep real arguments for cluster routing. Encode all binary frames into one write.
export class EventCommand extends TemplateCommand<ReturnType<typeof template>> {
  constructor(
    header: ReturnType<typeof template>,
    private readonly json: string,
    private readonly bodies: Buffer[],
    private readonly storage?: Buffer
  ) {
    // Already flat strings and buffers. Preserve keys for cluster routing.
    super(header);
    this.args = [...header.fields, json, ...bodies];
  }

  override toWritable(): string | Buffer {
    const count = this.args.length + 1;
    const frames = this.bodies;
    if (!frames.length) return '*' + count + this.header.encoded + bulk(this.json);
    // Count variable UTF-8 bytes once. The key prefix is identical across requests.
    const length = Buffer.byteLength(this.json);
    const prefix = this.header.prefix;
    let size = 1 + digits(count) + prefix.length + 5 + digits(length) + length;
    // Only write into a private publication slab if every resident argument
    // is already at its exact wire offset. Check all bounds before writing.
    const slab = this.storage;
    let start: number | undefined;
    for (const frame of frames) {
      const header = 3 + digits(frame.length);
      if (slab && frame.buffer === slab.buffer) {
        const at = frame.byteOffset - slab.byteOffset - size - header;
        start = start === undefined || at === start ? at : -1;
      }
      size += header + frame.length + 2;
    }
    const buffer = slab && start !== undefined && start >= 0 && start + size <= slab.length
      ? slab.subarray(start, start + size) : Buffer.allocUnsafe(size);
    buffer[0] = 42; // *
    let offset = writeDecimal(buffer, 1, count);
    buffer.set(prefix, offset);
    offset = writeLength(buffer, offset + prefix.length, length);
    offset += buffer.write(this.json, offset);
    buffer[offset++] = 13;
    buffer[offset++] = 10;
    for (const frame of frames) {
      offset = writeLength(buffer, offset, frame.length);
      if (frame.buffer !== buffer.buffer || frame.byteOffset !== buffer.byteOffset + offset) buffer.set(frame, offset);
      offset += frame.length;
      buffer[offset++] = 13;
      buffer[offset++] = 10;
    }
    if (offset !== size) throw new Error('Invalid frame length');
    return buffer;
  }
}

// One admission window per publisher socket, shared across logical shards.
export class Pipeline {
  private depth = 16;
  private inFlight = 0;
  private samples = 0;
  private total = 0;
  private floor = Infinity;
  private queued = false;
  private waiting: ((() => void) | undefined)[] = [];
  private cursor = 0;

  async send<T>(execute: () => Promise<T>): Promise<T> {
    if (this.inFlight >= this.depth) {
      this.queued = true;
      await new Promise<void>((resume) => this.waiting.push(resume));
    } else this.inFlight++;
    const start = performance.now();
    try {
      return await execute();
    } catch (error) {
      // A conflict or a missing subscriber proves that the server answered in time.
      if (!(error instanceof Error && error.name === 'ReplyError')) this.depth = Math.max(2, this.depth >> 1);
      throw error;
    } finally {
      this.total += performance.now() - start;
      if (++this.samples === 64) {
        const mean = this.total / this.samples;
        this.floor = Math.min(this.floor * 1.1, mean);
        if (mean > Math.max(3 * this.floor, 5)) this.depth = Math.max(2, this.depth >> 1);
        else if (this.queued) this.depth = Math.min(64, this.depth + 4);
        this.samples = this.total = 0;
        this.queued = false;
      }
      this.inFlight--;
      while (this.inFlight < this.depth && this.cursor < this.waiting.length) {
        this.inFlight++;
        const resume = this.waiting[this.cursor]!;
        this.waiting[this.cursor++] = undefined;
        resume();
      }
      if (this.cursor && this.cursor === this.waiting.length) {
        this.waiting.length = this.cursor = 0;
      } else if (this.cursor >= 1024) {
        this.waiting = this.waiting.slice(this.cursor);
        this.cursor = 0;
      }
    }
  }
}
