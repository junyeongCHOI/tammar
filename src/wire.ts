import { Command } from 'ioredis';

const CRLF = '\r\n';
const bulk = (s: string) => '$' + Buffer.byteLength(s) + CRLF + s + CRLF;
export function template(sha: string, keys: string[], op: string) {
  const fields = [sha, String(keys.length), ...keys, op];
  const encoded = CRLF + bulk('evalsha') + fields.map(bulk).join('');
  return { fields, slot: undefined as number | undefined, encoded, bytes: Buffer.byteLength(encoded) };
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
    private readonly bodies: Buffer[]
  ) {
    // Already flat strings and buffers. Preserve keys for cluster routing.
    super(header);
    this.args = bodies.length ? [...header.fields, json, ...bodies] : header.fields.concat(json);
  }

  override toWritable(): string | Buffer {
    const count = '*' + (this.args.length + 1);
    const frames = this.bodies;
    if (!frames.length) return count + this.header.encoded + bulk(this.json);
    // Count variable UTF-8 bytes once. The key prefix is identical across requests.
    const length = Buffer.byteLength(this.json);
    const field = '$' + length + CRLF;
    const head = count + this.header.encoded + field + this.json + CRLF;
    let size = count.length + this.header.bytes + field.length + length + 2;
    for (const frame of frames) size += 5 + String(frame.length).length + frame.length;
    const buffer = Buffer.allocUnsafe(size);
    let offset = buffer.write(head);
    for (const frame of frames) {
      offset += buffer.write('$' + frame.length + CRLF, offset, 'ascii');
      buffer.set(frame, offset);
      offset += frame.length;
      buffer.writeUInt16BE(0x0d0a, offset);
      offset += 2;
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
      this.depth = Math.max(2, this.depth >> 1);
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
