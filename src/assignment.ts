import { createHash, randomUUID } from 'node:crypto';
import { warnIdle, type Engine } from './engine.js';

// Renew in one round trip. Rebalance only when the live member set changes.
const text = String.raw`
local live,plan=KEYS[1],KEYS[2]
local id,lease,count=ARGV[1],tonumber(ARGV[2]),tonumber(ARGV[3])
local clock=redis.call('TIME')
local now=clock[1]*1000+math.floor(clock[2]/1000)
local changed=redis.call('ZREMRANGEBYSCORE',live,'-inf',now)
if lease==0 then
    changed=changed+redis.call('ZREM',live,id)
else
    changed=changed+redis.call('ZADD',live,now+lease,id)
end
local last=redis.call('ZRANGE',live,-1,-1,'WITHSCORES')[2]
if not last then redis.call('DEL',plan); return '' end
if changed>0 or redis.call('EXISTS',plan)==0 then
    local members=redis.call('ZRANGE',live,0,-1)
    table.sort(members)
    local targets,owners,free={},{},{}
    local previous=redis.call('HMGET',plan,unpack(members,1,math.min(#members,count)))
    for i=1,math.min(#members,count) do
        local key=members[i]
        local keep=math.floor(count/#members)+(i<=count%#members and 1 or 0)
        targets[key]=keep
        local own={}
        for shard in string.gmatch(previous[i] or '', '%d+') do
            if #own>=keep then break end
            own[#own+1]=shard
            owners[tonumber(shard)]=key
        end
        targets[i]=own
    end
    for shard=0,count-1 do
        if not owners[shard] then free[#free+1]=shard end
    end
    local cursor=1
    local changes={}
    for i,own in ipairs(targets) do
        local key=members[i]
        while #own<targets[key] do
            own[#own+1]=free[cursor]
            cursor=cursor+1
        end
        changes[2*i-1]=key
        changes[2*i]=table.concat(own,',')
    end
    redis.call('DEL',plan)
    redis.call('HSET',plan,unpack(changes))
end
redis.call('PEXPIREAT',live,last)
redis.call('PEXPIREAT',plan,last)
return redis.call('HGET',plan,id) or ''
`;
export const membership = { text, sha: createHash('sha1').update(text).digest('hex') };

interface Options {
  workerGroup?: string;
  workerLeaseMs?: number;
  readShard?: number;
  onIdleError?: (error: Error) => void;
}

export function validateAssignment(options: Options) {
  const { workerGroup, workerLeaseMs, readShard } = options;
  if (workerGroup === undefined) {
    if (workerLeaseMs !== undefined) throw new TypeError('workerLeaseMs requires workerGroup');
    return;
  }
  if (readShard !== undefined) throw new TypeError('Choose workerGroup or readShard');
  if (typeof workerGroup !== 'string' || !workerGroup.trim() || !workerGroup.isWellFormed() ||
      Buffer.byteLength(workerGroup) > 128) throw new TypeError('Invalid workerGroup');
  if (workerLeaseMs !== undefined &&
      (!Number.isInteger(workerLeaseMs) || workerLeaseMs < 300 || workerLeaseMs > 300000))
    throw new RangeError('Expected workerLeaseMs of 300..300000');
}

const none: readonly number[] = [];

/** Assignment directs polling. The atomic claim and receipt still decide delivery. */
export class Assignment {
  private readonly member = randomUUID();
  private readonly key: string;
  private readonly lease: number;
  private readonly onError: (error: Error) => void;
  private shards: readonly number[] = none;
  private encoded = '';
  private until = 0;
  private timer?: NodeJS.Timeout;
  private pending?: Promise<void>;
  private closed = false;

  constructor(private readonly primary: Engine, private readonly count: number, options: Options) {
    this.key = 'workers:' + Buffer.from(options.workerGroup!).toString('base64url');
    this.lease = options.workerLeaseMs ?? 6000;
    this.onError = options.onIdleError ?? warnIdle;
  }

  get active(): readonly number[] {
    return performance.now() < this.until ? this.shards : none;
  }

  refresh(): Promise<void> {
    if (this.closed) return Promise.reject(new Error('Queue closed'));
    if (this.pending) return this.pending;
    clearTimeout(this.timer);
    const start = performance.now();
    const delay = Math.floor(this.lease / 3);
    return this.pending = this.primary.membership(this.key, this.member, this.lease, this.count)
      .then((value) => {
        if (value !== this.encoded) {
          this.shards = value ? value.split(',').map(Number) : none;
          this.encoded = value;
        }
        this.until = start + this.lease;
      })
      .finally(() => {
        this.pending = undefined;
        if (!this.closed) {
          const after = Math.max(20, delay - (performance.now() - start));
          this.timer = setTimeout(() => void this.refresh().catch(this.onError), after).unref();
        }
      });
  }

  async close() {
    this.closed = true;
    clearTimeout(this.timer);
    await this.pending?.catch(() => {});
    const joined = this.until > 0;
    this.until = 0;
    if (joined) await this.primary.membership(this.key, this.member, 0, this.count);
  }
}
