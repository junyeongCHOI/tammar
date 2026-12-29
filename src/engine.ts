import { retentionControl, retentionValidation } from './retention-lua.js';
import { DeclaredGroups } from './declared-groups.js';
import { PackedWrites, sealBody, type Packet } from './packed-writes.js';
import { MAX_FANOUT } from './fanout.js';
import { MIN_HINT_LANES, MAX_READY_PAGES, PAGE_FRAMES, publishColumns } from './events.js';
import type { AutoBatchOptions } from './auto-batch.js';
import { offerOne, turnOne, turnFanout } from './single-lua.js';
import { singleTemplate, singlePublish, singleTurn } from './single-wire.js';
import { checkNamespace, checkWriter, endpoint, isServerless } from './endpoint.js';
import { packIds } from './arrays.js';
import { native } from './native.js';
import { SHA256_SIZE } from './signatures.js';
import { createHash, randomUUID } from 'node:crypto';
import { Cluster, Redis, type RedisOptions } from 'ioredis';
import { CommandDeadlines, EventCommand, Pipeline, template } from './wire.js';
import { membership } from './assignment.js';
import { repairScript } from './shard-repair.js';
import { dueKeys, dueProbe } from './due-probe.js';
import { controlLua, appliedLua } from './shard-control.js';
import { groupBudgetLua, groupLua } from './group-script.js';
import { legacyLua } from './legacy-lua.js';
import { idleDispatch } from './dispatch-lua.js';
import { singlePages } from './page-lua.js';
import { eventLua, sharedAck } from './event-lua.js';
import { directLua } from './direct-lua.js';

/** The server may already have applied this command. */
export class UnknownOutcomeError extends Error {
  readonly code = 'TAMMAR_UNKNOWN_OUTCOME';
  constructor(readonly operation: string, cause: unknown) {
    super('Unknown outcome for ' + operation + '. Reconcile before retrying.', { cause });
    this.name = 'UnknownOutcomeError';
  }
}

class BeforeDispatchError extends Error {}

/** The server refused the call before any effect because the shard has no configuration. */
export const LOST_SHARD = 'ERR missing shard configuration';
export function lostShard(error: unknown) {
  return error instanceof Error && error.message === LOST_SHARD;
}

// Internal only. No command was sent, so the router can settle on the old owner.
export const assignmentLost = Symbol('assignmentLost');

export function pollsShard(op: string) {
  return op === 'e:dispatch' || op === 'e:joint' || op === 'e:ready' ||
    op === 'e:pages' || op === 'e:claim' || op === 'l:get';
}

export function warnIdle() {
  process.emitWarning('Tammar background operation failed. Configure onIdleError for details.', { code: 'TAMMAR_IDLE' });
}

function redact(error: unknown) {
  const pending = [error];
  const seen = new Set<Error>();
  while (pending.length) {
    const fault = pending.pop();
    if (!(fault instanceof Error) || seen.has(fault)) continue;
    seen.add(fault);
    Reflect.deleteProperty(fault, 'command');
    Reflect.deleteProperty(fault, 'input');
    if ('lastNodeError' in fault) pending.push(fault.lastNodeError);
    if (fault.cause) pending.push(fault.cause);
    if (fault instanceof AggregateError) for (const item of fault.errors) pending.push(item);
  }
}

class DurableRedis extends Redis {
  verified?: Redis['stream'];

  async verify() {
    const stream = this.stream;
    const [config, info] = await Promise.all([
      this.call('CONFIG', 'GET', 'appendonly', 'appendfsync', 'no-appendfsync-on-rewrite', 'maxmemory-policy'),
      this.info('persistence'),
    ]);
    const values = new Map<string, string>();
    if (Array.isArray(config))
      for (let i = 0; i < config.length; i += 2) values.set(config[i], config[i + 1]);
    if (values.get('appendonly') !== 'yes' || values.get('appendfsync') !== 'always' ||
        values.get('no-appendfsync-on-rewrite') !== 'no' || values.get('maxmemory-policy') !== 'noeviction' ||
        !/^aof_enabled:1\r?$/m.test(info) || !/^aof_last_write_status:ok\r?$/m.test(info))
      throw new BeforeDispatchError('Expected healthy AOF with appendfsync always and noeviction');
    if (!stream || stream !== this.stream || stream.destroyed || this.status !== 'ready')
      throw new BeforeDispatchError('Valkey connection changed during AOF verification');
    this.verified = stream;
  }
}

function online(client: Redis | Cluster) {
  if (client.status !== 'ready') return false;
  if (client instanceof Cluster) return client.nodes('master').length > 0;
  return !(client instanceof DurableRedis) || client.verified === client.stream;
}

// Share one handshake and durability check per socket.
const connecting = new WeakMap<Redis | Cluster, Promise<void>>();
function connected(client: Redis | Cluster, ms: number) {
  const pending = connecting.get(client);
  if (pending) return pending;
  const ready = new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => finish(new BeforeDispatchError('Valkey connection timed out before dispatch')), ms);
    function finish(error?: Error) {
      clearTimeout(timer);
      client.off('ready', check);
      client.off('end', ended);
      if (error) {
        redact(error);
        reject(error instanceof BeforeDispatchError ? error :
          new BeforeDispatchError('Valkey connection failed before dispatch', { cause: error }));
      } else resolve();
    }
    const check = () => {
      if (client instanceof DurableRedis) void client.verify().then(() => finish(), finish);
      else if (online(client)) finish();
      else if (client instanceof Cluster) {
        // The driver forgets a primary when its socket closes, and would run scripts on a replica.
        // Ask the remaining nodes for the current primary, or start again from the configured endpoint.
        client.refreshSlotsCache(() => {
          if (online(client)) finish();
          else if (client.status === 'ready') client.disconnect(true);
        });
      }
    };
    const ended = () => finish(new BeforeDispatchError('Valkey connection closed before dispatch'));
    client.on('ready', check);
    client.once('end', ended);
    if (client.status === 'ready') check();
    else if (client.status === 'wait' || client.status === 'end') client.connect().catch(finish);
  }).finally(() => connecting.delete(client));
  connecting.set(client, ready);
  return ready;
}

// Write concurrent commands together without a batching timer or a shared response.
function combineWrites(client: Redis) {
  const socket = client.stream;
  if (socket && !socket.writableCorked) {
    socket.cork();
    process.nextTick(() => socket.uncork());
  }
}

function failed(client: Redis | Cluster, error: unknown, key?: string, op?: string): never {
  // ioredis includes all message bodies in the error's command.
  redact(error);
  // Command timeout alone leaves the driver holding the request until a reply arrives.
  // A demoted primary keeps its connections but refuses every write.
  if (error instanceof Error && (error.message === 'Command timed out' || error.message.startsWith('READONLY '))) {
    if (client instanceof Redis) client.stream?.destroy();
    else for (const node of client.nodes('master')) {
      if (!node.stream || node.stream.destroyed) continue;
      for (let i = 0; i < node.commandQueue.length; i++) {
        const cmd = node.commandQueue.peekAt(i)!.command;
        if (key ? cmd.args[2] === key || cmd.args[0] === key : cmd.name === 'ping') {
          node.stream.destroy();
          break;
        }
      }
    }
  }
  if (!op || error instanceof BeforeDispatchError) throw error;
  // A script refused over maxmemory has written nothing. Any other script error can follow a write.
  if (error instanceof Error && error.name === 'ReplyError' &&
      (error.message.startsWith('OOM ') || !/user_script:|Error running script/.test(error.message))) throw error;
  throw new UnknownOutcomeError(op, error);
}

export interface ConnectionOptions {
  /** Index active lanes for consumeReadyFanoutBlocks. Use on every client of a dedicated namespace. */
  readyFanout?: boolean;
  url?: string;
  /** Stable, ordered Valkey endpoints. Repeat a cluster endpoint for multiple slots. */
  shards?: readonly string[];
  /** Rotate shard slots by namespace. Enable on all clients of a new sharded namespace. */
  namespaceSlots?: boolean;
  /** Pin claims to one shard. All publishers still route by UUID. */
  readShard?: number;
  /** Poll only shards assigned to this pool of identical consumers. */
  workerGroup?: string;
  /** Reassign a lost worker after this lease expires. Default 6000 ms. */
  workerLeaseMs?: number;
  /** Maximum credits borrowed per dimension per transfer. Defaults to 32,768. */
  quotaBatchSize?: number;
  connectionString?: string;
  cluster?: boolean;
  /** Verify synchronous AOF and no eviction on each standalone connection before queue use. */
  requireAof?: boolean;
  namespace?: string;
  /** Keep completed IDs for this many milliseconds. Defaults to 60,000 (1 minute). */
  completionGraceMs?: number;
  /** Sweep retained IDs without volatile keys. Defaults to true for cluster mode. */
  persistentHistory?: boolean;
  onIdleError?: (error: Error) => void;
  connectTimeoutMs?: number;
  /** Maximum time in the publisher pipeline or waiting for a command reply. Default 10 s. */
  commandTimeoutMs?: number;
  /** Concurrent requests per dedicated publishing connection. */
  pipelineDepth?: number | 'auto';
  pipelineConnections?: number;
  /** Supply a private CA for a rediss:// connection. Certificate verification remains enabled. */
  ca?: string | Buffer;
}

// Keep this order in sync with the Lua KEYS bindings.
const eventKeys = ['state', 'bodies', 'history', 'timers', 'groups', 'subscriptions', 'ready', 'dead'];
const fixed = [...eventKeys, 'groupTimers', 'legacy', 'legacyTimers', 'legacyBodies', 'legacyHistory', 'members'];
const deadlineNames = ['state', 'history', 'timers', 'groups', 'groupTimers', 'legacyTimers', 'legacyHistory', 'single'];

const clock = String.raw`
local stamp=call('TIME')
local now=tonumber(stamp[1])*1000+math.floor(tonumber(stamp[2])/1000)
`;

// Keep the full scripts' m:due entry point for existing clients. The JS
// timer can start on a cold server without loading a whole delivery script.
const checkDeadlines = String.raw`
local s,h,t,g,gt,lt,lr,f=unpack(KEYS)
if expected and call('HGET',g,'#gate')~=expected then return 7 end
local layout=call('HGET',s,'#bin')
local single=call('HGET',f,'p')
local events=(layout and layout~='2') or (single and now>=(tonumber(call('HGET',f,'end')) or 0))
local ok=redis.acl_check_cmd
local function due(key) return call('ZRANGEBYSCORE',key,'-inf',now,'LIMIT',0,1)[1] end
-- Missing indexes must not mask a range-read permission error.
local function allowed(k) return ok('ZRANGEBYSCORE',k,0,1) end
local function idle(...)
    return ok('EXISTS',...) and call('EXISTS',...)==0 and allowed(gt) and allowed(lt) and allowed(lr)
end
-- With event state, check its timers directly (often nonempty with future deadlines).
if not layout and idle(t,h,gt,lt,lr) and allowed(t) and allowed(h) then return events and 1 or 0 end
events=events or due(t) or due(h)
if layout and idle(gt,lt,lr) then return events and 1 or 0 end
return (events and 1 or 0)+(due(gt) and 2 or 0)+((due(lt) or due(lr)) and 4 or 0)
`;
// With nothing due, also report the wait until the next timer. Finished IDs can expire late.
const deadlineText = `local call=redis.call
local expected=ARGV[2]~='' and ARGV[2]
${clock}
local function check()
${checkDeadlines}
end
local due=check()
if due>0 then return {due} end
local soon=call('HGET',KEYS[8],'p') and tonumber(call('HGET',KEYS[8],'end'))
for _,i in ipairs({3,5,6}) do
    local at=tonumber(call('ZRANGEBYSCORE',KEYS[i],'('..now,'+inf','WITHSCORES','LIMIT',0,1)[2])
    if at and (not soon or at<soon) then soon=at end
end
return {0,soon and soon-now}`;
const deadlineScript = { text: deadlineText, sha: createHash('sha1').update(deadlineText).digest('hex') };

const common = String.raw`
local op,p=ARGV[1],cjson.decode(ARGV[2])
local call,encode,decode=redis.call,cjson.encode,cjson.decode
${clock}
if op=='m:due' then
    local expected=p.layout
    ${checkDeadlines}
end
local S,B,H,T,G,C,R,D,GT,L,LT,LB,LR,GL=unpack(KEYS)
local F,J=KEYS[#KEYS-1],KEYS[#KEYS]
local singleRoute
local A=p.dispatch and KEYS[#KEYS-2]
local freed=false
local publishEpoch,verifiedLane
-- A request answered without the full script leaves its reply here, or what it found in eventState.
local eventState,reply={}
-- Background ticks with empty indexes need no budget or delivery helpers.
-- A pending shard edit still runs the normal coordination and recovery path.
local dueTimers,dueHistory
if (op=='g:maintain' or op=='l:tick') and not p.rev and not p.ticket and not p.blocked
    and (not p.layout or call('HGET',G,'#gate')==p.layout) then
    if op=='g:maintain' then
        dueTimers=call('ZRANGEBYSCORE',GT,'-inf',now,'LIMIT',0,p.background and 16 or 1)
        if #dueTimers==0 then return nil end
    else
        dueTimers=call('ZRANGEBYSCORE',LT,'-inf',now,'LIMIT',0,p.limit)
        dueHistory=call('ZRANGEBYSCORE',LR,'-inf',now,'LIMIT',0,p.limit)
        if #dueTimers==0 and #dueHistory==0 then return 0 end
    end
end
`;

const commonState = String.raw`
-- Over maxmemory, Valkey refuses a script's first growing write but none after another write.
-- A no-op delete lets everything except publication run, so consumers can drain a full server.
if reply==nil and op~='e:publish' and op~='e:pack' and op~='l:put' and op~='e:restore' and op~='e:prime' then
    redis.pcall('HDEL',S,'')
end
local function body(i) return ARGV[(p.vector and 3 or 2)+i] end
local function idx(i) return KEYS[14+i] end
`;

// Lua 5.1 walks the open upvalue list for every captured local. Nesting the rest of the
// script makes this context an upvalue, which closures copy directly.
const commonHelpers = String.raw`
local function wake(bodies,state,history,dead,knownSize)
    if (knownSize or call('HLEN',bodies))>0 then return end
    call('PERSIST',state)
    call('PERSIST',history)
    if dead then call('PERSIST',dead) end
end
-- A volatile key can be evicted before its deadline. Sweep history explicitly.
local function idle(bodies,state,history,dead)
    if not freed or call('HLEN',bodies)>0 then return end
    if bodies==B then
        -- An empty body hash cannot prove that damaged deliveries have drained.
        if redis.pcall('ZCARD',R)~=0 or redis.pcall('ZCARD',T)~=0 or redis.pcall('ZCARD',D)~=0 then return end
        if A then call('DEL',A) end
    end
    if call('ZCARD',history)>0 then
        if not p.persist then
            local deadline=call('ZREVRANGE',history,0,0,'WITHSCORES')[2]
            call('PEXPIREAT',state,deadline)
            call('PEXPIREAT',history,deadline)
            if dead then call('PEXPIREAT',dead,deadline) end
        end
        return
    end
    call('DEL',state)
    if dead then call('DEL',dead) end
end
`;

function script(suffix: string, sharded = false) {
  const cleanup = suffix === legacyLua ? 'idle(LB,L,LR,idx(2))' : 'idle(B,S,H)';
  const text = [
    common,
    suffix === eventLua ? directLua : '',
    commonState,
    'return (function()',
    commonHelpers,
    `if reply~=nil then ${cleanup}; return reply end`,
    suffix === eventLua ? sharedAck + idleDispatch + singlePages : '',
    groupBudgetLua,
    retentionValidation,
    sharded ? controlLua : '',
    'local function execute()',
    retentionControl,
    groupLua,
    suffix,
    'end',
    'local reply=execute()',
    sharded ? appliedLua : '',
    cleanup,
    "if p.leaseClock and type(reply)=='table' and #reply>0 then reply[#reply+1]=now end",
    'return reply',
    'end)()',
  ].join('\n').replace(/^[ \t]+$/gm, '');
  return { text, sha: createHash('sha1').update(text).digest('hex') };
}
const oneScripts = [offerOne, turnOne, turnFanout].map(text => ({ text, sha: createHash('sha1').update(text).digest('hex') }));
const events = script(eventLua);
const legacy = script(legacyLua);
const partitioned = [script(eventLua, true), script(legacyLua, true)] as const;

export const sdkScripts = {
  events: events.text, legacy: legacy.text, sharded: partitioned[0].text,
  offer: offerOne, turn: turnOne, fanout: turnFanout,
  'sharded-legacy': partitioned[1].text, membership: membership.text,
};

export interface Placement {
  owns?: () => boolean;
  index: number;
  tag: string;
  layout: string;
}

function connect(options: ConnectionOptions): Redis | Cluster {
  if (options.url && options.connectionString && options.url !== options.connectionString)
    throw new Error('Conflicting endpoints');
  const url = endpoint(options.url ?? options.connectionString ?? process.env.VALKEY_URL ?? 'redis://127.0.0.1:6379');
  if (isServerless(url)) {
    checkWriter(url);
    if (!options.cluster || options.persistentHistory === false)
      throw new TypeError('Use cluster mode and persistent history with ElastiCache Serverless');
  }
  const host = url.hostname.replace(/^\[|\]$/g, '');
  if (!host || (options.ca && url.protocol !== 'rediss:')) throw new Error('Invalid host or TLS options');
  const port = Number(url.port || 6379);
  const config: RedisOptions = {
    username: url.username ? decodeURIComponent(url.username) : undefined,
    password: url.password ? decodeURIComponent(url.password) : undefined,
    tls: url.protocol === 'rediss:' ? { servername: host, ca: options.ca, rejectUnauthorized: true, minVersion: 'TLSv1.2' } : undefined,
    connectTimeout: Math.min(options.connectTimeoutMs ?? 5000, options.commandTimeoutMs ?? 10000),
    commandTimeout: options.commandTimeoutMs ?? 10000,
    // A disconnected write may have succeeded. Reject every outstanding request immediately.
    autoResendUnfulfilledCommands: false,
    maxRetriesPerRequest: 0,
    // Send claims and ACKs immediately. Producers already batch before submission.
    enableAutoPipelining: false,
    lazyConnect: true,
    enableReadyCheck: false,
    // A socket that closes during CLIENT SETINFO leaves the driver ready without a connection.
    disableClientInfo: true,
  };
  if (options.requireAof !== undefined && typeof options.requireAof !== 'boolean')
    throw new TypeError('Expected a boolean requireAof');
  if (options.cluster) {
    if (options.requireAof) throw new TypeError('requireAof is limited to standalone Valkey connections');
    return new Cluster([{ host, port }], {
      redisOptions: config,
      lazyConnect: true,
      enableReadyCheck: false,
      enableAutoPipelining: false,
      scaleReads: 'master',
      retryDelayOnFailover: 0,
      slotsRefreshTimeout: config.connectTimeout,
      dnsLookup: (name, cb) => cb(null, name),
      clusterRetryStrategy: (n) => (n <= 3 ? 100 * n : null),
    });
  }
  const Client = options.requireAof ? DurableRedis : Redis;
  return new Client({ ...config, enableOfflineQueue: false, host, port });
}

// ioredis generates binary EVAL methods at runtime but omits them from its types.
type BinaryClient = (Redis | Cluster) & {
  evalshaBuffer(sha: string, count: number, ...args: (string | Buffer)[]): Promise<unknown>;
  evalBuffer(script: string, count: number, ...args: (string | Buffer)[]): Promise<unknown>;
};

const CLAIM_ROUTES = 16;
const MAX_CLAIMS = CLAIM_ROUTES * MAX_FANOUT;

type PageAck = { lane: string; name: string; ids: string[]; turn?: boolean; individual?: boolean };
type AckPage = [lane: string, scheduled: boolean | null, tokens: string[]];
// Reuse the validated page total without adding it to the wire request.
export const ackTotal = Symbol('ackTotal');
type JointAck = { groups: readonly string[]; [ackTotal]?: number } & ({ pages: AckPage[] } | { lane: string; ids: string[] });
type JointBatch = {
  groups: readonly string[];
  calls: { data: JointAck; count: number; result: PromiseWithResolvers<number> }[];
  pages: number;
  frames: number;
  count: number;
};
type PendingAck = { data: PageAck; count: number; result: PromiseWithResolvers<number> };
type Claim = {
  lane: string; name: string; scheduled: boolean; seed: string; limit: number; worker?: string;
  decode?: boolean; previous?: string; cold?: unknown; rebalanced?: boolean; leaseClock?: boolean; fair?: true;
  split?: (rows: any[]) => unknown[];
  reference?: (reply: any[], key: string) => boolean;
};
type FrameRow = [Buffer, Buffer | null, null, Buffer, Buffer | null, Buffer?];

// Share bytes, never leases. Each call still has its own Valkey command and outcome.
class FrameFlight {
  issued = 0;
  pending = 0;
  private sources?: Map<string, FrameRow>;
  private waiting?: Map<string, { meta: Buffer; ready: PromiseWithResolvers<FrameRow> }>;

  constructor(readonly id: string, private readonly recover: (key: string, meta: Buffer) => Promise<FrameRow>) {}

  finish(reply: unknown, reference?: Claim['reference']): Promise<void> | undefined {
    try {
      if (!Array.isArray(reply) || !Buffer.isBuffer(reply[0]?.[5])) return;
      if (reply[0][6] && reference?.(reply, reply[0][6].toString())) {
        reply[0].length = 1;
        return;
      }
      const row: FrameRow = reply[0];
      const key = row[5]!.toString();
      row.length = 5;
      if (row[1]) {
        (this.sources ??= new Map()).set(key, row);
        this.waiting?.get(key)?.ready.resolve(row);
        this.waiting?.delete(key);
        return;
      }
      const copy = (source: FrameRow) => {
        row[1] = source[1];
        row[3] = source[3];
        row[4] = source[4];
      };
      const source = this.sources?.get(key);
      if (source) { copy(source); return; }
      const waiting = this.waiting ??= new Map();
      let entry = waiting.get(key);
      if (!entry) waiting.set(key, entry = { meta: row[0], ready: Promise.withResolvers<FrameRow>() });
      return entry.ready.promise.then(copy);
    } finally {
      // Redirects and script loads can reorder replies. Recover only missing frames.
      if (!--this.pending && this.waiting)
        for (const [key, entry] of this.waiting) entry.ready.resolve(this.recover(key, entry.meta));
    }
  }
}

type PendingClaim = { data: Claim; result: PromiseWithResolvers<unknown> };
export type SharedClaim = {
  root: string; due: number; source: { remaining: number; plain?: Buffer; ids?: string };
};

// Group complete route/subscriber pairs. Keep the input order for quota fallback and replies.
function claimPlan(items: PendingClaim[]) {
  const first = items[0].data;
  const groups: string[] = [];
  let differentWorkers = false;
  for (const { data } of items) {
    if (data.limit !== first.limit || data.leaseClock !== first.leaseClock) return;
    if (data.worker !== first.worker) differentWorkers = true;
    if (!groups.includes(data.name)) {
      if (groups.length === MAX_FANOUT) return;
      groups.push(data.name);
    }
  }
  const width = groups.length;
  if (items.length % width || items.length > width * CLAIM_ROUTES) return;
  const routes: string[] = [], order: number[] = [], seen: number[] = [];
  const workers = differentWorkers ? new Array<string | false>(items.length) : undefined;
  let previous: Claim | undefined, index = -1;
  for (const { data } of items) {
    if (previous?.lane !== data.lane || previous.scheduled !== data.scheduled) {
      previous = data;
      const route = (data.scheduled ? '1' : '0') + data.lane;
      index = routes.indexOf(route);
      if (index < 0) {
        if (routes.length * width === items.length) return;
        index = routes.push(route) - 1;
        seen.push(0);
      }
    }
    const group = groups.indexOf(data.name);
    if (seen[index] & (1 << group)) return;
    seen[index] |= 1 << group;
    const slot = index * width + group;
    order.push(slot);
    if (workers) workers[slot] = data.worker ?? false;
  }
  const request = { coalesced: true, groups, routes, workers, worker: workers ? undefined : first.worker,
    seed: first.seed, perRoute: first.limit, limit: routes.length * first.limit, leaseClock: first.leaseClock };
  return { request, order };
}

function splitClaims(reply: unknown, plan: NonNullable<ReturnType<typeof claimPlan>>['request']) {
  const n = plan.groups.length;
  if (!Array.isArray(reply) || reply.length !== plan.routes.length + Number(!!plan.leaseClock))
    throw new Error('Unexpected claim count');
  const leaseClock = plan.leaseClock ? reply.pop() : undefined;
  if (plan.leaseClock && !Number.isFinite(leaseClock)) throw new Error('Invalid claim clock');
  const results = [];
  for (const row of reply) {
    if (Array.isArray(row) && row.length === 0) {
      for (let i = 0; i < n; i++) results.push([]);
      continue;
    }
    if (n === 1) {
      if (!Array.isArray(row) || row.length !== 5 || !Buffer.isBuffer(row[0]) || !Buffer.isBuffer(row[1]) ||
          !Buffer.isBuffer(row[3]) || !row[3].length || row[3].length % 16 || row[3].length > plan.perRoute * 16)
        throw new Error('Invalid claim');
      results.push(plan.leaseClock ? [row, leaseClock] : [row]);
      continue;
    }
    const [meta, data, ids, schedule, roots, deadlines] = row;
    if (!Buffer.isBuffer(meta) || !Buffer.isBuffer(data) || !Buffer.isBuffer(ids) || !ids.length || ids.length % 16 || ids.length > plan.perRoute * 16 ||
        (schedule && (!Buffer.isBuffer(schedule) || schedule.length !== ids.length / 16 * 3)) ||
        !Buffer.isBuffer(roots) || roots.length !== 34 * n || !Array.isArray(deadlines) || deadlines.length !== n ||
        !deadlines.every(Number.isSafeInteger)) throw new Error('Invalid shared claim');
    const tokens = roots.toString('ascii');
    const source = { remaining: n };
    for (let i = 0; i < n; i++) {
      const lease: SharedClaim = { root: tokens.slice(i * 34, (i + 1) * 34), due: deadlines[i], source };
      const event = [meta, data, null, ids, schedule, lease];
      results.push(plan.leaseClock ? [event, leaseClock] : [event]);
    }
  }
  return results;
}

type LaneProbe = { lanes: string[]; eligibleOnly: true };
type PageScan = { scan: string[]; cursor: number; groups: string[]; scheduled?: boolean; ids?: unknown };
type Denial = { stamp: string; from: number; until: number; keep: number[]; idle?: string };

// One observation per distinct key and turn. Bound callers as well as keys.
export class GroupReads<T> {
  private batch?: {
    count: number;
    keys: string[];
    positions: Map<string, number>;
    result: PromiseWithResolvers<T[]>;
  };

  constructor(private readonly submit: (keys: string[]) => Promise<T[]>) {}

  async get(key: string) {
    if (!this.batch) {
      this.batch = { count: 0, keys: [], positions: new Map(), result: Promise.withResolvers() };
      queueMicrotask(() => this.flush());
    }
    const batch = this.batch;
    let index = batch.positions.get(key);
    if (index === undefined) {
      index = batch.keys.push(key) - 1;
      batch.positions.set(key, index);
    }
    if (++batch.count === 128) this.flush();
    return (await batch.result.promise)[index];
  }

  flush() {
    const batch = this.batch;
    if (!batch) return;
    this.batch = undefined;
    batch.result.resolve(this.submit(batch.keys));
  }
}

export function checkGroupRows(rows: unknown, count: number): asserts rows is (Buffer | null)[] {
  if (!Array.isArray(rows) || rows.length !== count ||
      rows.some(v => v !== null && !Buffer.isBuffer(v))) throw new Error('Invalid group information');
}

export class Engine {
  private readonly templates = new Map<string, ReturnType<typeof template>>();
  private readonly pipelines?: Pipeline[];
  private readonly extension: string;
  private readonly publishExtension: string;
  readonly grace: number;
  private readonly keys: string[];
  private readonly fifo: string[];
  private readonly suffix: string[];
  private cooling?: Promise<void>;
  private offers = 0;
  private retryAfter = 0;
  private liveRoute?: string;
  private probe?: { route: string; cold: Promise<boolean> };
  private priming?: { route: string; pending: Promise<number> };
  private readonly oneHeaders = Array.from({ length: oneScripts.length }, () => new Map<string, ReturnType<typeof singleTemplate>>());
  private readonly eventKeys: string[];
  private readonly deadlineKeys: string[];
  private readonly dueKeys: string[];
  private readonly controlKeys: string[];
  private readonly prefix: string;
  private readonly client: BinaryClient;
  private readonly producers: BinaryClient[];
  private readonly slots: { client: BinaryClient; ready?: Promise<void> }[];
  private readonly autoBatch: boolean;
  private readonly writes?: PackedWrites;
  private claims?: PendingClaim[];
  private emptyClaim = false;
  private acks?: PendingAck[];
  private jointAcks?: JointBatch;
  private batchGate?: Promise<void>;
  private readonly timeout: number;
  private readonly writer = { cursor: 0 };
  private readonly inflight = new Set<Promise<unknown>>();
  private closed = false;

  constructor(
    options: ConnectionOptions & { autoBatch?: boolean | AutoBatchOptions },
    private readonly placement?: Placement,
    shared?: Engine,
    private readonly deadlines = new CommandDeadlines()
  ) {
    const name = options.namespace ?? 'default';
    checkNamespace(name);
    if (!placement && options.namespaceSlots !== undefined && options.namespaceSlots !== false)
      throw new TypeError('namespaceSlots requires shards');
    this.grace = options.completionGraceMs ?? 60_000;
    if (!Number.isSafeInteger(this.grace) || this.grace < 0 || this.grace > 31536000000) {
      throw new RangeError('completionGraceMs must be 0..31536000000');
    }
    const {
      pipelineDepth: depth = options.shards ? 'auto' : 1,
      pipelineConnections: width = 1,
      connectTimeoutMs = 5000,
      commandTimeoutMs = 10000,
      cluster = false,
    } = options;
    if (
      (depth !== 'auto' && (!Number.isInteger(depth) || depth < 1 || depth > 64)) ||
      !Number.isInteger(width) ||
      width < 1 ||
      width > 32
    ) {
      throw new RangeError('Expected pipelineDepth auto or 1..64 and pipelineConnections 1..32');
    }
    if (
      typeof cluster !== 'boolean' ||
      !Number.isInteger(connectTimeoutMs) ||
      connectTimeoutMs < 1 ||
      connectTimeoutMs > 2147483647 ||
      !Number.isInteger(commandTimeoutMs) ||
      commandTimeoutMs < 1 ||
      commandTimeoutMs > 2147483647
    ) {
      throw new TypeError('Invalid connection options');
    }
    this.autoBatch = options.autoBatch !== false;
    if (!placement && this.autoBatch && !this.grace)
      this.writes = new PackedWrites(options.autoBatch, (_, p, bodies) => this.request('e:pack', p, bodies));
    this.timeout = commandTimeoutMs;
    this.prefix = placement ? '{' + placement.tag + '}:' : '{tammar:' + name + '}:';
    this.extension = placement ? ',"shardIndex":' + placement.index + ',"layout":"' + placement.layout + '"' : '';
    const persistent = options.persistentHistory ?? cluster;
    if (typeof persistent !== 'boolean') throw new TypeError('Expected boolean persistentHistory');
    if (persistent) this.extension += ',"persist":true';
    if (options.readyFanout) this.extension += ',"dispatch":true';
    this.publishExtension = this.extension + ',"grace":' + this.grace;
    this.fifo = [this.prefix + 'single', this.prefix + 'fifo'];
    this.suffix = options.readyFanout ? [this.prefix + 'dueLanes', ...this.fifo] : this.fifo;
    this.keys = fixed.map((k) => this.prefix + k);
    this.deadlineKeys = deadlineNames.map(k => this.prefix + k);
    this.dueKeys = dueKeys.map(k => this.prefix + k);
    this.controlKeys = this.keys.concat(this.suffix);
    this.eventKeys = this.keys.slice(0, eventKeys.length).concat(this.suffix);
    const open = () => {
      const client = connect(options) as BinaryClient;
      const report = options.onIdleError ?? warnIdle;
      client.on('error', (err: Error) => { redact(err); report(err); });
      return client;
    };
    if (shared) {
      this.writer = shared.writer;
      this.client = shared.client;
      this.producers = shared.producers;
      this.slots = shared.slots;
      this.pipelines = shared.pipelines;
      return;
    }
    this.client = open();
    this.producers = (depth !== 'auto' && depth > 1) || width > 1 ? Array.from({ length: width }, open) : [];
    if (depth === 'auto') this.pipelines = Array.from({ length: width }, () => new Pipeline());
    this.slots = Array.from({ length: depth === 'auto' ? 0 : this.producers.length * depth }, (_, i) => ({
      client: this.producers[i % width],
    }));
  }

  async warmup(): Promise<void> {
    if (this.closed) throw new Error('Queue closed');
    await Promise.all([this.client, ...this.producers].map(async (c) => {
      if (!online(c)) await connected(c, this.timeout);
      await c.ping().catch((e) => failed(c, e));
    }));
    const servers = this.client instanceof Cluster ? this.client.nodes('master') : [this.client];
    const scripts = [...(this.placement ? partitioned : [events, legacy]), ...oneScripts, deadlineScript, ...(this.placement ? [dueProbe] : [])];
    await Promise.all(servers.map(async (c) => {
      const exists = await c.script('EXISTS', ...scripts.map((s) => s.sha))
        .catch((e) => failed(c, e)) as number[];
      const missing = scripts.filter((_, i) => !exists[i]);
      if (!missing.length) return;
      const pipeline = c.pipeline();
      for (const s of missing) pipeline.script('LOAD', s.text);
      const replies = await pipeline.exec();
      for (const [i, s] of missing.entries()) {
        const result = replies?.[i];
        if (result?.[0]) failed(c, result[0]);
        if (result?.[1] !== s.sha) throw new Error('Valkey script digest mismatch');
      }
    }));
  }

  private async evaluate({ text, sha }: { text: string; sha: string }, op: string, keys: string[], args: (string | Buffer)[]) {
    if (!online(this.client)) await connected(this.client, this.timeout);
    try {
      return await this.client.evalshaBuffer(sha, keys.length, ...keys, ...args);
    } catch (err) {
      if (!(err instanceof Error) || !err.message.startsWith('NOSCRIPT ')) failed(this.client, err, keys[0], op);
      return await this.client.evalBuffer(text, keys.length, ...keys, ...args)
        .catch((e) => failed(this.client, e, keys[0], op));
    }
  }

  async membership(key: string, member: string, lease: number, count: number): Promise<string> {
    const live = this.prefix + key;
    return String(await this.evaluate(membership, 'membership', [live, live + ':plan'], [member, String(lease), String(count)]));
  }

  /** Read or rebuild the replicated configuration of this shard. */
  configuration(...args: (string | Buffer)[]): Promise<any> {
    return this.evaluate(repairScript, 'repair', [this.keys[4], this.keys[5], this.keys[13], this.keys[8]], args);
  }

  /** Whether a claim on this route may find work. A failed check leaves the answer to the claim. */
  async mayClaim(route: string): Promise<boolean> {
    return await this.evaluate(dueProbe, 'due', this.dueKeys, [this.placement!.layout, route]).catch(() => 1) !== 0;
  }

  /** Read the namespace's layout, storing the given value if there is none. */
  async manifest(key: string, value?: string): Promise<string | null> {
    const layout = this.placement!.layout;
    if (!online(this.client)) await connected(this.client, this.timeout);
    const fail = (e: unknown) => failed(this.client, e, key, 'manifest');
    if (value !== undefined) await this.client.set(key, value, 'NX').catch(fail);
    const found = await this.client.get(key).catch(fail) as string | null;
    if (found !== null && found !== layout && found !== '+' + layout) throw new Error('Shard topology mismatch');
    if (value === layout && found !== layout) await this.client.set(key, layout).catch(fail);
    return found;
  }

  /** The shard's configuration state. Undefined when the shard has none. */
  async revision() {
    const layout = this.placement!.layout;
    const key = this.keys[4];
    if (!online(this.client)) await connected(this.client, this.timeout);
    const [gate, done, seq, request, ticket, applied] = await this.client
      .hmget(key, '#gate', '#done', '#seq', '#request', '#ticket', '#applied')
      .catch((e: unknown) => failed(this.client, e, key, 'revision'));
    if (!gate) return;
    if (gate !== layout && !/^\d+$/.test(gate)) throw new Error('Shard topology mismatch');
    return { active: gate === layout, pending: !!request, done: done ?? '0', seq: seq ?? '0',
      latest: Math.max(Number(done), gate === layout ? 0 : Number(gate)), applied: Number(applied), ticket: Number(ticket) };
  }

  private header(mode: number, route: string) {
    const headers = this.oneHeaders[mode];
    const current = headers.get(route);
    if (current) return current;
    if (headers.size >= 16) headers.clear();
    const h = singleTemplate(oneScripts[mode].sha, this.fifo, route,
      this.placement ? this.keys[4] : undefined, this.placement?.layout);
    headers.set(route, h);
    return h;
  }

  // Only route initialization is shared. Each offer keeps its own ID and reply.
  private prime(route: string, at: number | false) {
    const active = this.priming;
    if (active && active.route === route) return active.pending;
    // Ordinary publication repairs a lost shard.
    const pending = this.run('e:prime', { route, at }).catch(error => {
      if (lostShard(error)) return 0;
      throw error;
    }).finally(() => {
      if (this.priming?.pending === pending) this.priming = undefined;
    });
    this.priming = { route, pending };
    return pending;
  }

  async offer(route: string, id: string, signature: string, kind: string, encoded: boolean, body: Buffer, at: number | false) {
    // A shard has one compact route. Concurrent routes go straight to ordinary publication.
    if (this.probe && this.probe.route !== route) this.retryAfter = performance.now() + 100;
    if (this.retryAfter && performance.now() < this.retryAfter) return encoded ? body : Buffer.from(body);
    const header = this.header(0, route);
    const length = body.length;
    const command = singlePublish(header, id, signature, kind, encoded, body, at);
    this.offers++;
    let status: number | Buffer;
    try {
      // Concurrent publishers on a cold route share the setup call. Every
      // offer still checks its ID, schedule and route atomically in Valkey.
      const skip = this.probe?.route === route && await this.probe.cold;
      if (skip) status = -1;
      else if (!this.probe && this.liveRoute !== route) {
        const first = this.one(command, 0);
        this.probe = { route, cold: first.then(n => n === -1, () => false) };
        try { status = await first; }
        finally { this.probe = undefined; }
      } else status = await this.one(command, 0);
      if (status === -1 && (!this.retryAfter || performance.now() >= this.retryAfter) && await this.prime(route, at) === 1)
        status = await this.one(skip ? command : command.reissue(), 0);
    } finally {
      this.offers--;
    }
    // Absorb brief reader stalls without throttling a sequential producer.
    if (typeof status === 'number' && status > 512 && (this.cooling || this.offers > 0)) {
      const delay = status > 2048 ? 16 : status > 1024 ? 6 : 2;
      if (!this.cooling) this.cooling = new Promise(resolve => {
        setTimeout(() => { this.cooling = undefined; resolve(); }, delay);
      });
      await this.cooling;
    }
    if (status === -1 || status === -2) {
      this.liveRoute = undefined;
      this.retryAfter = performance.now() + 100;
      return encoded ? body : command.payload(length);
    }
    if (typeof status !== 'number' || status < 0) throw new Error('Unexpected offer result');
    this.liveRoute = route;
    return status;
  }

  async turn(route: string, previous: string, next: string, worker: string, mode: 1 | 2 = 1) {
    const header = this.header(mode, route);
    const row = await this.one(singleTurn(header, previous, next, worker), mode);
    if (row !== -3) return row;
    if (await this.run('e:renew', {}) !== 1) return -1;
    const fresh = await this.one(singleTurn(header, previous, next, worker), mode);
    return fresh === -3 ? -1 : fresh;
  }

  private async one(command: ReturnType<typeof singleTurn>, mode: number): Promise<number | Buffer> {
    if (this.closed) throw new Error('Queue closed');
    if (this.jointAcks) this.flushJointAcks();
    if (this.claims) this.flushClaims();
    if (this.acks) this.flushAcks();
    if (this.batchGate) await this.batchGate;
    this.observations?.flush();
    const client = this.client;
    if (!online(client)) await connected(client, this.timeout);
    if (this.closed) throw new Error('Queue closed');
    // The ordinary turn path can settle a previous receipt without polling.
    if (mode && this.placement?.owns?.() === false) return -4;
    if (client instanceof Redis) {
      if (client.stream?.destroyed) throw new BeforeDispatchError('Valkey connection closed before dispatch');
      combineWrites(client);
    }
    command.deadlines = this.deadlines;
    // The caller tracks the entire operation, including script reloads and retries.
    try {
      try {
        return await client.sendCommand(command) as number | Buffer;
      } catch (e) {
        if (!(e instanceof Error) || !e.message.startsWith('NOSCRIPT ')) throw e;
        this.deadlines.delete(command);
        if (mode && this.placement?.owns?.() === false) return -4;
        return await client.evalBuffer(oneScripts[mode].text, Number(command.args[1]), ...command.args.slice(2) as (string | Buffer)[]) as number | Buffer;
      }
    } catch (e) {
      return failed(client, e, this.fifo[0], mode ? 'e:claim' : 'e:publish');
    } finally {
      this.deadlines.delete(command);
    }
  }

  private observations?: GroupReads<Buffer | null | -8>;

  private async readGroups(keys: string[]) {
    const rows = await this.run('g:info', { keys });
    if (rows === -8 && this.placement) return keys.map(() => -8 as const);
    checkGroupRows(rows, keys.length);
    return rows;
  }

  // Each shard validates the hint before reading any subset. A miss performs one full poll.
  private denied?: Map<string, Denial>;

  private async discover(query: LaneProbe | PageScan) {
    const pages = 'scan' in query;
    const source = pages ? query.scan : query.lanes;
    const signature = () => pages ? 'p:' + query.scheduled + ':' + source.join(',') + ':' + query.groups[0] : JSON.stringify(query);
    let key = this.denied?.size ? signature() : '';
    let scope = key ? this.denied!.get(key) : undefined;
    if (pages && query.ids && scope?.idle) scope = undefined;
    let hits;
    if (scope) {
      const { stamp, from, until, keep, idle } = scope;
      const lanes = keep.map(i => source[i - 1]);
      const denied = idle ? [stamp, from, until, idle] : [stamp, from, until];
      if (pages) {
        // Preserve the next mode only when its original lane is still in the subset.
        const first = (query.cursor >> 1) % source.length + 1;
        const next = keep.findIndex(i => i >= first);
        const cursor = next < 0 ? 0 : 2 * next + (keep[next] === first ? query.cursor & 1 : 0);
        hits = await this.request('e:pages', { ...query, scan: lanes, cursor, denied });
      } else hits = await this.request('e:ready', { ...query, lanes, denied });
      if (hits === -6) {
        this.denied!.delete(key);
        scope = undefined;
      }
    }
    // A stale scope returns -6 before any ACK, timer or lease can change.
    if (!scope) hits = pages ? await this.request('e:pages', query) :
      await this.request('e:ready', source.length >= MIN_HINT_LANES ? { ...query, probe: randomUUID() } : query);
    if (!Array.isArray(hits)) return hits;
    if (Buffer.isBuffer(hits[0])) {
      const [revision, from, until, keep, rows, idle] = hits;
      key ||= signature();
      const denied = this.denied ??= new Map();
      if (denied.size >= 8 && !denied.has(key)) denied.clear();
      // A shorter query may exclude more lanes, but cannot extend the original proof.
      const previous = scope?.keep;
      denied.set(key, {
        stamp: revision.toString(), from, until: scope ? Math.min(scope.until, until) : until,
        keep: previous ? keep.map((i: number) => previous[i - 1]) : keep, idle: idle?.toString()
      });
      hits = rows;
    }
    if (scope) {
      for (let i = 0; i < hits.length; i++) {
        const hit = pages ? hits[i][0] : hits[i];
        const index = hit < 0 ? -scope.keep[-hit - 1] : scope.keep[hit - 1];
        if (pages) hits[i][0] = index;
        else hits[i] = index;
      }
    }
    return hits;
  }

  // Preserve turn order and combine only receipts from one uninterrupted lease.
  private compatible(items: PendingClaim[], data: Claim) {
    const first = items[0].data;
    if (!first.split || !data.split) return !first.split && !data.split;
    if (first.lane !== data.lane || first.name !== data.name || first.scheduled !== data.scheduled ||
        first.worker !== data.worker) return false;
    if (!first.previous || !data.previous) return !first.previous && !data.previous;
    return first.previous.endsWith('00') && data.previous.slice(0, 34) === first.previous.slice(0, 34) &&
      parseInt(data.previous.slice(34), 16) === items.length;
  }

  private enqueueClaim(data: Claim) {
    if (this.claims && !this.compatible(this.claims, data)) this.flushClaims();
    if (this.acks) this.flushAcks();
    this.observations?.flush();
    if (!this.claims) {
      const batch = this.claims = [] as PendingClaim[];
      const flush = () => { if (this.claims === batch) this.flushClaims(); };
      if (data.split && !data.previous) setImmediate(flush);
      else queueMicrotask(flush);
    }
    const result = Promise.withResolvers<unknown>();
    if (this.claims.push({ data, result }) === (data.split ? 64 : MAX_CLAIMS)) this.flushClaims();
    return result.promise;
  }

  private flushClaims() {
    const items = this.claims;
    if (!items) return;
    this.claims = undefined;
    const first = items[0].data;
    const split = items.length > 1 && first.split;
    const plan = !split && items.length > 1 && first.limit <= 64 && claimPlan(items);
    // The hint changes scheduling only. Every batch still probes Valkey, and
    // neither a delivery nor a receipt can be returned to two callers.
    const probe = this.emptyClaim && !split && !plan && items.length > 1 &&
      items.every(({ data }) => data.lane === first.lane && data.name === first.name &&
        data.scheduled === first.scheduled && data.limit === first.limit &&
        data.worker === first.worker && data.leaseClock === first.leaseClock);
    const active = () => this.placement?.owns?.() !== false;
    const separate = (start = 0) => {
      const owned = active();
      for (let i = start; i < items.length; i++) {
        const x = items[i];
        const data = owned ? x.data : x.data.previous && { ...x.data, limit: 0 };
        x.result.resolve(data ? this.request('e:claim', data) : []);
      }
    };
    if (!split && !plan && !probe && !this.batchGate) return separate();
    this.inOrder(async () => {
      try {
        if (split && active()) {
          const reply = await this.request('e:claim', {
            ...first, limit: items.length, whole: first.previous ? items.length : undefined,
          });
          if (this.placement && (reply === -8 || reply === -7 || reply === -10)) {
            for (let i = 0; i < items.length; i++)
              items[i].result.resolve(reply === -7 && i > 0 ? -10 : reply);
            return;
          }
          // Only an explicit preflight refusal permits separate execution.
          if (reply !== -4) {
            try {
              if (!Array.isArray(reply)) throw new Error('Invalid claim reply');
              const events = split(reply);
              if (events.length > items.length) throw new Error('Too many events');
              for (let i = 0; i < items.length; i++)
                items[i].result.resolve(i < events.length ? { single: events[i], length: 1 } : []);
            } catch (cause) { throw new UnknownOutcomeError('e:claim', cause); }
            return;
          }
        }
        if (plan && active()) {
          const reply = await this.request('e:joint', plan.request);
          if (reply === -8 && this.placement) {
            for (const x of items) x.result.resolve(-8);
            return;
          }
          if (reply !== -4) {
            let results;
            try { results = splitClaims(reply, plan.request); }
            catch (cause) { throw new UnknownOutcomeError('e:claim', cause); }
            for (let i = 0; i < items.length; i++) items[i].result.resolve(results[plan.order[i]]);
            return;
          }
        }
        if (probe && active()) {
          try {
            const reply = await this.request('e:claim', { ...first, probe: true });
            // A normal [] can mean a bounded sweep stopped before the next live
            // job. Only a verified empty index with no due timers is shareable.
            if (reply === -11) {
              for (const x of items) x.result.resolve([]);
              return;
            }
            items[0].result.resolve(reply);
          } catch (err) { items[0].result.reject(err); }
          separate(1);
        } else separate();
        await Promise.allSettled(items.map(x => x.result.promise));
      } catch (err) {
        const error = err instanceof UnknownOutcomeError ? new UnknownOutcomeError('e:claim', err.cause) : err;
        for (const x of items) x.result.reject(error);
      }
    });
  }

  // Routing is complete. Merge only consecutive whole-range ACKs on this shard.
  private enqueueAck(data: PageAck, count: number) {
    this.observations?.flush();
    if (!this.acks) {
      this.acks = [];
      queueMicrotask(() => this.flushAcks());
    }
    const result = Promise.withResolvers<number>();
    const items = this.acks;
    const n = items.push({ data, count, result });
    // Mixed subscribers can share frames even when they poll lanes in different orders.
    if (n === MAX_CLAIMS || (n === PAGE_FRAMES && !items.some(x => x.data.name !== data.name))) this.flushAcks();
    return result.promise;
  }

  private flushAcks() {
    if (!this.acks) return;
    const items = this.acks;
    this.acks = undefined;
    if (items.length === 1 && !this.batchGate) {
      items[0].result.resolve(this.request('e:ack', items[0].data));
      return;
    }
    this.inOrder(() => this.sendAcks(items));
  }

  private async sendAcks(items: PendingAck[]): Promise<void> {
    try {
      if (items.length > 1) {
        const lanes = [], ids = [];
        const name = items[0].data.name;
        let mixed = false, total = 0;
        for (const { data, count } of items) {
          lanes.push(data.lane);
          ids.push(count === 1 ? data.ids[0].slice(0, 34) + '#1' : data.ids[0]);
          mixed ||= data.name !== name;
          total += count;
        }
        const names = mixed ? items.map(x => x.data.name) : undefined;
        const n = await this.request('e:acks', { name: mixed ? undefined : name, names, lanes, ids, coalesced: true });
        if (n === total || (n === -8 && this.placement)) {
          for (const x of items) x.result.resolve(n === total ? x.count : -8);
          return;
        }
        if (n !== -4) throw new UnknownOutcomeError('e:ack', new Error('Unexpected page ACK count'));
        // A refused group may span more distinct frames than its lane order suggested.
        if (items.length > PAGE_FRAMES) {
          for (let i = 0; i < items.length; i += PAGE_FRAMES)
            await this.sendAcks(items.slice(i, i + PAGE_FRAMES));
          return;
        }
      }
      for (const x of items) x.result.resolve(this.request('e:ack', x.data));
      await Promise.allSettled(items.map(x => x.result.promise));
    } catch (error) {
      for (const x of items) x.result.reject(error);
    }
  }

  // Group only consecutive ACKs routed to this shard. A turn remains a separate operation.
  private enqueueJointAck(data: JointAck) {
    this.observations?.flush();
    const { groups } = data;
    const pages = 'pages' in data ? data.pages.length : 1;
    const cap = Math.min(PAGE_FRAMES, Math.floor(512 / groups.length));
    if (pages >= MAX_READY_PAGES || ('ids' in data && data.ids.length >= cap)) {
      if (this.jointAcks) this.flushJointAcks();
      return this.request('e:jointAck', data);
    }
    const width = groups.length * 34;
    const total = data[ackTotal];
    let frames = 0, count = total ?? 0;
    for (let i = 0; i < pages; i++) {
      const tokens = 'pages' in data ? data.pages[i][2] : data.ids;
      frames += tokens.length;
      if (total === undefined) {
        for (const token of tokens) count += Number(token.slice(width));
      }
    }
    let batch = this.jointAcks;
    if (batch && (batch.groups !== groups || batch.pages + pages > MAX_READY_PAGES ||
        batch.frames + frames > cap || batch.count + count > 1000)) {
      this.flushJointAcks();
      batch = undefined;
    }
    if (!batch) {
      if (frames >= cap || count >= 1000) return this.request('e:jointAck', data);
      batch = this.jointAcks = { groups, calls: [], pages: 0, frames: 0, count: 0 };
      queueMicrotask(() => this.flushJointAcks());
    }
    const result = Promise.withResolvers<number>();
    batch.calls.push({ data, count, result });
    batch.frames += frames;
    batch.count += count;
    batch.pages += pages;
    if (batch.pages === MAX_READY_PAGES || batch.frames === cap || batch.count === 1000) this.flushJointAcks();
    return result.promise;
  }

  private async flushJointAcks() {
    if (!this.jointAcks) return;
    const { groups, calls } = this.jointAcks;
    this.jointAcks = undefined;
    try {
      if (calls.length === 1) {
        calls[0].result.resolve(this.request('e:jointAck', calls[0].data));
        return;
      }
      const pages: AckPage[] = [], ends: number[] = [];
      for (const { data } of calls) {
        if ('pages' in data) pages.push(...data.pages);
        else pages.push([data.lane, null, data.ids]);
        ends.push(pages.length);
      }
      const reply = await this.request('e:jointAck', { groups, pages, ends });
      if (reply === -8 && this.placement) {
        for (const call of calls) call.result.resolve(-8);
        return;
      }
      if (!Array.isArray(reply) || reply.length !== calls.length ||
          reply.some((n, i) => !Number.isInteger(n) || n < 0 || n > calls[i].count))
        throw new UnknownOutcomeError('e:jointAck', new Error('Invalid joint ACK counts'));
      for (let i = 0; i < calls.length; i++) calls[i].result.resolve(reply[i]);
    } catch (error) {
      // The script may have committed. Never resend a missing or malformed reply.
      for (const call of calls) call.result.reject(error);
    }
  }

  private inOrder(send: () => Promise<void>) {
    // Later operations must not pass a possible fallback.
    const gate = this.batchGate = this.batchGate ? this.batchGate.then(send) : send();
    void gate.then(() => { if (this.batchGate === gate) this.batchGate = undefined; });
  }

  // Bits 1, 2 and 4 select consumer, group and legacy work respectively.
  // A failed read-only check must never prevent the independent sweeps.
  async maintenanceDue(): Promise<number> {
    return (await this.deadline())[0];
  }

  /** The due work, or 0 and the milliseconds until the next known timer. */
  async deadline(): Promise<[due: number, nextMs?: number]> {
    try {
      const [mask, next] = await this.run('m:due', {});
      if (Number.isInteger(mask) && mask >= 0 && mask <= 7) return [mask, next ?? undefined];
    } catch { /* Full sweeps report individual errors. */ }
    return [7];
  }

  run(op: string, params: object, bodies: Buffer[] = [], indexes: string[] = []): Promise<any> {
    if (this.closed) return Promise.reject(new Error('Queue closed'));
    if (op !== 'e:pack') this.writes?.flush();
    // A buffered observation already passed the ordering check at submission.
    if (op === 'g:info' && 'keys' in params && !('totals' in params)) return this.request(op, params);
    if (this.jointAcks && op !== 'e:jointAck') this.flushJointAcks();
    if (this.autoBatch && op === 'e:claim') {
      const data = params as Claim;
      if (data.decode && !data.fair && !data.cold && !data.rebalanced && !('ids' in params) &&
          ((data.limit === 1 && data.split && (!data.previous || data.previous[14] === '8')) ||
           (data.limit > 1 && (data.limit <= 64 || this.emptyClaim) && !data.previous)))
        return this.enqueueClaim(data);
    }
    if (this.claims) this.flushClaims();
    if (this.autoBatch && op === 'e:ack') {
      const data = params as PageAck;
      const token = !data.turn && !data.individual && data.ids?.length === 1 && data.ids[0];
      if (token && token[14] === '8') {
        // A single receipt can cover a range only at offset zero. Preflight verifies its length.
        const count = token[34] === '#' ? Number(token.slice(35)) : token.endsWith('00') ? 1 : 0;
        if (Number.isInteger(count) && count >= 1 && count <= 64) return this.enqueueAck(data, count);
      }
    }
    if (this.acks) this.flushAcks();
    if (this.batchGate) return this.batchGate.then(() => this.issue(op, params, bodies, indexes));
    if (this.autoBatch && op === 'e:jointAck' && 'groups' in params)
      return this.enqueueJointAck(params as JointAck);
    if (this.writes && op === 'e:pack') {
      const packet = params as Packet;
      if (packet.packedIds === undefined && !('routes' in params) && !('restore' in params) && !packet.fair && packet.ids?.length && packet.frames)
        return this.writes.run(0, packet, bodies);
      this.writes.flush();
    }
    return this.issue(op, params, bodies, indexes);
  }

  private issue(op: string, params: object, bodies: Buffer[], indexes: string[]): Promise<any> {
    if (op === 'e:ready' && 'eligibleOnly' in params && params.eligibleOnly)
      return this.discover(params as LaneProbe);
    if (op === 'e:pages' && 'scan' in params && (params as PageScan).scan.length >= MIN_HINT_LANES)
      return this.discover(params as PageScan);
    // Sharded changes already have a revision. Standalone edits carry their own marker.
    if (!this.placement && (op === 'g:state' || op === 'g:rate' || op === 'g:detach' ||
        op === 'g:groups' || op === 'g:quotas' || op === 'e:pause' || op === 'e:rate')) params = { ...params, change: randomUUID() };
    return this.request(op, params, bodies, indexes);
  }

  private lostClaim(op: string, params: object) {
    if (!this.placement?.owns || !pollsShard(op) || ('limit' in params && params.limit === 0) ||
        this.placement.owns()) return;
    // Split a combined request first. Its individual turns may each carry an ACK.
    return 'coalesced' in params || 'whole' in params ? -4 : assignmentLost;
  }

  /** A router recovers its shards itself. */
  readonly declared = new DeclaredGroups((op, params) => this.run(op, params));
  private flight?: FrameFlight;
  private readonly recoverFrame = async (body: string, meta: Buffer): Promise<FrameRow> => {
    const { frame, root, due } = JSON.parse(meta.toString());
    try {
      const data = await this.request('e:frame', { body, frame, root, due });
      if (!Array.isArray(data) || !Buffer.isBuffer(data[0]) || !Buffer.isBuffer(data[1]) ||
          (data[2] !== null && !Buffer.isBuffer(data[2]))) throw new Error('Missing leased frame');
      return [meta, data[0], null, data[1], data[2]];
    } catch (cause) { throw new UnknownOutcomeError('e:claim', cause); }
  };

  private async receiveFrame(sent: Promise<unknown>, flight: FrameFlight, reference?: Claim['reference']) {
    let reply;
    try {
      reply = await sent;
      return reply;
    } finally {
      if (this.flight === flight) this.flight = undefined;
      const wait = flight.finish(reply, reference);
      if (wait) await wait;
    }
  }

  private async request(op: string, params: object, bodies: Buffer[] = [], indexes: string[] = [], resent = false): Promise<any> {
    const input = params, content = bodies;
    if (this.closed && op !== 'e:frame') throw new Error('Queue closed');
    if (op === 'g:info' && 'key' in params && typeof params.key === 'string') {
      this.observations ??= new GroupReads<Buffer | null | -8>(keys => this.readGroups(keys));
      return this.observations.get(params.key);
    }
    this.observations?.flush();
    const checking = op === 'm:due';
    if (this.liveRoute && !checking && op !== 'e:ack' && op !== 'e:prime' && op !== 'e:renew') this.liveRoute = undefined;
    const isLegacy = op.startsWith('l:');
    const script = checking ? deadlineScript : this.placement ? partitioned[isLegacy ? 1 : 0] : isLegacy ? legacy : events;
    const keys = checking ? this.deadlineKeys : indexes.length
      ? this.keys.concat(indexes.map((k) => this.prefix + k), this.suffix)
      : op.startsWith('e:') && op !== 'e:stats'
        ? this.eventKeys
        : this.controlKeys;
    const publishing = op === 'e:publish' || op === 'e:pack' || op === 'l:put' || op === 'e:restore';
    const extension = publishing ? this.publishExtension : this.extension;
    let storage: Buffer | undefined;
    if (op === 'e:pack') {
      if ('pending' in params) sealBody(params as Packet, bodies);
      if ('schedule' in params && !Buffer.isBuffer(params.schedule)) throw new Error('Invalid schedule');
      // Preflight and write share the sealed shard's UUID vector.
      const { ids, packedIds, schedule, signatures, envelopes, ...metadata } = params as Packet & {
        vector?: number; unique?: boolean; digestVector?: boolean;
      };
      if (!this.placement && packedIds !== undefined) throw new Error('Unexpected ID vector');
      storage = envelopes;
      const raw = packedIds === undefined ? packIds(ids) : packedIds;
      if (!Buffer.isBuffer(raw) || !Array.isArray(ids) || !ids.length || ids.length > 1000 || raw.length !== ids.length * 16)
        throw new Error('Invalid ID vector');
      metadata.vector = ids.length;
      metadata.unique = ids.length >= 16 && native?.uniqueVector(raw) || undefined;
      params = metadata;
      bodies = [raw, ...bodies];
      if (signatures !== undefined) {
        if (!Buffer.isBuffer(signatures) || signatures.length !== SHA256_SIZE * ids.length)
          throw new Error('Invalid digest vector');
        metadata.digestVector = true;
        bodies.push(signatures);
      }
      if (schedule) bodies.push(schedule);
    }
    if (op === 'e:publish') {
      const columns = publishColumns(params as { items: unknown[][] });
      if (columns) {
        params = { ...params, items: undefined, rows: columns.rows, vector: columns.ids.length };
        bodies = [packIds(columns.ids), ...bodies];
      }
    }
    const claim = op === 'e:claim' ? params as Claim : undefined;
    let flight: FrameFlight | undefined;
    if (claim?.limit === 1 && claim.decode) {
      flight = this.flight ??= new FrameFlight(randomUUID(), this.recoverFrame);
      if (++flight.issued === 64) this.flight = undefined;
      flight.pending++;
    }
    const json = checking ? this.placement?.layout ?? '' : JSON.stringify(flight ? { ...params, flight: flight.id } : params);
    const data = checking || !extension ? json : json.length === 2 ? '{' + extension.slice(1) + '}' : json.slice(0, -1) + extension + '}';
    // Logical shards sharing one endpoint also share its connection rotation.
    const cursor = this.writer.cursor;
    const auto = publishing ? this.pipelines?.[cursor] : undefined;
    const slot = this.slots.length && publishing ? this.slots[cursor] : undefined;
    const client = slot?.client ?? (auto && this.producers[cursor]) ?? this.client;
    if (auto || slot) this.writer.cursor = (cursor + 1) % (this.pipelines?.length ?? this.slots.length);
    const deadline = auto || slot?.ready ? performance.now() + this.timeout : 0;
    const leaseClock = 'leaseClock' in params && params.leaseClock === true;
    let dispatched = 0;
    const execute = async () => {
      if (!online(client)) {
        if (deadline && performance.now() >= deadline) throw new BeforeDispatchError('Publisher timed out before dispatch');
        await connected(client, this.timeout);
      }
      if (this.placement?.owns) {
        const lost = this.lostClaim(op, params);
        if (lost !== undefined) return lost;
      }
      if (deadline && performance.now() >= deadline) throw new BeforeDispatchError('Publisher timed out before dispatch');
      // A timed-out socket can still report ready until its close event.
      if (client instanceof Redis && client.stream?.destroyed)
        throw new BeforeDispatchError('Valkey connection closed before dispatch');
      const single = (op === 'e:ack' && (params as { ids?: string[] }).ids?.length === 1) ||
        (op === 'e:publish' && bodies.length === 1) ||
        ((op === 'e:claim' || op === 'e:joint') && (params as { limit: number }).limit === 1);
      // Start the server on the first requests while the next ones are encoded.
      if (single && client instanceof Redis && client.commandQueue.length >= 16) combineWrites(client);
      try {
        if (leaseClock) dispatched = performance.now();
        if ((keys === this.eventKeys && (publishing || op === 'e:claim' || op === 'e:ack' || op === 'e:joint' || op === 'e:jointAck' ||
            op === 'e:dispatch' || op === 'e:pages' || op === 'e:acks' || op === 'e:ready')) ||
            keys === this.deadlineKeys || (keys === this.controlKeys && (op.startsWith('g:') || op.startsWith('m:')))) {
          let header = this.templates.get(op);
          if (!header) this.templates.set(op, header = template(script.sha, keys, op));
          const command = new EventCommand(header, data, bodies, storage);
          command.deadlines = this.deadlines;
          try {
            return await client.sendCommand(command);
          } finally {
            this.deadlines.delete(command);
          }
        }
        return await client.evalshaBuffer(script.sha, keys.length, ...keys, op, data, ...bodies);
      } catch (err) {
        // Only a cache miss proves that the operation never ran.
        if (!(err instanceof Error) || !err.message.startsWith('NOSCRIPT ')) throw err;
        const lost = this.lostClaim(op, params);
        if (lost !== undefined) return lost;
        if (leaseClock) dispatched = performance.now();
        return client.evalBuffer(script.text, keys.length, ...keys, op, data, ...bodies);
      }
    };
    const sent = auto ? auto.send(execute) : slot?.ready ? slot.ready.then(execute) : execute();
    if (slot)
      slot.ready = sent.then(
        () => {},
        () => {}
      );
    const received = flight ? this.receiveFrame(sent, flight, claim?.reference) : sent;
    this.inflight.add(received);
    try {
      const reply = await received;
      if (claim && claim.limit > 1) this.emptyClaim = reply === -11 || (Array.isArray(reply) && !reply.length);
      if (leaseClock && Array.isArray(reply) && reply.length) {
        const server = reply[reply.length - 1];
        if (!Number.isSafeInteger(server)) throw new Error('Invalid claim clock');
        // Translate a server deadline to elapsed local time. Dispatch precedes the sample.
        reply[reply.length - 1] = dispatched - server;
      }
      return reply;
    } catch (error) {
      if (error instanceof UnknownOutcomeError) throw error;
      if (!resent && !this.placement && await this.declared.recover(error))
        return this.request(op, input, content, indexes, true);
      failed(client, error, keys[0], op);
    } finally {
      this.inflight.delete(received);
    }
  }

  async json(op: string, params: object, indexes: string[] = []): Promise<any> {
    const data = await this.run(op, params, [], indexes);
    return data == null ? null : JSON.parse(data.toString());
  }

  async close(): Promise<void> {
    this.writes?.flush();
    if (this.jointAcks) this.flushJointAcks();
    if (this.claims) this.flushClaims();
    if (this.acks) this.flushAcks();
    if (this.batchGate) await this.batchGate;
    this.observations?.flush();
    this.closed = true;
    await Promise.allSettled(this.inflight);
    this.deadlines.close();
    this.client.disconnect();
    for (const client of this.producers) client.disconnect();
  }
}
