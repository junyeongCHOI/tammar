import { directLua } from './direct-lua.js';
import { idleDispatch } from './dispatch-lua.js';
import { eventLua, sharedAck } from './event-lua.js';
import { denialLua, groupBudgetLua, groupLua, pollBudgetLua } from './group-script.js';
import { legacyLua } from './legacy-lua.js';
import { retentionControl, retentionValidation } from './retention-lua.js';
import { appliedLua, controlLua, gateLua } from './shard-control.js';
import { deadlineLua, dueProbeLua, membershipLua, repairLua, sweepProbeLua } from './shard-lua.js';
import { offerOne, turnFanout, turnOne } from './single-lua.js';

const common = (legacy: boolean) => String.raw`
local op,p=ARGV[1],cjson.decode(ARGV[2])
local call,encode,decode=redis.call,cjson.encode,cjson.decode
local stamp=call('TIME')
local now=stamp[1]*1000+math.floor(stamp[2]/1000)
-- Background ticks with empty indexes need no budget or delivery helpers.
-- A pending shard edit still runs the normal coordination and recovery path.
local dueTimers,dueHistory
if op=='${legacy ? 'l:tick' : 'g:maintain'}' and not p.rev and not p.ticket and not p.blocked
    and (not p.layout or call('HGET',KEYS[5],'#gate')==p.layout) then
${legacy ? String.raw`    dueTimers=call('ZRANGEBYSCORE',KEYS[11],'-inf',now,'LIMIT',0,p.limit)
    dueHistory=call('ZRANGEBYSCORE',KEYS[13],'-inf',now,'LIMIT',0,p.limit)
    if #dueTimers==0 and #dueHistory==0 then return 0 end` : String.raw`    dueTimers=call('ZRANGEBYSCORE',KEYS[9],'-inf',now,'LIMIT',0,p.background and 16 or 1)
    if #dueTimers==0 then return nil end`}
end
local S,B,H,T,G,C,R,D,GT,L,LT,LB,LR,GL=unpack(KEYS)
local F,J=KEYS[#KEYS-1],KEYS[#KEYS]
local singleRoute
local A=p.dispatch and KEYS[#KEYS-2]
local freed=false
local publishEpoch,verifiedLane
-- A request answered without the full script leaves its reply here, or what it found in eventState.
local eventState,reply={}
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

const blocked = "if p.blocked then return redis.error_reply('ERR '..p.blocked) end";
const drain = `if syncSingle and op~='g:maintain' and op~='l:tick' then
    local early=syncSingle()
    if early~=nil then return early end
end`;

// Legacy jobs use the l: operations. Every other request runs the event script.
function assemble(legacy: boolean, sharded: boolean) {
  const cleanup = legacy ? 'idle(LB,L,LR,idx(2))' : 'idle(B,S,H)';
  const body = legacy ? [
    groupBudgetLua, sharded ? [gateLua, 'if gate~=p.layout then return -8 end'] : [],
    'local function execute()', retentionControl(true), blocked, drain, legacyLua,
  ] : [
    sharedAck, idleDispatch, groupBudgetLua, pollBudgetLua, retentionValidation, sharded ? [gateLua, controlLua] : [],
    'local function execute()', retentionControl(), blocked, denialLua, drain, groupLua(sharded), eventLua,
  ];
  return [
    common(legacy),
    legacy ? [] : directLua,
    commonState,
    'return (function()',
    commonHelpers,
    `if reply~=nil then ${cleanup}; return reply end`,
    body,
    'end',
    'local reply=execute()',
    sharded && !legacy ? appliedLua : [],
    cleanup,
    "if p.leaseClock and type(reply)=='table' and #reply>0 then reply[#reply+1]=now end",
    'return reply',
    'end)()',
  ].flat(2).join('\n');
}

/** Every script in full. A client sends the shortened ones of scripts.ts. */
export const texts = {
  events: assemble(false, false), sharded: assemble(false, true),
  legacy: assemble(true, false), 'sharded-legacy': assemble(true, true),
  offer: offerOne, turn: turnOne, fanout: turnFanout,
  membership: membershipLua, deadline: deadlineLua, due: dueProbeLua, sweepable: sweepProbeLua, repair: repairLua,
};
