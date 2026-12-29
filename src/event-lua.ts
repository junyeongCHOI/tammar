import { persistLua, progressLua, restoreLua } from './persist-lua.js';
import { retireEvents } from './retention-lua.js';
import { MAX_MS } from './types.js';
import { primeSingle } from './single-lua.js';
import { PAGE_FRAMES } from './events.js';
import { MAX_FANOUT } from './fanout.js';
import { dispatchLua } from './dispatch-lua.js';
import { jointLua } from './joint-lua.js';
import { consumerConflict } from './group-script.js';
import { fairClaim, fairHelpers, fairPublish } from './fair-lua.js';
import { bulk, claimPage, prefixed, sizes } from './page-lua.js';
import { frameLua, leaseLua, packetLua } from './packet-lua.js';
import { NOT_CONSUMING, only } from './only-lua.js';
import { publicationChecks, publicationDigests } from './publication-lua.js';

// Renaming takes about 2 us per event, so a full state blocks the server for under 10 ms once.
const CONVERT_FIELDS = 4096;

const hexDigits = Array.from({ length: 255 }, (_, i) => "'" + (i + 1).toString(16).padStart(2, '0') + "'").join(',');

// Settle ordinary live receipts before building the claim and packet helpers.
const settlementHelpers = String.raw`
-- The last ACK also runs idle(), which deletes state or schedules history expiry.
function eventState.canRelease(ok)
    return ok('HDEL',S,'x') and ok('HDEL',B,'x') and ok('ZREM',T,'x')
        and ok('HLEN',B) and ok('ZCARD',H) and ok('DEL',S)
        and (p.persist or (ok('PEXPIREAT',S,now) and ok('PEXPIREAT',H,now) and ok('ZREVRANGE',H,0,0)))
end
function eventState.canSettle(ok,sweeps)
    return eventState.canRelease(ok) and ok('HGET',S,'x') and ok('HGET',C,'x')
        and ok('HSET',S,'x','x') and ok('HINCRBY',S,'x',1)
        and ok('ZADD',D,0,'x') and ok('ZADD',T,0,'x') and ok('ZADD',H,0,'x')
        and ok('ZREM',R,'x') and ok('ZADD',R,0,'x')
        and (not sweeps or (ok('ZREM',H,'x') and ok('ZRANGEBYSCORE',T,'-inf',now)
            and ok('ZRANGEBYSCORE',H,'-inf',now)))
end
if A then
    function eventState.canDispatch(ok)
        return ok('ZADD',A,0,'x') and ok('ZREM',A,'x')
            and ok('ZRANGEBYSCORE',A,'-inf',now) and ok('DEL',A)
    end
end
if op=='e:stats' then
    function eventState.stats()
        local function logical(index,key)
            return call('ZCARD',index)+tonumber(call('HGET',S,key) or 0)
        end
        return encode({ready=logical(R,'ready'),dead=call('ZCARD',D),bodies=call('HLEN',B),
            history=logical(H,'history'),timers=logical(T,'timers'),legacyBodies=call('HLEN',LB),
            legacyHistory=call('ZCARD',LR)})
    end
end

-- A retained history need not slow empty polls. Check the shard gate and
-- compact queue before skipping coordination, expansion and quota setup.
-- A fair poll also clears the ring once every queue is empty.
local emptyClaim=op=='e:claim' and p.limit>1 and not p.previous and not p.ids and redis.pcall('ZCARD',R)==0
    and (not p.fair or call('EXISTS',idx(1))==0)
if (emptyClaim or op=='e:stats' or op=='e:sweep') and not p.rev and not p.ticket
    and not p.blocked and not p.coalesced and (not p.layout or call('HGET',G,'#gate')==p.layout) then
    singleRoute=call('HGET',F,'p')
    local ok=redis.acl_check_cmd
    local bin=not singleRoute and redis.pcall('HGET',S,'#bin')
    if not singleRoute and type(bin)~='table' and (not A or eventState.canDispatch(ok)) then
        if bin and bin~='2' then return redis.error_reply('ERR unsupported ID layout') end
        if op=='e:stats' then return eventState.stats() end
        local due=redis.pcall('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)
        if not due.err and not due[1] then due=redis.pcall('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1) end
        if op=='e:sweep' and not due.err and not due[1] then return 0 end
        if op=='e:claim' and not due.err and not due[1] and eventState.canSettle(ok,true) then
            -- Missing permissions fall back to the normal claim checks.
            if ok('HGET',G,'x') and ok('HGET',B,'x') and ok('ZRANGEBYLEX',R,'-','+')
                and ok('HMGET',G,'x') and ok('HSET',G,'x','x') and ok('HSET',C,'x','x') then
                local gid=call('HGET',C,'n:'..p.lane..':'..p.name)
                if not gid or not call('HGET',C,'g:'..gid) then return redis.error_reply('ERR unknown consumer group') end
                return p.probe and -11 or {}
            end
        end
    end
end
-- Expanded signatures hold a 43-byte digest followed by receipt UUIDs.
function ackRecords.drop(id,key,record,k,token)
    local fields={key,'e:'..id}
    if token then fields[3]='d:'..k; fields[4]='t:'..token end
    for i=44,#record,36 do fields[#fields+1]='t:'..string.sub(record,i,i+35) end
    for i=1,#fields,512 do call('HDEL',S,unpack(fields,i,math.min(#fields,i+511))) end
end
function ackRecords.shared(k,id,value,key,history,token)
    call('HSET',S,key,history,'t:'..token,'+'..k,'e:'..id,value)
    call('HDEL',S,'d:'..k)
    call('ZREM',T,k)
end
function ackRecords.single(k,id,key,signature,token,grace)
    if grace>0 then
        call('ZADD',H,now+grace,id)
        call('HSET',S,key,signature..token,'t:'..token,'+'..k)
    else call('HDEL',S,key,'t:'..token) end
    call('ZREM',T,k)
    call('HDEL',B,id)
    freed=true
end
-- A turn has already resolved the subscriber and checked settlement permissions.
function ackShared(token,gid)
    local ok=redis.acl_check_cmd
    if not ok('HMGET',S,'x') then return end
    local k,layout=unpack(call('HMGET',S,'t:'..token,'#bin'))
    if k and (not layout or layout=='2') and string.byte(k)~=43
        and string.sub(k,1,#k-37)==(gid or call('HGET',C,'n:'..p.lane..':'..p.name)) then
        local id=string.sub(k,-36)
        local key=layout and eventState.rawId(id) or 's:'..id
        local a=call('HMGET',S,'d:'..k,'e:'..id,key)
        local d=a[1]
        if not d and not a[2] and a[3] and string.byte(a[3],44)==33 then
            local v=decode(string.sub(a[3],45))
            if v[6] or v[7]~=token or v[8]<=now or v[1]..':'..id~=k then return end
            local grace=v[10] or 0
            if not gid and (not eventState.canRelease(ok) or (grace>0 and not (ok('HSET',S,'x','x') and ok('ZADD',H,0,'x')))) then
                return redis.error_reply('NOPERM delivery permissions required')
            end
            ackRecords.single(k,id,key,string.sub(a[3],1,43),token,grace)
            if not gid then idle(B,S,H) end
            return 1
        end
        if d and a[2] and a[3] and string.byte(d)==105 and string.sub(d,2,37)==token
            and tonumber(string.sub(d,38,53))>now then
            local refs,e
            if string.byte(a[2])==35 then
                if string.sub(a[2],3,38)==id then refs=string.byte(a[2],2) end
            else
                e=decode(a[2])
                if not e.parent and not e.pos and e.body==id and e.refs and (e.refs>1 or (e.refs==1 and e.grace==0)) then refs=e.refs end
            end
            if refs and refs>=1 and refs<=64 then
                if not gid and (not eventState.canRelease(ok) or (refs>1 and not ok('HSET',S,'x','x'))) then
                    return redis.error_reply('NOPERM delivery permissions required')
                end
                if refs>1 then
                    if e then e.refs=refs-1 end
                    local value=e and encode(e) or '#'..string.char(refs-1)..string.sub(a[2],3)
                    ackRecords.shared(k,id,value,key,a[3]..token,token)
                else
                    ackRecords.drop(id,key,a[3],k,token)
                    call('ZREM',T,k)
                    call('HDEL',B,id)
                    freed=true
                    if not gid then idle(B,S,H) end
                end
                return 1
            end
        end
    end
end
`;

export const sharedAck = String.raw`
-- Events of one type for a customer each come as columns. Only their IDs are needed until they are stored.
if p.rows then p.items={struct.unpack(string.rep('c36',#p.rows.keys),p.rows.ids)}; p.items[#p.rows.keys+1]=nil end
local singlePublish=op=='e:publish' and #p.items==1
function eventState.rawId(id)
    local sub=string.sub
    return struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),tonumber(sub(id,15,18),16),
        tonumber(sub(id,20,23),16),tonumber(sub(id,25),16))
end
local ackRecords,ackShared=eventState
if not singlePublish or A then
    ${settlementHelpers}
end
`;

const claimHelpers = String.raw`
function activePolicy(g,raw)
    if g.paused or (g.capacity and g.hold and now<g.hold) then return false end
    local start=window(g)
    if g.start and start<g.start then return false end
    if start~=g.start then roll(g,start); raw=nil end
    return true,raw
end

function chargeClaim(gid,g,raw,count)
    charge(p.lane,count)
    if g.capacity then call('HSET',C,'g:'..gid,chargedPolicy(g,raw,count)) end
end
function lease(k,id,gid,e,receipt,deadline,data,compact)
    local v='i'..receipt..stampMs(deadline)..(p.worker or '')
    call('HSET',S,'d:'..k,v,'t:'..receipt,k)
    call('ZADD',T,deadline,k)
    if compact then
        return {'["'..gid..'",'..string.sub(compact,40,-2)..',false,"'..receipt..'",'..deadline..']',data,id}
    end
    return {encode({gid,e.kind,e.at,e.ex,e.enc,false,receipt,deadline}),data,id}
end
function leaseSingle(k,id,key,sigKey,sig,a,receipt,deadline,data)
    a[6]=false; a[7]=receipt; a[8]=deadline; a[9]=p.worker or false
    local value=encode(a)
    call('ZREM',R,key)
    call('HSET',S,sigKey,string.sub(sig,1,44)..value,'t:'..receipt,k)
    call('ZADD',T,deadline,k)
    return {value,data,id}
end

-- One contender starts the transfer. This per-shard hint never grants a permit.
function shortage(cost)
    if cost then
        if p.rebalanced then return {} end
        if redis.acl_check_cmd('HSET',G,'#need','') then call('HSET',G,'#need',now..'|'..p.lane..'|'..cost) end
    end
    if not p.rebalanced then
        local last=tonumber(call('HGET',G,'#refill'))
        if last and now>=last and now<last+16 then return -10 end
        if redis.acl_check_cmd('HSET',G,'#refill',now) then call('HSET',G,'#refill',now) end
    end
    return -7
end
`;

// Limits count the cost of an event. A cost above a whole limit waits for a window without any charge.
const claimCosts = String.raw`
local units,short
local function fits(cost,spent)
    if not units then units=allowance(p.lane,available(g,999999999)) end
    if spent+cost<=units then return true end
    local borrow=true
    local function covers(q)
        if not q.capacity then return true end
        local start=window(q)
        if q.start~=start then roll(q,start) end
        local need=math.min(cost,tonumber(q.capacity))
        if spare(q.credit or q.slice or q.capacity,q.used,spent+need)-spent>=need then return true end
        if not q.slice or q.exhausted or q.drained then borrow=false end
    end
    local open=covers(g)
    local names,rows=policies(p.lane)
    for i=1,#names do open=covers(decode(rows[i])) and open end
    if open then units=spent+cost; return true end
    if spent==0 and borrow then short=cost end
    return false
end
`;

const eventChecks = String.raw`
local function dueError(key)
    local head=redis.pcall('ZRANGEBYSCORE',key,'-inf',now,'LIMIT',0,1)
    if head.err then return head end
    if head[1] then dueWork=true end
end
local function eventKeysError(sweep,ttl)
    publicationBodies=eventState.bodies or redis.pcall('HLEN',B)
    if type(publicationBodies)=='table' then return publicationBodies end
    return keyError('ZCARD',R)
        or (not sweep and ttl and keyError('ZCARD',T))
        or (sweep and (dueError(T) or dueError(H) or keyError('ZCARD',D)))
        or (A and keyError('ZCARD',A))
end
local function packetCounters()
    if counters then return unpack(counters,1,4) end
    if redis.acl_check_cmd('HMGET',S,'seq') then
        return unpack(call('HMGET',S,'seq','ready','timers','history'))
    end
    return call('HGET',S,'seq'),call('HGET',S,'ready'),call('HGET',S,'timers'),call('HGET',S,'history')
end
`;

const deadDelivery = String.raw`
local function deadDelivery(id,raw,record)
    if raw==nil then raw=call('HGET',S,'e:'..id) end
    if raw and string.byte(raw)==64 then return packets().expiredDelivery(raw,gid,id) end
    return delivery(row(gid,id),id,nil,raw,record)
end
`;

// Store new events of one type for a customer each. Anything else, such as a known ID, is left to the
// general path, one item at a time.
const publishRows = String.raw`
local reply=(function()
    local rows,ids=p.rows,p.items
    local keys,n,ones=rows.keys,#ids,{}
    local dest=recipients(publishedRoute,rows.type,p.lane)
    if #dest~=1 or escapes or (p.requiredGroups and not includesGroups(dest,p.requiredGroups,p.lane)) then return end
    local fields
    if rawIds then fields={struct.unpack(string.rep('c16',n),ARGV[3])}; fields[n+1]=nil
    else ${prefixed('fields', "'s:'", 'ids')} end
    local known=eventState.prior or call('HMGET',S,unpack(fields))
    for i=1,n do
        if known[i] then return end
        ones[i]=1
    end
    if p.validateOnly then return ones end
    local serial=redis.pcall('HINCRBY',S,'seq',1)
    if type(serial)=='table' then return serial end
    rememberRoute(p.lane,remembered or publishedRoute.update)
    wake(B,S,H,nil,publicationBodies)
    local gid,expiry=dest[1],p.ttl and string.format('%.0f',now+p.ttl)
    local stamp=stampMs(now)..':'..ts(serial)
    local count,costs,encoded=string.rep('%04d',n),rows.costs,rows.enc
    for i=1,n do known[i]=i end
    local places={struct.unpack(string.rep('c4',n),string.format(count,unpack(known)))}
    local signatures={struct.unpack(string.rep('c43',n),rows.sigs)}
    local head,queue='!["'..gid..'","'..rows.type..'#',gid..'|2|'
    local plain='",false,'..(expiry or 'false')..',false,"'..stamp
    local packed='",false,'..(expiry or 'false')..',true,"'..stamp
    local bodies,records,entries={},{},{}
    for i=1,n do
        local id,key,place=ids[i],keys[i],places[i]
        local cost=rows.cost or costs[i]
        local a,b=2*i-1,2*i
        bodies[a]=id; bodies[b]=ARGV[3+i]
        records[a]=fields[i]
        records[b]=signatures[i]..head..cost..'#'..key
            ..((encoded==true or encoded and encoded[i]) and packed or plain)..place..compactTail
        entries[a]='0'
        entries[b]=queue..key..'\001'..stamp..place..':'..cost..':'..id
        fair.note(gid,key,cost)
    end
    eventState.bulk('HSET',B,bodies)
    eventState.bulk('HSET',S,records)
    eventState.bulk('ZADD',R,entries)
    if expiry then
        local timers
        ${prefixed('timers', "gid..':'", 'ids')}
        for i=n,1,-1 do timers[2*i]=timers[i]; timers[2*i-1]=expiry end
        eventState.bulk('ZADD',T,timers)
    end
    fair.join()
    sweep(n)
    return ones
end)()
if reply then return reply end
for i,id in ipairs(p.items) do
    local rows=p.rows
    p.items[i]={id,string.sub(rows.sigs,43*i-42,43*i),rows.type..'#'..(rows.cost or rows.costs[i])..'#'..rows.keys[i],
        false,i,false,rows.enc==true or rows.enc and rows.enc[i] or false}
end
`;

// All index changes, quota charges and state transitions run in one slot.
// S contains metadata only; B owns each body or compressed frame exactly once.
export const eventLua = String.raw`
local canSettle=eventState.canSettle
if p.denied and ((op=='e:ready' and #p.lanes==0)
    or (op=='e:pages' and not p.ids and #p.scan==0)) then
    if not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
        and not call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1)[1] then return {} end
    if op=='e:pages' and p.denied[4] then return -6 end
end
${sizes}local function config(k)
    local v=call('HGET',C,k)
    if v then return decode(v) end
end
local function configure(k,v) call('HSET',C,k,encode(v)) end
-- Keep the counter last. A new window or a policy edit rebuilds the prefix.
local function chargedPolicy(g,raw,n)
    local used=plus(g.used,n)
    local suffix=raw and ',"used":"'..g.used..'"}'
    if raw and string.sub(raw,-#suffix)==suffix then raw=string.sub(raw,1,-#suffix-1)
    else
        g.used=nil
        raw=string.sub(encode(g),1,-2)
    end
    g.used=used
    return raw..',"used":"'..used..'"}'
end
local function err(s) return redis.error_reply('ERR '..s) end
-- Keep filters out of the policy records read and charged on every claim.
local function filtersFor(gid,raw,g)
    if raw==nil then raw=call('HGET',C,'f:'..gid) end
    if raw then return decode(raw) end
    return (g or config('g:'..gid)).filters
end
local function ts(t) return string.format('%016.0f',math.max(0,t)) end
if op=='e:born' then return call('HGET',C,'#born') end
if op=='e:create' or op=='e:pause' or op=='e:filters' or op=='e:rate' or op=='e:batch' then
    local pauseRevision=p.rev or p.change
    local function edit(op,p)
        local alias='n:'..p.lane..':'..p.name
        local gid=call('HGET',C,alias)
        local raw=gid and call('HGET',C,'g:'..gid)
        local g=raw and decode(raw)
        if op=='e:create' then
            -- Marks this data set. A client compares it to tell a lost subscription from a deleted one.
            if not call('HGET',C,'#born') then call('HSET',C,'#born',ts(now)) end
            if g then
                ${consumerConflict}
                local conflict=consumerConflict(g,filtersFor(gid,nil,g),p.config)
                if conflict then return redis.error_reply(conflict) end
                if not g.name or g.filters then
                    g.name=p.name; g.filters=nil
                    call('HSET',C,'g:'..gid,encode(g),'f:'..gid,encode(p.config.filters))
                end
                return gid
            end
            gid=plus(call('HGET',C,'gid') or '0',1)
            if #gid>19 or (#gid==19 and gid>'9223372036854775807') then return err('consumer ID exhausted') end
            local a=config('a:'..p.lane) or {}
            a[#a+1]=gid
            p.config.slice=p.slice
            p.config.name=p.name
            p.config.lane=p.lane
            if p.config.paused then p.config.pausedAt=now; p.config.pauseId=pauseRevision or ts(now) end
            -- Replace the filter snapshot in the same command as the membership change.
            if #a==2 then call('HDEL',C,'only:'..p.lane) end
            local filters=p.config.filters
            p.config.filters=nil
            local route=#a==1 and #filters<=64 and encode({a,filters}) or 'false'
            call('HSET',C,'gid',gid,'#policy',gid,'a:'..p.lane,encode(a),'g:'..gid,encode(p.config),
                'f:'..gid,encode(filters),alias,gid,'route:'..p.lane,route)
            return gid
        end
        if not g then return err('unknown consumer group') end
        if op=='e:pause' or op=='e:filters' or op=='e:rate' then
            if op=='e:pause' then
                if p.paused and not g.paused then g.pausedAt=now; g.pauseId=pauseRevision end
                if not p.paused then g.pausedAt=nil; g.pauseId=nil end
                g.paused=p.paused
            elseif op=='e:filters' then
                local subs=config('a:'..p.lane)
                local route=#subs==1 and #p.filters<=64 and encode({subs,p.filters}) or 'false'
                if g.filters then
                    g.filters=nil
                    call('HSET',C,'g:'..gid,encode(g),'f:'..gid,encode(p.filters),'route:'..p.lane,route)
                else
                    call('HSET',C,'f:'..gid,encode(p.filters),'route:'..p.lane,route)
                end
                return 1
            else
                if g.seconds~=p.seconds then
                    g.seconds=p.seconds
                    if g.start or (g.hold and g.hold>now) then g.hold=math.max(g.hold or 0,window(g)+g.seconds*1000) end
                    g.start=nil; g.used='0'
                end
                g.capacity=p.capacity
            end
            if p.change then call('HSET',C,'g:'..gid,encode(g),'#policy',p.change)
            else configure('g:'..gid,g) end
            return 1
        end
    end
    if op~='e:batch' then return edit(op,p) end
    local replies={}
    for i,item in ipairs(p.items) do
        local reply=edit(item.op,item)
        replies[i]=type(reply)=='table' and '!'..reply.err or tostring(reply)
    end
    return encode(replies)
end

-- Keep a shard's field layout until its last live ID drains.
if not redis.acl_check_cmd('HGET',S,'#bin') or (op=='e:pack' and not redis.acl_check_cmd('HLEN',S)) then
    return redis.error_reply('NOPERM state read permissions required')
end
if A and not eventState.canDispatch(redis.acl_check_cmd) then
    return redis.error_reply('NOPERM active lane index permissions required')
end
-- Current millisecond timestamps need three leading zeros.
local function stampMs(t)
    if t>=1000000000000 and t<10000000000000 then return '000'..t end
    return ts(t)
end
local function prefix(gid,scheduled) return gid..(scheduled and '|1|' or '|0|') end
local function row(gid,id) return gid..':'..id end

local activePolicy,chargeClaim,lease,leaseSingle,shortage
if not singlePublish then
    ${claimHelpers}
end
if not singlePublish or p.fair then
    ${bulk}
    ${fairHelpers}
end
${fairPublish}
-- With no overdue timers, a new shared delivery needs only a lease and a charge.
local firstDue,firstGroup,layout=eventState.page,eventState.gid,eventState.layout
if op=='e:claim' and p.limit==1 and not eventState.tried and p.decode and not p.fair and (not p.previous or string.byte(p.previous,15)==52)
    and not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
    and not call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1)[1] then
    firstGroup=call('HGET',C,'n:'..p.lane..':'..p.name)
    local gid=firstGroup
    if not gid then return err('unknown consumer group') end
    local pre='['..prefix(gid,p.scheduled)
    firstDue=call('ZRANGEBYLEX',R,pre,pre..stampMs(now)..'~','LIMIT',0,1)
    local key=firstDue[1]
    if key and string.byte(key,-37)~=64 then
        local id=string.sub(key,-36)
        local k=row(gid,id)
        local d,meta,sig
        if redis.acl_check_cmd('HMGET',S,'x') then
            d,meta,layout,sig=unpack(call('HMGET',S,'d:'..k,'e:'..id,'#bin','s:'..id))
        else
            layout=call('HGET',S,'#bin')
            d=call('HGET',S,'d:'..k)
            if d and string.byte(d)==114 then meta=call('HGET',S,'e:'..id) end
        end
        if layout and layout~='2' then return err('unsupported ID layout') end
        if layout and not d and not meta then sig=call('HGET',S,eventState.rawId(id)) end
        local a=sig and string.byte(sig,44)==33 and decode(string.sub(sig,45))
        local ready=d and string.byte(d)==114 and meta
        local compact=ready and string.byte(meta)==35 and string.sub(meta,3,38)==id and meta
        local e=ready and not compact and decode(meta)
        -- The final comma-delimited expiry and codec flag fit in 24 bytes.
        local expires=compact and string.match(compact,',([^,]+),%a+%]$',-24)
        if not string.find(a and a[2] or compact or e and e.kind or '','#',compact and 40 or 1,true)
            and ((a and a[6] and a[1]==gid and (not a[4] or a[4]>now))
            or (compact and (expires=='false' or tonumber(expires)>now))
            or (e and not e.pos and not e.parent and (not e.ex or e.ex>now))) then
            local raw=call('HGET',C,'g:'..gid)
            local g=decode(raw)
            local open,policy=activePolicy(g,raw)
            if open and allowance(p.lane,available(g,1))>0 then
                local ok=redis.acl_check_cmd
                if not (ok('ZREM',R,'x') and ok('HSET',S,'x','x') and ok('ZADD',T,0,'x')
                    and (not g.capacity or ok('HSET',C,'x','x')) and (#fields==0 or ok('HSET',G,'x','x'))) then
                    return redis.error_reply('NOPERM delivery permissions required')
                end
                local data=call('HGET',B,id)
                if not data then return err('missing event body') end
                -- An expired, repeated or foreign receipt cannot advance the queue.
                if not p.previous or (canSettle(ok,true) and ackShared(p.previous,gid)==1) then
                    local result
                    if a then result=leaseSingle(k,id,key,layout and eventState.rawId(id) or 's:'..id,sig,a,p.seed,now+g.ackTimeoutMs,data)
                    else
                        call('ZREM',R,key)
                        result=lease(k,id,gid,e,p.seed,now+g.ackTimeoutMs,data,compact)
                    end
                    chargeClaim(gid,g,policy,1)
                    return {result}
                end
            elseif not p.previous then return needsCredit and shortage() or {} end
        end
    end
end

local counters
if layout==nil then
    if op=='e:pack' and redis.acl_check_cmd('HMGET',S,'seq') then
        counters=eventState.counters or call('HMGET',S,'seq','ready','timers','history','#bin')
        layout=counters[5]
    else layout=call('HGET',S,'#bin') end
    if layout and layout~='2' then return err('unsupported ID layout') end
end
if firstDue and not firstDue[1] and not p.previous then return {} end
if op=='e:stats' then return eventState.stats() end
local rawIds=layout=='2'
if not layout and op=='e:pack' and not p.separate then
    local size=call('HLEN',S)
    rawIds=size==0
    -- Only the signature field of a single event depends on the layout. Rename a few of them
    -- before the first frame, or single events would keep the shard on text IDs until it drains.
    if size>0 and size<=${CONVERT_FIELDS} and counters and not p.validateOnly and (counters[2] or '0')=='0'
        and (counters[3] or '0')=='0' and (counters[4] or '0')=='0' and redis.acl_check_cmd('HKEYS',S)
        and redis.acl_check_cmd('HSET',S,'x','x') and redis.acl_check_cmd('HDEL',S,'x') then
        local old={}
        for _,field in ipairs(call('HKEYS',S)) do
            local tag=string.sub(field,1,2)
            -- A frame stored with text IDs keeps its layout.
            if tag=='P:' then old=nil; break end
            if tag=='s:' then old[#old+1]=field end
        end
        if old then
            for i=1,#old,512 do
                local last=math.min(#old,i+511)
                local fields=call('HMGET',S,unpack(old,i,last))
                for j=#fields,1,-1 do fields[2*j]=fields[j]; fields[2*j-1]=eventState.rawId(string.sub(old[i+j-1],3)) end
                call('HSET',S,unpack(fields))
                call('HDEL',S,unpack(old,i,last))
            end
            call('HSET',S,'#bin',2)
            layout,rawIds='2',true
        end
    end
end
local function skey(id)
    return rawIds and eventState.rawId(id) or 's:'..id
end

local lastSignal,lastDue,requeued
local function signal(lane,at,due)
    if not A or not lane then return end
    local hint=(at and '1' or '0')..lane
    due=math.max(now,due)
    if op=='e:fail' and hint==lastSignal and due>=lastDue then return end
    call('ZADD',A,'LT',due,hint)
    lastSignal,lastDue=hint,due
end
local share,routing,recipients,rememberRoute,includesGroups
local publishedRoute,remembered
if op=='e:publish' or op=='e:pack' or op=='e:prime' or op=='e:renew' then
    -- Store each payload once. Register all matching subscribers in three commands.
    function share(id,sig,e,dest,due,order)
        -- Shared header: #, subscriber count, body UUID, then [type, schedule, expiry, codec].
        local compact=not e.pos and not e.lane and e.grace==0 and e.body==id
        local value=compact and '#'..string.char(#dest)..id..encode({e.kind,e.at,e.ex,e.enc or false}) or encode(e)
        local fields={skey(id),sig,'e:'..id,value}
        local entries,timers={},e.ex and {}
        local suffix=(e.at and '1|' or '0|')..stampMs(due)..':'..order
        local v='r'..suffix
        for i,gid in ipairs(dest) do
            local k=row(gid,id)
            local j=i*2
            fields[j+3]='d:'..k; fields[j+4]=v
            entries[j-1]=0
            entries[j]=fair and fair.entry(gid,e.kind,e.at,string.sub(suffix,3),id) or gid..'|'..suffix..':'..id
            if timers then timers[j-1]=e.ex; timers[j]=k end
        end
        call('HSET',S,unpack(fields))
        if timers then call('ZADD',T,unpack(timers)) end
        call('ZADD',R,unpack(entries))
        signal(e.lane,e.at,due)
    end
    local function matches(filters,kind)
        for _,f in ipairs(filters) do
            if f=='*' or kind==f or (string.sub(f,-2)=='.*' and string.sub(kind,1,#f-1)==string.sub(f,1,-2)) then
                return true
            end
        end
        return false
    end
    -- Membership and filter edits replace the snapshot in the same script.
    local function filterLists(lane)
        local ids=config('a:'..lane) or {}
        local filters,common,entries={},true,0
        local raw
        if #ids>=2 and #ids<=${MAX_FANOUT} and redis.acl_check_cmd('HMGET',C,'x') then
            local keys={}
            for i,gid in ipairs(ids) do keys[i]='f:'..gid end
            raw=call('HMGET',C,unpack(keys))
        end
        for i,gid in ipairs(ids) do
            local row=filtersFor(gid,raw and raw[i])
            filters[i]=row
            entries=entries+#row
            if common and i>1 then
                if #row~=#filters[1] then common=false
                else
                    for j,f in ipairs(row) do if f~=filters[1][j] then common=false; break end end
                end
            end
        end
        if common then return {ids,filters[1] or {}},#(filters[1] or {}) end
        return {ids,{},filters},entries
    end
    function routing(lane,stored)
        local route
        if stored==nil then route=config('route:'..lane)
        elseif stored then route=decode(stored) end
        if route then return route end
        local filters,n=filterLists(lane)
        if p.validateOnly or #filters[1]==0 or #filters[1]>${MAX_FANOUT} then return filters end
        if n<=64 then return filters,filters end
        return {recent={},lists=filters}
    end
    local function selected(route,kind)
        if not route[3] then return matches(route[2],kind) and route[1] or {} end
        local dest={}
        for i,filters in ipairs(route[3]) do
            if matches(filters,kind) then dest[#dest+1]=route[1][i] end
        end
        return dest
    end
    -- For wide filters, cache only sixteen concrete matches. Quotas and pauses stay live.
    function recipients(route,kind,lane)
        if p.fair then kind=string.match(kind,'^[^#]*') end
        local recent=route.recent
        if not recent then return selected(route,kind) end
        for _,entry in ipairs(recent) do
            if entry[1]==kind then return entry[2] end
        end
        route.lists=route.lists or filterLists(lane)
        local dest=selected(route.lists,kind)
        if #dest>0 and not p.validateOnly then
            if #recent>=16 then table.remove(recent,1) end
            recent[#recent+1]={kind,dest}
            route.update={recent=recent}
        end
        return dest
    end
    function rememberRoute(lane,route)
        if route and redis.acl_check_cmd('HSET',C,'x','x') then configure('route:'..lane,route) end
    end
    -- Compact unguarded singles and ordinary packs need no guard helpers.
    -- Individual lists occupy slot 9 after the optional replay proof, or slot 6 of a route.
    if p.requiredGroups or p.routes or p.fair or (op=='e:publish' and (#p.items>1 or p.items[1][9])) then
        -- Check the actual delivery list, including cached filters. Alias lookups and
        -- membership sets are shared only within this invocation, never across edits.
        local aliases,sets,within
        function includesGroups(dest,names,lane)
            if within~=lane then aliases,sets,within={},{},lane end
            local members=sets[dest]
            if not members then
                members={}
                for _,gid in ipairs(dest) do members[gid]=true end
                sets[dest]=members
            end
            for _,name in ipairs(names) do
                local gid=aliases[name]
                if not gid then
                    gid=call('HGET',C,'n:'..lane..':'..name)
                    aliases[name]=gid
                end
                if not members[gid] then return false end
            end
            return true
        end
    end
    ${primeSingle}
end
-- Only publication can change the body count between preflight and wake.
local publicationBodies
-- These probes also prove whether the publication sweep has any work.
local dueWork=false
${only(NOT_CONSUMING, publicationChecks + eventChecks)}
-- One subscriber fits in the deduplication field. Return that field and its ready entry.
-- A request without backslashes has no names to escape.
local compactTail=(p.grace or 0)>0 and '",false,false,false,'..p.grace..']' or '"]'
local escapes=string.find(ARGV[2],'\\',1,true)
local function compact(gid,x,ex,order,cost,key)
    local kind=escapes and string.sub(encode(x[3]),2,-2) or x[3]
    return x[2]..'!["'..gid..'","'..kind..'",'..(x[4] or 'false')..','..(ex or 'false')
        ..(x[7] and ',true,"' or ',false,"')..order..compactTail,
        fair and fair.entry(gid,x[3],x[4],order,x[1],cost,key) or prefix(gid,x[4])..order..':'..x[1]
end
eventState.fair,eventState.compact,eventState.share=fair,compact,share
if singlePublish and not p.validateOnly then
    local ok=redis.acl_check_cmd
    if not (ok('HSET',S,'x','x') and ok('HSET',B,'x','x') and ok('HINCRBY',S,'seq',1)
        and ok('ZADD',R,0,'x') and (not p.ttl or ok('ZADD',T,0,'x'))
        and ok('PERSIST',S) and ok('PERSIST',H)) then
        return redis.error_reply('NOPERM publication permissions required')
    end
end
if singlePublish and not p.validateOnly and not A and not p.packed then
    local x=p.items[1]
    local id=x[1]
    publishedRoute,remembered=routing(p.lane,eventState.route)
    local dest=recipients(publishedRoute,x[3],p.lane)
    local sigKey=skey(id)
    if #dest>0 and #dest<=64 and call('HEXISTS',S,sigKey)==0 then
        if includesGroups and ((p.requiredGroups and not includesGroups(dest,p.requiredGroups,p.lane))
            or (x[9] and not includesGroups(dest,x[9],p.lane))) then
            return err('required consumer group missing or not subscribed')
        end
        local gid=dest[1]
        local invalid=eventKeysError(false,p.ttl)
        if invalid then return invalid end
        if not canPublish(p.lane) then return err('lane closed to publishing') end
        local serial=redis.pcall('HINCRBY',S,'seq',1)
        if type(serial)=='table' then return serial end
        rememberRoute(p.lane,remembered or publishedRoute.update)
        wake(B,S,H,nil,publicationBodies)
        local due=x[4] or now
        local ex=p.ttl and due+p.ttl or false
        call('HSET',B,id,body(1))
        if #dest>1 then
            share(id,x[2],{kind=x[3],at=x[4],ex=ex,refs=#dest,body=id,pos=false,grace=p.grace,enc=x[7]},dest,due,ts(serial)..'0001')
        else
            local record,entry=compact(gid,x,ex,stampMs(due)..':'..ts(serial)..'0001')
            call('HSET',S,sigKey,record)
            call('ZADD',R,0,entry)
            if ex then call('ZADD',T,ex,row(gid,id)) end
        end
        if fair then fair.join() end
        return {1}
    end
end
if op=='e:publish' and not eventState.bulk then
    ${bulk}
end

-- Wide packets keep one JSON object. Literal newlines isolate the member map
-- and each lease. Encoded names and worker strings cannot contain those bytes.
local wide='{\n"lane":"'
local groupStart=',\n"groups":'
local packetOps
${leaseLua}
-- A request for one complete frame can return before constructing the retry,
-- sparse delivery and publication helpers. A short/partial frame still uses
-- the ordinary page loop, with the same first candidate and timer snapshot.
local firstPacket,firstPolicy,firstLimit
if op=='e:claim' and rawIds and p.decode and p.limit>1 and p.limit<=64 and not p.fair and not eventState.tried
    and not p.previous and not p.ids then
    local ok=redis.acl_check_cmd
    if ok('HGET',G,'x') and ok('HMGET',G,'x') and ok('HGET',C,'x') and ok('ZRANGEBYLEX',R,'-','+')
        and ok('ZRANGEBYSCORE',T,'-inf',now) and ok('ZRANGEBYSCORE',H,'-inf',now)
        and not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
        and not call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1)[1] then
        firstGroup=firstGroup or call('HGET',C,'n:'..p.lane..':'..p.name)
        firstPolicy=eventState.raw or firstGroup and call('HGET',C,'g:'..firstGroup)
        if not firstPolicy then return err('unknown consumer group') end
        local pre='['..prefix(firstGroup,p.scheduled)
        firstDue=call('ZRANGEBYLEX',R,pre,pre..stampMs(now)..'~','LIMIT',0,1)
        local entry=firstDue[1]
        if not entry then return {} end
        local key,g,policy=string.byte(entry,-37)==64 and string.sub(entry,-37)
        firstPacket=key and call('HGET',S,'P:'..key) or nil
        if firstPacket and string.byte(firstPacket,2)==p.limit then
            local open
            g=eventState.policy or decode(firstPolicy)
            open,policy=activePolicy(g,firstPolicy)
            if not open then return {} end
            firstLimit=allowance(p.lane,available(g,p.limit))
            if firstLimit==0 then return needsCredit and shortage() or {} end
        end
        -- Permissions matter once there is something to lease.
        if not (canSettle(ok,true) and ok('HGET',B,'x') and ok('HSET',G,'x','x') and ok('HSET',C,'x','x')) then
            firstDue,firstPacket,firstPolicy,firstLimit=nil,nil,nil,nil
        elseif firstLimit==p.limit then
            local root=string.sub(p.seed,1,14)..'8'..string.sub(p.seed,16,34)
            local reply=packedLease(firstPacket,entry,key,firstGroup,g,1,pageBytes,firstLimit,nil,root)
            if reply then
                chargeClaim(firstGroup,g,policy,firstLimit)
                return {reply}
            end
        end
    end
end
-- Reuse the hexadecimal byte strings within a page of UUIDs.
local hex
local function textId(raw)
    if p.limit==1 then
        local a,b,c,d,e,f=struct.unpack('>I4I2I2I2I4I2',raw)
        return string.format('%08x-%04x-%04x-%04x-%08x%04x',a,b,c,d,e,f)
    end
    hex=hex or {[0]='00',${hexDigits}}
    local a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,p=string.byte(raw,1,16)
    return hex[a]..hex[b]..hex[c]..hex[d]..'-'..hex[e]..hex[f]..'-'..hex[g]..hex[h]..
        '-'..hex[i]..hex[j]..'-'..hex[k]..hex[l]..hex[m]..hex[n]..hex[o]..hex[p]
end
local function frameIds(first,last)
    if rawIds then return string.sub(ARGV[3],16*first-15,16*last) end
    return table.concat(p.ids,'',first,last)
end
-- Only duplicate publication needs random lookup by original input position.
local function unpackTimes(f)
    local raw=f.schedule
    if not raw then return f.times end
    local times={}
    for i=1,f.n do
        local a,b,c=string.byte(raw,3*i-2,3*i)
        local j=1+bit.band(c,63)
        times[j]=f.at+1024*a+4*b+bit.rshift(c,6)
    end
    return times
end
-- A literal tab marks the completion mask at the start of each partial lease.
local function masks(part)
    return '\t{"lo":'..(part.lo or 0)..',"hi":'..(part.hi or 0)..','
end
local function encodePart(part)
    local prefix=masks(part)
    local lo,hi=part.lo,part.hi
    part.lo=nil; part.hi=nil
    local rest=encode(part)
    part.lo=lo; part.hi=hi
    return prefix..string.sub(rest,2)
end
local function selectedGroup(v,start,n,gid,lane,limit,ack)
    if string.byte(v,start+1)~=10 then return end
    local prefix=wide..lane..'","refs":'
    local refsAt=start+#prefix
    if string.sub(v,start,refsAt-1)~=prefix then return end
    local refsEnd=string.find(v,',',refsAt,true)
    if not refsEnd then return end
    local refs=tonumber(string.sub(v,refsAt,refsEnd-1))
    -- The last full ACK needs every subscriber.
    if not refs or refs%1~=0 or refs<1 or (not limit and refs==1) then return end
    local split=string.find(v,groupStart,refsEnd,true)
    if not split or not string.match(gid,'^%d+$') then return end
    local first=split+#groupStart+1
    local sparse=string.byte(v,first)==10
    -- A dense lease needs the full range. A single position can force a split.
    if not sparse and limit==false and not ack then return end
    if not sparse and limit and n>limit then return end
    -- A retry map can also have numeric keys. Only the outer members start a line.
    local _,keyEnd=string.find(v,(sparse and '\n"' or '"')..gid..'":',first,true)
    if not keyEnd then return end
    local f,after,value
    if sparse then
        after=string.find(v,'\n',keyEnd+1,true)
        if not after then return end
        value=decode(string.sub(v,keyEnd+1,after-1))
        if not limit then
            -- An untouched peer or one with the same mask needs every new ACK position.
            if value.special then return end
            local mask=masks(value)
            local peer=string.find(v,mask,first,true)
            if peer==keyEnd+1 then peer=string.find(v,mask,after,true) end
            if not peer and ((value.lo==0 and value.hi==0) or not string.find(v,'\t{"lo":0,"hi":0,',first,true)) then return end
        end
        after=after+1
        f=decode('{'..string.sub(v,refsEnd+1,split-1)..'}')
        if not f.sparse or f.n~=n or f.grace~=0 or f.separate or f.expired then return end
        -- Expiry may release IDs held by siblings. The earliest deadline is conservative.
        if limit and f.ex and f.ex<=now then return end
    elseif limit then
        if string.sub(v,keyEnd+1,keyEnd+3)~='"r"' then return end
        f=decode('{'..string.sub(v,refsEnd+1,split-1)..'}')
        if f.clock or f.n~=n or f.sparse or f.separate or not f.bytes or f.bytes>pageBytes or
            ((f.times or string.byte(v)==33) and not f.latest) or
            (f.latest and f.latest>now) or (f.ex and f.ex<=now) then return end
        after=keyEnd+4; value='r'
    else
        -- A non-final page ACK changes only the reference count and one lease.
        if not ack or n~=tonumber(string.sub(ack,36)) then return end
        local root=string.sub(ack,1,34)
        local expected='{"root":"'..root..'","due":'
        if string.sub(v,keyEnd+1,keyEnd+#expected)~=expected then return end
        local deadline=string.match(v,'^(%d+)[,}]',keyEnd+#expected+1)
        if not deadline or tonumber(deadline)<=now then return end
        after=string.find(v,'\n',keyEnd+#expected+1,true)
        if not after then return end
        local updated=string.sub(v,1,refsAt-1)..(refs-1)..string.sub(v,refsEnd,keyEnd)
            ..'"+'..root..'"'..string.sub(v,after)
        return {lane=lane,n=n,settled=updated}
    end
    f.lane=lane; f.refs=refs; f.groups={[gid]=value}
    f.patch={v,keyEnd,after,gid}
    return f
end
local function packetBytes(f,initial)
    if f.patch then
        local v,keyEnd,after,gid=unpack(f.patch)
        local value=f.groups[gid]
        return string.sub(v,1,keyEnd)..(f.sparse and encodePart(value) or encode(value))..'\n'..string.sub(v,after)
    end
    local raw=f.schedule
    if not f.bin and not raw then return encode(f) end
    local ids=f.ids
    if f.bin then f.ids=nil end
    f.schedule=nil
    local header=raw and (f.bin and '!' or '|') or '~'
    local meta
    if f.sparse and f.bin and f.refs>=8 and f.grace==0 and not f.expired and not f.separate then
        -- Keep the ordinary JSON layout. Line boundaries allow a single lease to be replaced.
        local entries={}
        for gid,part in pairs(f.groups) do
            entries[#entries+1]='\n"'..gid..'":'..encodePart(part)..'\n'
        end
        initial='{'..table.concat(entries,',')..'}'
    end
    if initial then
        local lane,refs,groups=f.lane,f.refs,f.groups
        f.lane=nil; f.refs=nil; f.groups=nil
        if not f.sparse and f.bin and not f.separate and not f.times and not f.map then
            -- Tabs delimit the claim fields. Only the server generates the order and sequence.
            local line='"n":'..f.n..',"bytes":'..f.bytes..',"body":'..encode(f.body)..',"order":"'..f.order..'"'
            if f.clock then line='"clock":"'..f.clock..'",'..line end
            if f.latest then line=line..',"latest":'..f.latest end
            local ref='"ref":"'..f.ref..'",'
            local ttl=f.ttl and ',"ttl":'..f.ttl or ''
            meta=wide..lane..'","refs":'..refs..',\t'..line..',\t'..ref..'"grace":'..f.grace..
                ',"due":'..f.due..',"seq":"'..f.seq..'","enc":true,\t"ex":'..tostring(f.ex)..
                ',"at":'..tostring(f.at or false)..',"kind":'..encode(f.kind)..(f.fair and ',"fair":'..encode(f.fair) or '')..ttl..',"bin":true'..groupStart..initial..'}'
        else meta=wide..lane..'","refs":'..refs..','..string.sub(encode(f),2,-2)..groupStart..initial..'}' end
        f.lane=lane; f.refs=refs; f.groups=groups
    else meta=encode(f) end
    local data=header..string.char(f.n)..(f.bin and ids or '')..(raw or '')..meta
    f.ids=ids; f.schedule=raw
    return data
end
-- Sparse settlements share a parent during one script. Reads see earlier edits immediately.
local edits,editCount
local function flushSparse()
    if editCount>0 then
        local fields={}
        for key,f in pairs(edits) do
            fields[#fields+1]=key
            fields[#fields+1]=packetBytes(f)
        end
        call('HSET',S,unpack(fields))
    end
    edits=nil; editCount=0
end
-- Ordinary one-at-a-time leases share a worker and are ordered by deadline.
-- A retry, sweep or wider read expands them into the standard receipt ranges.
local function expandSingles(f)
    local _,v=next(f.groups)
    local parts=v.parts
    for j=1,#f.singles,48 do
        parts[#parts+1]={first=string.byte(f.singles,j)-47,n=1,root=string.sub(f.singles,j+1,j+34),
            due=tonumber(string.sub(f.singles,j+35,j+47)),worker=f.owner}
    end
    f.singles=nil; f.owner=nil
    return f
end
local function readSingles(f,gid,limit)
    if f.singles and (op~='e:claim' or p.limit~=1 or not p.decode or not gid or not f.groups[gid]
        or (limit~=1 and limit~=false) or f.owner~=p.worker or (f.ex and f.ex<=now)
        or tonumber(string.sub(f.singles,36,48))<=now) then return expandSingles(f) end
    return f
end
local savedTurn,savedBytes
local function get(k,raw,joint,gid,lane,limit,ack)
    if edits and edits[k] then return edits[k] end
    if raw and raw==savedBytes and limit==1 and gid and savedTurn.groups[gid] then return savedTurn end
    local v=raw or call('HGET',S,k)
    if not v then return end
    local header=string.byte(v)
    if header==35 then
        local a=decode(string.sub(v,39))
        return {refs=string.byte(v,2),kind=a[1],at=a[2],ex=a[3],enc=a[4],body=string.sub(v,3,38),pos=false,grace=0}
    end
    if header==64 then return end -- Compact DLQ pointers are resolved by deadDelivery.
    -- A shared delivery field already contains its subscriber and event IDs.
    if header==114 or header==105 then
        local id,gid=string.sub(k,-36),string.sub(k,3,#k-37)
        if header==114 then
            return {id=id,gid=gid,state='r',attempt=0,key=gid..'|'..string.sub(v,2)..':'..id}
        end
        return {id=id,gid=gid,state='i',attempt=1,receipt=string.sub(v,2,37),
            due=tonumber(string.sub(v,38,53)),worker=#v>53 and string.sub(v,54) or nil}
    end
    if header==126 or header==33 or header==124 then
        local n=string.byte(v,2)
        local last=header==124 and 2 or 2+16*n
        local tail=header==126 and last or last+3*n
        local f=gid and last>2 and selectedGroup(v,tail+1,n,gid,lane,limit,ack)
        if not f then f=decode(string.sub(v,tail+1)) end
        if f.settled then return f end
        -- Only individual operations need to expand a shared lease.
        local lease=f.lease
        if lease and not joint then
            if f.clock then f.clockDue=lease.due end
            local i=0
            f.groups={}
            for gid in string.gmatch(lease.order,'%d+') do
                local root=string.sub(lease.roots,34*i+1,34*i+34)
                i=i+1
                f.groups[gid]={root=root,joint=i,due=lease.due,worker=lease.worker}
            end
            f.lease=nil
        end
        if last>2 then f.ids=string.sub(v,3,last) end
        -- A whole joint ACK retires the schedule with the packet.
        if header~=126 and (not joint or f.sparse) then
            f.schedule=string.sub(v,last+1,tail)
        end
        if f.singles then return readSingles(f,gid,limit) end
        return f
    end
    local f=decode(v)
    if f.singles then return readSingles(f,gid,limit) end
    return f
end
-- Recover only immutable bytes after a lost sibling reply. Never repeat a claim.
if op=='e:frame' then
    if p.due<=now or call('HGET',S,'r:'..p.root)~=p.body then return false end
    local f=get('P:'..p.body)
    if not f or not f.seq or f.separate or not f.bytes or f.bytes>65536
        or p.frame~=prefix(f.lane,f.at)..'r'..(p.shardIndex or 0)..f.body..f.seq then return false end
    return {call('HGET',B,p.body),f.ids,f.schedule or false}
end
local function save(k,v)
    local data=(v.bin or v.schedule) and packetBytes(v) or encode(v)
    call('HSET',S,k,data)
    if v.sparse and not v.patch and op=='e:claim' and p.limit==1 then savedTurn,savedBytes=v,data end
end
local function field(k,d)
    if d.kind then return 'e:'..d.id end
    return 'd:'..k
end
local function ready(k,d,e,due,seq,sig)
    -- Retry and redrive can add an earlier head without advancing the publish sequence.
    local again=seq=='retry' or seq=='redrive'
    if not requeued and again then
        call('HDEL',S,'#idle')
        requeued=true
    end
    local order=stampMs(due)..':'..seq
    d.key=prefix(d.gid,e.at)..order..':'..d.id
    d.state='r'
    if sig then call('HSET',S,skey(d.id),sig,field(k,d),encode(d))
    else save(field(k,d),d) end
    -- Only a fair claim returns the cost, even if a publication found the lease overdue.
    call('ZADD',R,0,fair and not again and fair.entry(d.gid,e.kind,e.at,order,d.id)
        or string.find(e.kind,'#%d+#.') and d.gid..'|3|'..order..':'..d.id or d.key)
    signal(e.lane,e.at,due)
    if e.ex then call('ZADD',T,e.ex,k) end
end
-- A retired packet keeps its 32-byte digest in binary until a duplicate needs it.
local function forget(id,record)
    if record then
        local start=string.byte(record)==126 and 34 or 44
        for i=start,#record,36 do call('HDEL',S,'t:'..string.sub(record,i,i+35)) end
    end
    call('HDEL',S,skey(id))
    call('ZREM',H,id)
end
-- A single delivery fits in the deduplication field until retry or retirement.
local function single(id,record)
    -- [group, type, scheduled time, expiry, codec flag, order, receipt, deadline, worker, grace]
    local a=decode(string.sub(record,45))
    local d={id=id,gid=a[1],kind=a[2],at=a[3],ex=a[4],enc=a[5],refs=1,grace=a[10] or 0,
        body=id,pos=false,signature=string.sub(record,1,43)}
    if a[6] then
        d.state='r'; d.attempt=0
        d.key=prefix(d.gid,d.at)..a[6]..':'..id
    else
        d.state='i'; d.attempt=1; d.receipt=a[7]; d.due=a[8]; d.worker=a[9] or nil
    end
    return d
end
local function unpackSingle(d)
    if d.signature then
        call('HSET',S,skey(d.id),d.signature)
        d.signature=nil
    end
end
local packets
local function delivery(k,id,sig,raw,record)
    -- A persisted event already expanded its compact signature.
    if not raw then
        sig=sig or call('HGET',S,skey(id))
        if not sig then return nil end
        if string.byte(sig,44)==33 then
            local d=single(id,sig)
            if row(d.gid,id)==k then return d,d end
            return nil
        end
    end
    local e=raw~=false and get('e:'..id,raw)
    if e and e.gid then
        if row(e.gid,id)==k then return e,e end
        return nil
    end
    if record~=false then return get('d:'..k,record),e end
end
local function finish(k,d,e,key,record)
    if e.parent then return packets().finishSparse(k,d,e) end
    if d~=e then call('HDEL',S,'d:'..k) end
    call('ZREM',T,k)
    e.refs=e.refs-1
    if e.refs>0 then save('e:'..d.id,e); return end
    if not e.pos or call('HINCRBY',S,'f:'..e.body,-1)==0 then
        call('HDEL',B,e.body)
        freed=true
        if e.pos then call('HDEL',S,'f:'..e.body) end
    end
    if e.grace==0 then
        local sig=key or skey(d.id)
        if d==e then call('HDEL',S,sig,'e:'..d.id)
        else ackRecords.drop(d.id,sig,record or call('HGET',S,sig)) end
    else
        if d.signature then unpackSingle(d) else call('HDEL',S,'e:'..d.id) end
        call('ZADD',H,now+e.grace,d.id)
    end
end

local function complete(k,d,e,receipt,key,sig)
    if e.parent then return packets().finishSparse(k,d,e,receipt) end
    key=key or skey(d.id)
    if d.signature then return ackRecords.single(k,d.id,key,d.signature,receipt,e.grace) end
    if d==e and e.grace==0 and not e.pos then
        call('HDEL',S,'t:'..receipt,key,'e:'..d.id)
        call('ZREM',T,k)
        call('HDEL',B,d.id)
        freed=true
        return
    end
    if e.grace>0 or e.refs>1 then
        local history=(sig or call('HGET',S,key))..receipt
        if e.refs>1 then
            e.refs=e.refs-1
            ackRecords.shared(k,d.id,encode(e),key,history,receipt)
            return
        end
        call('HSET',S,key,history,'t:'..receipt,'+'..k)
    else call('HDEL',S,'t:'..receipt) end
    finish(k,d,e,key,sig)
end

-- The common ACK needs no policy decode or retry permissions. Expired leases
-- and partial packets still go through the full settlement path below.
if op=='e:ack' and #p.ids==1 and not eventState.done and string.byte(p.ids[1],15)==52 then
    local token=p.ids[1]
    local k=call('HGET',S,'t:'..token)
    local gid=call('HGET',C,'n:'..p.lane..':'..p.name)
    if not gid then return err('unknown consumer group') end
    if not k then return 0 end
    local id=string.sub(k,-36)
    if string.byte(k)==43 then
        if p.turn or string.sub(k,2,#k-37)~=gid then return 0 end
        local untilMs=call('ZSCORE',H,id)
        return (not untilMs or tonumber(untilMs)>now) and 1 or 0
    end
    if string.sub(k,1,#k-37)~=gid then return 0 end
    local key=skey(id)
    local sig=call('HGET',S,key)
    local d,e=delivery(k,id,sig)
    if d and e and d.gid==gid and d.state=='i' and d.receipt==token and d.due>now
        and not e.parent and not e.pos and e.body==id then
        local ok=redis.acl_check_cmd
        if not eventState.canRelease(ok) or ((e.refs>1 or e.grace>0) and not ok('HSET',S,'x','x'))
            or (e.refs==1 and e.grace>0 and not ok('ZADD',H,0,'x')) then
            return redis.error_reply('NOPERM delivery permissions required')
        end
        complete(k,d,e,token,key,sig)
        return 1
    end
end
local function bury(k,d,e,reason,at)
    unpackSingle(d)
    d.state='x'; d.reason=reason; d.failed=at
    if e.enc and not d.bytes then
        d.bytes=e.bytes
        -- An ACK-only worker can expire a lease. A DLQ reader can measure the body later.
        if not d.bytes and redis.acl_check_cmd('HGET',B,e.body) then d.bytes=bodySize(call('HGET',B,e.body),true) end
    end
    d.key=d.gid..'|'..ts(at)..':'..d.id
    call('ZADD',D,0,d.key)
    save(field(k,d),d)
end
local function release(k,d)
    call('HDEL',S,'t:'..d.receipt)
    call('ZREM',T,k)
    d.receipt=nil; d.due=nil
end
local function fail(k,d,e,g,reason,at)
    -- Frame exceptions have no individual receipt or timer yet.
    if d.receipt then
        unpackSingle(d)
        release(k,d)
    end
    -- A returned delivery was never attempted.
    if reason==false then
        d.attempt=d.attempt-1
        d.worker=nil
        return ready(k,d,e,at,'retry')
    end
    local retry=at+math.min(g.retryMaxMs,g.retryDelayMs*2^math.min(40,d.attempt-1))
    if d.attempt<=g.maxRetries and (not e.ex or math.max(retry,now)<e.ex) then
        ready(k,d,e,retry,'retry')
    else bury(k,d,e,reason,at) end
end
local function expire(k,d,e,g)
    if d.state=='i' and d.due<=now then
        fail(k,d,e,g,'ack_timeout',d.due)
        return true
    elseif d.state=='r' and e.ex and e.ex<=now then
        call('ZREM',R,eventState.readyKeys(d,e)); call('ZREM',T,k)
        if g.required or d.attempt>0 then bury(k,d,e,'expired',e.ex)
        else finish(k,d,e) end
        return true
    end
    return false
end

-- Keep full-frame reads and ACKs independent of retry, sweep and joint helpers.
local digests
${publicationDigests}
${frameLua}
-- Keep the packet factory within Lua's captured variable limit.
local frameOps={countExtra,storeLease,packedLease,prefix,row,ts,expandSingles,
    parentPrefix,flushArgs,erasePackets,headers,leases,flushLeases,receiptKeys}
local rootMint={}
packets=function(writing)
    if packetOps and not writing then return packetOps end
    local countExtra,storeLease,packedLease,prefix,row,ts,expandSingles,
        parentPrefix,flushArgs,erasePackets,headers,leases,flushLeases,receiptKeys=unpack(frameOps)
    ${packetLua}
    ${jointLua}
    ${dispatchLua}
    packetOps={retirePacket=retirePacket,persistPacket=persistPacket,archiveExpired=archiveExpired,atHead=atHead,grant=grant,sharedLease=sharedLease,jointRoot=jointRoot,
        settleMany=settleMany,
        replay=replay,dispatch=dispatch,readPages=readPages,settlePages=settlePages,joint=readJoint,jointAck=jointAck,
        availableInPacket=availableInPacket,fitPacket=fitPacket,
        forgetHistory=forgetHistory,forgetExpired=forgetExpired,packetKey=packetKey,packetSlot=packetSlot,packetDigest=packetDigest,
        expiredDelivery=expiredDelivery,discardExpired=discardExpired,ticket=ticket,settleLoaded=settleLoaded,claimPacket=claimPacket,expirePacket=expirePacket,
        claimSparse=claimSparse,finishSparse=finishSparse}
    return packetOps
end


-- Return the work done and whether due entries remain.
local function expireDue(due,limit,work,slow)
    local removed={}
    for _,k in ipairs(due) do
        if work>=limit or slow>=256 then return work,true end
        local pkt=string.match(k,':(@.+)$')
        if pkt then
            if not removed[pkt] then
                local f=get('P:'..pkt)
                if f then
                    local owner=f.clock
                    local whole,moved=packets().expirePacket(f,owner or string.match(k,'^([^:]+)'),true)
                    if whole then removed[pkt]=true
                    elseif owner then
                        -- A split can expose sibling deadlines that were absent from this scan.
                        for gid in pairs(f.groups) do
                            if #due>=limit then break end
                            if gid~=owner then due[#due+1]=row(gid,pkt) end
                        end
                    end
                    slow=slow+(moved or f.n)
                    work=work+math.max(f.n,moved or 0)
                else call('ZREM',T,k) end
            end
        else
            local d,e=delivery(k,string.sub(k,-36))
            if d then expire(k,d,e,config('g:'..d.gid))
            else call('ZREM',T,k) end
            work=work+1; slow=slow+1
        end
    end
    return work,#due>=limit
end
local function sweep(limit,bounded)
    local due=eventState.due or call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,limit)
    eventState.due=nil
    -- Free old history before leases expand into records. Due leases keep half of a bounded pass.
    local share=bounded and math.min(256,limit) or limit
    if bounded then share=math.max(math.floor(share/2),share-#due) end
    local old=eventState.old or call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,share)
    eventState.old=nil
    if #old>0 then
        freed=true
        packets().forgetExpired(old)
    end
    local base=bounded and #old or 0
    local work,more=expireDue(due,limit,base,base)
    return math.min(limit,work)+#old-base,more
end
-- The events of this request are stored. What had expired before them remains.
if eventState.published then sweep(eventState.added); return eventState.published end
-- After a mass expiry, other groups' leases can precede a poll's own for many polls. If nothing is
-- ready under the poll's prefixes, expire its own leases first. Without prefixes, p.groups name them.
local function reclaim(limit,prefixes)
    local upper=stampMs(now)..'~'
    for _,pre in ipairs(prefixes or {}) do
        if call('ZRANGEBYLEX',R,'['..pre,'['..pre..upper,'LIMIT',0,1)[1] then return end
    end
    local own,due={},{}
    for _,pre in ipairs(prefixes or {}) do own[string.match(pre,'^%d+')]=true end
    for _,k in ipairs(call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1024)) do
        local gid=string.match(k,'^%d+')
        if own[gid]==nil and not prefixes then
            local g=config('g:'..gid)
            own[gid]=false
            for _,name in ipairs(p.groups) do if g and g.name==name then own[gid]=true end end
        end
        if own[gid] then due[#due+1]=k end
    end
    return expireDue(due,limit,0,0)>0
end
local function lanePrefixes(lanes,name)
    local fields,prefixes={},{}
    for i,lane in ipairs(lanes) do fields[i]='n:'..lane..':'..name end
    for i,gid in ipairs(#fields>0 and call('HMGET',C,unpack(fields)) or fields) do
        if gid then
            if p.scheduled~=true then prefixes[#prefixes+1]=prefix(gid,false) end
            if p.scheduled~=false then prefixes[#prefixes+1]=prefix(gid,true) end
        end
    end
    return prefixes
end
-- Listing letters also advances due timers, unless a shard page was selected already.
if op=='e:sweep' or (op=='e:dead' and not p.keys) then
    local ok=redis.acl_check_cmd
    if not canSettle(ok,true) or (op=='e:dead' and not (ok('ZREVRANGEBYLEX',D,'+','-')
        and ok('HGET',B,'x') and (not p.peek or ok('HSTRLEN',B,'x')))) then
        return redis.error_reply('NOPERM maintenance permissions required')
    end
end
if op=='e:sweep' then return sweep(p.limit,true) end
-- Check permissions before an ACK, a sweep or a claim can mutate any packet.
local pageRead=op=='e:pages'
local jointOp=op=='e:joint' or op=='e:jointAck' or op=='e:dispatch' or pageRead or op=='e:acks'
local deadOp=op=='e:discard' or op=='e:redrive'
local discover=op=='e:ready'
if discover or jointOp or deadOp or (op=='e:claim' and not firstPolicy) or op=='e:ack' or op=='e:fail' then
    local ok=redis.acl_check_cmd
    if op=='e:joint' and p.coalesced and not (ok('HMGET',C,'x') and ok('HMGET',G,'x')
        and ok('HSET',C,'x','x') and ok('HSET',G,'x','x')) then return -4 end
    if op=='e:acks' and p.coalesced and not (ok('HMGET',C,'x')
        and ok('HEXISTS',S,'x') and ok('ZSCORE',H,'x')) then return -4 end
    local reads=pageRead or discover or op=='e:claim' or op=='e:joint' or op=='e:dispatch'
    local sweeps=reads or (not jointOp and not deadOp and #p.ids>1)
    local ack=op=='e:ack' or (op=='e:claim' and p.ids)
    if not (canSettle(ok,sweeps)
        and (not reads or (ok('HGET',G,'x') and ok('HGET',B,'x') and ok('ZRANGEBYLEX',R,'-','+')))
        and (not discover or (ok('HMGET',C,'x') and ok('ZCARD',R) and (not p.eligibleOnly or ok('HMGET',G,'x'))))
        and (not deadOp or (ok('ZREM',D,'x') and ok('ZSCORE',T,'x')))
        and (not ack or (ok('HEXISTS',S,'x') and ok('ZSCORE',H,'x')))
        and (not pageRead or (ok('HMGET',C,'x') and ok('HMGET',G,'x') and (not p.scan or ok('ZCARD',R))))
        and (op~='e:acks' or ok('HMGET',C,'x'))
        and (not jointOp or op=='e:acks' or (ok('HSET',C,'x','x') and ok('HSET',G,'x','x')))
        and (op~='e:dispatch' or (p.maxPages==1 and not p.pages) or ok('HMGET',G,'x'))) then
        return redis.error_reply('NOPERM delivery permissions required')
    end
end
-- One marker per live shard. Publishing, requeueing or a drain invalidates empty polls.
local function idlePoll(probe,deadline)
    local serial=call('HGET',S,'seq')
    if not serial then return {} end
    local token=call('HGET',S,'#idle')
    if not token or string.match(token,'^%d+')~=serial then
        token=serial..':'..probe
        call('HSET',S,'#idle',token)
    end
    return {eligibilityVersion(),now,deadline,{},{},token}
end
if discover then
    -- Look up current aliases on every poll. A recreated group has a different ID.
    local _,more=sweep(64,true)
    if p.denied and p.denied[4] and (requeued or more) then return -6 end
    if #p.lanes==0 then return {} end
    if more then
        reclaim(64,lanePrefixes(p.lanes,p.name))
        -- The rest can include this group's leases, so this poll proves no idle time.
        p.probe=nil
    end
    local count=call('ZCARD',R)
    if count==0 then return {} end
    local omitted,untilMs=0,now+1000
    local probe=p.probe
    local due=stampMs(now)
    local heads
    local function dueHead(key,pos)
        if not key then return false end
        local at=string.sub(key,pos,pos+15)
        if at<=due then return true end
        if probe then untilMs=math.min(untilMs,tonumber(at)) end
        return false
    end
    -- One bounded read covers both modes. Future rows still bound the idle marker.
    if count<=#p.lanes*(p.scheduled==nil and 2 or 1) then
        heads={}
        for _,key in ipairs(call('ZRANGEBYLEX',R,'-','+','LIMIT',0,count)) do
            local sep=string.find(key,'|',1,true)
            -- Keyed events belong to fair claims, which this scan does not cover.
            if string.byte(key,sep+1)<50 and dueHead(key,sep+3) then
                local scheduled=string.byte(key,sep+1)==49
                if p.scheduled==nil or p.scheduled==scheduled then
                    local gid=string.sub(key,1,sep-1)
                    heads[gid]=bit.bor(heads[gid] or 0,scheduled and 2 or 1)
                end
            end
        end
        if not next(heads) then return probe and idlePoll(probe,untilMs) or {} end
    end
    local fields={}
    for i,lane in ipairs(p.lanes) do fields[i]='n:'..lane..':'..p.name end
    local ids=call('HMGET',C,unpack(fields))
    local skip={}
    if p.eligibleOnly then
        local cache={}
        local function denial(raw)
            if not raw then return 0 end
            if cache[raw]~=nil then return cache[raw] end
            local q=decode(raw)
            local deadline=false
            if q.paused or (q.state and q.state~='ACTIVE' and q.state~='DRAINING') then
                deadline=now+1000
            elseif q.capacity and q.hold and q.hold>now then
                deadline=q.hold
            elseif not eligible(q,0) then
                -- A dry shard with possible donors remains discoverable.
                local start=window(q)
                local cap=not p.layout and q.capacity or q.exhausted and (q.credit or q.slice)
                if q.start and q.start>start then deadline=q.start
                elseif q.start==start and (q.jointMax==0 or (cap and spare(cap,q.used,1)==0)) then
                    deadline=start+q.seconds*1000
                else deadline=0 end
            end
            cache[raw]=deadline
            return deadline
        end
        local function exclude(i,deadline)
            ids[i]=false
            if deadline==0 then probe=nil
            else
                skip[i]=true
                omitted=omitted+1
                untilMs=math.min(untilMs,deadline)
            end
        end
        local lanes={}
        for i,gid in ipairs(ids) do
            if gid and (not heads or heads[gid]) then lanes[#lanes+1]=p.lanes[i]
            else ids[i]=false end
        end
        if #lanes==0 then return probe and idlePoll(probe,untilMs) or {} end
        loadBudgets(lanes,true)
        local keys,slots={},{}
        for i,gid in ipairs(ids) do
            if gid then
                local lane=p.lanes[i]
                local names,values
                if budgetRows then names,values=budgetLanes[lane],budgetRows
                else names,values=policies(lane,true) end
                local denied
                for k,key in ipairs(names) do
                    denied=denial(values[budgetRows and key or k])
                    if denied then break end
                end
                if denied then exclude(i,denied)
                else
                    keys[#keys+1]='g:'..gid
                    slots[#keys]=i
                end
            end
        end
        if #keys>0 then
            local active=call('HMGET',C,unpack(keys))
            for j,i in ipairs(slots) do
                local denied=denial(active[j])
                if denied then exclude(i,denied) end
            end
        end
    end
    local function pending(pre)
        return dueHead(call('ZRANGEBYLEX',R,'['..pre,'['..pre..'~','LIMIT',0,1)[1],#pre+1)
    end
    local out={}
    for i,gid in ipairs(ids) do
        if gid and heads then
            local modes=heads[gid]
            if modes and modes~=2 then out[#out+1]=i end
            if modes and modes~=1 then out[#out+1]=-i end
        elseif gid and p.scheduled==nil then
            -- Adjacent sorted prefixes share a seek. A second immediate row can hide a scheduled head.
            local later=prefix(gid,true)
            local pair=call('ZRANGEBYLEX',R,'['..prefix(gid,false),'['..later..'~','LIMIT',0,2)
            local first=pair[1]
            if first and first<later then
                if dueHead(first,#later+1) then out[#out+1]=i end
                first=pair[2]
            end
            if first then
                if first<later then
                    if pending(later) then out[#out+1]=-i end
                elseif dueHead(first,#later+1) then out[#out+1]=-i end
            end
        elseif gid then
            if p.scheduled~=true and pending(prefix(gid,false)) then out[#out+1]=i end
            if p.scheduled~=false and pending(prefix(gid,true)) then out[#out+1]=-i end
        end
    end
    if probe and #out==0 and omitted<#ids then return idlePoll(probe,untilMs) end
    if omitted>=4 and (#ids-omitted<=32 or omitted*2>=#ids) then
        local keep={}
        for i=1,#ids do if not skip[i] then keep[#keep+1]=i end end
        return {eligibilityVersion(),now,untilMs,keep,out}
    end
    return out
end
if jointOp then
    if pageRead then
        local result,keep=packets().readPages(sweep,reclaim,lanePrefixes)
        if p.wake then return idlePoll(p.seed,p.wake) end
        if keep then return {eligibilityVersion(),now,now+1000,keep,result} end
        return result
    end
    if op=='e:acks' then return packets().settlePages(p.name) end
    if op=='e:jointAck' then return packets().jointAck() end
    if op=='e:dispatch' and p.pages then
        local settled,drained=packets().jointAck()
        if settled~=p.expected then return settled end
        if drained then return {} end
    end
    if p.coalesced then
        -- A fallback must see every original timer, receipt and budget.
        if call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
            or call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1)[1] then return -4 end
        return packets().joint()
    end
    local limit=math.min(256,math.max(16,p.limit))
    local swept,more=sweep(limit)
    if more and op=='e:joint' then
        local prefixes={}
        for i,name in ipairs(p.groups) do
            prefixes[i]=prefix(call('HGET',C,'n:'..p.lane..':'..name) or 0,p.scheduled)
        end
        reclaim(limit,prefixes)
    -- A lane's hint can outlive its last ready entry, so it does not show that a dispatch has work.
    elseif more and reclaim(limit) then swept=1 end
    if op=='e:dispatch' then return packets().dispatch(swept==0 and hints) end
    return packets().joint()
end

-- A pause, lease change or split ACK may already have expanded the event.
-- Validate every group before accepting a late all-success confirmation.
if op=='e:fanout' then
    if not p.previous then return call('HLEN',B)>0 and -4 or 0 end
    local fields,keys={},{}
    local id
    for i,name in ipairs(p.groups) do
        local receipt=string.sub(p.previous,36*i-35,36*i)
        local gid=call('HGET',C,'n:'..p.lane..':'..name)
        local key=call('HGET',S,'t:'..receipt)
        if not gid or not key or string.sub(key,1,#key-37)~=gid then return -2 end
        id=id or string.sub(key,-36)
        if key~=gid..':'..id then return -2 end
        local d=get('d:'..key)
        if not d or d.joint~=i or d.attempt~=1 or d.state~='i' or d.receipt~=receipt or d.due<=now then return -2 end
        keys[i]=key
        fields[#fields+1]='d:'..key
        fields[#fields+1]='t:'..receipt
    end
    local e=get('e:'..id)
    if not e or e.joint~=#p.groups or e.refs~=#p.groups or (not not e.at)~=p.scheduled or e.grace~=0 or e.body~=id then return -2 end
    if call('HEXISTS',B,id)==0 then return err('missing fanout body') end
    local ok=redis.acl_check_cmd
    local allowed=ok('HDEL',S,id) and ok('HDEL',B,id) and ok('ZREM',T,id)
    if call('HLEN',B)==1 then
        if call('ZCARD',H)==0 then allowed=allowed and ok('DEL',S)
        elseif not p.persist then
            allowed=allowed and ok('ZREVRANGE',H,0,0) and ok('PEXPIREAT',S,now) and ok('PEXPIREAT',H,now)
        end
    end
    if not allowed then return redis.error_reply('NOPERM fanout settlement permissions required') end
    call('ZREM',T,unpack(keys))
    call('HDEL',S,'e:'..id,skey(id),unpack(fields))
    call('HDEL',B,id)
    freed=true
    return 1
end
-- Lua errors do not undo earlier writes. Check before creating any ready entries.
local publicationSeq,readyCount,timerCount
if op=='e:pack' or (op=='e:publish' and #p.items>1) then
    local ok=redis.acl_check_cmd
    if not (canSettle(ok,true) and ok('HSET',B,'x','x') and ok('PERSIST',S) and ok('PERSIST',H)
        and not (p.restore and p.restore.pages and not ok('HSET',idx(1),'x','x'))) then
        return redis.error_reply('NOPERM packed publication permissions required')
    end
    local invalid=eventKeysError(true,true)
    if invalid then return invalid end
    local seq,historyCount
    seq,readyCount,timerCount,historyCount=packetCounters()
    if not (counterValue(seq) and counterValue(readyCount) and counterValue(timerCount)
        and counterValue(historyCount)) then return err('invalid publication counter') end
    publicationSeq=seq
elseif op=='e:publish' and p.validateOnly then
    local invalid=eventKeysError(false,p.ttl)
    if invalid then return invalid end
    if not counterValue(call('HGET',S,'seq')) then return err('invalid publication counter') end
end
${only(NOT_CONSUMING, progressLua)}
if op=='e:pack' then
    local dest,remember
    if p.routes then
        -- Decline the whole group before publication if any route needs individual handling.
        if p.separate
            or (p.grace~=0 and not p.digestVector and not p.validateOnly)
            or #p.routes<1 or #p.routes>32 or not redis.acl_check_cmd('HSET',G,'x','x')
            or not redis.acl_check_cmd('HMGET',G,'x') then return 0 end
        -- Read-only checks carry route identities and the sealed ID vector, without bodies.
        local checking=p.validateOnly and not p.frames
        local finish,fields,heads=0,{},{}
        for i,r in ipairs(p.routes) do
            if not checking then
                if r[5]<=finish or r[5]>#p.frames or r[5]%1~=0 or r[4]<finish or r[4]>=r[5] then return 0 end
                finish=r[5]
            end
            local head=heads[#heads]
            if head and r[1]==head[1] and r[2]==head[2] then
                r.head=head
            else
                heads[#heads+1]=r
                fields[#heads]='o'..r[1]
            end
        end
        if not checking and finish~=#p.frames then return 0 end
        local epochs=call('HMGET',G,unpack(fields))
        local cached
        if redis.acl_check_cmd('HMGET',C,'x') then
            for i,r in ipairs(heads) do fields[i]='route:'..r[1] end
            cached=call('HMGET',C,unpack(fields))
        end
        local lanes={}
        for i,r in ipairs(heads) do
            if epochs[i]~=publishEpoch and not canPublish(r[1]) then return 0 end
            -- Types on one lane share its filters.
            local route=lanes[r[1]]
            if not route then
                route={routing(r[1],cached and cached[i])}
                lanes[r[1]]=route
            end
            r.dest=recipients(route[1],r[2],r[1])
            r.remember=route[2] or route[1].update
            if r.remember then remember=true end
            if #r.dest==0 or #r.dest>${MAX_FANOUT} then return 0 end
        end
        -- Adjacent routes can share a destination and still require different groups.
        for _,r in ipairs(p.routes) do
            if r[6] and not includesGroups((r.head or r).dest,r[6],r[1]) then return 0 end
        end
    elseif p.restore then
        -- Saved frames go back to their own subscriptions. Anything unusual restores item by item.
        local r=p.restore
        if not canPublish(p.lane) or #r.names<1 or #r.names>${MAX_FANOUT} or not p.frames then return 0 end
        dest={}
        local seen={}
        for i,name in ipairs(r.names) do
            dest[i]=call('HGET',C,'n:'..p.lane..':'..name)
            if not dest[i] or seen[dest[i]] then return 0 end
            seen[dest[i]]=true
        end
        if r.pages then
            if leaseHolder()~=r.token then return 0 end
            -- Each saved copy is marked, the first in the calling object. A finished object takes no marks.
            local marked,total=0,0
            for i,m in ipairs(r.pages) do
                local done=call('HGET',idx(1),m[1])
                if done=='+' or not done then
                    if i==1 then return 0 end
                else
                    m.done=done
                    marked=marked+progress(done,m[3])
                    for j=2,#m[3],2 do total=total+m[3][j] end
                end
            end
            -- 3 means an earlier pass restored all of it. Part of it goes item by item.
            if marked>0 then return marked==total and 3 or 0 end
        end
        local due=p.at or now
        for i,frame in ipairs(p.frames) do
            local ex=r.expires[i]
            if ex then
                if ex<=due then return 0 end
                frame[3]=ex-due
            end
        end
    elseif p.fair then
        if not canPublish(p.lane) or p.separate or (not p.validateOnly and not eventState.fairAllowed()) then return 0 end
        local route,types
        route,remember=routing(p.lane,eventState.route)
        types={}
        for _,x in ipairs(p.fair) do
            local first=types[x[1]]
            if first then x.dest,x.groups,x.initial=first.dest,first.groups,first.initial
            else
                types[x[1]]=x
                x.dest,x.groups=recipients(route,x[1],p.lane),{}
                if #x.dest==0 or #x.dest>${MAX_FANOUT} then return 0 end
                for _,gid in ipairs(x.dest) do x.groups[gid]='r' end
                x.initial=encode(x.groups)
            end
            if (p.requiredGroups and not includesGroups(x.dest,p.requiredGroups,p.lane))
                or (x[5] and not includesGroups(x.dest,x[5],p.lane)) then return 0 end
        end
        remember=remember or route.update
    else
        if not canPublish(p.lane) then return err('lane closed to publishing') end
        local route
        route,remember=routing(p.lane,eventState.route)
        dest=recipients(route,p.kind,p.lane)
        remember=remember or route.update
        if p.requiredGroups and not includesGroups(dest,p.requiredGroups,p.lane) then
            return err('required consumer group missing or not subscribed')
        end
        if #dest==0 then return 0 end
    end
    local keys
    if not p.vector or p.vector<1 or p.vector>1000 or p.vector%1~=0 or not ARGV[3] or #ARGV[3]~=16*p.vector then
        return err('invalid ID vector')
    end
    if rawIds then
        -- The unpacker returns a trailing cursor after the fixed-width fields.
        keys={struct.unpack(string.rep('c16',p.vector),ARGV[3])}
        keys[p.vector+1]=nil
        if not p.unique then
            local seen={}
            for i=1,p.vector do
                local key=keys[i]
                if seen[key] then return (p.routes or p.restore) and 0 or err('duplicate ID in batch') end
                seen[key]=true
            end
        end
    else
        keys={}
        local seen={}
        p.ids={}
        for i=1,p.vector do
            local id=textId(string.sub(ARGV[3],16*i-15,16*i))
            p.ids[i]=id
            if seen[id] then return (p.routes or p.restore) and 0 or err('duplicate ID in batch') end
            seen[id]=true
            keys[i]=skey(id)
        end
    end
    local count=#keys
    if p.grace>0 and not p.validateOnly and not p.digestVector then
        return err('missing digest vector')
    end
    if p.digestVector then
        digests=ARGV[#ARGV-(p.mins and 1 or 0)]
        if not digests or #digests~=32*count or not p.frames then
            return err('invalid digest vector')
        end
    end
    if not p.validateOnly or p.frames then
        -- A substring past the end silently truncates. Check frame boundaries before writes.
        local raw=p.mins and ARGV[#ARGV]
        if raw and (p.times or p.separate or #p.frames~=#p.mins or #p.mins~=#p.maxes or #raw~=3*count) then
            return err('invalid schedule vector')
        end
        local lone=p.fair and #p.fair-#p.frames or 0
        local bodies=p.separate and count or #p.frames+lone
        if #ARGV~=3+bodies+(raw and 1 or 0)+(digests and 1 or 0)
            or (p.times and #p.times~=count) then
            return err('invalid frame length')
        end
        local last=0
        for i,frame in ipairs(p.frames) do
            local ttl=frame[3]
            if ttl and (type(ttl)~='number' or ttl<1 or ttl>${MAX_MS} or ttl%1~=0) then return err('invalid frame TTL') end
            last=last+frame[2]
            if frame[2]<1 or frame[2]>64 or last%1~=0 or last>count then return err('invalid ID frame') end
            if raw then
                local a,b,c=string.byte(raw,3*last-2,3*last)
                if p.maxes[i]-p.mins[i]~=1024*a+4*b+bit.rshift(c,6) then return err('invalid schedule range') end
            end
        end
        if last+lone~=count then return err('invalid ID count') end
    end
    -- The state key is persistent while bodies are live. A refused write leaves the serial unchanged.
    local seq=publicationSeq
    local addPackets=not p.validateOnly and packets(true)
    local function countPackets(extra,timers)
        countExtra('ready',extra)
        countExtra('timers',timers)
        if dueWork then sweep(math.min(128,count)) end
        return 1
    end
    -- A restore marks its slots after its writes.
    local function settle(result)
        local r=p.restore
        if r and r.pages then
            for _,m in ipairs(r.pages) do
                if m.done then progress(m.done,m[3],m[1],m[2]) end
            end
        end
        return result
    end
    if layout and not remember and not p.validateOnly and not p.separate and not eventState.known
        -- Wider routes update ready entries directly and need the read-first path.
        and (not dest or #dest<=${MAX_FANOUT}) and #p.frames<=96 and publicationBodies>0
        and redis.acl_check_cmd('HSETEX',S,'FNX','FIELDS',1,'x','x') then
        if seq and #seq<=15 and string.match(seq,'^[1-9]%d*$') then
            local extra,timers=addPackets(dest,ts(tonumber(seq)+1),keys,true)
            if extra then
                -- No intervening counter edits in the guarded write. Persist one absolute update.
                if extra>0 and #seq<14 and #(readyCount or '')<14 and (timers==0 or #(timerCount or '')<14) then
                    local nextSeq,nextReady=tonumber(seq)+1,tonumber(readyCount or 0)+extra
                    if timers==0 then call('HSET',S,'seq',nextSeq,'ready',nextReady)
                    else call('HSET',S,'seq',nextSeq,'ready',nextReady,'timers',tonumber(timerCount or 0)+timers) end
                    if dueWork then sweep(math.min(128,count)) end
                    return settle(1)
                end
                call('HINCRBY',S,'seq',1)
                return settle(countPackets(extra,timers))
            end
            if p.routes then return 0 end
        end
    end
    -- Only a new binary layout proves the state hash (including retained IDs) is empty.
    local fresh=rawIds and not layout and redis.acl_check_cmd('HMGET',S,'x')
    local old=not fresh and call('HMGET',S,unpack(keys))
    for index=1,old and count or 0 do
        if old[index] then
            if p.fair then return {} end
            if p.restore then return 0 end
            if index==1 and old[count] and rawIds and p.validateOnly and not p.frames
                and (not p.routes or p.sizes) then return packets().replay(old,keys) end
            if p.routes or p.separate or not p.frames then return 0 end
            -- Verify intact retries in place. A different layout can still be read-only.
            local first=1
            for i,frame in ipairs(p.frames) do
                local record=old[first]
                if not record then return 0 end
                local key=packets().packetKey(record)
                local f=key and get('P:'..key)
                local last=first+frame[2]-1
                if not f or f.sparse or f.separate or f.lane~=p.lane or f.n~=frame[2]
                    or f.ids~=frameIds(first,last) then
                    if index==1 and old[count] and rawIds and not digests then
                        return packets().replay(old,keys)
                    end
                    return 0
                end
                if f.untilMs and (f.untilMs<=now or tonumber(call('ZSCORE',H,key))~=f.untilMs) then return 0 end
                for j=first,last do
                    local owner=rawIds and f.ref or f.ref..string.format('%02d',j-first)
                    if old[j]~=owner then return 0 end
                end
                if string.byte(f.ref)==35 then
                    if not digests then return 0 end
                    local parent=call('HGET',S,(rawIds and 'packet-reference:' or 'p:')..f.ref)
                    if parent~=key..string.sub(digests,32*first-31,32*last) then return 0 end
                else
                    if f.kind~=p.kind or f.fair or body(i)~=call('HGET',B,key) then return 0 end
                    local scheduled=not p.immediateFrames or i>p.immediateFrames
                    if scheduled and p.times then
                        if f.schedule or f.at==false then return 0 end
                        for j=first,last do
                            if (f.times and f.times[j-first+1] or f.at)~=p.times[j] then return 0 end
                        end
                    else
                        local minimum=scheduled and p.mins and p.mins[i]
                        if f.at~=(minimum or p.at) or f.times then return 0 end
                        if minimum and minimum~=p.maxes[i] then
                            if f.schedule~=string.sub(ARGV[#ARGV],3*first-2,3*last) then return 0 end
                        elseif f.schedule then return 0 end
                    end
                end
                first=last+1
            end
            return 2
        end
    end
    if p.validateOnly then return 1 end
    if p.routes and redis.acl_check_cmd('HSET',C,'x','x') then
        local updates,saved={},{}
        for _,r in ipairs(p.routes) do
            if r.remember and not saved[r[1]] then
                saved[r[1]]=true
                updates[#updates+1]='route:'..r[1]
                updates[#updates+1]=encode(r.remember)
            end
        end
        if #updates>0 then call('HSET',C,unpack(updates)) end
    elseif not p.routes and remember then rememberRoute(p.lane,remember) end
    -- Waking the state is no growing write, so a full server would accept the batch after it.
    if rawIds and not layout then call('HSET',S,'#bin',2) end
    local serial=ts(call('HINCRBY',S,'seq',1))
    wake(B,S,H,nil,publicationBodies)
    return settle(countPackets(addPackets(dest,serial,keys)))
end
${persistLua}
${restoreLua}
if op=='e:publish' then
    if not canPublish(p.lane) then return err('lane closed to publishing') end
    if not publishedRoute then publishedRoute,remembered=routing(p.lane,eventState.route) end
    if p.rows then
        ${publishRows}
    end
    local route,mask,seen,frames,expired,dests,costs,keys={},{},{},{},{},{},{},{}
    local added=0
    local priorRows,priorKeys=eventState.prior
    local items=p.items
    if #items>1 then
        local ids={}
        for i=1,#items do ids[i]=rawIds and skey(items[i][1]) or items[i][1] end
        if rawIds then priorKeys=ids else ${prefixed('priorKeys', "'s:'", 'ids')} end
        priorRows=priorRows or call('HMGET',S,unpack(priorKeys))
    end
    local probes,framesToCheck,bytes={},{},0
    local lastOwner,lastExpiry
    local required=p.requiredGroups
    -- Validate the complete request before mutating the queue. Lua errors do not roll back writes.
    for i=1,#items do
        local x=items[i]
        local id,sig,kind=x[1],x[2],x[3]
        -- Every customer has a kind of its own, but they share the recipients of the type.
        local base=kind
        if fair then
            local cost,key,mark=eventState.fairParts(kind)
            costs[i],keys[i]=cost or false,key
            if mark then base=string.sub(kind,1,mark-1) end
        end
        if (required or x[9]) and includesGroups then
            local dest=route[base]
            if not dest then
                dest=recipients(publishedRoute,kind,p.lane)
                if p.requiredGroups and not includesGroups(dest,p.requiredGroups,p.lane) then
                    return err('required consumer group missing or not subscribed')
                end
                if #dest>0 then route[base]=dest end
            end
            if x[9] and not includesGroups(dest,x[9],p.lane) then
                return err('required consumer group missing or not subscribed')
            end
        end
        if seen[id] then return err('duplicate ID in batch') end
        seen[id]=true
        local field=priorKeys and priorKeys[i] or skey(id)
        local prior
        if priorRows then prior=priorRows[i] else prior=call('HGET',S,field) end
        if prior and string.byte(prior)~=64 then
            local h=packets().packetKey(prior) or id
            if h~=lastOwner then
                lastOwner=h
                lastExpiry=tonumber(call('ZSCORE',H,h))
            end
            if lastExpiry and lastExpiry<=now then expired[h]=true; prior=false end
        end
        if prior then
            if string.byte(prior)==64 then
                -- Compare bytes in the SDK only on collision. Recheck the frame ID on retry.
                local key=packets().packetKey(prior)
                if x[8]~=key then
                    local entry=framesToCheck[key]
                    if not entry then
                        local e=get('P:'..key) or get('e:'..id)
                        local data=call('HGET',B,key)
                        -- Bound the SDK's decompressed bytes per verification round.
                        bytes=bytes+bodySize(data,true)
                        if #probes>=64 or (#probes>0 and bytes>16777216) then return {-2,probes} end
                        entry={event=e,times=unpackTimes(e),slots={}}
                        framesToCheck[key]=entry
                        probes[#probes+1]={key,data,entry.slots}
                    end
                    local e=entry.event
                    local slot=packets().packetSlot(entry,prior,field)
                    if not slot or e.lane~=p.lane or (entry.times and entry.times[slot+1] or e.at)~=x[4]
                        or (e.fair and eventState.memberKind(e,slot+1) or e.kind)~=kind then return err('conflicting event ID') end
                    local slots=entry.slots
                    slots[#slots+1]={i,slot}
                end
            elseif string.byte(prior)==35 then
                if packets().packetDigest(prior,field)~=sig then return err('conflicting event ID') end
            elseif string.byte(prior)==126 then
                if digestText(string.sub(prior,2,33))~=sig then return err('conflicting event ID') end
            elseif string.sub(prior,1,43)~=sig then return err('conflicting event ID') end
            mask[i]=0
        else
            local dest=route[base]
            if not dest then
                dest=recipients(publishedRoute,kind,p.lane)
                if #dest==0 then return err('no subscriber for event type') end
                route[base]=dest
            end
            dests[i]=dest
            if x[6] then frames[x[5]]=(frames[x[5]] or 0)+1 end
            added=added+1; mask[i]=1
        end
    end
    if #probes>0 then return {-2,probes,added} end
    if p.validateOnly or added==0 then return mask end
    if p.packed and added<#p.items then return {-1} end
    if #p.items==1 and next(expired) and not (redis.acl_check_cmd('HDEL',S,'x')
        and redis.acl_check_cmd('ZREM',H,'x')) then
        return redis.error_reply('NOPERM history cleanup permissions required')
    end
    if #p.items==1 then
        local invalid=eventKeysError(false,p.ttl)
        if invalid then return invalid end
    end
    local serial=redis.pcall('HINCRBY',S,'seq',1)
    if type(serial)=='table' then return serial end
    rememberRoute(p.lane,remembered or publishedRoute.update)
    wake(B,S,H,nil,publicationBodies)
    serial=ts(serial)
    for h in pairs(expired) do packets().forgetHistory(h) end
    local stored={}
    local bodies,records,entries,timers={},{},{},{}
    local bodyCount,recordCount=0,0
    local commonTtl,dispatched,offset=p.ttl,A,p.vector and 3 or 2
    local lastDue,lastStamp,lastEx,expiry
    for i=1,#items do
        if mask[i]==1 then
            local x=items[i]
            local id,sig,kind,at,ix,pos=x[1],x[2],x[3],x[4],x[5],x[6]
            local dest=dests[i]
            local due=at or now
            if due~=lastDue then lastDue,lastStamp=due,stampMs(due)..':'..serial end
            local key=pos and (p.batch..':'..ix) or id
            if not pos or not stored[key] then
                bodies[bodyCount+1]=key; bodies[bodyCount+2]=ARGV[offset+ix]
                bodyCount=bodyCount+2
                if pos then call('HSET',S,'f:'..key,frames[ix]); stored[key]=true end
            end
            -- Slot 10 overrides the common lifetime, false for none.
            local ttl=x[10]
            if ttl==nil then ttl=commonTtl end
            local ex=ttl and due+ttl or false
            local keyed=dispatched and costs[i]
            local lone=#dest==1 and not pos and (not dispatched or keyed)
            local order=lone and string.format('%s%04d',lastStamp,i) or serial..string.format('%04d',i)
            local e=not lone and {lane=A and not keyed and p.lane or nil,kind=kind,at=at,ex=ex,refs=#dest,body=key,
                pos=pos,grace=p.grace,enc=x[7]}
            if lone then
                local n=recordCount
                recordCount=n+2
                if ex and ex~=lastEx then lastEx,expiry=ex,string.format('%.0f',ex) end
                records[n+1]=priorKeys and priorKeys[i] or skey(id)
                records[n+2],entries[n+2]=compact(dest[1],x,ex and expiry,order,costs[i],keys[i])
                entries[n+1]='0'
                if ex then timers[#timers+1]=expiry; timers[#timers+1]=row(dest[1],id) end
            elseif #dest==1 then
                e.gid=dest[1]; e.id=id; e.attempt=0
                ready(row(e.gid,id),e,e,due,order,sig)
            elseif #dest<=64 then
                share(id,sig,e,dest,due,order)
            else
                call('HSET',S,skey(id),sig,'e:'..id,encode(e))
                for _,gid in ipairs(dest) do
                    ready(row(gid,id),{gid=gid,id=id,attempt=0},e,due,order)
                end
            end
        end
    end
    eventState.bulk('HSET',B,bodies)
    eventState.bulk('HSET',S,records)
    eventState.bulk('ZADD',R,entries)
    eventState.bulk('ZADD',T,timers)
    if fair then fair.join() end
    if added>1 then sweep(added) end
    return mask
end

local gid=firstGroup or call('HGET',C,'n:'..p.lane..':'..p.name)
local raw=firstPolicy or eventState.raw or gid and call('HGET',C,'g:'..gid)
if not raw then return err('unknown consumer group') end
-- Full-range receipts carry their deadline. Only individual ACKs need the retry policy.
local g=op~='e:ack' and (eventState.policy or decode(raw))

local sent={}
local function emit(out,d,e,data)
    sent[e.body]=true
    out[#out+1]={encode({id=d.id,kind=e.kind,at=e.at,ex=e.ex,body=e.body,pos=e.pos,enc=e.enc,attempt=d.attempt,
        receipt=d.receipt,due=d.due,reason=d.reason,failed=d.failed,worker=d.worker}),data}
end
if op=='e:claim' then
    local ok=redis.acl_check_cmd
    if not firstPolicy and ((g.capacity and not ok('HSET',C,'x','x'))
        or (not (ok('HMGET',G,'x') and ok('HSET',G,'x','x')) and #bindings(p.lane)>0)) then
        return redis.error_reply('NOPERM quota permissions required')
    end
    if p.ids then
        local settled=settleBlocks(gid)
        if not settled then return -4 end
        if settled~=p.expected then return settled end
    end
    -- A replayed ACK must never claim a second event.
    if p.previous then
        local token=p.previous
        if string.byte(token,15)==52 and ackShared(token,gid)==1 then
            token=nil
        elseif string.sub(token,15,15)=='8' then
            local root=string.sub(token,1,34)
            local result=settlePacket(gid,root,p.whole or 1,tonumber(string.sub(token,35),16),true)
            if p.whole and result~=p.whole then return -4 end
            if result==0 then return false end
            if result then token=nil end
        end
        if token then
            local k=call('HGET',S,'t:'..token)
            if not k or string.sub(k,1,#k-37)~=gid then return false end
            local id=string.sub(k,-36)
            local d,e=delivery(k,id)
            if not d or d.gid~=gid or d.state~='i' or d.receipt~=token or expire(k,d,e,g) then return false end
            complete(k,d,e,token)
        end
    end
    local sweepLimit,more=math.min(256,math.max(16,p.limit))
    if not firstDue then more=select(2,sweep(sweepLimit)) end
    local open,policy=activePolicy(g,raw)
    if not open or p.limit==0 then return {} end
    local pre=p.fair and gid..'|3|' or prefix(gid,p.scheduled)
    local lo,hi='['..pre,'['..pre..stampMs(now)..'~'
    if more then reclaim(sweepLimit,{pre}) end
    local head=firstDue
    if not head and p.limit==1 and p.layout and not p.fair then
        head=call('ZRANGEBYLEX',R,lo,hi,'LIMIT',0,1)
        if #head==0 then return {} end
    end
    local n=firstLimit or allowance(p.lane,available(g,p.limit))
    if n==0 then
        if needsCredit and (head or call('ZRANGEBYLEX',R,lo,hi,'LIMIT',0,1)[1]
            or (p.fair and call('ZRANGEBYLEX',R,'['..gid..'|2|','('..pre,'LIMIT',0,1)[1])) then
            return shortage()
        end
        return {}
    end
    ${claimPage}
    ${claimCosts}
    local extra=0
    -- Later events only get what an expensive one leaves.
    local function admit(kind)
        if p.fair or not string.find(kind,'#',1,true) then return true end
        local cost=tonumber(string.match(kind,'#(%d+)#'))
        if not fits(cost,claimed+extra) then return false end
        extra=extra+cost-1
        n=math.min(n,math.max(claimed+1,units-extra))
        return true
    end
    local function take(id,key)
        local k=row(gid,id)
        local sigKey=skey(id)
        local sig=call('HGET',S,sigKey)
        if key and sig and string.byte(sig,44)==33 then
            local a=decode(string.sub(sig,45))
            if a[6] and a[1]==gid and (not a[4] or a[4]>now) then
                local data=readBody(id,a[5])
                if not data or not admit(a[2]) then return false end
                out[#out+1]=leaseSingle(k,id,key,sigKey,sig,a,token(),now+g.ackTimeoutMs,data)
                claimed=claimed+1
                return
            end
        end
        local d,e=delivery(k,id,sig)
        if d and d.state=='r' and not expire(k,d,e,g) then
            local data=not sent[e.body] and readBody(e.body,e.enc)
            if data==nil or not admit(e.kind) then return false end
            call('ZREM',R,p.fair and key or d.key)
            d.key=nil; d.state='i'; d.attempt=d.attempt+1; d.worker=p.worker
            d.receipt=token(); d.due=now+g.ackTimeoutMs
            if d~=e and d.attempt==1 and not e.pos and not e.parent and not d.joint then
                out[#out+1]=lease(k,id,gid,e,d.receipt,d.due,data)
            else
                local encoded=encode(d)
                call('HSET',S,field(k,d),encoded,'t:'..d.receipt,k)
                if d==e and not e.pos then out[#out+1]={encoded,data}
                else emit(out,d,e,data) end
                call('ZADD',T,d.due,k)
            end
            claimed=claimed+1
        end
    end
    ${fairClaim}
    -- Retry once if expired records hid a due event.
    local expanded=0
    -- Even a small claim can fit in one packet. Avoid reading a full page of
    -- headers for it. The next pass covers short packets and single events.
    local first=claimed==0 and p.decode and ((rawIds and n>1) or (p.layout and n>=64)) and 0 or 1
    for page=first,2 do
        local limit=page==0 and math.ceil(n/64) or (page==2 and claimed==0) and 64 or n-claimed
        -- Estimate the remaining packets from page zero, then fall back to singles.
        local estimate=page==1 and claimed>0 and claimed>=16*#out and limit>=16
        if estimate then limit=math.ceil(limit*#out/claimed)+1 end
        local full=false
        local candidates=head or call('ZRANGEBYLEX',R,lo,hi,'LIMIT',0,limit)
        head=nil
        if not p.decode then
            local remaining=n-claimed
            for _,key in ipairs(candidates) do
                local packed=string.sub(key,-37,-37)=='@'
                local e
                if packed then e=get('P:'..string.sub(key,-37))
                else
                    local id=string.sub(key,-36)
                    local _,event=delivery(row(gid,id),id)
                    e=event
                end
                local available=packed and packets().availableInPacket(e,gid) or ((not e.ex or e.ex>now) and 1 or 0)
                if available>0 then
                    if e.enc then
                        if claimed>0 then full=true; break end
                        if p.previous then return {} end
                        return err('compressed events require a decoder')
                    end
                    remaining=remaining-available
                    if remaining<=0 then break end
                end
            end
        end
        if full then break end
        local records,batch
        if p.decode and #candidates>1 and #candidates<=32 and string.byte(candidates[1],-37)==64 then
            records=headers(candidates,true)
            if records then batch=leases() end
        end
        for i,key in ipairs(candidates) do
            if claimed>=n then break end
            if string.sub(key,-37,-37)=='@' then
                local body=string.sub(key,-37)
                local raw=firstPacket or records and records[i] or call('HGET',S,'P:'..body)
                firstPacket=nil
                local t=token()
                local root=string.sub(t,1,14)..'8'..string.sub(t,16,34)
                local reply,count,size
                if raw and p.decode and not edits then
                    reply,count,size=packedLease(raw,key,body,gid,g,#out+1,pageBytes-bytes,n-claimed,batch,root)
                end
                if reply==false then full=true; break end
                if reply then
                    out[#out+1]=reply
                    claimed=claimed+count
                    bytes=bytes+size
                else
                    local ops=packets()
                    local f=get('P:'..body,raw,false,gid,p.lane,n-claimed)
                    -- Never issue a second receipt from a stale ready entry.
                    if not f or f.lane~=p.lane or not ops.atHead(f,gid,key) then full=true; break end
                    local mixed=f.schedule or f.times
                    if not f.sparse and not mixed and f.ex and f.ex<=now then
                        local _,moved=ops.expirePacket(f,gid)
                        expanded=expanded+math.max(f.n,moved or 0)
                        if expanded>=256 then break end
                    else
                        local budget=n-claimed
                        local size=f.bytes
                        if not size or size>pageBytes then
                            budget,size=ops.fitPacket(f,gid,budget,pageBytes-bytes,claimed==0)
                        end
                        if not budget then missing=true; full=true; break end
                        if budget==0 or (claimed>0 and bytes+size>pageBytes) then full=true; break end
                        local allDue=not mixed or (f.latest and f.latest<=now and (not f.ex or f.ex>now))
                        if not f.sparse and allDue and f.n<=budget then
                            if not ops.claimPacket(f,gid,g,root,out,batch) then missing=true; full=true; break end
                            claimed=claimed+f.n
                        elseif not f.sparse and not mixed and p.layout and n==p.limit and n>=64 and claimed>0 then
                            full=true
                            break
                        else
                            local added=ops.claimSparse(f,gid,g,root,out,budget)
                            if not added then missing=true; full=true; break end
                            if added==0 then size=0 end
                            claimed=claimed+added
                        end
                        bytes=bytes+size
                    end
                end
            elseif take(string.sub(key,-36),key)==false then full=true; break end
        end
        if batch then flushLeases(batch) end
        if claimed==n or full or #candidates<limit or expanded>=256 or
            (page>0 and claimed>0 and not estimate) then break end
    end
    -- Return earlier leases or a committed ACK even if the next body is missing.
    if claimed>0 then chargeClaim(gid,g,policy,claimed+extra)
    elseif short then return shortage(short)
    elseif missing and not p.previous and not p.ids then return err('missing event body') end
    return out
end
${only(NOT_CONSUMING, deadDelivery)}
${retireEvents}
if op=='e:dead' then
    local frames={}
    local out,bytes,count={},0,0
    local keys=p.keys
    if not keys then
        sweep(math.max(64,p.limit))
        local pre=gid..'|'
        local from=p.before and '('..pre..ts(p.before[1])..':'..p.before[2] or '['..pre..'~'
        keys=call('ZREVRANGEBYLEX',D,from,'['..pre,'LIMIT',0,p.limit)
    end
    -- Fetch metadata in bounded pages. A packed parent can cover several letters.
    local multi=#keys>1 and redis.acl_check_cmd('HMGET',S,'x')
    local records,offset
    for i,key in ipairs(keys) do
        local id=string.sub(key,-36)
        local d,e
        if multi then
            if not records or i>offset+64 then
                local fields={}
                offset=i-1
                for j=i,math.min(i+63,#keys) do
                    local other=string.sub(keys[j],-36)
                    fields[#fields+1]='e:'..other
                    fields[#fields+1]='d:'..row(gid,other)
                end
                records=call('HMGET',S,unpack(fields))
            end
            local j=(i-offset)*2
            d,e=deadDelivery(id,records[j-1],records[j])
        else d,e=deadDelivery(id) end
        if d and d.gid==gid and d.state=='x' and d.key==key then
            local data,size=false,0
            local seen=e.frame and frames or sent
            if not seen[e.body] then
                if p.peek and (d.bytes or not e.enc) then
                    size=d.bytes or call('HSTRLEN',B,e.body)
                else
                    data=call('HGET',B,e.body)
                    size=bodySize(data,e.enc)
                end
            end
            bytes=bytes+size
            local over=bytes>(p.budget or pageBytes) and (p.budget or #out>0)
            -- A peek names the first letter past the budget, so a merge cannot skip it.
            if over and p.peek then out[#out+1]={key,d.failed,size} end
            if over then break end
            if p.peek then
                seen[e.body]=true
                out[#out+1]={key,d.failed,size}
            elseif e.frame then
                -- One reply per expired frame. Each rank carries the global page offset.
                local f=e.frame
                if data then
                    local ranks={}
                    seen[e.body]=ranks
                    out[#out+1]={encode({kind=f.kind,fair=f.fair,at=f.at,ex=f.ex,ttl=f.ttl,bin=f.bin,
                        map=f.map,times=f.times,timeout=f.timeout}),data,f.ids,f.schedule or false,ranks}
                end
                local ranks=seen[e.body]
                ranks[#ranks+1]=count*64+e.slot-1
            else emit(out,d,e,data) end
            count=count+1
        end
    end
    if p.peek then return #out>0 and encode(out) or '[]' end
    return out
end
if op=='e:ack' or op=='e:fail' then
    local done=eventState.done or 0
    if op=='e:ack' and (#p.ids>1 or rawIds) and #p.ids<=${PAGE_FRAMES} and string.byte(p.ids[1],35)==35 then
        local n=settleBlocks(gid,#p.ids==1)
        if n then
            if #p.ids>1 then sweep(math.min(#p.ids,128)) end
            return done+n
        end
    end
    if #p.ids>1 then edits,editCount={},0 end
    local function individual(receipt)
        local k=call('HGET',S,'t:'..receipt)
        if k and string.sub(k,1,1)=='+' then
            if op=='e:ack' and not p.turn and string.sub(k,2,#k-37)==gid then
                local untilMs=call('ZSCORE',H,string.sub(k,-36))
                if not untilMs or tonumber(untilMs)>now then done=done+1 end
            end
        elseif k then
            local d,e=delivery(k,string.sub(k,-36))
            if d and d.gid==gid and d.state=='i' and d.receipt==receipt then
                if not g then g=decode(raw) end
                if not expire(k,d,e,g) then
                    if op=='e:ack' then
                        complete(k,d,e,receipt)
                    else fail(k,d,e,g,p.reasons and p.reasons[receipt] or p.reason,now) end
                    done=done+1
                end
            end
        end
    end
    local pending
    for _,receipt in ipairs(p.ids) do
        if string.sub(receipt,15,15)=='8' then
            local root=string.sub(receipt,1,34)
            local run=string.sub(receipt,35,35)=='#' and tonumber(string.sub(receipt,36))
            if run then
                local result=settlePacket(gid,root,run,0,p.turn,nil,receipt)
                if result then done=done+result
                else for i=1,run do individual(packets().ticket(root,i)) end end
            else
                pending=pending or {}
                local offsets=pending[root] or {}
                offsets[#offsets+1]=tonumber(string.sub(receipt,35),16)
                pending[root]=offsets
            end
        else individual(receipt) end
    end
    if pending then
        for root,offsets in pairs(pending) do
            local ordered=true
            for i,j in ipairs(offsets) do if j~=i-1 then ordered=false; break end end
            local result=settlePacket(gid,root,#offsets,0,p.turn,not ordered and offsets)
            if result then done=done+result
            else for _,j in ipairs(offsets) do individual(packets().ticket(root,j+1)) end end
        end
    end
    if edits then flushSparse(); sweep(math.min(#p.ids,128)) end
    return done
end
if deadOp then
    if #p.ids>1 then edits,editCount={},0 end
    local done,drop=0,{}
    local multi=#p.ids>1 and redis.acl_check_cmd('HMGET',S,'x')
    local pointers,offset
    local function ordinary(id,raw)
        local k=row(gid,id)
        local d,e=deadDelivery(id,raw)
        if not d then
            local sig=call('HGET',S,skey(id))
            local key=sig and packets().packetKey(sig)
            if key then
                local f=get('P:'..key)
                local v=f and f.groups[gid]
                local deadline=v and call('ZSCORE',T,row(f.clock or gid,key))
                if deadline and tonumber(deadline)<=now then
                    packets().expirePacket(f,gid); d,e=deadDelivery(id)
                    -- The packet's other members have records now.
                    pointers=nil
                end
            end
        end
        if d then
            expire(k,d,e,g)
            if d.state=='x' and (op=='e:discard' or not e.ex or e.ex>now) then
                drop[#drop+1]=d.key
                if op=='e:discard' then finish(k,d,e)
                elseif d==e then
                    d.reason=nil;d.failed=nil;d.worker=nil;d.attempt=0
                    ready(k,d,e,now,'redrive')
                else ready(k,{id=id,gid=gid,attempt=0},e,now,'redrive') end
                done=done+1
            end
        end
    end
    local release={}
    for i,id in ipairs(p.ids) do
        if multi and (not pointers or i>offset+128) then
            local fields={}
            offset=i-1
            for j=i,math.min(i+127,#p.ids) do fields[#fields+1]='e:'..p.ids[j] end
            pointers=call('HMGET',S,unpack(fields))
        end
        local raw=pointers and pointers[i-offset]
        if op=='e:discard' and raw and string.byte(raw)==64 then
            if packets().discardExpired(raw,gid,id,drop,release) then done=done+1 end
        else ordinary(id,raw) end
        if #drop==256 then call('ZREM',D,unpack(drop)); drop={} end
        if #release==512 then call('HDEL',S,unpack(release)); release={} end
    end
    if #release>0 then call('HDEL',S,unpack(release)) end
    if #drop>0 then call('ZREM',D,unpack(drop)) end
    if edits then flushSparse() end
    return done
end
return err('unknown event operation')
`;
