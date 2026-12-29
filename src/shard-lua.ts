// With nothing due, also report the wait until the next timer. Finished IDs can expire late.
export const deadlineLua = String.raw`
local call=redis.call
local expected=ARGV[2]~='' and ARGV[2]
local stamp=call('TIME')
local now=stamp[1]*1000+math.floor(stamp[2]/1000)
local function check()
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
end
local due=check()
if due>0 then return {due} end
local soon=call('HGET',KEYS[8],'p') and tonumber(call('HGET',KEYS[8],'end'))
for _,i in ipairs({3,5,6}) do
    local at=tonumber(call('ZRANGEBYSCORE',KEYS[i],'('..now,'+inf','WITHSCORES','LIMIT',0,1)[2])
    if at and (not soon or at<soon) then soon=at end
end
return {0,soon and soon-now}
`;

// A poll that found its first shard empty asks the others here before it claims. The route is
// lane|mode|names, or empty for any ready lane. This never writes. A claim settles anything unclear.
// A quiet poll asks this first of all. It names its subscription, as no claim would report one missing.
export const dueProbeLua = String.raw`
local call=redis.call
local G,C,R,T,F,J,A=unpack(KEYS)
if call('HGET',G,'#gate')~=ARGV[1] then return 1 end
if ARGV[3] then
    if not call('HGET',C,ARGV[3]) then return 1 end
    if call('EXISTS',R,T,F,J)==0 then return 0 end
end
local stamp=call('TIME')
local now=stamp[1]*1000+math.floor(stamp[2]/1000)
local function due(key) return call('ZRANGEBYSCORE',key,'-inf',now,'LIMIT',0,1)[1] end
if due(T) or call('EXISTS',J)==1 then return 1 end
if call('EXISTS',F)==1 and now>=(tonumber(call('HGET',F,'end')) or 0) then return 1 end
if ARGV[2]=='' then return due(A) and 1 or 0 end
if call('ZCARD',R)==0 then return 0 end
local lane,mode,names=string.match(ARGV[2],'^!?(.-)|(.)|(.*)$')
for name in string.gmatch(names,'[^\n]+') do
    local gid=call('HGET',C,'n:'..lane..':'..name)
    if not gid then return 1 end
    -- A fair poll reads the customer queues and the events due to enter them.
    if mode=='2' then
        if call('ZRANGEBYLEX',R,'['..gid..'|2|','('..gid..'|3|','LIMIT',0,1)[1] then return 1 end
        mode='3'
    end
    local base='['..gid..'|'..mode..'|'
    if call('ZRANGEBYLEX',R,base,base..string.format('%016.0f',now)..'~','LIMIT',0,1)[1] then return 1 end
end
return 0
`;

// Whether a sweep would do anything, by the conditions on which e:sweep returns at once.
export const sweepProbeLua = String.raw`
local call=redis.call
local G,S,T,H,F=unpack(KEYS)
local layout=call('HGET',S,'#bin')
if call('HGET',G,'#gate')~=ARGV[1] or (layout and layout~='2') then return 1 end
if call('EXISTS',T,H,F)==0 then return 0 end
local stamp=call('TIME')
local now=stamp[1]*1000+math.floor(stamp[2]/1000)
if call('HGET',F,'p') then return now>=(tonumber(call('HGET',F,'end')) or 0) and 1 or 0 end
for _,key in ipairs({T,H}) do
    if call('ZRANGEBYSCORE',key,'-inf',now,'LIMIT',0,1)[1] then return 1 end
end
return 0
`;

// Every script refuses a shard without a gate, so a copy stays invisible until its last call opens the gate.
// A lapsed copy starts again from an empty configuration.
export const repairLua = String.raw`
local call=redis.call
local G=KEYS[1]
local op,token=ARGV[1],ARGV[2]
local clock=call('TIME')
local now=clock[1]*1000+math.floor(clock[2]/1000)
if op=='read' then
    return {now,call('HGETALL',G),call('HGETALL',KEYS[2]),call('ZRANGE',KEYS[3],0,-1,'WITHSCORES'),
        call('ZRANGE',KEYS[4],0,-1,'WITHSCORES')}
end
if call('HEXISTS',G,'#gate')==1 then return 1 end
local holder,expiry=string.match(call('HGET',G,'#repair') or '','^(.*)|(%d+)$')
if holder~=token then
    if (holder and tonumber(expiry)>now) or op=='put' or op=='open' then return 0 end
    if holder or op=='lock' then call('DEL',unpack(KEYS)) end
end
-- A no-op delete lets a full server take the copy back, as every edit does.
call('HDEL',G,'')
if op=='open' or op=='create' then
    call('HSET',G,unpack(ARGV,3))
    call('HDEL',G,'#repair')
    return 1
end
call('HSET',G,'#repair',token..'|'..now+5000)
if op=='put' then call(ARGV[4],KEYS[tonumber(ARGV[3])],unpack(ARGV,5)) end
return 2
`;

// Renew in one round trip. Rebalance only when the live member set changes.
export const membershipLua = String.raw`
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
