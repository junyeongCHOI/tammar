import { MAX_FANOUT } from './fanout.js';

// One bounded route per hash slot. F owns identities, receipts and credit.
// J is an immediate/uniform FIFO, a time index or per-subscriber pointers.
const gate = `
local f,j=KEYS[1],KEYS[2]
local call=redis.call
if KEYS[3] and call('HGET',KEYS[3],'#gate')~=ARGV[5] then return -1 end
`;

export const offerOne = gate + String.raw`
local row=ARGV[4]
local immediate=string.byte(ARGV[1])==73
local id=ARGV[2]
if id=='' then id=immediate and string.sub(row,1,36) or string.sub(row,14,49) end
local a=call('HMGET',f,'p',id,'shape','seq','floor','first','bound')
if a[1]~=ARGV[1] then return -1 end
if a[2] then
    if string.sub(a[2],1,43)==ARGV[3] then return 0 end
    return redis.error_reply('ERR conflicting event ID')
end
local size=call('HLEN',f)
if size>=4106 or (a[7] and size>=tonumber(a[7])) then return -2 end
if not redis.acl_check_cmd('HSET',f,id,'') then return redis.error_reply('NOPERM HSET required') end
local at
if immediate then
    local t=call('TIME')
    at=t[1]..string.sub('000000'..t[2],-6,-4)
    row=at..row
else
    at=string.sub(row,1,13)
end
if at<a[5] then return -2 end
local shape=a[3]
if shape=='i' or shape==at then
    local depth=call('RPUSH',j,row)
    call('HSET',f,id,ARGV[3])
    return depth
end
local serial=a[4]+1
-- Promote an initially uniform schedule on the first differing offer.
if #shape==13 then
    local ok=redis.acl_check_cmd
    if not (ok('DEL',j) and ok('ZADD',j,0,'x')) then
        return redis.error_reply('NOPERM mixed schedule permissions required')
    end
    local rows=call('LRANGE',j,0,-1)
    local direct=shape<=a[6] and at<=a[6] and ok('ZPOPMIN',j)
    call('DEL',j)
    for first=1,#rows,128 do
        local fields={}
        for i=first,math.min(first+127,#rows) do
            fields[#fields+1]=shape
            fields[#fields+1]=(100000000+i)..rows[i]
        end
        call('ZADD',j,unpack(fields))
    end
    call('ZADD',j,at,(100000001+#rows)..row)
    call('HSET',f,id,ARGV[3],'shape',direct and 'z' or 'Z','seq',100000001+#rows)
    return size
end
if serial>=1000000000 then return -2 end
if shape=='z' or shape=='Z' then
    call('ZADD',j,at,serial..row)
    if shape=='z' and at>a[6] then call('HSET',f,id,ARGV[3],'seq',serial,'shape','Z')
    else call('HSET',f,id,ARGV[3],'seq',serial) end
else
    if size*shape>=12288 then return -2 end
    local suffix=at..serial..id
    if shape=='3' then call('ZADD',j,0,'A'..suffix,0,'B'..suffix,0,'C'..suffix)
    elseif shape=='2' then call('ZADD',j,0,'A'..suffix,0,'B'..suffix)
    else
        local fields={}
        for i=1,tonumber(shape) do
            fields[2*i-1]=0
            fields[2*i]=string.char(64+i)..suffix
        end
        call('ZADD',j,unpack(fields))
    end
    call('HSET',f,id,ARGV[3]..row,'seq',serial)
    -- Pace publishers by outstanding deliveries, including slow subscribers.
    return size+size*shape/4
end
return size
`;

// One original, one deadline index. The receipt contains an independent
// UUID per group, in the configured order. Only a full match can advance.
export const turnFanout = gate + String.raw`
local previous='t'..ARGV[2]
local a=call('HMGET',f,ARGV[1],'first','end','left','shape',previous)
if not a[1] then return -1 end
local t=call('TIME')
local now=t[1]..string.sub('000000'..t[2],-6,-4)
if now<a[2] or now>=a[3] then return -3 end
if ARGV[2]~='' then
    if not a[6] then return -2 end
    if not redis.acl_check_cmd('HDEL',f,previous) then return redis.error_reply('NOPERM HDEL required') end
end
-- The final ACK needs no credit. Keep the backlog compact until an independent read.
if a[4]=='0' then
    if not a[6] then return -4 end
    call('HDEL',f,previous,string.sub(a[6],28,63))
    return 1
end
if not redis.acl_check_cmd('HSET',f,'left','') then return redis.error_reply('NOPERM HSET required') end
local row
if a[5]=='z' then
    local v=call('ZPOPMIN',j)[1]
    if v then row=string.sub(v,10) end
elseif a[5]=='Z' then
    local v=call('ZRANGEBYSCORE',j,'-inf',now,'LIMIT',0,1)[1]
    if v then row=string.sub(v,10); call('ZREM',j,v) end
elseif a[5]=='i' or a[5]<=now then row=call('LPOP',j) end
if a[6] then call('HDEL',f,previous,string.sub(a[6],28,63)) end
if not row then return 0 end
call('HSET',f,'left',a[4]-1,'t'..ARGV[3],'A'..now..row..ARGV[4]..string.char(#ARGV[4]))
return now..a[1]..row
`;

const forgetShared = String.raw`
local function forgetShared(f,previous,id,history)
    if #history==74 then
        redis.call('HDEL',f,previous,id,'a'..id,'t'..string.sub(history,2,37),'t'..string.sub(history,39,74))
        return
    end
    local keys={previous,id,'a'..id}
    for i=1,#history,37 do keys[#keys+1]='t'..string.sub(history,i+1,i+36) end
    redis.call('HDEL',f,unpack(keys))
end
`;

export const turnOne = gate + forgetShared + String.raw`
local previous='t'..ARGV[2]
local balance='~'..ARGV[1]
local a=call('HMGET',f,'@'..ARGV[1],'first','end','left','shape',previous,balance)
if not a[1] then return -1 end
local t=call('TIME')
local now=t[1]..string.sub('000000'..t[2],-6,-4)
if now<a[2] or now>=a[3] then return -3 end
local multi=a[7]
local slot=multi and string.sub(a[1],1,1) or 'A'
local ack=a[6]
if ARGV[2]~='' then
    if not ack or string.sub(ack,1,1)~=slot then return -2 end
    if not redis.acl_check_cmd('HDEL',f,previous) then return redis.error_reply('NOPERM HDEL required') end
end
local open=a[4]~='0' and multi~='0'
if not open then
    if KEYS[3] then return -4 end
    if a[4]=='0' and call('HGET',f,'cap')=='100000000' then return -3 end
end
local shape=a[5]
local row
local history,id,key
if ack and multi then id=string.sub(ack,15,50) end
if (open or id) and not redis.acl_check_cmd('HSET',f,'left','') then
    return redis.error_reply('NOPERM HSET required')
end
if open then
    if multi then
        -- Immediate pointers use publish time only for ordering.
        local mode=string.find(ARGV[1],'|',1,true)+1
        local upper=string.byte(ARGV[1],mode)==49 and now..'~' or '~'
        local ptr=call('ZRANGEBYLEX',j,'['..slot,'['..slot..upper,'LIMIT',0,1)[1]
        if ptr then
            key=string.sub(ptr,-36)
            if id then
                local pair=call('HMGET',f,key,'a'..id)
                row=string.sub(pair[1],44)
                history=pair[2] or ''
            else row=string.sub(call('HGET',f,key),44) end
            call('ZREM',j,ptr)
        end
    elseif shape=='z' then
        local v=call('ZPOPMIN',j)[1]
        if v then row=string.sub(v,10) end
    elseif shape=='Z' then
        local v=call('ZRANGEBYSCORE',j,'-inf',now,'LIMIT',0,1)[1]
        if v then row=string.sub(v,10); call('ZREM',j,v) end
    elseif shape=='i' or shape<=now then row=call('LPOP',j) end
end
if id then
    if not row then history=call('HGET',f,'a'..id) or '' end
    if #history==37*(tonumber(shape)-1) then
        forgetShared(f,previous,id,history)
        history=nil
    elseif not row then
        -- A delete must come first to acknowledge over maxmemory.
        call('HDEL',f,'')
        call('HSET',f,previous,'+'..slot,'a'..id,history..slot..ARGV[2])
    end
elseif ack then call('HDEL',f,previous,string.sub(ack,28,63)) end
if not row then return 0 end
local worker=ARGV[4]
if multi then
    local v=slot..now..key..worker
    if history then
        call('HSET',f,'left',a[4]-1,balance,multi-1,'t'..ARGV[3],v,
             previous,'+'..slot,'a'..id,history..slot..ARGV[2])
    else call('HSET',f,'left',a[4]-1,balance,multi-1,'t'..ARGV[3],v) end
    return now..string.sub(a[1],2)..row
end
call('HSET',f,'left',a[4]-1,'t'..ARGV[3],slot..now..row..worker..string.char(#worker))
return now..a[1]..row
`;

// A live compact receipt needs no budget setup or packet decoding.
export const directAck = String.raw`
if op=='e:ack' and #p.ids==1 then
    singleRoute=call('HGET',F,'p')
    if singleRoute and (not p.layout or call('HGET',G,'#gate')==p.layout)
        and now<tonumber(call('HGET',F,'end')) then
        local reply=call('HGET',F,'@'..p.lane..(string.byte(singleRoute)==83 and '|1|' or '|0|')..p.name)
        if reply then
            local token=p.ids[1]
            local field='t'..token
            local v=call('HGET',F,field)
            if not v then return 0 end
            if #reply==22 then call('HDEL',F,field,string.sub(v,28,63)); return 1 end
            local slot=string.sub(reply,1,1)
            if string.sub(v,1,2)=='+'..slot then return p.turn and 0 or 1 end
            if string.sub(v,1,1)~=slot then return 0 end
            local id=string.sub(v,15,50)
            local history=call('HGET',F,'a'..id) or ''
            if #history==37*(tonumber(call('HGET',F,'shape'))-1) then
                ${forgetShared}
                forgetShared(F,field,id,history)
            else call('HSET',F,field,'+'..slot,'a'..id,history..slot..token) end
            return 1
        end
    end
end
`;

// Grant at most the smallest shared balance. Subscriber balances are independent.
// The epoch ends before any relevant fixed window or delivery deadline can expire.
export const drainSingle = String.raw`
-- Joint grants must match joint receipts when rebuilding delivery state.
local function singleIds(value,joint)
    if not joint then return decode(value) end
    assert(string.byte(value)==33,'Invalid fanout format')
    return decode(string.sub(value,2))
end
local function grant(route,lane,scheduled,ttl,ids,shape,stale,oldest,joint,rows)
    local n=#ids
    local last=math.huge
    local args={}
    local cap=allowance(lane,100000000)
    if joint then cap=math.floor(cap/n) end
    if cap==0 then return false end
    local timeout=math.huge
    local names,values=policies(lane)
    for i=1,#names do
        local v=decode(values[i])
        if v.capacity then last=math.min(last,window(v)+v.seconds*1000) end
    end
    local prefix=lane..(scheduled and '|1|' or '|0|')
    for i,gid in ipairs(ids) do
        local q=rows and rows[i] or decode(call('HGET',C,'g:'..gid))
        if not q.name or q.paused or (q.hold and q.hold>now) then return false end
        local start=window(q)
        if q.start and start<q.start then return false end
        if q.start~=start then roll(q,start) end
        local left=available(q,100000000)
        if left==0 then return false end
        if q.capacity then last=math.min(last,start+q.seconds*1000) end
        stale=math.min(stale,now+q.ackTimeoutMs)
        local slot=string.char(64+i)
        local reply=string.format('%013d%09d',ttl or 0,q.ackTimeoutMs)
        if joint then
            if q.name~=joint[i] then return false end
            cap=math.min(cap,left)
            timeout=math.min(timeout,q.ackTimeoutMs)
        elseif n==1 then cap=math.min(cap,left)
        else
            args[#args+1]='~'..prefix..q.name; args[#args+1]=left
            args[#args+1]='c'..slot; args[#args+1]=left
            reply=slot..reply
        end
        if not joint then args[#args+1]='@'..prefix..q.name; args[#args+1]=reply end
    end
    if joint then
        args[1]='!'..prefix..table.concat(joint,'\n')
        args[2]=string.format('%013d%09d',ttl or 0,timeout)
        -- Bound work if a later edit needs one record per subscription.
        if n>3 then args[3]='bound'; args[4]=math.floor(12288/n) end
    end
    if ttl then
        stale=math.min(stale,now+ttl)
        if scheduled then stale=math.min(stale,now+math.ceil(ttl/2),(oldest or math.huge)+ttl) end
    end
    last=math.min(last,stale)
    if last<=now then return false end
    local floor=ttl and math.max(0,stale-ttl) or 0
    call('HSET',F,'p',route,'first',now,'end',last,'left',cap,'cap',cap,'ids',joint and '!'..encode(ids) or encode(ids),
        'stale',stale,'shape',shape,'floor',string.format('%013d',floor),unpack(args))
    return true
end

local function settle(lane,ids,policies,scheduled,meta,joint)
    local multi=#ids>1 and not joint
    local spent=meta.cap-meta.left
    if spent>0 then
        local clock=now
        now=tonumber(meta.first)
        local units=joint and spent*#ids or spent
        assert(allowance(lane,units)==units,'Inconsistent single-event allowance')
        for i,q in ipairs(policies) do
            local s=string.char(64+i)
            local used=multi and (meta['c'..s]-meta['~'..lane..(scheduled and '|1|' or '|0|')..q.name]) or spent
            if used>0 and q.capacity then
                local start=window(q)
                if q.start~=start then roll(q,start) end
                q.used=plus(q.used,used)
                call('HSET',C,'g:'..ids[i],encode(q))
            end
        end
        charge(lane,units)
        now=clock
    end
end

-- Only the counters change at a rate boundary. Avoid copying ready bodies
-- while the earliest TTL and ACK deadline are still in the future.
local function checkpoint(route)
    local first,stale,cap,left,shape,groups=unpack(call('HMGET',F,'first','stale','cap','left','shape','ids'))
    if now<tonumber(first) or now>=tonumber(stale) then return false end
    local lane,_,scheduled,ttl,joint=unpack(decode(string.sub(route,2)))
    local ids=singleIds(groups,joint)
    local fields=joint and (#ids>3 and 2 or 1) or (#ids==1 and 1 or 3*#ids)
    if op~='e:renew' and call('HLEN',F)<=10+fields then return false end
    local meta={first=first,cap=cap,left=left}
    local policies,reset={}, {'cap',left}
    for i,gid in ipairs(ids) do
        local q=decode(call('HGET',C,'g:'..gid))
        policies[i]=q
        if not joint and #ids>1 then
            local k,b='c'..string.char(64+i),'~'..lane..(scheduled and '|1|' or '|0|')..q.name
            meta[k],meta[b]=unpack(call('HMGET',F,k,b))
            reset[#reset+1]=k; reset[#reset+1]=meta[b]
        end
    end
    local ok=redis.acl_check_cmd
    if not (ok('HSET',F,'x','') and ok('HSET',C,'x','') and ok('HSET',G,'x','') and ok('HMGET',G,'x')) then
        return false
    end
    settle(lane,ids,policies,scheduled,meta,joint)
    -- Keep the counters reconciled even if the next allocation is denied.
    call('HSET',F,unpack(reset))
    -- An observation must not dismantle an exhausted route before rollover.
    if joint and op=='g:info' then return true end
    return grant(route,lane,scheduled,ttl,ids,shape,tonumber(stale),nil,joint,policies)
end

local function syncSingle()
    local route=singleRoute
    if route==nil then route=call('HGET',F,'p') end
    if not route then return end
    local last=tonumber(call('HGET',F,'end'))
    if op=='e:prime' then return route==p.route and 1 or 0 end
    if op=='e:sweep' and now<last then return 0 end
    -- Discovery must not expand a compact queue or spend any credit.
    if op=='e:ready' and now<last then
        local lane,_,scheduled,_,joint=unpack(decode(string.sub(route,2)))
        if p.scheduled~=nil and p.scheduled~=scheduled then return {} end
        local index
        for i,id in ipairs(p.lanes) do if id==lane then index=i; break end end
        if not index then return {} end
        local key=lane..(scheduled and '|1|' or '|0|')..p.name
        local slot
        if joint then
            local found
            for _,name in ipairs(joint) do if name==p.name then found=true; break end end
            if not found then return {} end
        else
            local entry=call('HGET',F,'@'..key)
            if not entry then return {} end
            if #entry==23 then slot=string.sub(entry,1,1) end
        end
        if slot then
            local upper=scheduled and now..'~' or '~'
            if not call('ZRANGEBYLEX',J,'['..slot,'['..slot..upper,'LIMIT',0,1)[1] then return {} end
        else
            local shape=call('HGET',F,'shape')
            if shape=='z' or shape=='Z' then
                if not call('ZRANGEBYSCORE',J,'-inf',now,'LIMIT',0,1)[1] then return {} end
            elseif (shape~='i' and tonumber(shape)>now) or not call('LRANGE',J,0,0)[1] then return {} end
        end
        -- Compact leases defer charges until rollover. Inspect outstanding spend in place.
        if p.eligibleOnly then
            local gid=call('HGET',C,'n:'..lane..':'..p.name)
            if not gid then return {} end
            local cap,left,first=unpack(call('HMGET',F,'cap','left','first'))
            if now<tonumber(first) then return {} end
            local total=cap-left
            local spent=slot and (call('HGET',F,'c'..slot)-call('HGET',F,'~'..key)) or total
            if not eligible(decode(call('HGET',C,'g:'..gid)),spent) then return {} end
            if joint then total=total*#joint end
            local _,rows=policies(lane,true)
            for _,value in ipairs(rows or {}) do
                if not value or not eligible(decode(value),total) then return {} end
            end
        end
        return {scheduled and -index or index}
    end
    -- A depleted joint grant may leave credit for one independent reader.
    -- Keep the compact queue only when the shared quota rules that out.
    if not p.layout and not p.previous and (op=='e:claim' or (op=='e:fanout' and p.force))
        and now<last and call('HGET',F,'left')=='0' and now>=tonumber(call('HGET',F,'first')) then
        local lane,kind,scheduled,ttl,joint=unpack(decode(string.sub(route,2)))
        if joint and lane==p.lane then
            local spent=tonumber(call('HGET',F,'cap'))*#joint
            if allowance(lane,spent+1)==spent then
                if op=='e:fanout' then return -4 end
                if call('HEXISTS',C,'n:'..lane..':'..p.name)==1 then return {} end
            end
        end
    end
    if op=='e:fanout' then
        if call('HEXISTS',F,p.who)==0 then return p.previous and -2 or -4 end
        if p.previous then
            if call('HEXISTS',F,'t'..p.previous)==0 then return -2 end
        elseif not p.force then
            return now<last and now>=tonumber(call('HGET',F,'first')) and 0 or -4
        end
    end
    if op=='e:renew' and now<last and now>=tonumber(call('HGET',F,'first'))
        and call('HGET',F,'left')~='0' then return 1 end
    if (op=='e:renew' or op=='g:info' or op=='e:sweep') and checkpoint(route) then
        if op=='g:info' then return end
        return op=='e:renew' and 1 or 0
    end
    if op=='e:claim' and p.cold and now<last and p.limit==1
        and call('HEXISTS',F,'@'..p.lane..(p.scheduled and '|1|' or '|0|')..p.name)==1 then
        -- A turn may switch routes only before it settles the previous receipt.
        if p.cold=='probe' or (p.cold=='turn' and p.previous) then return -1 end
        if p.cold==true and not p.previous then return {} end
    end
    local raw=call('HGETALL',F)
    local meta={}
    for i=1,#raw,2 do meta[raw[i]]=raw[i+1] end
    local lane,kind,scheduled,ttl,joint=unpack(decode(string.sub(route,2)))
    local ids=singleIds(meta.ids,joint)
    local shape=meta.shape
    local multi=#ids>1 and not joint
    local sorted=multi or shape=='z' or shape=='Z'
    local ready=sorted and call('ZRANGE',J,0,-1) or call('LRANGE',J,0,-1)
    local policies={}
    for i,gid in ipairs(ids) do policies[i]=decode(call('HGET',C,'g:'..gid)) end
    local stale=math.huge
    local pending={}
    for i=1,#raw,2 do
        local field,v=raw[i],raw[i+1]
        if #field==(joint and 1+36*#ids or 37) and string.sub(field,1,1)=='t' and string.sub(v,1,1)~='+' then
            local index=string.byte(v)-64
            local claimed=tonumber(string.sub(v,2,14))
            local deadline=claimed+policies[index].ackTimeoutMs
            if joint then
                for k=2,#ids do deadline=math.min(deadline,claimed+policies[k].ackTimeoutMs) end
            end
            stale=math.min(stale,deadline)
            local row,worker
            if multi then
                row=string.sub(meta[string.sub(v,15,50)],44)
                if #v>50 then worker=string.sub(v,51) end
            else
                local n=string.byte(v,-1)
                if n>0 then worker=string.sub(v,-1-n,-2) end
                row=string.sub(v,15,-2-n)
            end
            pending[#pending+1]={index,row,string.sub(field,2),deadline,worker,claimed}
        end
    end
    local count=#pending+#ready
    if op=='e:stats' then
        local refs=count
        if multi then
            refs=0
            for i=1,#raw,2 do if #raw[i]==36 and string.byte(raw[i])~=64 and string.byte(raw[i])~=126 then refs=refs+1 end end
        end
        local width=joint and #ids or 1
        return encode({ready=width*#ready,dead=0,bodies=refs,history=0,timers=width*(#pending+(ttl and #ready or 0)),
            legacyBodies=call('HLEN',LB),legacyHistory=call('ZCARD',LR)})
    end
    for i,v in ipairs(ready) do
        local index,row=1,v
        if multi then
            index=string.byte(v)-64
            row=string.sub(meta[string.sub(v,-36)],44)
        elseif sorted then row=string.sub(v,10) end
        ready[i]={index,row}
        if ttl then stale=math.min(stale,tonumber(string.sub(row,1,13))+ttl) end
    end
    -- Perform preflight before charging a single counter. Scripts cannot roll back.
    call('HLEN',S); call('HLEN',B); call('ZCARD',R); call('ZCARD',T)
    local ok=redis.acl_check_cmd
    if not (ok('HSET',F,'x','') and ok('HMGET',G,'x') and ok('HSET',S,'x','') and ok('HSET',G,'x','')
        and ok('HSET',C,'x','') and ok('HSET',B,'x','') and ok('DEL',F,J)
        and ok('ZADD',R,0,'x') and ok('ZADD',T,0,'x')) then
        return redis.error_reply('NOPERM queue migration permissions required')
    end
    settle(lane,ids,policies,scheduled,meta,joint)
    if (op=='e:renew' or op=='e:sweep' or op=='g:info') and now>=tonumber(meta.first)
        and (count>0 or op=='e:renew') and grant(route,lane,scheduled,ttl,ids,shape,stale,nil,joint,policies) then
        if op~='g:info' then return op=='e:renew' and 1 or 0 end
        return
    end

    -- Rebuild ordinary delivery records in the same slot before an edit, credit
    -- transfer or incompatible operation. Preserve ACK history until the final ACK.
    if count>0 then call('HSET',S,'seq',1) end
    local restored={}
    local function restore(item,ordinal,slot)
        local index,row,token,deadline,worker,claimed=unpack(item,1,6)
        if slot then
            index=slot
            if token then
                token=string.sub(token,36*slot-35,36*slot)
                deadline=claimed+policies[slot].ackTimeoutMs
            end
        end
        local gid=ids[index]
        local id=string.sub(row,14,49)
        local due=tonumber(string.sub(row,1,13))
        local expiry=ttl and due+ttl or false
        local key=gid..':'..id
        local e={kind=kind,at=scheduled and due or false,ex=expiry,body=id,refs=1,grace=0,
                 pos=false,enc=string.byte(row,50)==49}
        local d=(multi or joint) and {} or e
        d.id=id; d.gid=gid
        if token then
            d.joint=slot; d.state='i'; d.attempt=1; d.receipt=token; d.due=deadline; d.worker=worker
            call('HSET',S,'t:'..token,key)
        else
            d.state='r'; d.attempt=0
            -- Clock rollback must not turn an immediate pointer into delayed work.
            local visible=scheduled and due or math.min(due,now)
            d.key=gid..(scheduled and '|1|' or '|0|')..string.format('%016.0f',visible)..':'..
                '0000000000000001'..string.format('%04d',ordinal)..':'..id
            call('ZADD',R,0,d.key)
        end
        if multi or joint then call('HSET',S,'d:'..key,encode(d)) end
        if not restored[id] then
            local sig=string.sub(meta[id],1,43)
            if joint then
                restored[id]=true; e.refs=#ids; e.joint=#ids
            elseif multi then
                restored[id]=true
                local history=meta['a'..id] or ''
                e.refs=#ids-#history/37
                for i=1,#history,37 do
                    local receipt=string.sub(history,i+1,i+36)
                    sig=sig..receipt
                    call('HSET',S,'t:'..receipt,'+'..ids[string.byte(history,i)-64]..':'..id)
                end
            end
            call('HSET',S,'s:'..id,sig,'e:'..id,encode(e))
            call('HSET',B,id,string.sub(row,52+#kind))
        end
        if deadline or expiry then call('ZADD',T,deadline or expiry,key) end
    end
    local offset=0
    for i,item in ipairs(ready) do
        if i>1 and item[1]~=ready[i-1][1] then offset=i-1 end
        if joint then for slot=1,#ids do restore(item,i,slot) end
        else restore(item,i-offset) end
    end
    for _,item in ipairs(pending) do
        if joint then for slot=1,#ids do restore(item,nil,slot) end
        else restore(item) end
    end
    call('DEL',F,J)
end
`;

export const primeSingle = String.raw`
if op=='e:renew' then return 0 end
if op=='e:prime' then
    if call('HLEN',S)>0 or call('HLEN',B)>0 or call('ZCARD',H)>0 then return 0 end
    local lane,kind,scheduled,ttl,joint=unpack(decode(string.sub(p.route,2)))
    if not canPublish(lane) then return 0 end
    local route,remember=routing(lane)
    local ids=recipients(route,kind,lane)
    if #ids==0 or #ids>${MAX_FANOUT} then return 0 end
    local rows
    if joint then
        if #joint~=#ids then return 0 end
        -- Reorder only the grant. Preserve the routing snapshot for other publishers.
        local positions,ordered={},{}
        rows={}
        for i,name in ipairs(joint) do positions[name]=i end
        for _,gid in ipairs(ids) do
            local q=config('g:'..gid)
            local i=positions[q.name]
            if not i or ordered[i] then return 0 end
            ordered[i]=gid; rows[i]=q
        end
        ids=ordered
    end
    local shape=not joint and #ids>1 and tostring(#ids) or (scheduled and tostring(p.at) or 'i')
    local size
    if #ids>1 and not joint then
        size=redis.pcall('ZCARD',J)
        if type(size)=='table' then return size end
    else
        local head=redis.pcall('LRANGE',J,0,0)
        if head.err then return head end
        size=#head
    end
    if size~=0 then return redis.error_reply('ERR orphaned compact ready index') end
    if not grant(p.route,lane,scheduled,ttl,ids,shape,math.huge,p.at,joint,rows) then return 0 end
    rememberRoute(lane,remember or route.update)
    call('HSET',F,'seq',100000000)
    return 1
end
`;
