import { MAX_FANOUT } from './fanout.js';

// Two 32-bit words track completed positions. Only failures need separate delivery records.
export const sparseLua = String.raw`
-- The packed schedule is already sorted by due time. Keep it intact across leases.
local function pos(f,i)
    if f.schedule then return 1+bit.band(string.byte(f.schedule,3*i),63) end
    return f.map and f.map[i] or i
end
local function dueAt(f,i)
    if f.schedule then
        local a,b,c=string.byte(f.schedule,3*i-2,3*i)
        return f.at+1024*a+4*b+bit.rshift(c,6)
    end
    return f.times and f.times[pos(f,i)] or f.due
end
local function lastDue(f,lo,hi)
    if hi==lo or (f.latest and f.latest<=now) or dueAt(f,hi)<=now then return hi end
    while hi>lo+1 do
        local mid=math.floor((lo+hi)/2)
        if dueAt(f,mid)<=now then lo=mid else hi=mid end
    end
    return lo
end
local function expiry(f,i) return f.ttl and dueAt(f,i)+f.ttl or f.ex end
local function marked(v,i)
    local bits=i<=32 and (v.lo or 0) or v.hi
    return bits and bit.band(bits,bit.lshift(1,(i-1)%32))~=0
end
local function mark(v,i)
    local k=i<=32 and 'lo' or 'hi'
    v[k]=bit.bor(v[k] or 0,bit.lshift(1,(i-1)%32))
end
local function rangeMask(first,last)
    return bit.band(bit.lshift(-1,first-1),bit.rshift(-1,32-last))
end
local function overlaps(v,first,last)
    return (v.lo and first<=32 and bit.band(v.lo,rangeMask(first,math.min(last,32)))~=0)
        or (v.hi and last>32 and bit.band(v.hi,rangeMask(math.max(first-32,1),last-32))~=0)
end
local function special(v,i) return v.special and v.special[tostring(i)] end
local function replace(v,i,value)
    v.special=v.special or {}
    v.special[tostring(i)]=value
end
local function promote(f)
    if f.sparse then return end
    f.sparse=true
    f.left=f.n
    for gid,v in pairs(f.groups) do
        local a={last=f.n,parts={},nt=0}
        if v=='r' then
            a.last=0; a.key=f.fair and eventState.currentEntry(f,gid) or packetReady(f,gid); a.nt=f.ex and f.n or 0
        elseif type(v)=='string' then
            a.lo=-1; a.hi=-1
            a.parts[1]={first=1,n=f.n,root=string.sub(v,2)}
        else
            v.first=1; v.n=f.n; a.parts[1]=v; a.nt=f.n
        end
        f.groups[gid]=a
    end
end
-- When another group falls behind, keep only the previous receipt and its
-- inclusive range. Each record uses 34 root bytes and two printable positions.
local function addPart(f,v,a)
    local parts=v.parts
    local n=#parts
    local prev=parts[n]
    if prev and not prev.due and not v.special and f.grace==0 then
        v.closed=(v.closed or '')..prev.root..string.char(47+prev.first,46+prev.first+prev.n)
        parts[n]=a
    else parts[n+1]=a end
end
local function replayRange(f,v,root,n,offset,offsets)
    local closed=v.closed
    local at=string.find(closed,root,1,true)
    if not at or at%36~=1 then return 0 end
    local first,last=string.byte(closed,at+34,at+35)
    local done=0
    for j=1,n do
        local i=first+(offsets and offsets[j] or offset+j-1)
        if i<=last and not marked(f,i-47) then done=done+1 end
    end
    return done
end
-- Keep the original timer. Add the other deadlines only on a committed split.
local function splitClock(f,batch)
    local owner,due=f.clock,f.clockDue or f.ex
    f.clock=nil; f.clockDue=nil
    if not due then return end
    local timers=batch and batch.timers or {}
    for gid in pairs(f.groups) do
        if gid~=owner then
            local i=#timers
            timers[i+1]=due; timers[i+2]=row(gid,f.body)
        end
    end
    if batch then batch.t=batch.t+1-f.refs
    else
        call('ZADD',T,unpack(timers))
        countExtra('timers',1-f.refs)
    end
end
local function sync(f,gid,v,old,batch)
    if f.clock then splitClock(f,batch) end
    if old~=v.last then
        local key=v.last<f.n and (f.fair and eventState.frameEntry(f,gid,v.last,v.key)
            or prefix(gid,f.at)..ts(dueAt(f,v.last+1))..':'..f.seq..':'..f.body) or nil
        if key~=v.key then
            if v.key then
                if batch then batch.ready[#batch.ready+1]=v.key
                else call('ZREM',R,v.key) end
            end
            v.key=key
            if key then
                if batch then
                    local next=batch.next or {}
                    next[#next+1]=0; next[#next+1]=key
                    batch.next=next
                else call('ZADD',R,0,key) end
            end
        end
        local delta=old-v.last+(old<f.n and 1 or 0)-(key and 1 or 0)
        if batch then batch.r=batch.r+delta else countExtra('ready',delta) end
    end
    local nt,deadline=0,nil
    if f.ex and v.last<f.n then nt=f.n-v.last; deadline=expiry(f,v.last+1) end
    if f.singles then
        nt=nt+#f.singles/48
        local first=tonumber(string.sub(f.singles,36,48))
        if not deadline or first<deadline then deadline=first end
    end
    for _,a in ipairs(v.parts) do
        if a.due then
            -- An untouched range contributes one timer per member.
            local last=a.first+a.n-1
            local active=not v.special and not overlaps(v,a.first,last)
            if active then nt=nt+a.n
            else
                for i=a.first,last do
                    if not marked(v,i) and not special(v,i) then active=true; nt=nt+1 end
                end
            end
            if active then deadline=math.min(deadline or a.due,a.due)
            else a.due=nil; a.worker=nil end
        end
    end
    local delta=nt-v.nt+(v.nt>0 and 1 or 0)-(nt>0 and 1 or 0)
    if batch then
        batch.t=batch.t+delta
        if deadline then
            local timers=batch.timers
            timers[#timers+1]=deadline; timers[#timers+1]=row(gid,f.body)
        elseif v.nt>0 then batch.remove[#batch.remove+1]=row(gid,f.body) end
    else
        if deadline then call('ZADD',T,deadline,row(gid,f.body))
        elseif v.nt>0 then call('ZREM',T,row(gid,f.body)) end
        countExtra('timers',delta)
    end
    v.nt=nt
end
local function retire(f,i,original,receipt)
    if marked(f,i) then return end
    for _,v in pairs(f.groups) do if not marked(v,i) then return end end
    mark(f,i)
    f.left=f.left-1
    local j=pos(f,i)
    local field=packetField(f,j)
    local id=original or ((f.grace>0 or f.separate) and packetId(f,j))
    -- Compact dead letters share a pointer until the last group discards them.
    if f.expired then
        if f.grace==0 and not f.timeout then call('HDEL',S,'e:'..id,field); return end
        call('HDEL',S,'e:'..id)
    end
    local sig=f.grace>0 and packetDigest(f.ref,field,j,f)
    if receipt then
        call('HSET',S,field,sig..receipt,'t:'..receipt,'+'..row(next(f.groups),id))
        call('ZADD',H,now+f.grace,id)
        if f.separate then call('HDEL',B,id) end
        return
    end
    for gid,v in pairs(f.groups) do
        local token=special(v,i)
        if sig and not token then
            for _,a in ipairs(v.parts) do
                if a.first<=i and i<a.first+a.n then token=ticket(a.root,i-a.first+1); break end
            end
        end
        if token and token~='-' then
            if sig then
                sig=sig..token
                call('HSET',S,'t:'..token,'+'..row(gid,id))
            else call('HDEL',S,'t:'..token) end
        end
    end
    if sig then
        call('HSET',S,field,sig)
        call('ZADD',H,now+f.grace,id)
    else call('HDEL',S,field) end
    -- Individual history already owns the receipts for fully retired ranges.
    f.released=true
    if f.separate then call('HDEL',B,id) end
end
-- Drop a root only when all subscribers have finished its entire range.
local function trimClosed(v,roots,pending)
    local data=v.closed
    local keep=pending and {}
    for i=1,#data,36 do
        local first,last=string.byte(data,i+34,i+35)
        if pending and overlaps(pending,first-47,last-47) then
            keep[#keep+1]=string.sub(data,i,i+35)
        else roots[#roots+1]='r:'..string.sub(data,i,i+33) end
    end
    if keep then v.closed=#keep>0 and table.concat(keep) or nil end
end
local function pruneParts(f)
    local pending={lo=bit.bnot(f.lo or 0),hi=bit.bnot(f.hi or 0)}
    local roots={}
    for _,v in pairs(f.groups) do
        if v.closed then trimClosed(v,roots,pending) end
        local parts,keep=v.parts,0
        for i,a in ipairs(parts) do
            if overlaps(pending,a.first,a.first+a.n-1) then
                keep=keep+1
                if keep~=i then parts[keep]=a end
            else roots[#roots+1]='r:'..a.root end
        end
        for i=#parts,keep+1,-1 do parts[i]=nil end
    end
    flushArgs('HDEL',S,roots)
end
local function storeSparse(f)
    local key='P:'..f.body
    if f.left>0 then
        if f.released then f.released=nil; pruneParts(f) end
        if not edits then save(key,f); return end
        if not edits[key] then
            if editCount==16 then flushSparse(); edits={} end
            editCount=editCount+1
        end
        edits[key]=f
        return
    end
    -- A later flush must never recreate a retired packet or touch its reused IDs.
    if edits and edits[key] then edits[key]=nil; editCount=editCount-1 end
    local fields={key,parentPrefix..f.ref}
    for _,v in pairs(f.groups) do
        if v.closed then trimClosed(v,fields) end
        for _,a in ipairs(v.parts) do fields[#fields+1]='r:'..a.root end
    end
    flushArgs('HDEL',S,fields)
    if not f.separate then call('HDEL',B,f.body) end
    freed=true
end
local function finishSparse(k,d,e,receipt)
    local f=e.frame or get('P:'..e.parent)
    local v=f.groups[d.gid]
    if not e.frame then
        e.refs=e.refs-1
        if e.refs==0 then call('HDEL',S,'d:'..k,'e:'..d.id)
        else call('HDEL',S,'d:'..k); save('e:'..d.id,e) end
        call('ZREM',T,k)
        replace(v,e.slot,receipt or '-')
    end
    mark(v,e.slot)
    retire(f,e.slot,d.id)
    if receipt and not marked(f,e.slot) then call('HSET',S,'t:'..receipt,'+'..k) end
    storeSparse(f)
end
local function expanded(f,i,j,id,refs)
    return {parent=f.body,slot=i,lane=not f.fair and f.lane or nil,kind=eventState.memberKind(f,j),at=f.at and dueAt(f,i),
        ex=expiry(f,i),grace=f.grace,body=f.separate and id or f.body,pos=not f.separate and (j-1),
        enc=f.enc,refs=refs,bytes=not f.separate and f.bytes or nil}
end
local function exception(f,gid,v,i,a,g,reason,at)
    local j=pos(f,i)
    local id=packetId(f,j)
    local k=row(gid,id)
    local e=get('e:'..id) or expanded(f,i,j,id,0)
    e.refs=e.refs+1
    save('e:'..id,e)
    replace(v,i,'!')
    local d={gid=gid,id=id,attempt=0}
    if a then
        d.attempt=1; d.worker=a.worker
        fail(k,d,e,g,reason,at)
    else bury(k,d,e,reason,at) end
end
-- Keep one pointer per original until an individual redrive needs its own record.
local function deadFrame(f,groups)
    f.expired=true
    local fields,dead={},{}
    local fixed=f.timeout and ts(f.timeout.due) or (not f.ttl and ts(f.ex))
    for i=1,f.n do
        if not marked(f,i) then
            local id=packetId(f,pos(f,i))
            fields[#fields+1]='e:'..id
            fields[#fields+1]=f.body..string.char(i)
            local tail='|'..(fixed or ts(expiry(f,i)))..':'..id
            for _,gid in ipairs(groups) do
                dead[#dead+1]=0; dead[#dead+1]=gid..tail
            end
        end
    end
    fields[#fields+1]='P:'..f.body
    fields[#fields+1]=packetBytes(f)
    call('HSET',S,unpack(fields))
    flushArgs('ZADD',D,dead)
end
local function canRetry(f,gid,due)
    local g=config('g:'..gid)
    return g.maxRetries>0 and (not f.ex or math.max(now,due+math.min(g.retryMaxMs,g.retryDelayMs))<expiry(f,f.n))
end
local function timedOutFrame(f)
    local due=f.clockDue
    if due>now or f.sparse or not f.bin or f.separate then return end
    local groups,roots={},{}
    for gid,a in pairs(f.groups) do
        if canRetry(f,gid,due) then return end
        groups[#groups+1]=gid
        roots[#roots+1]='r:'..a.root
    end
    local timer=row(f.clock,f.body)
    f.timeout={due=due,worker=f.groups[f.clock].worker}
    f.clock=nil; f.clockDue=nil
    f.sparse=true; f.left=f.n
    for _,gid in ipairs(groups) do f.groups[gid]={last=f.n,nt=0,parts={}} end
    deadFrame(f,groups)
    call('HDEL',S,unpack(roots))
    call('ZREM',T,timer)
    countExtra('timers',1-f.n*#groups)
    return f.n*#groups
end
-- The last unfinished subscriber can use the same form if one lease holds all its events.
local function timedOutRest(f,gid,v)
    if not f.bin or f.separate or f.clock or v.last<f.n or v.special then return end
    for other,w in pairs(f.groups) do
        if other~=gid and overlaps({lo=bit.bnot(w.lo or 0),hi=bit.bnot(w.hi or 0)},1,f.n) then return end
    end
    local timeout
    local roots={}
    for _,a in ipairs(v.parts) do
        if a.due then
            if timeout and (a.due~=timeout.due or a.worker~=timeout.worker) then return end
            timeout={due=a.due,worker=a.worker}
        end
        roots[#roots+1]='r:'..a.root
    end
    if not timeout or timeout.due>now or canRetry(f,gid,timeout.due) then return end
    if v.closed then trimClosed(v,roots); v.closed=nil end
    f.timeout=timeout
    v.parts={}
    sync(f,gid,v,v.last)
    deadFrame(f,{gid})
    flushArgs('HDEL',S,roots)
    return f.left
end
-- A wholly expired, untouched packet can enter all required DLQs in one pass.
local function expireIntact(f)
    if f.sparse or not f.ex or f.ex>now or ((f.schedule or f.times) and expiry(f,f.n)>now) or f.refs>64 then return end
    local ready,timers,required={},{},{}
    local owner=f.clock
    for gid,v in pairs(f.groups) do
        if v~='r' then return end
        if config('g:'..gid).required then
            if f.separate or (#required+1)*f.n>64*${MAX_FANOUT} then return end
            required[#required+1]=gid
        end
        ready[#ready+1]=packetReady(f,gid)
        if f.fair and f.at then ready[#ready+1]=eventState.queued(f,gid) end
        if not owner or owner==gid then timers[#timers+1]=row(gid,f.body) end
    end
    if #required==0 then
        if f.grace~=0 then return end
        dropPacket(f.body,f)
        if f.separate then call('HDEL',B,bodyKeys(f)) else call('HDEL',B,f.body) end
        freed=true
    else
        f.clock=nil
        promote(f)
        for _,v in pairs(f.groups) do
            v.key=nil; v.last=f.n; v.nt=0
            v.lo=-1; v.hi=-1
        end
        for _,gid in ipairs(required) do
            local v=f.groups[gid]
            v.lo=nil; v.hi=nil
        end
        deadFrame(f,required)
    end
    call('ZREM',R,unpack(ready))
    call('ZREM',T,unpack(timers))
    local width=f.refs
    countExtra('ready',(1-f.n)*width)
    countExtra('timers',#timers-f.n*width)
    return #required*f.n
end
-- A read-only page can share decoded parents. Discards use the mutable edit cache.
local deadFrames,deadCount={},0
local function expiredMember(pointer,gid,id)
    local key='P:'..string.sub(pointer,1,-2)
    local i=string.byte(pointer,-1)
    local f=deadFrames[key] or get(key)
    if not f or not f.expired or i<1 or i>f.n then return end
    if op=='e:dead' and not deadFrames[key] and deadCount<16 then
        deadFrames[key]=f
        deadCount=deadCount+1
    end
    local v=f.groups[gid]
    if not v or marked(v,i) then return end
    local j=pos(f,i)
    if packetId(f,j)~=id then return end
    return f,v,i,j
end
-- One subscription per call. The other subscribers' completion masks stay fixed.
local previous,lo,hi
local function discardExpired(pointer,gid,id,drop,release)
    local f,v,i,j=expiredMember(pointer,gid,id)
    if not f then return false end
    drop[#drop+1]=gid..'|'..ts(f.timeout and f.timeout.due or expiry(f,i))..':'..id
    mark(v,i)
    if f.grace>0 then retire(f,i,id)
    else
        if previous~=f then
            previous,lo,hi=f,-1,-1
            for _,other in pairs(f.groups) do
                if other~=v then
                    lo=bit.band(lo,other.lo or 0)
                    hi=bit.band(hi,other.hi or 0)
                    if lo==0 and hi==0 then break end
                end
            end
        end
        if bit.band(i<=32 and lo or hi,bit.lshift(1,(i-1)%32))~=0 then
            mark(f,i)
            f.left=f.left-1
            release[#release+1]='e:'..id
            release[#release+1]=packetField(f,j)
        end
    end
    storeSparse(f)
    return true
end
local function expiredDelivery(pointer,gid,id)
    local f,v,i,j=expiredMember(pointer,gid,id)
    if not f then return end
    local timeout,ex=f.timeout,expiry(f,i)
    local failed=timeout and timeout.due or ex
    local suffix='|'..ts(failed)..':'..id
    local d={gid=gid,state='x',id=id,failed=failed,bytes=f.bytes,key=gid..suffix}
    if op=='e:redrive' then
        if not timeout or (ex and ex<=now) then return end
        -- Only this original leaves the shared DLQ. Preserve each remaining sibling.
        local fields,refs={},1
        for other,part in pairs(f.groups) do
            if other~=gid and not marked(part,i) then
                refs=refs+1
                fields[#fields+1]='d:'..row(other,id)
                fields[#fields+1]=encode({gid=other,id=id,state='x',key=other..suffix,bytes=f.bytes,
                    attempt=1,reason='ack_timeout',failed=failed,worker=timeout.worker})
            end
        end
        local e=expanded(f,i,j,id,refs)
        fields[#fields+1]='e:'..id; fields[#fields+1]=encode(e)
        call('HSET',S,unpack(fields))
        return d,e
    end
    return d,{body=f.body,frame=f,parent=f.body,slot=i,enc=f.enc,ex=ex}
end
local function expirePacket(f,gid,whole)
    local moved=whole and f.clockDue and timedOutFrame(f)
    if moved then return true,moved end
    moved=op~='e:discard' and op~='e:redrive' and expireIntact(f)
    if moved then return true,moved end
    promote(f)
    local v=f.groups[gid]
    moved=whole and timedOutRest(f,gid,v)
    if moved then return true,moved end
    local g=config('g:'..gid)
    local old=v.last
    while v.last<f.n and f.ex and expiry(f,v.last+1)<=now do
        v.last=v.last+1
        local i=v.last
        if g.required then exception(f,gid,v,i,nil,g,'expired',expiry(f,i))
        else mark(v,i); replace(v,i,'-'); retire(f,i) end
    end
    for _,a in ipairs(v.parts) do
        if a.due and a.due<=now then
            for i=a.first,a.first+a.n-1 do
                if not marked(v,i) and not special(v,i) then exception(f,gid,v,i,a,g,'ack_timeout',a.due) end
            end
        end
    end
    sync(f,gid,v,old)
    storeSparse(f)
end
local function claimSparse(f,gid,g,root,out,budget)
    promote(f)
    local v=f.groups[gid]
    if f.ex and v.last<f.n and expiry(f,v.last+1)<=now then expirePacket(f,gid) end
    local old=v.last
    v.last=lastDue(f,old,math.min(old+budget,f.n))
    local n=v.last-old
    if n==0 then return 0 end
    local a={first=old+1,n=n,due=now+g.ackTimeoutMs,root=root,worker=p.worker}
    if not emitPacket(f,root,a.due,out,a.first,n) then return false end
    -- One printable position byte, 34 receipt bytes and a 13-digit deadline.
    if op=='e:claim' and p.limit==1 and n==1 and not f.patch and f.grace>0 and not v.special
        and #v.parts==0 and not v.closed and next(f.groups)==gid and not next(f.groups,gid)
        and a.due>=1000000000000 and a.due<10000000000000
        and (not f.singles or a.due>=tonumber(string.sub(f.singles,-13))) then
        f.singles=(f.singles or '')..string.char(47+a.first)..root..a.due
        f.owner=p.worker
    else
        if f.singles then expandSingles(f) end
        addPart(f,v,a)
    end
    sync(f,gid,v,old)
    call('HSET',S,'r:'..root,f.body,'P:'..f.body,packetBytes(f))
    return n
end
-- A fresh contiguous ACK can mark the entire lease in two words. Retire only
-- positions completed by every group. Reused IDs outside this lease stay intact.
local function planRange(f,v,a)
    local first,last=a.first,a.first+a.n-1
    if not a.due or a.due<=now or overlaps(v,first,last) then return false end
    local lo=first<=32 and rangeMask(first,math.min(last,32)) or 0
    local hi=last>32 and rangeMask(math.max(1,first-32),last-32) or 0
    if f.grace>0 then
        -- A single subscriber owns every receipt in this range. Preflight the
        -- digest vector and preserve retire()'s individual replay records.
        local gid=next(f.groups)
        if not rawIds or not f.bin or f.separate or f.patch or f.expired or v.special
            or next(f.groups,gid) or not f.ref or string.byte(f.ref)~=35 then return false end
        local fields,history={},{}
        local deadline=now+f.grace
        for j=1,a.n do
            local slot=pos(f,first+j-1)
            local field,id=packetField(f,slot),packetId(f,slot)
            local token=ticket(a.root,j)
            fields[4*j-3]=field; fields[4*j-2]=packetDigest(f.ref,field,slot,f)..token
            fields[4*j-1]='t:'..token; fields[4*j]='+'..row(gid,id)
            history[2*j-1]=deadline; history[2*j]=id
        end
        return {f=f,v=v,a=a,lo=lo,hi=hi,release=true,fields=fields,history=history}
    end
    if f.patch then return not v.special and {f=f,v=v,a=a,lo=lo,hi=hi} end
    local doneLo,doneHi=lo,hi
    for _,other in pairs(f.groups) do
        if other.special then return false end
        if v~=other then
            doneLo=bit.band(doneLo,other.lo or 0)
            doneHi=bit.band(doneHi,other.hi or 0)
        end
    end
    local release=doneLo~=0 or doneHi~=0
    if release and (doneLo~=lo or doneHi~=hi) then return false end
    return {f=f,v=v,a=a,lo=lo,hi=hi,release=release}
end
local function markPlan(plan)
    local v=plan.v
    v.lo=bit.bor(v.lo or 0,plan.lo); v.hi=bit.bor(v.hi or 0,plan.hi)
end
local function ackRange(gid,plan,batch)
    local f,v,a,lo,hi=plan.f,plan.v,plan.a,plan.lo,plan.hi
    if plan.release then
        if plan.history then
            call('HSET',S,unpack(plan.fields))
            call('ZADD',H,unpack(plan.history))
        else
            local first=a.first
            local fields,bodies={},f.separate and {}
            for j=1,a.n do
                local i=pos(f,first+j-1)
                fields[j]=packetField(f,i)
                if bodies then bodies[j]=packetId(f,i) end
            end
            call('HDEL',S,unpack(fields))
            if bodies then call('HDEL',B,unpack(bodies)) end
        end
        f.lo=bit.bor(f.lo or 0,lo); f.hi=bit.bor(f.hi or 0,hi)
        f.left=f.left-a.n
        if f.left>0 then pruneParts(f) end
    end
    if not plan.more then markPlan(plan) end
    a.due=nil; a.worker=nil
    if batch and batch.defer and v.key and not plan.release then
        batch.defer[f]=plan
        return
    end
    sync(f,gid,v,v.last,batch)
    if plan.more then return end
    if batch and f.left>0 then
        local fields=batch.fields
        fields[#fields+1]='P:'..f.body; fields[#fields+1]=packetBytes(f)
    else storeSparse(f) end
end
local function settleSparse(f,gid,root,n,offset,turn,offsets)
    promote(f)
    local v=f.groups[gid]
    if not v then return 0 end
    if f.singles then
        local j=string.find(f.singles,root,1,true)
        if not j or j%48~=2 or offset~=0 or n~=1 then return 0 end
        local i=string.byte(f.singles,j-1)-47
        if #f.singles==48 then f.singles=nil; f.owner=nil
        else f.singles=string.sub(f.singles,1,j-2)..string.sub(f.singles,j+47) end
        mark(v,i)
        retire(f,i,nil,root..'00')
        call('HDEL',S,'r:'..root)
        sync(f,gid,v,v.last)
        storeSparse(f)
        return 1
    end
    for _,a in ipairs(v.parts) do
        if a.root==root then
            if a.due and a.due<=now then
                if f.patch then return settleSparse(get('P:'..f.body),gid,root,n,offset,turn,offsets) end
                expirePacket(f,gid)
            end
            if op=='e:ack' and not offsets and offset==0 and n==a.n and n>=2 then
                local plan=planRange(f,v,a)
                if plan then ackRange(gid,plan); return n end
            end
            local done,changed=0,false
            local policy=op=='e:fail' and config('g:'..gid)
            for j=1,n do
                local index=offsets and offsets[j] or offset+j-1
                local i=a.first+index
                if index<a.n and not special(v,i) then
                    if marked(v,i) then
                        if not turn and not policy then
                            if not marked(f,i) then done=done+1
                            elseif f.grace>0 and call('HEXISTS',S,'t:'..ticket(root,index+1))==1 then
                                local untilMs=call('ZSCORE',H,packetId(f,pos(f,i)))
                                if untilMs and tonumber(untilMs)>now then done=done+1 end
                            end
                        end
                    else
                        if policy then
                            local reason=p.reasons and p.reasons[ticket(root,index+1)] or p.reason
                            exception(f,gid,v,i,a,policy,reason,now)
                        else
                            mark(v,i)
                            if not f.patch then retire(f,i) end
                        end
                        done=done+1; changed=true
                    end
                end
            end
            if changed then sync(f,gid,v,v.last); storeSparse(f) end
            return done
        end
    end
    if v.closed and not turn and op=='e:ack' then return replayRange(f,v,root,n,offset,offsets) end
    return 0
end
`;
