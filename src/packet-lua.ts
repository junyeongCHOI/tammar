import { retirePacket } from './retention-lua.js';
import { persistPacket } from './persist-lua.js';
import { PAGE_FRAMES } from './events.js';
import { MAX_FANOUT } from './fanout.js';
import { only } from './only-lua.js';
import { forgetSingles } from './page-lua.js';
import { sparseLua } from './sparse-lua.js';

const packetWriter = String.raw`
local function newPacket(dest,seq,frame,ix,first,keys,batch)
    local n,ttl=frame[2],frame[3]
    if ttl==nil then ttl=p.ttl end
    local id='@'..frame[1]
    local due=p.at or now
    local f={n=n,lane=p.lane,bin=rawIds,kind=p.kind,body=id,at=p.at,fair=p.member,
        separate=p.separate,enc=not p.separate or p.enc,seq=seq,refs=#dest,groups=batch.groups,grace=p.grace}
    local scheduled=not p.immediateFrames or ix>p.immediateFrames
    -- A grouped write can include an immediate-only route alongside a schedule vector.
    if scheduled and p.mins and (p.at or p.immediateFrames) then
        due=p.mins[ix]
        if p.maxes[ix]~=due then
            f.schedule=string.sub(ARGV[#ARGV],3*first-2,3*(first+n-1))
            f.ttl=ttl; f.latest=p.maxes[ix]
        end
        f.at=due
    elseif scheduled and p.times and (not p.routes or p.at or p.immediateFrames) then
        local times,map={},{}
        local ordered=true
        for i=1,n do
            times[i]=p.times[first+i-1]
            map[i]=i
            if i>1 and times[i]<times[i-1] then ordered=false end
        end
        if not ordered then
            table.sort(map,function(a,b) return times[a]<times[b] or (times[a]==times[b] and a<b) end)
            f.map=map
        end
        due=times[map[1]]
        if due~=times[map[n]] then f.times=times; f.ttl=ttl; f.latest=times[map[n]] end
        f.at=due
    end
    f.due=due
    f.ex=ttl and due+ttl or false
    if f.ex and f.ex<=now then dueWork=true end
    -- Only the ready index may wait. Keep individual due times and expiry deadlines.
    local ready=due
    if p.coalesce then
        -- A late arrival cannot jump ahead of frames that are already waiting.
        ready=math.max(due,now)
        if f.latest and f.latest>ready then
            ready=math.min(f.latest,ready+p.coalesce)
            if f.ex then ready=math.min(ready,f.ex-1) end
        end
    end
    f.order=ts(ready)..':'..seq
    -- The live frame is the source of truth until every subscriber finishes.
    local fields=batch.fields
    local base=#fields
    -- One immutable vector per frame. Each UUID stores only its short owner.
    local ref=(digests and '#' or '@')..string.gsub(seq,'^0+','')
    f.ref=ref
    fields[base+1]=parentPrefix..ref
    fields[base+2]=digests and id..string.sub(digests,32*first-31,32*(first+n-1)) or id
    base=base+2
    if rawIds then
        local last=first+n-1
        for j=first,last-3,4 do
            fields[base+1]=keys[j];   fields[base+2]=ref
            fields[base+3]=keys[j+1]; fields[base+4]=ref
            fields[base+5]=keys[j+2]; fields[base+6]=ref
            fields[base+7]=keys[j+3]; fields[base+8]=ref
            base=base+8
        end
        for j=last-n%4+1,last do
            fields[base+1]=keys[j]; fields[base+2]=ref
            base=base+2
        end
    else
        for j=1,n do
            fields[base+2*j-1]=keys[first+j-1]
            fields[base+2*j]=ref..string.format('%02d',j-1)
        end
    end
    f.ids=frameIds(first,first+n-1)
    -- Keep wide fanout bounded even if the subscriber list is very large.
    if #dest<=${MAX_FANOUT} then
        local ready,timers=batch.ready,batch.timers
        if #dest>=2 and batch.initial and (A or p.coalesce) and not f.times then
            f.clock=dest[1]
            if f.ex then batch.timerExtra=batch.timerExtra+#dest-1 end
        end
        local offset=#ready
        for i,gid in ipairs(dest) do
            ready[offset+2*i-1]=0; ready[offset+2*i]=f.fair and eventState.queued(f,gid) or packetReady(f,gid)
            if f.ex and (i==1 or not f.clock) then
                local j=#timers
                timers[j+1]=f.ex; timers[j+2]=row(gid,id)
            end
        end
    else
        for _,gid in ipairs(dest) do
            call('ZADD',R,0,packetReady(f,gid))
            if f.ex then call('ZADD',T,f.ex,row(gid,id)) end
        end
    end
    if f.separate then
        local bodies={}
        f.bytes=0
        for i=first,first+n-1 do
            f.bytes=f.bytes+bodySize(body(i),f.enc)
            bodies[#bodies+1]=packetId(f,i-first+1)
            bodies[#bodies+1]=body(i)
        end
        call('HSET',B,unpack(bodies))
    else
        f.bytes=bodySize(body(ix),true)
        batch.bodies[#batch.bodies+1]=id
        batch.bodies[#batch.bodies+1]=body(ix)
    end
    fields[#fields+1]='P:'..id
    fields[#fields+1]=packetBytes(f,batch.initial)
    return ready,f.ex
end
-- A keyed batch holds one frame per customer and type, then the lone events with records of their own.
local function addFair(batch,serial,keys)
    local first,extra,shared=1,0,{}
    batch.unseen={}
    local function order() return serial..string.format('%04d',first) end
    for i,x in ipairs(p.fair) do
        local dest,frame=x.dest,p.frames[i]
        if frame then
            p.kind,p.member,p.at=x[1],{k=x[2],c=x[3]},x[4]
            batch.groups=x.groups
            batch.initial=rawIds and x.initial
            if not x[4] then
                local cost=x[3]
                if type(cost)=='table' then
                    cost=0
                    for j=1,frame[2] do cost=cost+x[3][j] end
                else cost=cost*frame[2] end
                for _,gid in ipairs(dest) do eventState.fair.note(gid,x[2],cost) end
            end
            local _,expiry=newPacket(dest,order(),frame,i,first,keys,batch)
            local delta=(frame[2]-1)*#dest
            extra=extra+delta
            if expiry then batch.timerExtra=batch.timerExtra+delta end
            first=first+frame[2]
        else
            local id=textId(string.sub(ARGV[3],16*first-15,16*first))
            local due=x[4] or now
            local ex=p.ttl and due+p.ttl or false
            local kind=x[1]..'#'..x[3]..'#'..x[2]
            if #dest>1 then
                batch.unseen[#shared+1]=keys[first]
                shared[#shared+1]={id,x[7],{kind=kind,at=x[4],ex=ex,refs=#dest,body=id,pos=false,grace=p.grace,enc=x[6]},dest,due,order()}
            else
                local fields,ready,timers=batch.fields,batch.ready,batch.timers
                local record,entry=eventState.compact(dest[1],{id,x[7],kind,x[4],[7]=x[6]},ex,ts(due)..':'..order())
                fields[#fields+1]=keys[first]; fields[#fields+1]=record
                ready[#ready+1]=0; ready[#ready+1]=entry
                if ex then timers[#timers+1]=ex; timers[#timers+1]=row(dest[1],id) end
            end
            batch.bodies[#batch.bodies+1]=id
            batch.bodies[#batch.bodies+1]=body(i)
            first=first+1
        end
    end
    p.member=nil
    return extra,shared
end
local function addPackets(dest,serial,keys,guard)
    local first,ix,extra=1,1,0
    local batch={fields={},ready={},timers={},bodies={},timerExtra=0}
    local shared
    if p.fair then extra,shared=addFair(batch,serial,keys) end
    for k=1,p.fair and 0 or p.routes and #p.routes or 1 do
        local finish,repeatRoute=#p.frames
        if p.routes then
            local r=p.routes[k]
            repeatRoute=r.head
            p.lane,p.kind,p.at,finish,dest=r[1],r[2],r[3],r[5],(repeatRoute or r).dest
            p.immediateFrames=r[4]>=ix and r[4] or nil
        end
        local earliest
        if not repeatRoute then
            batch.groups={}
            for _,gid in ipairs(dest) do batch.groups[gid]='r' end
            batch.initial=rawIds and not p.separate and encode(batch.groups)
        end
        for i=ix,finish do
            local frame=p.frames[i]
            local due,expiry=newPacket(dest,serial..string.format('%04d',first),frame,i,first,keys,batch)
            if A and (not p.immediateFrames or i>p.immediateFrames) and (not earliest or due<earliest) then earliest=due end
            first=first+frame[2]
            local delta=(frame[2]-1)*#dest
            extra=extra+delta
            if expiry then batch.timerExtra=batch.timerExtra+delta end
        end
        if p.routes then p.routes[k].due=earliest else batch.due=earliest end
        ix=finish+1
    end
    if guard then
        -- Lone events for several subscriptions are stored later, so the guarded write cannot check them.
        if batch.unseen and batch.unseen[1] then
            for _,known in ipairs(call('HMGET',S,unpack(batch.unseen))) do if known then return end end
        end
        local fields=batch.fields
        if call('HSETEX',S,'FNX','FIELDS',#fields/2,unpack(fields))==0 then return end
    else flushArgs('HSET',S,batch.fields) end
    flushArgs('HSET',B,batch.bodies)
    flushArgs('ZADD',R,batch.ready)
    flushArgs('ZADD',T,batch.timers)
    if p.fair then
        for _,x in ipairs(shared) do eventState.share(unpack(x)) end
        eventState.fair.join()
    elseif A and p.routes then
        local start,hints=0,{}
        for _,r in ipairs(p.routes) do
            if r[4]>start then
                hints[#hints+1]=now; hints[#hints+1]='0'..r[1]
            end
            hints[#hints+1]=math.max(now,r.due)
            hints[#hints+1]=(r[3] or r[4]>start) and '1'..r[1] or '0'..r[1]
            start=r[5]
        end
        call('ZADD',A,'LT',unpack(hints))
    elseif A then
        if p.immediateFrames then signal(p.lane,false,now) end
        signal(p.lane,p.at or p.immediateFrames,batch.due)
    end
    return extra,batch.timerExtra
end
`;

const settleBlocks = String.raw`
-- Complete sole-owner leases directly from canonical packed headers. Every token
-- must match before touching a body, timer or UUID. Other shapes use settleMany.
local function releasePage(gid,keys,roots,records)
    local sub,find,byte,match=string.sub,string.find,string.byte,string.match
    local prefix='{\n"lane":"'..p.lane..'","refs":1,\t"n":'
    local lease=',\n"groups":{"'..gid..'":{"root":"'
    local timers,total={},0
    local vectors,fields,history,states
    for i,key in ipairs(keys) do
        local v,token=records[i],p.ids[i]
        if not v then return end
        local tag,n=byte(v,1,2)
        if (tag~=126 and tag~=33) or not n or n<1 or n>64 or n~=tonumber(sub(token,36)) then return end
        local start=3+(tag==33 and 19 or 16)*n
        if sub(v,start,start+#prefix-1)~=prefix then return end
        local count,bytes,off=match(v,'^(%d+),"bytes":(%d+),"body":"()',start+#prefix)
        if tonumber(count)~=n or sub(v,off,off+36)~=key then return end
        local pos=find(v,',\t"ref":',off+37,true)
        if not pos then return end
        local ref,grace=match(v,'^,\t"ref":"([@#]%d+)","grace":(%d+),',pos)
        if not ref then return end
        local keep=grace~='0'
        if (keep and byte(ref)~=35) or (i>1 and keep~=(history~=nil)) then return end
        local root=sub(token,1,34)
        local _,last=find(v,lease..root..'","due":',pos,true)
        local due=last and match(v,'^(%d+)[,}]',last+1)
        if not due or tonumber(due)<=now or find(v,'\n',last+1,true)~=#v-2 or sub(v,-2)~='}}' then return end
        timers[i]=row(gid,key)
        if keep then
            -- Match retain() without decoding the live schedule or subscriber map.
            -- Keep both indexes for duplicate publication and repeated ACKs.
            grace=tonumber(grace)
            local untilMs=now+grace
            local state='~'..sub(v,2,2+16*n)..encode({n=n,bin=true,enc=true,bytes=tonumber(bytes),
                lane=p.lane,refs=0,body=key,ref=ref,grace=grace,untilMs=untilMs,groups={[gid]='+'..root}})
            if #keys==1 then
                -- This was the only lease. No more tokens remain to validate.
                call('ZREM',T,timers[i])
                countExtra('timers',1-n)
                call('HSET',S,'P:'..key,state)
                call('ZADD',H,untilMs,key)
                countExtra('history',n-1)
                call('HDEL',B,key)
                freed=true
                return n
            end
            if not history then history,states={},{} end
            local j=i*2
            history[j-1]=untilMs; history[j]=key
            states[j-1]='P:'..key; states[j]=state
        else
            if not vectors then vectors,fields={},{} end
            vectors[i]=sub(v,3,2+16*n)
            local j=i*3
            fields[j-2]='P:'..key; fields[j-1]=parentPrefix..ref; fields[j]=roots[i]
        end
        total=total+n
    end
    call('ZREM',T,unpack(timers))
    countExtra('timers',#keys-total)
    if history then
        call('HSET',S,unpack(states))
        call('ZADD',H,unpack(history))
        countExtra('history',total-#keys)
    end
    call('HDEL',B,unpack(keys))
    freed=true
    if history then return total end
    -- Reuse the body count in idle(). An empty hash alone cannot prove that
    -- damaged deliveries have drained, so check every index before dropping S.
    freed=call('HLEN',B)==0
    if not freed or call('ZCARD',H)>0 or redis.pcall('ZCARD',R)~=0
        or redis.pcall('ZCARD',T)~=0 or redis.pcall('ZCARD',D)~=0 then
        fields.vectors=vectors
        erasePackets(fields)
    elseif not A and op=='e:ack' and #keys==1 then
        call('DEL',S)
        freed=false
    end
    return total
end
local function settlePacket(gid,root,n,offset,turn,offsets,receipt,key,record)
    key=key or call('HGET',S,'r:'..root)
    if not key then return false end
    local project=not edits and op~='e:fail' and gid
    local f=get('P:'..key,record,false,project,p.lane,false,receipt)
    if not f then return false end
    if f.settled then
        call('ZREM',T,row(gid,key))
        countExtra('timers',1-f.n)
        call('HSET',S,'P:'..key,f.settled)
        return f.n
    end
    -- Repeated and foreign receipts never need the retry or fanout helpers.
    -- A combined turn is accepted only for one entire unexpired lease.
    if p.whole then
        local a=f.groups[gid]
        if f.lane~=p.lane or f.sparse or offset~=0 or n~=f.n or type(a)~='table'
            or a.root~=root or a.due<=now then return 0 end
    end
    if offset>=f.n then return 0 end
    if not f.sparse then
        local v=f.groups[gid]
        if type(v)=='string' and v=='+'..root then
            if turn or op~='e:ack' or (f.untilMs and f.untilMs<=now) then return 0 end
            if not offsets then return math.min(n,f.n) end
            local valid=0
            for _,j in ipairs(offsets) do if j<f.n then valid=valid+1 end end
            return valid
        end
        if type(v)~='table' or v.root~=root then return 0 end
    end
    return packets().settleLoaded(key,f,gid,root,n,offset,turn,offsets)
end
-- Intact blocks can settle without constructing the retry and fanout helpers.
local function settleBlocks(gid,one)
    if rawIds and #p.ids<=32 then
        local roots,keys,records
        if #p.ids==1 then
            -- canSettle already checked HGET. The two lookups are dependent,
            -- and a single key requires neither a duplicate map nor HMGET.
            local token=p.ids[1]
            if string.byte(token,15)~=56 or string.byte(token,35)~=35 then return end
            local root='r:'..string.sub(token,1,34)
            local key=call('HGET',S,root)
            if not key or string.byte(key)~=64 then return end
            roots,keys,records={root},{key},{call('HGET',S,'P:'..key)}
        else
            roots,keys=receiptKeys()
            if not roots then return end
            records=headers(keys,false,1,{})
            if not records then return end
        end
        local released=releasePage(gid,keys,roots,records)
        if released then return released end
        if one then
            -- Repeat ACKs, partial ranges and older headers still use the
            -- ordinary settlement rules, with the same validated snapshot.
            local token=p.ids[1]
            local n=tonumber(string.sub(token,36))
            if n and records[1] then
                return settlePacket(gid,string.sub(token,1,34),n,0,p.turn,nil,token,keys[1],records[1])
            end
            return
        end
        return packets().settleMany(gid,nil,roots,keys,records)
    end
    return packets().settleMany(gid)
end
`;

export const frameLua = String.raw`
-- Raw UUID fields are exactly 16 bytes. Keep metadata outside that length.
local parentPrefix=rawIds and 'packet-reference:' or 'p:'
local function flushArgs(command,key,fields)
    for i=1,#fields,512 do call(command,key,unpack(fields,i,math.min(#fields,i+511))) end
end
local function erasePackets(fields)
    -- Split UUIDs in native code. The last unpack result is an offset, never a field.
    if fields.vectors then
        local data=#fields.vectors==1 and fields.vectors[1] or table.concat(fields.vectors)
        for start=1,#data,8192 do
            local count=math.min(512,(#data-start+1)/16)
            local keys={struct.unpack(string.rep('c16',count),data,start)}
            -- Keep full UUID chunks contiguous. Append metadata to the final one.
            if start+8192>#data then
                while #fields>0 and count<1024 do
                    count=count+1
                    keys[count]=fields[#fields]
                    fields[#fields]=nil
                end
            end
            call('HDEL',S,unpack(keys,1,count))
        end
    end
    flushArgs('HDEL',S,fields)
end
-- Only metadata may be read ahead. Fetch bodies after validating the page budget.
local function headers(rows,ready,first,seen)
    local sub,byte=string.sub,string.byte
    first=first or 1
    local joint=not ready and not seen
    local last=math.min(first+(seen and 32 or ${PAGE_FRAMES})-1,#rows)
    if (last<=first and not seen) or not redis.acl_check_cmd('HMGET',S,'x') then return end
    local fields={}
    if joint then seen={} end
    for i=first,last do
        local key=ready and sub(rows[i],-37) or rows[i]
        if key and byte(key)==64 and not (seen and seen[key]) then
            fields[#fields+1]='P:'..key
            if seen then seen[key]=#fields end
        elseif not joint then return end
    end
    if #fields==0 then return end
    return call('HMGET',S,unpack(fields)),seen
end
local function leases()
    return {ready={},timers={},fields={},roots={},subscriptions={},r=0,t=0}
end
local function flushLeases(batch)
    if #batch.ready>0 then flushArgs('ZREM',R,batch.ready) end
    if batch.next then flushArgs('ZADD',R,batch.next) end
    if #batch.fields>0 then
        flushArgs('ZADD',T,batch.timers)
        flushArgs('HSET',S,batch.fields)
        countExtra('ready',batch.r)
        countExtra('timers',batch.t)
    end
end
local function receiptKeys()
    local roots={}
    for i,token in ipairs(p.ids) do
        if string.byte(token,15)~=56 or string.byte(token,35)~=35 then return end
        roots[i]='r:'..string.sub(token,1,34)
    end
    if not redis.acl_check_cmd('HMGET',S,'x') then return end
    local keys=call('HMGET',S,unpack(roots))
    return roots,keys
end
${only("p.ids or p.previous", settleBlocks)}
`;

export const leaseLua = String.raw`
local function countExtra(key,delta)
    if delta~=0 then call('HINCRBY',S,key,delta) end
end
local storeLease,packedLease=false,false
if op=='e:claim' or op=='e:joint' or op=='e:pages' or op=='e:dispatch' then
    function storeLease(gid,entry,key,n,expiry,root,due,record,batch)
        if batch then
            local i=#batch.timers
            batch.ready[#batch.ready+1]=entry
            batch.timers[i+1]=due; batch.timers[i+2]=row(gid,key)
            local fields=batch.fields
            i=#fields
            fields[i+1]='r:'..root; fields[i+2]=key
            fields[i+3]='P:'..key; fields[i+4]=record
            batch.r=batch.r+1-n
            if not expiry then batch.t=batch.t+n-1 end
        else
            call('ZREM',R,entry)
            call('ZADD',T,due,row(gid,key))
            call('HSET',S,'r:'..root,key,'P:'..key,record)
            countExtra('ready',1-n)
            if not expiry then countExtra('timers',n-1) end
        end
    end
    -- A whole due frame can reuse its immutable reply. Other records follow lease().
    local workerField
    function packedLease(v,entry,key,ids,policies,index,remaining,limit,batch,receipt,order)
        local sub,byte,locate,match=string.sub,string.byte,string.find,string.match
        local solo=receipt or op=='e:pages' or (p.coalesced and #ids==1)
        local gid=receipt and ids or ids[1]
        local marker,n=byte(v,1,2)
        if (marker~=126 and marker~=33) or not n or n<1 or n>64 or n>limit then return end
        if p.coalesced and not p.tail and n~=p.perRoute then return end
        local endIds=2+n*16
        local start=endIds+1+(marker==33 and n*3 or 0)
        local head=wide..p.lane..'","refs":'
        if sub(v,start,start+#head-1)~=head then return end
        local front=locate(v,',',start+#head,true)
        if not front or byte(v,front+1)~=9 then return end
        local clock,line=nil,front+2
        if byte(v,line+1)==99 then
            if solo then return end
            clock,line=match(v,'^"clock":"(%d+)",()',line)
            if not clock then return end
        end
        local count,bytes,off=match(v,'^"n":(%d+),"bytes":(%d+),()',line)
        if not off or tonumber(count)~=n then return end
        local size=tonumber(bytes)
        local first=locate(v,',\t',front+2,true)
        local last=first and locate(v,',\t',first+2,true)
        local split=last and locate(v,groupStart,last+2,true)
        if not split then return end
        order=order or sub(entry,#gid+4,-39)
        local stamp='"body":"'..key..'","order":"'..order..'"'
        if sub(v,off,off+#stamp-1)~=stamp then return end
        if marker==33 then
            local latest=tonumber((match(v,'^,"latest":(%d+),',off+#stamp)))
            if not latest or latest>now then return end
        end
        local meta=sub(v,last+2,split-1)
        local expiry=tonumber((match(meta..',','"ex":(%d+),')))
        if (expiry and expiry<=now) or (not expiry and not locate(meta,'"ex":false',1,true)) then return end
        if (locate(meta,'"at":false',1,true)~=nil)==p.scheduled then return end
        local _,endpoint
        if solo then
            _,endpoint=locate(v,'"'..gid..'":"r"',split+#groupStart,true)
            if not endpoint then return end
        else
            if tonumber(sub(v,start+#head,front-1))~=#ids then return end
            -- Reuse only an exact all-ready map for this lane and subscriber order.
            local ready=sub(v,split+#groupStart,-2)
            if ids.ready~=ready then
                local groups=decode(ready)
                local width=0
                for _ in pairs(groups) do width=width+1 end
                if width~=#ids then return end
                for _,id in ipairs(ids) do if groups[id]~='r' then return end end
                ids.ready=ready
            end
        end
        if p.coalesced then size=size*#ids end
        if (index>1 or p.coalesced) and size>remaining then return false end
        local data=call('HGET',B,key)
        if not data then return end
        local vector=sub(v,3,endIds)
        local schedule=marker==33 and sub(v,endIds+1,start-1)
        if not solo then
            local common=packetOps.sharedLease(ids,policies)
            local f={body=key,groups=not common and {},ex=expiry,clock=common and clock}
            local roots,deadline=packetOps.grant(f,ids,policies,batch,entry,0,n)
            local j=#batch.fields
            batch.fields[j+1]='P:'..key
            if common then
                batch.fields[j+2]=sub(v,1,split-1)..common..roots..'"}}'
            else
                local prefix
                if clock then
                    -- A full claim with different deadlines replaces all timer rows at once.
                    if expiry then batch.t=batch.t+1-#ids end
                    prefix=sub(v,1,front+1)..sub(v,line,split+#groupStart-1)
                else prefix=sub(v,1,split+#groupStart-1) end
                batch.fields[j+2]=prefix..encode(f.groups)..'}'
            end
            if p.coalesced then
                local deadlines={}
                for i,g in ipairs(policies) do deadlines[i]=now+g.ackTimeoutMs end
                return {'{'..meta..'}',data,vector,schedule,roots,deadlines},n,size
            end
            local reply='{'..meta..',"roots":"'..roots..'","first":1,"count":'..n..',"due":'..deadline..'}'
            return {reply,data,vector,schedule},n,size
        end
        if not workerField or p.workers then
            local worker=p.workers and p.workers[p.offset+1] or p.worker
            workerField=worker and ',"worker":'..encode(worker) or ''
        end
        local root=receipt or packetOps.jointRoot()
        local due=now+(receipt and policies or policies[1]).ackTimeoutMs
        local lease='"root":"'..root..'","due":'..due
        local record=sub(v,1,endpoint-3)..'{'..lease..workerField..'}\n'..sub(v,endpoint+1)
        storeLease(gid,entry,key,n,expiry,root,due,record,batch)
        return {'{'..meta..','..lease..'}',data,false,vector,schedule},n,size
    end
end
`;

export const packetLua = String.raw`
local function packetId(f,i)
    if f.bin then return textId(string.sub(f.ids,16*i-15,16*i)) end
    return string.sub(f.ids,36*i-35,36*i)
end
local function packetReady(f,gid)
    if f.fair then return eventState.frameEntry(f,gid,0) end
    return prefix(gid,f.at)..f.order..':'..f.body
end
if writing then
    ${packetWriter}
    return addPackets
end
local function packetField(f,i)
    if rawIds then return string.sub(f.ids,16*i-15,16*i) end
    return 's:'..string.sub(f.ids,36*i-35,36*i)
end
local function bodyKeys(f)
    local keys={}
    for i=1,f.n do keys[i]=packetId(f,i) end
    return unpack(keys)
end
local function ticket(root,i)
    return root..string.format('%02x',i-1)
end
local function packetFields(fields,key,f)
    fields[#fields+1]='P:'..key
    fields[#fields+1]=parentPrefix..f.ref
    if rawIds then
        local vectors=fields.vectors or {}
        vectors[#vectors+1]=f.ids
        fields.vectors=vectors
    else
        local base=#fields
        for i=1,f.n do fields[base+i]=packetField(f,i) end
    end
    if f.lease then
        local roots=f.lease.roots
        for i=1,#roots,34 do fields[#fields+1]='r:'..string.sub(roots,i,i+33) end
        return
    end
    for _,v in pairs(f.groups) do
        if v~='r' then fields[#fields+1]='r:'..(type(v)=='table' and v.root or string.sub(v,2)) end
    end
end
local function dropPacket(key,f)
    local fields={}
    packetFields(fields,key,f)
    erasePackets(fields)
    if f.grace>0 and call('ZREM',H,key)>0 then countExtra('history',1-f.n) end
end
local verifiedRefs
local function signedOwner(ref)
    verifiedRefs=verifiedRefs or {}
    local entry=verifiedRefs[ref]
    if not entry then
        local raw=call('HGET',S,parentPrefix..ref)
        if not raw then error('Missing digest vector') end
        entry={key=string.sub(raw,1,37),vector=raw,slots={}}
        verifiedRefs[ref]=entry
    end
    return entry
end
local function packetKey(record)
    if string.byte(record)==35 then
        return signedOwner(rawIds and record or string.sub(record,1,-3)).key
    end
    if string.byte(record)==64 then
        return call('HGET',S,parentPrefix..(rawIds and record or string.sub(record,1,-3)))
    end
end
-- Few retries need a full reverse index. Only aligned UUIDs are valid matches.
local function packetSlot(entry,record,field)
    if not rawIds then return tonumber(string.sub(record,-2)) end
    if not entry.byId then
        local f=entry.event
        if #entry.slots<8 then
            local pos=string.find(f.ids,field,1,true)
            if pos and pos%16==1 then return (pos-1)/16 end
        end
        local byId={}
        for j=1,f.n do byId[string.sub(f.ids,16*j-15,16*j)]=j-1 end
        entry.byId=byId
    end
    return entry.byId[field]
end
-- A split or differently ordered retry needs one digest from the stored vector.
local function packetDigest(record,field,position,parent)
    local ref=(position or rawIds) and record or string.sub(record,1,-3)
    local entry=signedOwner(ref)
    if not entry.event then
        local f=parent or get('P:'..entry.key)
        if not f or f.body~=entry.key or f.ref~=ref or #entry.vector~=37+32*f.n then error('Invalid digest vector') end
        entry.event=f
    end
    local slot=position and position-1 or packetSlot(entry,record,field)
    if not slot or slot<0 or slot>=entry.event.n or packetField(entry.event,slot+1)~=field then
        error('Invalid digest position')
    end
    local first=38+32*slot
    local hash=string.sub(entry.vector,first,first+31)
    return position and '~'..hash or digestText(hash)
end
-- A read-only retry may select only part of an earlier packed publication.
local function replay(old,keys)
    if not redis.acl_check_cmd('HGET',B,'x') then return 0 end
    local count=#keys
    local replies,first,frames,bytes={},1,0,0
    for r,route in ipairs(p.routes or {{p.lane,p.kind}}) do
        local last=p.routes and first+p.sizes[r]-1 or count
        if last<first or last>count then return 0 end
        local byRef,reply={},{}
        for i=first,last do
            local record=old[i]
            if not record or string.byte(record)~=64 then return 0 end
            local ref=rawIds and record or string.sub(record,1,-3)
            local entry=byRef[ref]
            if not entry then
                frames=frames+1
                if frames>64 then return 0 end
                local key=call('HGET',S,parentPrefix..ref)
                local f=key and get('P:'..key)
                if not f or not f.bin or f.ref~=ref or f.lane~=route[1] or f.kind~=route[2] or f.fair then return 0 end
                local data=call('HGET',B,key)
                if not data then return 0 end
                bytes=bytes+bodySize(data,true)
                if bytes>16777216 then return 0 end
                entry={event=f,times=unpackTimes(f),slots={}}
                byRef[ref]=entry
                reply[#reply+1]={data,entry.slots}
            end
            local slot=packetSlot(entry,record,keys[i])
            local f,slots=entry.event,entry.slots
            if not slot or slot>=f.n or (not rawIds and packetField(f,slot+1)~=keys[i]) then return 0 end
            slots[#slots+1]={i-first,slot,entry.times and entry.times[slot+1] or f.at}
        end
        replies[r]=reply
        first=last+1
    end
    if first~=count+1 then return 0 end
    return p.routes and replies or replies[1]
end
local function forgetHistory(id)
    if string.sub(id,1,1)=='@' then
        local f=get('P:'..id)
        if f then dropPacket(id,f) end
    else forget(id,call('HGET',S,skey(id))) end
end
-- History members are unique. Bound metadata reads and reuse the batch deletion path.
local function forgetExpired(old)
    if #old==1 then return forgetHistory(old[1]) end
    if call('HLEN',B)==0 and call('ZCARD',H)==#old and redis.acl_check_cmd('DEL',S,H) then
        call('DEL',S,H)
        return
    end
    local multi=redis.acl_check_cmd('HMGET',S,'x')
    for first=1,#old,32 do
        local keys,fields,lone={},{},{}
        for i=first,math.min(first+31,#old) do
            local id=old[i]
            if string.byte(id)==64 then
                keys[#keys+1]=id
                fields[#fields+1]='P:'..id
            elseif multi then lone[#lone+1]=id
            else forgetHistory(id) end
        end
        if #lone>0 then
            local names={}
            for i=1,#lone do names[i]=skey(lone[i]) end
            local ids,keys=lone,names
            ${forgetSingles('flushArgs')}
        end
        local raw=multi and #keys>1 and call('HMGET',S,unpack(fields))
        local expired,remove,extra={},{},0
        for i,key in ipairs(keys) do
            local f=get(fields[i],raw and raw[i])
            if f and f.grace>0 then
                packetFields(remove,key,f)
                expired[#expired+1]=key
                extra=extra+1-f.n
            end
        end
        if #expired>0 then
            erasePackets(remove)
            call('ZREM',H,unpack(expired))
            countExtra('history',extra)
        end
    end
end
local function atHead(f,gid,key)
    local v=f.groups[gid]
    if f.sparse then return v and v.key==key end
    return v=='r' and (packetReady(f,gid)==key or (f.fair and eventState.queued(f,gid)==key))
end
local bulkBodies
local function packetRow(f,root,due,first,n,data)
    local source
    local meta={bin=f.bin,kind=f.kind,fair=f.fair,at=f.at,ex=f.ex,root=root,due=due,
        separate=f.separate,enc=f.enc,first=first,count=n,map=f.map,times=f.times,ttl=f.ttl}
    if op=='e:claim' and n and n<f.n and not f.separate and f.bytes then
        local frame=prefix(f.lane,f.at)..'r'..(p.shardIndex or 0)..f.body..f.seq
        meta.frame=frame
        if (p.cache or f.reader) and redis.acl_check_cmd('HEXISTS',B,f.body) then
            if call('HEXISTS',B,f.body)==0 then return end
            if p.cache then
                for _,key in ipairs(p.cache) do if key==frame then return {encode(meta)} end end
            end
            if p.flight and (p.flight==f.reader or (p.window and p.window==f.window)) then
                return {encode(meta),false,false,false,false,f.body,frame}
            end
        end
        if p.flight and not f.patch and f.bytes<=65536 then
            f.reader=p.flight
            f.window=p.window
            source=f.body
        end
    end
    if f.separate then
        if bulkBodies==nil then bulkBodies=redis.acl_check_cmd('HMGET',B,'x') end
        if not bulkBodies then
            data={}
            for i=first or 1,(first or 1)+(n or f.n)-1 do
                data[#data+1]=call('HGET',B,packetId(f,f.map and f.map[i] or i))
            end
        elseif first then
            local ids={}
            for i=first,first+n-1 do ids[#ids+1]=packetId(f,f.map and f.map[i] or i) end
            data=call('HMGET',B,unpack(ids))
        else data=call('HMGET',B,bodyKeys(f)) end
        for i=1,#data do if not data[i] then return end end
    elseif not data then
        data=call('HGET',B,f.body)
        if not data then return end
    end
    if source then return {encode(meta),data,false,f.ids,f.schedule or false,source} end
    return {encode(meta),data,false,f.ids,f.schedule}
end
local function emitPacket(f,root,due,out,first,n)
    local reply=packetRow(f,root,due,first,n)
    if not reply then return false end
    out[#out+1]=reply
    return true
end
${sparseLua}
${retirePacket}
${persistPacket}
-- Preview only the members that this request can actually lease.
local function availableInPacket(f,gid)
    local last=f.sparse and f.groups[gid].last or 0
    if not (f.times or f.schedule) then return (not f.ex or f.ex>now) and f.n-last or 0 end
    if not f.ex or f.ex>now then return lastDue(f,last,f.n)-last end
    local n=0
    for i=last+1,f.n do
        if dueAt(f,i)>now then break end
        if not f.ex or expiry(f,i)>now then n=n+1 end
    end
    return n
end
-- Old packets have no stored size. Split large raw packets before claiming.
local function fitPacket(f,gid,n,remaining,first)
    if not f.separate then
        local data=call('HGET',B,f.body)
        if not data then return end
        return n,bodySize(data,true)
    end
    local last=f.sparse and f.groups[gid].last or 0
    if f.ex then
        while last<f.n and expiry(f,last+1)<=now do last=last+1 end
    end
    local total=0
    local lengths=not f.enc and redis.acl_check_cmd('HSTRLEN',B,'x')
    for i=last+1,math.min(last+n,f.n) do
        if dueAt(f,i)>now then break end
        local key=packetId(f,pos(f,i))
        local size
        if lengths then size=call('HSTRLEN',B,key)
        else
            local data=call('HGET',B,key)
            if not data then return end
            size=bodySize(data,f.enc)
        end
        if total+size>remaining and (not first or i>last+1) then return i-last-1,total end
        total=total+size
    end
    return n,total
end
local function claimPacket(f,gid,g,root,out,batch)
    local due=now+g.ackTimeoutMs
    if not emitPacket(f,root,due,out,f.times and 1 or nil,f.times and f.n or nil) then return false end
    if f.clock then splitClock(f,batch) end
    f.groups[gid]={root=root,due=due,worker=p.worker}
    storeLease(gid,packetReady(f,gid),f.body,f.n,f.ex,root,due,packetBytes(f),batch)
    return true
end
local function retain(f)
    f.untilMs=now+f.grace
    f.kind=nil; f.fair=nil; f.ex=nil; f.at=nil; f.order=nil; f.seq=nil; f.due=nil
    f.schedule=nil; f.times=nil; f.map=nil; f.latest=nil; f.ttl=nil
end
-- Reuse the committed lease on this subscriber's next read within the same script.
local confirmed,unclaimed
-- Index concurrent subscribers by packet. Keep every receipt for preflight.
local function groupReceipts(keys)
    local unique,head,link={},{},{}
    for i,key in ipairs(keys) do
        if not head[key] then unique[#unique+1]=key end
        link[i]=head[key]
        head[key]=i
    end
    return unique,head,link
end
-- Plan every ACK before the first write.
local function settleMany(gid,owners,roots,keys,records)
    if not roots then
        roots,keys=receiptKeys()
        if not roots then return end
    end
    local head,link
    if p.names then
        keys,head,link=groupReceipts(keys)
        if #keys>${PAGE_FRAMES} then return end
    end
    local seen,first={},1
    local total,extra,delta,ranges=0,0,0,nil
    local timers,states,bodies,history,drops={},{},{},{},{}
    for i,key in ipairs(keys) do
        if not records or i>=first+32 then
            first=i
            records=headers(keys,false,first,seen)
            if not records then return end
        end
        local j=head and head[key] or i
        if owners then gid=owners[j] end
        local lane=owners and p.lanes[j] or p.lane
        local shared=link and link[j]
        local f=get('P:'..key,records[i-first+1],false,not shared and gid,lane,nil,p.ids[j])
        if not f or not gid or f.clock or f.lane~=lane then return end
        if f.settled then
            timers[#timers+1]=row(gid,key)
            delta=delta+1-f.n
            total=total+f.n
            states[#states+1]='P:'..key
            states[#states+1]=f.settled
        else
            local aligned
            repeat
                local v,token=f.groups[gid],p.ids[j]
                if type(v)~='table' then return end
                local n,root=tonumber(string.sub(token,36)),string.sub(token,1,34)
                local nextId=link and link[j]
                if f.sparse then
                    local plan
                    for _,a in ipairs(v.parts) do
                        if a.root==root and a.n==n and a.due and a.due>now then
                            plan=planRange(f,v,a)
                            break
                        end
                    end
                    if not plan then return end
                    -- Aligned ranges share one snapshot. Only the last plan can release IDs.
                    if aligned and (aligned.first~=plan.a.first or aligned.n~=n) then return end
                    if nextId then
                        if plan.release then return end
                        aligned=plan.a
                        markPlan(plan)
                        plan.more=true
                    end
                    ranges=ranges or {}
                    plan.gid=gid
                    ranges[#ranges+1]=plan
                else
                    if f.n~=n or v.root~=root or v.due<=now then return end
                    timers[#timers+1]=row(gid,key)
                    delta=delta+1-n
                    f.groups[gid]='+'..v.root
                    f.refs=f.refs-1
                end
                total=total+n
                j=nextId
                if j then
                    gid=owners[j]
                    if not gid or p.lanes[j]~=lane then return end
                end
            until not j
            if not f.sparse then
                if f.refs==0 then
                    if f.separate then
                        for j=1,f.n do bodies[#bodies+1]=packetId(f,j) end
                    else bodies[#bodies+1]=key end
                    if f.grace==0 then drops[key]=f
                    else
                        retain(f)
                        history[#history+1]=f.untilMs; history[#history+1]=key
                        extra=extra+f.n-1
                    end
                end
                if not drops[key] then
                    states[#states+1]='P:'..key; states[#states+1]=packetBytes(f)
                end
            end
        end
    end
    if ranges then
        local batch={timers={},remove=timers,t=0,fields=states}
        -- A due timer can touch a sibling. Commit its predecessor before the sweep.
        if op=='e:pages' and total==p.expected
            and not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
            and not call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1)[1] then
            unclaimed={}
            batch.defer=unclaimed
        end
        for _,plan in ipairs(ranges) do
            ackRange(plan.gid,plan,batch)
            if op=='e:pages' and plan.v.key then
                confirmed=confirmed or {}
                confirmed[plan.v.key]=plan.f
            end
        end
        delta=delta+batch.t
        if #batch.timers>0 then call('ZADD',T,unpack(batch.timers)) end
    end
    if #timers>0 then call('ZREM',T,unpack(timers)) end
    countExtra('timers',delta)
    if #states>0 then call('HSET',S,unpack(states)) end
    if #history>0 then
        call('ZADD',H,unpack(history))
        countExtra('history',extra)
    end
    if #bodies>0 then
        flushArgs('HDEL',B,bodies)
        freed=true
        if next(drops) then
            if call('HLEN',B)==0 and call('ZCARD',H)==0 then
                call('DEL',S)
                return total
            end
            local fields={}
            for key,f in pairs(drops) do packetFields(fields,key,f) end
            erasePackets(fields)
        end
    end
    return total
end
local function settlePages(name)
    local fields={}
    for i,lane in ipairs(p.lanes) do fields[i]='n:'..lane..':'..(name or p.names[i]) end
    local owners=call('HMGET',C,unpack(fields))
    return settleMany(nil,owners) or -4
end
local function settleLoaded(key,f,gid,root,n,offset,turn,offsets)
    if f.sparse then return settleSparse(f,gid,root,n,offset,turn,offsets) end
    local v=f.groups[gid]
    if offsets or n~=f.n or offset~=0 or (op~='e:ack' and not p.whole) or v.due<=now then
        return settleSparse(f,gid,root,n,offset,turn,offsets)
    end
    if f.clock then splitClock(f) end
    call('ZREM',T,row(gid,key))
    countExtra('timers',1-f.n)
    f.groups[gid]='+'..root
    f.refs=f.refs-1
    if f.refs==0 then
        if f.separate then call('HDEL',B,bodyKeys(f)) else call('HDEL',B,key) end
        freed=true
        if f.grace==0 then dropPacket(key,f); return n end
        retain(f)
        call('ZADD',H,f.untilMs,key)
        countExtra('history',n-1)
    end
    save('P:'..key,f)
    return n
end
`;
