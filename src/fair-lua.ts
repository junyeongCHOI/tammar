// A keyed event stores "type#cost#key" as its type, so records, archives and restores carry both.
// Ready entries: gid|2|key\1due:order:cost:id is a customer's own queue. gid|3|due:order:id holds
// scheduled and returned events until a fair claim moves them into those queues.
// A frame holds events of one customer: gid|2|key\1due:order:costxcount:@id. It takes its turn as a whole.
// The ring keeps one tag per customer with work: the cost served so far. The lowest tag goes next.
export const fairHelpers = String.raw`
function eventState.fairParts(kind) return string.match(kind,'^[^#]*#(%d+)#(.+)$') end
function eventState.fairEntry(gid,cost,key,order,id)
    return gid..'|2|'..key..'\001'..order..':'..cost..':'..id
end
-- Every ready entry that a record can have.
function eventState.readyKeys(d,e)
    local cost,key=eventState.fairParts(e.kind)
    if not cost then return d.key end
    local tail=string.match(d.key,'^%d+|%d|(.*)$')
    return d.gid..'|3|'..tail,eventState.fairEntry(d.gid,cost,key,string.sub(tail,1,-38),d.id)
end
function eventState.queuedAs(d,e,key)
    local a,b=eventState.readyKeys(d,e)
    return a==key or b==key
end
function eventState.memberCost(f,i)
    local c=f.fair.c
    return type(c)=='table' and c[i] or c
end
function eventState.memberKind(f,i)
    return f.fair and f.kind..'#'..eventState.memberCost(f,i)..'#'..f.fair.k or f.kind
end
-- What is left of a frame after its first events, in its customer's queue or still waiting for its time.
function eventState.frameEntry(f,gid,last,current)
    if current and string.sub(current,#gid+1,#gid+3)=='|3|' then return current end
    local cost=0
    if type(f.fair.c)=='table' then for i=last+1,f.n do cost=cost+f.fair.c[i] end
    else cost=f.fair.c*(f.n-last) end
    return gid..'|2|'..f.fair.k..'\001'..f.order..':'..string.format('%.0f',cost)..'x'..(f.n-last)..':'..f.body
end
function eventState.queued(f,gid)
    return f.at and gid..'|3|'..f.order..':'..f.body or eventState.frameEntry(f,gid,0)
end
function eventState.currentEntry(f,gid)
    local entry=eventState.queued(f,gid)
    return f.at and not call('ZSCORE',R,entry) and eventState.frameEntry(f,gid,0) or entry
end
-- Give each listed customer a place in the ring. Returned work lowers its tag by the unused cost.
function eventState.join(names,refunds)
    local ring,tags=idx(1),idx(2)
    local clocks,adds,drops,rows={},{},{},{}
    for i=1,#names,512 do
        local last=math.min(#names,i+511)
        local found=call('HMGET',tags,unpack(names,i,last))
        for j=i,last do
            local name,old=names[j],found[j-i+1]
            local gid=names[name]
            local refund=refunds and refunds[name] or 0
            local parked=old and string.byte(old)==112
            if not old or parked or refund>0 then
                local clock=clocks[gid] or tonumber(call('HGET',tags,gid)) or 1000000000000
                clocks[gid]=clock
                local key=string.sub(name,#gid+2)
                local tag=clock
                if old then
                    if parked then old=string.sub(old,2) end
                    drops[#drops+1]=gid..(parked and '}' or '|')..old..key
                    tag=tonumber(old)
                    if parked then tag=math.max(tag,clock) end
                end
                tag=ts(tag-refund)
                rows[#rows+1]=name; rows[#rows+1]=tag
                adds[#adds+1]=0; adds[#adds+1]=gid..'|'..tag..key
            end
        end
    end
    eventState.bulk('ZREM',ring,drops)
    eventState.bulk('ZADD',ring,adds)
    eventState.bulk('HSET',tags,rows)
end
function eventState.bulk(command,key,args)
    for i=1,#args,1024 do call(command,key,unpack(args,i,math.min(#args,i+1023))) end
end
function eventState.fairAllowed()
    local ok=redis.acl_check_cmd
    return ok('HMGET',idx(2),'x') and ok('HGET',idx(2),'x') and ok('HSET',idx(2),'x','x') and ok('HDEL',idx(2),'x')
        and ok('ZADD',idx(1),0,'x') and ok('ZREM',idx(1),'x') and ok('ZRANGEBYLEX',idx(1),'-','+')
end
`;

export const fairPublish = String.raw`
local fair
if p.fair and not p.validateOnly and (op=='e:publish' or op=='e:pack') then
    if not eventState.fairAllowed() then return redis.error_reply('NOPERM fair ring permissions required') end
    local names={}
    fair={}
    function fair.note(gid,key)
        local name=gid..'|'..key
        if not names[name] then names[name]=gid; names[#names+1]=name end
    end
    function fair.entry(gid,kind,at,order,id)
        local cost,key=eventState.fairParts(kind)
        if not cost then return prefix(gid,at)..order..':'..id end
        if at then return gid..'|3|'..order..':'..id end
        fair.note(gid,key)
        return eventState.fairEntry(gid,cost,key,order,id)
    end
    function fair.join() eventState.join(names) end
end
`;

// Runs inside a claim, after its quota allowance and before any record is read.
export const fairClaim = String.raw`
if p.fair then
    -- A function of its own, for Lua's limit of 200 locals.
    return (function()
    local ring,tags=idx(1),idx(2)
    local moved=call('ZRANGEBYLEX',R,lo,hi,'LIMIT',0,math.max(256,2*n))
    if #moved>0 then
        local names,refunds,adds={},{},{}
        for i=1,#moved,256 do
            local last=math.min(#moved,i+255)
            local fields={}
            for j=i,last do
                local entry=moved[j]
                fields[j-i+1]=string.byte(entry,-37)==64 and 'P:'..string.sub(entry,-37) or skey(string.sub(entry,-36))
            end
            local found=call('HMGET',S,unpack(fields))
            for j=i,last do
                local entry,sig=moved[j],found[j-i+1]
                local id,order=string.sub(entry,-36),string.sub(entry,#pre+1,-38)
                if string.byte(entry,-37)==64 then
                    local f=sig and get(fields[j-i+1],sig)
                    if f and f.fair and packets().atHead(f,gid,entry) then
                        local v=f.sparse and f.groups[gid]
                        local ready=eventState.frameEntry(f,gid,v and v.last or 0)
                        if v then v.key=ready; save(fields[j-i+1],f) end
                        local name=gid..'|'..f.fair.k
                        if not names[name] then names[name]=gid; names[#names+1]=name end
                        adds[#adds+1]=0; adds[#adds+1]=ready
                    end
                    sig=nil
                end
                local k=row(gid,id)
                local a=sig and string.byte(sig,44)==33 and decode(string.sub(sig,45))
                local d,e
                if not a and string.byte(entry,-37)~=64 then d,e=delivery(k,id,sig) end
                local cost,key
                if a and a[6] and a[1]==gid then cost,key=eventState.fairParts(a[2])
                elseif d and e and d.state=='r' then cost,key=eventState.fairParts(e.kind) end
                if cost then
                    local name=gid..'|'..key
                    if not names[name] then names[name]=gid; names[#names+1]=name end
                    if string.byte(order,18)==114 then refunds[name]=(refunds[name] or 0)+tonumber(cost) end
                    adds[#adds+1]=0; adds[#adds+1]=eventState.fairEntry(gid,cost,key,order,id)
                end
            end
        end
        eventState.bulk('ZREM',R,moved)
        eventState.bulk('ZADD',R,adds)
        eventState.join(names,refunds)
    end
    local clock=tonumber(call('HGET',tags,gid)) or 1000000000000
    -- Customers in tag order. Loaded lazily, because a page of n+1 usually fills the claim.
    local size=math.min(n,256)+1
    local page,at,rest={},1,true
    local function waiting()
        if at>#page and rest then
            page=call('ZRANGEBYLEX',ring,#page>0 and '('..page[#page] or '['..gid..'|','('..gid..'}','LIMIT',0,size)
            at,rest=1,#page==size
        end
        return page[at]
    end
    local touched,heap,turns={},{},0
    local function before(a,b) return a.tag<b.tag or (a.tag==b.tag and a.turn<b.turn) end
    local function sink(c)
        local i,m=1,#heap
        while true do
            local j=2*i
            if j>m then break end
            if j<m and before(heap[j+1],heap[j]) then j=j+1 end
            if not before(heap[j],c) then break end
            heap[i]=heap[j]; i=j
        end
        heap[i]=c
    end
    local function push(c)
        local i=#heap+1
        while i>1 do
            local j=math.floor(i/2)
            if not before(c,heap[j]) then break end
            heap[i]=heap[j]; i=j
        end
        heap[i]=c
    end
    local function pull(c)
        c.i=c.i+1
        if c.i>#c.list and not c.done then
            c.list=call('ZRANGEBYLEX',R,c.last and '('..c.last or '['..c.pre..'\001','('..c.pre..'\002','LIMIT',0,c.want)
            c.last=c.list[#c.list]
            c.done=#c.list<c.want
            c.want=math.min(256,2*c.want)
            c.i=1
        end
        c.entry=c.list[c.i]
        return c.entry
    end
    -- The next customer. Its queue can be empty after an expiry or an archive.
    local empties=0
    local function first()
        while empties<1000 do
            local member=waiting()
            local top=heap[1]
            local tag=member and tonumber(string.sub(member,#gid+2,#gid+17))
            if not member or (top and top.tag<tag) then return top end
            local key=string.sub(member,#gid+18)
            local c={member=member,key=key,pre=gid..'|2|'..key,tag=tag,start=tag,unused=0,list=page,i=#page,turn=0,
                want=math.min(256,math.ceil(n/#page)+1),last=false,done=false,entry=false,kept=false}
            touched[#touched+1]=c
            at=at+1
            if pull(c) then
                -- With equal tags, a customer not served yet goes first.
                push(c)
                return heap[1]
            else empties=empties+1 end
        end
    end
    local spent,stop=0,false
    local function advance(c)
        if pull(c) then sink(c)
        else
            local tail=table.remove(heap)
            if tail~=c then sink(tail) end
        end
    end
    local function costOf(f,last,count)
        local sum=0
        for i=last+1,last+count do sum=sum+eventState.memberCost(f,i) end
        return sum
    end
    -- Take the events of a frame that still fit. Returns false once the claim is full.
    local function part(c)
        local entry=c.entry
        local key=string.sub(entry,-37)
        local ops,f=packets(),get('P:'..key)
        if not f or not ops.atHead(f,gid,entry) then
            call('ZREM',R,entry)
            advance(c)
            return true
        end
        local last,count,cost=f.sparse and f.groups[gid].last or 0,0,0
        while count<n-claimed and last+count<f.n do
            local more=eventState.memberCost(f,last+count+1)
            if p.maxCost and spent+cost+more>p.maxCost and spent+cost>0 then break end
            if (g.capacity or #fields>0) and not fits(more,spent+cost) then break end
            count=count+1; cost=cost+more
        end
        if count==0 or (claimed>0 and bytes+f.bytes>pageBytes) then return false end
        if not p.decode then unreadable=true; return false end
        local added=ops.claimSparse(f,gid,g,string.sub(token(),1,14)..'8'..string.sub(token(),16,34),out,count)
        if not added then missing=true; return false end
        local v=f.groups[gid]
        if added>0 then
            cost=costOf(f,v.last-added,added)
            claimed=claimed+added; spent=spent+cost; bytes=bytes+f.bytes
            clock=math.max(clock,c.tag)
            c.tag=c.tag+cost
        end
        if v.key then c.entry=v.key; return added==0 and v.key~=entry end
        advance(c)
        return true
    end
    -- Claim a frame whose size fits. Returns the cost taken, and whether the claim must end.
    local function whole(entry,raw,count,cost,batch)
        if not p.decode then unreadable=true; return 0,true end
        local key,from=string.sub(entry,-37),string.find(entry,'\001',1,true)+1
        local t=token()
        local root=string.sub(t,1,14)..'8'..string.sub(t,16,34)
        local order=string.sub(entry,from,string.find(entry,':',from+17,true)-1)
        local reply,_,size
        if raw then reply,_,size=packedLease(raw,entry,key,gid,g,#out+1,pageBytes-bytes,count,batch,root,order) end
        if reply==false then return 0,true end
        if reply then
            out[#out+1]=reply
            claimed=claimed+count; bytes=bytes+size
            return cost
        end
        local ops,f=packets(),raw and get('P:'..key,raw)
        if not f or f.lane~=p.lane or not ops.atHead(f,gid,entry) then
            call('ZREM',R,entry)
            return 0
        end
        if claimed>0 and bytes+f.bytes>pageBytes then return 0,true end
        if not f.sparse and f.ex and f.ex<=now then ops.expirePacket(f,gid); return 0 end
        if not f.sparse then
            if not ops.claimPacket(f,gid,g,root,out,batch) then missing=true; return 0,true end
        else
            local added=ops.claimSparse(f,gid,g,root,out,count)
            if not added then missing=true; return 0,true end
            if added<count then cost=costOf(f,f.groups[gid].last-added,added) end
            count=added
        end
        claimed=claimed+count; bytes=bytes+f.bytes
        return cost
    end
    local worker,deadline=encode(p.worker or false),now+g.ackTimeoutMs
    local head='["'..gid..'",'
    while not stop and claimed<n do
        local picks,owners,costs,starts,orders,sigs,counts={},{},{},{},{},{},{}
        local planned,had,limited,batch=spent,claimed
        local room=n-claimed
        while #picks<128 and room>0 do
            local c=first()
            if not c then stop=true; break end
            local entry=c.entry
            local from=#c.pre+2
            local colon=string.find(entry,':',from+17,true)
            local cost,count=string.match(entry,'^(%d+)x(%d+)',colon+1)
            if cost then
                cost,count=tonumber(cost),tonumber(count)
                local full=count>room or (p.maxCost and planned+cost>p.maxCost)
                if not full and (g.capacity or #fields>0) then
                    fits(0,planned)
                    full=planned+cost>units
                end
                if full then
                    -- Settle the picks first. The next round starts with this frame.
                    if #picks==0 and not part(c) then stop=true end
                    break
                end
                batch=batch or leases()
            else cost=tonumber(string.sub(entry,colon+1,-38)) end
            -- An event above the limit is delivered alone, or it would block its customer forever.
            if not count and p.maxCost and planned+cost>p.maxCost and planned>0 then limited=true; break end
            if not count and (g.capacity or #fields>0) and not fits(cost,planned) then limited=true; break end
            planned=planned+cost
            room=room-(count or 1)
            local i=#picks+1
            counts[i]=count or false
            picks[i]=entry; owners[i]=c; costs[i]=cost; starts[i]=c.tag
            orders[i]=',"'..string.sub(entry,from,colon-1)..'"'
            sigs[i]=count and 'P:'..string.sub(entry,-37) or skey(string.sub(entry,-36))
            c.tag=c.tag+cost
            turns=turns+1
            c.turn=turns
            advance(c)
        end
        if limited and #picks==0 then stop=true end
        local removed,records,timers={},{},{}
        local found=#picks>0 and call('HMGET',S,unpack(sigs))
        for i,entry in ipairs(picks) do
            local c,cost,sig=owners[i],costs[i],found[i]
            local id=string.sub(entry,-36)
            local count,full,taken=claimed,false,cost
            -- A single record still has this entry's order. Swap that for the lease without decoding it.
            local from,to
            if sig and string.byte(sig,44)==33 then from,to=string.find(sig,orders[i],45,true) end
            local expires,enc
            if from and string.sub(sig,45,44+#head)==head then
                expires,enc=string.match(string.sub(sig,math.max(45,from-24),from-1),',([^,]+),(%a+)$')
            end
            if counts[i] then taken,full=whole(entry,sig,counts[i],cost,batch)
            elseif expires and (expires=='false' or tonumber(expires)>now) then
                local data=readBody(id,enc=='true')
                if data then
                    local k,receipt=row(gid,id),token()
                    local rest=#sig-to>1 and string.sub(sig,to+19) or ']'
                    local value=string.sub(sig,45,from-1)..',false,"'..receipt..'",'..deadline..','..worker..rest
                    local m,j=#records,#timers
                    removed[#removed+1]=entry
                    records[m+1]=sigs[i]; records[m+2]=string.sub(sig,1,44)..value
                    records[m+3]='t:'..receipt; records[m+4]=k
                    timers[j+1]=deadline; timers[j+2]=k
                    out[#out+1]={value,data,id}
                    claimed=claimed+1
                else full=true end
            else full=take(id,entry)==false end
            if full then
                stop=true
                for j=i,#picks do
                    owners[j].unused=owners[j].unused+costs[j]
                    owners[j].kept=true
                end
                break
            end
            if claimed>count then
                spent=spent+taken
                clock=math.max(clock,starts[i])
                c.unused=c.unused+cost-taken
            else
                if not counts[i] then removed[#removed+1]=entry end
                c.unused=c.unused+cost
            end
        end
        if batch then flushLeases(batch) end
        eventState.bulk('ZREM',R,removed)
        eventState.bulk('HSET',S,records)
        eventState.bulk('ZADD',T,timers)
        -- Look further if only stale entries used the cost limit.
        if limited and claimed>had then stop=true end
    end
    -- A drained customer keeps its tag until the clock passes it, so it cannot skip the ones that wait.
    local busy=waiting()
    for _,c in ipairs(touched) do busy=busy or c.entry or c.kept end
    local drops,adds,rows,forget={},{},{},{}
    for _,c in ipairs(touched) do
        local tag=c.tag-c.unused
        local active=c.entry or c.kept
        if not active or tag~=c.start then
            local name=gid..'|'..c.key
            drops[#drops+1]=c.member
            if active or (busy and tag>clock) then
                local value=ts(tag)
                adds[#adds+1]=0; adds[#adds+1]=gid..(active and '|' or '}')..value..c.key
                rows[#rows+1]=name; rows[#rows+1]=(active and '' or 'p')..value
            else forget[#forget+1]=name end
        end
    end
    local limit=busy and 128 or 1000
    local old=call('ZRANGEBYLEX',ring,'['..gid..'}','('..gid..(busy and '}'..ts(clock+1) or '~'),'LIMIT',0,limit)
    for _,member in ipairs(old) do
        drops[#drops+1]=member
        forget[#forget+1]=gid..'|'..string.sub(member,#gid+18)
    end
    if not busy and #old<limit then forget[#forget+1]=gid
    elseif claimed>0 then rows[#rows+1]=gid; rows[#rows+1]=ts(clock) end
    eventState.bulk('ZREM',ring,drops)
    eventState.bulk('ZADD',ring,adds)
    eventState.bulk('HDEL',tags,forget)
    eventState.bulk('HSET',tags,rows)
    if claimed>0 then chargeClaim(gid,g,policy,spent)
    elseif short then return shortage(short)
    elseif unreadable then return err('compressed events require a decoder')
    elseif missing then return err('missing event body') end
    return out
    end)()
end
`;

// Deleting a subscription can leave tags behind. Drop those of any subscription that is gone.
export const fairForget = String.raw`
local ring,tags,from=idx(4),idx(5),'-'
for _=1,100 do
    local head=call('ZRANGEBYLEX',ring,from,'+','LIMIT',0,1)[1]
    if not head then break end
    local gid=string.match(head,'^%d+')
    if call('HEXISTS',C,'g:'..gid)==1 then from='('..gid..'~'
    else
        local old=call('ZRANGEBYLEX',ring,'['..gid..'|','('..gid..'~','LIMIT',0,1000)
        local fields={gid}
        for i,member in ipairs(old) do fields[i+1]=gid..'|'..string.sub(member,#gid+18) end
        call('ZREM',ring,unpack(old))
        call('HDEL',tags,unpack(fields))
    end
end
`;
