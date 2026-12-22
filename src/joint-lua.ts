import { MIN_HINT_LANES, PAGE_FRAMES } from './events.js';

// One claim per frame. Group receipts remain usable by ordinary ACK and retry paths.
export const jointLua = String.raw`
local timerDelta=0
local sub,byte,locate,match=string.sub,string.byte,string.find,string.match
-- Alias and policy snapshots live only for this script's atomic turn.
local independent=op=='e:pages'
local multi=(independent or p.coalesced or p.pages or (p.maxPages and p.maxPages>1) or (p.groups and #p.groups>=4))
    and redis.acl_check_cmd('HMGET',C,'x')
local aliases=multi and {}
local members=multi and op=='e:dispatch' and {}
-- Resolve each lane once, even when both delivery modes appear in one poll.
local function preload(routes,ack)
    local lanes,fields={},{}
    for _,route in ipairs(routes) do
        local lane=ack and route[1] or sub(route,2)
        if aliases[lane]==nil then
            aliases[lane]=false
            lanes[#lanes+1]=lane
            local pre='n:'..lane..':'
            for _,name in ipairs(p.groups) do fields[#fields+1]=pre..name end
            if members then fields[#fields+1]='a:'..lane end
        end
    end
    local raw=#fields>0 and call('HMGET',C,unpack(fields))
    local offset=0
    for _,lane in ipairs(lanes) do
        local ids,found={},true
        for i=1,#p.groups do
            ids[i]=raw[offset+i]
            if not ids[i] then found=false end
        end
        offset=offset+#p.groups
        if members then
            offset=offset+1
            members[lane]=raw[offset]
        end
        if found then aliases[lane]=ids end
    end
    if ack or p.limit==1 then return end
    -- The previous ACK can already have resolved some of these lanes.
    local keys,offsets={},{}
    for _,hint in ipairs(routes) do
        local ids=aliases[sub(hint,2)]
        if ids and not offsets[ids] then
            offsets[ids]=#keys
            for _,gid in ipairs(ids) do keys[#keys+1]='g:'..gid end
        elseif ids and members then
            ids.twin=true
        end
    end
    if #keys<=#p.groups then return end
    raw=call('HMGET',C,unpack(keys))
    for ids,start in pairs(offsets) do ids.raw={unpack(raw,start+1,start+#ids)} end
end
local function subscribers()
    if multi then
        if aliases[p.lane]==nil then preload({{p.lane}},true) end
        return aliases[p.lane]
    end
    local pre='n:'..p.lane..':'
    local ids={}
    for i,name in ipairs(p.groups) do
        ids[i]=call('HGET',C,pre..name)
        if not ids[i] then return end
    end
    return ids
end
local tag=p.seed and sub(p.seed,1,2)
-- One digest per call. The odd stride keeps 24-bit prefixes unique within the call.
-- rootMint is shared because a writer can build a second factory.
local function jointRoot()
    local m=rootMint
    if not m.tail then
        local h=redis.sha1hex(p.seed..':roots')
        m.base=tonumber(sub(h,1,6),16)
        m.tail='-'..sub(h,9,12)..'-8'..sub(h,14,16)..'-a'..sub(h,18,20)..'-'..sub(h,21,30)
        m.n=0
    end
    local n=m.n+1
    m.n=n
    return tag..string.format('%06x',(m.base+n*10368889)%16777216)..m.tail
end
local function ordered(ids)
    ids.order=ids.order or table.concat(ids,',')
    return ids.order
end
-- Share the worker and deadline only when the entire frame is claimed together.
local function sharedLease(ids,policies)
    if ids.lease~=nil then return ids.lease end
    ids.lease=false
    if p.coalesced or #ids<2 then return end
    local timeout=policies[1].ackTimeoutMs
    for i=2,#ids do
        if policies[i].ackTimeoutMs~=timeout then return end
    end
    ids.deadline=now+timeout
    local worker=p.worker and ',"worker":'..encode(p.worker) or ''
    ids.lease=',\n"lease":{"order":"'..ordered(ids)..'","due":'..ids.deadline..worker..',"roots":"'
    return ids.lease
end
local function grant(f,ids,policies,batch,entry,last,finish)
    local fields,ready,timers=batch.fields,batch.ready,batch.timers
    local base,start=#fields,#ready
    local suffix=not f.sparse and #ids>1 and sub(entry,#ids[1]+1)
    local deadline=ids.deadline or now+policies[1].ackTimeoutMs
    -- All frames in this turn use the same subscriber width.
    local roots=batch.roots
    local receipt
    for i=1,#ids do
        local gid,root=ids[i],jointRoot()
        if independent then receipt=root else roots[i]=root end
        fields[base+2*i-1]='r:'..root
        fields[base+2*i]=f.body
        local due=deadline
        if f.groups then
            due=now+policies[i].ackTimeoutMs
            if due<deadline then deadline=due end
            local worker=p.workers and p.workers[p.offset+i] or p.worker
            local a={root=root,due=due,worker=worker,joint=not independent and not p.coalesced and i or nil}
            if f.sparse then
                local v=f.groups[gid]
                a.first=last+1; a.n=finish-last
                addPart(f,v,a)
                v.last=finish
                sync(f,gid,v,last,batch)
            else f.groups[gid]=a end
        end
        if not f.sparse then
            ready[start+i]=i==1 and entry or gid..suffix
            if not f.clock then
                local t=#timers
                timers[t+1]=due; timers[t+2]=row(gid,f.body)
            end
        end
    end
    if not f.sparse then
        if f.clock then
            local t=#timers
            timers[t+1]=deadline; timers[t+2]=row(f.clock,f.body)
        end
        local count=finish-last
        batch.r=batch.r+(1-count)*#ids
        if not f.ex then batch.t=batch.t+count*#ids-(f.clock and 1 or #ids) end
    end
    return receipt or table.concat(roots,'',1,#ids),deadline
end
local function lease(f,ids,policies,limit,index,remaining,batch,softLimit,entry)
    if not f or f.separate or f.lane~=p.lane or (not independent and f.refs~=#ids) or (not not f.at)~=p.scheduled then return end
    if not atHead(f,ids[1],entry) then return end
    if index>1 and f.bytes and f.bytes>remaining then return false end
    local last=0
    for i,gid in ipairs(ids) do
        local v=f.groups[gid]
        if f.sparse then
            if not v or (i>1 and v.last~=last) or not v.key then return end
            last=v.last
        elseif v~='r' then return end
    end
    -- Avoid splitting a ready frame just to fill the last few slots of a page.
    if softLimit and index>1 and limit<f.n-last and not f.sparse then return false end
    local finish=math.min(last+limit,f.n)
    if f.sparse or finish<f.n or (f.latest and f.latest>now) then
        finish=lastDue(f,last,finish)
        if finish==last or (f.ex and expiry(f,last+1)<=now) then return end
        promote(f)
    elseif f.ex and f.ex<=now then return end
    -- The SDK assigns a fresh UUID to each immutable frame. Due order can interleave frames.
    local frame,reuse
    if p.cache and f.bin and finish-last<f.n then
        frame=prefix(f.lane,f.at)..(p.shardIndex or 0)..f.body..f.seq
        for _,key in ipairs(p.cache) do
            if key==frame then
                reuse=f.bytes and redis.acl_check_cmd('HEXISTS',B,f.body) and call('HEXISTS',B,f.body)==1
                break
            end
        end
    end
    local data=reuse or call('HGET',B,f.body)
    if not data then return end
    local size=f.bytes or bodySize(data,true)
    if index>1 and size>remaining then return false end
    if f.clock then splitClock(f,batch) end
    local receipt,deadline=grant(f,ids,policies,batch,entry,last,finish)
    local count,fields=finish-last,batch.fields
    if unclaimed then unclaimed[f]=nil end
    fields[#fields+1]='P:'..f.body
    fields[#fields+1]=packetBytes(f)
    if f.sparse and not independent and finish<f.n then
        -- All joint members advance together. Reuse the earliest unleased position.
        local due=dueAt(f,finish+1)
        if not batch.nextDue or due<batch.nextDue then batch.nextDue=due end
    end
    if independent then
        return packetRow(f,receipt,deadline,last+1,count,data),count,size
    end
    local meta={roots=receipt,frame=frame,first=last+1,count=count,kind=f.kind,at=f.at,ex=f.ex,
        ttl=f.ttl,map=f.map,times=f.times,due=deadline,bin=f.bin}
    if reuse then return {encode(meta)},count,size end
    return {encode(meta),data,f.ids,f.schedule or false},count,size
end
-- Consecutive lanes in one dispatch share the byte budget and receipt sequence.
local leased,frames=0,0
-- Identical policies can share a snapshot. Pending charges belong to each lane.
local snapshots=(independent and (p.scan or #p.routes>2) or members and p.maxPages>1) and {}
local function subscription(ids,raw,i)
    local value=raw[i]
    local snapshot=snapshots and snapshots[value]
    if not snapshot then
        local g=value and decode(value) or config('g:'..ids[i])
        if not g then return end
        local ok,source=activePolicy(g,value)
        if not ok then return end
        if not snapshots or not value then
            raw[i]=source
            return g
        end
        snapshot={policy=g,source=source}
        snapshots[value]=snapshot
    end
    return snapshot.policy
end
local function balance(ids,i,g)
    local snapshot=snapshots and snapshots[ids.raw[i]]
    if not snapshot then return chargedPolicy(g,ids.raw[i],ids.pending) end
    if snapshot.pending~=ids.pending then
        local used=g.used
        snapshot.raw=chargedPolicy(g,snapshot.source,ids.pending)
        snapshot.pending=ids.pending
        g.used=used
    end
    return snapshot.raw
end
local function saveLeases(batch)
    -- A partial ACK must persist even if the next claim skips its route.
    if unclaimed then
        batch.remove={}
        for f,plan in pairs(unclaimed) do
            if plan.ids then
                for _,gid in ipairs(plan.ids) do
                    local v=f.groups[gid]
                    sync(f,gid,v,v.last,batch)
                end
            else sync(f,plan.gid,plan.v,plan.v.last,batch) end
            batch.fields[#batch.fields+1]='P:'..f.body
            batch.fields[#batch.fields+1]=packetBytes(f)
        end
        unclaimed=nil
        if #batch.remove>0 then flushArgs('ZREM',T,batch.remove) end
    end
    flushLeases(batch)
    if #batch.subscriptions>0 then
        local updates={}
        for _,ids in ipairs(batch.subscriptions) do
            for i,g in ipairs(ids.policies) do
                if g.capacity then
                    updates[#updates+1]='g:'..ids[i]
                    ids.raw[i]=balance(ids,i,g)
                    updates[#updates+1]=ids.raw[i]
                end
            end
            -- A partial dispatch can flush before the other mode on this lane.
            ids.pending=nil
            ids.policies=nil
        end
        flushArgs('HSET',C,updates)
    end
end
local cutoff
local function dueHead(key,pre)
    local time=sub(key,#pre+1,#pre+16)
    if time<=cutoff then return true end
    if p.wake then p.wake=math.min(p.wake,tonumber(time)) end
    return false
end
-- Adjacent immediate and scheduled routes share a sorted range. Only reuse
-- the scheduled suffix when it contains a full page or reaches the end.
local function pairedHeads(ids,pre,count)
    local later=prefix(ids[1],true)
    local both=call('ZRANGEBYLEX',R,'['..pre,'['..later..(p.wake and '' or cutoff)..'~','LIMIT',0,2*count)
    if #both==0 then ids.later=both; return both end
    local first,second={},{}
    for _,key in ipairs(both) do
        if key>=later then
            if #second<count and (not p.wake or dueHead(key,later)) then second[#second+1]=key end
        elseif #first<count and dueHead(key,pre) then
            first[#first+1]=key
        end
    end
    if #both<2*count or #second==count then ids.later=second end
    return first
end
-- The two modes are adjacent in the index. Keep the first range even if
-- another subscription differs. A truncated suffix cannot prove absence.
local function twinHeads(ids,fetch)
    local gid=ids[1]
    local limit=math.max(3,fetch+1)
    local page=call('ZRANGEBYLEX',R,'['..gid..'|0|','['..gid..'|1|~','LIMIT',0,limit)
    local n=#page
    local split=n
    while split>0 and byte(page[split],#gid+2)==49 do split=split-1 end
    if split==n then return {[false]=page} end
    local heads={[false]={unpack(page,1,split)},[true]={unpack(page,split+1)},partial=n==limit}
    if heads.partial or split==0 then return heads end
    -- A complete, identical pair of lists needs no further head checks.
    for i=1,n do page[i]=sub(page[i],#gid+1) end
    for i=2,#ids do
        local id=ids[i]
        local other=call('ZRANGEBYLEX',R,'['..id..'|0|','['..id..'|1|~','LIMIT',0,n+1)
        if #other~=n or other[1]~=id..page[1] or other[n]~=id..page[n] then return heads end
        for j=2,n-1 do if sub(other[j],#id+1)~=page[j] then return heads end end
    end
    heads.aligned=true
    return heads
end
-- Remove future entries and keep the first wake-up time.
local function duePrefix(page,offset)
    local nextAt
    while #page>0 do
        local at=sub(page[#page],offset+1,offset+16)
        if at<=cutoff then break end
        nextAt=at
        page[#page]=nil
    end
    return nextAt
end
local function joint(sharedBatch,paired)
    needsCredit=false
    local ids=subscribers()
    if not ids then return -4 end
    local rows,policies,raw,pending=nil,ids.policies or {},ids.raw or {},ids.pending
    local budget=p.perRoute and math.min(p.perRoute,p.limit-leased) or (p.limit-leased)
    -- Short queues often drain in one page. Include future heads to prove emptiness.
    local complete=op=='e:dispatch'
    local future
    cutoff=cutoff or ts(now)
    -- Bound both packets and per-subscriber receipts across the entire request.
    local room=math.min(${PAGE_FRAMES},math.floor(512/#ids))-frames
    if room<=0 then return false end
    local fetch=p.coalesced and 2 or (op=='e:joint' and budget==1) and 1 or math.min(room,math.ceil(budget/64)+(independent and 1 or 4))
    if ids.twin==true then ids.twin=twinHeads(ids,fetch) end
    local cached=ids.twin and ids.twin[p.scheduled]
    -- The second hint may have a smaller budget after the first claim.
    if cached and p.scheduled and ids.twin.partial and #cached<fetch then cached=nil end
    local aligned=cached and ids.twin.aligned and #cached<=room
    local moreDue
    if aligned then
        rows=cached
        future=duePrefix(rows,#ids[1]+3)
    end
    for i=1,rows and 0 or #ids do
        local gid=ids[i]
        local pre=prefix(gid,p.scheduled)
        local count=(i==1 or p.coalesced) and fetch or (complete and #rows+1 or 1)
        local stop=complete and '~' or cutoff..'~'
        local page
        if i==1 and cached then
            page=cached
            if #page>count then
                moreDue=sub(page[count+1],#pre+1,#pre+16)<=cutoff
                for j=#page,count+1,-1 do page[j]=nil end
            end
        elseif paired then page=pairedHeads(ids,pre,count)
        elseif independent and (p.scan or ids.later) then
            page=p.scan and not p.scheduled and ids.first or ids.later
            for j=#page,count+1,-1 do page[j]=nil end
        else page=call('ZRANGEBYLEX',R,'['..pre,'['..pre..stop,'LIMIT',0,count) end
        -- A short frame may satisfy several independent reads only at the end of every due list.
        if p.coalesced and #page>1 then p.tail=false; page[2]=nil end
        if complete then
            -- A sorted page ending in a future head proves the due prefix is complete.
            local full=#page==count
            local nextAt=duePrefix(page,#pre)
            if nextAt and (not future or nextAt<future) then future=nextAt end
            complete=(not full or nextAt~=nil) and #page*#ids<=64 and (i==1 or #page==#rows)
        end
        if i==1 then rows=page
        elseif page[1]~=nil or rows[1]~=nil then
            if not page[1] or not rows[1] then return -4,false,now end
            local start=p.coalesced and #gid+1 or -37
            if sub(page[1],start)~=sub(rows[1],p.coalesced and #ids[1]+1 or -37) then return -4,false,now end
        end
    end
    if not rows[1] then return {},complete,tonumber(future) end
    local linked=independent and budgetLanes and budgetLanes[p.lane]
    if linked and linked.dry then return linked.dry end
    if multi and not ids.raw then
        for i,gid in ipairs(ids) do raw[i]='g:'..gid end
        raw=call('HMGET',C,unpack(raw))
    end
    for i,gid in ipairs(ids) do
        local g=policies[i] or subscription(ids,raw,i)
        if not g then return p.scan and {} or -4,false,now end
        -- Both modes share this balance. Encode the total only once per flush.
        local used=g.used
        if pending and g.capacity then g.used=plus(used,pending) end
        budget=available(g,budget)
        if pending then g.used=used end
        if budget==0 and (independent or g.exhausted) then
            if p.scan and (not needsCredit or not canBorrow(p.lane,1,g,pending)) then return {} end
            return -4,false,now
        end
        policies[i]=g
    end
    local shared=allowance(p.lane,budget*#ids)
    budget=math.floor(shared/#ids)
    if p.coalesced and budget==0 then return -4 end
    if budget==0 then
        if p.scan and (not needsCredit or not canBorrow(p.lane,1)) then
            if linked then linked.dry={} end
            return {}
        end
        if linked then linked.dry=-4 end
        if not independent and p.layout and not p.rebalanced and (needsCredit or shared>0)
            and canBorrow(p.lane,#ids) then return -7,false,now end
        return -4,false,now
    end
    -- Each ready member on the first group names a distinct packet.
    local batch=sharedBatch or leases()
    batch.nextDue=nil
    local out,claimed,remaining={},0,pageBytes
    local more=false
    -- Pages of 128+ never split a second frame. Pages of 64..127 split at most one,
    -- so later claims stay frame-aligned. Smaller pages split frames to fill the claim.
    local soft=not independent and p.limit>=128
    local splitOnce=not independent and p.limit>=64
    repeat
        local records=headers(rows,true,1)
        local before=#out
        for i,entry in ipairs(rows) do
            local key=sub(entry,-37)
            if byte(key)~=64 then break end
            local result,n,size
            local f=confirmed and confirmed[entry]
            local raw=records and records[i]
            if not f then
                raw=raw or call('HGET',S,'P:'..key)
                if not raw then break end
                result,n,size=packedLease(raw,entry,key,ids,policies,frames+before+i,remaining,budget-claimed,batch)
            end
            if p.coalesced and not result then return -4 end
            if result==nil then
                f=f or get('P:'..key,raw,false,independent and ids[1],p.lane,budget-claimed)
                result,n,size=lease(f,ids,policies,budget-claimed,frames+before+i,remaining,batch,
                    soft and budget==p.limit-leased,entry)
                if result and f.sparse and splitOnce then soft=true end
            end
            if result==false and claimed==0 then return false end
            if not result then break end
            out[before+i]=result
            remaining=remaining-size
            claimed=claimed+n
            if claimed==budget or remaining<=0 then break end
        end
        more=#out-before<#rows
        if more or aligned or #rows<fetch or claimed==budget or remaining<=0 then break end
        -- Fragmented packets can fill the index read long before the message limit.
        -- Continue after the last member, bounding extra work across all lanes.
        fetch=math.min(32,budget-claimed,room-#out,math.ceil((budget-claimed)*#out/claimed)+1)
        if fetch<=0 then break end
        moreDue=nil
        local stop='['..prefix(ids[1],p.scheduled)..cutoff..'~'
        rows=call('ZRANGEBYLEX',R,'('..rows[#rows],stop,'LIMIT',0,fetch)
    until #rows==0
    if claimed==0 then return -4,false,now end
    charge(p.lane,claimed*#ids)
    ids.policies,ids.raw=policies,raw
    if not pending then batch.subscriptions[#batch.subscriptions+1]=ids end
    ids.pending=(pending or 0)+claimed
    if not sharedBatch then saveLeases(batch) end
    pageBytes=remaining
    leased=leased+claimed
    frames=frames+#out
    -- An unclaimed head in this page is already due. No second index lookup is needed.
    if more or moreDue then return out,false,now end
    future=tonumber(future)
    if batch.nextDue and (not future or batch.nextDue<future) then future=batch.nextDue end
    return out,complete,future
end
-- One subscription, distinct (lane,mode) routes. Both modes share the same policy.
local function explicitPages()
    -- Resolve both halves of the turn together. Validate new routes before settling old ones.
    local names,lanes,fields={},{},{}
    local suffix=':'..p.groups[1]
    for _,hint in ipairs(p.routes) do
        local lane=sub(hint,2)
        if not aliases[lane] then
            lanes[#lanes+1]=lane
            names[#lanes]='n:'..lane..suffix
            aliases[lane]=#lanes
        end
    end
    if p.ids then
        for _,lane in ipairs(p.lanes) do
            if not aliases[lane] then
                names[#names+1]='n:'..lane..suffix
                aliases[lane]=#names
            end
        end
    end
    local ids=call('HMGET',C,unpack(names))
    for i=1,#lanes do
        if not ids[i] then return err('unknown consumer group') end
        fields[i]='g:'..ids[i]
    end
    local policies=call('HMGET',C,unpack(fields))
    if p.ids then
        for i,lane in ipairs(p.lanes) do names[i]=ids[aliases[lane]] end
    end
    for i,lane in ipairs(lanes) do
        if not policies[i] then return err('unknown consumer group') end
        aliases[lane]={ids[i],raw={policies[i]}}
    end
    if p.ids then
        local settled=settleMany(nil,names)
        if not settled then return -4 end
        if settled~=p.expected then return settled end
    end
end
-- A window shares the same charges, leases and byte budget as explicit routes.
local function claimPages(out,order)
    local paused=loadBudgets(p.routes)
    local batch=leases()
    for i,hint in ipairs(p.routes) do
        p.lane=sub(hint,2)
        p.scheduled=byte(hint)==49
        if not paused or not paused[p.lane] then
            local rows=joint(batch,not order and not p.scheduled and p.routes[i+1]=='1'..p.lane)
            if rows==false then pageBytes=0; break end
            if type(rows)=='number' or #rows>0 then out[#out+1]={order and order[i] or i,rows} end
            if pageBytes<=0 or leased==p.limit or #out==p.maxPages then break end
        end
    end
    if budgetWrites then saveBudgets() end
    saveLeases(batch)
    return paused
end
-- Only inspect the rest of the subscriptions after a window returned no work.
local function pausedSubscribers(ids,policies)
    for _,value in ipairs(policies) do
        if value and locate(value,'"paused":true',1,true) then
            local keys,lanes,skip={},{},{}
            for i,gid in ipairs(ids) do
                if gid then
                    keys[#keys+1]='g:'..gid
                    lanes[#keys]=p.scan[i]
                end
            end
            for i,raw in ipairs(call('HMGET',C,unpack(keys))) do
                if raw and locate(raw,'"paused":true',1,true) then skip[lanes[i]]=true end
            end
            return skip
        end
    end
end
-- Seek a bounded page once per active mode. A busy lane cannot hide its scheduled sibling.
local function scanPages()
    if #p.scan==0 or call('ZCARD',R)==0 then return {} end
    local lanes,mode=p.scan,p.scheduled
    -- A paused subset can itself be idle. The parent policy revision still gates reuse.
    if not p.ids and (p.denied or #lanes>=${MIN_HINT_LANES}) then p.wake=now+1000 end
    local start=math.floor(p.cursor/2)
    local suffix=':'..p.groups[1]
    -- After a productive turn, most scans fill the page budget in the first few lanes.
    local function resolve(first,last)
        local fields={}
        for i=first,last do fields[#fields+1]='n:'..lanes[i]..suffix end
        return call('HMGET',C,unpack(fields))
    end
    local narrow=p.ids and #lanes>=64 and start+16<=#lanes
    local ids=narrow and resolve(start+1,start+16) or resolve(1,#lanes)
    cutoff=ts(now)
    local function find(gid,scheduled,count)
        local pre=prefix(gid,scheduled)
        local rows=call('ZRANGEBYLEX',R,'['..pre,'['..pre..(p.wake and '' or cutoff)..'~','LIMIT',0,count)
        if p.wake then
            while #rows>0 and not dueHead(rows[#rows],pre) do rows[#rows]=nil end
        end
        return rows
    end
    local out={}
    local split=mode==nil and p.cursor%2==1
    local last=#lanes-(split and 0 or 1)
    local at,skip=0,nil
    while at<=last do
        local order,items,keys={},{},{}
        p.routes={}
        local fetch=math.ceil(math.min(p.perRoute,p.limit-leased)/64)+1
        repeat
            local index=(start+at)%#lanes+1
            if narrow and at==16 then ids=resolve(1,#lanes); narrow=false end
            local gid=ids[narrow and at+1 or index]
            if gid and not (skip and skip[lanes[index]]) then
                local lane=lanes[index]
                local item={gid}
                local immediate=mode~=true and not (split and at==0)
                local scheduled=mode~=false and not (split and at==last)
                if immediate then
                    item.first=scheduled and pairedHeads(item,prefix(gid,false),fetch) or find(gid,false,fetch)
                    if #item.first>0 then
                        p.routes[#p.routes+1]='0'..lane
                        order[#order+1]=index
                    end
                end
                if scheduled then
                    item.later=item.later or find(gid,true,fetch)
                    if #item.later>0 then
                        p.routes[#p.routes+1]='1'..lane
                        order[#order+1]=-index
                    end
                end
                if (item.first and #item.first>0) or (item.later and #item.later>0) then
                    p.wake=nil
                    aliases[lane]=item
                    items[#items+1]=item
                    keys[#keys+1]='g:'..gid
                end
            end
            at=at+1
        until at>last or #order>=p.maxPages-#out or (split and at==last and #keys>0)
        if #keys==0 then break end
        local policies=call('HMGET',C,unpack(keys))
        for i,item in ipairs(items) do item.raw={policies[i]} end
        local before=#out
        local blocked=claimPages(out,order)
        if #out==p.maxPages or leased==p.limit or pageBytes<=0 or frames>=${PAGE_FRAMES} then break end
        -- If a whole window is paused, skip blocked lanes before the next index seek.
        if not skip and #out==before and #lanes>=${MIN_HINT_LANES} and (last-at>=16 or at>last or #out==0) then
            if blocked then
                skip=at>last and blocked or loadBudgets(lanes,true)
            elseif not narrow then skip=pausedSubscribers(ids,policies) end
        end
        budgetRows,budgetLanes,budgetWrites,templates=nil,nil,nil,nil
    end
    -- A group or subscription pause suppresses both modes until a policy revision.
    if skip and not p.denied then
        local keep={}
        for i,lane in ipairs(lanes) do if not skip[lane] then keep[#keep+1]=i end end
        if #out==0 or #keep*2<=#lanes then return out,keep end
    end
    return out
end
local function readPages(sweep,reclaim,lanePrefixes)
    if p.scan then
        if p.ids then
            local settled=settlePages(p.groups[1])
            if settled~=p.expected then return settled end
        end
    else
        local refused=explicitPages()
        if refused then return refused end
    end
    -- Expiration can edit a sibling in the same packet.
    local limit=math.min(256,math.max(16,p.limit))
    local swept,more=sweep(limit)
    if more then
        local prefixes=p.scan and lanePrefixes(p.scan,p.groups[1]) or {}
        for i,hint in ipairs(p.scan and {} or p.routes) do
            prefixes[i]=prefix(aliases[sub(hint,2)][1],byte(hint)==49)
        end
        if reclaim(limit,prefixes) then swept=1 end
    end
    if swept>0 then confirmed=nil end
    if p.scan then
        local out,keep=scanPages()
        if more then p.wake=nil end
        -- An empty scan may not have reached a lease window.
        if unclaimed then saveLeases(leases()) end
        return out,keep
    end
    local out={}
    claimPages(out)
    return out
end
local function markRange(v,first,n)
    local last=first+n-1
    if first<=32 then
        v.lo=bit.bor(v.lo or 0,rangeMask(first,math.min(last,32)))
    end
    if last>32 then
        v.hi=bit.bor(v.hi or 0,rangeMask(math.max(first-32,1),last-32))
    end
end
-- An untouched whole joint lease needs only its receipt, routing and retention fields.
-- Literal whitespace separates fields from escaped worker and event strings.
local function whole(v,ids,n)
    local marker,count=byte(v,1,2)
    if count~=n or (marker~=33 and marker~=126) then return end
    local start=3+n*(marker==33 and 19 or 16)
    local head=ids.head
    if not head then
        head=wide..p.lane..'","refs":'..#ids..',\t"clock":"'
        ids.head=head
    end
    if sub(v,start,start+#head-1)~=head then return end
    local clock=match(v,'^(%d+)"',start+#head)
    local line=clock and locate(v,',\t',start+#head,true)
    if not line then return end
    local ref,grace=match(v,'^"ref":"([@#]%d+)","grace":(%d+),',line+2)
    if not ref then return end
    grace=tonumber(grace)
    local lease=locate(v,',\n"lease":',line+2,true)
    if not lease then return end
    local order,due=match(v,'^,\n"lease":{"order":"([%d,]+)","due":(%d+)[,}]',lease)
    if not due then return end
    return {lane=p.lane,refs=#ids,n=n,at=not locate(v,'"at":false',line+2,true),
        clock=clock,ref=ref,grace=grace,bin=true,ids=sub(v,3,2+n*16),
        lease={order=order,due=tonumber(due),roots=sub(v,-3-34*#ids,-4)}}
end
local function confirm(ids,token,key,batch,record)
    if not key or batch[key] then return 0 end
    local n=tonumber(sub(token,34*#ids+1))
    local f=record and rawIds and not edits and whole(record,ids,n) or get('P:'..key,record,true)
    if not f or f.lane~=p.lane or f.refs~=#ids or (p.scheduled~=nil and (not not f.at)~=p.scheduled)
        or (not f.sparse and f.n~=n) then return 0 end
    local first,parts
    if f.lease then
        local a=f.lease
        if a.order~=ordered(ids) or a.roots~=sub(token,1,34*#ids) or a.due<=now then return 0 end
    else
        parts=f.sparse and {}
        for i,gid in ipairs(ids) do
            local root=sub(token,34*i-33,34*i)
            local v=f.groups[gid]
            if type(v)~='table' then return 0 end
            local a=v
            if f.sparse then
                for _,part in ipairs(v.parts) do if part.root==root then a=part; break end end
                if a.n~=n or (first and a.first~=first) then return 0 end
                first=a.first
                parts[i]=a
                if overlaps(v,first,first+n-1) then return 0 end
                if v.special then
                    for j=first,first+n-1 do if special(v,j) then return 0 end end
                end
            end
            if a.root~=root or a.joint~=i or not a.due or a.due<=now then return 0 end
        end
    end
    if f.sparse then
        -- A one-item turn has already swept due timers. Commit the next lease and ACK together.
        -- Only a single receipt may defer its write. Several would share one deferred slot.
        local resume=op=='e:joint' and #p.pages==1 and #p.pages[1][3]==1
            and f.grace==0 and f.left>n and f.groups[ids[1]].key
        for i,gid in ipairs(ids) do
            local v=f.groups[gid]
            parts[i].due=nil; parts[i].worker=nil
            markRange(v,first,n)
            if not resume then sync(f,gid,v,v.last) end
        end
        if f.grace==0 then
            -- All recipients were checked above. Remove their dedup keys in one command.
            local keys={}
            for j=first,first+n-1 do keys[#keys+1]=packetField(f,pos(f,j)) end
            call('HDEL',S,unpack(keys))
            f.left=f.left-n
            markRange(f,first,n)
            f.released=true
        else
            for j=first,first+n-1 do retire(f,j) end
        end
        if resume then
            f.released=nil
            pruneParts(f)
            confirmed={[resume]=f}
            unclaimed={[f]={ids=ids}}
        else storeSparse(f) end
    else
        timerDelta=timerDelta+(f.clock and 1 or #ids)-n*#ids
        -- Repeated ACKs in another page of this turn cannot settle the same packet.
        batch[key]=f
        batch.bodies[#batch.bodies+1]=key
        if f.clock then
            batch.timers[#batch.timers+1]=row(f.clock,key)
            f.clock=nil
        else
            for _,gid in ipairs(ids) do batch.timers[#batch.timers+1]=row(gid,key) end
        end
        if f.grace>0 then
            f.body=key
            f.groups=f.groups or {}
            for i,gid in ipairs(ids) do f.groups[gid]='+'..sub(token,34*i-33,34*i) end
            f.lease=nil
            f.refs=0
            retain(f)
            local h=batch.history
            if not h then h={timers={},states={},extra=0}; batch.history=h end
            local j=#h.timers
            h.timers[j+1]=f.untilMs; h.timers[j+2]=key
            h.states[j+1]='P:'..key; h.states[j+2]=packetBytes(f)
            h.extra=h.extra+n-1
        end
    end
    return n
end
local function jointAck()
    local batch={bodies={},timers={}}
    local pages=p.pages or {{p.lane,p.scheduled,p.ids}}
    local keys,records,first,slots
    if (#pages>1 or #pages[1][3]>1) and redis.acl_check_cmd('HMGET',S,'x') then
        local roots={}
        for _,page in ipairs(pages) do
            for _,token in ipairs(page[3]) do roots[#roots+1]='r:'..sub(token,1,34) end
        end
        -- One poll can settle several lanes. Duplicate sparse packets must be reread.
        if #roots<=512 then
            keys=call('HMGET',S,unpack(roots))
            if not keys[1] and not p.ends then
                local live=false
                for i=2,#keys do if keys[i] then live=true; break end end
                if not live then return 0 end
            end
        end
    end
    if multi and #pages>1 then preload(pages,true) end
    local total,offset=0,0
    local counts=p.ends and {}
    for index,page in ipairs(pages) do
        p.lane,p.scheduled=page[1],page[2]
        if p.scheduled==cjson.null then p.scheduled=nil end
        local ids=subscribers()
        if ids then
            for i,token in ipairs(page[3]) do
                local key,record
                local pos=offset+i
                if keys then
                    key=keys[pos]
                    if not first or pos>=first+${PAGE_FRAMES} then
                        first=pos
                        records,slots=headers(keys,false,first)
                    end
                    -- Only the first range can use the snapshot. A partial ACK may change it.
                    local slot=slots and slots[key]
                    if slot then record=records[slot]; slots[key]=nil end
                else key=call('HGET',S,'r:'..sub(token,1,34)) end
                total=total+confirm(ids,token,key,batch,record)
            end
        end
        offset=offset+#page[3]
        if counts and p.ends[#counts+1]==index then
            counts[#counts+1]=total
            total=0
        end
    end
    if #batch.bodies>0 then
        flushArgs('ZREM',T,batch.timers)
        flushArgs('HDEL',B,batch.bodies)
        freed=call('HLEN',B)==0
        if batch.history then
            flushArgs('ZADD',H,batch.history.timers)
            flushArgs('HSET',S,batch.history.states)
            countExtra('history',batch.history.extra)
        elseif freed and call('ZCARD',H)==0 then
            -- The last body and last history record are gone. Reclaim the hash at once.
            if A then call('DEL',A) end
            call('DEL',S)
            freed=false
            return counts or total,true
        end
        local fields={}
        for _,key in ipairs(batch.bodies) do
            if batch[key].grace==0 then packetFields(fields,key,batch[key]) end
        end
        erasePackets(fields)
    end
    countExtra('timers',timerDelta)
    return counts or total
end
local function readJoint()
    if p.coalesced then
        -- Both modes share a quota snapshot. Commit only complete, aligned heads.
        preload(p.routes,false)
        loadBudgets(p.routes)
        if not budgetRows then return -4 end
        local out,batch={},leases()
        for i,hint in ipairs(p.routes) do
            p.lane=sub(hint,2)
            p.scheduled=byte(hint)==49
            p.offset=(i-1)*#p.groups
            p.tail=true
            local rows=joint(batch)
            if type(rows)~='table' or #rows>1 then return -4 end
            out[i]=rows[1] or {}
        end
        saveBudgets()
        saveLeases(batch)
        return out
    end
    if not p.pages then return joint() end
    -- A short ACK claims nothing. The ACK may name no mode, so restore the claim's route.
    local lane,scheduled=p.lane,p.scheduled
    local settled=jointAck()
    if settled~=(p.expected or 1) then return settled end
    p.lane,p.scheduled=lane,scheduled
    local result=joint()
    if unclaimed then saveLeases(leases()) end
    return result
end
`;
