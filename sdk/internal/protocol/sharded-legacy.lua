
local op,p=ARGV[1],cjson.decode(ARGV[2])
local call,encode,decode=redis.call,cjson.encode,cjson.decode

local stamp=call('TIME')
local now=tonumber(stamp[1])*1000+math.floor(tonumber(stamp[2])/1000)

if op=='m:due' then
    local expected=p.layout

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
local S,B,H,T,G,C,R,D,GT,L,LT,LB,LR,GL=unpack(KEYS)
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
-- Over maxmemory, Valkey refuses a script's first growing write but none after another write.
-- A no-op delete lets everything except publication run, so consumers can drain a full server.
if op~='e:publish' and op~='e:pack' and op~='l:put' and op~='e:restore' and op~='e:prime' then
    redis.pcall('HDEL',S,'')
end
local function body(i) return ARGV[(p.vector and 3 or 2)+i] end
local function idx(i) return KEYS[14+i] end
local F,J=KEYS[#KEYS-1],KEYS[#KEYS]
local singleRoute
local A=p.dispatch and KEYS[#KEYS-2]
local freed=false
local publishEpoch,verifiedLane

return (function()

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



-- During a simple edit, dispatch can still serve unrelated lanes.
local editing
local fairEnabled
local function bindings(lane)
    local value=call('HGET',G,'l'..lane)
    return value and decode(value) or {}
end
-- Synthetic budget fields are inaccessible through public group and quota keys.
local function fairField(parent,child)
    return parent..'\000'..child
end
-- Each fair parent on a lane needs exactly one child on that lane. Probe the lane's other
-- keys for child budgets so the cost follows the lane's keys, not the parent's child count.
local function fairFields(names,rows,indexed)
    local parents,probes={},{}
    for i,key in ipairs(names) do
        local raw=rows[indexed and key or i]
        if raw and string.find(raw,'"fair":',1,true) then
            parents[#parents+1]=key
            for _,other in ipairs(names) do
                if other~=key then probes[#probes+1]=fairField(key,string.sub(other,2)) end
            end
        end
    end
    local extra,values,per={},{},#names-1
    if #probes>0 then
        local found={}
        for i=1,#probes,512 do
            local page=call('HMGET',G,unpack(probes,i,math.min(#probes,i+511)))
            for j=1,#page do found[i+j-1]=page[j] end
        end
        for j=1,#parents do
            for i=(j-1)*per+1,j*per do
                if found[i] then
                    if extra[j] then return {'\000'},{false} end
                    extra[j],values[j]=probes[i],found[i]
                end
            end
            if not extra[j] then return {'\000'},{false} end
        end
    elseif #parents>0 then return {'\000'},{false} end
    return extra,values
end
-- Within one script, identical balances stay identical when every lane charges
-- the same keys. Keep one calculation and write the result to every key.
local function coalesce(names,rows,indexed)
    local first,copies,n={},nil,0
    for i,key in ipairs(names) do
        local raw=rows[indexed and key or i]
        local distinct=fairEnabled and (string.find(key,'\000',1,true) or (raw and string.find(raw,'"fair":',1,true)))
        local source=not distinct and raw and first[raw]
        if source then
            copies=copies or {}
            local keys=copies[source] or {}
            keys[#keys+1]=key
            copies[source]=keys
        else
            if raw and not distinct then first[raw]=key end
            n=n+1
            names[n]=key
            if not indexed then rows[n]=raw end
        end
    end
    if copies then
        for i=n+1,#names do names[i]=nil end
        rows.copies=copies
    end
end
-- One atomic poll can visit both modes of several lanes sharing the same quotas.
local budgetLanes,budgetRows,budgetWrites,templates
local function loadBudgets(hints,plain,linksOnly)
    local lanes,fields,rows={},{},{}
    for _,hint in ipairs(hints) do
        local lane=plain and hint or string.sub(hint,2)
        if not lanes[lane] then
            lanes[lane]=#fields+1
            fields[#fields+1]='l'..lane
        end
    end
    local marker=fairEnabled==nil and not linksOnly and op~='g:maintain' and #fields+1
    if marker then fields[marker]='#fair' end
    local links=call('HMGET',G,unpack(fields))
    if marker then fairEnabled=not not links[marker] end
    local lists={}
    fields={}
    for lane,index in pairs(lanes) do
        local raw=links[index] or ''
        local names=lists[raw]
        if not names then
            names=raw~='' and decode(raw) or {}
            if #names>512 then return end
            for i,name in ipairs(names) do
                local key='q'..name
                names[i]=key
                if not rows[key] then fields[#fields+1]=key; rows[key]=true end
            end
            -- Bound the total preload even when campaigns have disjoint policies.
            if #fields>1024 then return end
            lists[raw]=names
        end
        lanes[lane]=names
    end
    if linksOnly then return lanes end
    local paused=editing and rows[editing] and {[editing]=true}
    local budgetCount=#fields
    local hasFair
    if #fields>0 then
        local raw=call('HMGET',G,unpack(fields))
        for i,key in ipairs(fields) do
            local value=raw[i]
            rows[key]=value
            if fairEnabled and not hasFair and value and string.find(value,'"fair":',1,true) then hasFair=true end
            if (op=='e:dispatch' or p.scan) and value and string.find(value,'"state":"PAUSED"',1,true) then
                paused=paused or {}
                paused[key]=true
            end
        end
    end
    if hasFair and op~='g:maintain' then
        local count=0
        for _,names in pairs(lists) do
            local extra,values=fairFields(names,rows,true)
            for i,key in ipairs(extra) do
                names[#names+1]=key
                rows[key]=values[i]
            end
            count=count+#extra
            if count>1024 then return end
        end
    end
    if not plain and budgetCount>=8 and not paused then
        local raw,names=next(lists)
        if not next(lists,raw) then coalesce(names,rows,true) end
    end
    budgetLanes,budgetRows,budgetWrites=lanes,rows,{}
    templates=not plain and budgetCount>=8 and {}
    if paused then
        local skip={}
        for lane,names in pairs(lanes) do
            for _,key in ipairs(names) do
                if paused[key] then skip[lane]=true; break end
            end
        end
        return skip
    end
end
local function policies(lane,admission)
    local names=bindings(lane)
    local n=#names
    if n==0 then return names end
    for i=1,n do names[i]='q'..names[i] end
    local marker=admission and fairEnabled==nil and n+1
    if marker then names[marker]='#fair' end
    local rows
    if #names<=512 then rows=call('HMGET',G,unpack(names))
    else
        -- Bound the Lua stack even for very large dimension lists.
        rows={}
        for i=1,#names,512 do
            local page=call('HMGET',G,unpack(names,i,math.min(#names,i+511)))
            for j=1,#page do rows[i+j-1]=page[j] end
        end
    end
    if marker then
        fairEnabled=not not rows[marker]
        names[marker],rows[marker]=nil,nil
    end
    if admission and fairEnabled then
        local extra,values=fairFields(names,rows,false)
        for i,key in ipairs(extra) do names[n+i],rows[n+i]=key,values[i] end
    end
    return names,rows
end
-- A lane edit clears its permit. Closing a group invalidates every permit in O(1).
local function canPublish(lane)
    if verifiedLane==lane then return true end
    -- Standalone edits replace #policy. Rebinding a lane also clears its permit.
    if not p.layout and not publishEpoch and redis.acl_check_cmd('HMGET',G,'x') then
        local stamp,permit=unpack(call('HMGET',G,'#policy','o'..lane))
        if stamp and permit==stamp then return true end
        if stamp and redis.acl_check_cmd('HSET',G,'x','x') then publishEpoch=stamp end
    end
    local names,rows=policies(lane)
    for i=1,#names do
        local value=rows[i]
        if not value then return false end
        -- Only flat policy records can use this state check.
        if not string.find(value,'"state":"ACTIVE"',1,true)
            and not string.find(value,'"state":"PAUSED"',1,true) then
            local state=decode(value).state
            if state and state~='ACTIVE' and state~='PAUSED' then return false end
        end
    end
    if publishEpoch and #names>0 and not p.validateOnly then call('HSET',G,'o'..lane,publishEpoch) end
    return true
end


-- Store unsigned counts as decimal strings. Only the low nine digits and
-- a bounded request ever enter Lua arithmetic together.
local function parts(v)
    if #v<=9 then return 0,tonumber(v) end
    return tonumber(string.sub(v,1,-10)),tonumber(string.sub(v,-9))
end
local function plus(v,n)
    if #v<=9 then return tostring(tonumber(v)+n) end
    local hi,lo=parts(v)
    lo=lo+n
    if lo>=1000000000 then hi=hi+1; lo=lo-1000000000 end
    if lo<0 then hi=hi-1; lo=lo+1000000000 end
    if hi==0 then return tostring(lo) end
    return string.format('%.0f%09d',hi,lo)
end
local function spare(capacity,used,limit)
    if not capacity then return limit end
    -- Canonical decimal strings compare exactly even beyond the safe integer range.
    if limit==1 then return (#capacity>#used or (#capacity==#used and capacity>used)) and 1 or 0 end
    if #capacity<=9 and #used<=9 then
        local left=tonumber(capacity)-tonumber(used)
        if left<=0 then return 0 end
        return left<limit and left or limit
    end
    local ch,cl=parts(capacity)
    local uh,ul=parts(used)
    if ch>uh+1 then return limit end
    if ch<uh then return 0 end
    return math.min(limit,math.max(0,(ch-uh)*1000000000+cl-ul))
end
local function window(q)
    local width=q.seconds*1000
    return now-now%width
end
local function divide(v,n)
    local hi,lo=parts(v)
    local head=math.floor(hi/n)
    local tail=(hi-head*n)*1000000000+lo
    local part=math.floor(tail/n)
    local share=head==0 and tostring(part) or string.format('%.0f%09d',head,part)
    return share,tail-part*n
end
local function fairCapacity(q,start)
    local first=math.floor(start/(q.seconds*1000))%q.fairCount*q.fairExtra
    return (q.fairRank-first)%q.fairCount<q.fairExtra and plus(q.fairBase,1) or q.fairBase
end
local function roll(q,start)
    q.start=start; q.used='0'; q.reserve=0
    q.credit=nil; q.exhausted=nil; q.growth=nil; q.jointMax=nil
    if q.fairBase then
        q.capacity=fairCapacity(q,start)
        if q.fairShards then
            local share,extra=divide(q.capacity,q.fairShards)
            q.slice=q.fairShard<extra and plus(share,1) or share
        end
    end
end

local needsCredit=false
local function available(q,requested)
    local n=spare(q.credit or q.slice or q.capacity,q.used,requested)
    if n==0 and requested>0 and q.slice and q.capacity~='0' and not q.exhausted then needsCredit=true end
    return n
end
-- Discovery is read-only. A depleted shard may still borrow from its peers.
local function eligible(q,spent)
    if q.paused or (q.state and q.state~='ACTIVE' and q.state~='DRAINING') then return false end
    if q.capacity and q.hold and now<q.hold then return false end
    local start=window(q)
    if q.start and q.start>start then return false end
    if not q.capacity then return true end
    local current=start==q.start
    if current and q.jointMax==0 then return false end
    local cap=current and q.exhausted and (q.credit or q.slice)
        or (not current and q.fairBase and fairCapacity(q,start)) or q.capacity
    return spare(cap,current and q.used or '0',spent+1)>spent
end
-- Only a short joint claim needs the global bound. Independent readers can spend the remainder.
local function canBorrow(lane,width,subscriber,pending)
    if subscriber and not eligible(subscriber,pending or 0) then return false end
    local names,rows
    if p.scan and budgetRows then names,rows=budgetLanes[lane],budgetRows
    else names,rows=policies(lane,true) end
    for i,key in ipairs(names) do
        local raw=rows[rows==budgetRows and key or i]
        local q
        if type(raw)=='table' then
            -- A compact row only holds its shard slice. Restore the total with this turn's charges.
            q=raw.prefix and decode(raw.prefix..plus(raw.used,raw.delta)..'"}') or raw
        else q=raw and decode(raw) end
        if not q or (p.scan and not eligible(q,0)) then return false end
        if q and q.capacity then
            local start=window(q)
            local current=q.start==start
            if current and (q.exhausted or (q.jointMax and q.jointMax<width)) then return false end
            local cap=not current and q.fairBase and fairCapacity(q,start) or q.capacity
            if spare(cap,current and q.used or '0',width)<width then return false end
        end
    end
    return true
end
-- A single exhausted dimension blocks borrowing for the whole lane.
local function blocked(names,rows,first)
    for j=first,#names do
        local value=rows[budgetRows and names[j] or j]
        if type(value)=='table' then
            -- Cached policies have already rolled into this poll's window.
            if value.exhausted then return true end
        elseif value and string.find(value,'"exhausted":true',1,true) then
            local q=decode(value)
            if q.start==window(q) then return true end
        end
    end
    return false
end
local function readBudget(value)
    local pattern=p.layout
        and '^{"capacity":"%d+","slice":"(%d+)","state":"ACTIVE","seconds":(%d+),"delay":%d+,"start":(%d+),"used":"()(%d+)"}$'
        or '^{"capacity":"(%d+)","state":"ACTIVE","seconds":(%d+),"delay":%d+,"start":(%d+),"used":"()(%d+)"}$'
    local capacity,seconds,start,pos,used=string.match(value,pattern)
    if pos and now>=tonumber(start) and now<tonumber(start)+1000*tonumber(seconds) then
        return {prefix=string.sub(value,1,pos-1),used=used,capacity=capacity,slice=p.layout and capacity}
    end
    local q=decode(value)
    if (q.state and q.state~='ACTIVE' and q.state~='DRAINING')
        or (q.capacity and q.hold and q.hold>now) then return end
    start=window(q)
    if q.start and q.start>start then return end
    if q.start~=start then roll(q,start) end
    if not q.credit and not q.exhausted and not q.jointMax and q.state=='ACTIVE' and q.capacity and q.delay and q.reserve==0 and
        not (q.quantum or q.hold or q.cursor or q.waking or q.paused or q.fair) then
        local slice=q.slice and ',"slice":"'..q.slice..'"' or ''
        q.prefix='{"capacity":"'..q.capacity..'"'..slice..',"state":"ACTIVE","seconds":'..q.seconds..
            ',"delay":'..q.delay..',"start":'..start..',"used":"'
    end
    return q
end
local admitted,fields,policiesToCharge
local function allowance(lane,requested)
    admitted=nil
    if requested<=0 and not needsCredit then return 0 end
    -- A poll shares mutable rows by name. Single-lane requests use a dense array.
    local names,rows
    if budgetRows then names,rows=budgetLanes[lane],budgetRows
    else
        names,rows=policies(lane,true)
        -- A single hint or an oversized preload falls back to a direct read.
        if editing then
            for _,key in ipairs(names) do
                if key==editing then needsCredit=false; return 0 end
            end
        end
        if #names>=8 then coalesce(names,rows,false)
        elseif requested>0 and op=='e:claim' and #names>1 and rows[1] and rows[1]==rows[2]
            and (not fairEnabled or not string.find(rows[1],'"fair":',1,true)) then
            -- Small identical policies need one check. Each key still receives its own charge.
            local same=true
            for i=3,#names do if rows[i]~=rows[1] then same=false; break end end
            if same then
                local q=readBudget(rows[1])
                if not q then return 0 end
                requested=available(q,requested)
                if requested==0 then return 0 end
                rows.uniform=q
                admitted,fields,policiesToCharge=lane,names,rows
                return requested
            end
        end
    end
    if requested<=0 then
        needsCredit=not blocked(names,rows,1)
        return 0
    end
    for i=1,#names do
        local index=budgetRows and names[i] or i
        local q=rows[index]
        if not q then return 0 end
        if not budgetRows or type(q)=='string' then
            -- Equal starting balances share decoding, never the charges made on a lane.
            local snapshot=templates and templates[q]
            if snapshot then
                q={prefix=snapshot.prefix,left=snapshot.initial,delta=0,used=snapshot.used,source=snapshot}
            else
                local raw=q
                q=readBudget(raw)
                if not q then return 0 end
                -- A standalone reservation advances once per consumer.
                if p.coalesced and not p.layout and #names==1 and (q.quantum or 0)>0 then return 0 end
                if budgetRows and q.prefix then
                    q.left=spare(q.slice or q.capacity,q.used,p.limit*#p.groups)
                    q.delta=0
                    if templates then q.initial=q.left; templates[raw]=q end
                end
            end
            rows[index]=q
        end
        if budgetRows and q.prefix then
            if q.left<requested then requested=q.left end
            if requested==0 and p.layout then needsCredit=true end
        else requested=available(q,requested) end
        if requested<=0 then
            if needsCredit and op~='e:pages' and blocked(names,rows,i+1) then needsCredit=false end
            return 0
        end
    end
    admitted,fields,policiesToCharge=lane,names,rows
    return requested
end
local function writeCharges(rows,updates)
    if rows.copies then
        for i=1,#updates,2 do
            local keys=rows.copies[updates[i]]
            if keys then
                for _,key in ipairs(keys) do
                    updates[#updates+1]=key
                    updates[#updates+1]=updates[i+1]
                end
            end
        end
    end
    for i=1,#updates,1024 do
        call('HSET',G,unpack(updates,i,math.min(#updates,i+1023)))
    end
end
local function debit(q,count,quantum)
    local reserved=q.reserve or 0
    if quantum and quantum>0 and reserved<count then
        reserved=spare(q.capacity,q.used,math.max(quantum,count))
    end
    q.reserve=reserved>count and reserved-count or 0
    q.used=plus(q.used,count)
end
local function charge(lane,count)
    if count<=0 then return end
    if admitted~=lane then
        assert(allowance(lane,count)==count,'Missing group allowance')
    end
    admitted=nil
    local n=#fields
    if n==0 then return end
    if policiesToCharge.uniform then
        local q=policiesToCharge.uniform
        local value
        if q.prefix then value=q.prefix..plus(q.used,count)..'"}'
        else debit(q,count); value=encode(q) end
        if n==3 then call('HSET',G,fields[1],value,fields[2],value,fields[3],value); return end
        if n==2 then call('HSET',G,fields[1],value,fields[2],value); return end
        -- Expand names into field/value pairs in place.
        for i=n,1,-1 do
            fields[2*i]=value
            fields[2*i-1]=fields[i]
        end
        call('HSET',G,unpack(fields))
        return
    end
    local updates=not budgetRows and {}
    for i=1,n do
        local name=fields[i]
        local q=policiesToCharge[budgetRows and name or i]
        if budgetRows then budgetWrites[name]=q else updates[2*i-1]=name end
        if q.prefix then
            if budgetRows then
                q.left=q.left-count
                q.delta=q.delta+count
            else updates[2*i]=q.prefix..plus(q.used,count)..'"}' end
        else
            debit(q,count,not p.layout and n==1 and not policiesToCharge.copies and q.quantum)
            if updates then updates[2*i]=encode(q) end
        end
    end
    if updates then writeCharges(policiesToCharge,updates) end
end
local function saveBudgets()
    local updates={}
    for name,q in pairs(budgetWrites) do
        updates[#updates+1]=name
        if q.prefix then
            local source=q.source or q
            if q.delta~=source.spent then
                source.value=q.prefix..plus(q.used,q.delta)..'"}'
                source.spent=q.delta
            end
            updates[#updates+1]=source.value
        else updates[#updates+1]=encode(q) end
    end
    writeCharges(budgetRows,updates)
end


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



local function retentionBlocked(t)
    local ok=redis.acl_check_cmd
    if not (ok('HSET',G,'x','x') and ok('HDEL',G,'x') and ok('ZADD',GL,0,'x') and ok('ZREM',GL,'x')) then
        return 'NOPERM retention configuration required'
    end
    local index=redis.pcall('ZCARD',GL)
    if type(index)=='table' then return index.err end
    if t.key then
        local raw=call('HGET',G,'q'..t.key)
        if not raw or not decode(raw).state then return 'ERR Unknown retention group' end
    elseif t.name then
        local gid=call('HGET',C,'n:'..t.lane..':'..t.name)
        if not gid then return 'ERR Unknown retention subscription' end
        return nil,gid
    end
end


local function consumerField(a,name)
    local id=call('HGET',C,'n:'..a.lane..':'..(name or a.name))
    return id and 'g:'..id
end
-- Gate zero fences a cross-hash payment until its exact values are installed.
local function pay(plan)
    if plan.layout~=p.layout then error('shard topology mismatch') end
    if #plan.consumers>0 then
        call('HSET',C,unpack(plan.consumers))
    end
    -- The final pair opens the gate. Keep large policy sets below the Lua stack limit.
    for first=1,#plan.groups,1024 do
        call('HSET',G,unpack(plan.groups,first,math.min(first+1023,#plan.groups)))
    end
    call('HDEL',G,'#redo')
end
local gate
if op=='e:publish' or op=='e:pack' or op=='l:put' then
    local fields=call('HMGET',G,'#gate','#publishEpoch','o'..p.lane)
    gate=fields[1]
    publishEpoch=fields[2] or '0'
    if fields[3]==publishEpoch then verifiedLane=p.lane end
else gate=call('HGET',G,'#gate') end
if gate=='0' then
    if op=='e:joint' and p.coalesced then return -4 end
    pay(decode(call('HGET',G,'#redo')))
    gate=p.layout
end
if not gate then return redis.error_reply('ERR missing shard configuration') end
if gate~=p.layout and not tonumber(gate) then return redis.error_reply('ERR shard topology mismatch') end
if op=='m:begin' then
    local rev,request,ticket,empty,previous=unpack(call('HMGET',G,'#seq','#request','#transfer','#empty','#transferSeq'))
    if not request then
        if not p.request then return false end
        if not redis.acl_check_cmd('HDEL',G,'#request') then
            return redis.error_reply('ERR Shard recovery permissions required')
        end
        request=p.request
        local seq=tonumber(p.borrow and (previous or 0) or (rev or 0))+1
        if seq>=9007199254740992 then return redis.error_reply('ERR revision exhausted') end
        local nextRev=string.format('%.0f',seq)
        if p.borrow then
            ticket=nextRev
            call('HSET',G,'#transferSeq',ticket,'#transfer',ticket,'#request',request)
        else
            rev=nextRev
            if empty then call('HDEL',G,'#empty'); empty=false end
            call('HSET',G,'#seq',rev,'#request',request,'#helpAfter',now+3)
        end
    elseif p.passive and not ticket then
        -- Give one client a short head start. The gate still decides every retry.
        local left=tonumber(call('HGET',G,'#helpAfter') or 0)-now
        if left>0 and left<=3 then return left end
        call('HSET',G,'#helpAfter',now+3)
    end
    return {rev or '0',request,ticket,empty}
end
if op=='m:finish' then
    local active=call('HGET',G,'#transfer')
    if active then
        if active==p.ticket then
            if p.empty then call('HSET',G,'#empty',p.empty) end
            call('HDEL',G,'#request','#transfer')
        end
    elseif p.rev and call('HGET',G,'#seq')==p.rev then
        if gate==p.rev then
            if not redis.acl_check_cmd('HDEL',G,'#snapshot','#request') then
                return redis.error_reply('ERR Shard recovery permissions required')
            end
            call('HSET',G,'#gate',p.layout,'#done',p.rev)
            call('HDEL',G,'#snapshot','#request')
        else call('HDEL',G,'#request') end
    end
    return 1
end
-- Another client finished this edit, and a later edit replaced its reply. Answer from the settings in force:
-- done if they still match, the usual conflict for a declaration, otherwise lost to the later edit.
if op=='m:check' then
    local function same(a,b) return (a or cjson.null)==(b or cjson.null) end

local function consumerConflict(g,filters,config)
    for _,f in ipairs({'ackTimeoutMs','maxRetries','retryDelayMs','retryMaxMs','required','capacity','seconds'}) do
        if g[f]~=config[f] then return 'ERR consumer group already has another policy' end
    end
    if encode(filters)~=encode(config.filters) then return 'ERR consumer group already has other filters' end
end

    local function consumer(op,a)
        local gid=call('HGET',C,'n:'..a.lane..':'..a.name)
        if op=='g:deleteConsumer' then return not gid and 'true' end
        local q=gid and decode(call('HGET',C,'g:'..gid))
        if not q then return end
        local filters=q.filters or decode(call('HGET',C,'f:'..gid))
        if op=='e:create' then
            local conflict=consumerConflict(q,filters,a.config)
            return conflict and '!'..conflict or gid
        end
        return (op=='e:pause' and same(q.paused,a.paused) or op=='e:filters' and encode(filters)==encode(a.filters)
            or op=='e:rate' and same(q.capacity,a.capacity) and q.seconds==a.seconds) and '1'
    end
    local function lane(op,a)
        local declared=op=='g:lane' and call('HEXISTS',G,'l'..a.lane)==1
        local have,want={},{}
        for _,k in ipairs(bindings(a.lane)) do
            local group=decode(call('HGET',G,'q'..k)).state
            if op=='g:lane' or (op=='g:groups' and group) or (op=='g:quotas' and not group) or k==a.key then have[k]=true end
        end
        if op=='g:attach' then want[a.key]=true end
        for _,k in ipairs(a.keys or {}) do want[k]=true end
        local match=op~='g:lane' or declared
        for k in pairs(have) do match=match and want[k] end
        for k in pairs(want) do match=match and have[k] end
        return match and 'true' or declared and '!ERR Conflicting lane configuration'
    end
    local function policy(op,a)
        local raw=call('HGET',G,'q'..a.key)
        if op=='g:delete' or op=='g:deleteQuota' then return not raw and 'true' end
        local q=raw and decode(raw)
        if not q then return end
        local rate=same(q.capacity,a.capacity) and q.seconds==a.seconds
        if op=='g:create' or op=='g:quota' then
            return not rate and '!ERR Conflicting quota policy' or (op=='g:quota' or q.state) and 'true'
        end
        if op=='g:fair' then
            local digest=a.children~=cjson.null and redis.sha1hex(encode(a.children))
            return same(type(q.fair)=='table' and redis.sha1hex(encode(q.fair)) or q.fair,digest) and 'true'
        end
        return (op=='g:rate' and rate and (not a.resume or q.state=='ACTIVE') or op=='g:state' and q.state==a.state
            or op=='g:delay' and same(q.delay,a.afterSeconds) or op=='g:scale' and same(q.quantum,a.quantum)) and 'true'
    end
    local function retention(op,a)
        local raw=call('HGET',G,'#retention:'..a.policy.id)
        local t,next=raw and decode(raw),a.policy
        if next.action=='keep' then return not t and 'true' end
        return t and t.action==next.action and same(t.afterMs,next.afterMs) and same(t.duration,next.duration) and 'true'
    end
    local function check(op,a)
        local held=a.policy and retention or a.name and consumer or a.lane and lane or policy
        return held(op,a) or '!Concurrent policy change completed. Read current settings.'
    end
    if not p.params.items then return check(p.op,p.params) end
    local out={}
    for i,item in ipairs(p.params.items) do out[i]=check(item.op,item.params) end
    return encode(out)
end
if p.ticket then
    local previous=call('HGET',G,'#ticket')
    if gate~=p.layout or (call('HGET',G,'#done') or '0')~=p.epoch then return -9 end
    if previous and (#previous>#p.ticket or (#previous==#p.ticket and previous>p.ticket)) then return -9 end
    if previous==p.ticket then
        if op=='m:quote' then return call('HGET',G,'#quote') end
        local paid=call('HGET',G,'#paid')
        if paid and paid~='' then return paid end
    end
    local blocked=syncSingle()
    if blocked~=nil then return blocked end

-- Store unsigned counts as decimal strings. Only the low nine digits and
-- a bounded request ever enter Lua arithmetic together.
local function parts(v)
    if #v<=9 then return 0,tonumber(v) end
    return tonumber(string.sub(v,1,-10)),tonumber(string.sub(v,-9))
end
local function plus(v,n)
    if #v<=9 then return tostring(tonumber(v)+n) end
    local hi,lo=parts(v)
    lo=lo+n
    if lo>=1000000000 then hi=hi+1; lo=lo-1000000000 end
    if lo<0 then hi=hi-1; lo=lo+1000000000 end
    if hi==0 then return tostring(lo) end
    return string.format('%.0f%09d',hi,lo)
end
local function spare(capacity,used,limit)
    if not capacity then return limit end
    -- Canonical decimal strings compare exactly even beyond the safe integer range.
    if limit==1 then return (#capacity>#used or (#capacity==#used and capacity>used)) and 1 or 0 end
    if #capacity<=9 and #used<=9 then
        local left=tonumber(capacity)-tonumber(used)
        if left<=0 then return 0 end
        return left<limit and left or limit
    end
    local ch,cl=parts(capacity)
    local uh,ul=parts(used)
    if ch>uh+1 then return limit end
    if ch<uh then return 0 end
    return math.min(limit,math.max(0,(ch-uh)*1000000000+cl-ul))
end
local function window(q)
    local width=q.seconds*1000
    return now-now%width
end
local function divide(v,n)
    local hi,lo=parts(v)
    local head=math.floor(hi/n)
    local tail=(hi-head*n)*1000000000+lo
    local part=math.floor(tail/n)
    local share=head==0 and tostring(part) or string.format('%.0f%09d',head,part)
    return share,tail-part*n
end
local function fairCapacity(q,start)
    local first=math.floor(start/(q.seconds*1000))%q.fairCount*q.fairExtra
    return (q.fairRank-first)%q.fairCount<q.fairExtra and plus(q.fairBase,1) or q.fairBase
end
local function roll(q,start)
    q.start=start; q.used='0'; q.reserve=0
    q.credit=nil; q.exhausted=nil; q.growth=nil; q.jointMax=nil
    if q.fairBase then
        q.capacity=fairCapacity(q,start)
        if q.fairShards then
            local share,extra=divide(q.capacity,q.fairShards)
            q.slice=q.fairShard<extra and plus(share,1) or share
        end
    end
end

    if op=='m:quote' then
        -- Persist a single plan so recovery follows exactly the same donor order.
        local empty=p.empty and decode(p.empty)
        local needs={}
        local donor=tonumber(call('HGET',G,'#donor'))
        -- Size a loan from due packed heads, never from future reservations.
        local owner=p.name and consumerField(p)
        local demand
        local function burst()
            if demand then return demand end
            demand=0
            if owner and p.scheduled~=nil and p.required>1 and p.chunk>p.required
                and redis.acl_check_cmd('ZRANGEBYLEX',R,'-','+') then
                local start='['..string.sub(owner,3)..(p.scheduled and '|1|' or '|0|')
                local stop=start..string.format('%016.0f',now)..'~'
                local count=math.min(16,math.ceil(p.chunk/p.required))
                for _,head in ipairs(call('ZRANGEBYLEX',R,start,stop,'LIMIT',0,count)) do
                    if string.byte(head,-37)~=64 then break end
                    demand=demand+math.min(p.required,64)
                end
            end
            return demand
        end
        local function add(key,consumer,raw)
            local store=consumer and C or G
            if raw==nil then raw=key and call('HGET',store,key) end
            if not raw then return false end
            local q=decode(raw)
            if q.paused or (q.state and q.state~='ACTIVE' and q.state~='DRAINING') then return false end
            if not q.capacity then return true end
            local start=window(q)
            if (q.start and q.start>start) or (q.hold and q.hold>now) then return false end
            if q.start~=start then roll(q,start) end
            if q.exhausted or q.capacity=='0' then return false end
            if empty and empty.key==key and empty.consumer==consumer and empty.start==start then
                q.exhausted=true
                call('HSET',store,key,encode(q))
                return false
            end
            -- Subscribers spend once per original. Shared limits count every delivery.
            local width=not consumer and p.groups and #p.groups or 1
            local required=p.required*width
            local left=spare(q.credit or q.slice,q.used,required)
            if left<required then
                local limit=q.quantum and q.quantum>0 and q.quantum or p.chunk
                local initial=0
                -- A busy shared limit can drain across many lanes before one route builds a backlog.
                if not consumer and not q.growth and required>1 and limit>required and left==0 then
                    local lanes=tonumber(call('HGET',G,'n'..string.sub(key,2)) or '0')
                    if lanes>=8 then
                        local spent=math.min(spare(q.slice,'0',8*limit),spare(q.used,'0',8*limit))
                        initial=math.min(required*lanes,math.floor(spent/8))
                    end
                end
                local units=math.min(limit,math.max(required-left,q.growth or initial,burst()-left))
                needs[#needs+1]={key=key,consumer=consumer,start=start,units=units,more=left+units<width or nil}
                if tonumber(q.capacity)<p.size then
                    if string.sub(p.layout,1,3)=='v2-' then
                        local name=consumer and ('n:'..p.lane..':'..q.name) or key
                        local offset=tonumber(string.sub(redis.sha1hex(name),1,8),16)
                        donor=(offset+p.shardIndex%tonumber(q.capacity))%p.size
                    elseif not donor then donor=p.shardIndex%tonumber(q.capacity) end
                end
            end
            return true
        end
        local ok=not p.name or add(owner,true)
        if p.groups then
            for _,name in ipairs(p.groups) do
                if not add(consumerField(p,name),true) then ok=false; break end
            end
        end
        if ok then
            local names,rows=policies(p.lane,true)
            for i,key in ipairs(names) do if not add(key,false,rows[i]) then ok=false; break end end
        end
        local quote=ok and #needs>0 and encode({needs=needs,donor=donor}) or '{}'
        call('HSET',G,'#ticket',p.ticket,'#quote',quote,'#paid','')
        return quote
    end
    -- Commit counters and replay data in one script. Expired permits never roll forward.
    if p.receive and previous~=p.ticket then return redis.error_reply('ERR missing credit request') end
    local result={}
    local drained=not p.receive
    local groups,consumers={},{}
    for i,item in ipairs(p.items) do
        local store=item.consumer and C or G
        local q=decode(call('HGET',store,item.key))
        if window(q)~=item.start or (q.start and q.start>item.start) then
            if not p.receive then result[i]=-1 end
        else
            if q.start~=item.start then roll(q,item.start) end
            local credit=q.credit or q.slice
            if p.receive then
                if item.units>0 then
                    q.credit=plus(credit,item.units)
                    q.growth=math.min(65536,2*item.units)
                    q.exhausted=nil
                end
                if item.empty then
                    local left=spare(q.credit or credit,q.used,16)
                    if left==0 then
                        q.exhausted=true
                        result.empty={key=item.key,consumer=item.consumer,start=item.start}
                    elseif not item.consumer and left<16 then
                        q.jointMax=left
                    end
                end
            else
                result[i]=spare(credit,q.used,item.units)
                if result[i]>0 then q.credit=plus(credit,-result[i]) end
                if (q.credit or credit)~=q.used then drained=false end
            end
            if (p.receive and (item.units>0 or item.empty)) or (not p.receive and result[i]>0) then
                local updates=item.consumer and consumers or groups
                updates[#updates+1]=item.key
                updates[#updates+1]=encode(q)
            end
        end
    end
    -- Persist a routing hint with the debit so recovery follows the same path.
    if drained then result[#p.items+1]=1 end
    local paid=encode(result)
    if p.donor then
        groups[#groups+1]='#donor'; groups[#groups+1]=p.donor
        groups[#groups+1]='#refill'; groups[#groups+1]=0
    end
    groups[#groups+1]='#ticket'; groups[#groups+1]=p.ticket
    groups[#groups+1]='#paid'; groups[#groups+1]=paid
    if #consumers==0 and #groups<=1024 then call('HSET',G,unpack(groups))
    else
        groups[#groups+1]='#gate'; groups[#groups+1]=p.layout
        local plan={layout=p.layout,groups=groups,consumers=consumers}
        call('HSET',G,'#gate','0','#redo',encode(plan))
        pay(plan)
    end
    return paid
end
if op=='m:hold' then
    local done,frozen=unpack(call('HMGET',G,'#done','#snapshot'))
    local last=tonumber(done or 0)
    -- A peer may be serving the new policy while another still needs its plan.
    if done==p.rev and gate==p.layout and frozen and frozen~='' then return frozen end
    if last>=tonumber(p.rev) then return 0 end
    if last+1~=tonumber(p.rev) then return redis.error_reply('ERR shard revision mismatch') end
    if gate==p.rev and frozen and frozen~='' then return frozen end
    -- A gate without a snapshot records a refused edit on a peer without HDEL.
    if gate==p.rev or not redis.acl_check_cmd('HDEL',G,'#snapshot') then
        if gate~=p.rev then call('HSET',G,'#gate',p.rev,'#snapshot','') end
        local reason=p.op=='e:batch' and 'Subscription permissions required' or 'Shard recovery permissions required'
        return encode({now=now,blocked=reason})
    end
    local blocked,removal,retention
    if p.op=='e:batch' then
        local ok=redis.acl_check_cmd
        if not (ok('HSET',C,'x','x') and ok('HDEL',C,'x') and pcall(call,'HGET',C,'gid')) then
            blocked='Subscription permissions required'
        end
    end
    if not blocked then
        local early=syncSingle()
        if early~=nil then return early end
    end
    local policies={}
    local ready=p.parallel
    local scope
    if ready and p.states then
        local rows=call('HMGET',G,unpack(p.states))
        if p.op=='g:state' and rows[1] then
            local state=decode(rows[1]).state
            if state=='ACTIVE' or state=='PAUSED' then scope=p.states[1] end
        end
        for _,raw in ipairs(rows) do
            if not raw or not string.find(raw,'"state":',1,true) or string.find(raw,'"CANCELLED"',1,true) then
                ready=false; break
            end
        end
    end
    local function add(key,consumer,index)
        local value=key and call('HGET',consumer and C or G,key)
        if value then
            local q=decode(value)
            if not q.state or q.state=='CANCELLED' then ready=false end
            if p.op=='g:rate' and (q.state=='ACTIVE' or q.state=='PAUSED') then scope=key end
            -- Rows from before the digest format still hold the child list.
            local fair=type(q.fair)=='table' and redis.sha1hex(encode(q.fair)) or q.fair
            policies[#policies+1]={index=index,key=key,consumer=consumer,capacity=q.capacity,seconds=q.seconds,fair=fair,
                start=q.start,used=q.used,hold=q.hold}
        else ready=false end
    end
    if not blocked and (p.op=='g:batch' or p.op=='e:batch') then
        for _,item in ipairs(p.rates) do
            if item.key then add('q'..item.key,false,item.index)
            else add(consumerField(item),true,item.index) end
        end
    elseif p.op=='g:rate' or p.op=='g:fair' then add('q'..p.key,false)
    elseif p.op=='e:rate' then add(consumerField(p),true) end
    if p.op=='g:fair' and p.children and (not policies[1] or policies[1].fair~=redis.sha1hex(encode(p.children))) then
        for _,child in ipairs(p.children) do
            local value=call('HGET',G,'q'..child)
            if not value or not decode(value).state then blocked='Unknown fair child group'; break end
        end
    end
    if p.op=='g:batch' or p.timers then
        local ok=redis.acl_check_cmd
        if p.timers and not (ok('ZADD',GT,0,'x') and ok('ZREM',GT,'x')) then
            blocked='Group timer permissions required'
        elseif p.lanes and not (ok('ZADD',GL,0,'x') and ok('ZREM',GL,'x') and
            ok('HINCRBY',G,'x',1) and ok('HDEL',G,'x') and ok('HEXISTS',G,'x')) then
            blocked='Group binding permissions required'
        end
        if (p.timers and not pcall(call,'ZCARD',GT)) or (p.lanes and not pcall(call,'ZCARD',GL)) then
            blocked='Group index preflight failed'
        end
    end
    if p.op=='g:delete' or p.op=='g:deleteQuota' or p.op=='g:deleteConsumer' then

local function removalBlocked(op,a)
    local cleanup=op=='g:delete' and call('HGET',G,'#retention:g:'..a.key)
    if op=='g:deleteConsumer' then
        local target=a.lane..':'..a.name
        cleanup=call('HGET',G,'#retention:p:'..target) or call('HGET',G,'#retention:d:'..target)
    end
    if cleanup then
        local ok=redis.acl_check_cmd
        if not (ok('HDEL',G,'x') and ok('ZREM',GL,'x')) then return 'Retention cleanup permissions required' end
        call('ZCARD',GL)
    end
    local function charged(q)
        if q.hold and q.hold>now then return true end
        return q.capacity and q.start and q.start+q.seconds*1000>now and q.used~='0'
    end
    if op=='g:deleteConsumer' then
        local gid=call('HGET',C,'n:'..a.lane..':'..a.name)
        local raw=gid and call('HGET',C,'g:'..gid)
        if not raw then return 'Unknown consumer group' end
        local first,last='['..gid..'|','('..gid..'}'
        if call('ZRANGEBYLEX',R,first,last,'LIMIT',0,1)[1] then return 'Consumer group has queued deliveries' end
        if call('ZRANGEBYLEX',D,first,last,'LIMIT',0,1)[1] then return 'Consumer group has dead letters' end
        if charged(decode(raw)) then return 'Rate window still in use' end
        local peers,found={},false
        for _,member in ipairs(decode(call('HGET',C,'a:'..a.lane) or '[]')) do
            if member==gid then
                if found then return 'Repeated consumer group' end
                found=true
            else peers[member]=true end
        end
        if not found then return 'Missing consumer group binding' end
        -- A single timer can represent every subscriber in a packed lease.
        local function shared(packet)
            local raw=call('HGET',S,'P:'..packet)
            if not raw then return end
            local marker,n=string.byte(raw,1,2)
            if marker==123 or marker==124 then return false end
            if (marker~=126 and marker~=33) or not n or n<1 or n>64 then return end
            local f=decode(string.sub(raw,3+n*(marker==33 and 19 or 16)))
            if f.lane~=a.lane or f.body~=packet or f.n~=n then return end
            if not f.clock then return false end
            if f.lease then return string.find(','..f.lease.order..',',','..gid..',',1,true)~=nil end
            if f.groups then return f.groups[gid]~=nil end
        end
        -- Bound the scan and inspect only distinct packets owned by this lane.
        local seen,inspected={},0
        local busy='Consumer group has in-flight deliveries'
        local limit='Too many timers to verify drainage safely'
        local cursor='0'
        for i=1,64 do
            local page
            if not next(peers) then
                page=call('ZSCAN',T,cursor,'MATCH',gid..':*','COUNT',256)
                if #page[2]>0 then return busy end
            else
                page=call('ZSCAN',T,cursor,'COUNT',256)
                for j=1,#page[2],2 do
                    local timer=page[2][j]
                    local owner=string.match(timer,'^(%d+):')
                    if owner==gid then return busy end
                    if peers[owner] and string.byte(timer,#owner+2)==64 then
                        local packet=string.sub(timer,#owner+2)
                        if not seen[packet] then
                            if inspected>=256 then return limit end
                            local held=shared(packet)
                            if held==nil then return 'Cannot verify shared timer' end
                            if held then return busy end
                            inspected=inspected+1
                            seen[packet]=true
                        end
                    end
                end
            end
            cursor=page[1]
            if cursor=='0' then return nil,gid end
        end
        return limit
    end
    local key=a.key
    local raw=call('HGET',G,'q'..key)
    local q=raw and decode(raw)
    if op=='g:delete' then
        if not q or not q.state then return 'Unknown group' end
    elseif not q or q.state then return 'Unknown quota' end
    if (call('HGET',G,'n'..key) or '0')~='0' or (call('HGET',G,'z'..key) or '0')~='0'
        or call('ZRANGEBYLEX',GL,'['..key..'\000','('..key..'\001','LIMIT',0,1)[1] then
        return 'Detach lanes before deletion'
    end
    if charged(q) then return 'Rate window still in use' end
    call('ZSCORE',GT,key)
    return nil,key
end

        local ok
        ok,blocked,removal=pcall(removalBlocked,p.op,p)
        if not ok then blocked='Deletion preflight failed' end
    end
    if p.op=='g:retention' then
        local ok
        ok,blocked,retention=pcall(retentionBlocked,p.policy)
        if not ok then blocked='Retention configuration preflight failed' end
    end
    local snapshot=encode({now=now,policies=policies,blocked=blocked,removal=removal,
        retention=retention,ready=ready or nil,scope=ready and not blocked and scope or nil})
    call('HSET',G,'#gate',p.rev,'#snapshot',snapshot)
    return snapshot
end
if op=='m:release' then
    if gate==p.rev then
        local clear=redis.acl_check_cmd('HDEL',G,'#snapshot')
        if not clear and (call('HGET',G,'#snapshot') or '')~='' then
            return redis.error_reply('ERR Shard recovery permissions required')
        end
        call('HSET',G,'#gate',p.layout,'#done',p.rev)
        if clear then call('HDEL',G,'#snapshot') end
    end
    return 1
end
if p.rev then
    if call('HGET',G,'#applied')==p.rev then return call('HGET',G,'#reply') end
    if gate~=p.rev then return -9 end
    now=p.instant
elseif gate~=p.layout then
    -- Both ACTIVE and PAUSED accept writes. Keep the edited balance frozen.
    -- A stalled editor must still get a recovery attempt from normal traffic.
    if op~='e:dispatch' and op~='e:pack' and op~='e:publish' then return -8 end
    local frozen=call('HGET',G,'#snapshot')
    local hold=frozen and frozen~='' and decode(frozen)
    if not hold or not hold.scope or now<hold.now or now-hold.now>=5 then return -8 end
    if op=='e:dispatch' then editing=hold.scope end
end
local function adjustPolicy(q,item)
    q.growth=nil
    q.slice=item.slice
    q.hold=item.hold
    q.reserve=0
    q.start=item.start
    q.used=item.used
    q.credit=item.credit
    q.exhausted=nil
    q.jointMax=item.jointMax
end

local function execute()

if op=='g:retention' or string.sub(op,1,2)=='r:' or op=='e:retire' or op=='l:retire' then
    local function load(store,k)
        local value=call('HGET',store,k)
        return value and decode(value)
    end
    local function invalid(reason) return redis.error_reply('ERR '..reason) end
    local function consumer(lane,name) return call('HGET',C,'n:'..lane..':'..name) end
    local function field(id) return '#retention:'..id end
    local function lock(id) return '#lease:'..id end
    local function paused(q) return q and q.pausedAt or (q and q.state=='PAUSED' and q.paused) end
    if op=='g:retention' then
        if p.blocked then return invalid(p.blocked) end
        local t=p.policy
        local blocked,gid=retentionBlocked(t)
        if blocked then return redis.error_reply(blocked) end
        t.gid=gid
        local saved=load(G,field(t.id))
        if saved and saved.action==t.action and saved.afterMs==t.afterMs
            and saved.duration==t.duration and saved.gid==gid then return 'true' end
        if t.action=='keep' then
            call('ZREM',GL,'\000'..t.id)
            call('HDEL',G,field(t.id),lock(t.id))
        else
            call('HSET',G,field(t.id),encode(t))
            call('ZADD',GL,0,'\000'..t.id)
            call('HDEL',G,lock(t.id))
        end
        return 'true'
    end
    if op=='r:policy' then return call('HGET',G,field(p.id)) end
    if op=='r:due' then
        local out={}
        for _,raw in ipairs(call('ZRANGEBYSCORE',idx(3),'-inf',now,'LIMIT',0,p.limit)) do
            local receipt=decode(raw)
            local t=receipt.uncommitted and load(G,field(receipt.id))
            if t and t.pending and t.pending.page==receipt.page then
                call('ZADD',idx(3),now+180000,raw)
            else out[#out+1]=raw end
        end
        return out
    end
    if op=='r:defer' then
        local deadline=tonumber(call('ZSCORE',idx(3),p.receipt))
        if deadline and deadline<=now then call('ZADD',idx(3),now+60000,p.receipt) end
        return 0
    end
    if op=='r:deleted' then
        local deadline=tonumber(call('ZSCORE',idx(3),p.receipt))
        if deadline and deadline<=now then return call('ZREM',idx(3),p.receipt) end
        return 0
    end
    -- Cross-lane bundles require the exact same customer memberships.
    local function scope(lane)
        local customers={}
        for _,key in ipairs(bindings(lane)) do
            if string.sub(key,1,9)=='customer:' then customers[#customers+1]=key end
        end
        if #customers==0 then return lane end
        table.sort(customers)
        return encode(customers)
    end
    local function eligible(job)
        if job.name and consumer(job.lane,job.name)~=job.gid then return false end
        if job.kind=='group' then
            local q
            -- An archive policy wins over discard even while its delay is running.
            -- Prefer the subscription, then the first group key, for identical actions.
            local found=not job.key
            local function wins(other,first)
                return other and (other.action=='archive' and job.action=='discard'
                    or first and other.action==job.action)
            end
            for _,key in ipairs(bindings(job.lane)) do
                if key==job.key then found=true; q=load(G,'q'..key)
                elseif wins(load(G,field('g:'..key)),job.key and key<job.key)
                    and paused(load(G,'q'..key)) then return false end
            end
            if not found then return false end
            if not job.key then q=load(C,'g:'..job.gid)
            elseif job.name and wins(load(G,field('p:'..job.lane..':'..job.name)),true)
                and paused(load(C,'g:'..job.gid)) then return false end
            local at=paused(q)
            if not at or (q.pauseId or tostring(at))~=job.generation or at+job.afterMs>now then return false end
        end
        return true
    end
    if op=='r:next' then
        local cursor=call('HGET',G,'#retentionCursor')
        local checked=0
        local function pick(member)
            local id=string.sub(member,2)
            local t=load(G,field(id))
            if not t then return invalid('Missing retention policy') end
            if t.action=='archive' and not p.archive then return nil end
            local held=load(G,lock(id))
            if held and held.untilMs>now then return nil end
            if t.pending then
                local job=t.pending
                job.token=p.token; job.untilMs=now+p.leaseMs
                local value=encode(job)
                call('HSET',G,lock(id),value)
                return value
            end
            local sources,tenant={},nil
            local lane,name,gid=t.lane,t.name,t.gid
            local generation
            if t.key then
                local q=load(G,'q'..t.key)
                if not paused(q) or now<q.paused+t.afterMs then return nil end
                generation=q.pauseId or tostring(q.paused)
                local combine=t.action=='archive' and p.bundle
                local function scan(lo)
                    local members=call('ZRANGEBYLEX',GL,lo,'('..t.key..'\001','LIMIT',0,32)
                    for _,member in ipairs(members) do
                        lane=string.sub(member,#t.key+23)
                        local groups=load(C,'a:'..lane) or {}
                        for n=(t.member==member and t.sub or 1),#groups+1 do
                            gid=groups[n]
                            t.member=member
                            t.sub=gid and n+1 or nil
                            local base=(gid or lane)..'|'
                            if call('ZRANGEBYLEX',gid and R or idx(1),'['..base,'('..(gid or lane)..'}','LIMIT',0,1)[1] then
                                if not gid then
                                    if #sources>0 then t.sub=n end
                                    name=nil
                                    return true
                                end
                                local sub=load(C,'g:'..gid)
                                if not sub or not sub.name then error('Missing retention subscription') end
                                name=sub.name
                                if not combine then return true end
                                if eligible({key=t.key,kind=t.kind,lane=lane,gid=gid,name=name,action=t.action,
                                        afterMs=t.afterMs,generation=generation}) then
                                    local owner=scope(lane)
                                    if tenant and tenant~=owner then t.sub=n; return true end
                                    tenant=owner
                                    sources[#sources+1]={lane=lane,name=name,gid=gid,member=member,sub=n}
                                    if #sources==96 then return true end
                                end
                            end
                            checked=checked+1
                            if checked>=128 then return false end
                        end
                        t.member=member
                        t.sub=nil
                    end
                    if #members==32 then return false end
                end
                local start='['..t.key..'\000'
                local resume=t.member and (t.sub and '[' or '(')..t.member
                local found=scan(resume or start)
                if resume and found==nil and #sources==0 then found=scan(start) end
                if #sources>0 then
                    local first=sources[1]
                    lane,name,gid=first.lane,first.name,first.gid
                elseif not found then
                    call('HSET',G,field(id),encode(t))
                    return nil
                end
            elseif name then
                if consumer(lane,name)~=gid then return nil end
                if t.kind=='group' then
                    local q=load(C,'g:'..gid)
                    if not paused(q) or now<q.pausedAt+t.afterMs then return nil end
                    generation=q.pauseId or tostring(q.pausedAt)
                end
            end
            if not t.key then
                local base=(gid or lane)..'|'
                local store,upper=R,'('..(gid or lane)..'}'
                if t.kind=='dlq' then
                    local due=now-t.afterMs
                    local at=string.format('%016.0f',math.max(0,due))
                    if not gid then
                        at=due<0 and '0'..string.format('%016.0f',9000000000000000+due) or '1'..at
                    end
                    store=gid and D or idx(2)
                    upper='['..base..at..string.char(255)
                end
                if not call('ZRANGEBYLEX',store,'['..base,upper,'LIMIT',0,1)[1] then return nil end
            end
            t.page=t.page or p.token
            local job={id=id,page=t.page,revision=t.revision,key=t.key,kind=t.kind,action=t.action,lane=lane,name=name,gid=gid,
                generation=generation,duration=t.duration,afterMs=t.afterMs,
                untilMs=now+p.leaseMs,token=p.token,limit=p.limit,budget=p.budget}
            if #sources>1 then
                job.sources=sources
                job.tenant=tenant
                job.perSource=p.limit
                job.limit=math.min(2048,#sources*p.limit)
            end
            local value=encode(job)
            call('HSET',G,lock(id),value,field(id),encode(t))
            return value
        end
        -- Rotate through at most 64 policies per turn, even if most are idle. A sweep passes where it
        -- began, and gets that place back while policies are left.
        local start=cursor and '('..cursor or '[\000'
        local last,first
        local more=p.from
        for i=1,64 do
            local member=call('ZRANGEBYLEX',GL,start,'(\001','LIMIT',0,1)[1]
            if not member and cursor then
                member=call('ZRANGEBYLEX',GL,'[\000','['..cursor,'LIMIT',0,1)[1]
            end
            if not member or first==member or member==p.from then more=false; break end
            first=first or member
            last=member
            local selected=pick(member)
            if selected then
                if cursor~=member then call('HSET',G,'#retentionCursor',member) end
                return selected
            end
            if member==cursor then more=false; break end
            if checked>=64 then break end
            start='('..member
        end
        if last and last~=cursor then call('HSET',G,'#retentionCursor',last) end
        return more and encode({from=more~='' and more or first}) or nil
    end
    local job=load(G,lock(p.id))
    if not job or job.token~=p.token then return 0 end
    if op=='r:release' then return call('HDEL',G,lock(p.id)) end
    local t=load(G,field(p.id))
    if not t or t.revision~=job.revision or job.untilMs<=now then return 0 end
    if op=='r:cancel' then
        if t.pending and t.pending.page==job.page then
            t.pending=nil
            t.page=nil
            call('HSET',G,field(job.id),encode(t))
        end
        return 1
    end
    if job.sources then
        for _,source in ipairs(job.sources) do
            if scope(source.lane)~=job.tenant or not eligible({key=job.key,lane=source.lane,name=source.name,gid=source.gid,kind=job.kind,
                generation=job.generation,action=job.action,afterMs=job.afterMs}) then return 0 end
        end
    elseif not eligible(job) then return 0 end

    if op=='r:chunk' then
        local i,offset,length=p.index,p.offset,p.length
        local function integer(n,min) return type(n)=='number' and n>=min and n%1==0 end
        if job.action~='archive' or not job.stamp or job.stamp~=p.stamp or not job.chunks
            or not integer(i,1) or not integer(offset,0) or not integer(length,1) or length>2097152 then return 0 end
        local source=job.chunks[i]
        if not source or not source[1] or offset>=source[2] or offset+length>source[2]
            or (source[4] and source[4]<=now) then return 0 end
        local data=call('HGET',source[3] and LB or B,source[1])
        if not data or #data~=source[2] then return 0 end
        return string.sub(data,offset+1,offset+length)
    end

    if op=='r:stage' then
        if job.action~='archive' or not p.count or p.count<1 or p.count>job.limit then return 0 end
        if t.pending and (t.pending.digest~=p.digest or t.pending.page~=job.page) then return 0 end
        if job.sources then
            local nextSource
            for i,source in ipairs(job.sources) do
                source.count=p.counts[i]
                if source.count==0 and not nextSource then nextSource=source end
            end
            if nextSource then t.member=nextSource.member; t.sub=nextSource.sub end
        end
        job.chunks=nil; job.stamp=nil; job.untilMs=nil; job.token=nil
        job.digest=p.digest; job.limit=p.count
        if p.checkpoint then
            if job.checkpoint and job.checkpoint.key~=p.checkpoint.key then return invalid('Archive destination changed') end
            local ok=redis.acl_check_cmd
            if not (ok('ZREM',idx(3),'x') and ok('ZADD',idx(3),0,'x') and ok('HSET',G,'x','x'))
                then return invalid('Archive checkpoint permissions required') end
            if job.cleanup then call('ZREM',idx(3),job.cleanup) end
            job.checkpoint=p.checkpoint
            -- If a policy changes mid-upload, the old object is still discoverable.
            job.cleanup=encode({uncommitted=p.checkpoint,id=job.id,page=job.page})
            call('ZADD',idx(3),now+180000,job.cleanup)
        end
        t.pending=job
        call('HSET',G,field(t.id),encode(t))
        return 1
    end
    if p.stamp then
        if not t.pending or t.pending.digest~=p.stamp or t.pending.page~=job.page then return 0 end
        job=t.pending
    end
    if (op=='e:retire')~=(job.gid~=nil) then return invalid('Invalid retention route') end
    if p.stamp then job.limit=math.min(job.limit,p.count) end
    p.lane=job.lane; p.name=job.name; p.job=job; p.policy=t
end


if p.blocked then return redis.error_reply('ERR '..p.blocked) end
-- A short poll is valid only for the same policies and shard transfer.
local function eligibilityVersion()
    if p.layout then
        local revision=call('HGET',G,'#applied') or ''
        -- Page subsets omit only paused lanes. Transferring quota cannot resume them.
        if op=='e:pages' then return revision end
        return revision..':'..(call('HGET',G,'#ticket') or '')
    end
    return (call('HGET',G,'#policy') or '')..':'..(call('HGET',C,'#policy') or '')
end
if p.denied and (op=='e:ready' or op=='e:pages') then
    local rev,first,last,token=unpack(p.denied)
    if now<first or now>=last or eligibilityVersion()~=rev then return -6 end
    if token and (call('HGET',S,'#idle')~=token or call('HGET',S,'seq')~=string.match(token,'^%d+')
        or call('HGET',F,'p')) then return -6 end
end
-- A compact route cannot own a previous packed page.
if (op=='e:pages' and p.ids) or p.coalesced then
    singleRoute=call('HGET',F,'p')
    if singleRoute then return -4 end
end
if op~='g:maintain' and op~='l:tick' then
    local early=syncSingle()
    if early~=nil then return early end
end
if string.sub(op,1,2)=='g:' then
    local function policy(key)
        local value=call('HGET',G,'q'..key)
        return value and decode(value)
    end
    if op=='g:info' then
        local function describe(q)
            if not q or not q.state then return false end
            local used=q.start==window(q) and plus(q.used,q.reserve or 0) or '0'
            if p.totals then return used end
            local hold
            if q.capacity and q.hold and q.hold>now then hold=q.hold end
            return encode({state=q.state,capacity=q.capacity,seconds=q.seconds,used=used,hold=hold})
        end
        if not p.keys then return describe(policy(p.key)) end
        local rows={}
        if #p.keys>1 and redis.acl_check_cmd('HMGET',G,'x') then
            for i,key in ipairs(p.keys) do rows[i]='q'..key end
            rows=call('HMGET',G,unpack(rows))
            for i,v in ipairs(rows) do rows[i]=describe(v and decode(v)) end
        else
            for i,key in ipairs(p.keys) do rows[i]=describe(policy(key)) end
        end
        if p.totals~=nil then rows[#p.keys+1]=call('HGET',G,'#done') or '0' end
        return rows
    end
    local staged=(op=='g:batch' or (op=='g:rate' and p.rev)) and {}
    local function savePolicy(key,q)
        if staged then staged['q'..key]=q
        elseif p.change then call('HSET',G,'q'..key,encode(q),'#policy',p.change)
        else call('HSET',G,'q'..key,encode(q)) end
    end
    local function clearFair(key,children,keep)
        if not children then return end
        local remove={}
        for _,child in ipairs(children) do
            if not keep or not keep[child] then remove[#remove+1]=fairField('q'..key,child) end
        end
        if #remove>0 then call('HDEL',G,unpack(remove)) end
    end
    -- Claims decode the parent row, so it keeps a digest and 'f'..key keeps the children.
    -- Rows written before this change still hold the list itself.
    local function fairChildren(key,q)
        if type(q.fair)=='table' then return q.fair end
        return q.fair and decode(call('HGET',G,'f'..key))
    end
    local function saveFair(key,q,children)
        local base,extra=divide(q.capacity,#children)
        local fields={}
        for i,child in ipairs(children) do
            local field=fairField('q'..key,child)
            local rank=p.shardIndex
            if p.layout and string.sub(p.layout,1,3)=='v2-' then
                local origin=tonumber(string.sub(redis.sha1hex(field),1,8),16)%p.shards
                rank=(rank-origin)%p.shards
            end
            local budget={fairBase=base,fairExtra=extra,fairRank=i-1,fairCount=#children,
                fairShard=rank,fairShards=p.shards,capacity='0',seconds=q.seconds,used='0'}
            fields[#fields+1]=field
            fields[#fields+1]=encode(budget)
        end
        call('HSET',G,unpack(fields))
    end
    local function preserveFairWindow(q,previous)
        local charged=q.start and q.used~='0' and q.start+q.seconds*1000
        local hold=math.max(q.hold or 0,previous or 0,charged or 0)
        -- A coordinator can observe the new window before the slowest shard does.
        if previous or hold>now then q.hold=hold end
    end
    local function sleepDue(q)
        if q.paused and q.delay then return q.paused+q.delay*1000 end
    end
    local function parkLane(lane,keys,forced)
        local sleeping=call('HEXISTS',G,'s'..lane)==1
        local wanted=forced or false
        if not wanted then
            for _,key in ipairs(keys) do
                local due=sleepDue(policy(key))
                if due and due<=now then wanted=true; break end
            end
        end
        if sleeping==wanted then return 0,wanted end
        if wanted then call('HSET',G,'s'..lane,'1') else call('HDEL',G,'s'..lane) end
        for _,key in ipairs(keys) do
            call('HINCRBY',G,'z'..key,wanted and 1 or -1)
        end
        return 1,wanted
    end
    local function scheduleGroup(key,q)
        local due=sleepDue(q)
        q.cursor=nil
        q.waking=nil
        if (not due or due>now) and tonumber(call('HGET',G,'z'..key) or '0')>0 then
            due=now; q.waking=true
        end
        if due then call('ZADD',GT,due,key) else call('ZREM',GT,key) end
    end

    -- Every member has score zero and a 20-digit offset signed lane ID.
    local function members(key,after,limit)
        local prefix=key..'\000'
        local first='['..prefix
        if after and after~=cjson.null then first='('..prefix..after..'\255' end
        return call('ZRANGEBYLEX',GL,first,'('..key..'\001','LIMIT',0,limit)
    end
    -- Finish each lane before yielding, even when it exceeds the remaining budget.
    local linksLeft=p.background and 1024
    local function parkPage(key,forced,page,n)
        if n<2 or not redis.acl_check_cmd('HMGET',G,'x') then return end
        local lanes,flags={},{}
        for i=1,n do
            lanes[i]=string.sub(page[i],#key+23)
            flags[i]='s'..lanes[i]
        end
        -- Pausing this group needs only membership. A resume also checks overlapping pauses.
        -- A large page may skip preloading. Never reuse another group's bindings.
        budgetLanes,budgetRows=nil,nil
        local links=loadBudgets(lanes,true,forced) or budgetLanes
        if not links then return end
        local previous=call('HMGET',G,unpack(flags))
        local held={}
        if not forced then
            for field,raw in pairs(budgetRows) do
                if raw and string.find(raw,'"paused":',1,true) then
                    local at=sleepDue(decode(raw))
                    if at and at<=now then held[field]=true end
                end
            end
        end
        local add,remove,delta={},{},{}
        local sleeping
        for i,lane in ipairs(lanes) do
            local fields=links[lane]
            sleeping=forced or false
            if not sleeping then
                for _,field in ipairs(fields) do
                    if held[field] then sleeping=true; break end
                end
            end
            if sleeping~=(not not previous[i]) then
                if sleeping then add[#add+1]=flags[i]; add[#add+1]='1'
                else remove[#remove+1]=flags[i] end
                local step=sleeping and 1 or -1
                for _,field in ipairs(fields) do delta[field]=(delta[field] or 0)+step end
            end
            if linksLeft then
                linksLeft=linksLeft-#fields
                if linksLeft<=0 then n=i; break end
            end
        end
        if #add>0 then call('HSET',G,unpack(add)) end
        if #remove>0 then call('HDEL',G,unpack(remove)) end
        for field,change in pairs(delta) do
            if change~=0 then call('HINCRBY',G,'z'..string.sub(field,2),change) end
        end
        return lanes[n],sleeping,#add/2+#remove,n
    end
    local function tickGroup(key,max)
        local q=policy(key)
        local page=members(key,q.cursor,max+1)
        local count=math.min(#page,max)
        local due=sleepDue(q)
        local forced=due and due<=now
        local lane,sleeping,changed,visited=parkPage(key,forced,page,count)
        if visited then count=visited
        else
            changed=0
            for i=1,count do
                lane=string.sub(page[i],#key+23)
                local keys=bindings(lane)
                local n
                n,sleeping=parkLane(lane,keys,forced)
                changed=changed+n
                if linksLeft then
                    linksLeft=linksLeft-#keys
                    if linksLeft<=0 then count=i; break end
                end
            end
        end
        if #page>count then
            q.cursor=string.sub(page[count],#key+2,#key+21)
        else
            q.cursor=nil
            call('ZREM',GT,key)
            if q.waking then
                q.waking=nil
                local due=sleepDue(q)
                if due then call('ZADD',GT,due,key) end
            end
        end
        savePolicy(key,q)
        return count,lane,sleeping,changed
    end
    local function tickGroups(limit,background)
        local left=math.min(limit,256)
        local due=dueTimers or call('ZRANGEBYSCORE',GT,'-inf',now,'LIMIT',0,background and 16 or 1)
        for _,key in ipairs(due) do
            local count,lane,sleeping,changed=tickGroup(key,left)
            if not background then
                if not lane then return nil end
                return encode({laneId=lane,phase=sleeping and 'HIBERNATED' or 'ACTIVE',changed=changed})
            end
            left=left-count
            if left==0 or linksLeft<=0 then break end
        end
        return nil
    end

    local function applyGroup(op,p)
        local lane,key=p.lane,p.key
        local function invalid(message) return redis.error_reply('ERR '..message) end
        local function nullable(v) if v~=cjson.null then return v end end
        if op=='g:maintain' then return tickGroups(p.limit,p.background) end
        if op=='g:fair' then
            local q=policy(key)
            local children=nullable(p.children)
            if not q or not q.capacity then return invalid('Fair consumption requires a finite shared quota') end
            if q.state=='CANCELLED' then return invalid('Group cancelled') end
            local digest=children and redis.sha1hex(encode(children))
            if digest==(type(q.fair)=='table' and redis.sha1hex(encode(q.fair)) or q.fair) then return 'true' end
            local keep={}
            for _,child in ipairs(children or {}) do
                local row=policy(child)
                if not row or not row.state then return invalid('Unknown fair child group') end
                keep[child]=true
            end
            if q.fair and not redis.acl_check_cmd('HDEL',G,'x') then
                return invalid('Fair consumption permissions required')
            end
            preserveFairWindow(q,p.fairHold)
            local previous=fairChildren(key,q)
            q.fair=digest
            if children then
                -- Piggyback this marker on existing reads to skip child checks in other namespaces.
                call('HSET',G,'#fair','1','f'..key,encode(children))
                saveFair(key,q,children)
            else call('HDEL',G,'f'..key) end
            clearFair(key,previous,keep)
            q.reserve=0
            savePolicy(key,q)
            return 'true'
        end
        if op=='g:delete' or op=='g:deleteQuota' or op=='g:deleteConsumer' then
            local identity=p.removal
            if not p.rev then

local function removalBlocked(op,a)
    local cleanup=op=='g:delete' and call('HGET',G,'#retention:g:'..a.key)
    if op=='g:deleteConsumer' then
        local target=a.lane..':'..a.name
        cleanup=call('HGET',G,'#retention:p:'..target) or call('HGET',G,'#retention:d:'..target)
    end
    if cleanup then
        local ok=redis.acl_check_cmd
        if not (ok('HDEL',G,'x') and ok('ZREM',GL,'x')) then return 'Retention cleanup permissions required' end
        call('ZCARD',GL)
    end
    local function charged(q)
        if q.hold and q.hold>now then return true end
        return q.capacity and q.start and q.start+q.seconds*1000>now and q.used~='0'
    end
    if op=='g:deleteConsumer' then
        local gid=call('HGET',C,'n:'..a.lane..':'..a.name)
        local raw=gid and call('HGET',C,'g:'..gid)
        if not raw then return 'Unknown consumer group' end
        local first,last='['..gid..'|','('..gid..'}'
        if call('ZRANGEBYLEX',R,first,last,'LIMIT',0,1)[1] then return 'Consumer group has queued deliveries' end
        if call('ZRANGEBYLEX',D,first,last,'LIMIT',0,1)[1] then return 'Consumer group has dead letters' end
        if charged(decode(raw)) then return 'Rate window still in use' end
        local peers,found={},false
        for _,member in ipairs(decode(call('HGET',C,'a:'..a.lane) or '[]')) do
            if member==gid then
                if found then return 'Repeated consumer group' end
                found=true
            else peers[member]=true end
        end
        if not found then return 'Missing consumer group binding' end
        -- A single timer can represent every subscriber in a packed lease.
        local function shared(packet)
            local raw=call('HGET',S,'P:'..packet)
            if not raw then return end
            local marker,n=string.byte(raw,1,2)
            if marker==123 or marker==124 then return false end
            if (marker~=126 and marker~=33) or not n or n<1 or n>64 then return end
            local f=decode(string.sub(raw,3+n*(marker==33 and 19 or 16)))
            if f.lane~=a.lane or f.body~=packet or f.n~=n then return end
            if not f.clock then return false end
            if f.lease then return string.find(','..f.lease.order..',',','..gid..',',1,true)~=nil end
            if f.groups then return f.groups[gid]~=nil end
        end
        -- Bound the scan and inspect only distinct packets owned by this lane.
        local seen,inspected={},0
        local busy='Consumer group has in-flight deliveries'
        local limit='Too many timers to verify drainage safely'
        local cursor='0'
        for i=1,64 do
            local page
            if not next(peers) then
                page=call('ZSCAN',T,cursor,'MATCH',gid..':*','COUNT',256)
                if #page[2]>0 then return busy end
            else
                page=call('ZSCAN',T,cursor,'COUNT',256)
                for j=1,#page[2],2 do
                    local timer=page[2][j]
                    local owner=string.match(timer,'^(%d+):')
                    if owner==gid then return busy end
                    if peers[owner] and string.byte(timer,#owner+2)==64 then
                        local packet=string.sub(timer,#owner+2)
                        if not seen[packet] then
                            if inspected>=256 then return limit end
                            local held=shared(packet)
                            if held==nil then return 'Cannot verify shared timer' end
                            if held then return busy end
                            inspected=inspected+1
                            seen[packet]=true
                        end
                    end
                end
            end
            cursor=page[1]
            if cursor=='0' then return nil,gid end
        end
        return limit
    end
    local key=a.key
    local raw=call('HGET',G,'q'..key)
    local q=raw and decode(raw)
    if op=='g:delete' then
        if not q or not q.state then return 'Unknown group' end
    elseif not q or q.state then return 'Unknown quota' end
    if (call('HGET',G,'n'..key) or '0')~='0' or (call('HGET',G,'z'..key) or '0')~='0'
        or call('ZRANGEBYLEX',GL,'['..key..'\000','('..key..'\001','LIMIT',0,1)[1] then
        return 'Detach lanes before deletion'
    end
    if charged(q) then return 'Rate window still in use' end
    call('ZSCORE',GT,key)
    return nil,key
end

                local reason
                reason,identity=removalBlocked(op,p)
                if reason then return invalid(reason) end
            end
            if not identity then return invalid('Missing deletion preflight') end
            local function clearRetention(id)
                if not call('HGET',G,'#retention:'..id) then return end
                call('ZREM',GL,'\000'..id)
                call('HDEL',G,'#retention:'..id,'#lease:'..id)
            end
            if op=='g:deleteConsumer' then
                clearRetention('p:'..lane..':'..p.name)
                clearRetention('d:'..lane..':'..p.name)
                call('HDEL',C,'only:'..lane,'route:'..lane)
                local field='a:'..lane
                local members=decode(call('HGET',C,field))
                for i,gid in ipairs(members) do
                    if gid==identity then table.remove(members,i); break end
                end
                if #members==0 then call('HDEL',C,field) else call('HSET',C,field,encode(members)) end
                call('HDEL',C,'n:'..lane..':'..p.name,'g:'..identity,'f:'..identity)
            else
                clearFair(key,fairChildren(key,policy(key)))
                if op=='g:delete' then clearRetention('g:'..key) end
                call('ZREM',GT,key)
                call('HDEL',G,'q'..key,'n'..key,'z'..key,'f'..key)
            end
            return 'true'
        end
        if op=='g:create' or op=='g:quota' then
            local capacity=nullable(p.capacity)
            local q=policy(key)
            if q and (q.capacity~=capacity or q.seconds~=p.seconds) then
                return invalid('Conflicting quota policy')
            end
            if not q then q={capacity=capacity,slice=p.slice,seconds=p.seconds,used='0',delay=3600} end
            if op=='g:create' and not q.state then q.state='ACTIVE' end
            savePolicy(key,q)
            return 'true'
        end
        if op=='g:members' then
            local q=policy(key)
            if not q or not q.state then return '[]' end
            local ids=members(key,p.after,p.limit)
            for i,member in ipairs(ids) do ids[i]=string.sub(member,#key+23) end
            return #ids==0 and '[]' or encode(ids)
        end
        if op=='g:list' then
            local groups={}
            for _,k in ipairs(bindings(lane)) do
                if policy(k).state then groups[#groups+1]=k end
            end
            return #groups==0 and '[]' or encode(groups)
        end
        if lane then
            local previous=bindings(lane)
            local existing,nextKeys={},{}
            for _,k in ipairs(previous) do
                existing[k]=true
                local group=policy(k).state
                if (op=='g:attach' or op=='g:detach') and k~=key
                    or op=='g:groups' and not group or op=='g:quotas' and group then nextKeys[k]=true end
            end
            if key then
                local q=policy(key)
                if not q or not q.state then return invalid('Unknown group') end
                if op=='g:attach' then nextKeys[key]=true end
            end
            for _,k in ipairs(p.keys or {}) do
                local q=policy(k)
                if not q or (op=='g:groups' and not q.state) or (op=='g:quotas' and q.state) then
                    return invalid('Unknown or incompatible quota or group')
                end
                nextKeys[k]=true
            end
            local keys={}
            for k in pairs(nextKeys) do keys[#keys+1]=k end
            table.sort(keys)
            if op=='g:lane' and call('HEXISTS',G,'l'..lane)==1 then
                if #previous~=#keys then return invalid('Conflicting lane configuration') end
                for i,k in ipairs(keys) do
                    if previous[i]~=k then return invalid('Conflicting lane configuration') end
                end
                return 'true'
            end
            local sleeping=call('HEXISTS',G,'s'..lane)==1
            local function edit(k,delta)
                local member=k..'\000'..p.ordinal..':'..lane
                if delta>0 then call('ZADD',GL,0,member) else call('ZREM',GL,member) end
                call('HINCRBY',G,'n'..k,delta)
                if sleeping then call('HINCRBY',G,'z'..k,delta) end
            end
            for k in pairs(existing) do if not nextKeys[k] then edit(k,-1) end end
            for k in pairs(nextKeys) do if not existing[k] then edit(k,1) end end
            call('HDEL',G,'o'..lane)
            -- A missing link reads as no keys. createLane keeps '{}' to catch a conflicting redeclaration.
            if #keys==0 and op~='g:lane' then
                call('HDEL',G,'l'..lane)
                if p.change then call('HSET',G,'#policy',p.change) end
            elseif p.change then call('HSET',G,'l'..lane,encode(keys),'#policy',p.change)
            else call('HSET',G,'l'..lane,encode(keys)) end
            parkLane(lane,keys)
            return 'true'
        end

        local q=policy(key)
        if not q or not q.state then
            if op=='g:sleep' then return nil end
            return invalid('Unknown group')
        end
        if op=='g:sleep' then
            local lanes=tonumber(call('HGET',G,'n'..key) or '0')
            local sleeping=tonumber(call('HGET',G,'z'..key) or '0')
            local phase,pending=q.state,0
            local due=sleepDue(q)
            if due and due<=now then
                pending=lanes-sleeping
                phase=pending==0 and 'HIBERNATED' or 'HIBERNATING'
            elseif q.waking and sleeping>0 then
                phase='RESUMING'; pending=sleeping
            end
            return encode({state=q.state,afterSeconds=q.delay,pausedAt=q.paused,dueAt=due,
                phase=phase,lanes=lanes,sleeping=sleeping,pending=pending})
        end
        if op=='g:state' and q.state==p.state then return 'true' end
        local resume=op=='g:rate' and p.resume and q.state~='ACTIVE'
        if op=='g:rate' and not resume and q.capacity==nullable(p.capacity) and q.seconds==p.seconds then
            if staged then savePolicy(key,q) end
            return 'true'
        end
        if q.state=='CANCELLED' then return invalid('Group cancelled') end
        if op=='g:delay' then
            q.delay=nullable(p.afterSeconds)
            if q.paused then scheduleGroup(key,q) end
        elseif op=='g:scale' then
            q.quantum=p.quantum
        elseif op=='g:rate' then
            local capacity=nullable(p.capacity)
            local resetFair=q.fair and (q.capacity~=capacity or q.seconds~=p.seconds)
            if q.fair and not capacity then return invalid('Disable fair consumption before removing the parent limit') end
            if resetFair then preserveFairWindow(q) end
            q.capacity=capacity
            if q.seconds~=p.seconds then
                q.seconds=p.seconds
                if q.start or (q.hold and q.hold>now) then
                    q.hold=math.max(q.hold or 0,window(q)+q.seconds*1000)
                end
                q.start=nil; q.used='0'
            end
            if resetFair then saveFair(key,q,fairChildren(key,q)) end
        elseif op~='g:state' then return invalid('Unknown group operation') end
        if op=='g:state' or resume then
            q.state=resume and 'ACTIVE' or p.state
            if p.layout and q.state~='ACTIVE' and q.state~='PAUSED' then call('HINCRBY',G,'#publishEpoch',1) end
            q.paused=q.state=='PAUSED' and now or nil
            q.pauseId=q.paused and (p.rev or p.change) or nil
            scheduleGroup(key,q)
        end
        q.reserve=0
        savePolicy(key,q)
        return 'true'
    end
    if not staged then return applyGroup(op,p) end
    local answers={}
    for i,item in ipairs(p.items or {p}) do
        item.rev=p.rev
        item.layout=p.layout
        local value=applyGroup(item.op or op,item)
        answers[i]=type(value)=='table' and '!'..value.err or value
    end
    for _,item in ipairs(p.adjust) do
        local q=staged[item.key]
        if q then adjustPolicy(q,item) end
    end
    -- Store the policy changes with their replay marker and individual replies.
    local reply=p.items and encode(answers) or answers[1]
    local fields={'#applied',p.rev,'#reply',reply}
    if p.open and not string.find(reply,'!',1,true) then
        fields[5]='#gate'; fields[6]=p.layout; fields[7]='#done'; fields[8]=p.rev
    end
    for key,q in pairs(staged) do
        fields[#fields+1]=key
        fields[#fields+1]=encode(q)
    end
    call('HSET',G,unpack(fields))
    return reply
end


if string.sub(op,1,2)=='l:' then
  local ready,dead=idx(1),idx(2)
  -- Check the entire transition before unlinking a job. Lua cannot roll writes back.
  local ok=redis.acl_check_cmd
  local function denied() return redis.error_reply('NOPERM legacy queue permissions required') end
  local function canClean()
    return ok('HDEL',L,'x') and ok('ZREM',LR,'x') and ok('ZREM',dead,'x')
      and ok('HLEN',LB) and ok('ZCARD',LR) and ok('DEL',L) and ok('DEL',dead)
      and (p.persist or (ok('ZREVRANGE',LR,0,0) and ok('PEXPIREAT',L,now)
        and ok('PEXPIREAT',LR,now) and ok('PEXPIREAT',dead,now)))
  end
  local function canFinish(block)
    return canClean() and ok('HDEL',LB,'x') and ok('ZREM',LT,'x')
      and ok('HSET',L,'x','x') and ok('ZADD',LR,0,'x')
      and (not block or ok('HINCRBY',L,'x',1))
  end
  local function canExpire(block)
    return canFinish(block) and ok('ZREM',ready,'x') and ok('ZADD',dead,0,'x')
  end
  local function canSettle(block,batch)
    return ok('HGET',L,'x') and ok('ZSCORE',LR,'x') and canFinish(block)
      and (not (batch or (block and not block.index)) or ok('HMGET',L,'x'))
      and (not (p.reason or p.failed) or ok('ZADD',dead,0,'x'))
  end
  -- Pending jobs omit fields already encoded in their key.
  local function get(k,raw)
    local v=raw
    if v==nil then v=call('HGET',L,k) end
    if not v or string.sub(v,1,1)~='{' then return end
    local j=decode(v)
    if j.o then
      j.order=j.o..'|'..k
      j.o=nil
      j.g=0
      if j.h then
        j.id=string.sub(k,3)
        j.d=k
      else
        j.b=string.sub(k,3,38)
        j.i=tonumber(string.sub(k,40))
        if j.id then j.d='u:'..j.id
        else j.fixed=true; j.d='b:'..j.b end
      end
    end
    return j
  end
  local function save(k,v) call('HSET',L,k,encode(v)) end
  local function cleanup(k)
    if string.sub(k,1,2)=='x:' then call('ZREM',dead,string.sub(k,3)) end
    call('HDEL',L,k)
    if call('ZREM',LR,k)>0 then freed=true end
  end
  local function current(k,v)
    if v==nil then v=call('HGET',L,k) end
    if not v then return end
    local untilAt=call('ZSCORE',LR,k)
    if untilAt and tonumber(untilAt)<=now then
      if not p.validateOnly then cleanup(k) end
      return nil
    end
    return v
  end
  local function sortTime(t)
    if t<0 then return '0'..string.format('%016.0f',9000000000000000+t) end
    return '1'..string.format('%016.0f',t)
  end
  local function prefix(lane,m,s) return lane..'|'..m..'|'..s..'|' end
  local function blockKey(m,b,i) return m..':'..b..':'..i end
  local function unlink(j,remove)
    local entry=prefix(j.l,j.m,j.s)..j.order
    if remove then
      remove[#remove+1]=entry
      if j.m~='o' and j.m~='O' then remove[#remove+1]=prefix(j.l,j.m,'*')..j.order end
    elseif j.m=='o' or j.m=='O' then call('ZREM',ready,entry)
    else call('ZREM',ready,entry,prefix(j.l,j.m,'*')..j.order) end
  end
  local function deadKey(k,j) return j.l..'|'..sortTime(j.failed)..'|'..(j.r or '')..'|'..k end
  local function append(list,key,value)
    local pos=#list
    list[pos+1]=key
    list[pos+2]=value
  end
  local function finish(k,j,batch)
    if batch then
      local keys,fields,letters=batch.keys,batch.fields,batch.letters
      keys[#keys+1]=k
      fields[#fields+1]=k
      if j.fixed then batch.block=j.d; batch.grace=j.g
      elseif j.g>0 then
        batch.history=batch.history or {}
        append(batch.history,now+j.g,j.d)
      elseif not j.h then fields[#fields+1]=j.d end
      if j.failed then letters[#letters+1]=deadKey(k,j) end
      return
    end
    call('ZREM',LT,k)
    if j.failed then call('ZREM',dead,deadKey(k,j)) end
    call('HDEL',LB,k)
    freed=true
    if j.g==0 and not j.fixed then
      if j.h then call('HDEL',L,k) else call('HDEL',L,k,j.d) end
      return
    end
    call('HDEL',L,k)
    if j.fixed then
      local counter='n:'..j.d
      if call('HINCRBY',L,counter,-1)>0 then return end
      call('HDEL',L,counter)
    end
    if j.g>0 then call('ZADD',LR,now+j.g,j.d) else call('HDEL',L,j.d) end
  end
  local function expire(k,j)
    unlink(j)
    finish(k,j)
    if j.g>0 then
      j.reason='expired'; j.failed=j.exp
      local x=deadKey(k,j)
      j.order=nil
      save('x:'..x,j)
      call('ZADD',dead,0,x)
      call('ZADD',LR,now+j.g,'x:'..x)
    end
  end
  local function mark(k,j,reason,err)
    if j.failed then call('ZREM',dead,deadKey(k,j)) end
    j.failed=err and now or j.due
    j.reason=reason; j.err=err
    call('ZREM',LT,k)
    save(k,j)
    call('ZADD',dead,0,deadKey(k,j))
  end
  local function tick(n,history)
    local due=dueTimers or call('ZRANGEBYSCORE',LT,'-inf',now,'LIMIT',0,n)
    local old=dueHistory or call('ZRANGEBYSCORE',LR,'-inf',now,'LIMIT',0,history or n)
    if #due>0 then
      if not (ok('HGET',L,'x') and canExpire(true)) then return end
    elseif #old>0 and not canClean() then return end
    if p.validateOnly then return 0 end
    for _,k in ipairs(due) do
      local j=get(k)
      if not j then call('ZREM',LT,k)
      elseif j.r then mark(k,j,'ack_timeout')
      else expire(k,j) end
    end
    -- History scores are unique by member. Delete bounded chunks, including
    -- any expired dead-letter pointers, under the same script lock.
    for first=1,#old,512 do
      local last=math.min(#old,first+511)
      local letters={}
      for i=first,last do
        local k=old[i]
        if string.sub(k,1,2)=='x:' then letters[#letters+1]=string.sub(k,3) end
      end
      if #letters>0 then call('ZREM',dead,unpack(letters)) end
      call('HDEL',L,unpack(old,first,last))
      call('ZREM',LR,unpack(old,first,last))
      freed=true
    end
    return #due+#old
  end
  if op=='l:tick' then return tick(p.limit) or denied() end


-- Read-only probes catch key-type and ACL failures before publishing a record.
local function keyError(command,key)
    local result=redis.pcall(command,key)
    if type(result)=='table' then return result end
end
local function counterValue(value)
    -- Leave headroom for a whole batch and preserve exact Lua arithmetic.
    return not value or (value=='0' or (#value<=15 and string.match(value,'^%-?[1-9]%d*$')))
end

  if op=='l:put' then
    local n,fixed=#p.rows,p.fixed
    if not (ok('HSET',L,'x','x') and ok('HSET',LB,'x','x') and ok('HINCRBY',L,'order',1)
      and ok('ZADD',ready,0,'x') and (not p.ttl or ok('ZADD',LT,0,'x'))
      and ok('HGET',L,'x') and ok('ZSCORE',LR,'x') and (fixed or n==1 or ok('HMGET',L,'x'))
      and ok('HLEN',LB) and ok('PERSIST',L) and ok('PERSIST',LR) and ok('PERSIST',dead)) then
      return denied()
    end
    local invalid=keyError('HLEN',LB) or keyError('ZCARD',ready) or keyError('ZCARD',dead)
        or keyError('ZCARD',LT) or keyError('ZCARD',LR)
    if invalid then return invalid end
    if not counterValue(call('HGET',L,'order')) then
      return redis.error_reply('ERR invalid legacy publication counter')
    end
    if not canPublish(p.lane) then return redis.error_reply('ERR lane closed to publishing') end
    if not tick(math.min(1024,n),math.min(2048,2*n)) then return denied() end
    local mask,seen,added={},{},false
    local expiring=false
    -- Resolve all conflicts before writing. Lua errors do not undo writes.
    for first=1,(fixed and 1 or n),512 do
      local last=fixed and 1 or math.min(n,first+511)
      local old
      if first<last then
        local keys={}
        for i=first,last do keys[i-first+1]=p.rows[i].d end
        old=call('HMGET',L,unpack(keys))
      end
      for i=first,last do
        local item=fixed or p.rows[i]
        local d=item.d
        local value=seen[d] or current(d,old and old[i-first+1])
        if value then
          local sig=value
          if string.sub(value,1,1)=='{' then sig=decode(value).h
          elseif #value>44 then sig=string.sub(value,1,44) end
          if sig~=item.sig then return redis.error_reply('ERR conflicting message ID') end
          if fixed then return {0} end
          mask[i]=0
        else
          if not expiring and p.ttl and item.at and item.at+p.ttl<=now then
            if not canExpire(fixed) then return denied() end
            expiring=true
          end
          mask[i]=1
          added=true
        end
        seen[d]=item.sig
      end
    end
    if p.validateOnly or not added then return mask end
    local seq=string.format('%016.0f',call('HINCRBY',L,'order',1))
    wake(LB,L,LR,dead)
    if fixed then call('HSET',L,fixed.d,fixed.sig,'n:'..fixed.d,n) end
    local positions={}
    for first=1,n,256 do
      local state,bodies,entries,timers={},{},{},{}
      for i=first,math.min(n,first+255) do
        if fixed or mask[i]==1 then
          local item=fixed or p.rows[i]
          local m,s,b,d=item.m,item.s,item.b,item.d
          local pos
          if b then
            pos=positions[b] or 0
            positions[b]=pos+1
          end
          local exp=p.ttl and (item.at or now)+p.ttl
          local compact=p.grace==0
          local combined=compact and not b
          local k=b and blockKey(m,b,pos) or (combined and d or 'j:'..d)
          local order=sortTime(item.at or exp or 9000000000000000)..seq..string.format('%05d',i)
          local j={l=p.lane,m=m,s=s,at=item.at,exp=exp,enc=p.rows[i].enc}
          if compact and (not exp or exp>now) then
            j.o=order
            if combined then j.h=item.sig else j.id=item.id end
          else
            j.id=item.id; j.d=d; j.b=b; j.i=pos; j.g=p.grace
            if fixed then j.fixed=true end
            j.order=order..'|'..k
          end
          if exp and exp<=now then
            if not fixed and p.grace>0 then call('HSET',L,d,item.sig) end
            expire(k,j)
          else
            if not fixed and not combined then append(state,d,item.sig) end
            append(state,k,encode(j))
            append(bodies,k,body(i))
            local suffix=j.order or order..'|'..k
            append(entries,0,prefix(p.lane,m,s)..suffix)
            if m~='o' and m~='O' then append(entries,0,prefix(p.lane,m,'*')..suffix) end
            if exp then append(timers,exp,k) end
          end
        end
      end
      if #state>0 then
        call('HSET',L,unpack(state))
        call('HSET',LB,unpack(bodies))
        call('ZADD',ready,unpack(entries))
        if #timers>0 then call('ZADD',LT,unpack(timers)) end
      end
    end
    if fixed then return {1} end
    return mask
  end

  -- Each batch covers independent messages or a single fixed block.
  local function flush(batch)
    local keys,fields,letters=batch.keys,batch.fields,batch.letters
    if #keys==0 then return end
    if batch.block then
      local counter='n:'..batch.block
      if call('HINCRBY',L,counter,-#keys)==0 then
        fields[#fields+1]=counter
        if batch.grace>0 then call('ZADD',LR,now+batch.grace,batch.block)
        else fields[#fields+1]=batch.block end
      end
    end
    if batch.receipts then call('HSET',L,unpack(batch.receipts)) end
    if batch.history then call('ZADD',LR,unpack(batch.history)) end
    if #letters>0 then call('ZREM',dead,unpack(letters)) end
    call('ZREM',LT,unpack(keys))
    call('HDEL',LB,unpack(keys))
    call('HDEL',L,unpack(fields))
    freed=true
  end

  -- A matching late ACK resolves a timeout. An explicit failure is final.
  local function single(a,reason,lane,m,old,batch)
    if old==nil then old=call('HGET',L,a.d) end
    if not old then return 0 end
    local k,j
    if string.sub(old,1,1)=='{' then
      k=a.d
      j=get(k,old)
    elseif #old>44 then
      if reason or not current(a.d,old) then return 0 end
      local receipt,l,mode=string.match(old,'|([^|]+)|([^|]+)|([^|]+)$')
      if receipt==a.r and (not lane or (l==lane and mode==m)) then return 2 end
      return 0
    else
      k='j:'..a.d
      j=get(k)
    end
    if not j or j.r~=a.r then return 0 end
    if lane and (j.l~=lane or j.m~=m) then return 0 end
    if j.err then return j.err==reason and 2 or 0 end
    if reason then mark(k,j,'failed',reason)
    else
      if j.g>0 then
        -- One record covers both repeated publishes and repeated ACKs.
        local record=old..'|'..a.r..'|'..j.l..'|'..j.m
        if batch then
          batch.receipts=batch.receipts or {}
          append(batch.receipts,j.d,record)
        else call('HSET',L,j.d,record) end
      end
      finish(k,j,batch)
    end
    return 1
  end

  local function saveRange(key,r)
    if r.left==0 and r.g==0 then call('HDEL',L,key); return end
    save(key,r)
    if r.left==0 then call('ZADD',LR,now+r.g,key) end
  end
  local function settle(a,reason,lane,m)
    local key='r:'..a.r
    local value=current(key)
    if not value then return 0 end
    local r=decode(value)
    if r.b~=a.b or r.i~=a.i or (lane and (r.l~=lane or r.m~=m)) then return 0 end
    if a.index and (a.index<0 or a.index>=r.n) then return 0 end
    if not a.index and r.failed then return 0 end
    local batch,keys,records
    if not a.index and not reason and r.n>1 then
      batch={keys={},fields=r.g==0 and {key} or {},letters={}}
      keys={}
      for i=1,r.n do keys[i]=blockKey(r.m,r.b,r.i+i-1) end
      records=call('HMGET',L,unpack(keys))
    end
    local changed=false
    for i=a.index or 0,a.index or r.n-1 do
      local pos=tostring(i)
      local k=keys and keys[i+1] or blockKey(r.m,r.b,r.i+i)
      if r.done[pos] then
        if reason or r.done[pos]~=1 then return 0 end
      else
        local j=get(k,records and records[i+1])
        if not j or j.r~=a.r then return 0 end
        if j.err then return j.err==reason and 2 or 0 end
        if reason then
          mark(k,j,'failed',reason)
          r.failed=true
        else
          finish(k,j,batch)
          if not batch or r.g>0 then
            r.done[pos]=1
            r.left=r.left-1
          end
        end
        changed=true
      end
    end
    if not changed then return 2 end
    if batch then flush(batch) end
    if not batch or r.g>0 then saveRange(key,r) end
    return 1
  end
  -- Validate the entire receipt before applying mixed handler outcomes.
  local function settleMixed(a,failed)
    local key='r:'..a.r
    local value=current(key)
    if not value then return 0 end
    local r=decode(value)
    if (r.m~='u' and r.m~='U') or r.b~=a.b or r.i~=a.i or r.left~=r.n
      or r.failed or #failed==0 or #failed>r.n then return 0 end
    local reasons,keys={},{}
    for _,failure in ipairs(failed) do
      local i,err=failure[1],failure[2]
      if i<0 or i>=r.n or i%1~=0 or reasons[i] or type(err)~='string' then return 0 end
      reasons[i]=err
    end
    for i=1,r.n do keys[i]=blockKey(r.m,r.b,r.i+i-1) end
    local records=call('HMGET',L,unpack(keys))
    for i=1,r.n do
      local j=get(keys[i],records[i])
      if not j or j.r~=a.r or j.err then return 0 end
      records[i]=j
    end
    local batch={keys={},fields={},letters={}}
    for i=1,r.n do
      local err=reasons[i-1]
      if err then mark(keys[i],records[i],'failed',err)
      else
        finish(keys[i],records[i],batch)
        r.done[tostring(i-1)]=1
      end
    end
    flush(batch)
    r.failed=true; r.left=#failed
    saveRange(key,r)
    return 1
  end
  if op=='l:settle' then
    if p.reason and not p.block then
      if not (ok('HGET',L,'x') and ok('HSET',L,'x','x') and ok('ZREM',LT,'x')
        and ok('ZREM',dead,'x') and ok('ZADD',dead,0,'x')) then return denied() end
    elseif not canSettle(p.block,p.rows and #p.rows>1) then return denied() end
    if p.block and p.failed then return settleMixed(p.block,p.failed) end
    if p.block then return settle(p.block,p.reason)>0 and 1 or 0 end
    if #p.rows==1 then return single(p.rows[1],p.reason)>0 and 1 or 0 end
    local count=0
    for first=1,#p.rows,512 do
      local last=math.min(#p.rows,first+511)
      local keys,batch={},{keys={},fields={},letters={}}
      for i=first,last do keys[i-first+1]=p.rows[i].d end
      local records=call('HMGET',L,unpack(keys))
      for i=first,last do
        if single(p.rows[i],p.reason,nil,nil,records[i-first+1],batch)>0 then count=count+1 end
      end
      flush(batch)
    end
    return count
  end


if op=='l:retire' then

local job=p.job
local entries,bodies,seen,fingerprints,chunks,descriptors={},{},{},{},{},{}
local bytes=0
local inline=not p.stamp and not p.previewOnly and job.action=='archive'
local function appendRecord(meta,k,store,field,enc,text,absent)
    if #entries>=job.limit then return false end
    local legacy=store==LB
    local key=(legacy and 'l:' or 'e:')..field
    local index=seen[key]
    if not index then
        local data
        local size=0
        if not absent then
            if redis.acl_check_cmd('HSTRLEN',store,field) then
                size=call('HSTRLEN',store,field)
                if bytes+size>job.budget and #entries>0 then return false end
            end
            data=call('HGET',store,field)
            if not data then error('Missing retention payload') end
            size=#data
        end
        local cost=size
        if enc and text and not absent and string.sub(data,1,7)=='~pqz1:z' then
            -- Read the length field without decoding or inflating the text.
            local alphabet='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/'
            local n=0
            for i=21,26 do
                local v=string.find(alphabet,string.sub(data,i,i),1,true)
                if not v or #data<26 then error('Invalid retention text') end
                n=n*64+v-1
            end
            cost=math.max(cost,math.floor(n/4)%4294967296)
        elseif enc and not text and not absent and string.sub(data,1,8)=='\137PGQ\013\010\026\010' then
            local a,b,c,d=string.byte(data,11,14)
            if not d then error('Invalid retention payload') end
            cost=math.max(cost,((a*256+b)*256+c)*256+d)
        end
        if bytes+cost>job.budget and #entries>0 then return false end
        if p.memory and enc and size+cost+4194304>p.memory then error('Decoded record exceeds archive memory budget') end
        bytes=bytes+cost
        index=#chunks+1
        chunks[index]={not absent and field or false,size,legacy}
        seen[key]=index
        if job.action=='archive' then
            local digest=redis.sha1hex(data or '')
            descriptors[index]={size,digest,cost}
            fingerprints[#fingerprints+1]=digest
            if inline and p.stream and bytes>4194304 then
                inline=false
                bodies={}
            end
            if inline then bodies[index]=data or '' end
        end
    end
    local expires=job.kind=='group' and meta[4]
    if expires and (not chunks[index][4] or expires<chunks[index][4]) then chunks[index][4]=expires end
    local header=encode(meta)
    entries[#entries+1]={header,index,p.sourceIndex}
    if job.action=='archive' then fingerprints[#fingerprints+1]=redis.sha1hex(k..header..':'..index) end
    return true
end
local function authorize()
    if #entries==0 then return 0 end
    if job.action=='discard' then return end
    if job.action~='archive' then return 0 end
    if p.collect and #entries<job.limit and bytes<job.budget then return -1 end
    local stamp=redis.sha1hex(table.concat(fingerprints))
    if not p.stamp then
        if p.stream and not p.previewOnly and not inline then
            job.chunks=chunks
            job.stamp=stamp
            call('HSET',G,'#lease:'..job.id,encode(job))
        end
        return {stamp,entries,bodies,bytes,descriptors}
    end
    if stamp~=p.stamp then return 0 end
    local ok=redis.acl_check_cmd
    if not ok('HSET',G,'x','x') then error('Retention policy update denied') end
    if job.duration then
        if not p.expires or not p.receipt then return 0 end
        -- The round trip may exceed a short S3 retention window.
        if job.checkpoint then p.expires=math.max(p.expires,now+job.duration)
        elseif p.expires<=now then return 0 end
        if not ok('ZADD',idx(3),p.expires,p.receipt) then error('Archive expiry update denied') end
        call('ZCARD',idx(3))
    end
    if job.cleanup and not ok('ZREM',idx(3),job.cleanup) then error('Archive cleanup denied') end
    if job.cleanup then call('ZCARD',idx(3)) end
end
local function committed()
    if job.action=='archive' then
        if job.duration then call('ZADD',idx(3),p.expires,p.receipt) end
        if job.cleanup then call('ZREM',idx(3),job.cleanup) end
        -- A paused subscription can restore these pages when it resumes.
        if p.archived then call('ZADD',idx(4),now,p.archived) end
        p.policy.page=nil; p.policy.pending=nil
        call('HSET',G,'#retention:'..job.id,encode(p.policy))
    end
    return #entries
end

    if not canFinish(true) or not ok('ZREM',ready,'x') then return denied() end
    local failed=job.kind=='dlq'
    local base=p.lane..'|'
    local cap=failed and sortTime(now-job.afterMs) or ''
    local keys=call('ZRANGEBYLEX',failed and dead or ready,'['..base,'['..base..cap..string.char(255),'LIMIT',0,job.limit*2)
    if #keys==0 then return 0 end
    call('ZCARD',LT); call('ZCARD',LR); call('ZCARD',dead); call('ZCARD',ready)
    local actions,visited={},{}
    for _,entry in ipairs(keys) do
        if #entries>=job.limit then break end
        local k=string.match(entry,'|([^|]+)$')
        if not visited[k] then
            visited[k]=true
            local x=failed and call('HGET',L,'x:'..entry)
            local j=x and decode(x) or get(k)
            if not j or j.l~=p.lane or (failed and (not j.failed or deadKey(k,j)~=entry))
                or (not failed and (j.r or j.failed or not j.order)) then
                return redis.error_reply('ERR Invalid legacy retention record')
            end
            if not failed and j.exp and j.exp<=now then break end
            if failed and j.failed+job.afterMs>now then break end
            if not appendRecord({j.id or k,j.m,j.at or false,j.exp or false,j.r and 1 or 0,
                j.failed or false,j.reason or false,false,j.enc or false,false,
                j.b or false,j.i or false,j.err or false,x and true or false},entry,LB,k,j.enc,j.m=='t' or j.m=='T',x) then break end
            actions[#actions+1]={k,j,x and entry}
        end
    end
    local reply=authorize()
    if reply then return reply end
    for _,a in ipairs(actions) do
        local k,j,x=unpack(a)
        if x then cleanup('x:'..x)
        else
            if not failed then unlink(j)
            elseif j.b then
                local rk='r:'..j.r
                local r=get(rk)
                if r then
                    r.done[tostring(j.i-r.i)]=2
                    r.left=r.left-1
                    r.failed=true
                    saveRange(rk,r)
                end
            end
            finish(k,j)
        end
    end
    return committed()
end

  if op=='l:dead' then
    if not (ok('HGET',L,'x') and ok('HGET',LB,'x') and ok('ZSCORE',LR,'x')
      and ok('ZRANGEBYLEX',dead,'-','+') and tick(p.limit)) then return denied() end
    local base=p.lane..'|'
    local rows=call('ZRANGEBYLEX',dead,'['..base,'['..base..string.char(255),'LIMIT',0,p.limit)
    local out={}
    for _,key in ipairs(rows) do
      local k=string.match(key,'|([^|]+)$')
      local x=current('x:'..key)
      local j=x and decode(x) or get(k)
      if j and j.reason and deadKey(k,j)==key then
        local payload=not x and call('HGET',LB,k) or ''
        out[#out+1]={key,encode(j),payload}
      end
    end
    return out
  end
  if op=='l:discard' then
    if call('ZSCORE',dead,p.key)==false then return 0 end
    if not canFinish(true) then return denied() end
    local k=string.match(p.key,'|([^|]+)$')
    local x=current('x:'..p.key)
    if x then
      if decode(x).l~=p.lane then return 0 end
      cleanup('x:'..p.key)
      return 1
    end
    local j=get(k)
    if not j or j.l~=p.lane or not j.reason or deadKey(k,j)~=p.key then return 0 end
    if j.b then
      local key='r:'..j.r
      local r=get(key)
      if r then
        r.done[tostring(j.i-r.i)]=2
        r.left=r.left-1
        r.failed=true
        saveRange(key,r)
      end
    end
    finish(k,j)
    return 1
  end

  if op=='l:get' or op=='l:wait' then
    local waiting=op=='l:wait'
    local function canReadLimits()
      return ok('HGET',G,'x') and (ok('HMGET',G,'x') or #bindings(p.lane)==0)
    end
    local function canClaim()
      return ok('HGET',LB,'x') and ok('HSET',L,'x','x') and ok('ZREM',ready,'x')
        and ok('ZADD',LT,0,'x') and (ok('HSET',G,'x','x') or #bindings(p.lane)==0)
    end
    local ack=0
    if p.prev then
      local a=p.prev
      if not canSettle(a.b and a) or (p.limit>0 and not (canClaim() and canReadLimits()
        and ok('ZRANGEBYLEX',ready,'-','+'))) then return denied() end
      local state=a.b and settle(a,nil,p.lane,p.m) or single(a,nil,p.lane,p.m)
      -- Signal a repeated ACK so the router never probes another shard for it.
      if state~=1 then return {state==2 and not a.b and (p.shardIndex and 2 or 1) or 0,{}} end
      ack=1
    end
    local base=prefix(p.lane,p.m,p.shard or '*')
    local n=waiting and 1 or allowance(p.lane,p.limit)
    local cap=(waiting or not p.scheduled) and '' or sortTime(now)
    -- Borrow before splitting a block when another due item is available.
    if p.layout and not p.rebalanced and not waiting and n>0 and n<p.limit
      and (p.m=='b' or p.m=='B' or p.m=='u' or p.m=='U')
      and call('ZRANGEBYLEX',ready,'['..base,'['..base..cap..string.char(255),'LIMIT',n,1)[1] then
      return -7
    end
    if n<=0 then
      if needsCredit and call('ZRANGEBYLEX',ready,'['..base,'['..base..cap..string.char(255),'LIMIT',0,1)[1] then
        return -7
      end
      return {ack,{}}
    end
    local entries=call('ZRANGEBYLEX',ready,'['..base,'['..base..cap..string.char(255),'LIMIT',0,n)
    if #entries>0 and not waiting and not p.prev and not canClaim() then return denied() end
    local out={}
    local first,firstExpiry
    local range
    local nextEntry=1
    -- Bound read-ahead to metadata. Only fetch a payload after the block,
    -- deadline and decoder checks pass for that position.
    local multi=#entries>1 and ok('HMGET',L,'x')
    local keys,records,offset
    local skipped,refilled=false,false
    -- Buffer metadata only. Flush before a refill so a lease cannot be read twice.
    local remove,states,timers
    if #entries>1 then remove,states,timers={},{},{} end
    local function commit()
      if not states or #states==0 then return end
      call('ZREM',ready,unpack(remove))
      call('HSET',L,unpack(states))
      call('ZADD',LT,unpack(timers))
      remove,states,timers={},{},{}
    end
    while #out<n do
      local entry=entries[nextEntry]
      if not entry and skipped and not refilled then
        commit()
        entries=call('ZRANGEBYLEX',ready,'['..base,'['..base..cap..string.char(255),'LIMIT',0,n-#out+16)
        nextEntry=1
        records=nil
        entry=entries[1]
        refilled=true
      end
      if not entry then break end
      local k,j
      if multi then
        if not records or nextEntry>offset+#keys then
          offset=nextEntry-1
          keys={}
          for i=nextEntry,math.min(#entries,nextEntry+63) do
            keys[i-offset]=string.match(entries[i],'|([^|]+)$')
          end
          records=call('HMGET',L,unpack(keys))
        end
        k=keys[nextEntry-offset]
        j=get(k,records[nextEntry-offset])
      else
        k=string.match(entry,'|([^|]+)$')
        j=get(k)
      end
      nextEntry=nextEntry+1
      if not j or j.r then call('ZREM',ready,entry)
      elseif j.exp and j.exp<=now then
        if not skipped and (not canExpire(j.fixed) or (waiting and not canReadLimits())) then
          if #out>0 or ack==1 then break end
          return denied()
        end
        expire(k,j)
        skipped=true
      elseif waiting then
        if allowance(p.lane,1)==0 then return p.limit end
        return math.min(p.limit,math.max(0,j.at-now))
      elseif not j.at or j.at<=now then
        if first and (j.b~=first.b or j.i~=first.i+#out) then break end
        if j.enc and not p.decode then
          if #out>0 or ack==1 then break end
          return redis.error_reply('ERR compressed message requires a decoder')
        end
        local value=call('HGET',LB,k)
        if not value then return redis.error_reply('ERR missing legacy payload') end
        if j.b and not first then first=j end
        unlink(j,remove)
        j.order=nil
        j.r=p.tokens[j.b and 1 or #out+1]
        j.due=now+p.timeout
        local record=encode(j)
        if states then
          append(states,k,record)
          append(timers,j.due,k)
          if #states>=512 then commit() end
        else
          call('HSET',L,k,record)
          call('ZADD',LT,j.due,k)
        end
        -- Only the wire reply is abbreviated. Keep the stored lease intact
        -- for retries, dead letters, and clients using the original format.
        if p.brief then
          if #out==0 then firstExpiry=j.exp
          elseif j.b then record=(j.enc and '1' or '0')..(j.id or '')
          elseif j.m=='t' and j.exp==firstExpiry then record=(j.enc and '1' or '0')..j.id..j.r end
        end
        out[#out+1]={record,value}
      end
    end
    if waiting then return p.limit end
    if #out>0 then
      commit()
      charge(p.lane,#out)
      if first then
        range={b=first.b,i=first.i,n=#out,l=p.lane,m=p.m,g=first.g,done={},left=#out}
        save('r:'..first.r,range)
      end
    end
    return {ack,out}
  end
end

end
local reply=execute()

if p.rev then
    if (op=='g:batch' or op=='g:rate') and type(reply)=='string' then return reply end
    local result
    if type(reply)=='table' and reply.err then result='!'..reply.err
    else
        for _,item in ipairs(p.adjust or {}) do
            local store=item.consumer and C or G
            local key=item.key or consumerField(p)
            local q=decode(call('HGET',store,key))
            adjustPolicy(q,item)
            call('HSET',store,key,encode(q))
        end
        result=tostring(reply)
    end
    if p.open and result=='true' then
        call('HSET',G,'#applied',p.rev,'#reply',result,'#gate',p.layout,'#done',p.rev)
    else call('HSET',G,'#applied',p.rev,'#reply',result) end
    return result
end

idle(LB,L,LR,idx(2))
if p.leaseClock and type(reply)=='table' and #reply>0 then reply[#reply+1]=now end
return reply
end)()