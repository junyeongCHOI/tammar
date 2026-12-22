import { drainSingle } from './single-lua.js';
export const counterLua = String.raw`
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
`;

// Why a subscription cannot be declared again with other settings.
export const consumerConflict = String.raw`
local function consumerConflict(g,filters,config)
    for _,f in ipairs({'ackTimeoutMs','maxRetries','retryDelayMs','retryMaxMs','required','capacity','seconds'}) do
        if g[f]~=config[f] then return 'ERR consumer group already has another policy' end
    end
    if encode(filters)~=encode(config.filters) then return 'ERR consumer group already has other filters' end
end
`;

// Run under the local script lock or while taking a shard's configuration fence.
export const removalLua = String.raw`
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
`;

// One execution covers all affected dimensions and the delivery itself.
export const groupBudgetLua = String.raw`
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

${counterLua}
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

${drainSingle}
`;

export const groupLua = String.raw`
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
            ${removalLua}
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
`;
