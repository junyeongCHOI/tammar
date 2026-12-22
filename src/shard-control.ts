import { MAX_FANOUT } from './fanout.js';
import { consumerConflict, counterLua, removalLua } from './group-script.js';

// Configuration changes fence all shards. Transfers only serialize other edits.
export const controlLua = String.raw`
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
    ${consumerConflict}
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
    ${counterLua}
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
                    local left=spare(q.credit or credit,q.used,${MAX_FANOUT})
                    if left==0 then
                        q.exhausted=true
                        result.empty={key=item.key,consumer=item.consumer,start=item.start}
                    elseif not item.consumer and left<${MAX_FANOUT} then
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
        ${removalLua}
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
`;

export const appliedLua = String.raw`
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
`;
