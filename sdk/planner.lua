-- Cross-slot edits use the same durable revisions and transfer tickets as shard-control.
-- The client forwards each wave of (shard, operation, JSON) and returns ordered replies.
local G,read,write=KEYS[1],cjson.decode,cjson.encode
local call=redis.call
local s=read(ARGV[1])
local n,layout=s.size,s.layout
assert(n>=1 and n<=256 and n%1==0 and type(layout)=='string','Invalid layout')
local gate=call('HGET',G,'#gate')
assert(gate and (gate==layout or tonumber(gate)),'Shard topology mismatch')
local wave={'run',''}
local function emit(i,op,p)
    p.layout=layout
    p.shardIndex=i
    wave[#wave+1]=tostring(i)
    wave[#wave+1]=op
    wave[#wave+1]=write(p)
end
local function send(step)
    s.step=step
    wave[2]=write(s)
    return wave
end
local function done(v)
    if v and string.sub(v,1,1)=='!' then return redis.error_reply('ERR '..string.sub(v,2)) end
    return {'done',v or ''}
end

-- Keep counts as decimal strings. Each limb and its carry fit exactly in Lua numbers.
local function parts(v)
    if #v<=9 then return 0,tonumber(v) end
    return tonumber(string.sub(v,1,-10)),tonumber(string.sub(v,-9))
end
local function decimal(h,l)
    if l>=1000000000 then h,l=h+1,l-1000000000 end
    if h==0 then return tostring(l) end
    return string.format('%.0f%09d',h,l)
end
local function add(a,b,subtract)
    local h,l=parts(a)
    local i,j=parts(b)
    if subtract then
        h,l=h-i,l-j
        if l<0 then h,l=h-1,l+1000000000 end
        if h<0 then return '0' end
    else
        h,l=h+i,l+j
        if l>=1000000000 then h,l=h+1,l-1000000000 end
    end
    return decimal(h,l)
end
local function share(v,i,offset)
    local h,l=parts(v)
    l=l+(h%n)*1000000000
    local extra=(i-offset)%n<l%n and 1 or 0
    return decimal(math.floor(h/n),math.floor(l/n)+extra)
end
local function origin(p)
    if not s.rotate then return 0 end
    local key=p.key and 'q'..p.key or 'n:'..p.lane..':'..p.name
    return tonumber(string.sub(redis.sha1hex(key),1,8),16)%n
end
local function sliced(op,p,i)
    local total=op=='e:create' and p.config.capacity or p.capacity
    local copy={}
    for k,v in pairs(p) do copy[k]=v end
    if total and total~=cjson.null then copy.slice=share(total,i,origin(p)) end
    return copy
end
local function plan(change,rows,now)
    local out={}
    for j=1,n do out[j]={} end
    local op=change.op
    if op~='g:rate' and op~='e:rate' and op~='g:batch' and op~='e:batch' then return out end
    local policies=rows[1].policies
    for _,r in ipairs(rows) do
        assert(#r.policies==#policies,'Inconsistent quota count')
    end
    for k,q in ipairs(policies) do
        local p=q.index and change.params.items[q.index+1].params or change.params
        local width=p.seconds*1000
        local changed=q.seconds~=p.seconds
        local start,hold,started=now-now%width,0,false
        for _,row in ipairs(rows) do
            local r=row.policies[k]
            assert(r.key==q.key and r.index==q.index and r.consumer==q.consumer and r.fair==q.fair
                and r.capacity==q.capacity and r.seconds==q.seconds,'Inconsistent shard policies')
            if r.start then
                started=true
                if not changed then start=math.max(start,r.start) end
            end
            hold=math.max(hold,r.hold or 0)
        end
        local total=p.capacity~=cjson.null and p.capacity or false
        local left,used,charged=total or '0',{},false
        for j,row in ipairs(rows) do
            local r=row.policies[k]
            used[j]=not changed and r.start==start and r.used or '0'
            left=add(left,used[j],true)
            if used[j]~='0' then charged=true end
        end
        if (changed and (hold>now or started)) or (q.fair and total~=q.capacity and charged) then
            hold=math.max(hold,start+width)
        end
        local offset=total and origin(p)
        for j=1,n do
            out[j][k]={key=q.key,consumer=q.consumer,start=started and start or nil,
                used=used[j],hold=hold>now and hold or nil,
                jointMax=started and total and not q.consumer and tonumber(left)<16 and tonumber(left) or nil,
                slice=total and share(total,j-1,offset) or nil,
                credit=started and total and add(used[j],share(left,j-1,offset)) or nil}
        end
    end
    return out
end

local begin
local function complete(result,proof)
    if s.ticket then
        call('HDEL',G,'#request','#transfer')
        if proof then call('HSET',G,'#empty',write(proof)) end
    else
        if gate==s.rev then
            call('HDEL',G,'#snapshot','#request')
            call('HSET',G,'#gate',layout,'#done',s.rev)
        else call('HDEL',G,'#request') end
    end
    if s.mine then return done(result) end
    return begin()
end
local function release()
    if n==1 then return complete(s.result) end
    for i=1,n-1 do emit(i,'m:release',{rev=s.rev}) end
    s.apply=nil
    return send('released')
end
local function apply(change,i)
    local p,a=change.params,s.apply
    local payload
    if p.items then
        payload={items={}}
        for j,item in ipairs(p.items) do
            local v=sliced(item.op,item.params,i)
            v.op=item.op
            payload.items[j]=v
        end
    else payload=sliced(change.op,p,i) end
    payload.rev=s.rev
    payload.instant=a.instant
    payload.blocked=a.blocked
    payload.removal=a.removal
    payload.fairHold=a.fairHold
    payload.shards=n
    payload.adjust=a.adjust[i+1]
    payload.open=a.concurrent and i>0 or nil
    emit(i,change.op,payload)
end
local function held(change)
    local rows,now,blocked,ready={},0,nil,true
    local last,firstFair=0,nil
    for j=1,n do
        if ARGV[j+1]=='0' then
            s.result=call('HGET',G,'#reply') or ''
            return release()
        end
        local r=read(ARGV[j+1])
        rows[j]=r
        r.policies=r.policies or {}
        now=math.max(now,r.now)
        blocked=blocked or r.blocked
        ready=ready and r.ready
        if r.removal~=rows[1].removal then blocked=blocked or 'Inconsistent deletion target' end
        if change.op=='g:retention' and r.retention~=rows[1].retention then
            blocked=blocked or 'Inconsistent retention subscription'
        end
        if change.op=='g:fair' then
            local q=r.policies[1] or {}
            firstFair=firstFair or q
            if q.capacity~=firstFair.capacity or q.seconds~=firstFair.seconds or q.fair~=firstFair.fair then
                blocked=blocked or 'Inconsistent fair quota configuration'
            end
            if q.start and q.used~='0' then last=math.max(last,q.start+q.seconds*1000) end
        end
    end
    local fairHold
    for _,r in ipairs(rows) do if r.now<last then fairHold=last end end
    s.apply={instant=now,blocked=blocked,removal=rows[1].removal,fairHold=fairHold,
        adjust=blocked and {} or plan(change,rows,now),concurrent=ready and not blocked}
    if s.apply.concurrent then
        for i=0,n-1 do apply(change,i) end
        s.apply=nil
        return send('concurrent')
    end
    apply(change,0)
    return send('primary')
end
local function hold(change)
    local p,op=change.params,change.op
    local opts={rev=s.rev,op=op,lane=p.lane,key=p.key,name=p.name,children=p.children~=cjson.null and p.children or nil,
        policy=op=='g:retention' and p.policy or nil,lanes=op=='g:batch' and p.items[1].params.lane~=nil}
    if p.items then opts.rates={} end
    local states,parallel={},true
    for j,v in ipairs(p.items or {change}) do
        local a=v.params
        if v.op=='g:state' then
            states[#states+1]='q'..a.key
            if a.state~='ACTIVE' and a.state~='PAUSED' then parallel=false end
        elseif v.op~='g:rate' then parallel=false end
        if v.op=='g:state' or v.op=='g:delay' or a.resume then opts.timers=true end
        if p.items and (v.op=='g:rate' or v.op=='e:rate') then
            opts.rates[#opts.rates+1]={index=j-1,key=a.key,lane=a.lane,name=a.name}
        end
    end
    if parallel then
        opts.parallel=true
        if #states>0 then opts.states=states end
    end
    for i=0,n-1 do emit(i,'m:hold',opts) end
    return send('held')
end

local function transfer(change,empty)
    local p=change.params
    p.size,p.epoch,p.ticket,p.empty=n,s.rev,s.ticket,empty
    emit(p.target,'m:quote',p)
    return send('quote')
end
local function debit(target)
    if s.donor==target then
        s.donor=(s.donor-1)%n
        s.visited=s.visited+1
    end
    if s.visited<n then
        emit(s.donor,'m:credit',{epoch=s.rev,ticket=s.ticket,items=s.needs})
        return send('paid')
    end
    for i,item in ipairs(s.needs) do
        if item.units==0 then
            s.grant[i].empty=false
            if item.more then s.more=true end
        end
    end
    emit(target,'m:credit',{epoch=s.rev,ticket=s.ticket,items=s.grant,receive=true,donor=s.donor})
    s.grant,s.needs=nil,nil
    return send('received')
end
local function payment(target,step)
    assert(ARGV[2]~='-9','Shard transfer revision mismatch')
    local v=read(ARGV[2])
    if step=='received' then return complete(s.more and not v.empty and 'more' or '1',v.empty) end
    if step=='quote' then
        if not v.needs then return complete('1') end
        s.needs,s.donor,s.visited,s.grant=v.needs,v.donor or (target-1)%n,0,{}
        for i,a in ipairs(s.needs) do
            s.grant[i]={key=a.key,consumer=a.consumer,start=a.start,units=0,empty=true}
        end
    else
        local filled=true
        for i,a in ipairs(s.needs) do
            if v[i]<0 then s.grant[i].empty=false
            else
                a.units=a.units-v[i]
                s.grant[i].units=s.grant[i].units+v[i]
            end
            if a.units>0 then filled=false end
        end
        if not filled or v[#s.needs+1]==1 then s.donor=(s.donor-1)%n end
        s.visited=filled and n or s.visited+1
    end
    return debit(target)
end

-- Only #request and the shard snapshots are authoritative after an interrupted edit.
begin=function()
    local request=s.request
    s={size=n,layout=layout,rotate=string.sub(layout,1,3)=='v2-',request=request}
    local seq,pending,ticket,empty,prev=unpack(call('HMGET',G,'#seq','#request','#transfer','#empty','#transferSeq'))
    local change
    if pending then change=read(pending)
    elseif not request then return done()
    else
        change=request
        assert(type(change.id)=='string' and type(change.params)=='table' and type(change.op)=='string','Invalid change')
        local borrow=change.op=='m:credit'
        if borrow then
            local p=change.params
            if p.name==cjson.null then p.name=nil end
            if p.groups==cjson.null then p.groups=nil end
            assert(type(p.target)=='number' and p.target>=0 and p.target<n and p.target%1==0,'Invalid credit target')
            assert(p.chunk and p.chunk>0 and p.required and p.required>=1,'Invalid credit demand')
        end
        local nextId=tonumber(borrow and (prev or '0') or (seq or '0'))+1
        assert(nextId<9007199254740992,'Revision exhausted')
        assert(redis.acl_check_cmd('HDEL',G,'#request'),'Shard recovery permissions required')
        -- Over maxmemory, a script's first write must not need memory.
        call('HDEL',G,'')
        if borrow then
            ticket=string.format('%.0f',nextId)
            call('HSET',G,'#transferSeq',ticket,'#transfer',ticket,'#request',write(change))
        else
            seq=string.format('%.0f',nextId)
            if empty then call('HDEL',G,'#empty') end
            local clock=call('TIME')
            call('HSET',G,'#seq',seq,'#request',write(change),'#helpAfter',clock[1]*1000+math.floor(clock[2]/1000)+3)
        end
    end
    s.rev,s.ticket=seq or '0',ticket or nil
    s.mine=request and request.id==change.id
    if s.mine and ticket then s.request=nil end
    if ticket then return transfer(change,empty or nil) end
    return hold(change)
end

local step=s.step
if step=='checked' then return done(ARGV[2]) end
if not step then
    if gate=='0' then
        emit(0,'m:finish',{})
        return send('redo')
    end
    return begin()
end
if step=='redo' then return begin() end
local seq,raw,ticket=unpack(call('HMGET',G,'#seq','#request','#transfer'))
if not raw or (seq or '0')~=s.rev or (ticket or nil)~=s.ticket then
    if not s.mine then return begin() end
    if s.ticket then return done('1') end
    if call('HGET',G,'#applied')==s.rev then return done(call('HGET',G,'#reply')) end
    emit(0,'m:check',{op=s.request.op,params=s.request.params})
    return send('checked')
end
local change=read(raw)
if s.ticket then return payment(change.params.target,step) end
if step=='held' then return held(change) end
if step=='released' then return complete(s.result) end
if step=='primary' then
    s.result=ARGV[2]
    if n==1 or string.sub(s.result,1,1)=='!' then return release() end
    for i=1,n-1 do apply(change,i) end
    s.apply=nil
    return send('replicated')
end
if step=='concurrent' then s.result=ARGV[2] end
assert(step=='concurrent' or step=='replicated','Invalid revision step')
for i=2,#ARGV do assert(ARGV[i]==s.result,'Shard configuration diverged') end
if step=='concurrent' and not string.find(s.result,'!',1,true) then return complete(s.result) end
return release()
