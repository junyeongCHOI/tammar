// Validate every shard before any applies a configuration change.
export const retentionValidation = String.raw`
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
`;

// Resolve only the body indexes issued for this active, authorized archive page.
export const retentionChunks = String.raw`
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
`;

// Members starting with NUL cannot collide with group names. Reserve work on the same slot.
export const retentionControl = (legacy = false) => String.raw`
if ${legacy ? "op=='l:retire'" : "op=='g:retention' or string.sub(op,1,2)=='r:' or op=='e:retire'"} then
    local function load(store,k)
        local value=call('HGET',store,k)
        return value and decode(value)
    end
    local function invalid(reason) return redis.error_reply('ERR '..reason) end
    local function consumer(lane,name) return call('HGET',C,'n:'..lane..':'..name) end
    local function field(id) return '#retention:'..id end
    local function lock(id) return '#lease:'..id end
    local function paused(q) return q and q.pausedAt or (q and q.state=='PAUSED' and q.paused) end
${legacy ? '' : String.raw`    if op=='g:retention' then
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
`}    -- Cross-lane bundles require the exact same customer memberships.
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
${legacy ? '' : String.raw`    if op=='r:next' then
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
`}    local job=load(G,lock(p.id))
    if not job or job.token~=p.token then return 0 end
${legacy ? '' : String.raw`    if op=='r:release' then return call('HDEL',G,lock(p.id)) end
`}    local t=load(G,field(p.id))
    if not t or t.revision~=job.revision or job.untilMs<=now then return 0 end
${legacy ? '' : String.raw`    if op=='r:cancel' then
        if t.pending and t.pending.page==job.page then
            t.pending=nil
            t.page=nil
            call('HSET',G,field(job.id),encode(t))
        end
        return 1
    end
`}    if job.sources then
        for _,source in ipairs(job.sources) do
            if scope(source.lane)~=job.tenant or not eligible({key=job.key,lane=source.lane,name=source.name,gid=source.gid,kind=job.kind,
                generation=job.generation,action=job.action,afterMs=job.afterMs}) then return 0 end
        end
    elseif not eligible(job) then return 0 end
${legacy ? '' : String.raw`    ${retentionChunks}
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
`}    if p.stamp then
        if not t.pending or t.pending.digest~=p.stamp or t.pending.page~=job.page then return 0 end
        job=t.pending
    end
    if ${legacy ? 'job.gid' : 'not job.gid'} then return invalid('Invalid retention route') end
    if p.stamp then job.limit=math.min(job.limit,p.count) end
    p.lane=job.lane; p.name=job.name; p.job=job; p.policy=t
end
`;

// Re-read the same bounded page after upload. Compare the full ordered membership and bodies.
export const retentionPage = String.raw`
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
`;

// Only the unclaimed suffix belongs to the ready index. Earlier receipt ranges stay live.
export const retirePacket = String.raw`
local function retirePacket(f,gid,accept,n)
    promote(f)
    local v=f.groups[gid]
    local old=v.last
    if accept then
        for i=old+1,f.n do
            local j=pos(f,i)
            local id=packetId(f,j)
            if not accept(id,expanded(f,i,j,id,0)) then return i-1-old end
        end
        return f.n-old
    end
    for i=old+1,old+n do
        mark(v,i)
        replace(v,i,'-')
        retire(f,i)
    end
    v.last=old+n
    sync(f,gid,v,old)
    storeSparse(f)
end
local function archiveExpired(e,id)
    local f=e.frame
    local a=expanded(f,e.slot,pos(f,e.slot),id,0)
    return a,f.timeout
end
`;

export const retireEvents = String.raw`
if op=='e:retire' then
    ${retentionPage}
    local ok=redis.acl_check_cmd
    if not (canSettle(ok,true) and ok('ZREM',D,'x') and ok('HGET',B,'x') and ok('ZCARD',D)) then
        return redis.error_reply('NOPERM retention settlement required')
    end
    local dead=job.kind=='dlq'
    local last=dead and ts(now-job.afterMs)..'~' or '~'
    call('ZCARD',T); call('ZCARD',H); call('ZCARD',D); call('ZCARD',R)
    local actions={}
    local function record(id,e,d,key)
        local timeout
        if e.frame then
            e,timeout=packets().archiveExpired(e,id)
            d.reason=timeout and 'ack_timeout' or 'expired'
            d.attempt=timeout and 1 or 0
            d.worker=timeout and timeout.worker
        end
        if not dead and e.ex and e.ex<=now then return false end
        return appendRecord({id,e.kind,e.at or false,e.ex or false,d and d.attempt or 0,
            d and d.failed or false,d and d.reason or false,d and d.worker or false,
            e.enc or false,e.pos or false},key,B,e.body,e.enc)
    end
    local function collect(gid,lane,limit)
        local base=gid..'|'
        local keys=call('ZRANGEBYLEX',dead and D or R,'['..base,'['..base..last,'LIMIT',0,limit)
        for _,key in ipairs(keys) do
            if #entries>=job.limit then break end
            if not dead and string.byte(key,-37)==64 then
                local body=string.sub(key,-37)
                local f=get('P:'..body)
                local ops=packets()
                if not f or f.lane~=lane or not ops.atHead(f,gid,key) then return err('Invalid retention packet') end
                local n=ops.retirePacket(f,gid,function(id,e) return record(id,e,nil,key) end)
                if n>0 then actions[#actions+1]={body,n,gid} end
                if n==0 or n<f.n-f.groups[gid].last then break end
            else
                local id=string.sub(key,-36)
                local k=row(gid,id)
                local d,e
                if dead then d,e=deadDelivery(id) else d,e=delivery(k,id) end
                if not d or not e or d.state~=(dead and 'x' or 'r')
                    or not (d.key==key or (not dead and eventState.queuedAs(d,e,key))) then
                    return err('Invalid retention delivery')
                end
                if dead and d.failed+job.afterMs>now then break end
                if not record(id,e,d,key) then break end
                actions[#actions+1]={id,nil,gid}
            end
        end
    end
    if job.sources then
        local limit=job.limit
        for i,source in ipairs(job.sources) do
            if #entries>=limit then break end
            p.sourceIndex=i
            job.limit=math.min(limit,#entries+(source.count or job.perSource))
            if job.limit>#entries then
                local failure=collect(source.gid,source.lane,job.limit-#entries)
                if failure then return failure end
            end
        end
        job.limit=limit
    else
        local failure=collect(gid,job.lane,job.limit)
        if failure then return failure end
    end
    local reply=authorize()
    if reply then return reply end
    for _,a in ipairs(actions) do
        local id,gid=a[1],a[3]
        if a[2] then
            packets().retirePacket(get('P:'..id),gid,nil,a[2])
        else
            local k=row(gid,id)
            local d,e
            if dead then d,e=deadDelivery(id) else d,e=delivery(k,id) end
            if dead then call('ZREM',D,d.key) else call('ZREM',R,eventState.readyKeys(d,e)) end
            finish(k,d,e)
        end
    end
    return committed()
end
`;

export const retireLegacy = String.raw`
if op=='l:retire' then
    ${retentionPage}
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
`;
