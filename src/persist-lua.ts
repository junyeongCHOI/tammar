import { fairForget } from './fair-lua.js';

// The unread suffix of a plain shared frame as raw IDs, so no item is expanded.
export const persistPacket = String.raw`
local function persistPacket(f,gid)
    promote(f)
    if f.separate or f.schedule or f.map or f.times or f.ttl then return end
    local w=f.bin and 16 or 36
    local old=f.groups[gid].last
    return old,string.sub(f.ids,w*old+1,w*f.n),w
end
`;

// A saved object's restore progress keeps one bit per slot. Ranges are flat start,count pairs.
// With a page, marks the ranges in its map. Without, counts the marked slots.
export const progressLua = String.raw`
local function progress(done,ranges,page,size)
    local masks,order,marked={},{},0
    for i=1,#ranges,2 do
        for slot=ranges[i],ranges[i]+ranges[i+1]-1 do
            local j=math.floor(slot/8)+1
            if page then
                if not masks[j] then masks[j]=0 order[#order+1]=j end
                masks[j]=bit.bor(masks[j],bit.lshift(1,slot%8))
            elseif bit.band(string.byte(done,j) or 0,bit.lshift(1,slot%8))~=0 then marked=marked+1 end
        end
    end
    if not page then return marked end
    if #order==0 then return end
    table.sort(order)
    -- At least two bytes, so a map never reads as the finished marker '+'.
    local n=math.max(order[#order],math.ceil(size/8),2)
    if #done<n then done=done..string.rep('\0',n-#done) end
    local parts,from={},1
    for _,j in ipairs(order) do
        parts[#parts+1]=string.sub(done,from,j-1)
        parts[#parts+1]=string.char(bit.bor(string.byte(done,j),masks[j]))
        from=j+1
    end
    parts[#parts+1]=string.sub(done,from)
    call('HSET',idx(1),page,table.concat(parts))
end
local function leaseHolder()
    local lease=call('HGET',G,'#persist:lease')
    if not lease then return false,0 end
    local owner,expiry=string.match(lease,'^(.*)|(%d+)$')
    return owner,tonumber(expiry)
end
`;

// Persistence only reads ready jobs. A lease and the shard's epoch marker fence each holder.
export const persistLua = String.raw`
if op=='p:sources' then
    local out={}
    for i,gid in ipairs(p.gids) do out[i]={call('HGET',C,'g:'..gid) or false,call('HGET',C,'f:'..gid) or false} end
    return out
end
if op=='p:names' then return call('HSCAN',C,p.cursor,'MATCH','n:*','COUNT',1000) end
if op=='p:bodies' then return call('HMGET',B,unpack(p.keys)) end
-- Restore pages in commit order. Pages archived after the restore began stay archived.
if op=='p:pages' then
    if p.forget then
        call('DEL',idx(1),idx(2))
        call('ZREM',idx(3),p.id)
        ${fairForget}
        return {}
    end
    -- Restored jobs would only be archived again. A later resume continues.
    local gid=call('HGET',C,'n:'..p.lane..':'..p.name)
    local g=gid and config('g:'..gid)
    if g and g.paused then
        if p.start then return err('resume the subscription before restoring') end
        -- A later resume restarts or forgets the restore.
        call('ZREM',idx(3),p.id)
        return {}
    end
    for _,page in ipairs(p.done) do
        call('ZREM',idx(1),page)
        call('HDEL',idx(2),page)
    end
    -- A resume also covers pages archived during a pause that interrupted an earlier restore.
    local limit=p.start and tostring(now) or call('HGET',idx(2),'#until')
    if p.start then call('HSET',idx(2),'#until',limit) end
    if not limit then
        call('ZREM',idx(3),p.id)
        return {}
    end
    local pages=call('ZRANGEBYSCORE',idx(1),'-inf',limit,'LIMIT',p.offset,16)
    if #pages==0 and p.offset==0 then
        call('DEL',idx(2))
        call('ZREM',idx(3),p.id)
    else
        -- Maintenance continues after a failure, or while pages wait for another subscription.
        call('ZADD',idx(3),now+30000,p.id)
    end
    for _,page in ipairs(pages) do call('HSETNX',idx(2),page,'') end
    return pages
end
if op=='p:restores' then return call('ZRANGEBYSCORE',idx(1),'-inf',now,'LIMIT',0,16) end
if op=='p:progress' then
    -- Another recovery may have begun since the caller's epoch.
    if p.clear then return call('HGET',G,'#persist')==p.epoch and call('DEL',idx(1)) or 0 end
    -- Returns each object's map of restored slots, or '+' once the object is finished.
    local out={}
    for i,field in ipairs(p.fields) do
        out[i]=call('HSETNX',idx(1),field,'')==1 and '' or call('HGET',idx(1),field)
    end
    return out
end
if op=='p:lease' or op=='p:scan' then
    local owner,expiry=leaseHolder()
    local marker=call('HGET',G,'#persist') or false
    if op=='p:lease' then
        -- A held lease that is gone means the shard lost its data since.
        if owner~=p.token and (expiry>now or p.held) then return {0,marker} end
        if p.release then
            call('HDEL',G,'#persist:lease')
            return {0,marker}
        end
        if p.epoch and marker==p.expect then
            -- A recovery ends only while the shard still has every mark that the caller saw or set.
            for i,field in ipairs(p.fields or {}) do
                local saved,want=call('HGET',idx(1),field),body(i)
                if saved~=want then
                    if not saved or want=='+' then return {0,marker} end
                    for j=1,#want do
                        local b=string.byte(want,j)
                        if bit.band(string.byte(saved,j) or 0,b)~=b then return {0,marker} end
                    end
                end
            end
            for _,field in ipairs(p.fields or {}) do call('HSET',idx(1),field,'+') end
            marker=p.epoch
            call('HSET',G,'#persist',marker)
        end
        call('HSET',G,'#persist:lease',p.token..'|'..(now+p.ttl))
        return {1,marker}
    end
    -- A lapsed lease continues while no other worker has taken it or begun another epoch.
    if (owner~=p.token and expiry>now) or marker~=p.epoch then return {-1} end
    if p.ttl then call('HSET',G,'#persist:lease',p.token..'|'..(now+p.ttl)) end
    -- Members strictly below this bound became ready at least p.age ago.
    local cut=ts(now-p.age+1)
    -- Lines are gid|body|archive header. The client fetches each body once per object.
    local lines,packs,members,kinds,items={},{},{},{},0
    local function num(v) return v and string.format('%.0f',v) or 'false' end
    local function kindOf(k)
        local s=kinds[k]
        if not s then
            s=encode(k)
            kinds[k]=s
        end
        return s
    end
    -- Body bytes count once per call, so large payloads end a page before the object limit.
    local sized,bytes={},0
    local function size(body)
        if not sized[body] then
            sized[body]=true
            bytes=bytes+call('HSTRLEN',B,body)
        end
    end
    local function add(id,e,d,gid)
        if e.frame then e=packets().archiveExpired(e,id) end
        if e.ex and e.ex<=now then return true end
        items=items+1
        size(e.body)
        lines[#lines+1]=gid..'|'..e.body..'|["'..id..'",'..kindOf(e.kind)..','..num(e.at)..','..num(e.ex)..','..
            (d and d.attempt or 0)..',false,false,false,'..tostring(e.enc==true)..','..num(e.pos)..']'
        return true
    end
    local function full() return items>=p.entries or (p.bytes and bytes>=p.bytes) end
    -- A stale member is skipped. Its replacement has a new key.
    local function read(key)
        local gid=string.match(key,'^(%d+)|')
        if string.byte(key,-37)==64 then
            local f=get('P:'..string.sub(key,-37))
            local ops=packets()
            if f and ops.atHead(f,gid,key) then
                local old,ids,w
                -- A saved frame has one type. Save a customer's events one by one.
                if not f.fair then old,ids,w=ops.persistPacket(f,gid) end
                if not ids then ops.retirePacket(f,gid,function(id,e) return add(id,e,nil,gid) end)
                elseif #ids>0 and not (f.ex and f.ex<=now) then
                    items=items+1+#ids/w/64
                    size(f.body)
                    packs[#packs+1]=gid..'|'..f.body..'|'..old..'|'..w..'|'..num(f.at and f.due)..'|'..num(f.ex)..'|'..
                        tostring(f.enc==true)..'|'..kindOf(f.kind)
                    packs[#packs+1]=ids
                end
            end
        else
            local id=string.sub(key,-36)
            local d,e=delivery(row(gid,id),id)
            if d and e and d.state=='r' and eventState.queuedAs(d,e,key) then add(id,e,d,gid) end
        end
    end
    -- Each finished subscription reports when its next member turns old, or '' when none is left.
    local dues={}
    local function due(base,key)
        dues[#dues+1]=base
        dues[#dues+1]=key and string.sub(key,#base+1,#base+16) or ''
    end
    local function drain(base,c,head)
        local want=p.limit-#members
        local keys=call('ZRANGEBYLEX',R,c and (not head or c>=head) and '('..c or '['..(head or base),'('..base..cut,
            'LIMIT',0,want)
        local n=0
        for _,key in ipairs(keys) do
            if p.read and #members>0 and full() then break end
            if p.read then read(key) end
            members[#members+1]=key
            n=n+1
        end
        if n==#keys and n<want then
            due(base,call('ZRANGEBYLEX',R,'['..base..cut,'('..base..'~','LIMIT',0,1)[1])
            return true
        end
        return false,keys[n]
    end
    local after=false
    if p.bases then
        after=0
        for _,b in ipairs(p.bases) do
            if #members>=p.limit or (#members>0 and full()) or not drain(b[1],b[2]) then break end
            after=after+1
        end
    elseif p.members then
        for _,key in ipairs(p.members) do
            if #members>0 and full() then break end
            read(key)
            members[#members+1]=key
        end
    else
        -- Skip-scan each subscription and schedule class. Cursors skip members already saved.
        local pos,steps,cursors=p.from or '',0,p.cursors or {}
        while true do
            if steps>=p.steps or #members>=p.limit or full() then
                after=pos
                break
            end
            steps=steps+1
            local head=call('ZRANGEBYLEX',R,pos=='' and '-' or '('..pos,'+','LIMIT',0,1)[1]
            if not head then break end
            -- Each customer queue has its own due order.
            local base=string.match(head,'^%d+|[013]|') or string.match(head,'^%d+|2|[^\001]*\001')
            if not base then pos=head
            elseif p.upto and base>p.upto then
                after=pos
                break
            elseif head>=base..cut then
                due(base,head)
                pos=base..'~'
            else
                local finished,last=drain(base,cursors[base],head)
                if finished then pos=base..'~' elseif last then pos=last end
            end
        end
    end
    return {after,table.concat(members,'\n'),table.concat(lines,'\n'),packs,dues}
end
`;

// Restore saved jobs under their original IDs. The page bitmap applies each item once.
export const restoreLua = String.raw`
if op=='e:restore' then
    local ok=redis.acl_check_cmd
    if not (ok('HSET',S,'x','x') and ok('HSET',B,'x','x') and ok('ZADD',R,0,'x') and ok('ZADD',T,0,'x')
        and ok('ZREM',H,'x') and ok('HDEL',S,'x') and (not p.page or ok('HSET',idx(1),'x','x'))) then
        return redis.error_reply('NOPERM restore permissions required')
    end
    local invalid=eventKeysError(false,true)
    if invalid then return invalid end
    -- Recovery stops once another worker holds the shard or the shard lost its data again.
    if p.page and p.recover and leaseHolder()~=p.recover then return {} end
    -- A closed lane cannot take the jobs back. Retrying would not change that.
    local closed=not canPublish(p.lane)
    local done=''
    if p.page then
        done=call('HGET',idx(1),p.page)
        if not done or done=='+' then return {} end
    end
    local gids={}
    for i,name in ipairs(p.names) do gids[i]=call('HGET',C,'n:'..p.lane..':'..name) or false end
    local due=p.due
    if p.front and not due then
        -- Put restored jobs ahead of the subscription's oldest ready job.
        local gid=gids[1]
        local head=gid and call('ZRANGEBYLEX',R,'['..gid..'|0|','('..gid..'|0|~','LIMIT',0,1)[1]
        due=head and math.min(now,tonumber(string.sub(head,#gid+4,#gid+19))-1) or now
    end
    local out,marks,serial={},{}
    for i,x in ipairs(p.items) do
        local id,sig,kind,at,ex,enc,targets,slot=unpack(x)
        local status
        local b=slot and string.byte(done,math.floor(slot/8)+1)
        if b and bit.band(b,bit.lshift(1,slot%8))~=0 then status=0
        elseif ex and ex<=now then status=4
        elseif closed then status=6
        else
            local field=skey(id)
            local prior=call('HGET',S,field)
            local e
            if prior and string.byte(prior)~=64 then
                local h=packets().packetKey(prior) or id
                -- A finished event only guards publisher retries. The saved job still needs this delivery.
                if call('ZSCORE',H,h) then
                    -- After a loss, history means another object restored this job and it finished.
                    if p.recover then status=0
                    else
                        packets().forgetHistory(h)
                        prior=nil
                    end
                end
            end
            -- Attach only to a live event with separate deliveries. Others finish first.
            if not status and prior then
                local raw=call('HGET',S,'e:'..id)
                local b=raw and string.byte(raw)
                e=(b==35 or b==123) and get('e:'..id,raw)
                if string.byte(prior)==64 or not e or e.gid or e.parent or e.frame then status=2
                elseif string.sub(prior,1,43)~=sig then status=5 end
            end
            if not status then
                local added,missing={},0
                for _,t in ipairs(targets) do
                    local gid=gids[t]
                    if not gid then missing=missing+1
                    elseif not (e and call('HEXISTS',S,'d:'..row(gid,id))==1) then added[#added+1]=gid end
                end
                if #added==0 then status=missing>0 and 3 or 0
                else
                    if not serial then
                        serial=ts(call('HINCRBY',S,'seq',1))
                        wake(B,S,H,nil,publicationBodies)
                    end
                    if not e then
                        e={lane=A and p.lane or nil,kind=kind,at=at,ex=ex,refs=0,body=id,pos=false,grace=p.grace,enc=enc}
                        call('HSET',B,id,body(i))
                    end
                    e.refs=e.refs+#added
                    -- A live event's record also lists the receipts of finished deliveries.
                    if prior then call('HSET',S,'e:'..id,encode(e))
                    else call('HSET',S,field,sig,'e:'..id,encode(e)) end
                    local order=serial..string.format('%04d',i)
                    for _,gid in ipairs(added) do
                        ready(row(gid,id),{gid=gid,id=id,attempt=0},e,e.at or due or now,order)
                    end
                    status=1
                end
            end
        end
        out[i]=status
        if slot and status~=2 then
            marks[#marks+1]=slot
            marks[#marks+1]=1
        end
    end
    if p.page then progress(done,marks,p.page,p.size) end
    out[#out+1]=due or false
    return out
end
`;
