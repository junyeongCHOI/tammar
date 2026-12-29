import { EVENT_PAGE_BYTES } from './events.js';
import { bulk, clockValue, groupOf, joinRing, readClock, ringPlan, ringWrite, TURN } from './fair-lua.js';
import { MAX_MS } from './types.js';

// Straight-line code for the ordinary shapes of a request, run before the full script builds its functions.
// Whatever it does not recognize is left to the full script, before any write or with what is left to do.

/** The binary field of a single event in a shard that holds frames. */
const rawId = (id: string) => `struct.pack('>I4I2I2I2I6',tonumber(sub(${id},1,8),16),tonumber(sub(${id},10,13),16),
    tonumber(sub(${id},15,18),16),tonumber(sub(${id},20,23),16),tonumber(sub(${id},25),16))`;

// The call that empties the queue also deletes its state or sets the deadline of its history.
const canDrain = `(ok('ZCARD',H) and ok('DEL',S) and (not A or ok('DEL',A))
    and (p.persist or (ok('PEXPIREAT',S) and ok('PEXPIREAT',H) and ok('ZREVRANGE',H))))`;

// What the full script asks for before it settles or leases anything.
const canContinue = `(ok('HDEL',S) and ok('HDEL',B) and ok('ZREM',T) and ${canDrain} and ok('HSET',S) and ok('HINCRBY',S)
    and ok('ZADD',D) and ok('ZADD',T) and ok('ZADD',H) and ok('ZREM',R) and ok('ZADD',R) and ok('ZREM',H)
    and (not A or (ok('ZADD',A) and ok('ZREM',A) and ok('ZRANGEBYSCORE',A))))`;

// Read what the finished IDs in old left behind, which are past their deadline. Returns old and a function that
// drops it, or nothing for an unusual record.
const planForget = String.raw`
function planForget(call,S,H,old,raw)
    local byte,sub,find,match=string.byte,string.sub,string.find,string.match
    local names,stale,m,shrink={},{},0,0
    for i=1,#old do
        local id=old[i]
        names[i]=byte(id)==64 and 'P:'..id or raw and ${rawId('id')} or 's:'..id
    end
    local found=call('HMGET',S,unpack(names))
    for i=1,#names do
        local v=found[i]
        m=m+1; stale[m]=names[i]
        if byte(old[i])~=64 then
            if v then
                for j=byte(v)==126 and 34 or 44,#v,36 do m=m+1; stale[m]='t:'..sub(v,j,j+35) end
            end
        else
            local n=v and byte(v)==126 and byte(v,2)
            local meta=n and sub(v,3+16*n)
            local ref=meta and find(meta,'"refs":0',1,true) and not find(meta,'"lease":',1,true)
                and not find(meta,'"sparse":',1,true) and not find(meta,'"separate":',1,true) and match(meta,'"ref":"([@#]%d+)"')
            local groups=ref and match(meta,'"groups":(%b{})')
            if not groups then return end
            m=m+1; stale[m]='packet-reference:'..ref
            for root in string.gmatch(groups,'"%+([^"]+)"') do m=m+1; stale[m]='r:'..root end
            local ids={struct.unpack(string.rep('c16',n),v,3)}
            for j=1,n do stale[m+j]=ids[j] end
            m=m+n
            shrink=shrink+1-n
        end
    end
    return old,function()
        ${bulk('HDEL', 'S', 'stale')}
        call('ZREM',H,unpack(old))
        if shrink~=0 then call('HINCRBY',S,'history',shrink) end
    end
end
`;

// The bits of the events from first to last, in two words.
const rangeOf = String.raw`
local function rangeOf(first,last)
    return first<=32 and band(lshift(-1,first-1),rshift(-1,32-math.min(last,32))) or 0,
        last>32 and band(lshift(-1,math.max(first-32,1)-1),rshift(-1,64-last)) or 0
end
`;

// The entry of a frame in the queue of a subscription after its first events. All events of a fair one cost the same.
const entryOf = (g: string, last: string) => String.raw`(f.fair and ${g}..'|2|'..f.fair.k..'\001'..f.order..':'
    ..string.format('%d',f.fair.c*(n-${last}))..'x'..(n-${last})..':'..key or ${g}..(f.at and '|1|' or '|0|')..f.order..':'..key)`;

// Give every subscription of the frame f a state of its own. Clears w if one of them still waits in an unknown place.
const promote = String.raw`
local groups={}
for g,x in pairs(f.groups) do
    local a={last=n,parts={},nt=0}
    if x=='r' then
        if f.fair and (type(f.fair.c)~='number' or f.at and g~=gid) then w=nil; break end
        a.last=0; a.key=${entryOf('g', '0')}; a.nt=f.ex and n or 0
    elseif type(x)=='string' then a.lo=-1; a.hi=-1; a.parts[1]={first=1,n=n,root=sub(x,2)}
    else x.first=1; x.n=n; a.parts[1]=x; a.nt=n end
    groups[g]=a
end
f.groups=groups; f.sparse=true; f.left=n
w=w and groups[gid]
`;

// Events leased one at a time by one worker are kept in a string.
const expandSingles = String.raw`
if f.singles then
    local parts=w.parts
    for x=1,#f.singles,48 do
        parts[#parts+1]={first=byte(f.singles,x)-47,n=1,root=sub(f.singles,x+1,x+34),due=tonumber(sub(f.singles,x+35,x+47)),worker=f.owner}
    end
    f.singles=nil; f.owner=nil
end
`;

// Lease the next events of the frame v, up to take, or all that are left of one read in parts before. Sets took, the
// entry for the rest if it is a new one, and stays if the old one remains. A fair frame has its cost in its entry.
const claimPart = (fair: boolean) => String.raw`
local f=decode(sub(v,start))
local w=f.bin and f.seq and f.lane==lane and f.groups and f.groups[gid]
if w and f.bytes and (not f.ex or f.ex>now) and (tag==126 or f.latest and f.latest<=now) and ${fair ? "type(f.fair and f.fair.c)=='number'" : 'not f.fair'}
    and not (f.separate or f.expired or f.patch or f.clock or f.ttl or f.map or f.times) then
    local due,whole=tonumber(deadline),not f.sparse and n<=take
    if whole then
        w=w=='r' and ${entryOf('gid', '0')}==entry and {root=root,due=due,worker=p.worker} or nil
        f.groups[gid]=w
    elseif not f.sparse then
        ${fair ? '' : `-- With several shards, a long page ends before a frame it would have to split.
        if p.layout and limit>=64 and claimed>0 and tag==126 then done=true; break end`}
        ${promote}
    end
    if w and not whole and (w.key~=entry or w.special) then w=nil end
    local old,ends,open,last,one=w and not whole and w.last,due
    if old then
        last=math.min(n,old+take)
        open=0
        if f.ex and last<n then open=n-last; ends=math.min(due,f.ex) end
        -- One printable position byte, 34 receipt bytes and a 13-digit deadline.
        one=p.limit==1 and f.grace>0 and not w.parts[1] and not w.closed and #deadline==13 and not next(f.groups,next(f.groups))
            and (not f.singles or f.owner==p.worker and due>=tonumber(sub(f.singles,-13)))
        if one then
            f.singles=(f.singles or '')..string.char(48+old)..root..deadline
            f.owner=p.worker
            open=open+#f.singles/48
            ends=math.min(ends,tonumber(sub(f.singles,36,48)))
        end
    end
    if w and old and not one then
        ${expandSingles}
        ${rangeOf}
        local parts=w.parts
        local c=#parts
        for x=1,c do
            local a=parts[x]
            if a.due then
                local l,h=rangeOf(a.first,a.first+a.n-1)
                if band(w.lo or 0,l)~=0 or band(w.hi or 0,h)~=0 then w=nil; break end
                open=open+a.n
                if a.due<ends then ends=a.due end
            end
        end
        local previous=parts[c]
        if previous and not previous.due and f.grace==0 then
            -- When another subscription falls behind, only the receipt and its range are kept.
            if w then w.closed=(w.closed or '')..previous.root..string.char(47+previous.first,46+previous.first+previous.n) end
            c=c-1
        end
        parts[c+1]={first=old+1,n=last-old,due=due,root=root,worker=p.worker}
        open=open+last-old
    end
    local meta,name,stored,found=w and {bin=true,kind=f.kind,fair=f.fair,at=f.at,ex=f.ex,root=root,due=due,enc=f.enc}
    if w and old then meta.first,meta.count=old+1,last-old end
    if w and old and last-old<n then
        name=lane..(f.at and '|1|' or '|0|')..'r'..(p.shardIndex or 0)..key..f.seq
        meta.frame=name
        if (p.cache or f.reader) and ok('HEXISTS',B) then
            stored=call('HEXISTS',B,key)==1
            if not stored then w=nil end
            for _,held in ipairs(p.cache or {}) do found=found or held==name end
        end
    end
    if w then
        if claimed>0 and f.bytes>${EVENT_PAGE_BYTES}-bytes then ${fair ? 'full' : 'done'}=true; break end
        bytes=bytes+f.bytes
        local x,data,packed=#out+1,encode(meta),sub(v,3,stop)
        if found then out[x]={data}
        elseif stored and p.flight and (p.flight==f.reader or (p.window and p.window==f.window)) then
            out[x]={data,false,false,false,false,key,name}
        else
            out[x]={data,false,false,packed,tag==33 and sub(v,stop+1,start-1)}
            if name and p.flight and f.bytes<=65536 then
                f.reader=p.flight; f.window=p.window
                out[x][6]=key
            end
            frames[#frames+1]=key; bodies[#frames]=x
        end
        took=n
        if whole then
            ready=ready+1-n
            if not f.ex then extra=extra+n-1 end
        else
            w.last=last
            if last==n then w.key=nil
            ${fair ? '' : `elseif tag==33 then
                local a,b,c=byte(v,stop+3*last+1,stop+3*last+3)
                w.key=gid..(f.at and '|1|' or '|0|')..string.format('%016d',f.at+1024*a+4*b+rshift(c,6))..':'..f.seq..':'..key
            `}
            else w.key=${entryOf('gid', 'last')} end
            rest,stays=w.key~=entry and w.key,w.key==entry
            ready=ready+old-last+(w.key and 0 or 1)
            extra=extra+open-w.nt+(w.nt>0 and 1 or 0)-1
            w.nt=open
            took=last-old
        end
        records[nr+1]='r:'..root; records[nr+2]=key
        records[nr+3]='P:'..key; records[nr+4]=sub(v,1,2)..packed..sub(v,stop+1,start-1)..encode(f)
        nr=nr+4
        timers[#timers+1]=ends; timers[#timers+1]=gid..':'..key
    end
end
`;

// Some events of the frame v, from the leases in held[key]. Once every subscription is done with an event, it moves
// to the history on its own.
const ackPart = String.raw`
local f,n,at,own=decode(sub(v,start)),m,{},{}
local w=f.bin and f.lane==p.lane and f.groups and f.groups[gid]
local lo,hi,taken=0,0,{}
if type(w)~='table' or w.special or (keep~=nil and keep~=(f.grace>0)) or (f.grace>0 and byte(f.ref)~=35)
    or f.separate or f.expired or f.patch or f.clock or f.ttl or f.map or f.times then w=nil end
if w and not f.sparse then
    if w.root~=root or w.due<=now then w=nil
    elseif not whole or tonumber(count)~=n then ${promote}
    else
        -- The whole frame. Its events stay together in the history.
        w=nil
        settled,keep=true,f.grace>0
        f.groups[gid]='+'..root
        f.refs=f.refs-1
        timers[#timers+1]=gid..':'..key
        shift=shift+1-n
        total=total+n
        if f.refs==0 then nb=nb+1; bodies[nb]=key end
        if f.refs>0 or keep then
            local from=start
            if f.refs==0 then
                from=3+16*n
                f.untilMs=now+f.grace
                f.kind=nil; f.fair=nil; f.ex=nil; f.at=nil; f.order=nil; f.seq=nil; f.due=nil; f.latest=nil
                history[nh+1]=f.untilMs; history[nh+2]=key
                nh=nh+2
                moved=moved+n-1
            end
            states[ns+1]=fields[j]; states[ns+2]=(from==start and sub(v,1,1) or '~')..sub(v,2,from-1)..encode(f)
            ns=ns+2
        else
            vectors[#vectors+1]=sub(v,3,2+16*n)
            erase[#erase+1]=fields[j]; erase[#erase+1]='packet-reference:'..f.ref
            for _,x in pairs(f.groups) do erase[#erase+1]='r:'..(type(x)=='table' and x.root or sub(x,2)) end
        end
    end
end
${rangeOf}
for _,q in ipairs(type(h)=='table' and h or {h}) do
    if not w then break end
    local token=tokens[q]
    local root,picked=sub(token,1,34),byte(token,35)~=35 and picks[sub(token,1,34)]
    local base,size
    local x=f.singles and find(f.singles,root,1,true)
    if x and x%48==2 then
        -- One of the events leased one at a time.
        if tonumber(sub(f.singles,x+34,x+46))>now then base,size=byte(f.singles,x-1)-47,1 end
        f.singles=sub(f.singles,1,x-2)..sub(f.singles,x+47)
        taken[#taken+1]='r:'..root
    else
        for _,a in ipairs(w.parts) do
            if a.root==root then
                if a.due and a.due>now then base,size=a.first,a.n end
                break
            end
        end
    end
    local c=picked and #picked or tonumber(sub(token,36))
    if not base or c>size or (not picked and c<size) then w=nil; break end
    if not picked then
        local l,h=rangeOf(base,base+c-1)
        if band(lo,l)~=0 or band(hi,h)~=0 then w=nil; break end
        lo,hi=lo+l,hi+h
    end
    local k=#at
    for x=1,c do
        local slot=picked and tonumber(sub(picked[x],35),16) or x-1
        if not slot or slot>=size then w=nil; break end
        at[k+x]=base+slot; own[k+x]=picked and picked[x] or root..string.format('%02x',slot)
        if picked then
            local l,h=rangeOf(base+slot,base+slot)
            if band(lo,l)~=0 or band(hi,h)~=0 then w=nil; break end
            lo,hi=lo+l,hi+h
        end
    end
    if not w then break end
end
if w and (band(w.lo or 0,lo)~=0 or band(w.hi or 0,hi)~=0) then w=nil end
-- What the other subscriptions have finished too.
local others,l,h,digests=false,lo,hi
for _,x in pairs(w and f.groups or {}) do
    if x~=w then others=true; l,h=band(l,x.lo or 0),band(h,x.hi or 0) end
end
local ended=l~=0 or h~=0
if w and ended then
    for _,x in pairs(f.groups) do if x.closed or x.special then w=nil end end
    if w and f.grace>0 then
        digests=call('HGET',S,'packet-reference:'..f.ref)
        if not digests or #digests~=37+32*n or sub(digests,1,37)~=key then w=nil end
    end
end
if w then
    settled,keep=true,f.grace>0
    local ids,places,c={},{},0
    for x=1,ended and #at or 0 do
        local i,l1,h1=at[x]
        if others then l1,h1=rangeOf(i,i) end
        if not others or band(l,l1)~=0 or band(h,h1)~=0 then
            local slot=i
            if tag==33 then slot=1+band(byte(v,2+16*n+3*i),63) end
            c=c+1
            places[c]=slot; ids[c]=sub(v,16*slot-13,16*slot+2); at[c]=i; own[c]=own[x]
        end
    end
    if c>0 and keep then
        if f.grace~=lastGrace then lastGrace,untilMs=f.grace,string.format('%d',now+f.grace) end
        local text=string.format(string.rep('%08x-%04x-%04x-%04x-%08x%04x',c),struct.unpack('>'..string.rep('I4I2I2I2I4I2',c),table.concat(ids)))
        local owner='+'..gid..':'
        for x=1,c do
            local i,id=at[x],sub(text,36*x-35,36*x)
            local record='~'..sub(digests,6+32*places[x],37+32*places[x])..own[x]
            states[ns+1]='t:'..own[x]; states[ns+2]=owner..id
            ns=ns+2
            if others then
                for g,y in pairs(f.groups) do
                    for _,a in ipairs(y.parts) do
                        if y~=w and a.first<=i and i<a.first+a.n then
                            local token=a.root..string.format('%02x',i-a.first)
                            record=record..token
                            states[ns+1]='t:'..token; states[ns+2]='+'..g..':'..id
                            ns=ns+2
                            break
                        end
                    end
                end
            end
            states[ns+1]=ids[x]; states[ns+2]=record
            ns=ns+2
            history[nh+1]=untilMs; history[nh+2]=id
            nh=nh+2
        end
    else for x=1,c do erase[#erase+1]=ids[x] end end
    for x=1,#taken do erase[#erase+1]=taken[x] end
    w.lo=bor(w.lo or 0,lo); w.hi=bor(w.hi or 0,hi)
    f.left=f.left-c
    if c>0 then
        f.lo=bor(f.lo or 0,l); f.hi=bor(f.hi or 0,h)
        -- A receipt goes once every subscription is done with its range.
        for _,x in pairs(f.groups) do
            local left={}
            for _,a in ipairs(x.parts) do
                local l,h=rangeOf(a.first,a.first+a.n-1)
                if band(f.lo,l)==l and band(f.hi,h)==h then erase[#erase+1]='r:'..a.root
                else left[#left+1]=a end
            end
            x.parts=left
        end
    end
    local open=f.ex and w.last<n and n-w.last or 0
    local ends=open>0 and f.ex
    if f.singles=='' then f.singles=nil; f.owner=nil
    elseif f.singles then
        open=open+#f.singles/48
        ends=math.min(ends or math.huge,tonumber(sub(f.singles,36,48)))
    end
    for _,a in ipairs(w.parts) do
        if a.due then
            local l,h=rangeOf(a.first,a.first+a.n-1)
            local x,y=band(l,w.lo),band(h,w.hi)
            if x==l and y==h then a.due=nil; a.worker=nil
            else
                open=open+a.n
                while x~=0 do x=band(x,x-1); open=open-1 end
                while y~=0 do y=band(y,y-1); open=open-1 end
                if not ends or a.due<ends then ends=a.due end
            end
        end
    end
    shift=shift+open-w.nt+(w.nt>0 and 1 or 0)-(open>0 and 1 or 0)
    w.nt=open
    if f.left>0 then
        states[ns+1]=fields[j]; states[ns+2]=sub(v,1,start-1)..encode(f)
        ns=ns+2
    else
        erase[#erase+1]=fields[j]; erase[#erase+1]='packet-reference:'..f.ref
        nb=nb+1; bodies[nb]=key
    end
    if open>0 then renew[#renew+1]=ends; renew[#renew+1]=gid..':'..key
    else timers[#timers+1]=gid..':'..key end
    total=total+#at
end
`;

// One receipt of a single event. Reading S first is safe: a compact route exists only while S is empty.
const ackSingle = String.raw`
local a=pcall('HMGET',S,'t:'..token,'#bin')
local k,layout,read=a[1],a[2],not a.err and (not a[2] or a[2]=='2')
if not k then
    a=pcall('HMGET',F,'p','end','shape','t'..token)
    singleRoute=a[1]
    if singleRoute and now<tonumber(a[2]) then
        local entry=call('HGET',F,'@'..p.lane..(byte(singleRoute)==83 and '|1|' or '|0|')..p.name)
        if entry then
            local field,v,slot='t'..token,a[4],sub(entry,1,1)
            if not v then reply=0
            elseif #entry==22 then call('HDEL',F,field,sub(v,28,63)); reply=1
            elseif sub(v,1,2)=='+'..slot then reply=p.turn and 0 or 1
            elseif sub(v,1,1)~=slot then reply=0
            else
                local id=sub(v,15,50)
                local history=call('HGET',F,'a'..id) or ''
                if #history==37*(tonumber(a[3])-1) then
                    local fields={field,id,'a'..id}
                    for i=1,#history,37 do fields[#fields+1]='t'..sub(history,i+1,i+36) end
                    call('HDEL',F,unpack(fields))
                else
                    -- A delete must come first to acknowledge over maxmemory.
                    pcall('HDEL',F,'')
                    call('HSET',F,field,'+'..slot,'a'..id,history..slot..token)
                end
                reply=1
            end
        end
    elseif read and not a.err and not singleRoute and call('HGET',C,'n:'..p.lane..':'..p.name) then reply=0
    end
elseif read and byte(k)==43 then
    -- Settled before. It counts as long as its event is remembered.
    local gid=call('HGET',C,'n:'..p.lane..':'..p.name)
    if gid then
        local mine=not p.turn and sub(k,2,-38)==gid
        local untilMs=mine and pcall('ZSCORE',H,sub(k,-36))
        if type(untilMs)~='table' then reply=mine and (not untilMs or tonumber(untilMs)>now) and 1 or 0 end
    end
elseif read and sub(k,1,-38)==call('HGET',C,'n:'..p.lane..':'..p.name) then
    local id=sub(k,-36)
    local key=layout and ${rawId('id')} or 's:'..id
    local record=call('HGET',S,key)
    if record and byte(record,44)==33 then
        -- [..., false, receipt, deadline, worker, grace]. Without a grace period, the worker or false comes last.
        local _,at=find(record,',false,"'..token..'",',45,true)
        local due=at and tonumber(match(record,'^%d+',at+1))
        if due and due>now then
            local digit=byte(record,-2)
            local grace,left=digit>47 and digit<58 and match(record,',(%d+)%]$',-16),call('HLEN',B)
            if ok('HDEL',B) and (not grace and ok('HDEL',S) or grace and ok('HSET',S) and ok('ZADD',H))
                and (left>1 or ${canDrain}) and type(pcall('ZREM',T,k))=='number' then
                if grace then
                    call('ZADD',H,now+grace,id)
                    call('HSET',S,key,sub(record,1,43)..token,'t:'..token,'+'..k)
                else call('HDEL',S,key,'t:'..token) end
                call('HDEL',B,id)
                freed=left<2
                reply=1
            end
        end
    elseif record then
        -- A shared event keeps a record for each subscription and one of its own.
        a=call('HMGET',S,'d:'..k,'e:'..id)
        local d,e,refs,parent=a[1],a[2]
        if d and e and byte(d)==105 and sub(d,2,37)==token and tonumber(sub(d,38,53))>now then
            if byte(e)==35 then refs=sub(e,3,38)==id and byte(e,2)
            else
                parent=decode(e)
                refs=not parent.parent and not parent.pos and parent.body==id
                    and (parent.refs>1 or parent.grace==0) and parent.refs
            end
        end
        if refs and refs>1 and refs<=64 then
            if ok('HSET',S) and ok('HDEL',S) and type(pcall('ZREM',T,k))=='number' then
                if parent then parent.refs=refs-1; e=encode(parent) else e='#'..string.char(refs-1)..sub(e,3) end
                call('HSET',S,key,record..token,'t:'..token,'+'..k,'e:'..id,e)
                call('HDEL',S,'d:'..k)
                reply=1
            end
        elseif refs==1 then
            local left=call('HLEN',B)
            if ok('HDEL',S) and ok('HDEL',B) and (left>1 or ${canDrain}) and type(pcall('ZREM',T,k))=='number' then
                local fields={key,'e:'..id,'d:'..k,'t:'..token}
                for i=44,#record,36 do fields[#fields+1]='t:'..sub(record,i,i+35) end
                ${bulk('HDEL', 'S', 'fields')}
                call('HDEL',B,id)
                freed=left<2
                reply=1
            end
        end
    end
end
`;

// Receipts of single events. The full script goes on with the others.
const ackSingles = String.raw`
singleRoute=call('HGET',F,'p')
local gid=not singleRoute and call('HGET',C,'n:'..p.lane..':'..p.name)
eventState.gid=gid or nil
-- An ACK of several receipts also advances due timers and drops old history.
local old,clean=gid and not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
    and call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,math.min(n,128))
if old then
    local own,width,tokens,names,rest,count=gid..':',#gid+37,{},{},{},0
    for i=1,n do
        local t=ids[i]
        if #t==36 and byte(t,15)==52 then count=count+1; tokens[count]=t; names[count]='t:'..t
        else rest[#rest+1]=t end
    end
    names[count+1]='#bin'
    local found=pcall('HMGET',S,unpack(names))
    local layout,owners,events,fields,held,again=found[count+1] or false,{},{},{},0,{}
    for i=1,(not layout or layout=='2') and count or 0 do
        local k=found[i]
        if k and #k==width and find(k,own,1,true)==1 then
            local id=sub(k,-36)
            held=held+1
            tokens[held]=tokens[i]; names[held]=names[i]; owners[held]=k; events[held]=id
            fields[held]=layout and ${rawId('id')} or 's:'..id
        elseif k and #k==width+1 and not p.turn and find(k,'+'..own,1,true)==1 then again[#again+1]=sub(k,-36)
        elseif k then rest[#rest+1]=tokens[i] end
    end
    local records=held>0 and call('HMGET',S,unpack(fields))
    local ending,after,live,grace=' ',-1
    local seen,states,history,erase,ns,nh,total={},{},{},{},0,0,0
    for i=1,held do
        local token,record=tokens[i],records[i]
        -- [..., false, receipt, deadline, worker, grace]. Leases of one read differ only in the receipt.
        if record and not (find(record,ending,after,true) and find(record,token,after-36,true)==#record+after-35) then
            local _,at=find(record,',false,"'..token..'"',45,true)
            ending=at and byte(record,44)==33 and sub(record,at) or ' '
            after=-#ending
            live=(tonumber(match(ending,'^",(%d+),')) or 0)>now
            grace=match(ending,',(%d+)%]$')
            grace=grace and string.format('%d',now+grace)
        end
        if record and live and not seen[token] then
            seen[token]=true
            total=total+1
            local k,id=owners[i],events[i]
            if total<i then owners[total]=k; events[total]=id end
            if grace then
                -- A settled record keeps its signature and its receipt.
                states[ns+1]=fields[i]; states[ns+2]=sub(record,1,43)..token; states[ns+3]=names[i]; states[ns+4]='+'..k
                ns=ns+4
                history[nh+1]=grace; history[nh+2]=id
                nh=nh+2
            else erase[#erase+1]=fields[i]; erase[#erase+1]=names[i] end
        else rest[#rest+1]=token end
    end
    -- Receipts settled before count as long as their events are remembered.
    local kept,known=0,again[1] and pcall('ZMSCORE',H,unpack(again)) or again
    for i=1,known.err and 0 or #again do
        if not known[i] or tonumber(known[i])>now then kept=kept+1 end
    end
    if not found.err and not known.err and (not layout or layout=='2') and (total>0 or not rest[1]) then
        if old[1] then old,clean=planForget(call,S,H,old,layout) end
        local left=call('HLEN',B)
        if old and (total<left or ${canDrain}) and ok('HDEL',B) and (ns==0 or (ok('HSET',S) and ok('ZADD',H)))
            and (not (erase[1] or old[1]) or ok('HDEL',S)) and (not old[1] or (ok('ZREM',H) and ok('HINCRBY',S)))
            and (not rest[1] or ${canContinue})
            and type(total>0 and pcall('ZREM',T,unpack(owners,1,total)) or pcall('HDEL',S,''))=='number' then
            ${bulk('ZADD', 'H', 'history')}
            ${bulk('HSET', 'S', 'states')}
            ${bulk('HDEL', 'S', 'erase')}
            if total>0 then call('HDEL',B,unpack(events,1,total)) end
            if clean then clean() end
            freed=(total>0 or old[1]~=nil) and total>=left
            if rest[1] then p.ids=rest; eventState.done=total+kept else reply=total+kept end
        end
    end
end
`;

// Receipts of whole frames. Those of one subscription that hold the rest of a frame, in any number.
const ackFrames = String.raw`
local gid=pcall('HGET',C,'n:'..p.lane..':'..p.name)
local names,tokens,picks,leases=type(gid)=='string' and {},{},{},0
for i=1,names and n or 0 do
    local t=ids[i]
    local sign=byte(t,15)==56 and byte(t,35)
    if not sign then names=nil; break end
    local root=sub(t,1,34)
    if sign~=35 and picks[root] then picks[root][#picks[root]+1]=t
    else
        leases=leases+1
        names[leases]='r:'..root; tokens[leases]=t
        if sign~=35 then picks[root]={t} end
    end
end
-- An ACK of several receipts also advances due timers and drops old history.
local old,clean={}
if names and n>1 then
    if call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1] then names=nil
    else old=call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,math.min(n,128)) end
end
if names then
    eventState.gid=gid
    names[leases+1],names[leases+2],names[leases+3]='#bin','timers','history'
    local keys=pcall('HMGET',S,unpack(names))
    if keys[leases+1]=='2' then
        local lane,head='"lane":"'..p.lane..'","refs":','{\n"lane":"'..p.lane..'","refs":'
        local lease,member='\n"groups":{"'..gid..'":{"root":"','"'..gid..'":'
        local timers,states,history,bodies,erase,vectors,rest,renew={},{},{},{},{},{},{},{}
        local total,shift,nb,ns,nh,moved,again=0,0,0,0,0,0,0
        local keep,lastGrace,untilMs
        -- The lease of each frame, or a list of several.
        local held,order={},{}
        for i=1,leases do
            local key=keys[i]
            local h=key and held[key]
            if not key or byte(key)~=64 then rest[#rest+1]=i
            elseif not h then held[key]=i; order[#order+1]=key
            elseif type(h)=='table' then h[#h+1]=i
            else held[key]={h,i} end
        end
        for first=1,#order,96 do
            local fields={}
            for j=1,math.min(#order-first+1,96) do fields[j]='P:'..order[first+j-1] end
            local found=call('HMGET',S,unpack(fields))
            for j=1,#fields do
                local key,v,settled=order[first+j-1],found[j]
                local h=held[key]
                local whole=type(h)=='number'
                local i=whole and h or h[1]
                local token=tokens[i]
                local root,count,tag,m=sub(token,1,34),sub(token,36),byte(v or '',1,2)
                if whole and byte(token,35)~=35 then
                    -- Every event of the frame, in order, is its whole range.
                    local picked=picks[root]
                    for x=1,#picked==m and m or 1 do whole=whole and #picked==m and tonumber(sub(picked[x],35),16)==x-1 end
                    count=tostring(m)
                end
                local start=(tag==126 or tag==33) and m and m>0 and m<=64 and 3+(tag==33 and 19 or 16)*m
                local refsAt=start and whole and m==tonumber(count) and find(v,head,start,true)==start and start+#head
                if refsAt and find(v,'1,\t"n":'..count..',"bytes":',refsAt,true)==refsAt then
                    -- The last subscription. Match the header instead of decoding it.
                    local bytes,off=match(v,'^(%d+),"body":"()',refsAt+16+#count)
                    local pos=off and find(v,key,off,true)==off and find(v,',\t"ref":',off+37,true)
                    local ref,grace
                    if pos then ref,grace=match(v,'^,\t"ref":"([@#]%d+)","grace":(%d+),',pos) end
                    local _,last=find(v,lease..root..'","due":',pos or #v,true)
                    local due=last and match(v,'^(%d+)[,}]',last+1)
                    local kept=grace~='0'
                    if ref and due and tonumber(due)>now and find(v,'\n',last+1,true)==#v-2
                        and (not kept or byte(ref)==35) and (keep==nil or keep==kept) then
                        keep=kept
                        settled=true
                        nb=nb+1; bodies[nb]=key
                        if kept then
                            if grace~=lastGrace then lastGrace,untilMs=grace,string.format('%d',now+grace) end
                            history[nh+1]=untilMs; history[nh+2]=key
                            nh=nh+2
                            states[ns+1]=fields[j]
                            states[ns+2]='~'..sub(v,2,2+16*m)..'{"n":'..count..',"bin":true,"enc":true,"bytes":'..bytes..','..lane
                                ..'0,"body":"'..key..'","ref":"'..ref..'","grace":'..grace..',"untilMs":'..untilMs
                                ..',"groups":{'..member..'"+'..root..'"}}'
                            ns=ns+2
                            moved=moved+m-1
                        else
                            vectors[#vectors+1]=sub(v,3,2+16*m)
                            erase[#erase+1]=fields[j]; erase[#erase+1]='packet-reference:'..ref; erase[#erase+1]=names[i]
                        end
                    end
                elseif refsAt then
                    -- The others still need it. Only their count and this lease change.
                    local refsEnd=find(v,',',refsAt,true)
                    local refs=refsEnd and tonumber(sub(v,refsAt,refsEnd-1))
                    local split=refs and refs>1 and find(v,',\n"groups":{',refsEnd,true)
                    if split and byte(v,split+12)~=10 then
                        local _,stop=find(v,member,split+12,true)
                        local lead='{"root":"'..root..'","due":'
                        local due=stop and sub(v,stop+1,stop+#lead)==lead and match(v,'^(%d+)[,}]',stop+#lead+1)
                        local after=due and tonumber(due)>now and find(v,'\n',stop+#lead+1,true)
                        if after then
                            settled=true
                            states[ns+1]=fields[j]
                            states[ns+2]=sub(v,1,refsAt-1)..(refs-1)..sub(v,refsEnd,stop)..'"+'..root..'"'..sub(v,after)
                            ns=ns+2
                        end
                    end
                elseif start and not find(v,'"+'..root,start,true) then
                    ${ackPart}
                end
                if not settled and start and byte(token,35)==35 and find(v,member..'"+'..root..'"',start,true)
                    and not find(v,'"sparse":true',start,true) then
                    -- Settled before. It counts as long as the frame is remembered.
                    local untilMs=match(v,'"untilMs":(%d+)',start)
                    settled,refsAt=true,nil
                    if not p.turn and (not untilMs or tonumber(untilMs)>now) then again=again+math.min(tonumber(count),m) end
                end
                if not settled then for _,q in ipairs(type(h)=='table' and h or {h}) do rest[#rest+1]=q end
                elseif refsAt then
                    timers[#timers+1]=gid..':'..key
                    shift=shift+1-m
                    total=total+m
                end
            end
        end
        if old[1] then old,clean=planForget(call,S,H,old,true) end
        if old and (total>0 or not rest[1]) then
            local left=nb>0 and call('HLEN',B) or 1
            if nb<left and (total>0 or not old[1]) or ${canDrain} then
                if shift~=0 then
                    states[ns+1]='timers'; states[ns+2]=(keys[leases+2] or 0)+shift
                    ns=ns+2
                end
                if moved>0 then states[ns+1]='history'; states[ns+2]=(keys[leases+3] or 0)+moved end
                if (not states[1] or ok('HSET',S)) and (nh==0 or ok('ZADD',H)) and (nb==0 or ok('HDEL',B))
                    and (not (erase[1] or old[1]) or ok('HDEL',S)) and (not old[1] or (ok('ZREM',H) and ok('HINCRBY',S)))
                    and (not rest[1] or ${canContinue}) and (not renew[1] or ok('ZADD',T))
                    and type(timers[1] and pcall('ZREM',T,unpack(timers)) or pcall('HDEL',S,erase[1] or '',unpack(erase,2)))=='number' then
                    if not timers[1] then erase={} end
                    ${bulk('HSET', 'S', 'states')}
                    if renew[1] then call('ZADD',T,unpack(renew)) end
                    if nh>0 then ${bulk('ZADD', 'H', 'history')} end
                    if nb>0 then ${bulk('HDEL', 'B', 'bodies')} end
                    freed=nb>=left or total==0 and old[1]~=nil
                    if erase[1] and freed and not rest[1] and call('ZCARD',H)==0 and call('ZCARD',R)==0
                        and call('ZCARD',T)==0 and call('ZCARD',D)==0 then
                        -- Nothing refers to the state any more.
                        call('DEL',S)
                        if A then call('DEL',A) end
                        freed=false
                    elseif erase[1] then
                        local data=table.concat(vectors)
                        for i=1,#data,8192 do
                            local fields={struct.unpack(string.rep('c16',math.min(512,(#data-i+1)/16)),data,i)}
                            fields[#fields]=nil
                            call('HDEL',S,unpack(fields))
                        end
                        ${bulk('HDEL', 'S', 'erase')}
                    end
                    if clean then clean() end
                    if rest[1] then
                        p.ids={}
                        for _,q in ipairs(rest) do
                            local token=tokens[q]
                            for _,t in ipairs(byte(token,35)~=35 and picks[sub(token,1,34)] or {token}) do p.ids[#p.ids+1]=t end
                        end
                        eventState.done=total+again
                    else reply=total+again end
                end
            end
        end
    end
end
`;

// The leased form of one event, with a record of its own or shared by several subscriptions.
const leaseSingle = String.raw`
local k,value,enc,shared=gid..':'..id
if byte(v,44)==33 then
    -- [group, type, time, expiry, codec flag, order, false, false, false, grace]
    local from,to=find(v,',"'..sub(entry,#pre+1,-38)..'"',45,true)
    local lead=from and sub(v,45,from-1)
    if lead and sub(lead,1,#own)==own and not find(lead,'#',1,true) then
        local expires='false'
        enc='false'
        if sub(lead,-12)~=',false,false' then expires,enc=match(lead,',([^,]+),(%a+)$') end
        if enc and (expires=='false' or (tonumber(expires) or 0)>now) then
            value=lead..',false,"'..token..'",'..deadline..','..(worker or 'false')..(#v-to>2 and sub(v,to+19) or ']')
        end
    end
else
    local a=call('HMGET',S,'d:'..k,'e:'..id)
    local e=a[2]
    if e and a[1]=='r'..sub(entry,#gid+2,-38) then
        shared=true
        if byte(e)==35 then
            local expires
            expires,enc=match(e,',([^,]+),(%a+)%]$',-24)
            if enc and sub(e,3,38)==id and not find(e,'#',40,true) and (expires=='false' or (tonumber(expires) or 0)>now) then
                value=own..sub(e,40,-2)..',false,"'..token..'",'..deadline..']'
            end
        else
            e=decode(e)
            if not e.pos and not e.parent and e.body==id and not find(e.kind,'#',1,true) and (not e.ex or e.ex>now) then
                enc=e.enc and 'true'
                value=encode({gid,e.kind,e.at,e.ex,e.enc or false,false,token,now+timeout})
            end
        end
    end
end
`;

const claimSingle = String.raw`
local id=sub(entry,-36)
${leaseSingle}
if value then
    if loaded[i]==nil then
        -- Read a few bodies ahead. More could take far too much memory, as their sizes are unknown.
        local ids={id}
        for j=i+1,math.min(count,i+3,i+limit-claimed-1) do
            if byte(page[j],-37)==64 then break end
            ids[#ids+1]=sub(page[j],-36)
        end
        if ids[2] then
            local read=call('HMGET',B,unpack(ids))
            for j=1,#ids do loaded[i+j-1]=read[j] end
        else loaded[i]=call('HGET',B,id) end
    end
    local data=loaded[i]
    if data and limit>1 then
        local weight=#data
        if enc=='true' then
            local a,b,c,d=byte(data,11,14)
            weight=math.max(weight,((a*256+b)*256+c)*256+d)
        end
        bytes=bytes+weight
        if claimed>0 and bytes>${EVENT_PAGE_BYTES} then done=true; break end
    end
    if data then
        if shared then records[nr+1]='d:'..k; records[nr+2]='i'..token..'000'..deadline..(p.worker or '')
        else records[nr+1]=names[i]; records[nr+2]=sub(v,1,44)..value end
        records[nr+3]='t:'..token; records[nr+4]=k
        nr=nr+4
        timers[#timers+1]=deadline; timers[#timers+1]=k
        out[#out+1]={value,data,id}
        took=1
    end
end
`;

// A claim of one event, without the tables of a page.
const claimOne = String.raw`
local entry=page[1]
local id=sub(entry,-36)
local a=sub(entry,-42,-38)~='retry' and pcall('HMGET',S,'#bin','s:'..id)
if a and not a.err then layout,known=a[1] or false,true end
if known and (not layout or layout=='2') then
    local key=layout and ${rawId('id')} or 's:'..id
    local v,token=layout and call('HGET',S,key) or a[2],seed
    if v then
        ${leaseSingle}
        local data=value and call('HGET',B,id)
        if old[1] then old,clean=planForget(call,S,H,old,layout) end
        if data and old and ok('HSET',S) and ok('ZADD',T)
            and (not old[1] or (ok('HDEL',S) and ok('ZREM',H) and ok('HINCRBY',S)))
            and type(pcall('ZREM',R,entry))=='number' then
            if shared then call('HSET',S,'d:'..k,'i'..token..'000'..deadline..(p.worker or ''),'t:'..token,k)
            else call('HSET',S,key,sub(v,1,44)..value,'t:'..token,k) end
            call('ZADD',T,deadline,k)
            if clean then clean() end
            reply={{value,data,id}}
            if p.leaseClock then reply[2]=now end
        end
    end
end
`;

// The start of a claim. Sets timeout if nothing is in the way of ordinary deliveries.
const openClaim = String.raw`
local lane,limit=p.lane,p.limit
singleRoute=call('HGET',F,'p')
local gid=not singleRoute and call('HGET',C,'n:'..lane..':'..p.name)
local policy=gid and call('HGET',C,'g:'..gid)
eventState.gid,eventState.raw=gid or nil,policy or nil
local timeout=policy and find(policy,'"capacity":false',1,true) and not find(policy,'"paused":true',1,true)
    and match(policy,'"ackTimeoutMs":(%d+)')
local most=limit<16 and 16 or limit>256 and 256 or limit
if policy and not timeout then
    -- A subscription that is paused or has used up its window reads nothing,
    -- but its expired leases and old history still move on.
    local g=decode(policy)
    eventState.policy=g
    local cap,used=g.capacity,g.used or '0'
    local closed=g.paused or (cap and not g.slice and not g.credit and g.start==now-now%(g.seconds*1000)
        and (#used>#cap or (#used==#cap and used>=cap)))
    local layout=closed and not p.probe and pcall('HGET',S,'#bin')
    if closed and not p.probe and (not layout or layout=='2') and not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
        and not call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1)[1] then reply={} end
end
if timeout then
    eventState.links=call('HGET',G,'l'..lane) or '[]'
    eventState.due=eventState.links=='[]' and call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,most) or nil
    if not eventState.due or eventState.due[1] then timeout=nil end
end
`;

// Lease the frame v of the entry: all of it by swapping its state, or the next events of it.
const claimFrame = (fair: boolean) => String.raw`
local key,tag,n=sub(entry,-37),byte(v,1,2)
if (tag==126 or tag==33) and n and n>0 and n<=64 then
    -- A whole due frame reuses its header. Tabs delimit the fields that matter here.
    local stop=2+16*n
    local start=stop+1+(tag==33 and 3*n or 0)
    local root=sub(token,1,14)..'8'..sub(token,16,34)
    local width,bytesOf,at
    if ${fair ? 'take==n' : 'n<=limit-claimed'} and sub(v,start,start+#head-1)==head then
        width,bytesOf,at=match(v,'^%d+,\t"n":(%d+),"bytes":(%d+),()',start+#head)
    end
    local stamp='"body":"'..key..'","order":"'..${fair ? "sub(entry,cut+1,find(entry,':',cut+18,true)-1)" : 'sub(entry,#pre+1,-39)'}..'"'
    local split
    if at and tonumber(width)==n and sub(v,at,at+#stamp-1)==stamp then
        at=at+#stamp
        local latest=tag==33 and tonumber((match(v,'^,"latest":(%d+),',at)))
        split=(tag==126 or latest and latest<=now) and find(v,',\t"ref":',at,true)
    end
    at=split and find(v,',\t"ex":',split+2,true)
    split=at and find(v,',\n"groups":',at+2,true)
    local meta,expiry,visible,_,stopAt=split and sub(v,at+2,split-1)
    if meta then expiry,visible=match(meta,'^"ex":(%w+),"at":(%w+),') end
    if expiry and (expiry=='false' or tonumber(expiry)>now) and ${fair ? "visible=='false'" : "(visible=='false')~=scheduled"} then
        _,stopAt=find(v,member,split+11,true)
    end
    if stopAt then
        local cost=tonumber(bytesOf)
        if claimed>0 and cost>${EVENT_PAGE_BYTES}-bytes then ${fair ? 'full' : 'done'}=true; break end
        bytes=bytes+cost
        local lease,packed='"root":"'..root..'","due":'..deadline,sub(v,3,stop)
        records[nr+1]=field
        records[nr+2]=sub(v,1,2)..packed..sub(v,stop+1,stopAt-3)..'{'..lease..(worker and ',"worker":'..worker or '')..'}\n'..sub(v,stopAt+1)
        records[nr+3]='r:'..root; records[nr+4]=key
        nr=nr+4
        ready=ready+1-n
        if expiry=='false' then extra=extra+n-1 end
        took=n
        local x=#out+1
        out[x]={'{'..meta..','..lease..'}',false,false,packed,tag==33 and sub(v,stop+1,start-1)}
        frames[#frames+1]=key; bodies[#frames]=x
        timers[#timers+1]=deadline; timers[#timers+1]=gid..':'..key
    elseif find(v,member,start,true) or byte(v,start+1)==34 then
        ${fair ? '' : 'local take=limit-claimed'}
        ${claimPart(fair)}
    end
end
`;

// Whole frames and single events in order, for a subscription without limits. The full script goes on with the rest,
// such as part of a frame.
const claimPage = String.raw`
local scheduled=p.scheduled
if timeout then
    local pre=gid..(scheduled and '|1|' or '|0|')
    local lo,hi='['..pre,'['..pre..string.format('%016d',now)..'~'
    local old,clean=call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,most)
    local out,claimed,bytes,frames,bodies={},0,0,{},{}
    local gone,records,timers,nr,ready,extra={},{},{},0,0,0
    local deadline=string.format('%d',now+timeout)
    local worker,seed=p.worker and encode(p.worker),p.seed
    local head,member,own='{\n"lane":"'..lane..'","refs":','"'..gid..'":"r"','["'..gid..'",'
    -- Only the layout with frames is known here. Its single events are named by their binary ID.
    local layout,known,counters,base='2'
    -- Whether the claim is full or has read every due entry, and whether it met one for the full script.
    local done,unusual,rest,stays=false,false
    local size=limit>1 and math.ceil(limit/64) or 1
    local page=call('ZRANGEBYLEX',R,lo,hi,'LIMIT',0,size)
    if page[1] and byte(page[1],-37)~=64 then
        if limit==1 or sub(page[1],-42,-38)=='retry' then
            unusual=true
            ${claimOne}
        else
            layout,known=call('HGET',S,'#bin') or false,true
            size=math.min(256,limit)
            page=nil
        end
    end
    while not done and not unusual do
        page=page or call('ZRANGEBYLEX',R,lo,hi,'LIMIT',0,size)
        local count,names=#page,{}
        if count==0 then
            if not known then
                layout,known=pcall('HGET',S,'#bin') or false,true
                unusual=layout and layout~='2'
            end
            done=true
            break
        end
        for i=1,count do
            local entry=page[i]
            if byte(entry,-37)==64 then names[i]='P:'..sub(entry,-37)
            else
                local id=sub(entry,-36)
                names[i]=layout and ${rawId('id')} or 's:'..id
            end
        end
        if not counters then names[count+1],names[count+2],names[count+3]='#bin','ready','timers' end
        local found=pcall('HMGET',S,unpack(names))
        if found.err then unusual=true; break end
        if not counters then
            counters={found[count+2],found[count+3]}
            unusual=layout~=(found[count+1] or false)
            layout,known=found[count+1] or false,true
            if unusual then break end
        end
        local loaded={}
        for i=1,count do
            local entry,v,field,took=page[i],found[i],names[i]
            local token=seed
            if claimed>0 then
                -- The odd stride keeps 24-bit prefixes unique within the call. The first two digits name the shard.
                base=base or tonumber(sub(seed,3,8),16)
                token=string.format('%s%06x%s',sub(seed,1,2),(base+claimed*10368889)%16777216,sub(seed,9))
            end
            if v and byte(entry,-37)==64 then
${claimFrame(false)}
            elseif v then
                ${claimSingle}
            end
            if done then break end
            if not took then unusual=true; break end
            if not stays then gone[#gone+1]=entry end
            claimed=claimed+took
            if claimed==limit then done=true; break end
        end
        if count<size then done=true end
        if not done and not unusual then
            lo,page='('..page[count]
            size=claimed<16*#out and math.min(256,limit-claimed) or math.ceil((limit-claimed)*#out/claimed)+1
        end
    end
    local missing=false
    if frames[1] then
        local found=call('HMGET',B,unpack(frames))
        for i=1,#frames do
            if found[i] then out[bodies[i]][2]=found[i] else missing=true end
        end
    end
    if reply then
    elseif missing or claimed==0 and unusual then
        eventState.page=not missing and not old[1] and limit==1 and page
        if known then eventState.layout=layout end
        eventState.old,eventState.tried=old,not missing
    else
        if old[1] and not unusual then old,clean=planForget(call,S,H,old,layout) end
        if old and (claimed==0 or (ok('HSET',S) and ok('ZADD',T)))
            and (not old[1] or unusual or (ok('HDEL',S) and ok('ZREM',H) and ok('HINCRBY',S)))
            and (not unusual or ${canContinue}) and (claimed>0 or not old[1] or ${canDrain})
            and (not rest or ok('ZADD',R))
            and (claimed==0 or type(gone[1] and pcall('ZREM',R,unpack(gone)) or pcall('HDEL',S,''))=='number') then
            if claimed>0 then
                if ready~=0 then records[nr+1]='ready'; records[nr+2]=(counters[1] or 0)+ready; nr=nr+2 end
                if extra~=0 then records[nr+1]='timers'; records[nr+2]=(counters[2] or 0)+extra end
                ${bulk('HSET', 'S', 'records')}
                ${bulk('ZADD', 'T', 'timers')}
                if rest then call('ZADD',R,0,rest) end
            end
            if unusual then
                eventState.partial,eventState.old,eventState.layout={out,claimed,bytes},old,layout
                eventState.tried=true
            else
                if clean then clean() end
                reply=out
                if claimed==0 then
                    freed=old[1]~=nil
                    if p.probe and limit>1 and call('ZCARD',R)==0 then reply=-11 end
                elseif p.leaseClock then out[#out+1]=now end
            end
        end
    end
end
`;

// Whether the lane takes new events: it has no quota groups, or its permit is current. gate is false if not.
const publishGate = String.raw`
local gate
if p.layout then
    gate=pcall('HMGET',G,'#gate','#publishEpoch','o'..p.lane,'l'..p.lane)
    if gate[1]~=p.layout or (gate[3]~=(gate[2] or '0') and (gate[4] or '[]')~='[]') then gate=false end
else
    gate=pcall('HMGET',G,'#policy','o'..p.lane,'l'..p.lane)
    if gate.err or ((not gate[1] or gate[1]~=gate[2]) and (gate[3] or '[]')~='[]') then gate=false end
end
if gate then verifiedLane=p.lane end
`;

// The usual forms of a route: every type for one subscription, the filters of all, or a list for each.
const readRoute = String.raw`
local route=call('HGET',C,'route:'..p.lane)
local only=route and match(route,'^%[%["(%d+)"%],%["%*"%]%]$')
only=only and {only}
local filters=route and not only and decode(route)
if filters and not (filters[1] and filters[2]) then filters=false end
`;

// Set dest to the subscriptions for kind.
const matchRoute = String.raw`
if filters then
    dest={}
    for i=1,filters[3] and #filters[1] or 1 do
        for _,f in ipairs(filters[3] and filters[3][i] or filters[2]) do
            if f=='*' or f==kind or (sub(f,-2)=='.*' and sub(kind,1,#f-1)==sub(f,1,-2)) then
                if filters[3] then dest[#dest+1]=filters[1][i] else dest=filters[1] end
                break
            end
        end
    end
end
`;

// Whether a known event was stored exactly like this and has not expired.
// A record of its own starts with the digest, a frame has one for each event.
const knownEvent = String.raw`
local frames={}
local function stands(prior,field,id,sig)
    local owner,raw=sub(prior,1,43)==sig and id
    if byte(prior)==126 then owner,raw=id,sub(prior,2,33)
    elseif byte(prior)==35 then
        local f=frames[prior]
        if not f then
            f={call('HGET',S,'packet-reference:'..prior)}
            f[2]=f[1] and call('HGET',S,'P:'..sub(f[1],1,37)) or ''
            frames[prior]=f
        end
        local parent,v=f[1],f[2]
        local tag,n=byte(v,1,2)
        local pos=(tag==126 or tag==33) and find(v,field,3,true)
        if pos and pos%16==3 and pos<2+16*n and #parent==37+32*n then
            owner,raw=sub(parent,1,37),sub(parent,2*pos+32,2*pos+63)
        end
    end
    if raw then
        local digits,text='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_',{}
        for i=1,31,3 do
            local a,b,c=byte(raw,i,i+2)
            local w=a*65536+b*256+(c or 0)
            for shift=18,c and 0 or 6,-6 do
                local k=bit.band(bit.rshift(w,shift),63)+1
                text[#text+1]=sub(digits,k,k)
            end
        end
        if table.concat(text)~=sig then owner=nil end
    end
    local expiry=owner and pcall('ZSCORE',H,owner)
    return owner and type(expiry)~='table' and (not expiry or tonumber(expiry)>now)
end
`;

// One new event, for its customer or without one.
const publishOne = String.raw`
local bodies=pcall('HLEN',B)
if bodies==0 then singleRoute=call('HGET',F,'p') elseif type(bodies)=='number' then singleRoute=false; eventState.bodies=bodies end
local x=p.items[1]
if type(bodies)=='number' and not singleRoute and not x[6] and not x[9] and x[10]==nil and not find(ARGV[2],'\\',1,true) then
    ${publishGate}
    local kind,cost,key=x[3]
    if p.fair then
        local first=find(kind,'#',1,true)
        cost,key=match(kind,'^(%d+)#(.+)$',first and first+1 or 1)
        kind=first and sub(kind,1,first-1) or kind
    end
    ${readRoute}
    local dest=only
    ${matchRoute}
    local id,at=x[1],x[4]
    local a=gate and dest and #dest<=64 and pcall('HMGET',S,'#bin','seq','s:'..id)
    local field=a and not a.err and (a[1]=='2' and ${rawId('id')} or not a[1] and 's:'..id)
    local prior=field and (a[1] and call('HGET',S,field) or a[3])
    if prior then
        ${knownEvent}
        eventState.layout,eventState.prior=a[1] or false,{prior}
        if stands(prior,field,id,x[2]) then reply={0} end
    elseif field and not dest[1] then reply=redis.error_reply('ERR no subscriber for event type')
    elseif field and (bodies>0 or (ok('PERSIST',S) and ok('PERSIST',H)))
        and ok('HSET',S) and ok('HSET',B) and (not p.ttl or (type(pcall('ZCARD',T))=='number' and ok('ZADD',T))) then
        local gid,serial=dest[1],(a[2] or 0)+1
        local due=at or now
        local ex=p.ttl and string.format('%d',due+p.ttl)
        local order=string.format('%016d:%016d0001',due,serial)
        -- A keyed event also needs a place in the ring, unless its customer has one.
        local name,place,clocks,drop,tags,ring,allowed=nil,nil,nil,nil,nil,nil,true
        if cost and not at and not dest[2] then
            ring,tags,name=KEYS[15],KEYS[16],gid..'|'..key
            local found=pcall('HMGET',tags,name,gid)
            local old=found[1]
            allowed=not found.err
            if allowed and (not old or byte(old)==112) then
                allowed=ok('HSET',tags) and ok('ZADD',ring) and ok('ZREM',ring)
                local own,tag
                if old then
                    own=sub(old,2)
                    drop=gid..'}'..own..key
                    own=tonumber(own)
                end
                ${readClock('clock', 'start', 'found[2]')}
                local after=start
                ${joinRing('clock', 'start', 'after', 'cost', 'own')}
                place=string.format('%016d',tag)
                clocks=${clockValue("string.format('%016d',clock)", "string.format('%016d',after)")}
            end
        end
        if not dest[2] and allowed then
            local entry=cost and (at and gid..'|3|'..order..':'..id or gid..'|2|'..key..'\001'..order..':'..cost..':'..id)
                or gid..(at and '|1|' or '|0|')..order..':'..id
            if type(pcall('ZADD',R,0,entry))=='number' then
                call('HSET',S,'seq',string.format('%d',serial),field,x[2]..'!["'..gid..'","'..x[3]..'",'..(at or 'false')..','..(ex or 'false')
                    ..(x[7] and ',true,"' or ',false,"')..order..((p.grace or 0)>0 and '",false,false,false,'..p.grace..']' or '"]'))
                call('HSET',B,id,ARGV[p.vector and 4 or 3])
                if ex then call('ZADD',T,ex,gid..':'..id) end
                if bodies==0 then call('PERSIST',S); call('PERSIST',H) end
                if place then
                    if drop then call('ZREM',ring,drop) end
                    call('ZADD',ring,0,gid..'|'..place..key)
                    call('HSET',tags,gid,clocks,name,place)
                end
                reply={1}
            end
        end
    end
    eventState.route=route
end
`;

// Several events, each new or known, for one subscription each.
const publishMany = String.raw`
local rows,items=p.rows,p.items
local n=rows and p.vector or #items
local usual=n<=1000 and not find(ARGV[2],'\\',1,true)
for i=1,usual and items and n or 0 do
    local x=items[i]
    if x[6] or x[9] or x[10]~=nil then usual=false; break end
end
local bodies=usual and pcall('HLEN',B)
if bodies==0 then singleRoute=call('HGET',F,'p') elseif type(bodies)=='number' then singleRoute=false; eventState.bodies=bodies end
local a
if type(bodies)=='number' and not singleRoute then
    ${publishGate}
    a=gate and pcall('HMGET',S,'#bin','seq')
end
if a and not a.err and (not a[1] or a[1]=='2') and #(a[2] or '')<14 then
    ${readRoute}
    local ids,fields,ring,tags={},{},KEYS[15],KEYS[16]
    if rows then ids={struct.unpack(string.rep('c36',n),rows.ids)}; ids[n+1]=nil
    else for i=1,n do ids[i]=items[i][1] end end
    if not a[1] then fields={struct.unpack(string.rep('c38',n),'s:'..table.concat(ids,'s:'))}; fields[n+1]=nil
    elseif rows then fields={struct.unpack(string.rep('c16',n),ARGV[3])}; fields[n+1]=nil
    else for i=1,n do local id=ids[i]; fields[i]=${rawId('id')} end end
    local found=call('HMGET',S,unpack(fields))
    eventState.layout,eventState.prior,eventState.route=a[1] or false,found,route
    local next=string.format('%d',(a[2] or 0)+1)
    local serial=string.format(':%016d',next)
    local tail=(p.grace or 0)>0 and '",false,false,false,'..p.grace..']' or '"]'
    local mask,records,ready,stored,timers={},{'seq',next},{},{},{}
    -- The customers of the request, with the subscription of each unless all have the same.
    local names,keys,turns,owners,seen,added,m={},{},{},{},{},0,0
    local dest,kind,gid,ex,late=only
    ${knownEvent}
    if rows then
        kind=rows.type
        ${matchRoute}
        gid=dest and not dest[2] and dest[1]
        if dest and not dest[1] and not found[1] then reply=redis.error_reply('ERR no subscriber for event type') end
        if not gid then ready=nil end
        local all,cost,costs,mixed=rows.keys,rows.cost,rows.costs,rows.enc
        for i=1,n do mask[i]=i end
        local places={struct.unpack(string.rep('c4',n),string.format(string.rep('%04d',n),unpack(mask)))}
        local sigs={struct.unpack(string.rep('c43',n),rows.sigs)}
        ex=p.ttl and string.format('%d',now+p.ttl)
        local stamp=string.format('%016d',now)..serial
        local plain='",false,'..(ex or 'false')..',false,"'..stamp
        local packed='",false,'..(ex or 'false')..',true,"'..stamp
        if type(mixed)~='table' then plain,mixed=mixed and packed or plain,false end
        stamp='\001'..stamp
        local queue=(gid or '')..'|2|'
        local head='!["'..(gid or '')..'","'..kind..'#'..(cost and cost..'#' or '')
        local who=(gid or '')..'|'
        local y=-1
        for i=1,ready and n or 0 do
            if found[i] then
                if not stands(found[i],fields[i],ids[i],sigs[i]) then ready=nil; break end
                mask[i]=0
            else
                mask[i]=1
                y=y+2
                local id,key,place,z=ids[i],all[i],places[i],y+1
                stored[y]=id; stored[z]=ARGV[3+i]
                records[y+2]=fields[i]
                ready[y]='0'
                if cost then
                    records[z+2]=sigs[i]..head..key..(mixed and mixed[i] and packed or plain)..place..tail
                    ready[z]=queue..key..stamp..place..':'..cost..':'..id
                else
                    records[z+2]=sigs[i]..head..costs[i]..'#'..key..(mixed and mixed[i] and packed or plain)..place..tail
                    ready[z]=queue..key..stamp..place..':'..costs[i]..':'..id
                end
                if not seen[key] then
                    seen[key]=true
                    m=m+1
                    keys[m]=key; names[m]=who..key; turns[m]=cost or costs[i]
                end
                if ex then timers[y]=ex; timers[z]=gid..':'..id end
            end
        end
        added=(y+1)/2
    else
        local last,head,due
        for i=1,n do
            local id,x=ids[i],items[i]
            local at,cost,key=x[4]
            kind=x[3]
            if p.fair then
                local first=find(kind,'#',1,true)
                cost,key=match(kind,'^(%d+)#(.+)$',first and first+1 or 1)
                kind=first and sub(kind,1,first-1) or kind
            end
            if seen[id] then ready=nil; break end
            seen[id]=true
            if found[i] then
                if not stands(found[i],fields[i],id,x[2]) then ready=nil; break end
                mask[i]=0
            else
                if kind~=last then
                    last=kind
                    ${matchRoute}
                    if dest and not dest[1] then reply=redis.error_reply('ERR no subscriber for event type'); break end
                    if not dest or dest[2] then ready=nil; break end
                    gid=dest[1]
                    head='!["'..gid..'","'
                end
                if (at or now)~=due then
                    due=at or now
                    ex=p.ttl and string.format('%d',due+p.ttl)
                    late=late or ex and due+p.ttl<=now
                end
                local order=string.format('%016d%s%04d',due,serial,i)
                mask[i]=1
                added=added+1
                local y,z=2*added-1,2*added
                stored[y]=id; stored[z]=ARGV[2+x[5]]
                records[y+2]=fields[i]
                records[z+2]=x[2]..head..x[3]..'",'..(at or 'false')..','..(ex or 'false')..(x[7] and ',true,"' or ',false,"')..order..tail
                ready[y]='0'
                if at or not cost then ready[z]=gid..(cost and '|3|' or at and '|1|' or '|0|')..order..':'..id
                else
                    ready[z]=gid..'|2|'..key..'\001'..order..':'..cost..':'..id
                    local name=gid..'|'..key
                    if not seen[name] then
                        seen[name]=true
                        m=m+1
                        names[m]=name; keys[m]=key; turns[m]=cost; owners[m]=gid
                    end
                end
                if ex then timers[y]=ex; timers[z]=gid..':'..id end
            end
        end
    end
    -- Customers without a place in the ring join it behind those that joined before.
    local adds,drops,places={},{},{}
    if ready and reply==nil and m>0 then
        local waiting=pcall('HMGET',tags,unpack(names))
        local clocks,owner,c,lastTag,value={}
        local k=-1
        for i=1,waiting.err and 0 or m do
            local old=waiting[i]
            if not old or byte(old)==112 then
                local key,own,tag=keys[i]
                if (owners[i] or gid)~=owner then
                    owner=owners[i] or gid
                    c=clocks[owner]
                    if not c then
                        local saved=call('HGET',tags,owner)
                        ${readClock('clock', 'start', 'saved')}
                        c={clock=clock,start=start,next=start}
                        clocks[owner]=c
                    end
                end
                if old then
                    own=sub(old,2)
                    drops[#drops+1]=owner..'}'..own..key
                    own=tonumber(own)
                end
                ${joinRing('c.clock', 'c.start', 'c.next', 'turns[i]', 'own')}
                if tag~=lastTag then lastTag,value=tag,string.format('%016d',tag) end
                k=k+2
                adds[k]='0'; adds[k+1]=owner..'|'..value..key
                places[k]=names[i]; places[k+1]=value
            end
        end
        for owner,c in pairs(clocks) do
            k=k+2
            places[k]=owner; places[k+1]=${clockValue("string.format('%016d',c.clock)", "string.format('%016d',c.next)")}
        end
        if waiting.err or (adds[1] and not (ok('HSET',tags) and ok('ZADD',ring) and ok('ZREM',ring))) then ready=nil end
    end
    if reply==nil and ready and added==0 then reply=mask
    elseif reply==nil and ready and ok('HSET',S) and ok('HSET',B) and (not p.ttl or ok('ZADD',T))
        and (bodies>0 or (ok('PERSIST',S) and ok('PERSIST',H))) then
        -- A request of several events also cleans up. Expired leases are left to the full script.
        local due=(added>1 or p.ttl) and call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
        local expired=added>1 and (late or due)
        local old,clean=added>1 and not expired and call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,added) or {}
        if old[1] then old,clean=planForget(call,S,H,old,a[1]) end
        if (not old or old[1]) and not (ok('HDEL',S) and ok('ZREM',H) and ok('HINCRBY',S))
            or (expired or not old) and not ${canContinue} then ready=nil end
        if ready and type(pcall('ZADD',R,unpack(ready)))=='number' then
            call('HSET',S,unpack(records))
            call('HSET',B,unpack(stored))
            if ex then call('ZADD',T,unpack(timers)) end
            if bodies==0 then call('PERSIST',S); call('PERSIST',H) end
            ${bulk('ZREM', 'ring', 'drops')}
            ${bulk('ZADD', 'ring', 'adds')}
            ${bulk('HSET', 'tags', 'places')}
            if expired or not old then eventState.published,eventState.added,eventState.bodies=mask,added,nil
            else
                if clean then clean() end
                reply=mask
            end
        end
    end
end
`;

// Some of a request is known. Reply 2 if every frame of it was stored before exactly like this,
// 0 to have its events published one by one.
const verifyFrames = String.raw`
local found,refs,packs=call('HMGET',S,unpack(keys)),{},{}
local same,first=true,1
for i=1,#frames do
    local ref=found[first]
    if not ref or byte(ref)~=35 then same=false; break end
    for j=first+1,first+frames[i][2]-1 do
        if found[j]~=ref then same=false; break end
    end
    if not same then break end
    refs[i]='packet-reference:'..ref
    first=first+frames[i][2]
end
local parents=same and call('HMGET',S,unpack(refs))
first=1
for i=1,same and #frames or 0 do
    local last=first+frames[i][2]-1
    if not parents[i] or sub(parents[i],38)~=sub(digests,32*first-31,32*last) then same=false; break end
    packs[i]='P:'..sub(parents[i],1,37)
    first=last+1
end
local records=same and call('HMGET',S,unpack(packs))
first=1
for i=1,same and #frames or 0 do
    local v,n=records[i],frames[i][2]
    local tag,m=byte(v or '',1,2)
    local start=(tag==126 or tag==33) and m==n and 3+(tag==33 and 19 or 16)*n
    if not start or sub(v,3,2+16*n)~=sub(ARGV[3],16*first-15,16*(first+n-1))
        or not find(v,'"lane":"'..p.lane..'"',start,true)
        or find(v,'"sparse":true',start,true) or find(v,'"separate":true',start,true) then same=false; break end
    local untilMs=match(v,'"untilMs":(%d+)',start)
    if untilMs and (tonumber(untilMs)<=now or tonumber(call('ZSCORE',H,sub(packs[i],3)) or 0)~=tonumber(untilMs)) then same=false; break end
    first=first+n
end
reply=same and 2 or 0
`;

// Frames of new events of one type, or of one customer each. The guarded write refuses all of them if any ID is known.
const publishFrames = String.raw`
local bodies=pcall('HLEN',B)
local frames,count,rows=p.frames,p.vector,p.fair
if bodies==0 then singleRoute=call('HGET',F,'p') elseif type(bodies)=='number' then singleRoute=false end
local a=type(bodies)=='number' and not singleRoute and pcall('HMGET',S,'seq','ready','timers','history','#bin')
if a and a.err then a=nil end
eventState.bodies,eventState.counters=a and bodies,a
-- The first frames of an empty shard choose its layout.
local fresh=a and bodies==0 and not a[5] and not a[1] and call('HLEN',S)==0
local seq=a and (a[1] or fresh and '0')
if seq and (fresh or a[5]=='2') and #seq<14 and #(a[2] or '')<14 and #(a[3] or '')<14 and match(seq,'^%d+$')
    and #frames<=96 and count<=1000 and #ARGV[3]==16*count and not find(ARGV[2],'\\',1,true) then
    ${publishGate}
    local digests=p.digestVector and ARGV[#ARGV-(p.mins and 1 or 0)]
    local raw=p.mins and ARGV[#ARGV]
    local lone=rows and #rows-#frames or 0
    local valid=gate and #ARGV==3+#frames+lone+(raw and 1 or 0)+(digests and 1 or 0)
        and (digests and #digests==32*count or not digests and p.grace==0)
        and (not raw or (p.at and #raw==3*count and #p.mins==#frames and #p.maxes==#frames))
        and type(pcall('ZCARD',R))=='number'
    ${readRoute}
    local dest,kind=only,p.kind
    if valid and not rows then
        ${matchRoute}
        if dest and not dest[1] then reply,valid=0,false end
    end
    valid=valid and (only or filters) and (rows or (dest[1] and #dest<=16))
    local keys={struct.unpack(string.rep(string.rep('c16',16),math.floor(count/16))..string.rep('c16',count%16),ARGV[3])}
    keys[count+1]=nil
    if valid and not p.unique then
        local seen={}
        for i=1,count do
            local key=keys[i]
            if seen[key] then valid=false; break end
            seen[key]=true
        end
    end
    local next=string.format('%d',seq+1)
    local serial=string.format('%016d',seq+1)
    local mark,tail=digests and '#' or '@','","enc":true,\t"ex":'
    local fields,stored,ready,timers,b={},{},{},{},0
    local first,extra,timed=1,0,0
    local types,clocks,names,turns,ring,tags={},{},{},{},KEYS[15],KEYS[16]
    local groups,quoted,at,due,dueText
    for i=1,valid and #frames+lone or 0 do
        local frame,row,member=frames[i],rows and rows[i]
        local n=frame and frame[2] or 1
        local last=first+n-1
        local ttl,known=p.ttl
        if n<1 or n>64 or n%1~=0 or last>count then valid=false; break end
        if frame and frame[3]~=nil then ttl=frame[3] end
        if ttl and (type(ttl)~='number' or ttl<1 or ttl>${MAX_MS} or ttl%1~=0) then valid=false; break end
        if row then
            kind,at=row[1],row[4]
            known=types[kind]
            if known then dest,groups,quoted=known[1],known[2],known[3]
            else
                dest=only
                ${matchRoute}
            end
            if not dest[1] or #dest>16 or row[5] or (not frame and dest[2]) or find(kind,'#',1,true) then valid=false; break end
        elseif raw then at=p.mins[i]
        else at=p.at end
        if not groups or (row and not known) then
            quoted=encode(kind)
            groups={}
            for j=1,#dest do groups[j]='"'..dest[j]..'":"r"' end
            groups=',\n"groups":{'..table.concat(groups,',')..'}}'
            if row then types[kind]={dest,groups,quoted} end
        end
        if (at or now)~=due then due=at or now; dueText=string.format('%016d',due) end
        local ex=ttl and string.format('%d',due+ttl)
        if ex and due+ttl<=now then valid=false; break end
        local place=string.format('%04d',first)
        local order=dueText..':'..serial..place
        local data=ARGV[3+i]
        local cost=row and row[3]
        local turn=cost
        local id,entry
        if frame then
            id='@'..frame[1]
            local ref=mark..next..place
            fields[b+1]='packet-reference:'..ref
            fields[b+2]=digests and id..sub(digests,32*first-31,32*last) or id
            b=b+3
            for j=first,last do
                fields[b]=keys[j]
                fields[b+1]=ref
                b=b+2
            end
            b=b-1
            local size,w,x,y,z=#data,byte(data,11,14)
            size=math.max(size,((w*256+x)*256+y)*256+z)
            local latest=raw and p.maxes[i]
            local spread=''
            if latest then
                local u,v,w=byte(raw,3*last-2,3*last)
                if latest-due~=1024*u+4*v+bit.rshift(w,6) then valid=false; break end
                if latest~=due then spread=sub(raw,3*first-2,3*last) end
            end
            if row then
                member=',"fair":'..encode({k=row[2],c=cost})
                if type(cost)=='table' then
                    local sum=0
                    for j=1,n do sum=sum+cost[j] end
                    cost=sum
                else cost=cost*n end
            end
            fields[b+1]='P:'..id
            fields[b+2]=(spread~='' and '!' or '~')..string.char(n)..sub(ARGV[3],16*first-15,16*last)..spread
                ..'{\n"lane":"'..p.lane..'","refs":'..#dest..',\t"n":'..n..',"bytes":'..size..',"body":"'..id..'","order":"'..order..'"'
                ..(spread~='' and ',"latest":'..string.format('%d',latest) or '')..',\t"ref":"'..ref..'","grace":'..p.grace
                ..',"due":'..string.format('%d',due)..',"seq":"'..serial..place..tail..(ex or 'false')
                ..',"at":'..(at and string.format('%d',at) or 'false')..',"kind":'..quoted..(member or '')
                ..(spread~='' and ttl and ',"ttl":'..ttl or '')..',"bin":true'..groups
            b=b+2
            extra=extra+(n-1)*#dest
            if ex then timed=timed+(n-1)*#dest end
            turn=cost
            if cost then cost=string.format('%d',cost)..'x'..n end
        else
            local v=sub(ARGV[3],16*first-15,16*first)
            local a,b2,c,d,e,f=struct.unpack('>I4I2I2I2I4I2',v)
            id=string.format('%08x-%04x-%04x-%04x-%08x%04x',a,b2,c,d,e,f)
            fields[b+1]=keys[first]
            fields[b+2]=row[7]..'!["'..dest[1]..'","'..kind..'#'..cost..'#'..row[2]..'",'..(at or 'false')..','..(ex or 'false')
                ..(row[6] and ',true,"' or ',false,"')..order..(p.grace>0 and '",false,false,false,'..p.grace..']' or '"]')
            b=b+2
        end
        stored[2*i-1]=id; stored[2*i]=data
        for j=1,#dest do
            local gid=dest[j]
            local k=#ready
            if row and not at then
                ready[k+2]=gid..'|2|'..row[2]..'\001'..order..':'..cost..':'..id
                local name=gid..'|'..row[2]
                if not names[name] then names[name]=gid; names[#names+1]=name; turns[#names]=turn end
            else ready[k+2]=gid..(row and '|3|' or at and '|1|' or '|0|')..order..':'..id end
            ready[k+1]='0'
            if ex then timers[#timers+1]=ex; timers[#timers+1]=gid..':'..id end
        end
        first=last+1
    end
    -- Customers without a place in the ring join it behind those that joined before.
    local adds,drops,places={},{},{}
    if valid and names[1] then
        local found=pcall('HMGET',tags,unpack(names))
        for i=1,found.err and 0 or #names do
            local name,old=names[i],found[i]
            if not old or byte(old)==112 then
                local gid=names[name]
                local c,own,tag=clocks[gid]
                if not c then
                    local saved=call('HGET',tags,gid)
                    ${readClock('clock', 'start', 'saved')}
                    c={clock=clock,start=start,next=start}
                    clocks[gid]=c
                end
                local key=sub(name,#gid+2)
                if old then
                    own=sub(old,2)
                    drops[#drops+1]=gid..'}'..own..key
                    own=tonumber(own)
                end
                ${joinRing('c.clock', 'c.start', 'c.next', 'turns[i]', 'own')}
                local value=string.format('%016d',tag)
                adds[#adds+1]='0'; adds[#adds+1]=gid..'|'..value..key
                places[#places+1]=name; places[#places+1]=value
            end
        end
        for gid,c in pairs(clocks) do
            places[#places+1]=gid; places[#places+1]=${clockValue("string.format('%016d',c.clock)", "string.format('%016d',c.next)")}
        end
        valid=not found.err and (not adds[1] or (ok('HSET',tags) and ok('ZADD',ring) and ok('ZREM',ring)))
    end
    valid=valid and first==count+1
    local expired=valid and call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
    local old,clean=valid and not expired and call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,math.min(count,128)) or {}
    if old[1] then old,clean=planForget(call,S,H,old,true) end
    if valid and (old and not expired or ${canContinue}) and ok('HSET',S) and ok('HSET',B) and ok('ZADD',R) and (not timers[1] or ok('ZADD',T))
        and (bodies>0 or (ok('PERSIST',S) and ok('PERSIST',H)))
        and (not old or not old[1] or (ok('HDEL',S) and ok('ZREM',H) and ok('HINCRBY',S))) then
        local wrote=pcall('HSETEX',S,'FNX','FIELDS',b/2,unpack(fields))
        if wrote==1 then
            if bodies==0 then call('PERSIST',S); call('PERSIST',H) end
            ${bulk('HSET', 'B', 'stored')}
            ${bulk('ZADD', 'R', 'ready')}
            ${bulk('ZADD', 'T', 'timers')}
            ${bulk('ZREM', 'ring', 'drops')}
            ${bulk('ZADD', 'ring', 'adds')}
            ${bulk('HSET', 'tags', 'places')}
            local counters={'seq',next}
            if fresh then counters[3]='#bin'; counters[4]='2' end
            if extra>0 then counters[#counters+1]='ready'; counters[#counters+1]=(a[2] or 0)+extra end
            if timed>0 then counters[#counters+1]='timers'; counters[#counters+1]=(a[3] or 0)+timed end
            call('HSET',S,unpack(counters))
            if expired or not old then
                eventState.published,eventState.added,eventState.bodies,eventState.counters=1,math.min(count,128),nil,nil
            else
                if clean then clean() end
                reply=1
            end
        elseif wrote==0 then
            eventState.known=true
            if rows then reply={}
            elseif digests then
                ${verifyFrames}
            end
        end
    end
    eventState.route=route
end
`;

// The customers with the least service so far go first, one event or frame at a time. The full script goes on with
// whatever is unusual.
const claimFair = String.raw`
local ring,tagKeys=KEYS[15],KEYS[16]
if timeout then
    -- Scheduled and returned events have to join their queues first.
    local waits='['..gid..'|3|'
    eventState.moved=call('ZRANGEBYLEX',R,waits,waits..string.format('%016d',now)..'~','LIMIT',0,math.max(256,2*limit))
    if eventState.moved[1] then timeout=nil end
end
local clock=timeout and call('HGET',tagKeys,gid)
-- A frame can fill the claim, so the first page of customers is a short one.
local size=math.min(limit,8)+1
local page=timeout and call('ZRANGEBYLEX',ring,'['..gid..'|','('..gid..'}','LIMIT',0,size) or {}
if timeout and not page[1] then
    -- Nobody waits. A ring with served customers only is left to the full script to clear.
    local layout=pcall('HGET',S,'#bin') or false
    local old,clean=(not layout or layout=='2') and call('EXISTS',ring)==0
        and call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,most)
    if old and old[1] then old,clean=planForget(call,S,H,old,layout) end
    if old and (not old[1] or (ok('HDEL',S) and ok('ZREM',H) and ok('HINCRBY',S) and ${canDrain})) then
        if clean then clean() end
        freed=old[1]~=nil
        reply=p.probe and limit>1 and call('ZCARD',R)==0 and -11 or {}
    end
elseif timeout then
    eventState.clock=clock
    clock=tonumber(clock) or 1000000000000
    local queue,rank,skip,lead,maxCost=gid..'|2|',#gid+2,#gid+18,#gid+4,p.maxCost
    -- Each pick with its customer, cost, tag and events. Set for some: the customer if it has more work, whether it had
    -- a turn before, whether its entry follows the last one in the queue, and the events to take from its frame.
    local picks,keys,costs,tags,ids,owners,turned,joined,takes={},{},{},{},{},{},{},{},{}
    local count,room,total,numbers,sizes=0,limit,0,{},{}
    -- Customers wait in the page from at. Their queues up to known were read into list, where row is next.
    local at,known,width,list,row,head,read,varied,apart=1,0,1
    local text,tag
    -- Customers with more work after their turn, by tag.
    local active,front,crowd,weight={},1,#page<size and math.ceil(limit/#page) or 1,1
    local limited,more,full,over=false,false,false,false
    local out,claimed,bytes,frames,bodies={},0,0,{},{}
    local records,timers,nr,ready,extra,rest,stays={},{},0,0,0
    local deadline=string.format('%d',now+timeout)
    local worker,seed=p.worker and encode(p.worker),p.seed
    local leased='",'..deadline..','..(worker or 'false')
    local member='"'..gid..'":"r"'
    local lane_='{\n"lane":"'..lane..'","refs":'
    local base,shape=tonumber(sub(seed,3,8),16),'t:'..sub(seed,1,2)..'%06x'..sub(seed,9)
    local layout,counters
    -- Leases of one read differ only in the receipt.
    local tail,ending,state,enc='"]',leased..']',' '
    -- The bodies of the picks after behind, up to ahead.
    local loaded,behind,ahead,largest=nil,0,0,1
    local done,fresh=0,0
    repeat
        local from,names=count+1,{}
        while room>0 and count-from<255 do
            local waiting=page[at]
            if not waiting and size and #page==size then
                local last=page[size]
                size=math.min(room,256)+1
                page=call('ZRANGEBYLEX',ring,'('..last,'('..gid..'}','LIMIT',0,size)
                at,known=1,0
                waiting=page[1]
                if not waiting then size=nil end
            end
            if waiting and (at>known or varied) then
                local value=sub(waiting,rank,skip-1)
                if value~=text then text,tag=value,tonumber(value) end
            end
            local c,key,entry,after,place,open=active[front]
            if c and (not waiting or c.tag<tag) then
                front=front+1
                key,place,open=c.key,c.tag,c.open
                list,row=c.list,c.row
                entry,after=list[row],list[row+1]
                known=at-1
            elseif not waiting then over=true; break
            else
                c=nil
                key,place=sub(waiting,skip),tag
                if at>known then
                    -- Customers with equal tags are in key order, like their queues, so one read covers several.
                    local last,to=at,at+math.min(width,room)-1
                    while last<to and page[last+1] and sub(page[last+1],rank,skip-1)==text do last=last+1 end
                    local top=sub(page[last],skip)
                    varied=false
                    if last<to and not apart then
                        -- So does one for customers that joined one after another, if their keys go up.
                        local far,till=last,top
                        while far<to and page[far+1] do
                            local following=sub(page[far+1],skip)
                            if following<=till then break end
                            far,till=far+1,following
                        end
                        if far-at>2 then last,top,varied=far,till,true end
                    end
                    read=last>at and 2*(last-at+1) or math.min(count>0 and 256 or 3,math.ceil(crowd/weight)+1)
                    list=call('ZRANGEBYLEX',R,'['..queue..key..'\001','('..queue..top..'\002','LIMIT',0,read)
                    known,row,width=last,1,math.min(256,4*width)
                    local cut=list[1] and find(list[1],'\001',1,true)
                    head=cut and sub(list[1],lead,cut-1)
                end
                local start=row
                while head and head~=key do
                    row=row+1
                    local cut=list[row] and find(list[row],'\001',1,true)
                    head=cut and sub(list[row],lead,cut-1)
                end
                entry=list[row]
                after=entry and list[row+1]
                if not after and #list==read and start>1 then
                    -- The reply ended before this customer's queue did.
                    entry=nil
                    known,width,apart=at-1,1,true
                elseif not entry then more=true; break
                else
                    at=at+1
                    if after then
                        local cut=find(after,'\001',1,true)
                        head=sub(after,lead,cut-1)
                        if head==key then
                            open=#list==read
                            if known<at then width=1 end
                        else after=nil end
                    end
                end
            end
            if entry then
                local cut=lead+#key
                local framed=byte(entry,-37)==64
                if layout==nil then
                    layout=framed and '2' or pcall('HGET',S,'#bin') or false
                    if layout and layout~='2' then more=true; break end
                end
                local digits=sub(entry,find(entry,':',cut+18,true)+1,framed and -39 or -38)
                local cost,events,take=numbers[digits],1
                if framed then
                    events=sizes[digits]
                    if not events then
                        cost,events=match(digits,'^(%d+)x(%d+)$')
                        cost,events=tonumber(cost),tonumber(events)
                        numbers[digits]=cost; sizes[digits]=events
                    end
                    weight=events
                elseif not cost then cost=tonumber(digits); numbers[digits]=cost end
                if events>room or maxCost and total+cost>maxCost and (framed or total>0) then
                    -- An event above the limit is delivered alone, or it would block its customer forever.
                    take=framed and math.min(events,room) or 0
                    if maxCost and framed then
                        take=math.min(take,math.max(math.floor((maxCost-total)*events/cost),total>0 and 0 or 1))
                    end
                    limited=take<events
                    if take==0 then break end
                    cost=cost/events*take
                end
                total=total+cost; room=room-(take or events)
                count=count+1
                local id=sub(entry,-36)
                picks[count]=entry; keys[count]=key; costs[count]=cost; tags[count]=place; ids[count]=id
                if framed then takes[count]=take or events; names[count-from+1]='P:@'..id
                else names[count-from+1]=layout and ${rawId('id')} or 's:'..id end
                if row>1 and list[row-1]==picks[count-1] then joined[count]=true end
                if c then
                    turned[count]=true
                    if after then
                        if sub(after,1,cut)~=sub(entry,1,cut) then after=nil end
                    elseif open then
                        -- Read on, as far as this customer will probably get.
                        local want=room>0 and math.min(256,math.ceil(room/events/math.min(#page,#active-front+2))+1) or 1
                        local queued=call('ZRANGEBYLEX',R,'('..entry,'('..queue..key..'\002','LIMIT',0,want)
                        after=queued[1]
                        c.list=queued; c.row=0; c.open=#queued==want
                    end
                elseif after then c={key=key,list=list,row=row,open=open} end
                row=row+1
                if c then
                    owners[count]=c
                    if after then
                        c.row=c.row+1; c.tag=place+${TURN}*cost
                        local last=#active
                        if last<front or active[last].tag<=c.tag then active[last+1]=c
                        else
                            local low=front
                            while low<last do
                                local middle=math.floor((low+last)/2)
                                if active[middle].tag<=c.tag then low=middle+1 else last=middle end
                            end
                            table.insert(active,low,c)
                        end
                        turned[-count]=true
                    end
                end
                if limited then break end
            end
        end
        if count<from then break end
        local k=#names
        if layout and not counters then names[k+1],names[k+2],names[k+3]='#bin','ready','timers' end
        local found=pcall('HMGET',S,unpack(names))
        if found.err then more=true; break end
        if layout and not counters then
            counters={found[k+2],found[k+3]}
            if found[k+1]~='2' then more=true; break end
        end
        -- The odd stride keeps 24-bit prefixes unique within the call. The first two digits name the shard.
        local receipts={'t:'..seed}
        if count>1 then
            for i=1,k do receipts[i]=(base+(from+i-2)*10368889)%16777216 end
            receipts={struct.unpack(string.rep('c38',k),string.format(string.rep(shape,k),unpack(receipts)))}
        end
        for i=from,count do
            local x,took=i-from+1
            local v,field,receipt,take=found[x],names[x],receipts[x],takes[i]
            if v and take then
                local entry,token,cut=picks[i],sub(receipt,3),lead+#keys[i]
                local head=lane_
                ${claimFrame(true)}
            elseif v then
                -- [group, type, time, expiry, codec flag, order, false, false, false, grace], ready if it has an order.
                if not find(v,tail,-#tail,true) then
                    tail=match(v,'",false,false,false,%d+%]$') or '"]'
                    ending=leased..(#tail>2 and sub(tail,20) or ']')
                end
                local stop=#v-#tail-37
                local at=stop-#state+1
                if find(v,state,at,true)~=at then
                    local expires,flag
                    state,expires,flag=match(sub(v,stop-21,stop),'(,([^,]+),(%a+),")$')
                    enc=flag=='true'
                    if not (enc or flag=='false') or expires~='false' and (tonumber(expires) or 0)<=now then state,stop=' ' end
                end
                if stop and byte(v,44)==33 then
                    local id=ids[i]
                    if i>ahead then
                        -- Read a few bodies ahead. More could take far too much memory, as their sizes are unknown.
                        local last=math.min(count,i+3,i+math.max(0,math.floor((${EVENT_PAGE_BYTES}-bytes)/largest)-1))
                        for j=i+1,layout and last or i do if takes[j] then last=j-1; break end end
                        loaded=call('HMGET',B,unpack(ids,i,last))
                        behind,ahead=i-1,last
                    end
                    local data=loaded[i-behind]
                    if data then
                        local length=#data
                        if length>largest then largest=length end
                        if enc then
                            local a,b,c,d=byte(data,11,14)
                            length=math.max(length,((a*256+b)*256+c)*256+d)
                        end
                        bytes=bytes+length
                        if bytes>${EVENT_PAGE_BYTES} and claimed>0 then full=true; break end
                        local value,owner=sub(v,1,stop-2)..',false,"'..sub(receipt,3)..ending,gid..':'..id
                        records[nr+1]=field; records[nr+2]=value; records[nr+3]=receipt; records[nr+4]=owner
                        timers[nr/2+1]=deadline; timers[nr/2+2]=owner
                        nr=nr+4
                        out[i]={sub(value,45),data,id}
                        took=1
                    end
                end
            end
            if full then break end
            if not took then more=true; break end
            claimed=claimed+took; done=i
            if active[1] then
                if not turned[i] then fresh=i end
                local c=owners[i]
                if c then c.first=c.first or i; c.last=i; c.taken=(c.taken or 0)+1 end
            else fresh=i end
        end
    until limited or more or full or over or room==0
    if frames[1] and done>0 then
        local found=call('HMGET',B,unpack(frames))
        for i=1,#frames do
            if found[i] then out[bodies[i]][2]=found[i] else done=0 end
        end
    end
    if done>0 then
        local old,clean=call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,most)
        if old[1] and not more then old,clean=planForget(call,S,H,old,layout) end
        clock=math.max(clock,tags[done])
        local busy=done<count or limited or more or active[front] or page[at] or (size and #page==size
            and call('ZRANGEBYLEX',ring,'('..page[size],'('..gid..'}','LIMIT',0,1)[1])
        local drained,drops,adds,rows,forget={},{},{},{},{}
        local set,last,value,parked,group,size=0
        for i=1,done do
            local c=owners[i]
            if not c or c.last==i then
                local key,place=keys[i],tags[i]+${TURN}*costs[i]
                if place~=last then
                    last,value=place,string.format('%016.0f',place)
                    parked,group=busy and place>clock and 'p'..value,nil
                end
                local name=gid..'|'..key
                if turned[-i] or rest and i==done then
                    rows[set+1]=name; rows[set+2]=value; set=set+2
                    adds[#adds+1]='0'; adds[#adds+1]=gid..'|'..value..key
                elseif parked then
                    rows[set+1]=name; rows[set+2]=parked; set=set+2
                    if not group then
                        ${groupOf('place')}
                        size=#group
                    end
                    size=size+1; group[size]=key
                else forget[#forget+1]=name end
            end
        end
        local low,high
        for i=1,fresh,fresh>3 and fresh-1 or 1 do
            if not turned[i] then drops[#drops+1]=gid..'|'..string.format('%016.0f',tags[i])..keys[i] end
        end
        -- Those served are next to each other in the ring.
        if fresh>3 then low,high=drops[1],drops[2]; drops={} end
        ${ringPlan}
        -- Entries next to each other leave at once: those of a customer, or of customers read together.
        local spans,single,first={},{}
        for i=1,done+1 do
            local c=i<=done and owners[i]
            local several=c and c.taken>3
            if first and (i>done or several or not joined[i]) then
                if i-first>3 then spans[#spans+1]=first; spans[#spans+1]=i-1
                else for j=first,i-1 do single[#single+1]=picks[j] end end
                first=nil
            end
            if several then
                if c.last==i then spans[#spans+1]=c.first; spans[#spans+1]=i end
            else first=first or i end
        end
        if old and ok('HSET',S) and ok('ZADD',T) and (not rest or ok('ZADD',R)) and (not (spans[1] and single[1]) or ok('ZREM',R))
            and (vanish or (not low or ok('ZREMRANGEBYLEX',ring)) and (not drops[1] or ok('ZREM',ring)) and (not adds[1] or ok('ZADD',ring))
                and (not forget[1] or ok('HDEL',tagKeys)) and ok('HSET',tagKeys))
            and (not old[1] or more or (ok('HDEL',S) and ok('ZREM',H) and ok('HINCRBY',S))) and (not more or ${canContinue})
            and type(spans[1] and pcall('ZREMRANGEBYLEX',R,'['..picks[spans[1]],'['..picks[spans[2]])
                or pcall('ZREM',R,unpack(single)))=='number' then
            for i=3,#spans,2 do call('ZREMRANGEBYLEX',R,'['..picks[spans[i]],'['..picks[spans[i+1]]) end
            if spans[1] and single[1] then call('ZREM',R,unpack(single)) end
            if counters then
                if ready~=0 then records[nr+1]='ready'; records[nr+2]=(counters[1] or 0)+ready; nr=nr+2 end
                if extra~=0 then records[nr+1]='timers'; records[nr+2]=(counters[2] or 0)+extra end
            end
            ${bulk('HSET', 'S', 'records')}
            ${bulk('ZADD', 'T', 'timers')}
            if rest then call('ZADD',R,0,rest) end
            ${ringWrite}
            if more then
                local served,spent={},0
                for i=1,done do served[keys[i]]=i; spent=spent+costs[i] end
                eventState.partial,eventState.old,eventState.layout={out,claimed,bytes,spent,served},old,layout
                -- The full script reads the clock written above again.
                eventState.tried,eventState.clock=true,nil
            else
                if clean then clean() end
                reply=out
                if p.leaseClock then out[#out+1]=now end
            end
        end
    end
end
`;

export const directLua = String.raw`
local direct
if op=='e:ack' or op=='e:claim' then
    direct=not p.layout or call('HGET',G,'#gate')==p.layout
    if direct then eventState.gate=p.layout end
else
    direct=(op=='e:publish' and not p.packed or op=='e:pack' and p.frames and not p.routes and not p.restore and not p.separate
        and not p.times and not p.coalesce) and not A and not p.validateOnly and not p.requiredGroups
end
if direct then
    local byte,sub,find,match=string.byte,string.sub,string.find,string.match
    local pcall,ok=redis.pcall,redis.acl_check_cmd
    local ids,items=p.ids,p.items
    local single=op=='e:ack' and not ids[2] or op=='e:publish' and not p.rows and #items==1
    local planForget
    if not single then
        ${planForget}
    end
    -- An instruction names only the first 256 constants of a function itself, so the longest loops come first.
    if op=='e:ack' then
        local n,token=#ids,ids[1]
        local kind=token and byte(token,15)
        if single and kind==52 then
            ${ackSingle}
        else
            local band,bor,lshift,rshift=bit.band,bit.bor,bit.lshift,bit.rshift
            if kind==56 then
                ${ackFrames}
            elseif kind==52 and n<=1000 then
                ${ackSingles}
            end
        end
    elseif op=='e:claim' then
        if p.decode and p.limit>0 and not p.previous and not ids and not (p.fair and p.coalesced) then
            local band,lshift,rshift=bit.band,bit.lshift,bit.rshift
            ${openClaim}
            if p.fair then
                ${claimFair}
            else
                ${claimPage}
            end
        end
    elseif op=='e:pack' then
        ${publishFrames}
    elseif single then
        ${publishOne}
    else
        ${publishMany}
    end
    if reply~=nil and not freed then return reply end
end
`;
