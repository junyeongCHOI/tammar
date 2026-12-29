import { EVENT_PAGE_BYTES } from './events.js';
import { CLOCK_ZEROS } from './fair-lua.js';
import { MAX_MS } from './types.js';

// Straight-line code for the ordinary shapes of a request, run before the full script builds its functions.
// Whatever it does not recognize is left to the full script, before any write or with what is left to do.

/** The binary field of a single event in a shard that holds frames. */
const rawId = (id: string) => `struct.pack('>I4I2I2I2I6',tonumber(sub(${id},1,8),16),tonumber(sub(${id},10,13),16),
    tonumber(sub(${id},15,18),16),tonumber(sub(${id},20,23),16),tonumber(sub(${id},25),16))`;

const bulk = (command: string, key: string, args: string) =>
  `for i=1,#${args},1000 do call('${command}',${key},unpack(${args},i,math.min(#${args},i+999))) end`;

// The call that empties the queue also deletes its state or sets the deadline of its history.
const canDrain = `(ok('ZCARD',H) and ok('DEL',S) and (not A or ok('DEL',A))
    and (p.persist or (ok('PEXPIREAT',S) and ok('PEXPIREAT',H) and ok('ZREVRANGE',H))))`;

// What the full script asks for before it settles or leases anything.
const canContinue = `(ok('HDEL',S) and ok('HDEL',B) and ok('ZREM',T) and ${canDrain} and ok('HSET',S) and ok('HINCRBY',S)
    and ok('ZADD',D) and ok('ZADD',T) and ok('ZADD',H) and ok('ZREM',R) and ok('ZADD',R) and ok('ZREM',H)
    and (not A or (ok('ZADD',A) and ok('ZREM',A) and ok('ZRANGEBYSCORE',A))))`;

// Collect the fields of the finished IDs in old, which are past their deadline. Sets old to nil for an unusual record.
const planForget = (layout: string) => String.raw`
if old[1] then
    local names,m={},0
    for i=1,#old do
        local id=old[i]
        names[i]=byte(id)==64 and 'P:'..id or ${layout} and ${rawId('id')} or 's:'..id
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
            if not groups then old=nil; break end
            m=m+1; stale[m]='packet-reference:'..ref
            for root in string.gmatch(groups,'"%+([^"]+)"') do m=m+1; stale[m]='r:'..root end
            local ids={struct.unpack(string.rep('c16',n),v,3)}
            for j=1,n do stale[m+j]=ids[j] end
            m=m+n
            shrink=shrink+1-n
        end
    end
end
`;

const forget = String.raw`
if stale[1] then
    ${bulk('HDEL', 'S', 'stale')}
    call('ZREM',H,unpack(old))
    if shrink~=0 then call('HINCRBY',S,'history',shrink) end
end
`;

// The bits of the events from first to last, in two words.
const rangeOf = String.raw`
local function rangeOf(first,last)
    return first<=32 and bit.band(bit.lshift(-1,first-1),bit.rshift(-1,32-math.min(last,32))) or 0,
        last>32 and bit.band(bit.lshift(-1,math.max(first-32,1)-1),bit.rshift(-1,64-last)) or 0
end
`;

// Lease the next events of the frame v, up to take, or all that are left of one read in parts before. Sets took, the
// entry for the rest if it is a new one, and stays if the old one remains. A fair frame has its cost in its entry.
export const claimPart = (fair: boolean) => String.raw`
local f=decode(sub(v,start))
local w=f.bin and f.seq and f.lane==lane and f.groups[gid]
if w and f.bytes and (not f.ex or f.ex>now) and (tag==126 or f.latest and f.latest<=now) and ${fair ? "type(f.fair and f.fair.c)=='number'" : 'not f.fair'}
    and not (f.separate or f.expired or f.patch or f.clock or f.ttl or f.map or f.times) then
    local tail=${fair ? "f.fair.k..'\\001'..f.order..':'" : "f.order..':'..key"}
    local function named(g,last)
        return ${fair ? "g..'|2|'..tail..string.format('%d',f.fair.c*(n-last))..'x'..(n-last)..':'..key" : "g..(f.at and '|1|' or '|0|')..tail"}
    end
    local due,whole=tonumber(deadline),not f.sparse and n<=take
    if whole then
        w=w=='r' and named(gid,0)==entry and {root=root,due=due,worker=p.worker} or nil
        f.groups[gid]=w
    elseif not f.sparse then
        ${fair ? '' : `-- With several shards, a long page ends before a frame it would have to split.
        if p.layout and limit>=64 and claimed>0 and tag==126 then done=true; break end`}
        local groups={}
        for g,x in pairs(f.groups) do
            local a={last=n,parts={},nt=0}
            if x=='r' then a.last=0; a.key=${fair ? '(g==gid or not f.at) and ' : ''}named(g,0); a.nt=f.ex and n or 0
            elseif type(x)=='string' then a.lo=-1; a.hi=-1; a.parts[1]={first=1,n=n,root=sub(x,2)}
            else x.first=1; x.n=n; a.parts[1]=x; a.nt=n end
            groups[g]=a
            if not a.key and x=='r' then w=nil end
        end
        f.groups=groups; f.sparse=true; f.left=n
        w=w and groups[gid]
    end
    if w and not whole and (w.key~=entry or w.special) then w=nil end
    local old,ends,open,last,one=w and not whole and w.last,due
    if old then
        last=math.min(n,old+take)
        open=0
        if f.ex and last<n then open=n-last; ends=math.min(due,f.ex) end
        -- One printable position byte, 34 receipt bytes and a 13-digit deadline.
        one=p.limit==1 and f.grace>0 and not w.parts[1] and not w.closed and #deadline==13 and not next(f.groups,next(f.groups))
            and (not f.singles or due>=tonumber(sub(f.singles,-13)))
        if one then
            f.singles=(f.singles or '')..string.char(48+old)..root..deadline
            f.owner=p.worker
            open=open+#f.singles/48
            ends=math.min(ends,tonumber(sub(f.singles,36,48)))
        elseif f.singles then w=nil end
    end
    if w and old and not one then
        ${rangeOf}
        local parts=w.parts
        local c=#parts
        for x=1,c do
            local a=parts[x]
            if a.due then
                local l,h=rangeOf(a.first,a.first+a.n-1)
                if bit.band(w.lo or 0,l)~=0 or bit.band(w.hi or 0,h)~=0 then w=nil; break end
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
        local x,data=#out+1,encode(meta)
        if found then out[x]={data}
        elseif stored and p.flight and (p.flight==f.reader or (p.window and p.window==f.window)) then
            out[x]={data,false,false,false,false,key,name}
        else
            out[x]={data,false,false,sub(v,3,stop),tag==33 and sub(v,stop+1,start-1)}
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
                w.key=gid..(f.at and '|1|' or '|0|')..string.format('%016d',f.at+1024*a+4*b+bit.rshift(c,6))..':'..f.seq..':'..key
            `}${fair ? 'else w.key=named(gid,last) end' : 'end'}
            rest,stays=w.key~=entry and w.key,w.key==entry
            ready=ready+old-last+(w.key and 0 or 1)
            extra=extra+open-w.nt+(w.nt>0 and 1 or 0)-1
            w.nt=open
            took=last-old
        end
        records[nr+1]='r:'..root; records[nr+2]=key
        records[nr+3]='P:'..key; records[nr+4]=sub(v,1,start-1)..encode(f)
        nr=nr+4
        timers[#timers+1]=ends; timers[#timers+1]=gid..':'..key
    end
end
`;

// Part of a frame with one subscription, leased on its own. Its events move to the history one by one.
const ackPart = String.raw`
local f,c=decode(sub(v,start)),tonumber(count)
local w=c and f.sparse and f.bin and f.lane==p.lane and f.groups[gid]
if w and f.grace>0 and keep~=false and byte(f.ref)==35 and not next(f.groups,next(f.groups))
    and not (w.special or w.closed or f.separate or f.expired or f.patch or f.singles or f.clock or f.ttl or f.map or f.times) then
    ${rangeOf}
    local open=f.ex and w.last<f.n and f.n-w.last or 0
    local ends,part,lo,hi=open>0 and f.ex
    for x,a in ipairs(w.parts) do
        local l,h=rangeOf(a.first,a.first+a.n-1)
        if not a.due or bit.band(w.lo or 0,l)~=0 or bit.band(w.hi or 0,h)~=0 then part=nil; break end
        if a.root==root and a.n==c and a.due>now then part,lo,hi=x,l,h
        else
            open=open+a.n
            if not ends or a.due<ends then ends=a.due end
        end
    end
    local digests=part and call('HGET',S,'packet-reference:'..f.ref)
    if digests and #digests==37+32*f.n and sub(digests,1,37)==key then
        keep,settled=true,true
        if f.grace~=lastGrace then lastGrace,untilMs=f.grace,string.format('%d',now+f.grace) end
        local base,ids,slots=w.parts[part].first-1,{},{}
        for x=1,c do
            local slot=base+x
            if tag==33 then slot=1+bit.band(byte(v,2+16*m+3*slot),63) end
            slots[x]=slot; ids[x]=sub(v,16*slot-13,16*slot+2)
        end
        local text=string.format(string.rep('%08x-%04x-%04x-%04x-%08x%04x',c),struct.unpack('>'..string.rep('I4I2I2I2I4I2',c),table.concat(ids)))
        local own='+'..gid..':'
        for x=1,c do
            local slot,id=slots[x],sub(text,36*x-35,36*x)
            local token=root..string.format('%02x',x-1)
            states[ns+1]=ids[x]; states[ns+2]='~'..sub(digests,6+32*slot,37+32*slot)..token
            states[ns+3]='t:'..token; states[ns+4]=own..id
            history[nh+1]=untilMs; history[nh+2]=id
            ns=ns+4; nh=nh+2
        end
        shift=shift+open-w.nt+(open>0 and 0 or 1)
        erase[#erase+1]=names[i]
        f.left=f.left-c
        if f.left>0 then
            f.lo=bit.bor(f.lo or 0,lo); f.hi=bit.bor(f.hi or 0,hi)
            w.lo=bit.bor(w.lo or 0,lo); w.hi=bit.bor(w.hi or 0,hi)
            w.nt=open
            table.remove(w.parts,part)
            states[ns+1]=fields[j]; states[ns+2]=sub(v,1,start-1)..encode(f)
            ns=ns+2
        else
            erase[#erase+1]=fields[j]; erase[#erase+1]='packet-reference:'..f.ref
            nb=nb+1; bodies[nb]=key
        end
        if open>0 then renew[#renew+1]=ends; renew[#renew+1]=gid..':'..key
        else timers[#timers+1]=gid..':'..key end
        total=total+c
    end
end
`;

// One receipt of a single event. Reading S first is safe: a compact route exists only while S is empty.
const ackSingle = String.raw`
local a=pcall('HMGET',S,'t:'..token,'#bin')
local k,layout=a[1],a[2]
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
    end
elseif (not layout or layout=='2') and byte(k)~=43 and sub(k,1,-38)==call('HGET',C,'n:'..p.lane..':'..p.name) then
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

// Receipts of whole frames. Those of one subscription that hold the rest of a frame, in any number.
const ackFrames = String.raw`
local gid=pcall('HGET',C,'n:'..p.lane..':'..p.name)
local names=type(gid)=='string' and {}
for i=1,names and n or 0 do
    local t=ids[i]
    if byte(t,15)~=56 or byte(t,35)~=35 then names=nil; break end
    names[i]='r:'..sub(t,1,34)
end
-- An ACK of several receipts also advances due timers and drops old history.
local old,stale,shrink={},{},0
if names and n>1 then
    if call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1] then names=nil
    else old=call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,math.min(n,128)) end
end
if names then
    eventState.gid=gid
    names[n+1],names[n+2],names[n+3]='#bin','timers','history'
    local keys=pcall('HMGET',S,unpack(names))
    if keys[n+1]=='2' then
        local lane,head='"lane":"'..p.lane..'","refs":','{\n"lane":"'..p.lane..'","refs":'
        local lease,member='\n"groups":{"'..gid..'":{"root":"','"'..gid..'":'
        local timers,states,history,bodies,erase,vectors,rest,seen,renew={},{},{},{},{},{},{},{},{}
        local total,shift,nb,ns,nh,moved=0,0,0,0,0,0
        local keep,lastGrace,untilMs
        for first=1,n,96 do
            local fields,at={},{}
            for i=first,math.min(n,first+95) do
                local key=keys[i]
                if key and not seen[key] and byte(key)==64 then
                    seen[key]=true
                    fields[#fields+1]='P:'..key; at[#fields]=i
                else rest[#rest+1]=ids[i] end
            end
            local found=fields[1] and call('HMGET',S,unpack(fields)) or fields
            for j=1,#fields do
                local i,v,settled=at[j],found[j]
                local token,key=ids[i],keys[i]
                local root,count,tag,m=sub(token,1,34),sub(token,36),byte(v or '',1,2)
                local start=(tag==126 or tag==33) and m and m>0 and m<=64 and 3+(tag==33 and 19 or 16)*m
                local refsAt=start and m==tonumber(count) and sub(v,start,start+#head-1)==head and start+#head
                if refsAt and sub(v,refsAt,refsAt+5)=='1,\t"n"' then
                    -- The last subscription. Match the header instead of decoding it.
                    local bytes,off=match(v,'^:'..count..',"bytes":(%d+),"body":"()',refsAt+6)
                    local pos=off and sub(v,off,off+36)==key and find(v,',\t"ref":',off+37,true)
                    local ref,grace
                    if pos then ref,grace=match(v,'^,\t"ref":"([@#]%d+)","grace":(%d+),',pos) end
                    local _,last=find(v,lease..root..'","due":',pos or #v,true)
                    local due=last and match(v,'^(%d+)[,}]',last+1)
                    local kept=grace~='0'
                    if ref and due and tonumber(due)>now and find(v,'\n',last+1,true)==#v-2 and sub(v,-2)=='}}'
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
                elseif start and byte(v,start+1)==34 then
                    ${ackPart}
                end
                if not settled then rest[#rest+1]=token
                elseif refsAt then
                    timers[#timers+1]=gid..':'..key
                    shift=shift+1-m
                    total=total+m
                end
            end
        end
        ${planForget('true')}
        if total>0 and old then
            local left=nb>0 and call('HLEN',B) or 1
            if nb<left or ${canDrain} then
                if shift~=0 then
                    states[ns+1]='timers'; states[ns+2]=(keys[n+2] or 0)+shift
                    ns=ns+2
                end
                if moved>0 then states[ns+1]='history'; states[ns+2]=(keys[n+3] or 0)+moved end
                if (not states[1] or ok('HSET',S)) and (nh==0 or ok('ZADD',H)) and (nb==0 or ok('HDEL',B))
                    and (not (erase[1] or old[1]) or ok('HDEL',S)) and (not old[1] or (ok('ZREM',H) and ok('HINCRBY',S)))
                    and (not rest[1] or ${canContinue}) and (not renew[1] or ok('ZADD',T))
                    and type(timers[1] and pcall('ZREM',T,unpack(timers)) or pcall('HDEL',S,unpack(erase)))=='number' then
                    if not timers[1] then erase={} end
                    ${bulk('HSET', 'S', 'states')}
                    if renew[1] then call('ZADD',T,unpack(renew)) end
                    if nh>0 then ${bulk('ZADD', 'H', 'history')} end
                    if nb>0 then ${bulk('HDEL', 'B', 'bodies')} end
                    freed=nb>=left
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
                    ${forget}
                    if rest[1] then p.ids=rest; eventState.done=total
                    else reply=total end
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
        ${planForget('layout')}
        if data and old and ok('HSET',S) and ok('ZADD',T)
            and (not old[1] or (ok('HDEL',S) and ok('ZREM',H) and ok('HINCRBY',S)))
            and type(pcall('ZREM',R,entry))=='number' then
            if shared then call('HSET',S,'d:'..k,'i'..token..'000'..deadline..(p.worker or ''),'t:'..token,k)
            else call('HSET',S,key,sub(v,1,44)..value,'t:'..token,k) end
            call('ZADD',T,deadline,k)
            ${forget}
            reply={{value,data,id}}
            if p.leaseClock then reply[2]=now end
        end
    end
end
`;

// Whole frames and single events in order, for a subscription without limits. The full script goes on with the rest,
// such as part of a frame.
const claimPage = String.raw`
local lane,limit,scheduled=p.lane,p.limit,p.scheduled
singleRoute=call('HGET',F,'p')
local gid=not singleRoute and call('HGET',C,'n:'..lane..':'..p.name)
local policy=gid and call('HGET',C,'g:'..gid)
eventState.gid,eventState.raw=gid or nil,policy or nil
local timeout=policy and not find(policy,'"paused":true',1,true) and find(policy,'"capacity":false',1,true)
    and match(policy,'"ackTimeoutMs":(%d+)')
local size=math.min(256,math.max(16,limit))
if timeout then
    eventState.links=call('HGET',G,'l'..lane) or '[]'
    eventState.due=eventState.links=='[]' and call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,size) or nil
    if not eventState.due or eventState.due[1] then timeout=nil end
end
if timeout then
    local pre=gid..(scheduled and '|1|' or '|0|')
    local lo,hi='['..pre,'['..pre..string.format('%016d',now)..'~'
    local old,stale,shrink=call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,size),{},0
    local out,claimed,bytes,frames,bodies={},0,0,{},{}
    local gone,records,timers,nr,ready,extra={},{},{},0,0,0
    local deadline=string.format('%d',now+timeout)
    local worker,seed=p.worker and encode(p.worker),p.seed
    local head,member,own='{\n"lane":"'..lane..'","refs":','"'..gid..'":"r"','["'..gid..'",'
    -- Only the layout with frames is known here. Its single events are named by their binary ID.
    local layout,known,counters,base='2'
    -- Whether the claim is full or has read every due entry, and whether it met one for the full script.
    local done,unusual,rest,stays=false,false
    size=limit>1 and math.ceil(limit/64) or 1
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
        if count==0 then done=true; break end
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
            local entry,v,took=page[i],found[i]
            local token=seed
            if claimed>0 then
                -- The odd stride keeps 24-bit prefixes unique within the call. The first two digits name the shard.
                base=base or tonumber(sub(seed,3,8),16)
                token=string.format('%s%06x%s',sub(seed,1,2),(base+claimed*10368889)%16777216,sub(seed,9))
            end
            if v and byte(entry,-37)==64 then
                local key,tag,n=sub(entry,-37),byte(v,1,2)
                if (tag==126 or tag==33) and n and n>0 and n<=64 then
                    -- A whole due frame reuses its header. Tabs delimit the fields that matter here.
                    local stop=2+16*n
                    local start=stop+1+(tag==33 and 3*n or 0)
                    local root=sub(token,1,14)..'8'..sub(token,16,34)
                    local width,bytesOf,at
                    if n<=limit-claimed and sub(v,start,start+#head-1)==head then
                        width,bytesOf,at=match(v,'^%d+,\t"n":(%d+),"bytes":(%d+),()',start+#head)
                    end
                    local stamp='"body":"'..key..'","order":"'..sub(entry,#pre+1,-39)..'"'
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
                    if expiry and (expiry=='false' or tonumber(expiry)>now) and (visible=='false')~=scheduled then
                        _,stopAt=find(v,member,split+11,true)
                    end
                    if stopAt then
                        local cost=tonumber(bytesOf)
                        if claimed>0 and cost>${EVENT_PAGE_BYTES}-bytes then done=true; break end
                        bytes=bytes+cost
                        local lease='"root":"'..root..'","due":'..deadline
                        records[nr+1]=names[i]
                        records[nr+2]=sub(v,1,stopAt-3)..'{'..lease..(worker and ',"worker":'..worker or '')..'}\n'..sub(v,stopAt+1)
                        records[nr+3]='r:'..root; records[nr+4]=key
                        nr=nr+4
                        ready=ready+1-n
                        if expiry=='false' then extra=extra+n-1 end
                        took=n
                        local x=#out+1
                        out[x]={'{'..meta..','..lease..'}',false,false,sub(v,3,stop),tag==33 and sub(v,stop+1,start-1)}
                        frames[#frames+1]=key; bodies[#frames]=x
                        timers[#timers+1]=deadline; timers[#timers+1]=gid..':'..key
                    elseif find(v,member,start,true) or byte(v,start+1)==34 then
                        local take=limit-claimed
                        ${claimPart(false)}
                    end
                end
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
        if claimed==0 and old[1] then layout=call('HGET',S,'#bin') end
        if not unusual then
            ${planForget('layout')}
        end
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
                ${forget}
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

// One new event, for its customer or without one.
const publishOne = String.raw`
local bodies=pcall('HLEN',B)
if bodies==0 then singleRoute=call('HGET',F,'p') end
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
    local a=gate and dest and dest[1] and #dest<=64 and pcall('HMGET',S,'#bin','seq','s:'..id)
    local field=a and (a[1]=='2' and ${rawId('id')} or not a[1] and 's:'..id)
    if field and not a.err and (not a[1] and not a[3] or a[1] and call('HEXISTS',S,field)==0) and (bodies>0 or (ok('PERSIST',S) and ok('PERSIST',H)))
        and ok('HSET',S) and ok('HSET',B) and (not p.ttl or (type(pcall('ZCARD',T))=='number' and ok('ZADD',T))) then
        local gid,serial=dest[1],(a[2] or 0)+1
        local due=at or now
        local ex=p.ttl and string.format('%d',due+p.ttl)
        local order=string.format('%016d:%016d0001',due,serial)
        -- A keyed event also needs a place in the ring, unless its customer has one.
        local name,place,clock,drop,tags,ring,allowed=nil,nil,nil,nil,nil,nil,true
        if cost and not at and not dest[2] then
            ring,tags,name=KEYS[15],KEYS[16],gid..'|'..key
            local found=pcall('HMGET',tags,name,gid)
            local old=found[1]
            allowed=not found.err
            if allowed and (not old or byte(old)==112) then
                allowed=ok('HSET',tags) and ok('ZADD',ring) and ok('ZREM',ring)
                clock=found[2] or false
                place=tonumber(clock) or 1000000000000
                if old then
                    drop=gid..'}'..sub(old,2)..key
                    place=math.max(tonumber((sub(old,2))),place)
                end
                place=string.format('%016d',place)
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
                    if clock then call('HSET',tags,name,place)
                    else call('HSET',tags,gid,'${CLOCK_ZEROS}0001000000000000',name,place) end
                end
                reply={1}
            end
        end
    end
    eventState.route=route
end
`;

// Frames of new events of one type, or of one customer each. The guarded write refuses all of them if any ID is known.
const publishFrames = String.raw`
local bodies=pcall('HLEN',B)
local frames,count,rows=p.frames,p.vector,p.fair
if bodies==0 then singleRoute=call('HGET',F,'p') end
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
        and type(pcall('ZCARD',R))=='number' and not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
    ${readRoute}
    local dest,kind=only,p.kind
    if valid and not rows then ${matchRoute} end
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
    local types,clocks,names,ring,tags={},{},{},KEYS[15],KEYS[16]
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
                if not names[name] then names[name]=gid; names[#names+1]=name end
            else ready[k+2]=gid..(row and '|3|' or at and '|1|' or '|0|')..order..':'..id end
            ready[k+1]='0'
            if ex then timers[#timers+1]=ex; timers[#timers+1]=gid..':'..id end
        end
        first=last+1
    end
    -- Customers without a place in the ring join it at the clock of their subscription.
    local adds,drops,places={},{},{}
    if valid and names[1] then
        local found=pcall('HMGET',tags,unpack(names))
        for i=1,found.err and 0 or #names do
            local name,old=names[i],found[i]
            if not old or byte(old)==112 then
                local gid=names[name]
                local tag=clocks[gid]
                if not tag then
                    tag=call('HGET',tags,gid)
                    if not tag then places[#places+1]=gid; places[#places+1]='${CLOCK_ZEROS}0001000000000000' end
                    tag=tonumber(tag) or 1000000000000
                    clocks[gid]=tag
                end
                local key=sub(name,#gid+2)
                if old then
                    drops[#drops+1]=gid..'}'..sub(old,2)..key
                    tag=math.max(tonumber((sub(old,2))),tag)
                end
                local value=string.format('%016d',tag)
                adds[#adds+1]='0'; adds[#adds+1]=gid..'|'..value..key
                places[#places+1]=name; places[#places+1]=value
            end
        end
        valid=not found.err and (not adds[1] or (ok('HSET',tags) and ok('ZADD',ring) and ok('ZREM',ring)))
    end
    local old,stale,shrink=valid and first==count+1 and call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,math.min(count,128)),{},0
    if old then
        ${planForget('true')}
    end
    if old and ok('HSET',S) and ok('HSET',B) and ok('ZADD',R) and (not timers[1] or ok('ZADD',T))
        and (bodies>0 or (ok('PERSIST',S) and ok('PERSIST',H)))
        and (not old[1] or (ok('HDEL',S) and ok('ZREM',H) and ok('HINCRBY',S))) then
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
            ${forget}
            reply=1
        elseif wrote==0 then eventState.known=true end
    end
end
`;

export const directLua = String.raw`
if (op=='e:ack' or op=='e:claim') and (not p.layout or call('HGET',G,'#gate')==p.layout) then
    eventState.gate=p.layout
    local byte,sub,find,match=string.byte,string.sub,string.find,string.match
    local pcall,ok=redis.pcall,redis.acl_check_cmd
    if op=='e:ack' then
        local ids=p.ids
        local n,token=#ids,ids[1]
        local kind=token and byte(token,15)
        if n==1 and kind==52 then
            ${ackSingle}
        elseif kind==56 then
            ${ackFrames}
        end
    elseif p.decode and p.limit>0 and not p.fair and not p.previous and not p.ids then
        ${claimPage}
    end
    if reply~=nil and not freed then return reply end
elseif op=='e:publish' and not A and not p.rows and #p.items==1 and not p.packed and not p.validateOnly and not p.requiredGroups then
    local byte,sub,find,match=string.byte,string.sub,string.find,string.match
    local pcall,ok=redis.pcall,redis.acl_check_cmd
    ${publishOne}
    if reply then return reply end
elseif op=='e:pack' and not A and p.frames and not p.validateOnly and not p.routes and not p.restore and not p.separate
    and not p.times and not p.coalesce and not p.requiredGroups then
    local byte,sub,find,match=string.byte,string.sub,string.find,string.match
    local pcall,ok=redis.pcall,redis.acl_check_cmd
    ${publishFrames}
    if reply then return reply end
end
`;
