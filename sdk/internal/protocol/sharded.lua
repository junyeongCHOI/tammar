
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
-- Background ticks with empty indexes need no budget or delivery helpers.
-- A pending shard edit still runs the normal coordination and recovery path.
local dueTimers,dueHistory
if (op=='g:maintain' or op=='l:tick') and not p.rev and not p.ticket and not p.blocked
    and (not p.layout or call('HGET',KEYS[5],'#gate')==p.layout) then
    if op=='g:maintain' then
        dueTimers=call('ZRANGEBYSCORE',KEYS[9],'-inf',now,'LIMIT',0,p.background and 16 or 1)
        if #dueTimers==0 then return nil end
    else
        dueTimers=call('ZRANGEBYSCORE',KEYS[11],'-inf',now,'LIMIT',0,p.limit)
        dueHistory=call('ZRANGEBYSCORE',KEYS[13],'-inf',now,'LIMIT',0,p.limit)
        if #dueTimers==0 and #dueHistory==0 then return 0 end
    end
end
local S,B,H,T,G,C,R,D,GT,L,LT,LB,LR,GL=unpack(KEYS)
local F,J=KEYS[#KEYS-1],KEYS[#KEYS]
local singleRoute
local A=p.dispatch and KEYS[#KEYS-2]
local freed=false
local publishEpoch,verifiedLane
-- A request answered without the full script leaves its reply here, or what it found in eventState.
local eventState,reply={}


if (op=='e:ack' or op=='e:claim') and (not p.layout or call('HGET',G,'#gate')==p.layout) then
    eventState.gate=p.layout
    local byte,sub,find,match=string.byte,string.sub,string.find,string.match
    local band,bor,lshift,rshift=bit.band,bit.bor,bit.lshift,bit.rshift
    local pcall,ok=redis.pcall,redis.acl_check_cmd
    if op=='e:ack' then
        local ids=p.ids
        local n,token=#ids,ids[1]
        local kind=token and byte(token,15)
        if n==1 and kind==52 then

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
    local key=layout and struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) or 's:'..id
    local record=call('HGET',S,key)
    if record and byte(record,44)==33 then
        -- [..., false, receipt, deadline, worker, grace]. Without a grace period, the worker or false comes last.
        local _,at=find(record,',false,"'..token..'",',45,true)
        local due=at and tonumber(match(record,'^%d+',at+1))
        if due and due>now then
            local digit=byte(record,-2)
            local grace,left=digit>47 and digit<58 and match(record,',(%d+)%]$',-16),call('HLEN',B)
            if ok('HDEL',B) and (not grace and ok('HDEL',S) or grace and ok('HSET',S) and ok('ZADD',H))
                and (left>1 or (ok('ZCARD',H) and ok('DEL',S) and (not A or ok('DEL',A))
    and (p.persist or (ok('PEXPIREAT',S) and ok('PEXPIREAT',H) and ok('ZREVRANGE',H))))) and type(pcall('ZREM',T,k))=='number' then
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
            if ok('HDEL',S) and ok('HDEL',B) and (left>1 or (ok('ZCARD',H) and ok('DEL',S) and (not A or ok('DEL',A))
    and (p.persist or (ok('PEXPIREAT',S) and ok('PEXPIREAT',H) and ok('ZREVRANGE',H))))) and type(pcall('ZREM',T,k))=='number' then
                local fields={key,'e:'..id,'d:'..k,'t:'..token}
                for i=44,#record,36 do fields[#fields+1]='t:'..sub(record,i,i+35) end
                for i=1,#fields,1000 do call('HDEL',S,unpack(fields,i,math.min(#fields,i+999))) end
                call('HDEL',B,id)
                freed=left<2
                reply=1
            end
        end
    end
end

        elseif kind==56 then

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
local old,stale,shrink={},{},0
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

local f,n,at,own=decode(sub(v,start)),m,{},{}
local w=f.bin and f.lane==p.lane and f.groups and f.groups[gid]
local lo,hi,taken=0,0,{}
if type(w)~='table' or w.special or (keep~=nil and keep~=(f.grace>0)) or (f.grace>0 and byte(f.ref)~=35)
    or f.separate or f.expired or f.patch or f.clock or f.ttl or f.map or f.times then w=nil end
if w and not f.sparse then
    if w.root~=root or w.due<=now then w=nil
    elseif not whole or tonumber(count)~=n then 
local groups={}
for g,x in pairs(f.groups) do
    local a={last=n,parts={},nt=0}
    if x=='r' then
        if f.fair and (type(f.fair.c)~='number' or f.at and g~=gid) then w=nil; break end
        a.last=0; a.key=(f.fair and g..'|2|'..f.fair.k..'\001'..f.order..':'
    ..string.format('%d',f.fair.c*(n-0))..'x'..(n-0)..':'..key or g..(f.at and '|1|' or '|0|')..f.order..':'..key); a.nt=f.ex and n or 0
    elseif type(x)=='string' then a.lo=-1; a.hi=-1; a.parts[1]={first=1,n=n,root=sub(x,2)}
    else x.first=1; x.n=n; a.parts[1]=x; a.nt=n end
    groups[g]=a
end
f.groups=groups; f.sparse=true; f.left=n
w=w and groups[gid]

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

local function rangeOf(first,last)
    return first<=32 and band(lshift(-1,first-1),rshift(-1,32-math.min(last,32))) or 0,
        last>32 and band(lshift(-1,math.max(first-32,1)-1),rshift(-1,64-last)) or 0
end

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

if old[1] then
    local names,m={},0
    for i=1,#old do
        local id=old[i]
        names[i]=byte(id)==64 and 'P:'..id or true and struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) or 's:'..id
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

        if old and (total>0 or not rest[1]) then
            local left=nb>0 and call('HLEN',B) or 1
            if nb<left and (total>0 or not old[1]) or (ok('ZCARD',H) and ok('DEL',S) and (not A or ok('DEL',A))
    and (p.persist or (ok('PEXPIREAT',S) and ok('PEXPIREAT',H) and ok('ZREVRANGE',H)))) then
                if shift~=0 then
                    states[ns+1]='timers'; states[ns+2]=(keys[leases+2] or 0)+shift
                    ns=ns+2
                end
                if moved>0 then states[ns+1]='history'; states[ns+2]=(keys[leases+3] or 0)+moved end
                if (not states[1] or ok('HSET',S)) and (nh==0 or ok('ZADD',H)) and (nb==0 or ok('HDEL',B))
                    and (not (erase[1] or old[1]) or ok('HDEL',S)) and (not old[1] or (ok('ZREM',H) and ok('HINCRBY',S)))
                    and (not rest[1] or (ok('HDEL',S) and ok('HDEL',B) and ok('ZREM',T) and (ok('ZCARD',H) and ok('DEL',S) and (not A or ok('DEL',A))
    and (p.persist or (ok('PEXPIREAT',S) and ok('PEXPIREAT',H) and ok('ZREVRANGE',H)))) and ok('HSET',S) and ok('HINCRBY',S)
    and ok('ZADD',D) and ok('ZADD',T) and ok('ZADD',H) and ok('ZREM',R) and ok('ZADD',R) and ok('ZREM',H)
    and (not A or (ok('ZADD',A) and ok('ZREM',A) and ok('ZRANGEBYSCORE',A))))) and (not renew[1] or ok('ZADD',T))
                    and type(timers[1] and pcall('ZREM',T,unpack(timers)) or pcall('HDEL',S,erase[1] or '',unpack(erase,2)))=='number' then
                    if not timers[1] then erase={} end
                    for i=1,#states,1000 do call('HSET',S,unpack(states,i,math.min(#states,i+999))) end
                    if renew[1] then call('ZADD',T,unpack(renew)) end
                    if nh>0 then for i=1,#history,1000 do call('ZADD',H,unpack(history,i,math.min(#history,i+999))) end end
                    if nb>0 then for i=1,#bodies,1000 do call('HDEL',B,unpack(bodies,i,math.min(#bodies,i+999))) end end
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
                        for i=1,#erase,1000 do call('HDEL',S,unpack(erase,i,math.min(#erase,i+999))) end
                    end

if stale[1] then
    for i=1,#stale,1000 do call('HDEL',S,unpack(stale,i,math.min(#stale,i+999))) end
    call('ZREM',H,unpack(old))
    if shrink~=0 then call('HINCRBY',S,'history',shrink) end
end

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

        elseif kind==52 and n<=1000 then

singleRoute=call('HGET',F,'p')
local gid=not singleRoute and call('HGET',C,'n:'..p.lane..':'..p.name)
eventState.gid=gid or nil
-- An ACK of several receipts also advances due timers and drops old history.
local old,stale,shrink=gid and not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
    and call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,math.min(n,128)),{},0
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
            fields[held]=layout and struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) or 's:'..id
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

if old[1] then
    local names,m={},0
    for i=1,#old do
        local id=old[i]
        names[i]=byte(id)==64 and 'P:'..id or layout and struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) or 's:'..id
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

        local left=call('HLEN',B)
        if old and (total<left or (ok('ZCARD',H) and ok('DEL',S) and (not A or ok('DEL',A))
    and (p.persist or (ok('PEXPIREAT',S) and ok('PEXPIREAT',H) and ok('ZREVRANGE',H))))) and ok('HDEL',B) and (ns==0 or (ok('HSET',S) and ok('ZADD',H)))
            and (not (erase[1] or old[1]) or ok('HDEL',S)) and (not old[1] or (ok('ZREM',H) and ok('HINCRBY',S)))
            and (not rest[1] or (ok('HDEL',S) and ok('HDEL',B) and ok('ZREM',T) and (ok('ZCARD',H) and ok('DEL',S) and (not A or ok('DEL',A))
    and (p.persist or (ok('PEXPIREAT',S) and ok('PEXPIREAT',H) and ok('ZREVRANGE',H)))) and ok('HSET',S) and ok('HINCRBY',S)
    and ok('ZADD',D) and ok('ZADD',T) and ok('ZADD',H) and ok('ZREM',R) and ok('ZADD',R) and ok('ZREM',H)
    and (not A or (ok('ZADD',A) and ok('ZREM',A) and ok('ZRANGEBYSCORE',A)))))
            and type(total>0 and pcall('ZREM',T,unpack(owners,1,total)) or pcall('HDEL',S,''))=='number' then
            for i=1,#history,1000 do call('ZADD',H,unpack(history,i,math.min(#history,i+999))) end
            for i=1,#states,1000 do call('HSET',S,unpack(states,i,math.min(#states,i+999))) end
            for i=1,#erase,1000 do call('HDEL',S,unpack(erase,i,math.min(#erase,i+999))) end
            if total>0 then call('HDEL',B,unpack(events,1,total)) end

if stale[1] then
    for i=1,#stale,1000 do call('HDEL',S,unpack(stale,i,math.min(#stale,i+999))) end
    call('ZREM',H,unpack(old))
    if shrink~=0 then call('HINCRBY',S,'history',shrink) end
end

            freed=(total>0 or old[1]~=nil) and total>=left
            if rest[1] then p.ids=rest; eventState.done=total+kept else reply=total+kept end
        end
    end
end

        end
    elseif p.decode and p.limit>0 and not p.fair and not p.previous and not p.ids then


local lane,limit=p.lane,p.limit
singleRoute=call('HGET',F,'p')
local gid=not singleRoute and call('HGET',C,'n:'..lane..':'..p.name)
local policy=gid and call('HGET',C,'g:'..gid)
eventState.gid,eventState.raw=gid or nil,policy or nil
local timeout=policy and find(policy,'"capacity":false',1,true) and not find(policy,'"paused":true',1,true)
    and match(policy,'"ackTimeoutMs":(%d+)')
local size=math.min(256,math.max(16,limit))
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
    eventState.due=eventState.links=='[]' and call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,size) or nil
    if not eventState.due or eventState.due[1] then timeout=nil end
end

local scheduled=p.scheduled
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

local entry=page[1]
local id=sub(entry,-36)
local a=sub(entry,-42,-38)~='retry' and pcall('HMGET',S,'#bin','s:'..id)
if a and not a.err then layout,known=a[1] or false,true end
if known and (not layout or layout=='2') then
    local key=layout and struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) or 's:'..id
    local v,token=layout and call('HGET',S,key) or a[2],seed
    if v then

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

        local data=value and call('HGET',B,id)

if old[1] then
    local names,m={},0
    for i=1,#old do
        local id=old[i]
        names[i]=byte(id)==64 and 'P:'..id or layout and struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) or 's:'..id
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

        if data and old and ok('HSET',S) and ok('ZADD',T)
            and (not old[1] or (ok('HDEL',S) and ok('ZREM',H) and ok('HINCRBY',S)))
            and type(pcall('ZREM',R,entry))=='number' then
            if shared then call('HSET',S,'d:'..k,'i'..token..'000'..deadline..(p.worker or ''),'t:'..token,k)
            else call('HSET',S,key,sub(v,1,44)..value,'t:'..token,k) end
            call('ZADD',T,deadline,k)

if stale[1] then
    for i=1,#stale,1000 do call('HDEL',S,unpack(stale,i,math.min(#stale,i+999))) end
    call('ZREM',H,unpack(old))
    if shrink~=0 then call('HINCRBY',S,'history',shrink) end
end

            reply={{value,data,id}}
            if p.leaseClock then reply[2]=now end
        end
    end
end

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
                names[i]=layout and struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) or 's:'..id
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
        if claimed>0 and cost>67108864-bytes then done=true; break end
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
        local take=limit-claimed

local f=decode(sub(v,start))
local w=f.bin and f.seq and f.lane==lane and f.groups and f.groups[gid]
if w and f.bytes and (not f.ex or f.ex>now) and (tag==126 or f.latest and f.latest<=now) and not f.fair
    and not (f.separate or f.expired or f.patch or f.clock or f.ttl or f.map or f.times) then
    local due,whole=tonumber(deadline),not f.sparse and n<=take
    if whole then
        w=w=='r' and (f.fair and gid..'|2|'..f.fair.k..'\001'..f.order..':'
    ..string.format('%d',f.fair.c*(n-0))..'x'..(n-0)..':'..key or gid..(f.at and '|1|' or '|0|')..f.order..':'..key)==entry and {root=root,due=due,worker=p.worker} or nil
        f.groups[gid]=w
    elseif not f.sparse then
        -- With several shards, a long page ends before a frame it would have to split.
        if p.layout and limit>=64 and claimed>0 and tag==126 then done=true; break end

local groups={}
for g,x in pairs(f.groups) do
    local a={last=n,parts={},nt=0}
    if x=='r' then
        if f.fair and (type(f.fair.c)~='number' or f.at and g~=gid) then w=nil; break end
        a.last=0; a.key=(f.fair and g..'|2|'..f.fair.k..'\001'..f.order..':'
    ..string.format('%d',f.fair.c*(n-0))..'x'..(n-0)..':'..key or g..(f.at and '|1|' or '|0|')..f.order..':'..key); a.nt=f.ex and n or 0
    elseif type(x)=='string' then a.lo=-1; a.hi=-1; a.parts[1]={first=1,n=n,root=sub(x,2)}
    else x.first=1; x.n=n; a.parts[1]=x; a.nt=n end
    groups[g]=a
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
            and (not f.singles or f.owner==p.worker and due>=tonumber(sub(f.singles,-13)))
        if one then
            f.singles=(f.singles or '')..string.char(48+old)..root..deadline
            f.owner=p.worker
            open=open+#f.singles/48
            ends=math.min(ends,tonumber(sub(f.singles,36,48)))
        end
    end
    if w and old and not one then

if f.singles then
    local parts=w.parts
    for x=1,#f.singles,48 do
        parts[#parts+1]={first=byte(f.singles,x)-47,n=1,root=sub(f.singles,x+1,x+34),due=tonumber(sub(f.singles,x+35,x+47)),worker=f.owner}
    end
    f.singles=nil; f.owner=nil
end


local function rangeOf(first,last)
    return first<=32 and band(lshift(-1,first-1),rshift(-1,32-math.min(last,32))) or 0,
        last>32 and band(lshift(-1,math.max(first-32,1)-1),rshift(-1,64-last)) or 0
end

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
        if claimed>0 and f.bytes>67108864-bytes then done=true; break end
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
            elseif tag==33 then
                local a,b,c=byte(v,stop+3*last+1,stop+3*last+3)
                w.key=gid..(f.at and '|1|' or '|0|')..string.format('%016d',f.at+1024*a+4*b+rshift(c,6))..':'..f.seq..':'..key

            else w.key=(f.fair and gid..'|2|'..f.fair.k..'\001'..f.order..':'
    ..string.format('%d',f.fair.c*(n-last))..'x'..(n-last)..':'..key or gid..(f.at and '|1|' or '|0|')..f.order..':'..key) end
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

    end
end

            elseif v then

local id=sub(entry,-36)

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
        if claimed>0 and bytes>67108864 then done=true; break end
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
        if not unusual then

if old[1] then
    local names,m={},0
    for i=1,#old do
        local id=old[i]
        names[i]=byte(id)==64 and 'P:'..id or layout and struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) or 's:'..id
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

        end
        if old and (claimed==0 or (ok('HSET',S) and ok('ZADD',T)))
            and (not old[1] or unusual or (ok('HDEL',S) and ok('ZREM',H) and ok('HINCRBY',S)))
            and (not unusual or (ok('HDEL',S) and ok('HDEL',B) and ok('ZREM',T) and (ok('ZCARD',H) and ok('DEL',S) and (not A or ok('DEL',A))
    and (p.persist or (ok('PEXPIREAT',S) and ok('PEXPIREAT',H) and ok('ZREVRANGE',H)))) and ok('HSET',S) and ok('HINCRBY',S)
    and ok('ZADD',D) and ok('ZADD',T) and ok('ZADD',H) and ok('ZREM',R) and ok('ZADD',R) and ok('ZREM',H)
    and (not A or (ok('ZADD',A) and ok('ZREM',A) and ok('ZRANGEBYSCORE',A))))) and (claimed>0 or not old[1] or (ok('ZCARD',H) and ok('DEL',S) and (not A or ok('DEL',A))
    and (p.persist or (ok('PEXPIREAT',S) and ok('PEXPIREAT',H) and ok('ZREVRANGE',H)))))
            and (not rest or ok('ZADD',R))
            and (claimed==0 or type(gone[1] and pcall('ZREM',R,unpack(gone)) or pcall('HDEL',S,''))=='number') then
            if claimed>0 then
                if ready~=0 then records[nr+1]='ready'; records[nr+2]=(counters[1] or 0)+ready; nr=nr+2 end
                if extra~=0 then records[nr+1]='timers'; records[nr+2]=(counters[2] or 0)+extra end
                for i=1,#records,1000 do call('HSET',S,unpack(records,i,math.min(#records,i+999))) end
                for i=1,#timers,1000 do call('ZADD',T,unpack(timers,i,math.min(#timers,i+999))) end
                if rest then call('ZADD',R,0,rest) end
            end
            if unusual then
                eventState.partial,eventState.old,eventState.layout={out,claimed,bytes},old,layout
                eventState.tried=true
            else

if stale[1] then
    for i=1,#stale,1000 do call('HDEL',S,unpack(stale,i,math.min(#stale,i+999))) end
    call('ZREM',H,unpack(old))
    if shrink~=0 then call('HINCRBY',S,'history',shrink) end
end

                reply=out
                if claimed==0 then
                    freed=old[1]~=nil
                    if p.probe and limit>1 and call('ZCARD',R)==0 then reply=-11 end
                elseif p.leaseClock then out[#out+1]=now end
            end
        end
    end
end

    elseif p.decode and p.limit>0 and p.fair and not p.previous and not p.ids and not p.coalesced then


local lane,limit=p.lane,p.limit
singleRoute=call('HGET',F,'p')
local gid=not singleRoute and call('HGET',C,'n:'..lane..':'..p.name)
local policy=gid and call('HGET',C,'g:'..gid)
eventState.gid,eventState.raw=gid or nil,policy or nil
local timeout=policy and find(policy,'"capacity":false',1,true) and not find(policy,'"paused":true',1,true)
    and match(policy,'"ackTimeoutMs":(%d+)')
local size=math.min(256,math.max(16,limit))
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
    eventState.due=eventState.links=='[]' and call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,size) or nil
    if not eventState.due or eventState.due[1] then timeout=nil end
end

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
    local old,stale,shrink=(not layout or layout=='2') and call('EXISTS',ring)==0
        and call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,math.min(256,math.max(16,limit))),{},0
    if old then

if old[1] then
    local names,m={},0
    for i=1,#old do
        local id=old[i]
        names[i]=byte(id)==64 and 'P:'..id or layout and struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) or 's:'..id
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

    end
    if old and (not old[1] or (ok('HDEL',S) and ok('ZREM',H) and ok('HINCRBY',S) and (ok('ZCARD',H) and ok('DEL',S) and (not A or ok('DEL',A))
    and (p.persist or (ok('PEXPIREAT',S) and ok('PEXPIREAT',H) and ok('ZREVRANGE',H)))))) then

if stale[1] then
    for i=1,#stale,1000 do call('HDEL',S,unpack(stale,i,math.min(#stale,i+999))) end
    call('ZREM',H,unpack(old))
    if shrink~=0 then call('HINCRBY',S,'history',shrink) end
end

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
    local at,known,width,list,row,head,read=1,0,1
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
            if waiting and at>known then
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
                    while last<to and page[last+1] and find(page[last+1],text,rank,true)==rank do last=last+1 end
                    read=last>at and 2*(last-at+1) or math.min(count>0 and 256 or 3,math.ceil(crowd/weight)+1)
                    list=call('ZRANGEBYLEX',R,'['..queue..key..'\001','('..queue..sub(page[last],skip)..'\002','LIMIT',0,read)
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
                    known,width=at-1,1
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
                else names[count-from+1]=layout and struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) or 's:'..id end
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
                        c.row=c.row+1; c.tag=place+cost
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

local key,tag,n=sub(entry,-37),byte(v,1,2)
if (tag==126 or tag==33) and n and n>0 and n<=64 then
    -- A whole due frame reuses its header. Tabs delimit the fields that matter here.
    local stop=2+16*n
    local start=stop+1+(tag==33 and 3*n or 0)
    local root=sub(token,1,14)..'8'..sub(token,16,34)
    local width,bytesOf,at
    if take==n and sub(v,start,start+#head-1)==head then
        width,bytesOf,at=match(v,'^%d+,\t"n":(%d+),"bytes":(%d+),()',start+#head)
    end
    local stamp='"body":"'..key..'","order":"'..sub(entry,cut+1,find(entry,':',cut+18,true)-1)..'"'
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
    if expiry and (expiry=='false' or tonumber(expiry)>now) and visible=='false' then
        _,stopAt=find(v,member,split+11,true)
    end
    if stopAt then
        local cost=tonumber(bytesOf)
        if claimed>0 and cost>67108864-bytes then full=true; break end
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


local f=decode(sub(v,start))
local w=f.bin and f.seq and f.lane==lane and f.groups and f.groups[gid]
if w and f.bytes and (not f.ex or f.ex>now) and (tag==126 or f.latest and f.latest<=now) and type(f.fair and f.fair.c)=='number'
    and not (f.separate or f.expired or f.patch or f.clock or f.ttl or f.map or f.times) then
    local due,whole=tonumber(deadline),not f.sparse and n<=take
    if whole then
        w=w=='r' and (f.fair and gid..'|2|'..f.fair.k..'\001'..f.order..':'
    ..string.format('%d',f.fair.c*(n-0))..'x'..(n-0)..':'..key or gid..(f.at and '|1|' or '|0|')..f.order..':'..key)==entry and {root=root,due=due,worker=p.worker} or nil
        f.groups[gid]=w
    elseif not f.sparse then


local groups={}
for g,x in pairs(f.groups) do
    local a={last=n,parts={},nt=0}
    if x=='r' then
        if f.fair and (type(f.fair.c)~='number' or f.at and g~=gid) then w=nil; break end
        a.last=0; a.key=(f.fair and g..'|2|'..f.fair.k..'\001'..f.order..':'
    ..string.format('%d',f.fair.c*(n-0))..'x'..(n-0)..':'..key or g..(f.at and '|1|' or '|0|')..f.order..':'..key); a.nt=f.ex and n or 0
    elseif type(x)=='string' then a.lo=-1; a.hi=-1; a.parts[1]={first=1,n=n,root=sub(x,2)}
    else x.first=1; x.n=n; a.parts[1]=x; a.nt=n end
    groups[g]=a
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
            and (not f.singles or f.owner==p.worker and due>=tonumber(sub(f.singles,-13)))
        if one then
            f.singles=(f.singles or '')..string.char(48+old)..root..deadline
            f.owner=p.worker
            open=open+#f.singles/48
            ends=math.min(ends,tonumber(sub(f.singles,36,48)))
        end
    end
    if w and old and not one then

if f.singles then
    local parts=w.parts
    for x=1,#f.singles,48 do
        parts[#parts+1]={first=byte(f.singles,x)-47,n=1,root=sub(f.singles,x+1,x+34),due=tonumber(sub(f.singles,x+35,x+47)),worker=f.owner}
    end
    f.singles=nil; f.owner=nil
end


local function rangeOf(first,last)
    return first<=32 and band(lshift(-1,first-1),rshift(-1,32-math.min(last,32))) or 0,
        last>32 and band(lshift(-1,math.max(first-32,1)-1),rshift(-1,64-last)) or 0
end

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
        if claimed>0 and f.bytes>67108864-bytes then full=true; break end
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

            else w.key=(f.fair and gid..'|2|'..f.fair.k..'\001'..f.order..':'
    ..string.format('%d',f.fair.c*(n-last))..'x'..(n-last)..':'..key or gid..(f.at and '|1|' or '|0|')..f.order..':'..key) end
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

    end
end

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
                        local last=math.min(count,i+3,i+math.max(0,math.floor((67108864-bytes)/largest)-1))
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
                        if bytes>67108864 and claimed>0 then full=true; break end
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
        local old,stale,shrink=call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,math.min(256,math.max(16,limit))),{},0
        if not more then

if old[1] then
    local names,m={},0
    for i=1,#old do
        local id=old[i]
        names[i]=byte(id)==64 and 'P:'..id or layout and struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) or 's:'..id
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

        end
        clock=math.max(clock,tags[done])
        local busy=done<count or limited or more or active[front] or page[at] or (size and #page==size
            and call('ZRANGEBYLEX',ring,'('..page[size],'('..gid..'}','LIMIT',0,1)[1])
        local drained,drops,adds,rows,forget={},{},{},{},{}
        local set,last,value,parked,group,size=0
        for i=1,done do
            local c=owners[i]
            if not c or c.last==i then
                local key,place=keys[i],tags[i]+costs[i]
                if place~=last then
                    last,value=place,string.format('%016.0f',place)
                    parked,group=busy and place>clock and 'p'..value,drained[value]
                    size=group and #group
                end
                local name=gid..'|'..key
                if turned[-i] or rest and i==done then
                    rows[set+1]=name; rows[set+2]=value; set=set+2
                    adds[#adds+1]='0'; adds[#adds+1]=gid..'|'..value..key
                elseif parked then
                    if not group then group,size={},0; drained[value]=group end
                    rows[set+1]=name; rows[set+2]=parked; set=set+2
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

local vanish=not busy and redis.acl_check_cmd('UNLINK',ring,tagKeys)
    and not call('ZRANGEBYLEX',ring,'-','('..gid..'|','LIMIT',0,1)[1]
    and not call('ZRANGEBYLEX',ring,'['..gid..'~','+','LIMIT',0,1)[1]
if not vanish then
    -- Up to 128 customers with one tag share a member.
    for value,group in pairs(drained or {}) do
        for i=1,#group,128 do
            local keys=table.concat(group,'\001',i,math.min(#group,i+127))
            adds[#adds+1]='0'; adds[#adds+1]=gid..'}'..value..(#group>i and '\001' or '')..keys
        end
    end
    local budget,from,till=busy and 128 or 1000,'['..gid..'}','('..gid..(busy and '}'..string.format('%016.0f',clock+1) or '~')
    local size,more=4
    repeat
        local old=call('ZRANGEBYLEX',ring,from,till,'LIMIT',0,size)
        more=#old==size
        for _,member in ipairs(old) do
            if budget<=0 then more=true; break end
            drops[#drops+1]=member

    local tag,keys,count=string.sub(member,#gid+2,#gid+17),string.sub(member,#gid+18),1
    if string.byte(keys)~=1 then forget[#forget+1]=gid..'|'..keys
    else
        local found={}
        count=0
        for name in string.gmatch(string.gsub(keys,'\001','\001'..gid..'|'),'[^\001]+') do count=count+1; found[count]=name end
        tag='p'..tag
        local old=call('HMGET',tagKeys,unpack(found))
        for i=1,count do
            if old[i]==tag then forget[#forget+1]=found[i] end
        end
    end

            budget=budget-count
            -- Members of many customers are long, so read a few of them at a time.
            from='('..member; size=string.byte(keys)==1 and 4 or 128
        end
    until not more or budget<=0
    if not busy and not more then forget[#forget+1]=gid
    elseif claimed>0 then rows[#rows+1]=gid; rows[#rows+1]='0000000000000000000000000000000000000000000000000'..string.format('%016.0f',clock) end
end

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
            and (not old[1] or more or (ok('HDEL',S) and ok('ZREM',H) and ok('HINCRBY',S))) and (not more or (ok('HDEL',S) and ok('HDEL',B) and ok('ZREM',T) and (ok('ZCARD',H) and ok('DEL',S) and (not A or ok('DEL',A))
    and (p.persist or (ok('PEXPIREAT',S) and ok('PEXPIREAT',H) and ok('ZREVRANGE',H)))) and ok('HSET',S) and ok('HINCRBY',S)
    and ok('ZADD',D) and ok('ZADD',T) and ok('ZADD',H) and ok('ZREM',R) and ok('ZADD',R) and ok('ZREM',H)
    and (not A or (ok('ZADD',A) and ok('ZREM',A) and ok('ZRANGEBYSCORE',A)))))
            and type(spans[1] and pcall('ZREMRANGEBYLEX',R,'['..picks[spans[1]],'['..picks[spans[2]])
                or pcall('ZREM',R,unpack(single)))=='number' then
            for i=3,#spans,2 do call('ZREMRANGEBYLEX',R,'['..picks[spans[i]],'['..picks[spans[i+1]]) end
            if spans[1] and single[1] then call('ZREM',R,unpack(single)) end
            if counters then
                if ready~=0 then records[nr+1]='ready'; records[nr+2]=(counters[1] or 0)+ready; nr=nr+2 end
                if extra~=0 then records[nr+1]='timers'; records[nr+2]=(counters[2] or 0)+extra end
            end
            for i=1,#records,1000 do call('HSET',S,unpack(records,i,math.min(#records,i+999))) end
            for i=1,#timers,1000 do call('ZADD',T,unpack(timers,i,math.min(#timers,i+999))) end
            if rest then call('ZADD',R,0,rest) end

if vanish then call('UNLINK',ring,tagKeys)
else
    if low then call('ZREMRANGEBYLEX',ring,'['..low,'['..high) end
    for i=1,#drops,1000 do call('ZREM',ring,unpack(drops,i,math.min(#drops,i+999))) end
    for i=1,#adds,1000 do call('ZADD',ring,unpack(adds,i,math.min(#adds,i+999))) end
    for i=1,#forget,1000 do call('HDEL',tagKeys,unpack(forget,i,math.min(#forget,i+999))) end
    for i=1,#rows,1000 do call('HSET',tagKeys,unpack(rows,i,math.min(#rows,i+999))) end
end

            if more then
                local served,spent={},0
                for i=1,done do served[keys[i]]=i; spent=spent+costs[i] end
                eventState.partial,eventState.old,eventState.layout={out,claimed,bytes,spent,served},old,layout
                eventState.tried=true
            else

if stale[1] then
    for i=1,#stale,1000 do call('HDEL',S,unpack(stale,i,math.min(#stale,i+999))) end
    call('ZREM',H,unpack(old))
    if shrink~=0 then call('HINCRBY',S,'history',shrink) end
end

                reply=out
                if p.leaseClock then out[#out+1]=now end
            end
        end
    end
end

    end
    if reply~=nil and not freed then return reply end
elseif op=='e:publish' and not A and not p.rows and #p.items==1 and not p.packed and not p.validateOnly and not p.requiredGroups then
    local byte,sub,find,match=string.byte,string.sub,string.find,string.match
    local pcall,ok=redis.pcall,redis.acl_check_cmd

local bodies=pcall('HLEN',B)
if bodies==0 then singleRoute=call('HGET',F,'p') elseif type(bodies)=='number' then singleRoute=false; eventState.bodies=bodies end
local x=p.items[1]
if type(bodies)=='number' and not singleRoute and not x[6] and not x[9] and x[10]==nil and not find(ARGV[2],'\\',1,true) then

local gate
if p.layout then
    gate=pcall('HMGET',G,'#gate','#publishEpoch','o'..p.lane,'l'..p.lane)
    if gate[1]~=p.layout or (gate[3]~=(gate[2] or '0') and (gate[4] or '[]')~='[]') then gate=false end
else
    gate=pcall('HMGET',G,'#policy','o'..p.lane,'l'..p.lane)
    if gate.err or ((not gate[1] or gate[1]~=gate[2]) and (gate[3] or '[]')~='[]') then gate=false end
end
if gate then verifiedLane=p.lane end

    local kind,cost,key=x[3]
    if p.fair then
        local first=find(kind,'#',1,true)
        cost,key=match(kind,'^(%d+)#(.+)$',first and first+1 or 1)
        kind=first and sub(kind,1,first-1) or kind
    end

local route=call('HGET',C,'route:'..p.lane)
local only=route and match(route,'^%[%["(%d+)"%],%["%*"%]%]$')
only=only and {only}
local filters=route and not only and decode(route)
if filters and not (filters[1] and filters[2]) then filters=false end

    local dest=only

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

    local id,at=x[1],x[4]
    local a=gate and dest and #dest<=64 and pcall('HMGET',S,'#bin','seq','s:'..id)
    local field=a and not a.err and (a[1]=='2' and struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) or not a[1] and 's:'..id)
    local prior=field and (a[1] and call('HGET',S,field) or a[3])
    if prior then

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
                    else call('HSET',tags,gid,'00000000000000000000000000000000000000000000000000001000000000000',name,place) end
                end
                reply={1}
            end
        end
    end
    eventState.route=route
end

    if reply then return reply end
elseif op=='e:publish' and not A and not p.packed and not p.validateOnly and not p.requiredGroups then
    local byte,sub,find,match=string.byte,string.sub,string.find,string.match
    local pcall,ok=redis.pcall,redis.acl_check_cmd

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

local gate
if p.layout then
    gate=pcall('HMGET',G,'#gate','#publishEpoch','o'..p.lane,'l'..p.lane)
    if gate[1]~=p.layout or (gate[3]~=(gate[2] or '0') and (gate[4] or '[]')~='[]') then gate=false end
else
    gate=pcall('HMGET',G,'#policy','o'..p.lane,'l'..p.lane)
    if gate.err or ((not gate[1] or gate[1]~=gate[2]) and (gate[3] or '[]')~='[]') then gate=false end
end
if gate then verifiedLane=p.lane end

    a=gate and pcall('HMGET',S,'#bin','seq')
end
if a and not a.err and (not a[1] or a[1]=='2') and #(a[2] or '')<14 then

local route=call('HGET',C,'route:'..p.lane)
local only=route and match(route,'^%[%["(%d+)"%],%["%*"%]%]$')
only=only and {only}
local filters=route and not only and decode(route)
if filters and not (filters[1] and filters[2]) then filters=false end

    local ids,fields,ring,tags={},{},KEYS[15],KEYS[16]
    if rows then ids={struct.unpack(string.rep('c36',n),rows.ids)}; ids[n+1]=nil
    else for i=1,n do ids[i]=items[i][1] end end
    if not a[1] then fields={struct.unpack(string.rep('c38',n),'s:'..table.concat(ids,'s:'))}; fields[n+1]=nil
    elseif rows then fields={struct.unpack(string.rep('c16',n),ARGV[3])}; fields[n+1]=nil
    else for i=1,n do local id=ids[i]; fields[i]=struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) end end
    local found=call('HMGET',S,unpack(fields))
    eventState.layout,eventState.prior,eventState.route=a[1] or false,found,route
    local next=string.format('%d',(a[2] or 0)+1)
    local serial=string.format(':%016d',next)
    local tail=(p.grace or 0)>0 and '",false,false,false,'..p.grace..']' or '"]'
    local mask,records,ready,stored,timers={},{'seq',next},{},{},{}
    -- The customers of the request, with the subscription of each unless all have the same.
    local names,keys,owners,seen,added,m={},{},{},{},0,0
    local dest,kind,gid,ex,late=only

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

    if rows then
        kind=rows.type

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
                    keys[m]=key; names[m]=who..key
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
                        names[m]=name; keys[m]=key; owners[m]=gid
                    end
                end
                if ex then timers[y]=ex; timers[z]=gid..':'..id end
            end
        end
    end
    -- Customers without a place in the ring join it at the clock of their subscription.
    local adds,drops,places={},{},{}
    if ready and reply==nil and m>0 then
        local waiting=pcall('HMGET',tags,unpack(names))
        local clocks,owner,clock,front={}
        local k,j=-1,0
        for i=1,waiting.err and 0 or m do
            local old=waiting[i]
            if not old or byte(old)==112 then
                local key,tag=keys[i]
                if (owners[i] or gid)~=owner then
                    owner=owners[i] or gid
                    clock=clocks[owner]
                    if not clock then
                        local saved=call('HGET',tags,owner)
                        clock=string.format('%016d',saved or 1000000000000)
                        if not saved then places[j+1]=owner; places[j+2]='0000000000000000000000000000000000000000000000000'..clock; j=j+2 end
                        clocks[owner]=clock
                    end
                    front=owner..'|'..clock
                end
                k=k+2
                if old then
                    drops[#drops+1]=owner..'}'..sub(old,2)..key
                    tag=string.format('%016d',math.max(tonumber((sub(old,2))),tonumber(clock)))
                end
                adds[k]='0'; adds[k+1]=tag and owner..'|'..tag..key or front..key
                places[j+1]=names[i]; places[j+2]=tag or clock
                j=j+2
            end
        end
        if waiting.err or (adds[1] and not (ok('HSET',tags) and ok('ZADD',ring) and ok('ZREM',ring))) then ready=nil end
    end
    if reply==nil and ready and added==0 then reply=mask
    elseif reply==nil and ready and ok('HSET',S) and ok('HSET',B) and (not p.ttl or ok('ZADD',T))
        and (bodies>0 or (ok('PERSIST',S) and ok('PERSIST',H))) then
        -- A request of several events also cleans up. Expired leases are left to the full script.
        local due=(added>1 or p.ttl) and call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
        local expired=added>1 and (late or due)
        local old,stale,shrink=added>1 and not expired and call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,added) or {},{},0

if old[1] then
    local names,m={},0
    for i=1,#old do
        local id=old[i]
        names[i]=byte(id)==64 and 'P:'..id or a[1] and struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) or 's:'..id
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

        if (not old or old[1]) and not (ok('HDEL',S) and ok('ZREM',H) and ok('HINCRBY',S))
            or (expired or not old) and not (ok('HDEL',S) and ok('HDEL',B) and ok('ZREM',T) and (ok('ZCARD',H) and ok('DEL',S) and (not A or ok('DEL',A))
    and (p.persist or (ok('PEXPIREAT',S) and ok('PEXPIREAT',H) and ok('ZREVRANGE',H)))) and ok('HSET',S) and ok('HINCRBY',S)
    and ok('ZADD',D) and ok('ZADD',T) and ok('ZADD',H) and ok('ZREM',R) and ok('ZADD',R) and ok('ZREM',H)
    and (not A or (ok('ZADD',A) and ok('ZREM',A) and ok('ZRANGEBYSCORE',A)))) then ready=nil end
        if ready and type(pcall('ZADD',R,unpack(ready)))=='number' then
            call('HSET',S,unpack(records))
            call('HSET',B,unpack(stored))
            if ex then call('ZADD',T,unpack(timers)) end
            if bodies==0 then call('PERSIST',S); call('PERSIST',H) end
            for i=1,#drops,1000 do call('ZREM',ring,unpack(drops,i,math.min(#drops,i+999))) end
            for i=1,#adds,1000 do call('ZADD',ring,unpack(adds,i,math.min(#adds,i+999))) end
            for i=1,#places,1000 do call('HSET',tags,unpack(places,i,math.min(#places,i+999))) end
            if expired or not old then eventState.published,eventState.added,eventState.bodies=mask,added,nil
            else

if stale[1] then
    for i=1,#stale,1000 do call('HDEL',S,unpack(stale,i,math.min(#stale,i+999))) end
    call('ZREM',H,unpack(old))
    if shrink~=0 then call('HINCRBY',S,'history',shrink) end
end

                reply=mask
            end
        end
    end
end

    if reply then return reply end
elseif op=='e:pack' and not A and p.frames and not p.validateOnly and not p.routes and not p.restore and not p.separate
    and not p.times and not p.coalesce and not p.requiredGroups then
    local byte,sub,find,match=string.byte,string.sub,string.find,string.match
    local pcall,ok=redis.pcall,redis.acl_check_cmd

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

local gate
if p.layout then
    gate=pcall('HMGET',G,'#gate','#publishEpoch','o'..p.lane,'l'..p.lane)
    if gate[1]~=p.layout or (gate[3]~=(gate[2] or '0') and (gate[4] or '[]')~='[]') then gate=false end
else
    gate=pcall('HMGET',G,'#policy','o'..p.lane,'l'..p.lane)
    if gate.err or ((not gate[1] or gate[1]~=gate[2]) and (gate[3] or '[]')~='[]') then gate=false end
end
if gate then verifiedLane=p.lane end

    local digests=p.digestVector and ARGV[#ARGV-(p.mins and 1 or 0)]
    local raw=p.mins and ARGV[#ARGV]
    local lone=rows and #rows-#frames or 0
    local valid=gate and #ARGV==3+#frames+lone+(raw and 1 or 0)+(digests and 1 or 0)
        and (digests and #digests==32*count or not digests and p.grace==0)
        and (not raw or (p.at and #raw==3*count and #p.mins==#frames and #p.maxes==#frames))
        and type(pcall('ZCARD',R))=='number'

local route=call('HGET',C,'route:'..p.lane)
local only=route and match(route,'^%[%["(%d+)"%],%["%*"%]%]$')
only=only and {only}
local filters=route and not only and decode(route)
if filters and not (filters[1] and filters[2]) then filters=false end

    local dest,kind=only,p.kind
    if valid and not rows then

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
    local types,clocks,names,ring,tags={},{},{},KEYS[15],KEYS[16]
    local groups,quoted,at,due,dueText
    for i=1,valid and #frames+lone or 0 do
        local frame,row,member=frames[i],rows and rows[i]
        local n=frame and frame[2] or 1
        local last=first+n-1
        local ttl,known=p.ttl
        if n<1 or n>64 or n%1~=0 or last>count then valid=false; break end
        if frame and frame[3]~=nil then ttl=frame[3] end
        if ttl and (type(ttl)~='number' or ttl<1 or ttl>49999999999999 or ttl%1~=0) then valid=false; break end
        if row then
            kind,at=row[1],row[4]
            known=types[kind]
            if known then dest,groups,quoted=known[1],known[2],known[3]
            else
                dest=only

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
                    if not tag then places[#places+1]=gid; places[#places+1]='00000000000000000000000000000000000000000000000000001000000000000' end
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
    valid=valid and first==count+1
    local expired=valid and call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
    local old,stale,shrink=valid and not expired and call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,math.min(count,128)) or {},{},0

if old[1] then
    local names,m={},0
    for i=1,#old do
        local id=old[i]
        names[i]=byte(id)==64 and 'P:'..id or true and struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),
    tonumber(sub(id,15,18),16),tonumber(sub(id,20,23),16),tonumber(sub(id,25),16)) or 's:'..id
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

    if valid and (old and not expired or (ok('HDEL',S) and ok('HDEL',B) and ok('ZREM',T) and (ok('ZCARD',H) and ok('DEL',S) and (not A or ok('DEL',A))
    and (p.persist or (ok('PEXPIREAT',S) and ok('PEXPIREAT',H) and ok('ZREVRANGE',H)))) and ok('HSET',S) and ok('HINCRBY',S)
    and ok('ZADD',D) and ok('ZADD',T) and ok('ZADD',H) and ok('ZREM',R) and ok('ZADD',R) and ok('ZREM',H)
    and (not A or (ok('ZADD',A) and ok('ZREM',A) and ok('ZRANGEBYSCORE',A))))) and ok('HSET',S) and ok('HSET',B) and ok('ZADD',R) and (not timers[1] or ok('ZADD',T))
        and (bodies>0 or (ok('PERSIST',S) and ok('PERSIST',H)))
        and (not old or not old[1] or (ok('HDEL',S) and ok('ZREM',H) and ok('HINCRBY',S))) then
        local wrote=pcall('HSETEX',S,'FNX','FIELDS',b/2,unpack(fields))
        if wrote==1 then
            if bodies==0 then call('PERSIST',S); call('PERSIST',H) end
            for i=1,#stored,1000 do call('HSET',B,unpack(stored,i,math.min(#stored,i+999))) end
            for i=1,#ready,1000 do call('ZADD',R,unpack(ready,i,math.min(#ready,i+999))) end
            for i=1,#timers,1000 do call('ZADD',T,unpack(timers,i,math.min(#timers,i+999))) end
            for i=1,#drops,1000 do call('ZREM',ring,unpack(drops,i,math.min(#drops,i+999))) end
            for i=1,#adds,1000 do call('ZADD',ring,unpack(adds,i,math.min(#adds,i+999))) end
            for i=1,#places,1000 do call('HSET',tags,unpack(places,i,math.min(#places,i+999))) end
            local counters={'seq',next}
            if fresh then counters[3]='#bin'; counters[4]='2' end
            if extra>0 then counters[#counters+1]='ready'; counters[#counters+1]=(a[2] or 0)+extra end
            if timed>0 then counters[#counters+1]='timers'; counters[#counters+1]=(a[3] or 0)+timed end
            call('HSET',S,unpack(counters))
            if expired or not old then
                eventState.published,eventState.added,eventState.bodies,eventState.counters=1,math.min(count,128),nil,nil
            else

if stale[1] then
    for i=1,#stale,1000 do call('HDEL',S,unpack(stale,i,math.min(#stale,i+999))) end
    call('ZREM',H,unpack(old))
    if shrink~=0 then call('HINCRBY',S,'history',shrink) end
end

                reply=1
            end
        elseif wrote==0 then
            eventState.known=true
            if rows then reply={}
            elseif digests then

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

            end
        end
    end
    eventState.route=route
end

    if reply then return reply end
end


-- Over maxmemory, Valkey refuses a script's first growing write but none after another write.
-- A no-op delete lets everything except publication run, so consumers can drain a full server.
if reply==nil and op~='e:publish' and op~='e:pack' and op~='l:put' and op~='e:restore' and op~='e:prime' then
    redis.pcall('HDEL',S,'')
end
local function body(i) return ARGV[(p.vector and 3 or 2)+i] end
local function idx(i) return KEYS[14+i] end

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

if reply~=nil then idle(B,S,H); return reply end

-- Events of one type for a customer each come as columns. Only their IDs are needed until they are stored.
if p.rows then p.items={struct.unpack(string.rep('c36',#p.rows.keys),p.rows.ids)}; p.items[#p.rows.keys+1]=nil end
local singlePublish=op=='e:publish' and #p.items==1
function eventState.rawId(id)
    local sub=string.sub
    return struct.pack('>I4I2I2I2I6',tonumber(sub(id,1,8),16),tonumber(sub(id,10,13),16),tonumber(sub(id,15,18),16),
        tonumber(sub(id,20,23),16),tonumber(sub(id,25),16))
end
local ackRecords,ackShared=eventState
if not singlePublish or A then

-- The last ACK also runs idle(), which deletes state or schedules history expiry.
function eventState.canRelease(ok)
    return ok('HDEL',S,'x') and ok('HDEL',B,'x') and ok('ZREM',T,'x')
        and ok('HLEN',B) and ok('ZCARD',H) and ok('DEL',S)
        and (p.persist or (ok('PEXPIREAT',S,now) and ok('PEXPIREAT',H,now) and ok('ZREVRANGE',H,0,0)))
end
function eventState.canSettle(ok,sweeps)
    return eventState.canRelease(ok) and ok('HGET',S,'x') and ok('HGET',C,'x')
        and ok('HSET',S,'x','x') and ok('HINCRBY',S,'x',1)
        and ok('ZADD',D,0,'x') and ok('ZADD',T,0,'x') and ok('ZADD',H,0,'x')
        and ok('ZREM',R,'x') and ok('ZADD',R,0,'x')
        and (not sweeps or (ok('ZREM',H,'x') and ok('ZRANGEBYSCORE',T,'-inf',now)
            and ok('ZRANGEBYSCORE',H,'-inf',now)))
end
if A then
    function eventState.canDispatch(ok)
        return ok('ZADD',A,0,'x') and ok('ZREM',A,'x')
            and ok('ZRANGEBYSCORE',A,'-inf',now) and ok('DEL',A)
    end
end
if op=='e:stats' then
    function eventState.stats()
        local function logical(index,key)
            return call('ZCARD',index)+tonumber(call('HGET',S,key) or 0)
        end
        return encode({ready=logical(R,'ready'),dead=call('ZCARD',D),bodies=call('HLEN',B),
            history=logical(H,'history'),timers=logical(T,'timers'),legacyBodies=call('HLEN',LB),
            legacyHistory=call('ZCARD',LR)})
    end
end

-- A retained history need not slow empty polls. Check the shard gate and
-- compact queue before skipping coordination, expansion and quota setup.
-- A fair poll also clears the ring once every queue is empty.
local emptyClaim=op=='e:claim' and p.limit>1 and not p.previous and not p.ids and redis.pcall('ZCARD',R)==0
    and (not p.fair or call('EXISTS',idx(1))==0)
if (emptyClaim or op=='e:stats' or op=='e:sweep') and not p.rev and not p.ticket
    and not p.blocked and not p.coalesced and (not p.layout or call('HGET',G,'#gate')==p.layout) then
    singleRoute=call('HGET',F,'p')
    local ok=redis.acl_check_cmd
    local bin=not singleRoute and redis.pcall('HGET',S,'#bin')
    if not singleRoute and type(bin)~='table' and (not A or eventState.canDispatch(ok)) then
        if bin and bin~='2' then return redis.error_reply('ERR unsupported ID layout') end
        if op=='e:stats' then return eventState.stats() end
        local due=redis.pcall('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)
        if not due.err and not due[1] then due=redis.pcall('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1) end
        if op=='e:sweep' and not due.err and not due[1] then return 0 end
        if op=='e:claim' and not due.err and not due[1] and eventState.canSettle(ok,true) then
            -- Missing permissions fall back to the normal claim checks.
            if ok('HGET',G,'x') and ok('HGET',B,'x') and ok('ZRANGEBYLEX',R,'-','+')
                and ok('HMGET',G,'x') and ok('HSET',G,'x','x') and ok('HSET',C,'x','x') then
                local gid=call('HGET',C,'n:'..p.lane..':'..p.name)
                if not gid or not call('HGET',C,'g:'..gid) then return redis.error_reply('ERR unknown consumer group') end
                return p.probe and -11 or {}
            end
        end
    end
end
-- Expanded signatures hold a 43-byte digest followed by receipt UUIDs.
function ackRecords.drop(id,key,record,k,token)
    local fields={key,'e:'..id}
    if token then fields[3]='d:'..k; fields[4]='t:'..token end
    for i=44,#record,36 do fields[#fields+1]='t:'..string.sub(record,i,i+35) end
    for i=1,#fields,512 do call('HDEL',S,unpack(fields,i,math.min(#fields,i+511))) end
end
function ackRecords.shared(k,id,value,key,history,token)
    call('HSET',S,key,history,'t:'..token,'+'..k,'e:'..id,value)
    call('HDEL',S,'d:'..k)
    call('ZREM',T,k)
end
function ackRecords.single(k,id,key,signature,token,grace)
    if grace>0 then
        call('ZADD',H,now+grace,id)
        call('HSET',S,key,signature..token,'t:'..token,'+'..k)
    else call('HDEL',S,key,'t:'..token) end
    call('ZREM',T,k)
    call('HDEL',B,id)
    freed=true
end
-- A turn has already resolved the subscriber and checked settlement permissions.
function ackShared(token,gid)
    local ok=redis.acl_check_cmd
    if not ok('HMGET',S,'x') then return end
    local k,layout=unpack(call('HMGET',S,'t:'..token,'#bin'))
    if k and (not layout or layout=='2') and string.byte(k)~=43
        and string.sub(k,1,#k-37)==(gid or call('HGET',C,'n:'..p.lane..':'..p.name)) then
        local id=string.sub(k,-36)
        local key=layout and eventState.rawId(id) or 's:'..id
        local a=call('HMGET',S,'d:'..k,'e:'..id,key)
        local d=a[1]
        if not d and not a[2] and a[3] and string.byte(a[3],44)==33 then
            local v=decode(string.sub(a[3],45))
            if v[6] or v[7]~=token or v[8]<=now or v[1]..':'..id~=k then return end
            local grace=v[10] or 0
            if not gid and (not eventState.canRelease(ok) or (grace>0 and not (ok('HSET',S,'x','x') and ok('ZADD',H,0,'x')))) then
                return redis.error_reply('NOPERM delivery permissions required')
            end
            ackRecords.single(k,id,key,string.sub(a[3],1,43),token,grace)
            if not gid then idle(B,S,H) end
            return 1
        end
        if d and a[2] and a[3] and string.byte(d)==105 and string.sub(d,2,37)==token
            and tonumber(string.sub(d,38,53))>now then
            local refs,e
            if string.byte(a[2])==35 then
                if string.sub(a[2],3,38)==id then refs=string.byte(a[2],2) end
            else
                e=decode(a[2])
                if not e.parent and not e.pos and e.body==id and e.refs and (e.refs>1 or (e.refs==1 and e.grace==0)) then refs=e.refs end
            end
            if refs and refs>=1 and refs<=64 then
                if not gid and (not eventState.canRelease(ok) or (refs>1 and not ok('HSET',S,'x','x'))) then
                    return redis.error_reply('NOPERM delivery permissions required')
                end
                if refs>1 then
                    if e then e.refs=refs-1 end
                    local value=e and encode(e) or '#'..string.char(refs-1)..string.sub(a[2],3)
                    ackRecords.shared(k,id,value,key,a[3]..token,token)
                else
                    ackRecords.drop(id,key,a[3],k,token)
                    call('ZREM',T,k)
                    call('HDEL',B,id)
                    freed=true
                    if not gid then idle(B,S,H) end
                end
                return 1
            end
        end
    end
end

end

local hints,hintWindow
if op=='e:dispatch' then
    hintWindow=math.max(8,p.maxPages)
    if not p.pages and A and not p.blocked and not p.rev and not p.ticket then
        singleRoute=call('HGET',F,'p')
        if not singleRoute then
            local clock=now+(tonumber(stamp[2])%1000)/1000
            hints=call('ZRANGEBYSCORE',A,'-inf',clock,'LIMIT',0,hintWindow)
            if #hints==0 and (not p.layout or call('HGET',G,'#gate')==p.layout)
                and not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
                and not call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1)[1] then
                return p.probe and -11 or {}
            end
        end
    end
end


-- During a simple edit, dispatch can still serve unrelated lanes.
local editing
local function bindings(lane)
    local value=lane==p.lane and eventState.links or call('HGET',G,'l'..lane)
    return value and decode(value) or {}
end
-- Within one script, identical balances stay identical when every lane charges
-- the same keys. Keep one calculation and write the result to every key.
local function coalesce(names,rows,indexed)
    local first,copies,n={},nil,0
    for i,key in ipairs(names) do
        local raw=rows[indexed and key or i]
        local source=raw and first[raw]
        if source then
            copies=copies or {}
            local keys=copies[source] or {}
            keys[#keys+1]=key
            copies[source]=keys
        else
            if raw then first[raw]=key end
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
    local links=call('HMGET',G,unpack(fields))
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
    if #fields>0 then
        local raw=call('HMGET',G,unpack(fields))
        for i,key in ipairs(fields) do
            local value=raw[i]
            rows[key]=value
            if (op=='e:dispatch' or p.scan) and value and string.find(value,'"state":"PAUSED"',1,true) then
                paused=paused or {}
                paused[key]=true
            end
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
local function policies(lane)
    local names=bindings(lane)
    local n=#names
    if n==0 then return names end
    for i=1,n do names[i]='q'..names[i] end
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
local function roll(q,start)
    q.start=start; q.used='0'; q.reserve=0
    q.credit=nil; q.exhausted=nil; q.drained=nil; q.growth=nil; q.jointMax=nil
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
    local cap=current and q.exhausted and (q.credit or q.slice) or q.capacity
    return spare(cap,current and q.used or '0',spent+1)>spent
end
-- Only a short joint claim needs the global bound. Independent readers can spend the remainder.
local function canBorrow(lane,width,subscriber,pending)
    if subscriber and not eligible(subscriber,pending or 0) then return false end
    local names,rows
    if p.scan and budgetRows then names,rows=budgetLanes[lane],budgetRows
    else names,rows=policies(lane) end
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
            if spare(q.capacity,current and q.used or '0',width)<width then return false end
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
    if not q.credit and not q.exhausted and not q.drained and not q.jointMax and q.state=='ACTIVE' and q.capacity and q.delay and q.reserve==0 and
        not (q.quantum or q.hold or q.cursor or q.waking or q.paused) then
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
        names,rows=policies(lane)
        -- A single hint or an oversized preload falls back to a direct read.
        if editing then
            for _,key in ipairs(names) do
                if key==editing then needsCredit=false; return 0 end
            end
        end
        if #names>=8 then coalesce(names,rows,false)
        elseif requested>0 and op=='e:claim' and #names>1 and rows[1] and rows[1]==rows[2] then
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

local singleIds,grant,settle,checkpoint,syncSingle
if singleRoute~=false or op=='e:prime' then

-- Joint grants must match joint receipts when rebuilding delivery state.
function singleIds(value,joint)
    if not joint then return decode(value) end
    assert(string.byte(value)==33,'Invalid fanout format')
    return decode(string.sub(value,2))
end
function grant(route,lane,scheduled,ttl,ids,shape,stale,oldest,joint,rows)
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

function settle(lane,ids,policies,scheduled,meta,joint)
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
function checkpoint(route)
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

function syncSingle()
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
else gate=eventState.gate or call('HGET',G,'#gate') end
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
    if syncSingle then
        local blocked=syncSingle()
        if blocked~=nil then return blocked end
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
local function roll(q,start)
    q.start=start; q.used='0'; q.reserve=0
    q.credit=nil; q.exhausted=nil; q.drained=nil; q.growth=nil; q.jointMax=nil
end

    if op=='m:quote' then
        -- Persist a single plan so recovery follows exactly the same donor order.
        local empty=p.empty and decode(p.empty)
        -- The next event on this lane costs more than the shard has left.
        local at,lane,need=string.match(call('HGET',G,'#need') or '','^(%d+)|([^|]+)|(%d+)$')
        need=lane==p.lane and now-at<5000 and tonumber(need) or 0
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
            local cost=math.min(need,tonumber(q.capacity))
            local required=math.max(p.required*width,cost)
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
                local units=math.max(cost-left,math.min(limit,math.max(required-left,q.growth or initial,burst()-left)))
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
                    q.drained=nil
                end
                if item.empty then
                    local left=spare(q.credit or credit,q.used,16)
                    if left==0 then
                        q.exhausted=true
                        result.empty={key=item.key,consumer=item.consumer,start=item.start}
                    else
                        q.drained=true
                        if not item.consumer and left<16 then q.jointMax=left end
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
    if syncSingle and not blocked then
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
            policies[#policies+1]={index=index,key=key,consumer=consumer,capacity=q.capacity,seconds=q.seconds,
                start=q.start,used=q.used,hold=q.hold}
        else ready=false end
    end
    if not blocked and (p.op=='g:batch' or p.op=='e:batch') then
        for _,item in ipairs(p.rates) do
            if item.key then add('q'..item.key,false,item.index)
            else add(consumerField(item),true,item.index) end
        end
    elseif p.op=='g:rate' then add('q'..p.key,false)
    elseif p.op=='e:rate' then add(consumerField(p),true) end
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
    q.drained=nil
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
if syncSingle and op~='g:maintain' and op~='l:tick' then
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
                if op=='g:delete' then clearRetention('g:'..key) end
                call('ZREM',GT,key)
                call('HDEL',G,'q'..key,'n'..key,'z'..key)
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
            q.capacity=nullable(p.capacity)
            if q.seconds~=p.seconds then
                q.seconds=p.seconds
                if q.start or (q.hold and q.hold>now) then
                    q.hold=math.max(q.hold or 0,window(q)+q.seconds*1000)
                end
                q.start=nil; q.used='0'
            end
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


local canSettle=eventState.canSettle
if p.denied and ((op=='e:ready' and #p.lanes==0)
    or (op=='e:pages' and not p.ids and #p.scan==0)) then
    if not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
        and not call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1)[1] then return {} end
    if op=='e:pages' and p.denied[4] then return -6 end
end

local pageBytes=67108864
local function bodySize(data,enc)
    if not enc then return #data end
    local a,b,c,d=string.byte(data,11,14)
    return math.max(#data,((a*256+b)*256+c)*256+d)
end
local function config(k)
    local v=call('HGET',C,k)
    if v then return decode(v) end
end
local function configure(k,v) call('HSET',C,k,encode(v)) end
-- Keep the counter last. A new window or a policy edit rebuilds the prefix.
local function chargedPolicy(g,raw,n)
    local used=plus(g.used,n)
    local suffix=raw and ',"used":"'..g.used..'"}'
    if raw and string.sub(raw,-#suffix)==suffix then raw=string.sub(raw,1,-#suffix-1)
    else
        g.used=nil
        raw=string.sub(encode(g),1,-2)
    end
    g.used=used
    return raw..',"used":"'..used..'"}'
end
local function err(s) return redis.error_reply('ERR '..s) end
-- Keep filters out of the policy records read and charged on every claim.
local function filtersFor(gid,raw,g)
    if raw==nil then raw=call('HGET',C,'f:'..gid) end
    if raw then return decode(raw) end
    return (g or config('g:'..gid)).filters
end
local function ts(t) return string.format('%016.0f',math.max(0,t)) end
if op=='e:born' then return call('HGET',C,'#born') end
if op=='e:create' or op=='e:pause' or op=='e:filters' or op=='e:rate' or op=='e:batch' then
    local pauseRevision=p.rev or p.change
    local function edit(op,p)
        local alias='n:'..p.lane..':'..p.name
        local gid=call('HGET',C,alias)
        local raw=gid and call('HGET',C,'g:'..gid)
        local g=raw and decode(raw)
        if op=='e:create' then
            -- Marks this data set. A client compares it to tell a lost subscription from a deleted one.
            if not call('HGET',C,'#born') then call('HSET',C,'#born',ts(now)) end
            if g then

local function consumerConflict(g,filters,config)
    for _,f in ipairs({'ackTimeoutMs','maxRetries','retryDelayMs','retryMaxMs','required','capacity','seconds'}) do
        if g[f]~=config[f] then return 'ERR consumer group already has another policy' end
    end
    if encode(filters)~=encode(config.filters) then return 'ERR consumer group already has other filters' end
end

                local conflict=consumerConflict(g,filtersFor(gid,nil,g),p.config)
                if conflict then return redis.error_reply(conflict) end
                if not g.name or g.filters then
                    g.name=p.name; g.filters=nil
                    call('HSET',C,'g:'..gid,encode(g),'f:'..gid,encode(p.config.filters))
                end
                return gid
            end
            gid=plus(call('HGET',C,'gid') or '0',1)
            if #gid>19 or (#gid==19 and gid>'9223372036854775807') then return err('consumer ID exhausted') end
            local a=config('a:'..p.lane) or {}
            a[#a+1]=gid
            p.config.slice=p.slice
            p.config.name=p.name
            p.config.lane=p.lane
            if p.config.paused then p.config.pausedAt=now; p.config.pauseId=pauseRevision or ts(now) end
            -- Replace the filter snapshot in the same command as the membership change.
            if #a==2 then call('HDEL',C,'only:'..p.lane) end
            local filters=p.config.filters
            p.config.filters=nil
            local route=#a==1 and #filters<=64 and encode({a,filters}) or 'false'
            call('HSET',C,'gid',gid,'#policy',gid,'a:'..p.lane,encode(a),'g:'..gid,encode(p.config),
                'f:'..gid,encode(filters),alias,gid,'route:'..p.lane,route)
            return gid
        end
        if not g then return err('unknown consumer group') end
        if op=='e:pause' or op=='e:filters' or op=='e:rate' then
            if op=='e:pause' then
                if p.paused and not g.paused then g.pausedAt=now; g.pauseId=pauseRevision end
                if not p.paused then g.pausedAt=nil; g.pauseId=nil end
                g.paused=p.paused
            elseif op=='e:filters' then
                local subs=config('a:'..p.lane)
                local route=#subs==1 and #p.filters<=64 and encode({subs,p.filters}) or 'false'
                if g.filters then
                    g.filters=nil
                    call('HSET',C,'g:'..gid,encode(g),'f:'..gid,encode(p.filters),'route:'..p.lane,route)
                else
                    call('HSET',C,'f:'..gid,encode(p.filters),'route:'..p.lane,route)
                end
                return 1
            else
                if g.seconds~=p.seconds then
                    g.seconds=p.seconds
                    if g.start or (g.hold and g.hold>now) then g.hold=math.max(g.hold or 0,window(g)+g.seconds*1000) end
                    g.start=nil; g.used='0'
                end
                g.capacity=p.capacity
            end
            if p.change then call('HSET',C,'g:'..gid,encode(g),'#policy',p.change)
            else configure('g:'..gid,g) end
            return 1
        end
    end
    if op~='e:batch' then return edit(op,p) end
    local replies={}
    for i,item in ipairs(p.items) do
        local reply=edit(item.op,item)
        replies[i]=type(reply)=='table' and '!'..reply.err or tostring(reply)
    end
    return encode(replies)
end

-- Keep a shard's field layout until its last live ID drains.
if not redis.acl_check_cmd('HGET',S,'#bin') or (op=='e:pack' and not redis.acl_check_cmd('HLEN',S)) then
    return redis.error_reply('NOPERM state read permissions required')
end
if A and not eventState.canDispatch(redis.acl_check_cmd) then
    return redis.error_reply('NOPERM active lane index permissions required')
end
-- Current millisecond timestamps need three leading zeros.
local function stampMs(t)
    if t>=1000000000000 and t<10000000000000 then return '000'..t end
    return ts(t)
end
local function prefix(gid,scheduled) return gid..(scheduled and '|1|' or '|0|') end
local function row(gid,id) return gid..':'..id end

local activePolicy,chargeClaim,lease,leaseSingle,shortage
if not singlePublish then

function activePolicy(g,raw)
    if g.paused or (g.capacity and g.hold and now<g.hold) then return false end
    local start=window(g)
    if g.start and start<g.start then return false end
    if start~=g.start then roll(g,start); raw=nil end
    return true,raw
end

function chargeClaim(gid,g,raw,count)
    charge(p.lane,count)
    if g.capacity then call('HSET',C,'g:'..gid,chargedPolicy(g,raw,count)) end
end
function lease(k,id,gid,e,receipt,deadline,data,compact)
    local v='i'..receipt..stampMs(deadline)..(p.worker or '')
    call('HSET',S,'d:'..k,v,'t:'..receipt,k)
    call('ZADD',T,deadline,k)
    if compact then
        return {'["'..gid..'",'..string.sub(compact,40,-2)..',false,"'..receipt..'",'..deadline..']',data,id}
    end
    return {encode({gid,e.kind,e.at,e.ex,e.enc,false,receipt,deadline}),data,id}
end
function leaseSingle(k,id,key,sigKey,sig,a,receipt,deadline,data)
    a[6]=false; a[7]=receipt; a[8]=deadline; a[9]=p.worker or false
    local value=encode(a)
    call('ZREM',R,key)
    call('HSET',S,sigKey,string.sub(sig,1,44)..value,'t:'..receipt,k)
    call('ZADD',T,deadline,k)
    return {value,data,id}
end

-- One contender starts the transfer. This per-shard hint never grants a permit.
function shortage(cost)
    if cost then
        if p.rebalanced then return {} end
        if redis.acl_check_cmd('HSET',G,'#need','') then call('HSET',G,'#need',now..'|'..p.lane..'|'..cost) end
    end
    if not p.rebalanced then
        local last=tonumber(call('HGET',G,'#refill'))
        if last and now>=last and now<last+16 then return -10 end
        if redis.acl_check_cmd('HSET',G,'#refill',now) then call('HSET',G,'#refill',now) end
    end
    return -7
end

end
if not singlePublish or p.fair then

function eventState.bulk(command,key,args)
    for i=1,#args,2048 do call(command,key,unpack(args,i,math.min(#args,i+2047))) end
end


-- Returns its cost, its customer and the end of its type.
do
    local find,sub=string.find,string.sub
    function eventState.fairParts(kind)
        local first=find(kind,'#',1,true)
        local last=first and find(kind,'#',first+2,true)
        if last and last<#kind then return sub(kind,first+1,last-1),sub(kind,last+1),first end
        return nil,nil,first
    end
end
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
if p.fair then
-- Give each listed customer a place in the ring. Returned work lowers its tag by the unused cost.
function eventState.join(names,refunds)
    local ring,tags=idx(1),idx(2)
    local clocks,adds,drops,rows={},{},{},{}
    local lastTag,value
    for i=1,#names,512 do
        local last=math.min(#names,i+511)
        local found=call('HMGET',tags,unpack(names,i,last))
        for j=i,last do
            local name,old=names[j],found[j-i+1]
            local gid=names[name]
            local refund=refunds and refunds[name] or 0
            local parked=old and string.byte(old)==112
            if not old or parked or refund>0 then
                local tag=clocks[gid]
                if not tag then
                    local saved=call('HGET',tags,gid)
                    tag=tonumber(saved) or 1000000000000
                    clocks[gid]=tag
                    if not saved then rows[#rows+1]=gid; rows[#rows+1]='0000000000000000000000000000000000000000000000000'..ts(tag) end
                end
                local key=string.sub(name,#gid+2)
                if old then
                    if parked then old=string.sub(old,2) end
                    drops[#drops+1]=gid..(parked and '}' or '|')..old..key
                    tag=parked and math.max(tonumber(old),tag) or tonumber(old)
                end
                if refund>0 then tag=tag-refund end
                if tag~=lastTag then lastTag,value=tag,ts(tag) end
                local n=#adds
                adds[n+1]='0'; adds[n+2]=gid..'|'..value..key
                n=#rows
                rows[n+1]=name; rows[n+2]=value
            end
        end
    end
    eventState.bulk('ZREM',ring,drops)
    eventState.bulk('ZADD',ring,adds)
    eventState.bulk('HSET',tags,rows)
end
function eventState.fairAllowed()
    local ok=redis.acl_check_cmd
    return ok('HMGET',idx(2),'x') and ok('HGET',idx(2),'x') and ok('HSET',idx(2),'x','x') and ok('HDEL',idx(2),'x')
        and ok('ZADD',idx(1),0,'x') and ok('ZREM',idx(1),'x') and ok('ZRANGEBYLEX',idx(1),'-','+')
end
end

end

local fair
if p.fair and not p.validateOnly and (op=='e:publish' or op=='e:pack') then
    if not eventState.fairAllowed() then return redis.error_reply('NOPERM fair ring permissions required') end
    local names={}
    fair={}
    local count=0
    function fair.note(gid,key)
        local name=gid..'|'..key
        if not names[name] then count=count+1; names[name]=gid; names[count]=name end
    end
    -- Pass a cost, or false for none, and a key that are known already.
    function fair.entry(gid,kind,at,order,id,cost,key)
        if cost==nil then cost,key=eventState.fairParts(kind) end
        if not cost then return prefix(gid,at)..order..':'..id end
        if at then return gid..'|3|'..order..':'..id end
        fair.note(gid,key)
        return eventState.fairEntry(gid,cost,key,order,id)
    end
    function fair.join() eventState.join(names) end
end

-- With no overdue timers, a new shared delivery needs only a lease and a charge.
local firstDue,firstGroup,layout=eventState.page,eventState.gid,eventState.layout
if op=='e:claim' and p.limit==1 and not eventState.tried and p.decode and not p.fair and (not p.previous or string.byte(p.previous,15)==52)
    and not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
    and not call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1)[1] then
    firstGroup=call('HGET',C,'n:'..p.lane..':'..p.name)
    local gid=firstGroup
    if not gid then return err('unknown consumer group') end
    local pre='['..prefix(gid,p.scheduled)
    firstDue=call('ZRANGEBYLEX',R,pre,pre..stampMs(now)..'~','LIMIT',0,1)
    local key=firstDue[1]
    if key and string.byte(key,-37)~=64 then
        local id=string.sub(key,-36)
        local k=row(gid,id)
        local d,meta,sig
        if redis.acl_check_cmd('HMGET',S,'x') then
            d,meta,layout,sig=unpack(call('HMGET',S,'d:'..k,'e:'..id,'#bin','s:'..id))
        else
            layout=call('HGET',S,'#bin')
            d=call('HGET',S,'d:'..k)
            if d and string.byte(d)==114 then meta=call('HGET',S,'e:'..id) end
        end
        if layout and layout~='2' then return err('unsupported ID layout') end
        if layout and not d and not meta then sig=call('HGET',S,eventState.rawId(id)) end
        local a=sig and string.byte(sig,44)==33 and decode(string.sub(sig,45))
        local ready=d and string.byte(d)==114 and meta
        local compact=ready and string.byte(meta)==35 and string.sub(meta,3,38)==id and meta
        local e=ready and not compact and decode(meta)
        -- The final comma-delimited expiry and codec flag fit in 24 bytes.
        local expires=compact and string.match(compact,',([^,]+),%a+%]$',-24)
        if not string.find(a and a[2] or compact or e and e.kind or '','#',compact and 40 or 1,true)
            and ((a and a[6] and a[1]==gid and (not a[4] or a[4]>now))
            or (compact and (expires=='false' or tonumber(expires)>now))
            or (e and not e.pos and not e.parent and (not e.ex or e.ex>now))) then
            local raw=call('HGET',C,'g:'..gid)
            local g=decode(raw)
            local open,policy=activePolicy(g,raw)
            if open and allowance(p.lane,available(g,1))>0 then
                local ok=redis.acl_check_cmd
                if not (ok('ZREM',R,'x') and ok('HSET',S,'x','x') and ok('ZADD',T,0,'x')
                    and (not g.capacity or ok('HSET',C,'x','x')) and (#fields==0 or ok('HSET',G,'x','x'))) then
                    return redis.error_reply('NOPERM delivery permissions required')
                end
                local data=call('HGET',B,id)
                if not data then return err('missing event body') end
                -- An expired, repeated or foreign receipt cannot advance the queue.
                if not p.previous or (canSettle(ok,true) and ackShared(p.previous,gid)==1) then
                    local result
                    if a then result=leaseSingle(k,id,key,layout and eventState.rawId(id) or 's:'..id,sig,a,p.seed,now+g.ackTimeoutMs,data)
                    else
                        call('ZREM',R,key)
                        result=lease(k,id,gid,e,p.seed,now+g.ackTimeoutMs,data,compact)
                    end
                    chargeClaim(gid,g,policy,1)
                    return {result}
                end
            elseif not p.previous then return needsCredit and shortage() or {} end
        end
    end
end

local counters
if layout==nil then
    if op=='e:pack' and redis.acl_check_cmd('HMGET',S,'seq') then
        counters=eventState.counters or call('HMGET',S,'seq','ready','timers','history','#bin')
        layout=counters[5]
    else layout=call('HGET',S,'#bin') end
    if layout and layout~='2' then return err('unsupported ID layout') end
end
if firstDue and not firstDue[1] and not p.previous then return {} end
if op=='e:stats' then return eventState.stats() end
local rawIds=layout=='2'
if not layout and op=='e:pack' and not p.separate then
    local size=call('HLEN',S)
    rawIds=size==0
    -- Only the signature field of a single event depends on the layout. Rename a few of them
    -- before the first frame, or single events would keep the shard on text IDs until it drains.
    if size>0 and size<=4096 and counters and not p.validateOnly and (counters[2] or '0')=='0'
        and (counters[3] or '0')=='0' and (counters[4] or '0')=='0' and redis.acl_check_cmd('HKEYS',S)
        and redis.acl_check_cmd('HSET',S,'x','x') and redis.acl_check_cmd('HDEL',S,'x') then
        local old={}
        for _,field in ipairs(call('HKEYS',S)) do
            local tag=string.sub(field,1,2)
            -- A frame stored with text IDs keeps its layout.
            if tag=='P:' then old=nil; break end
            if tag=='s:' then old[#old+1]=field end
        end
        if old then
            for i=1,#old,512 do
                local last=math.min(#old,i+511)
                local fields=call('HMGET',S,unpack(old,i,last))
                for j=#fields,1,-1 do fields[2*j]=fields[j]; fields[2*j-1]=eventState.rawId(string.sub(old[i+j-1],3)) end
                call('HSET',S,unpack(fields))
                call('HDEL',S,unpack(old,i,last))
            end
            call('HSET',S,'#bin',2)
            layout,rawIds='2',true
        end
    end
end
local function skey(id)
    return rawIds and eventState.rawId(id) or 's:'..id
end

local lastSignal,lastDue,requeued
local function signal(lane,at,due)
    if not A or not lane then return end
    local hint=(at and '1' or '0')..lane
    due=math.max(now,due)
    if op=='e:fail' and hint==lastSignal and due>=lastDue then return end
    call('ZADD',A,'LT',due,hint)
    lastSignal,lastDue=hint,due
end
local share,routing,recipients,rememberRoute,includesGroups
local publishedRoute,remembered
if op=='e:publish' or op=='e:pack' or op=='e:prime' or op=='e:renew' then
    -- Store each payload once. Register all matching subscribers in three commands.
    function share(id,sig,e,dest,due,order)
        -- Shared header: #, subscriber count, body UUID, then [type, schedule, expiry, codec].
        local compact=not e.pos and not e.lane and e.grace==0 and e.body==id
        local value=compact and '#'..string.char(#dest)..id..encode({e.kind,e.at,e.ex,e.enc or false}) or encode(e)
        local fields={skey(id),sig,'e:'..id,value}
        local entries,timers={},e.ex and {}
        local suffix=(e.at and '1|' or '0|')..stampMs(due)..':'..order
        local v='r'..suffix
        for i,gid in ipairs(dest) do
            local k=row(gid,id)
            local j=i*2
            fields[j+3]='d:'..k; fields[j+4]=v
            entries[j-1]=0
            entries[j]=fair and fair.entry(gid,e.kind,e.at,string.sub(suffix,3),id) or gid..'|'..suffix..':'..id
            if timers then timers[j-1]=e.ex; timers[j]=k end
        end
        call('HSET',S,unpack(fields))
        if timers then call('ZADD',T,unpack(timers)) end
        call('ZADD',R,unpack(entries))
        signal(e.lane,e.at,due)
    end
    local function matches(filters,kind)
        for _,f in ipairs(filters) do
            if f=='*' or kind==f or (string.sub(f,-2)=='.*' and string.sub(kind,1,#f-1)==string.sub(f,1,-2)) then
                return true
            end
        end
        return false
    end
    -- Membership and filter edits replace the snapshot in the same script.
    local function filterLists(lane)
        local ids=config('a:'..lane) or {}
        local filters,common,entries={},true,0
        local raw
        if #ids>=2 and #ids<=16 and redis.acl_check_cmd('HMGET',C,'x') then
            local keys={}
            for i,gid in ipairs(ids) do keys[i]='f:'..gid end
            raw=call('HMGET',C,unpack(keys))
        end
        for i,gid in ipairs(ids) do
            local row=filtersFor(gid,raw and raw[i])
            filters[i]=row
            entries=entries+#row
            if common and i>1 then
                if #row~=#filters[1] then common=false
                else
                    for j,f in ipairs(row) do if f~=filters[1][j] then common=false; break end end
                end
            end
        end
        if common then return {ids,filters[1] or {}},#(filters[1] or {}) end
        return {ids,{},filters},entries
    end
    function routing(lane,stored)
        local route
        if stored==nil then route=config('route:'..lane)
        elseif stored then route=decode(stored) end
        if route then return route end
        local filters,n=filterLists(lane)
        if p.validateOnly or #filters[1]==0 or #filters[1]>16 then return filters end
        if n<=64 then return filters,filters end
        return {recent={},lists=filters}
    end
    local function selected(route,kind)
        if not route[3] then return matches(route[2],kind) and route[1] or {} end
        local dest={}
        for i,filters in ipairs(route[3]) do
            if matches(filters,kind) then dest[#dest+1]=route[1][i] end
        end
        return dest
    end
    -- For wide filters, cache only sixteen concrete matches. Quotas and pauses stay live.
    function recipients(route,kind,lane)
        if p.fair then kind=string.match(kind,'^[^#]*') end
        local recent=route.recent
        if not recent then return selected(route,kind) end
        for _,entry in ipairs(recent) do
            if entry[1]==kind then return entry[2] end
        end
        route.lists=route.lists or filterLists(lane)
        local dest=selected(route.lists,kind)
        if #dest>0 and not p.validateOnly then
            if #recent>=16 then table.remove(recent,1) end
            recent[#recent+1]={kind,dest}
            route.update={recent=recent}
        end
        return dest
    end
    function rememberRoute(lane,route)
        if route and redis.acl_check_cmd('HSET',C,'x','x') then configure('route:'..lane,route) end
    end
    -- Compact unguarded singles and ordinary packs need no guard helpers.
    -- Individual lists occupy slot 9 after the optional replay proof, or slot 6 of a route.
    if p.requiredGroups or p.routes or p.fair or (op=='e:publish' and (#p.items>1 or p.items[1][9])) then
        -- Check the actual delivery list, including cached filters. Alias lookups and
        -- membership sets are shared only within this invocation, never across edits.
        local aliases,sets,within
        function includesGroups(dest,names,lane)
            if within~=lane then aliases,sets,within={},{},lane end
            local members=sets[dest]
            if not members then
                members={}
                for _,gid in ipairs(dest) do members[gid]=true end
                sets[dest]=members
            end
            for _,name in ipairs(names) do
                local gid=aliases[name]
                if not gid then
                    gid=call('HGET',C,'n:'..lane..':'..name)
                    aliases[name]=gid
                end
                if not members[gid] then return false end
            end
            return true
        end
    end

if op=='e:renew' then return 0 end
if op=='e:prime' then
    if call('HLEN',S)>0 or call('HLEN',B)>0 or call('ZCARD',H)>0 then return 0 end
    local lane,kind,scheduled,ttl,joint=unpack(decode(string.sub(p.route,2)))
    if not canPublish(lane) then return 0 end
    local route,remember=routing(lane)
    local ids=recipients(route,kind,lane)
    if #ids==0 or #ids>16 then return 0 end
    local rows
    if joint then
        if #joint~=#ids then return 0 end
        -- Reorder only the grant. Preserve the routing snapshot for other publishers.
        local positions,ordered={},{}
        rows={}
        for i,name in ipairs(joint) do positions[name]=i end
        for _,gid in ipairs(ids) do
            local q=config('g:'..gid)
            local i=positions[q.name]
            if not i or ordered[i] then return 0 end
            ordered[i]=gid; rows[i]=q
        end
        ids=ordered
    end
    local shape=not joint and #ids>1 and tostring(#ids) or (scheduled and tostring(p.at) or 'i')
    local size
    if #ids>1 and not joint then
        size=redis.pcall('ZCARD',J)
        if type(size)=='table' then return size end
    else
        local head=redis.pcall('LRANGE',J,0,0)
        if head.err then return head end
        size=#head
    end
    if size~=0 then return redis.error_reply('ERR orphaned compact ready index') end
    if not grant(p.route,lane,scheduled,ttl,ids,shape,math.huge,p.at,joint,rows) then return 0 end
    rememberRoute(lane,remember or route.update)
    call('HSET',F,'seq',100000000)
    return 1
end

end
-- Only publication can change the body count between preflight and wake.
local publicationBodies
-- These probes also prove whether the publication sweep has any work.
local dueWork=false
local keyError,counterValue,dueError,eventKeysError,packetCounters
if op~='e:claim' and op~='e:ack' then

-- Read-only probes catch key-type and ACL failures before publishing a record.
function keyError(command,key)
    local result=redis.pcall(command,key)
    if type(result)=='table' then return result end
end
function counterValue(value)
    -- Leave headroom for a whole batch and preserve exact Lua arithmetic.
    return not value or (value=='0' or (#value<=15 and string.match(value,'^%-?[1-9]%d*$')))
end

function dueError(key)
    local head=redis.pcall('ZRANGEBYSCORE',key,'-inf',now,'LIMIT',0,1)
    if head.err then return head end
    if head[1] then dueWork=true end
end
function eventKeysError(sweep,ttl)
    publicationBodies=eventState.bodies or redis.pcall('HLEN',B)
    if type(publicationBodies)=='table' then return publicationBodies end
    return keyError('ZCARD',R)
        or (not sweep and ttl and keyError('ZCARD',T))
        or (sweep and (dueError(T) or dueError(H) or keyError('ZCARD',D)))
        or (A and keyError('ZCARD',A))
end
function packetCounters()
    if counters then return unpack(counters,1,4) end
    if redis.acl_check_cmd('HMGET',S,'seq') then
        return unpack(call('HMGET',S,'seq','ready','timers','history'))
    end
    return call('HGET',S,'seq'),call('HGET',S,'ready'),call('HGET',S,'timers'),call('HGET',S,'history')
end

end
-- One subscriber fits in the deduplication field. Return that field and its ready entry.
-- A request without backslashes has no names to escape.
local compactTail=(p.grace or 0)>0 and '",false,false,false,'..p.grace..']' or '"]'
local escapes=string.find(ARGV[2],'\\',1,true)
local function compact(gid,x,ex,order,cost,key)
    local kind=escapes and string.sub(encode(x[3]),2,-2) or x[3]
    return x[2]..'!["'..gid..'","'..kind..'",'..(x[4] or 'false')..','..(ex or 'false')
        ..(x[7] and ',true,"' or ',false,"')..order..compactTail,
        fair and fair.entry(gid,x[3],x[4],order,x[1],cost,key) or prefix(gid,x[4])..order..':'..x[1]
end
eventState.fair,eventState.compact,eventState.share=fair,compact,share
if singlePublish and not p.validateOnly then
    local ok=redis.acl_check_cmd
    if not (ok('HSET',S,'x','x') and ok('HSET',B,'x','x') and ok('HINCRBY',S,'seq',1)
        and ok('ZADD',R,0,'x') and (not p.ttl or ok('ZADD',T,0,'x'))
        and ok('PERSIST',S) and ok('PERSIST',H)) then
        return redis.error_reply('NOPERM publication permissions required')
    end
end
if singlePublish and not p.validateOnly and not A and not p.packed then
    local x=p.items[1]
    local id=x[1]
    publishedRoute,remembered=routing(p.lane,eventState.route)
    local dest=recipients(publishedRoute,x[3],p.lane)
    local sigKey=skey(id)
    if #dest>0 and #dest<=64 and call('HEXISTS',S,sigKey)==0 then
        if includesGroups and ((p.requiredGroups and not includesGroups(dest,p.requiredGroups,p.lane))
            or (x[9] and not includesGroups(dest,x[9],p.lane))) then
            return err('required consumer group missing or not subscribed')
        end
        local gid=dest[1]
        local invalid=eventKeysError(false,p.ttl)
        if invalid then return invalid end
        if not canPublish(p.lane) then return err('lane closed to publishing') end
        local serial=redis.pcall('HINCRBY',S,'seq',1)
        if type(serial)=='table' then return serial end
        rememberRoute(p.lane,remembered or publishedRoute.update)
        wake(B,S,H,nil,publicationBodies)
        local due=x[4] or now
        local ex=p.ttl and due+p.ttl or false
        call('HSET',B,id,body(1))
        if #dest>1 then
            share(id,x[2],{kind=x[3],at=x[4],ex=ex,refs=#dest,body=id,pos=false,grace=p.grace,enc=x[7]},dest,due,ts(serial)..'0001')
        else
            local record,entry=compact(gid,x,ex,stampMs(due)..':'..ts(serial)..'0001')
            call('HSET',S,sigKey,record)
            call('ZADD',R,0,entry)
            if ex then call('ZADD',T,ex,row(gid,id)) end
        end
        if fair then fair.join() end
        return {1}
    end
end
if op=='e:publish' and not eventState.bulk then

function eventState.bulk(command,key,args)
    for i=1,#args,2048 do call(command,key,unpack(args,i,math.min(#args,i+2047))) end
end

end

-- Wide packets keep one JSON object. Literal newlines isolate the member map
-- and each lease. Encoded names and worker strings cannot contain those bytes.
local wide='{\n"lane":"'
local groupStart=',\n"groups":'
local packetOps

local function countExtra(key,delta)
    if delta~=0 then call('HINCRBY',S,key,delta) end
end
local storeLease,packedLease=false,false
if op=='e:claim' or op=='e:joint' or op=='e:pages' or op=='e:dispatch' then
    function storeLease(gid,entry,key,n,expiry,root,due,record,batch)
        if batch then
            local i=#batch.timers
            batch.ready[#batch.ready+1]=entry
            batch.timers[i+1]=due; batch.timers[i+2]=row(gid,key)
            local fields=batch.fields
            i=#fields
            fields[i+1]='r:'..root; fields[i+2]=key
            fields[i+3]='P:'..key; fields[i+4]=record
            batch.r=batch.r+1-n
            if not expiry then batch.t=batch.t+n-1 end
        else
            call('ZREM',R,entry)
            call('ZADD',T,due,row(gid,key))
            call('HSET',S,'r:'..root,key,'P:'..key,record)
            countExtra('ready',1-n)
            if not expiry then countExtra('timers',n-1) end
        end
    end
    -- A whole due frame can reuse its immutable reply. Other records follow lease().
    local workerField
    function packedLease(v,entry,key,ids,policies,index,remaining,limit,batch,receipt,order)
        local sub,byte,locate,match=string.sub,string.byte,string.find,string.match
        local solo=receipt or op=='e:pages' or (p.coalesced and #ids==1)
        local gid=receipt and ids or ids[1]
        local marker,n=byte(v,1,2)
        if (marker~=126 and marker~=33) or not n or n<1 or n>64 or n>limit then return end
        if p.coalesced and not p.tail and n~=p.perRoute then return end
        local endIds=2+n*16
        local start=endIds+1+(marker==33 and n*3 or 0)
        local head=wide..p.lane..'","refs":'
        if sub(v,start,start+#head-1)~=head then return end
        local front=locate(v,',',start+#head,true)
        if not front or byte(v,front+1)~=9 then return end
        local clock,line=nil,front+2
        if byte(v,line+1)==99 then
            if solo then return end
            clock,line=match(v,'^"clock":"(%d+)",()',line)
            if not clock then return end
        end
        local count,bytes,off=match(v,'^"n":(%d+),"bytes":(%d+),()',line)
        if not off or tonumber(count)~=n then return end
        local size=tonumber(bytes)
        local first=locate(v,',\t',front+2,true)
        local last=first and locate(v,',\t',first+2,true)
        local split=last and locate(v,groupStart,last+2,true)
        if not split then return end
        order=order or sub(entry,#gid+4,-39)
        local stamp='"body":"'..key..'","order":"'..order..'"'
        if sub(v,off,off+#stamp-1)~=stamp then return end
        if marker==33 then
            local latest=tonumber((match(v,'^,"latest":(%d+),',off+#stamp)))
            if not latest or latest>now then return end
        end
        local meta=sub(v,last+2,split-1)
        local expiry=tonumber((match(meta..',','"ex":(%d+),')))
        if (expiry and expiry<=now) or (not expiry and not locate(meta,'"ex":false',1,true)) then return end
        if (locate(meta,'"at":false',1,true)~=nil)==p.scheduled then return end
        local _,endpoint
        if solo then
            _,endpoint=locate(v,'"'..gid..'":"r"',split+#groupStart,true)
            if not endpoint then return end
        else
            if tonumber(sub(v,start+#head,front-1))~=#ids then return end
            -- Reuse only an exact all-ready map for this lane and subscriber order.
            local ready=sub(v,split+#groupStart,-2)
            if ids.ready~=ready then
                local groups=decode(ready)
                local width=0
                for _ in pairs(groups) do width=width+1 end
                if width~=#ids then return end
                for _,id in ipairs(ids) do if groups[id]~='r' then return end end
                ids.ready=ready
            end
        end
        if p.coalesced then size=size*#ids end
        if (index>1 or p.coalesced) and size>remaining then return false end
        local data=call('HGET',B,key)
        if not data then return end
        local vector=sub(v,3,endIds)
        local schedule=marker==33 and sub(v,endIds+1,start-1)
        if not solo then
            local common=packetOps.sharedLease(ids,policies)
            local f={body=key,groups=not common and {},ex=expiry,clock=common and clock}
            local roots,deadline=packetOps.grant(f,ids,policies,batch,entry,0,n)
            local j=#batch.fields
            batch.fields[j+1]='P:'..key
            if common then
                batch.fields[j+2]=sub(v,1,split-1)..common..roots..'"}}'
            else
                local prefix
                if clock then
                    -- A full claim with different deadlines replaces all timer rows at once.
                    if expiry then batch.t=batch.t+1-#ids end
                    prefix=sub(v,1,front+1)..sub(v,line,split+#groupStart-1)
                else prefix=sub(v,1,split+#groupStart-1) end
                batch.fields[j+2]=prefix..encode(f.groups)..'}'
            end
            if p.coalesced then
                local deadlines={}
                for i,g in ipairs(policies) do deadlines[i]=now+g.ackTimeoutMs end
                return {'{'..meta..'}',data,vector,schedule,roots,deadlines},n,size
            end
            local reply='{'..meta..',"roots":"'..roots..'","first":1,"count":'..n..',"due":'..deadline..'}'
            return {reply,data,vector,schedule},n,size
        end
        if not workerField or p.workers then
            local worker=p.workers and p.workers[p.offset+1] or p.worker
            workerField=worker and ',"worker":'..encode(worker) or ''
        end
        local root=receipt or packetOps.jointRoot()
        local due=now+(receipt and policies or policies[1]).ackTimeoutMs
        local lease='"root":"'..root..'","due":'..due
        local record=sub(v,1,endpoint-3)..'{'..lease..workerField..'}\n'..sub(v,endpoint+1)
        storeLease(gid,entry,key,n,expiry,root,due,record,batch)
        return {'{'..meta..','..lease..'}',data,false,vector,schedule},n,size
    end
end

-- A request for one complete frame can return before constructing the retry,
-- sparse delivery and publication helpers. A short/partial frame still uses
-- the ordinary page loop, with the same first candidate and timer snapshot.
local firstPacket,firstPolicy,firstLimit
if op=='e:claim' and rawIds and p.decode and p.limit>1 and p.limit<=64 and not p.fair and not eventState.tried
    and not p.previous and not p.ids then
    local ok=redis.acl_check_cmd
    if ok('HGET',G,'x') and ok('HMGET',G,'x') and ok('HGET',C,'x') and ok('ZRANGEBYLEX',R,'-','+')
        and ok('ZRANGEBYSCORE',T,'-inf',now) and ok('ZRANGEBYSCORE',H,'-inf',now)
        and not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
        and not call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1)[1] then
        firstGroup=firstGroup or call('HGET',C,'n:'..p.lane..':'..p.name)
        firstPolicy=eventState.raw or firstGroup and call('HGET',C,'g:'..firstGroup)
        if not firstPolicy then return err('unknown consumer group') end
        local pre='['..prefix(firstGroup,p.scheduled)
        firstDue=call('ZRANGEBYLEX',R,pre,pre..stampMs(now)..'~','LIMIT',0,1)
        local entry=firstDue[1]
        if not entry then return {} end
        local key,g,policy=string.byte(entry,-37)==64 and string.sub(entry,-37)
        firstPacket=key and call('HGET',S,'P:'..key) or nil
        if firstPacket and string.byte(firstPacket,2)==p.limit then
            local open
            g=eventState.policy or decode(firstPolicy)
            open,policy=activePolicy(g,firstPolicy)
            if not open then return {} end
            firstLimit=allowance(p.lane,available(g,p.limit))
            if firstLimit==0 then return needsCredit and shortage() or {} end
        end
        -- Permissions matter once there is something to lease.
        if not (canSettle(ok,true) and ok('HGET',B,'x') and ok('HSET',G,'x','x') and ok('HSET',C,'x','x')) then
            firstDue,firstPacket,firstPolicy,firstLimit=nil,nil,nil,nil
        elseif firstLimit==p.limit then
            local root=string.sub(p.seed,1,14)..'8'..string.sub(p.seed,16,34)
            local reply=packedLease(firstPacket,entry,key,firstGroup,g,1,pageBytes,firstLimit,nil,root)
            if reply then
                chargeClaim(firstGroup,g,policy,firstLimit)
                return {reply}
            end
        end
    end
end
-- Reuse the hexadecimal byte strings within a page of UUIDs.
local hex
local function textId(raw)
    if p.limit==1 then
        local a,b,c,d,e,f=struct.unpack('>I4I2I2I2I4I2',raw)
        return string.format('%08x-%04x-%04x-%04x-%08x%04x',a,b,c,d,e,f)
    end
    hex=hex or {[0]='00','01','02','03','04','05','06','07','08','09','0a','0b','0c','0d','0e','0f','10','11','12','13','14','15','16','17','18','19','1a','1b','1c','1d','1e','1f','20','21','22','23','24','25','26','27','28','29','2a','2b','2c','2d','2e','2f','30','31','32','33','34','35','36','37','38','39','3a','3b','3c','3d','3e','3f','40','41','42','43','44','45','46','47','48','49','4a','4b','4c','4d','4e','4f','50','51','52','53','54','55','56','57','58','59','5a','5b','5c','5d','5e','5f','60','61','62','63','64','65','66','67','68','69','6a','6b','6c','6d','6e','6f','70','71','72','73','74','75','76','77','78','79','7a','7b','7c','7d','7e','7f','80','81','82','83','84','85','86','87','88','89','8a','8b','8c','8d','8e','8f','90','91','92','93','94','95','96','97','98','99','9a','9b','9c','9d','9e','9f','a0','a1','a2','a3','a4','a5','a6','a7','a8','a9','aa','ab','ac','ad','ae','af','b0','b1','b2','b3','b4','b5','b6','b7','b8','b9','ba','bb','bc','bd','be','bf','c0','c1','c2','c3','c4','c5','c6','c7','c8','c9','ca','cb','cc','cd','ce','cf','d0','d1','d2','d3','d4','d5','d6','d7','d8','d9','da','db','dc','dd','de','df','e0','e1','e2','e3','e4','e5','e6','e7','e8','e9','ea','eb','ec','ed','ee','ef','f0','f1','f2','f3','f4','f5','f6','f7','f8','f9','fa','fb','fc','fd','fe','ff'}
    local a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,p=string.byte(raw,1,16)
    return hex[a]..hex[b]..hex[c]..hex[d]..'-'..hex[e]..hex[f]..'-'..hex[g]..hex[h]..
        '-'..hex[i]..hex[j]..'-'..hex[k]..hex[l]..hex[m]..hex[n]..hex[o]..hex[p]
end
local function frameIds(first,last)
    if rawIds then return string.sub(ARGV[3],16*first-15,16*last) end
    return table.concat(p.ids,'',first,last)
end
-- Only duplicate publication needs random lookup by original input position.
local function unpackTimes(f)
    local raw=f.schedule
    if not raw then return f.times end
    local times={}
    for i=1,f.n do
        local a,b,c=string.byte(raw,3*i-2,3*i)
        local j=1+bit.band(c,63)
        times[j]=f.at+1024*a+4*b+bit.rshift(c,6)
    end
    return times
end
-- A literal tab marks the completion mask at the start of each partial lease.
local function masks(part)
    return '\t{"lo":'..(part.lo or 0)..',"hi":'..(part.hi or 0)..','
end
local function encodePart(part)
    local prefix=masks(part)
    local lo,hi=part.lo,part.hi
    part.lo=nil; part.hi=nil
    local rest=encode(part)
    part.lo=lo; part.hi=hi
    return prefix..string.sub(rest,2)
end
local function selectedGroup(v,start,n,gid,lane,limit,ack)
    if string.byte(v,start+1)~=10 then return end
    local prefix=wide..lane..'","refs":'
    local refsAt=start+#prefix
    if string.sub(v,start,refsAt-1)~=prefix then return end
    local refsEnd=string.find(v,',',refsAt,true)
    if not refsEnd then return end
    local refs=tonumber(string.sub(v,refsAt,refsEnd-1))
    -- The last full ACK needs every subscriber.
    if not refs or refs%1~=0 or refs<1 or (not limit and refs==1) then return end
    local split=string.find(v,groupStart,refsEnd,true)
    if not split or not string.match(gid,'^%d+$') then return end
    local first=split+#groupStart+1
    local sparse=string.byte(v,first)==10
    -- A dense lease needs the full range. A single position can force a split.
    if not sparse and limit==false and not ack then return end
    if not sparse and limit and n>limit then return end
    -- A retry map can also have numeric keys. Only the outer members start a line.
    local _,keyEnd=string.find(v,(sparse and '\n"' or '"')..gid..'":',first,true)
    if not keyEnd then return end
    local f,after,value
    if sparse then
        after=string.find(v,'\n',keyEnd+1,true)
        if not after then return end
        value=decode(string.sub(v,keyEnd+1,after-1))
        if not limit then
            -- An untouched peer or one with the same mask needs every new ACK position.
            if value.special then return end
            local mask=masks(value)
            local peer=string.find(v,mask,first,true)
            if peer==keyEnd+1 then peer=string.find(v,mask,after,true) end
            if not peer and ((value.lo==0 and value.hi==0) or not string.find(v,'\t{"lo":0,"hi":0,',first,true)) then return end
        end
        after=after+1
        f=decode('{'..string.sub(v,refsEnd+1,split-1)..'}')
        if not f.sparse or f.n~=n or f.grace~=0 or f.separate or f.expired then return end
        -- Expiry may release IDs held by siblings. The earliest deadline is conservative.
        if limit and f.ex and f.ex<=now then return end
    elseif limit then
        if string.sub(v,keyEnd+1,keyEnd+3)~='"r"' then return end
        f=decode('{'..string.sub(v,refsEnd+1,split-1)..'}')
        if f.clock or f.n~=n or f.sparse or f.separate or not f.bytes or f.bytes>pageBytes or
            ((f.times or string.byte(v)==33) and not f.latest) or
            (f.latest and f.latest>now) or (f.ex and f.ex<=now) then return end
        after=keyEnd+4; value='r'
    else
        -- A non-final page ACK changes only the reference count and one lease.
        if not ack or n~=tonumber(string.sub(ack,36)) then return end
        local root=string.sub(ack,1,34)
        local expected='{"root":"'..root..'","due":'
        if string.sub(v,keyEnd+1,keyEnd+#expected)~=expected then return end
        local deadline=string.match(v,'^(%d+)[,}]',keyEnd+#expected+1)
        if not deadline or tonumber(deadline)<=now then return end
        after=string.find(v,'\n',keyEnd+#expected+1,true)
        if not after then return end
        local updated=string.sub(v,1,refsAt-1)..(refs-1)..string.sub(v,refsEnd,keyEnd)
            ..'"+'..root..'"'..string.sub(v,after)
        return {lane=lane,n=n,settled=updated}
    end
    f.lane=lane; f.refs=refs; f.groups={[gid]=value}
    f.patch={v,keyEnd,after,gid}
    return f
end
local function packetBytes(f,initial)
    if f.patch then
        local v,keyEnd,after,gid=unpack(f.patch)
        local value=f.groups[gid]
        return string.sub(v,1,keyEnd)..(f.sparse and encodePart(value) or encode(value))..'\n'..string.sub(v,after)
    end
    local raw=f.schedule
    if not f.bin and not raw then return encode(f) end
    local ids=f.ids
    if f.bin then f.ids=nil end
    f.schedule=nil
    local header=raw and (f.bin and '!' or '|') or '~'
    local meta
    if f.sparse and f.bin and f.refs>=8 and f.grace==0 and not f.expired and not f.separate then
        -- Keep the ordinary JSON layout. Line boundaries allow a single lease to be replaced.
        local entries={}
        for gid,part in pairs(f.groups) do
            entries[#entries+1]='\n"'..gid..'":'..encodePart(part)..'\n'
        end
        initial='{'..table.concat(entries,',')..'}'
    end
    if initial then
        local lane,refs,groups=f.lane,f.refs,f.groups
        f.lane=nil; f.refs=nil; f.groups=nil
        if not f.sparse and f.bin and not f.separate and not f.times and not f.map then
            -- Tabs delimit the claim fields. Only the server generates the order and sequence.
            local line='"n":'..f.n..',"bytes":'..f.bytes..',"body":'..encode(f.body)..',"order":"'..f.order..'"'
            if f.clock then line='"clock":"'..f.clock..'",'..line end
            if f.latest then line=line..',"latest":'..f.latest end
            local ref='"ref":"'..f.ref..'",'
            local ttl=f.ttl and ',"ttl":'..f.ttl or ''
            meta=wide..lane..'","refs":'..refs..',\t'..line..',\t'..ref..'"grace":'..f.grace..
                ',"due":'..f.due..',"seq":"'..f.seq..'","enc":true,\t"ex":'..tostring(f.ex)..
                ',"at":'..tostring(f.at or false)..',"kind":'..encode(f.kind)..(f.fair and ',"fair":'..encode(f.fair) or '')..ttl..',"bin":true'..groupStart..initial..'}'
        else meta=wide..lane..'","refs":'..refs..','..string.sub(encode(f),2,-2)..groupStart..initial..'}' end
        f.lane=lane; f.refs=refs; f.groups=groups
    else meta=encode(f) end
    local data=header..string.char(f.n)..(f.bin and ids or '')..(raw or '')..meta
    f.ids=ids; f.schedule=raw
    return data
end
-- Sparse settlements share a parent during one script. Reads see earlier edits immediately.
local edits,editCount
local function flushSparse()
    if editCount>0 then
        local fields={}
        for key,f in pairs(edits) do
            fields[#fields+1]=key
            fields[#fields+1]=packetBytes(f)
        end
        call('HSET',S,unpack(fields))
    end
    edits=nil; editCount=0
end
-- Ordinary one-at-a-time leases share a worker and are ordered by deadline.
-- A retry, sweep or wider read expands them into the standard receipt ranges.
local function expandSingles(f)
    local _,v=next(f.groups)
    local parts=v.parts
    for j=1,#f.singles,48 do
        parts[#parts+1]={first=string.byte(f.singles,j)-47,n=1,root=string.sub(f.singles,j+1,j+34),
            due=tonumber(string.sub(f.singles,j+35,j+47)),worker=f.owner}
    end
    f.singles=nil; f.owner=nil
    return f
end
local function readSingles(f,gid,limit)
    if f.singles and (op~='e:claim' or p.limit~=1 or not p.decode or not gid or not f.groups[gid]
        or (limit~=1 and limit~=false) or f.owner~=p.worker or (f.ex and f.ex<=now)
        or tonumber(string.sub(f.singles,36,48))<=now) then return expandSingles(f) end
    return f
end
local savedTurn,savedBytes
local function get(k,raw,joint,gid,lane,limit,ack)
    if edits and edits[k] then return edits[k] end
    if raw and raw==savedBytes and limit==1 and gid and savedTurn.groups[gid] then return savedTurn end
    local v=raw or call('HGET',S,k)
    if not v then return end
    local header=string.byte(v)
    if header==35 then
        local a=decode(string.sub(v,39))
        return {refs=string.byte(v,2),kind=a[1],at=a[2],ex=a[3],enc=a[4],body=string.sub(v,3,38),pos=false,grace=0}
    end
    if header==64 then return end -- Compact DLQ pointers are resolved by deadDelivery.
    -- A shared delivery field already contains its subscriber and event IDs.
    if header==114 or header==105 then
        local id,gid=string.sub(k,-36),string.sub(k,3,#k-37)
        if header==114 then
            return {id=id,gid=gid,state='r',attempt=0,key=gid..'|'..string.sub(v,2)..':'..id}
        end
        return {id=id,gid=gid,state='i',attempt=1,receipt=string.sub(v,2,37),
            due=tonumber(string.sub(v,38,53)),worker=#v>53 and string.sub(v,54) or nil}
    end
    if header==126 or header==33 or header==124 then
        local n=string.byte(v,2)
        local last=header==124 and 2 or 2+16*n
        local tail=header==126 and last or last+3*n
        local f=gid and last>2 and selectedGroup(v,tail+1,n,gid,lane,limit,ack)
        if not f then f=decode(string.sub(v,tail+1)) end
        if f.settled then return f end
        -- Only individual operations need to expand a shared lease.
        local lease=f.lease
        if lease and not joint then
            if f.clock then f.clockDue=lease.due end
            local i=0
            f.groups={}
            for gid in string.gmatch(lease.order,'%d+') do
                local root=string.sub(lease.roots,34*i+1,34*i+34)
                i=i+1
                f.groups[gid]={root=root,joint=i,due=lease.due,worker=lease.worker}
            end
            f.lease=nil
        end
        if last>2 then f.ids=string.sub(v,3,last) end
        -- A whole joint ACK retires the schedule with the packet.
        if header~=126 and (not joint or f.sparse) then
            f.schedule=string.sub(v,last+1,tail)
        end
        if f.singles then return readSingles(f,gid,limit) end
        return f
    end
    local f=decode(v)
    if f.singles then return readSingles(f,gid,limit) end
    return f
end
-- Recover only immutable bytes after a lost sibling reply. Never repeat a claim.
if op=='e:frame' then
    if p.due<=now or call('HGET',S,'r:'..p.root)~=p.body then return false end
    local f=get('P:'..p.body)
    if not f or not f.seq or f.separate or not f.bytes or f.bytes>65536
        or p.frame~=prefix(f.lane,f.at)..'r'..(p.shardIndex or 0)..f.body..f.seq then return false end
    return {call('HGET',B,p.body),f.ids,f.schedule or false}
end
local function save(k,v)
    local data=(v.bin or v.schedule) and packetBytes(v) or encode(v)
    call('HSET',S,k,data)
    if v.sparse and not v.patch and op=='e:claim' and p.limit==1 then savedTurn,savedBytes=v,data end
end
local function field(k,d)
    if d.kind then return 'e:'..d.id end
    return 'd:'..k
end
local function ready(k,d,e,due,seq,sig)
    -- Retry and redrive can add an earlier head without advancing the publish sequence.
    local again=seq=='retry' or seq=='redrive'
    if not requeued and again then
        call('HDEL',S,'#idle')
        requeued=true
    end
    local order=stampMs(due)..':'..seq
    d.key=prefix(d.gid,e.at)..order..':'..d.id
    d.state='r'
    if sig then call('HSET',S,skey(d.id),sig,field(k,d),encode(d))
    else save(field(k,d),d) end
    -- Only a fair claim returns the cost, even if a publication found the lease overdue.
    call('ZADD',R,0,fair and not again and fair.entry(d.gid,e.kind,e.at,order,d.id)
        or string.find(e.kind,'#%d+#.') and d.gid..'|3|'..order..':'..d.id or d.key)
    signal(e.lane,e.at,due)
    if e.ex then call('ZADD',T,e.ex,k) end
end
-- A retired packet keeps its 32-byte digest in binary until a duplicate needs it.
local function forget(id,record)
    if record then
        local start=string.byte(record)==126 and 34 or 44
        for i=start,#record,36 do call('HDEL',S,'t:'..string.sub(record,i,i+35)) end
    end
    call('HDEL',S,skey(id))
    call('ZREM',H,id)
end
-- A single delivery fits in the deduplication field until retry or retirement.
local function single(id,record)
    -- [group, type, scheduled time, expiry, codec flag, order, receipt, deadline, worker, grace]
    local a=decode(string.sub(record,45))
    local d={id=id,gid=a[1],kind=a[2],at=a[3],ex=a[4],enc=a[5],refs=1,grace=a[10] or 0,
        body=id,pos=false,signature=string.sub(record,1,43)}
    if a[6] then
        d.state='r'; d.attempt=0
        d.key=prefix(d.gid,d.at)..a[6]..':'..id
    else
        d.state='i'; d.attempt=1; d.receipt=a[7]; d.due=a[8]; d.worker=a[9] or nil
    end
    return d
end
local function unpackSingle(d)
    if d.signature then
        call('HSET',S,skey(d.id),d.signature)
        d.signature=nil
    end
end
local packets
local function delivery(k,id,sig,raw,record)
    -- A persisted event already expanded its compact signature.
    if not raw then
        sig=sig or call('HGET',S,skey(id))
        if not sig then return nil end
        if string.byte(sig,44)==33 then
            local d=single(id,sig)
            if row(d.gid,id)==k then return d,d end
            return nil
        end
    end
    local e=raw~=false and get('e:'..id,raw)
    if e and e.gid then
        if row(e.gid,id)==k then return e,e end
        return nil
    end
    if record~=false then return get('d:'..k,record),e end
end
local function finish(k,d,e,key,record)
    if e.parent then return packets().finishSparse(k,d,e) end
    if d~=e then call('HDEL',S,'d:'..k) end
    call('ZREM',T,k)
    e.refs=e.refs-1
    if e.refs>0 then save('e:'..d.id,e); return end
    if not e.pos or call('HINCRBY',S,'f:'..e.body,-1)==0 then
        call('HDEL',B,e.body)
        freed=true
        if e.pos then call('HDEL',S,'f:'..e.body) end
    end
    if e.grace==0 then
        local sig=key or skey(d.id)
        if d==e then call('HDEL',S,sig,'e:'..d.id)
        else ackRecords.drop(d.id,sig,record or call('HGET',S,sig)) end
    else
        if d.signature then unpackSingle(d) else call('HDEL',S,'e:'..d.id) end
        call('ZADD',H,now+e.grace,d.id)
    end
end

local function complete(k,d,e,receipt,key,sig)
    if e.parent then return packets().finishSparse(k,d,e,receipt) end
    key=key or skey(d.id)
    if d.signature then return ackRecords.single(k,d.id,key,d.signature,receipt,e.grace) end
    if d==e and e.grace==0 and not e.pos then
        call('HDEL',S,'t:'..receipt,key,'e:'..d.id)
        call('ZREM',T,k)
        call('HDEL',B,d.id)
        freed=true
        return
    end
    if e.grace>0 or e.refs>1 then
        local history=(sig or call('HGET',S,key))..receipt
        if e.refs>1 then
            e.refs=e.refs-1
            ackRecords.shared(k,d.id,encode(e),key,history,receipt)
            return
        end
        call('HSET',S,key,history,'t:'..receipt,'+'..k)
    else call('HDEL',S,'t:'..receipt) end
    finish(k,d,e,key,sig)
end

-- The common ACK needs no policy decode or retry permissions. Expired leases
-- and partial packets still go through the full settlement path below.
if op=='e:ack' and #p.ids==1 and not eventState.done and string.byte(p.ids[1],15)==52 then
    local token=p.ids[1]
    local k=call('HGET',S,'t:'..token)
    local gid=call('HGET',C,'n:'..p.lane..':'..p.name)
    if not gid then return err('unknown consumer group') end
    if not k then return 0 end
    local id=string.sub(k,-36)
    if string.byte(k)==43 then
        if p.turn or string.sub(k,2,#k-37)~=gid then return 0 end
        local untilMs=call('ZSCORE',H,id)
        return (not untilMs or tonumber(untilMs)>now) and 1 or 0
    end
    if string.sub(k,1,#k-37)~=gid then return 0 end
    local key=skey(id)
    local sig=call('HGET',S,key)
    local d,e=delivery(k,id,sig)
    if d and e and d.gid==gid and d.state=='i' and d.receipt==token and d.due>now
        and not e.parent and not e.pos and e.body==id then
        local ok=redis.acl_check_cmd
        if not eventState.canRelease(ok) or ((e.refs>1 or e.grace>0) and not ok('HSET',S,'x','x'))
            or (e.refs==1 and e.grace>0 and not ok('ZADD',H,0,'x')) then
            return redis.error_reply('NOPERM delivery permissions required')
        end
        complete(k,d,e,token,key,sig)
        return 1
    end
end
local function bury(k,d,e,reason,at)
    unpackSingle(d)
    d.state='x'; d.reason=reason; d.failed=at
    if e.enc and not d.bytes then
        d.bytes=e.bytes
        -- An ACK-only worker can expire a lease. A DLQ reader can measure the body later.
        if not d.bytes and redis.acl_check_cmd('HGET',B,e.body) then d.bytes=bodySize(call('HGET',B,e.body),true) end
    end
    d.key=d.gid..'|'..ts(at)..':'..d.id
    call('ZADD',D,0,d.key)
    save(field(k,d),d)
end
local function release(k,d)
    call('HDEL',S,'t:'..d.receipt)
    call('ZREM',T,k)
    d.receipt=nil; d.due=nil
end
local function fail(k,d,e,g,reason,at)
    -- Frame exceptions have no individual receipt or timer yet.
    if d.receipt then
        unpackSingle(d)
        release(k,d)
    end
    -- A returned delivery was never attempted.
    if reason==false then
        d.attempt=d.attempt-1
        d.worker=nil
        return ready(k,d,e,at,'retry')
    end
    local retry=at+math.min(g.retryMaxMs,g.retryDelayMs*2^math.min(40,d.attempt-1))
    if d.attempt<=g.maxRetries and (not e.ex or math.max(retry,now)<e.ex) then
        ready(k,d,e,retry,'retry')
    else bury(k,d,e,reason,at) end
end
local function expire(k,d,e,g)
    if d.state=='i' and d.due<=now then
        fail(k,d,e,g,'ack_timeout',d.due)
        return true
    elseif d.state=='r' and e.ex and e.ex<=now then
        call('ZREM',R,eventState.readyKeys(d,e)); call('ZREM',T,k)
        if g.required or d.attempt>0 then bury(k,d,e,'expired',e.ex)
        else finish(k,d,e) end
        return true
    end
    return false
end

-- Keep full-frame reads and ACKs independent of retry, sweep and joint helpers.
local digests

-- Expanded event records use unpadded base64url signatures.
local function digestText(raw)
    local digits='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_'
    local out={}
    local function at(n) return string.sub(digits,n+1,n+1) end
    for i=1,30,3 do
        local a,b,c=string.byte(raw,i,i+2)
        out[#out+1]=at(bit.rshift(a,2))..at(bit.band(a,3)*16+bit.rshift(b,4))
            ..at(bit.band(b,15)*4+bit.rshift(c,6))..at(bit.band(c,63))
    end
    local a,b=string.byte(raw,31,32)
    out[11]=at(bit.rshift(a,2))..at(bit.band(a,3)*16+bit.rshift(b,4))..at(bit.band(b,15)*4)
    return table.concat(out)
end


-- Raw UUID fields are exactly 16 bytes. Keep metadata outside that length.
local parentPrefix=rawIds and 'packet-reference:' or 'p:'
local function flushArgs(command,key,fields)
    for i=1,#fields,512 do call(command,key,unpack(fields,i,math.min(#fields,i+511))) end
end
local function erasePackets(fields)
    -- Split UUIDs in native code. The last unpack result is an offset, never a field.
    if fields.vectors then
        local data=#fields.vectors==1 and fields.vectors[1] or table.concat(fields.vectors)
        for start=1,#data,8192 do
            local count=math.min(512,(#data-start+1)/16)
            local keys={struct.unpack(string.rep('c16',count),data,start)}
            -- Keep full UUID chunks contiguous. Append metadata to the final one.
            if start+8192>#data then
                while #fields>0 and count<1024 do
                    count=count+1
                    keys[count]=fields[#fields]
                    fields[#fields]=nil
                end
            end
            call('HDEL',S,unpack(keys,1,count))
        end
    end
    flushArgs('HDEL',S,fields)
end
-- Only metadata may be read ahead. Fetch bodies after validating the page budget.
local function headers(rows,ready,first,seen)
    local sub,byte=string.sub,string.byte
    first=first or 1
    local joint=not ready and not seen
    local last=math.min(first+(seen and 32 or 96)-1,#rows)
    if (last<=first and not seen) or not redis.acl_check_cmd('HMGET',S,'x') then return end
    local fields={}
    if joint then seen={} end
    for i=first,last do
        local key=ready and sub(rows[i],-37) or rows[i]
        if key and byte(key)==64 and not (seen and seen[key]) then
            fields[#fields+1]='P:'..key
            if seen then seen[key]=#fields end
        elseif not joint then return end
    end
    if #fields==0 then return end
    return call('HMGET',S,unpack(fields)),seen
end
local function leases()
    return {ready={},timers={},fields={},roots={},subscriptions={},r=0,t=0}
end
local function flushLeases(batch)
    if #batch.ready>0 then flushArgs('ZREM',R,batch.ready) end
    if batch.next then flushArgs('ZADD',R,batch.next) end
    if #batch.fields>0 then
        flushArgs('ZADD',T,batch.timers)
        flushArgs('HSET',S,batch.fields)
        countExtra('ready',batch.r)
        countExtra('timers',batch.t)
    end
end
local function receiptKeys()
    local roots={}
    for i,token in ipairs(p.ids) do
        if string.byte(token,15)~=56 or string.byte(token,35)~=35 then return end
        roots[i]='r:'..string.sub(token,1,34)
    end
    if not redis.acl_check_cmd('HMGET',S,'x') then return end
    local keys=call('HMGET',S,unpack(roots))
    return roots,keys
end
local releasePage,settlePacket,settleBlocks
if p.ids or p.previous then

-- Complete sole-owner leases directly from canonical packed headers. Every token
-- must match before touching a body, timer or UUID. Other shapes use settleMany.
function releasePage(gid,keys,roots,records)
    local sub,find,byte,match=string.sub,string.find,string.byte,string.match
    local prefix='{\n"lane":"'..p.lane..'","refs":1,\t"n":'
    local lease=',\n"groups":{"'..gid..'":{"root":"'
    local timers,total={},0
    local vectors,fields,history,states
    for i,key in ipairs(keys) do
        local v,token=records[i],p.ids[i]
        if not v then return end
        local tag,n=byte(v,1,2)
        if (tag~=126 and tag~=33) or not n or n<1 or n>64 or n~=tonumber(sub(token,36)) then return end
        local start=3+(tag==33 and 19 or 16)*n
        if sub(v,start,start+#prefix-1)~=prefix then return end
        local count,bytes,off=match(v,'^(%d+),"bytes":(%d+),"body":"()',start+#prefix)
        if tonumber(count)~=n or sub(v,off,off+36)~=key then return end
        local pos=find(v,',\t"ref":',off+37,true)
        if not pos then return end
        local ref,grace=match(v,'^,\t"ref":"([@#]%d+)","grace":(%d+),',pos)
        if not ref then return end
        local keep=grace~='0'
        if (keep and byte(ref)~=35) or (i>1 and keep~=(history~=nil)) then return end
        local root=sub(token,1,34)
        local _,last=find(v,lease..root..'","due":',pos,true)
        local due=last and match(v,'^(%d+)[,}]',last+1)
        if not due or tonumber(due)<=now or find(v,'\n',last+1,true)~=#v-2 or sub(v,-2)~='}}' then return end
        timers[i]=row(gid,key)
        if keep then
            -- Match retain() without decoding the live schedule or subscriber map.
            -- Keep both indexes for duplicate publication and repeated ACKs.
            grace=tonumber(grace)
            local untilMs=now+grace
            local state='~'..sub(v,2,2+16*n)..encode({n=n,bin=true,enc=true,bytes=tonumber(bytes),
                lane=p.lane,refs=0,body=key,ref=ref,grace=grace,untilMs=untilMs,groups={[gid]='+'..root}})
            if #keys==1 then
                -- This was the only lease. No more tokens remain to validate.
                call('ZREM',T,timers[i])
                countExtra('timers',1-n)
                call('HSET',S,'P:'..key,state)
                call('ZADD',H,untilMs,key)
                countExtra('history',n-1)
                call('HDEL',B,key)
                freed=true
                return n
            end
            if not history then history,states={},{} end
            local j=i*2
            history[j-1]=untilMs; history[j]=key
            states[j-1]='P:'..key; states[j]=state
        else
            if not vectors then vectors,fields={},{} end
            vectors[i]=sub(v,3,2+16*n)
            local j=i*3
            fields[j-2]='P:'..key; fields[j-1]=parentPrefix..ref; fields[j]=roots[i]
        end
        total=total+n
    end
    call('ZREM',T,unpack(timers))
    countExtra('timers',#keys-total)
    if history then
        call('HSET',S,unpack(states))
        call('ZADD',H,unpack(history))
        countExtra('history',total-#keys)
    end
    call('HDEL',B,unpack(keys))
    freed=true
    if history then return total end
    -- Reuse the body count in idle(). An empty hash alone cannot prove that
    -- damaged deliveries have drained, so check every index before dropping S.
    freed=call('HLEN',B)==0
    if not freed or call('ZCARD',H)>0 or redis.pcall('ZCARD',R)~=0
        or redis.pcall('ZCARD',T)~=0 or redis.pcall('ZCARD',D)~=0 then
        fields.vectors=vectors
        erasePackets(fields)
    elseif not A and op=='e:ack' and #keys==1 then
        call('DEL',S)
        freed=false
    end
    return total
end
function settlePacket(gid,root,n,offset,turn,offsets,receipt,key,record)
    key=key or call('HGET',S,'r:'..root)
    if not key then return false end
    local project=not edits and op~='e:fail' and gid
    local f=get('P:'..key,record,false,project,p.lane,false,receipt)
    if not f then return false end
    if f.settled then
        call('ZREM',T,row(gid,key))
        countExtra('timers',1-f.n)
        call('HSET',S,'P:'..key,f.settled)
        return f.n
    end
    -- Repeated and foreign receipts never need the retry or fanout helpers.
    -- A combined turn is accepted only for one entire unexpired lease.
    if p.whole then
        local a=f.groups[gid]
        if f.lane~=p.lane or f.sparse or offset~=0 or n~=f.n or type(a)~='table'
            or a.root~=root or a.due<=now then return 0 end
    end
    if offset>=f.n then return 0 end
    if not f.sparse then
        local v=f.groups[gid]
        if type(v)=='string' and v=='+'..root then
            if turn or op~='e:ack' or (f.untilMs and f.untilMs<=now) then return 0 end
            if not offsets then return math.min(n,f.n) end
            local valid=0
            for _,j in ipairs(offsets) do if j<f.n then valid=valid+1 end end
            return valid
        end
        if type(v)~='table' or v.root~=root then return 0 end
    end
    return packets().settleLoaded(key,f,gid,root,n,offset,turn,offsets)
end
-- Intact blocks can settle without constructing the retry and fanout helpers.
function settleBlocks(gid,one)
    if rawIds and #p.ids<=32 then
        local roots,keys,records
        if #p.ids==1 then
            -- canSettle already checked HGET. The two lookups are dependent,
            -- and a single key requires neither a duplicate map nor HMGET.
            local token=p.ids[1]
            if string.byte(token,15)~=56 or string.byte(token,35)~=35 then return end
            local root='r:'..string.sub(token,1,34)
            local key=call('HGET',S,root)
            if not key or string.byte(key)~=64 then return end
            roots,keys,records={root},{key},{call('HGET',S,'P:'..key)}
        else
            roots,keys=receiptKeys()
            if not roots then return end
            records=headers(keys,false,1,{})
            if not records then return end
        end
        local released=releasePage(gid,keys,roots,records)
        if released then return released end
        if one then
            -- Repeat ACKs, partial ranges and older headers still use the
            -- ordinary settlement rules, with the same validated snapshot.
            local token=p.ids[1]
            local n=tonumber(string.sub(token,36))
            if n and records[1] then
                return settlePacket(gid,string.sub(token,1,34),n,0,p.turn,nil,token,keys[1],records[1])
            end
            return
        end
        return packets().settleMany(gid,nil,roots,keys,records)
    end
    return packets().settleMany(gid)
end

end

-- Keep the packet factory within Lua's captured variable limit.
local frameOps={countExtra,storeLease,packedLease,prefix,row,ts,expandSingles,
    parentPrefix,flushArgs,erasePackets,headers,leases,flushLeases,receiptKeys}
local rootMint={}
packets=function(writing)
    if packetOps and not writing then return packetOps end
    local countExtra,storeLease,packedLease,prefix,row,ts,expandSingles,
        parentPrefix,flushArgs,erasePackets,headers,leases,flushLeases,receiptKeys=unpack(frameOps)

local function packetId(f,i)
    if f.bin then return textId(string.sub(f.ids,16*i-15,16*i)) end
    return string.sub(f.ids,36*i-35,36*i)
end
local function packetReady(f,gid)
    if f.fair then return eventState.frameEntry(f,gid,0) end
    return prefix(gid,f.at)..f.order..':'..f.body
end
if writing then

local function newPacket(dest,seq,frame,ix,first,keys,batch)
    local n,ttl=frame[2],frame[3]
    if ttl==nil then ttl=p.ttl end
    local id='@'..frame[1]
    local due=p.at or now
    local f={n=n,lane=p.lane,bin=rawIds,kind=p.kind,body=id,at=p.at,fair=p.member,
        separate=p.separate,enc=not p.separate or p.enc,seq=seq,refs=#dest,groups=batch.groups,grace=p.grace}
    local scheduled=not p.immediateFrames or ix>p.immediateFrames
    -- A grouped write can include an immediate-only route alongside a schedule vector.
    if scheduled and p.mins and (p.at or p.immediateFrames) then
        due=p.mins[ix]
        if p.maxes[ix]~=due then
            f.schedule=string.sub(ARGV[#ARGV],3*first-2,3*(first+n-1))
            f.ttl=ttl; f.latest=p.maxes[ix]
        end
        f.at=due
    elseif scheduled and p.times and (not p.routes or p.at or p.immediateFrames) then
        local times,map={},{}
        local ordered=true
        for i=1,n do
            times[i]=p.times[first+i-1]
            map[i]=i
            if i>1 and times[i]<times[i-1] then ordered=false end
        end
        if not ordered then
            table.sort(map,function(a,b) return times[a]<times[b] or (times[a]==times[b] and a<b) end)
            f.map=map
        end
        due=times[map[1]]
        if due~=times[map[n]] then f.times=times; f.ttl=ttl; f.latest=times[map[n]] end
        f.at=due
    end
    f.due=due
    f.ex=ttl and due+ttl or false
    if f.ex and f.ex<=now then dueWork=true end
    -- Only the ready index may wait. Keep individual due times and expiry deadlines.
    local ready=due
    if p.coalesce then
        -- A late arrival cannot jump ahead of frames that are already waiting.
        ready=math.max(due,now)
        if f.latest and f.latest>ready then
            ready=math.min(f.latest,ready+p.coalesce)
            if f.ex then ready=math.min(ready,f.ex-1) end
        end
    end
    f.order=ts(ready)..':'..seq
    -- The live frame is the source of truth until every subscriber finishes.
    local fields=batch.fields
    local base=#fields
    -- One immutable vector per frame. Each UUID stores only its short owner.
    local ref=(digests and '#' or '@')..string.gsub(seq,'^0+','')
    f.ref=ref
    fields[base+1]=parentPrefix..ref
    fields[base+2]=digests and id..string.sub(digests,32*first-31,32*(first+n-1)) or id
    base=base+2
    if rawIds then
        local last=first+n-1
        for j=first,last-3,4 do
            fields[base+1]=keys[j];   fields[base+2]=ref
            fields[base+3]=keys[j+1]; fields[base+4]=ref
            fields[base+5]=keys[j+2]; fields[base+6]=ref
            fields[base+7]=keys[j+3]; fields[base+8]=ref
            base=base+8
        end
        for j=last-n%4+1,last do
            fields[base+1]=keys[j]; fields[base+2]=ref
            base=base+2
        end
    else
        for j=1,n do
            fields[base+2*j-1]=keys[first+j-1]
            fields[base+2*j]=ref..string.format('%02d',j-1)
        end
    end
    f.ids=frameIds(first,first+n-1)
    -- Keep wide fanout bounded even if the subscriber list is very large.
    if #dest<=16 then
        local ready,timers=batch.ready,batch.timers
        if #dest>=2 and batch.initial and (A or p.coalesce) and not f.times then
            f.clock=dest[1]
            if f.ex then batch.timerExtra=batch.timerExtra+#dest-1 end
        end
        local offset=#ready
        for i,gid in ipairs(dest) do
            ready[offset+2*i-1]=0; ready[offset+2*i]=f.fair and eventState.queued(f,gid) or packetReady(f,gid)
            if f.ex and (i==1 or not f.clock) then
                local j=#timers
                timers[j+1]=f.ex; timers[j+2]=row(gid,id)
            end
        end
    else
        for _,gid in ipairs(dest) do
            call('ZADD',R,0,packetReady(f,gid))
            if f.ex then call('ZADD',T,f.ex,row(gid,id)) end
        end
    end
    if f.separate then
        local bodies={}
        f.bytes=0
        for i=first,first+n-1 do
            f.bytes=f.bytes+bodySize(body(i),f.enc)
            bodies[#bodies+1]=packetId(f,i-first+1)
            bodies[#bodies+1]=body(i)
        end
        call('HSET',B,unpack(bodies))
    else
        f.bytes=bodySize(body(ix),true)
        batch.bodies[#batch.bodies+1]=id
        batch.bodies[#batch.bodies+1]=body(ix)
    end
    fields[#fields+1]='P:'..id
    fields[#fields+1]=packetBytes(f,batch.initial)
    return ready,f.ex
end
-- A keyed batch holds one frame per customer and type, then the lone events with records of their own.
local function addFair(batch,serial,keys)
    local first,extra,shared=1,0,{}
    batch.unseen={}
    local function order() return serial..string.format('%04d',first) end
    for i,x in ipairs(p.fair) do
        local dest,frame=x.dest,p.frames[i]
        if frame then
            p.kind,p.member,p.at=x[1],{k=x[2],c=x[3]},x[4]
            batch.groups=x.groups
            batch.initial=rawIds and x.initial
            if not x[4] then
                for _,gid in ipairs(dest) do eventState.fair.note(gid,x[2]) end
            end
            local _,expiry=newPacket(dest,order(),frame,i,first,keys,batch)
            local delta=(frame[2]-1)*#dest
            extra=extra+delta
            if expiry then batch.timerExtra=batch.timerExtra+delta end
            first=first+frame[2]
        else
            local id=textId(string.sub(ARGV[3],16*first-15,16*first))
            local due=x[4] or now
            local ex=p.ttl and due+p.ttl or false
            local kind=x[1]..'#'..x[3]..'#'..x[2]
            if #dest>1 then
                batch.unseen[#shared+1]=keys[first]
                shared[#shared+1]={id,x[7],{kind=kind,at=x[4],ex=ex,refs=#dest,body=id,pos=false,grace=p.grace,enc=x[6]},dest,due,order()}
            else
                local fields,ready,timers=batch.fields,batch.ready,batch.timers
                local record,entry=eventState.compact(dest[1],{id,x[7],kind,x[4],[7]=x[6]},ex,ts(due)..':'..order())
                fields[#fields+1]=keys[first]; fields[#fields+1]=record
                ready[#ready+1]=0; ready[#ready+1]=entry
                if ex then timers[#timers+1]=ex; timers[#timers+1]=row(dest[1],id) end
            end
            batch.bodies[#batch.bodies+1]=id
            batch.bodies[#batch.bodies+1]=body(i)
            first=first+1
        end
    end
    p.member=nil
    return extra,shared
end
local function addPackets(dest,serial,keys,guard)
    local first,ix,extra=1,1,0
    local batch={fields={},ready={},timers={},bodies={},timerExtra=0}
    local shared
    if p.fair then extra,shared=addFair(batch,serial,keys) end
    for k=1,p.fair and 0 or p.routes and #p.routes or 1 do
        local finish,repeatRoute=#p.frames
        if p.routes then
            local r=p.routes[k]
            repeatRoute=r.head
            p.lane,p.kind,p.at,finish,dest=r[1],r[2],r[3],r[5],(repeatRoute or r).dest
            p.immediateFrames=r[4]>=ix and r[4] or nil
        end
        local earliest
        if not repeatRoute then
            batch.groups={}
            for _,gid in ipairs(dest) do batch.groups[gid]='r' end
            batch.initial=rawIds and not p.separate and encode(batch.groups)
        end
        for i=ix,finish do
            local frame=p.frames[i]
            local due,expiry=newPacket(dest,serial..string.format('%04d',first),frame,i,first,keys,batch)
            if A and (not p.immediateFrames or i>p.immediateFrames) and (not earliest or due<earliest) then earliest=due end
            first=first+frame[2]
            local delta=(frame[2]-1)*#dest
            extra=extra+delta
            if expiry then batch.timerExtra=batch.timerExtra+delta end
        end
        if p.routes then p.routes[k].due=earliest else batch.due=earliest end
        ix=finish+1
    end
    if guard then
        -- Lone events for several subscriptions are stored later, so the guarded write cannot check them.
        if batch.unseen and batch.unseen[1] then
            for _,known in ipairs(call('HMGET',S,unpack(batch.unseen))) do if known then return end end
        end
        local fields=batch.fields
        if call('HSETEX',S,'FNX','FIELDS',#fields/2,unpack(fields))==0 then return end
    else flushArgs('HSET',S,batch.fields) end
    flushArgs('HSET',B,batch.bodies)
    flushArgs('ZADD',R,batch.ready)
    flushArgs('ZADD',T,batch.timers)
    if p.fair then
        for _,x in ipairs(shared) do eventState.share(unpack(x)) end
        eventState.fair.join()
    elseif A and p.routes then
        local start,hints=0,{}
        for _,r in ipairs(p.routes) do
            if r[4]>start then
                hints[#hints+1]=now; hints[#hints+1]='0'..r[1]
            end
            hints[#hints+1]=math.max(now,r.due)
            hints[#hints+1]=(r[3] or r[4]>start) and '1'..r[1] or '0'..r[1]
            start=r[5]
        end
        call('ZADD',A,'LT',unpack(hints))
    elseif A then
        if p.immediateFrames then signal(p.lane,false,now) end
        signal(p.lane,p.at or p.immediateFrames,batch.due)
    end
    return extra,batch.timerExtra
end

    return addPackets
end
local function packetField(f,i)
    if rawIds then return string.sub(f.ids,16*i-15,16*i) end
    return 's:'..string.sub(f.ids,36*i-35,36*i)
end
local function bodyKeys(f)
    local keys={}
    for i=1,f.n do keys[i]=packetId(f,i) end
    return unpack(keys)
end
local function ticket(root,i)
    return root..string.format('%02x',i-1)
end
local function packetFields(fields,key,f)
    fields[#fields+1]='P:'..key
    fields[#fields+1]=parentPrefix..f.ref
    if rawIds then
        local vectors=fields.vectors or {}
        vectors[#vectors+1]=f.ids
        fields.vectors=vectors
    else
        local base=#fields
        for i=1,f.n do fields[base+i]=packetField(f,i) end
    end
    if f.lease then
        local roots=f.lease.roots
        for i=1,#roots,34 do fields[#fields+1]='r:'..string.sub(roots,i,i+33) end
        return
    end
    for _,v in pairs(f.groups) do
        if v~='r' then fields[#fields+1]='r:'..(type(v)=='table' and v.root or string.sub(v,2)) end
    end
end
local function dropPacket(key,f)
    local fields={}
    packetFields(fields,key,f)
    erasePackets(fields)
    if f.grace>0 and call('ZREM',H,key)>0 then countExtra('history',1-f.n) end
end
local verifiedRefs
local function signedOwner(ref)
    verifiedRefs=verifiedRefs or {}
    local entry=verifiedRefs[ref]
    if not entry then
        local raw=call('HGET',S,parentPrefix..ref)
        if not raw then error('Missing digest vector') end
        entry={key=string.sub(raw,1,37),vector=raw,slots={}}
        verifiedRefs[ref]=entry
    end
    return entry
end
local function packetKey(record)
    if string.byte(record)==35 then
        return signedOwner(rawIds and record or string.sub(record,1,-3)).key
    end
    if string.byte(record)==64 then
        return call('HGET',S,parentPrefix..(rawIds and record or string.sub(record,1,-3)))
    end
end
-- Few retries need a full reverse index. Only aligned UUIDs are valid matches.
local function packetSlot(entry,record,field)
    if not rawIds then return tonumber(string.sub(record,-2)) end
    if not entry.byId then
        local f=entry.event
        if #entry.slots<8 then
            local pos=string.find(f.ids,field,1,true)
            if pos and pos%16==1 then return (pos-1)/16 end
        end
        local byId={}
        for j=1,f.n do byId[string.sub(f.ids,16*j-15,16*j)]=j-1 end
        entry.byId=byId
    end
    return entry.byId[field]
end
-- A split or differently ordered retry needs one digest from the stored vector.
local function packetDigest(record,field,position,parent)
    local ref=(position or rawIds) and record or string.sub(record,1,-3)
    local entry=signedOwner(ref)
    if not entry.event then
        local f=parent or get('P:'..entry.key)
        if not f or f.body~=entry.key or f.ref~=ref or #entry.vector~=37+32*f.n then error('Invalid digest vector') end
        entry.event=f
    end
    local slot=position and position-1 or packetSlot(entry,record,field)
    if not slot or slot<0 or slot>=entry.event.n or packetField(entry.event,slot+1)~=field then
        error('Invalid digest position')
    end
    local first=38+32*slot
    local hash=string.sub(entry.vector,first,first+31)
    return position and '~'..hash or digestText(hash)
end
-- A read-only retry may select only part of an earlier packed publication.
local function replay(old,keys)
    if not redis.acl_check_cmd('HGET',B,'x') then return 0 end
    local count=#keys
    local replies,first,frames,bytes={},1,0,0
    for r,route in ipairs(p.routes or {{p.lane,p.kind}}) do
        local last=p.routes and first+p.sizes[r]-1 or count
        if last<first or last>count then return 0 end
        local byRef,reply={},{}
        for i=first,last do
            local record=old[i]
            if not record or string.byte(record)~=64 then return 0 end
            local ref=rawIds and record or string.sub(record,1,-3)
            local entry=byRef[ref]
            if not entry then
                frames=frames+1
                if frames>64 then return 0 end
                local key=call('HGET',S,parentPrefix..ref)
                local f=key and get('P:'..key)
                if not f or not f.bin or f.ref~=ref or f.lane~=route[1] or f.kind~=route[2] or f.fair then return 0 end
                local data=call('HGET',B,key)
                if not data then return 0 end
                bytes=bytes+bodySize(data,true)
                if bytes>16777216 then return 0 end
                entry={event=f,times=unpackTimes(f),slots={}}
                byRef[ref]=entry
                reply[#reply+1]={data,entry.slots}
            end
            local slot=packetSlot(entry,record,keys[i])
            local f,slots=entry.event,entry.slots
            if not slot or slot>=f.n or (not rawIds and packetField(f,slot+1)~=keys[i]) then return 0 end
            slots[#slots+1]={i-first,slot,entry.times and entry.times[slot+1] or f.at}
        end
        replies[r]=reply
        first=last+1
    end
    if first~=count+1 then return 0 end
    return p.routes and replies or replies[1]
end
local function forgetHistory(id)
    if string.sub(id,1,1)=='@' then
        local f=get('P:'..id)
        if f then dropPacket(id,f) end
    else forget(id,call('HGET',S,skey(id))) end
end
-- History members are unique. Bound metadata reads and reuse the batch deletion path.
local function forgetExpired(old)
    if #old==1 then return forgetHistory(old[1]) end
    if call('HLEN',B)==0 and call('ZCARD',H)==#old and redis.acl_check_cmd('DEL',S,H) then
        call('DEL',S,H)
        return
    end
    local multi=redis.acl_check_cmd('HMGET',S,'x')
    for first=1,#old,32 do
        local keys,fields,lone={},{},{}
        for i=first,math.min(first+31,#old) do
            local id=old[i]
            if string.byte(id)==64 then
                keys[#keys+1]=id
                fields[#fields+1]='P:'..id
            elseif multi then lone[#lone+1]=id
            else forgetHistory(id) end
        end
        if #lone>0 then
            local names={}
            for i=1,#lone do names[i]=skey(lone[i]) end
            local ids,keys=lone,names

    local fields={}
    for i,record in ipairs(call('HMGET',S,unpack(keys))) do
        fields[#fields+1]=keys[i]
        if record then
            for j=string.byte(record)==126 and 34 or 44,#record,36 do fields[#fields+1]='t:'..string.sub(record,j,j+35) end
        end
    end
    flushArgs('HDEL',S,fields)
    call('ZREM',H,unpack(ids))

        end
        local raw=multi and #keys>1 and call('HMGET',S,unpack(fields))
        local expired,remove,extra={},{},0
        for i,key in ipairs(keys) do
            local f=get(fields[i],raw and raw[i])
            if f and f.grace>0 then
                packetFields(remove,key,f)
                expired[#expired+1]=key
                extra=extra+1-f.n
            end
        end
        if #expired>0 then
            erasePackets(remove)
            call('ZREM',H,unpack(expired))
            countExtra('history',extra)
        end
    end
end
local function atHead(f,gid,key)
    local v=f.groups[gid]
    if f.sparse then return v and v.key==key end
    return v=='r' and (packetReady(f,gid)==key or (f.fair and eventState.queued(f,gid)==key))
end
local bulkBodies
local function packetRow(f,root,due,first,n,data)
    local source
    local meta={bin=f.bin,kind=f.kind,fair=f.fair,at=f.at,ex=f.ex,root=root,due=due,
        separate=f.separate,enc=f.enc,first=first,count=n,map=f.map,times=f.times,ttl=f.ttl}
    if op=='e:claim' and n and n<f.n and not f.separate and f.bytes then
        local frame=prefix(f.lane,f.at)..'r'..(p.shardIndex or 0)..f.body..f.seq
        meta.frame=frame
        if (p.cache or f.reader) and redis.acl_check_cmd('HEXISTS',B,f.body) then
            if call('HEXISTS',B,f.body)==0 then return end
            if p.cache then
                for _,key in ipairs(p.cache) do if key==frame then return {encode(meta)} end end
            end
            if p.flight and (p.flight==f.reader or (p.window and p.window==f.window)) then
                return {encode(meta),false,false,false,false,f.body,frame}
            end
        end
        if p.flight and not f.patch and f.bytes<=65536 then
            f.reader=p.flight
            f.window=p.window
            source=f.body
        end
    end
    if f.separate then
        if bulkBodies==nil then bulkBodies=redis.acl_check_cmd('HMGET',B,'x') end
        if not bulkBodies then
            data={}
            for i=first or 1,(first or 1)+(n or f.n)-1 do
                data[#data+1]=call('HGET',B,packetId(f,f.map and f.map[i] or i))
            end
        elseif first then
            local ids={}
            for i=first,first+n-1 do ids[#ids+1]=packetId(f,f.map and f.map[i] or i) end
            data=call('HMGET',B,unpack(ids))
        else data=call('HMGET',B,bodyKeys(f)) end
        for i=1,#data do if not data[i] then return end end
    elseif not data then
        data=call('HGET',B,f.body)
        if not data then return end
    end
    if source then return {encode(meta),data,false,f.ids,f.schedule or false,source} end
    return {encode(meta),data,false,f.ids,f.schedule}
end
local function emitPacket(f,root,due,out,first,n)
    local reply=packetRow(f,root,due,first,n)
    if not reply then return false end
    out[#out+1]=reply
    return true
end

-- The packed schedule is already sorted by due time. Keep it intact across leases.
local function pos(f,i)
    if f.schedule then return 1+bit.band(string.byte(f.schedule,3*i),63) end
    return f.map and f.map[i] or i
end
local function dueAt(f,i)
    if f.schedule then
        local a,b,c=string.byte(f.schedule,3*i-2,3*i)
        return f.at+1024*a+4*b+bit.rshift(c,6)
    end
    return f.times and f.times[pos(f,i)] or f.due
end
local function lastDue(f,lo,hi)
    if hi==lo or (f.latest and f.latest<=now) or dueAt(f,hi)<=now then return hi end
    while hi>lo+1 do
        local mid=math.floor((lo+hi)/2)
        if dueAt(f,mid)<=now then lo=mid else hi=mid end
    end
    return lo
end
local function expiry(f,i) return f.ttl and dueAt(f,i)+f.ttl or f.ex end
local function marked(v,i)
    local bits=i<=32 and (v.lo or 0) or v.hi
    return bits and bit.band(bits,bit.lshift(1,(i-1)%32))~=0
end
local function mark(v,i)
    local k=i<=32 and 'lo' or 'hi'
    v[k]=bit.bor(v[k] or 0,bit.lshift(1,(i-1)%32))
end
local function rangeMask(first,last)
    return bit.band(bit.lshift(-1,first-1),bit.rshift(-1,32-last))
end
local function overlaps(v,first,last)
    return (v.lo and first<=32 and bit.band(v.lo,rangeMask(first,math.min(last,32)))~=0)
        or (v.hi and last>32 and bit.band(v.hi,rangeMask(math.max(first-32,1),last-32))~=0)
end
local function special(v,i) return v.special and v.special[tostring(i)] end
local function replace(v,i,value)
    v.special=v.special or {}
    v.special[tostring(i)]=value
end
local function promote(f)
    if f.sparse then return end
    f.sparse=true
    f.left=f.n
    for gid,v in pairs(f.groups) do
        local a={last=f.n,parts={},nt=0}
        if v=='r' then
            a.last=0; a.key=f.fair and eventState.currentEntry(f,gid) or packetReady(f,gid); a.nt=f.ex and f.n or 0
        elseif type(v)=='string' then
            a.lo=-1; a.hi=-1
            a.parts[1]={first=1,n=f.n,root=string.sub(v,2)}
        else
            v.first=1; v.n=f.n; a.parts[1]=v; a.nt=f.n
        end
        f.groups[gid]=a
    end
end
-- When another group falls behind, keep only the previous receipt and its
-- inclusive range. Each record uses 34 root bytes and two printable positions.
local function addPart(f,v,a)
    local parts=v.parts
    local n=#parts
    local prev=parts[n]
    if prev and not prev.due and not v.special and f.grace==0 then
        v.closed=(v.closed or '')..prev.root..string.char(47+prev.first,46+prev.first+prev.n)
        parts[n]=a
    else parts[n+1]=a end
end
local function replayRange(f,v,root,n,offset,offsets)
    local closed=v.closed
    local at=string.find(closed,root,1,true)
    if not at or at%36~=1 then return 0 end
    local first,last=string.byte(closed,at+34,at+35)
    local done=0
    for j=1,n do
        local i=first+(offsets and offsets[j] or offset+j-1)
        if i<=last and not marked(f,i-47) then done=done+1 end
    end
    return done
end
-- Keep the original timer. Add the other deadlines only on a committed split.
local function splitClock(f,batch)
    local owner,due=f.clock,f.clockDue or f.ex
    f.clock=nil; f.clockDue=nil
    if not due then return end
    local timers=batch and batch.timers or {}
    for gid in pairs(f.groups) do
        if gid~=owner then
            local i=#timers
            timers[i+1]=due; timers[i+2]=row(gid,f.body)
        end
    end
    if batch then batch.t=batch.t+1-f.refs
    else
        call('ZADD',T,unpack(timers))
        countExtra('timers',1-f.refs)
    end
end
local function sync(f,gid,v,old,batch)
    if f.clock then splitClock(f,batch) end
    if old~=v.last then
        local key=v.last<f.n and (f.fair and eventState.frameEntry(f,gid,v.last,v.key)
            or prefix(gid,f.at)..ts(dueAt(f,v.last+1))..':'..f.seq..':'..f.body) or nil
        if key~=v.key then
            if v.key then
                if batch then batch.ready[#batch.ready+1]=v.key
                else call('ZREM',R,v.key) end
            end
            v.key=key
            if key then
                if batch then
                    local next=batch.next or {}
                    next[#next+1]=0; next[#next+1]=key
                    batch.next=next
                else call('ZADD',R,0,key) end
            end
        end
        local delta=old-v.last+(old<f.n and 1 or 0)-(key and 1 or 0)
        if batch then batch.r=batch.r+delta else countExtra('ready',delta) end
    end
    local nt,deadline=0,nil
    if f.ex and v.last<f.n then nt=f.n-v.last; deadline=expiry(f,v.last+1) end
    if f.singles then
        nt=nt+#f.singles/48
        local first=tonumber(string.sub(f.singles,36,48))
        if not deadline or first<deadline then deadline=first end
    end
    for _,a in ipairs(v.parts) do
        if a.due then
            -- An untouched range contributes one timer per member.
            local last=a.first+a.n-1
            local active=not v.special and not overlaps(v,a.first,last)
            if active then nt=nt+a.n
            else
                for i=a.first,last do
                    if not marked(v,i) and not special(v,i) then active=true; nt=nt+1 end
                end
            end
            if active then deadline=math.min(deadline or a.due,a.due)
            else a.due=nil; a.worker=nil end
        end
    end
    local delta=nt-v.nt+(v.nt>0 and 1 or 0)-(nt>0 and 1 or 0)
    if batch then
        batch.t=batch.t+delta
        if deadline then
            local timers=batch.timers
            timers[#timers+1]=deadline; timers[#timers+1]=row(gid,f.body)
        elseif v.nt>0 then batch.remove[#batch.remove+1]=row(gid,f.body) end
    else
        if deadline then call('ZADD',T,deadline,row(gid,f.body))
        elseif v.nt>0 then call('ZREM',T,row(gid,f.body)) end
        countExtra('timers',delta)
    end
    v.nt=nt
end
local function retire(f,i,original,receipt)
    if marked(f,i) then return end
    for _,v in pairs(f.groups) do if not marked(v,i) then return end end
    mark(f,i)
    f.left=f.left-1
    local j=pos(f,i)
    local field=packetField(f,j)
    local id=original or ((f.grace>0 or f.separate) and packetId(f,j))
    -- Compact dead letters share a pointer until the last group discards them.
    if f.expired then
        if f.grace==0 and not f.timeout then call('HDEL',S,'e:'..id,field); return end
        call('HDEL',S,'e:'..id)
    end
    local sig=f.grace>0 and packetDigest(f.ref,field,j,f)
    if receipt then
        call('HSET',S,field,sig..receipt,'t:'..receipt,'+'..row(next(f.groups),id))
        call('ZADD',H,now+f.grace,id)
        if f.separate then call('HDEL',B,id) end
        return
    end
    for gid,v in pairs(f.groups) do
        local token=special(v,i)
        if sig and not token then
            for _,a in ipairs(v.parts) do
                if a.first<=i and i<a.first+a.n then token=ticket(a.root,i-a.first+1); break end
            end
        end
        if token and token~='-' then
            if sig then
                sig=sig..token
                call('HSET',S,'t:'..token,'+'..row(gid,id))
            else call('HDEL',S,'t:'..token) end
        end
    end
    if sig then
        call('HSET',S,field,sig)
        call('ZADD',H,now+f.grace,id)
    else call('HDEL',S,field) end
    -- Individual history already owns the receipts for fully retired ranges.
    f.released=true
    if f.separate then call('HDEL',B,id) end
end
-- Drop a root only when all subscribers have finished its entire range.
local function trimClosed(v,roots,pending)
    local data=v.closed
    local keep=pending and {}
    for i=1,#data,36 do
        local first,last=string.byte(data,i+34,i+35)
        if pending and overlaps(pending,first-47,last-47) then
            keep[#keep+1]=string.sub(data,i,i+35)
        else roots[#roots+1]='r:'..string.sub(data,i,i+33) end
    end
    if keep then v.closed=#keep>0 and table.concat(keep) or nil end
end
local function pruneParts(f)
    local pending={lo=bit.bnot(f.lo or 0),hi=bit.bnot(f.hi or 0)}
    local roots={}
    for _,v in pairs(f.groups) do
        if v.closed then trimClosed(v,roots,pending) end
        local parts,keep=v.parts,0
        for i,a in ipairs(parts) do
            if overlaps(pending,a.first,a.first+a.n-1) then
                keep=keep+1
                if keep~=i then parts[keep]=a end
            else roots[#roots+1]='r:'..a.root end
        end
        for i=#parts,keep+1,-1 do parts[i]=nil end
    end
    flushArgs('HDEL',S,roots)
end
local function storeSparse(f)
    local key='P:'..f.body
    if f.left>0 then
        if f.released then f.released=nil; pruneParts(f) end
        if not edits then save(key,f); return end
        if not edits[key] then
            if editCount==16 then flushSparse(); edits={} end
            editCount=editCount+1
        end
        edits[key]=f
        return
    end
    -- A later flush must never recreate a retired packet or touch its reused IDs.
    if edits and edits[key] then edits[key]=nil; editCount=editCount-1 end
    local fields={key,parentPrefix..f.ref}
    for _,v in pairs(f.groups) do
        if v.closed then trimClosed(v,fields) end
        for _,a in ipairs(v.parts) do fields[#fields+1]='r:'..a.root end
    end
    flushArgs('HDEL',S,fields)
    if not f.separate then call('HDEL',B,f.body) end
    freed=true
end
local function finishSparse(k,d,e,receipt)
    local f=e.frame or get('P:'..e.parent)
    local v=f.groups[d.gid]
    if not e.frame then
        e.refs=e.refs-1
        if e.refs==0 then call('HDEL',S,'d:'..k,'e:'..d.id)
        else call('HDEL',S,'d:'..k); save('e:'..d.id,e) end
        call('ZREM',T,k)
        replace(v,e.slot,receipt or '-')
    end
    mark(v,e.slot)
    retire(f,e.slot,d.id)
    if receipt and not marked(f,e.slot) then call('HSET',S,'t:'..receipt,'+'..k) end
    storeSparse(f)
end
local function expanded(f,i,j,id,refs)
    return {parent=f.body,slot=i,lane=not f.fair and f.lane or nil,kind=eventState.memberKind(f,j),at=f.at and dueAt(f,i),
        ex=expiry(f,i),grace=f.grace,body=f.separate and id or f.body,pos=not f.separate and (j-1),
        enc=f.enc,refs=refs,bytes=not f.separate and f.bytes or nil}
end
local function exception(f,gid,v,i,a,g,reason,at)
    local j=pos(f,i)
    local id=packetId(f,j)
    local k=row(gid,id)
    local e=get('e:'..id) or expanded(f,i,j,id,0)
    e.refs=e.refs+1
    save('e:'..id,e)
    replace(v,i,'!')
    local d={gid=gid,id=id,attempt=0}
    if a then
        d.attempt=1; d.worker=a.worker
        fail(k,d,e,g,reason,at)
    else bury(k,d,e,reason,at) end
end
-- Keep one pointer per original until an individual redrive needs its own record.
local function deadFrame(f,groups)
    f.expired=true
    local fields,dead={},{}
    local fixed=f.timeout and ts(f.timeout.due) or (not f.ttl and ts(f.ex))
    for i=1,f.n do
        if not marked(f,i) then
            local id=packetId(f,pos(f,i))
            fields[#fields+1]='e:'..id
            fields[#fields+1]=f.body..string.char(i)
            local tail='|'..(fixed or ts(expiry(f,i)))..':'..id
            for _,gid in ipairs(groups) do
                dead[#dead+1]=0; dead[#dead+1]=gid..tail
            end
        end
    end
    fields[#fields+1]='P:'..f.body
    fields[#fields+1]=packetBytes(f)
    call('HSET',S,unpack(fields))
    flushArgs('ZADD',D,dead)
end
local function canRetry(f,gid,due)
    local g=config('g:'..gid)
    return g.maxRetries>0 and (not f.ex or math.max(now,due+math.min(g.retryMaxMs,g.retryDelayMs))<expiry(f,f.n))
end
local function timedOutFrame(f)
    local due=f.clockDue
    if due>now or f.sparse or not f.bin or f.separate then return end
    local groups,roots={},{}
    for gid,a in pairs(f.groups) do
        if canRetry(f,gid,due) then return end
        groups[#groups+1]=gid
        roots[#roots+1]='r:'..a.root
    end
    local timer=row(f.clock,f.body)
    f.timeout={due=due,worker=f.groups[f.clock].worker}
    f.clock=nil; f.clockDue=nil
    f.sparse=true; f.left=f.n
    for _,gid in ipairs(groups) do f.groups[gid]={last=f.n,nt=0,parts={}} end
    deadFrame(f,groups)
    call('HDEL',S,unpack(roots))
    call('ZREM',T,timer)
    countExtra('timers',1-f.n*#groups)
    return f.n*#groups
end
-- The last unfinished subscriber can use the same form if one lease holds all its events.
local function timedOutRest(f,gid,v)
    if not f.bin or f.separate or f.clock or v.last<f.n or v.special then return end
    for other,w in pairs(f.groups) do
        if other~=gid and overlaps({lo=bit.bnot(w.lo or 0),hi=bit.bnot(w.hi or 0)},1,f.n) then return end
    end
    local timeout
    local roots={}
    for _,a in ipairs(v.parts) do
        if a.due then
            if timeout and (a.due~=timeout.due or a.worker~=timeout.worker) then return end
            timeout={due=a.due,worker=a.worker}
        end
        roots[#roots+1]='r:'..a.root
    end
    if not timeout or timeout.due>now or canRetry(f,gid,timeout.due) then return end
    if v.closed then trimClosed(v,roots); v.closed=nil end
    f.timeout=timeout
    v.parts={}
    sync(f,gid,v,v.last)
    deadFrame(f,{gid})
    flushArgs('HDEL',S,roots)
    return f.left
end
-- A wholly expired, untouched packet can enter all required DLQs in one pass.
local function expireIntact(f)
    if f.sparse or not f.ex or f.ex>now or ((f.schedule or f.times) and expiry(f,f.n)>now) or f.refs>64 then return end
    local ready,timers,required={},{},{}
    local owner=f.clock
    for gid,v in pairs(f.groups) do
        if v~='r' then return end
        if config('g:'..gid).required then
            if f.separate or (#required+1)*f.n>64*16 then return end
            required[#required+1]=gid
        end
        ready[#ready+1]=packetReady(f,gid)
        if f.fair and f.at then ready[#ready+1]=eventState.queued(f,gid) end
        if not owner or owner==gid then timers[#timers+1]=row(gid,f.body) end
    end
    if #required==0 then
        if f.grace~=0 then return end
        dropPacket(f.body,f)
        if f.separate then call('HDEL',B,bodyKeys(f)) else call('HDEL',B,f.body) end
        freed=true
    else
        f.clock=nil
        promote(f)
        for _,v in pairs(f.groups) do
            v.key=nil; v.last=f.n; v.nt=0
            v.lo=-1; v.hi=-1
        end
        for _,gid in ipairs(required) do
            local v=f.groups[gid]
            v.lo=nil; v.hi=nil
        end
        deadFrame(f,required)
    end
    call('ZREM',R,unpack(ready))
    call('ZREM',T,unpack(timers))
    local width=f.refs
    countExtra('ready',(1-f.n)*width)
    countExtra('timers',#timers-f.n*width)
    return #required*f.n
end
-- A read-only page can share decoded parents. Discards use the mutable edit cache.
local deadFrames,deadCount={},0
local function expiredMember(pointer,gid,id)
    local key='P:'..string.sub(pointer,1,-2)
    local i=string.byte(pointer,-1)
    local f=deadFrames[key] or get(key)
    if not f or not f.expired or i<1 or i>f.n then return end
    if op=='e:dead' and not deadFrames[key] and deadCount<16 then
        deadFrames[key]=f
        deadCount=deadCount+1
    end
    local v=f.groups[gid]
    if not v or marked(v,i) then return end
    local j=pos(f,i)
    if packetId(f,j)~=id then return end
    return f,v,i,j
end
-- One subscription per call. The other subscribers' completion masks stay fixed.
local previous,lo,hi
local function discardExpired(pointer,gid,id,drop,release)
    local f,v,i,j=expiredMember(pointer,gid,id)
    if not f then return false end
    drop[#drop+1]=gid..'|'..ts(f.timeout and f.timeout.due or expiry(f,i))..':'..id
    mark(v,i)
    if f.grace>0 then retire(f,i,id)
    else
        if previous~=f then
            previous,lo,hi=f,-1,-1
            for _,other in pairs(f.groups) do
                if other~=v then
                    lo=bit.band(lo,other.lo or 0)
                    hi=bit.band(hi,other.hi or 0)
                    if lo==0 and hi==0 then break end
                end
            end
        end
        if bit.band(i<=32 and lo or hi,bit.lshift(1,(i-1)%32))~=0 then
            mark(f,i)
            f.left=f.left-1
            release[#release+1]='e:'..id
            release[#release+1]=packetField(f,j)
        end
    end
    storeSparse(f)
    return true
end
local function expiredDelivery(pointer,gid,id)
    local f,v,i,j=expiredMember(pointer,gid,id)
    if not f then return end
    local timeout,ex=f.timeout,expiry(f,i)
    local failed=timeout and timeout.due or ex
    local suffix='|'..ts(failed)..':'..id
    local d={gid=gid,state='x',id=id,failed=failed,bytes=f.bytes,key=gid..suffix}
    if op=='e:redrive' then
        if not timeout or (ex and ex<=now) then return end
        -- Only this original leaves the shared DLQ. Preserve each remaining sibling.
        local fields,refs={},1
        for other,part in pairs(f.groups) do
            if other~=gid and not marked(part,i) then
                refs=refs+1
                fields[#fields+1]='d:'..row(other,id)
                fields[#fields+1]=encode({gid=other,id=id,state='x',key=other..suffix,bytes=f.bytes,
                    attempt=1,reason='ack_timeout',failed=failed,worker=timeout.worker})
            end
        end
        local e=expanded(f,i,j,id,refs)
        fields[#fields+1]='e:'..id; fields[#fields+1]=encode(e)
        call('HSET',S,unpack(fields))
        return d,e
    end
    return d,{body=f.body,frame=f,parent=f.body,slot=i,enc=f.enc,ex=ex}
end
local function expirePacket(f,gid,whole)
    local moved=whole and f.clockDue and timedOutFrame(f)
    if moved then return true,moved end
    moved=op~='e:discard' and op~='e:redrive' and expireIntact(f)
    if moved then return true,moved end
    promote(f)
    local v=f.groups[gid]
    moved=whole and timedOutRest(f,gid,v)
    if moved then return true,moved end
    local g=config('g:'..gid)
    local old=v.last
    while v.last<f.n and f.ex and expiry(f,v.last+1)<=now do
        v.last=v.last+1
        local i=v.last
        if g.required then exception(f,gid,v,i,nil,g,'expired',expiry(f,i))
        else mark(v,i); replace(v,i,'-'); retire(f,i) end
    end
    for _,a in ipairs(v.parts) do
        if a.due and a.due<=now then
            for i=a.first,a.first+a.n-1 do
                if not marked(v,i) and not special(v,i) then exception(f,gid,v,i,a,g,'ack_timeout',a.due) end
            end
        end
    end
    sync(f,gid,v,old)
    storeSparse(f)
end
local function claimSparse(f,gid,g,root,out,budget)
    promote(f)
    local v=f.groups[gid]
    if f.ex and v.last<f.n and expiry(f,v.last+1)<=now then expirePacket(f,gid) end
    local old=v.last
    v.last=lastDue(f,old,math.min(old+budget,f.n))
    local n=v.last-old
    if n==0 then return 0 end
    local a={first=old+1,n=n,due=now+g.ackTimeoutMs,root=root,worker=p.worker}
    if not emitPacket(f,root,a.due,out,a.first,n) then return false end
    -- One printable position byte, 34 receipt bytes and a 13-digit deadline.
    if op=='e:claim' and p.limit==1 and n==1 and not f.patch and f.grace>0 and not v.special
        and #v.parts==0 and not v.closed and next(f.groups)==gid and not next(f.groups,gid)
        and a.due>=1000000000000 and a.due<10000000000000
        and (not f.singles or a.due>=tonumber(string.sub(f.singles,-13))) then
        f.singles=(f.singles or '')..string.char(47+a.first)..root..a.due
        f.owner=p.worker
    else
        if f.singles then expandSingles(f) end
        addPart(f,v,a)
    end
    sync(f,gid,v,old)
    call('HSET',S,'r:'..root,f.body,'P:'..f.body,packetBytes(f))
    return n
end
-- A fresh contiguous ACK can mark the entire lease in two words. Retire only
-- positions completed by every group. Reused IDs outside this lease stay intact.
local function planRange(f,v,a)
    local first,last=a.first,a.first+a.n-1
    if not a.due or a.due<=now or overlaps(v,first,last) then return false end
    local lo=first<=32 and rangeMask(first,math.min(last,32)) or 0
    local hi=last>32 and rangeMask(math.max(1,first-32),last-32) or 0
    if f.grace>0 then
        -- A single subscriber owns every receipt in this range. Preflight the
        -- digest vector and preserve retire()'s individual replay records.
        local gid=next(f.groups)
        if not rawIds or not f.bin or f.separate or f.patch or f.expired or v.special
            or next(f.groups,gid) or not f.ref or string.byte(f.ref)~=35 then return false end
        local fields,history={},{}
        local deadline=now+f.grace
        for j=1,a.n do
            local slot=pos(f,first+j-1)
            local field,id=packetField(f,slot),packetId(f,slot)
            local token=ticket(a.root,j)
            fields[4*j-3]=field; fields[4*j-2]=packetDigest(f.ref,field,slot,f)..token
            fields[4*j-1]='t:'..token; fields[4*j]='+'..row(gid,id)
            history[2*j-1]=deadline; history[2*j]=id
        end
        return {f=f,v=v,a=a,lo=lo,hi=hi,release=true,fields=fields,history=history}
    end
    if f.patch then return not v.special and {f=f,v=v,a=a,lo=lo,hi=hi} end
    local doneLo,doneHi=lo,hi
    for _,other in pairs(f.groups) do
        if other.special then return false end
        if v~=other then
            doneLo=bit.band(doneLo,other.lo or 0)
            doneHi=bit.band(doneHi,other.hi or 0)
        end
    end
    local release=doneLo~=0 or doneHi~=0
    if release and (doneLo~=lo or doneHi~=hi) then return false end
    return {f=f,v=v,a=a,lo=lo,hi=hi,release=release}
end
local function markPlan(plan)
    local v=plan.v
    v.lo=bit.bor(v.lo or 0,plan.lo); v.hi=bit.bor(v.hi or 0,plan.hi)
end
local function ackRange(gid,plan,batch)
    local f,v,a,lo,hi=plan.f,plan.v,plan.a,plan.lo,plan.hi
    if plan.release then
        if plan.history then
            call('HSET',S,unpack(plan.fields))
            call('ZADD',H,unpack(plan.history))
        else
            local first=a.first
            local fields,bodies={},f.separate and {}
            for j=1,a.n do
                local i=pos(f,first+j-1)
                fields[j]=packetField(f,i)
                if bodies then bodies[j]=packetId(f,i) end
            end
            call('HDEL',S,unpack(fields))
            if bodies then call('HDEL',B,unpack(bodies)) end
        end
        f.lo=bit.bor(f.lo or 0,lo); f.hi=bit.bor(f.hi or 0,hi)
        f.left=f.left-a.n
        if f.left>0 then pruneParts(f) end
    end
    if not plan.more then markPlan(plan) end
    a.due=nil; a.worker=nil
    if batch and batch.defer and v.key and not plan.release then
        batch.defer[f]=plan
        return
    end
    sync(f,gid,v,v.last,batch)
    if plan.more then return end
    if batch and f.left>0 then
        local fields=batch.fields
        fields[#fields+1]='P:'..f.body; fields[#fields+1]=packetBytes(f)
    else storeSparse(f) end
end
local function settleSparse(f,gid,root,n,offset,turn,offsets)
    promote(f)
    local v=f.groups[gid]
    if not v then return 0 end
    if f.singles then
        local j=string.find(f.singles,root,1,true)
        if not j or j%48~=2 or offset~=0 or n~=1 then return 0 end
        local i=string.byte(f.singles,j-1)-47
        if #f.singles==48 then f.singles=nil; f.owner=nil
        else f.singles=string.sub(f.singles,1,j-2)..string.sub(f.singles,j+47) end
        mark(v,i)
        retire(f,i,nil,root..'00')
        call('HDEL',S,'r:'..root)
        sync(f,gid,v,v.last)
        storeSparse(f)
        return 1
    end
    for _,a in ipairs(v.parts) do
        if a.root==root then
            if a.due and a.due<=now then
                if f.patch then return settleSparse(get('P:'..f.body),gid,root,n,offset,turn,offsets) end
                expirePacket(f,gid)
            end
            if op=='e:ack' and not offsets and offset==0 and n==a.n and n>=2 then
                local plan=planRange(f,v,a)
                if plan then ackRange(gid,plan); return n end
            end
            local done,changed=0,false
            local policy=op=='e:fail' and config('g:'..gid)
            for j=1,n do
                local index=offsets and offsets[j] or offset+j-1
                local i=a.first+index
                if index<a.n and not special(v,i) then
                    if marked(v,i) then
                        if not turn and not policy then
                            if not marked(f,i) then done=done+1
                            elseif f.grace>0 and call('HEXISTS',S,'t:'..ticket(root,index+1))==1 then
                                local untilMs=call('ZSCORE',H,packetId(f,pos(f,i)))
                                if untilMs and tonumber(untilMs)>now then done=done+1 end
                            end
                        end
                    else
                        if policy then
                            local reason=p.reasons and p.reasons[ticket(root,index+1)] or p.reason
                            exception(f,gid,v,i,a,policy,reason,now)
                        else
                            mark(v,i)
                            if not f.patch then retire(f,i) end
                        end
                        done=done+1; changed=true
                    end
                end
            end
            if changed then sync(f,gid,v,v.last); storeSparse(f) end
            return done
        end
    end
    if v.closed and not turn and op=='e:ack' then return replayRange(f,v,root,n,offset,offsets) end
    return 0
end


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


local function persistPacket(f,gid)
    promote(f)
    if f.separate or f.schedule or f.map or f.times or f.ttl then return end
    local w=f.bin and 16 or 36
    local old=f.groups[gid].last
    return old,string.sub(f.ids,w*old+1,w*f.n),w
end

-- Preview only the members that this request can actually lease.
local function availableInPacket(f,gid)
    local last=f.sparse and f.groups[gid].last or 0
    if not (f.times or f.schedule) then return (not f.ex or f.ex>now) and f.n-last or 0 end
    if not f.ex or f.ex>now then return lastDue(f,last,f.n)-last end
    local n=0
    for i=last+1,f.n do
        if dueAt(f,i)>now then break end
        if not f.ex or expiry(f,i)>now then n=n+1 end
    end
    return n
end
-- Old packets have no stored size. Split large raw packets before claiming.
local function fitPacket(f,gid,n,remaining,first)
    if not f.separate then
        local data=call('HGET',B,f.body)
        if not data then return end
        return n,bodySize(data,true)
    end
    local last=f.sparse and f.groups[gid].last or 0
    if f.ex then
        while last<f.n and expiry(f,last+1)<=now do last=last+1 end
    end
    local total=0
    local lengths=not f.enc and redis.acl_check_cmd('HSTRLEN',B,'x')
    for i=last+1,math.min(last+n,f.n) do
        if dueAt(f,i)>now then break end
        local key=packetId(f,pos(f,i))
        local size
        if lengths then size=call('HSTRLEN',B,key)
        else
            local data=call('HGET',B,key)
            if not data then return end
            size=bodySize(data,f.enc)
        end
        if total+size>remaining and (not first or i>last+1) then return i-last-1,total end
        total=total+size
    end
    return n,total
end
local function claimPacket(f,gid,g,root,out,batch)
    local due=now+g.ackTimeoutMs
    if not emitPacket(f,root,due,out,f.times and 1 or nil,f.times and f.n or nil) then return false end
    if f.clock then splitClock(f,batch) end
    f.groups[gid]={root=root,due=due,worker=p.worker}
    storeLease(gid,packetReady(f,gid),f.body,f.n,f.ex,root,due,packetBytes(f),batch)
    return true
end
local function retain(f)
    f.untilMs=now+f.grace
    f.kind=nil; f.fair=nil; f.ex=nil; f.at=nil; f.order=nil; f.seq=nil; f.due=nil
    f.schedule=nil; f.times=nil; f.map=nil; f.latest=nil; f.ttl=nil
end
-- Reuse the committed lease on this subscriber's next read within the same script.
local confirmed,unclaimed
-- Index concurrent subscribers by packet. Keep every receipt for preflight.
local function groupReceipts(keys)
    local unique,head,link={},{},{}
    for i,key in ipairs(keys) do
        if not head[key] then unique[#unique+1]=key end
        link[i]=head[key]
        head[key]=i
    end
    return unique,head,link
end
-- Plan every ACK before the first write.
local function settleMany(gid,owners,roots,keys,records)
    if not roots then
        roots,keys=receiptKeys()
        if not roots then return end
    end
    local head,link
    if p.names then
        keys,head,link=groupReceipts(keys)
        if #keys>96 then return end
    end
    local seen,first={},1
    local total,extra,delta,ranges=0,0,0,nil
    local timers,states,bodies,history,drops={},{},{},{},{}
    for i,key in ipairs(keys) do
        if not records or i>=first+32 then
            first=i
            records=headers(keys,false,first,seen)
            if not records then return end
        end
        local j=head and head[key] or i
        if owners then gid=owners[j] end
        local lane=owners and p.lanes[j] or p.lane
        local shared=link and link[j]
        local f=get('P:'..key,records[i-first+1],false,not shared and gid,lane,nil,p.ids[j])
        if not f or not gid or f.clock or f.lane~=lane then return end
        if f.settled then
            timers[#timers+1]=row(gid,key)
            delta=delta+1-f.n
            total=total+f.n
            states[#states+1]='P:'..key
            states[#states+1]=f.settled
        else
            local aligned
            repeat
                local v,token=f.groups[gid],p.ids[j]
                if type(v)~='table' then return end
                local n,root=tonumber(string.sub(token,36)),string.sub(token,1,34)
                local nextId=link and link[j]
                if f.sparse then
                    local plan
                    for _,a in ipairs(v.parts) do
                        if a.root==root and a.n==n and a.due and a.due>now then
                            plan=planRange(f,v,a)
                            break
                        end
                    end
                    if not plan then return end
                    -- Aligned ranges share one snapshot. Only the last plan can release IDs.
                    if aligned and (aligned.first~=plan.a.first or aligned.n~=n) then return end
                    if nextId then
                        if plan.release then return end
                        aligned=plan.a
                        markPlan(plan)
                        plan.more=true
                    end
                    ranges=ranges or {}
                    plan.gid=gid
                    ranges[#ranges+1]=plan
                else
                    if f.n~=n or v.root~=root or v.due<=now then return end
                    timers[#timers+1]=row(gid,key)
                    delta=delta+1-n
                    f.groups[gid]='+'..v.root
                    f.refs=f.refs-1
                end
                total=total+n
                j=nextId
                if j then
                    gid=owners[j]
                    if not gid or p.lanes[j]~=lane then return end
                end
            until not j
            if not f.sparse then
                if f.refs==0 then
                    if f.separate then
                        for j=1,f.n do bodies[#bodies+1]=packetId(f,j) end
                    else bodies[#bodies+1]=key end
                    if f.grace==0 then drops[key]=f
                    else
                        retain(f)
                        history[#history+1]=f.untilMs; history[#history+1]=key
                        extra=extra+f.n-1
                    end
                end
                if not drops[key] then
                    states[#states+1]='P:'..key; states[#states+1]=packetBytes(f)
                end
            end
        end
    end
    if ranges then
        local batch={timers={},remove=timers,t=0,fields=states}
        -- A due timer can touch a sibling. Commit its predecessor before the sweep.
        if op=='e:pages' and total==p.expected
            and not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
            and not call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1)[1] then
            unclaimed={}
            batch.defer=unclaimed
        end
        for _,plan in ipairs(ranges) do
            ackRange(plan.gid,plan,batch)
            if op=='e:pages' and plan.v.key then
                confirmed=confirmed or {}
                confirmed[plan.v.key]=plan.f
            end
        end
        delta=delta+batch.t
        if #batch.timers>0 then call('ZADD',T,unpack(batch.timers)) end
    end
    if #timers>0 then call('ZREM',T,unpack(timers)) end
    countExtra('timers',delta)
    if #states>0 then call('HSET',S,unpack(states)) end
    if #history>0 then
        call('ZADD',H,unpack(history))
        countExtra('history',extra)
    end
    if #bodies>0 then
        flushArgs('HDEL',B,bodies)
        freed=true
        if next(drops) then
            if call('HLEN',B)==0 and call('ZCARD',H)==0 then
                call('DEL',S)
                return total
            end
            local fields={}
            for key,f in pairs(drops) do packetFields(fields,key,f) end
            erasePackets(fields)
        end
    end
    return total
end
local function settlePages(name)
    local fields={}
    for i,lane in ipairs(p.lanes) do fields[i]='n:'..lane..':'..(name or p.names[i]) end
    local owners=call('HMGET',C,unpack(fields))
    return settleMany(nil,owners) or -4
end
local function settleLoaded(key,f,gid,root,n,offset,turn,offsets)
    if f.sparse then return settleSparse(f,gid,root,n,offset,turn,offsets) end
    local v=f.groups[gid]
    if offsets or n~=f.n or offset~=0 or (op~='e:ack' and not p.whole) or v.due<=now then
        return settleSparse(f,gid,root,n,offset,turn,offsets)
    end
    if f.clock then splitClock(f) end
    call('ZREM',T,row(gid,key))
    countExtra('timers',1-f.n)
    f.groups[gid]='+'..root
    f.refs=f.refs-1
    if f.refs==0 then
        if f.separate then call('HDEL',B,bodyKeys(f)) else call('HDEL',B,key) end
        freed=true
        if f.grace==0 then dropPacket(key,f); return n end
        retain(f)
        call('ZADD',H,f.untilMs,key)
        countExtra('history',n-1)
    end
    save('P:'..key,f)
    return n
end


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
    local room=math.min(96,math.floor(512/#ids))-frames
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
    if not p.ids and (p.denied or #lanes>=4) then p.wake=now+1000 end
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
        if #out==p.maxPages or leased==p.limit or pageBytes<=0 or frames>=96 then break end
        -- If a whole window is paused, skip blocked lanes before the next index seek.
        if not skip and #out==before and #lanes>=4 and (last-at>=16 or at>last or #out==0) then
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
                    if not first or pos>=first+96 then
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


local function nextHead(lane,scheduled,ids)
    local earliest
    for _,gid in ipairs(ids or config('a:'..lane) or {}) do
        local pre=prefix(gid,scheduled)
        local head=call('ZRANGEBYLEX',R,'['..pre,'['..pre..'~','LIMIT',0,1)[1]
        if head then
            local due=tonumber(string.sub(head,#pre+1,#pre+16))
            if due<=now then return now end
            earliest=math.min(earliest or due,due)
        end
    end
    return earliest
end
local function dispatch(hints)
    local pages,add,remove={},{},{}
    local clock=now+(tonumber(stamp[2])%1000)/1000
    local function update(hint,due,retry)
        if due then
            add[#add+1]=math.max(retry and clock+5 or clock,due)
            add[#add+1]=hint
        else remove[#remove+1]=hint end
    end
    -- Skip fully paused windows before resolving subscriptions. Defer index edits
    -- until the scan ends so offsets stay valid. No credits have been charged yet.
    local blocked,checked=nil,0
    for offset=0,63,hintWindow do
        local count=math.min(hintWindow,64-offset)
        hints=hints or call('ZRANGEBYSCORE',A,'-inf',clock,'LIMIT',offset,count)
        if #hints<2 or (p.maxPages==1 and not redis.acl_check_cmd('HMGET',G,'x')) then break end
        local paused=loadBudgets(hints)
        if not paused then break end
        local live={}
        for i,hint in ipairs(hints) do
            local lane=string.sub(hint,2)
            if not paused[lane] then
                live[#live+1]=hint
            elseif blocked and checked>=8 then
                -- Rotate unverified hints ahead of the 5 ms retry in scan order.
                update(hint,clock+4+(offset+i)/128)
            else
                checked=checked+1
                local scheduled=string.byte(hint)==49
                local due=nextHead(lane,scheduled)
                update(hint,due,due and due<=now)
                if due and due<=now and not blocked then blocked={lane,scheduled and 1 or 0,-4} end
            end
        end
        if #live>0 or #hints<count or offset+count==64 then hints=live; break end
        budgetRows,budgetLanes,budgetWrites=nil,nil,nil
        hints=nil
    end
    local batch=members and #hints>1 and p.maxPages>1 and leases()
    if batch then preload(hints,false) end
    for _,hint in ipairs(hints) do
        p.lane=string.sub(hint,2)
        p.scheduled=string.byte(hint)==49
        local rows,complete,nextDue=joint(batch)
        if rows==false or (rows==-7 and #pages>0) then break end
        if not nextDue or nextDue>now then
            local ids=members and members[p.lane]
            if type(ids)=='string' then
                ids=decode(ids)
                members[p.lane]=ids
            elseif not ids then ids=config('a:'..p.lane) or {} end
            if not complete or #ids~=#p.groups then
                if batch and #batch.ready>0 then
                    saveLeases(batch)
                    batch=leases()
                end
                nextDue=nextHead(p.lane,p.scheduled,ids)
            end
        end
        -- A filtered subscription outside the joint set can still have work.
        if nextDue and nextDue<=now and type(rows)=='table' and #rows==0 then rows=-4 end
        update(hint,nextDue,type(rows)=='number')
        if (type(rows)=='table' and #rows>0) or (type(rows)=='number' and nextDue) then
            pages[#pages+1]={p.lane,p.scheduled and 1 or 0,rows}
            if rows==-7 or #pages==p.maxPages or leased>=p.limit or pageBytes<=0 then break end
        end
    end
    if budgetWrites then saveBudgets() end
    if batch then saveLeases(batch) end
    if #remove>0 then call('ZREM',A,unpack(remove)) end
    if #add>0 then call('ZADD',A,unpack(add)) end
    if #pages==0 and blocked then pages[1]=blocked end
    return pages
end

    packetOps={retirePacket=retirePacket,persistPacket=persistPacket,archiveExpired=archiveExpired,atHead=atHead,grant=grant,sharedLease=sharedLease,jointRoot=jointRoot,
        settleMany=settleMany,
        replay=replay,dispatch=dispatch,readPages=readPages,settlePages=settlePages,joint=readJoint,jointAck=jointAck,
        availableInPacket=availableInPacket,fitPacket=fitPacket,
        forgetHistory=forgetHistory,forgetExpired=forgetExpired,packetKey=packetKey,packetSlot=packetSlot,packetDigest=packetDigest,
        expiredDelivery=expiredDelivery,discardExpired=discardExpired,ticket=ticket,settleLoaded=settleLoaded,claimPacket=claimPacket,expirePacket=expirePacket,
        claimSparse=claimSparse,finishSparse=finishSparse}
    return packetOps
end


-- Return the work done and whether due entries remain.
local function expireDue(due,limit,work,slow)
    local removed={}
    for _,k in ipairs(due) do
        if work>=limit or slow>=256 then return work,true end
        local pkt=string.match(k,':(@.+)$')
        if pkt then
            if not removed[pkt] then
                local f=get('P:'..pkt)
                if f then
                    local owner=f.clock
                    local whole,moved=packets().expirePacket(f,owner or string.match(k,'^([^:]+)'),true)
                    if whole then removed[pkt]=true
                    elseif owner then
                        -- A split can expose sibling deadlines that were absent from this scan.
                        for gid in pairs(f.groups) do
                            if #due>=limit then break end
                            if gid~=owner then due[#due+1]=row(gid,pkt) end
                        end
                    end
                    slow=slow+(moved or f.n)
                    work=work+math.max(f.n,moved or 0)
                else call('ZREM',T,k) end
            end
        else
            local d,e=delivery(k,string.sub(k,-36))
            if d then expire(k,d,e,config('g:'..d.gid))
            else call('ZREM',T,k) end
            work=work+1; slow=slow+1
        end
    end
    return work,#due>=limit
end
local function sweep(limit,bounded)
    local due=eventState.due or call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,limit)
    eventState.due=nil
    -- Free old history before leases expand into records. Due leases keep half of a bounded pass.
    local share=bounded and math.min(256,limit) or limit
    if bounded then share=math.max(math.floor(share/2),share-#due) end
    local old=eventState.old or call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,share)
    eventState.old=nil
    if #old>0 then
        freed=true
        packets().forgetExpired(old)
    end
    local base=bounded and #old or 0
    local work,more=expireDue(due,limit,base,base)
    return math.min(limit,work)+#old-base,more
end
-- The events of this request are stored. What had expired before them remains.
if eventState.published then sweep(eventState.added); return eventState.published end
-- After a mass expiry, other groups' leases can precede a poll's own for many polls. If nothing is
-- ready under the poll's prefixes, expire its own leases first. Without prefixes, p.groups name them.
local function reclaim(limit,prefixes)
    local upper=stampMs(now)..'~'
    for _,pre in ipairs(prefixes or {}) do
        if call('ZRANGEBYLEX',R,'['..pre,'['..pre..upper,'LIMIT',0,1)[1] then return end
    end
    local own,due={},{}
    for _,pre in ipairs(prefixes or {}) do own[string.match(pre,'^%d+')]=true end
    for _,k in ipairs(call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1024)) do
        local gid=string.match(k,'^%d+')
        if own[gid]==nil and not prefixes then
            local g=config('g:'..gid)
            own[gid]=false
            for _,name in ipairs(p.groups) do if g and g.name==name then own[gid]=true end end
        end
        if own[gid] then due[#due+1]=k end
    end
    return expireDue(due,limit,0,0)>0
end
local function lanePrefixes(lanes,name)
    local fields,prefixes={},{}
    for i,lane in ipairs(lanes) do fields[i]='n:'..lane..':'..name end
    for i,gid in ipairs(#fields>0 and call('HMGET',C,unpack(fields)) or fields) do
        if gid then
            if p.scheduled~=true then prefixes[#prefixes+1]=prefix(gid,false) end
            if p.scheduled~=false then prefixes[#prefixes+1]=prefix(gid,true) end
        end
    end
    return prefixes
end
-- Listing letters also advances due timers, unless a shard page was selected already.
if op=='e:sweep' or (op=='e:dead' and not p.keys) then
    local ok=redis.acl_check_cmd
    if not canSettle(ok,true) or (op=='e:dead' and not (ok('ZREVRANGEBYLEX',D,'+','-')
        and ok('HGET',B,'x') and (not p.peek or ok('HSTRLEN',B,'x')))) then
        return redis.error_reply('NOPERM maintenance permissions required')
    end
end
if op=='e:sweep' then return sweep(p.limit,true) end
-- Check permissions before an ACK, a sweep or a claim can mutate any packet.
local pageRead=op=='e:pages'
local jointOp=op=='e:joint' or op=='e:jointAck' or op=='e:dispatch' or pageRead or op=='e:acks'
local deadOp=op=='e:discard' or op=='e:redrive'
local discover=op=='e:ready'
if discover or jointOp or deadOp or (op=='e:claim' and not firstPolicy) or op=='e:ack' or op=='e:fail' then
    local ok=redis.acl_check_cmd
    if op=='e:joint' and p.coalesced and not (ok('HMGET',C,'x') and ok('HMGET',G,'x')
        and ok('HSET',C,'x','x') and ok('HSET',G,'x','x')) then return -4 end
    if op=='e:acks' and p.coalesced and not (ok('HMGET',C,'x')
        and ok('HEXISTS',S,'x') and ok('ZSCORE',H,'x')) then return -4 end
    local reads=pageRead or discover or op=='e:claim' or op=='e:joint' or op=='e:dispatch'
    local sweeps=reads or (not jointOp and not deadOp and #p.ids>1)
    local ack=op=='e:ack' or (op=='e:claim' and p.ids)
    if not (canSettle(ok,sweeps)
        and (not reads or (ok('HGET',G,'x') and ok('HGET',B,'x') and ok('ZRANGEBYLEX',R,'-','+')))
        and (not discover or (ok('HMGET',C,'x') and ok('ZCARD',R) and (not p.eligibleOnly or ok('HMGET',G,'x'))))
        and (not deadOp or (ok('ZREM',D,'x') and ok('ZSCORE',T,'x')))
        and (not ack or (ok('HEXISTS',S,'x') and ok('ZSCORE',H,'x')))
        and (not pageRead or (ok('HMGET',C,'x') and ok('HMGET',G,'x') and (not p.scan or ok('ZCARD',R))))
        and (op~='e:acks' or ok('HMGET',C,'x'))
        and (not jointOp or op=='e:acks' or (ok('HSET',C,'x','x') and ok('HSET',G,'x','x')))
        and (op~='e:dispatch' or (p.maxPages==1 and not p.pages) or ok('HMGET',G,'x'))) then
        return redis.error_reply('NOPERM delivery permissions required')
    end
end
-- One marker per live shard. Publishing, requeueing or a drain invalidates empty polls.
local function idlePoll(probe,deadline)
    local serial=call('HGET',S,'seq')
    if not serial then return {} end
    local token=call('HGET',S,'#idle')
    if not token or string.match(token,'^%d+')~=serial then
        token=serial..':'..probe
        call('HSET',S,'#idle',token)
    end
    return {eligibilityVersion(),now,deadline,{},{},token}
end
if discover then
    -- Look up current aliases on every poll. A recreated group has a different ID.
    local _,more=sweep(64,true)
    if p.denied and p.denied[4] and (requeued or more) then return -6 end
    if #p.lanes==0 then return {} end
    if more then
        reclaim(64,lanePrefixes(p.lanes,p.name))
        -- The rest can include this group's leases, so this poll proves no idle time.
        p.probe=nil
    end
    local count=call('ZCARD',R)
    if count==0 then return {} end
    local omitted,untilMs=0,now+1000
    local probe=p.probe
    local due=stampMs(now)
    local heads
    local function dueHead(key,pos)
        if not key then return false end
        local at=string.sub(key,pos,pos+15)
        if at<=due then return true end
        if probe then untilMs=math.min(untilMs,tonumber(at)) end
        return false
    end
    -- One bounded read covers both modes. Future rows still bound the idle marker.
    if count<=#p.lanes*(p.scheduled==nil and 2 or 1) then
        heads={}
        for _,key in ipairs(call('ZRANGEBYLEX',R,'-','+','LIMIT',0,count)) do
            local sep=string.find(key,'|',1,true)
            -- Keyed events belong to fair claims, which this scan does not cover.
            if string.byte(key,sep+1)<50 and dueHead(key,sep+3) then
                local scheduled=string.byte(key,sep+1)==49
                if p.scheduled==nil or p.scheduled==scheduled then
                    local gid=string.sub(key,1,sep-1)
                    heads[gid]=bit.bor(heads[gid] or 0,scheduled and 2 or 1)
                end
            end
        end
        if not next(heads) then return probe and idlePoll(probe,untilMs) or {} end
    end
    local fields={}
    for i,lane in ipairs(p.lanes) do fields[i]='n:'..lane..':'..p.name end
    local ids=call('HMGET',C,unpack(fields))
    local skip={}
    if p.eligibleOnly then
        local cache={}
        local function denial(raw)
            if not raw then return 0 end
            if cache[raw]~=nil then return cache[raw] end
            local q=decode(raw)
            local deadline=false
            if q.paused or (q.state and q.state~='ACTIVE' and q.state~='DRAINING') then
                deadline=now+1000
            elseif q.capacity and q.hold and q.hold>now then
                deadline=q.hold
            elseif not eligible(q,0) then
                -- A dry shard with possible donors remains discoverable.
                local start=window(q)
                local cap=not p.layout and q.capacity or q.exhausted and (q.credit or q.slice)
                if q.start and q.start>start then deadline=q.start
                elseif q.start==start and (q.jointMax==0 or (cap and spare(cap,q.used,1)==0)) then
                    deadline=start+q.seconds*1000
                else deadline=0 end
            end
            cache[raw]=deadline
            return deadline
        end
        local function exclude(i,deadline)
            ids[i]=false
            if deadline==0 then probe=nil
            else
                skip[i]=true
                omitted=omitted+1
                untilMs=math.min(untilMs,deadline)
            end
        end
        local lanes={}
        for i,gid in ipairs(ids) do
            if gid and (not heads or heads[gid]) then lanes[#lanes+1]=p.lanes[i]
            else ids[i]=false end
        end
        if #lanes==0 then return probe and idlePoll(probe,untilMs) or {} end
        loadBudgets(lanes,true)
        local keys,slots={},{}
        for i,gid in ipairs(ids) do
            if gid then
                local lane=p.lanes[i]
                local names,values
                if budgetRows then names,values=budgetLanes[lane],budgetRows
                else names,values=policies(lane,true) end
                local denied
                for k,key in ipairs(names) do
                    denied=denial(values[budgetRows and key or k])
                    if denied then break end
                end
                if denied then exclude(i,denied)
                else
                    keys[#keys+1]='g:'..gid
                    slots[#keys]=i
                end
            end
        end
        if #keys>0 then
            local active=call('HMGET',C,unpack(keys))
            for j,i in ipairs(slots) do
                local denied=denial(active[j])
                if denied then exclude(i,denied) end
            end
        end
    end
    local function pending(pre)
        return dueHead(call('ZRANGEBYLEX',R,'['..pre,'['..pre..'~','LIMIT',0,1)[1],#pre+1)
    end
    local out={}
    for i,gid in ipairs(ids) do
        if gid and heads then
            local modes=heads[gid]
            if modes and modes~=2 then out[#out+1]=i end
            if modes and modes~=1 then out[#out+1]=-i end
        elseif gid and p.scheduled==nil then
            -- Adjacent sorted prefixes share a seek. A second immediate row can hide a scheduled head.
            local later=prefix(gid,true)
            local pair=call('ZRANGEBYLEX',R,'['..prefix(gid,false),'['..later..'~','LIMIT',0,2)
            local first=pair[1]
            if first and first<later then
                if dueHead(first,#later+1) then out[#out+1]=i end
                first=pair[2]
            end
            if first then
                if first<later then
                    if pending(later) then out[#out+1]=-i end
                elseif dueHead(first,#later+1) then out[#out+1]=-i end
            end
        elseif gid then
            if p.scheduled~=true and pending(prefix(gid,false)) then out[#out+1]=i end
            if p.scheduled~=false and pending(prefix(gid,true)) then out[#out+1]=-i end
        end
    end
    if probe and #out==0 and omitted<#ids then return idlePoll(probe,untilMs) end
    if omitted>=4 and (#ids-omitted<=32 or omitted*2>=#ids) then
        local keep={}
        for i=1,#ids do if not skip[i] then keep[#keep+1]=i end end
        return {eligibilityVersion(),now,untilMs,keep,out}
    end
    return out
end
if jointOp then
    if pageRead then
        local result,keep=packets().readPages(sweep,reclaim,lanePrefixes)
        if p.wake then return idlePoll(p.seed,p.wake) end
        if keep then return {eligibilityVersion(),now,now+1000,keep,result} end
        return result
    end
    if op=='e:acks' then return packets().settlePages(p.name) end
    if op=='e:jointAck' then return packets().jointAck() end
    if op=='e:dispatch' and p.pages then
        local settled,drained=packets().jointAck()
        if settled~=p.expected then return settled end
        if drained then return {} end
    end
    if p.coalesced then
        -- A fallback must see every original timer, receipt and budget.
        if call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
            or call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1)[1] then return -4 end
        return packets().joint()
    end
    local limit=math.min(256,math.max(16,p.limit))
    local swept,more=sweep(limit)
    if more and op=='e:joint' then
        local prefixes={}
        for i,name in ipairs(p.groups) do
            prefixes[i]=prefix(call('HGET',C,'n:'..p.lane..':'..name) or 0,p.scheduled)
        end
        reclaim(limit,prefixes)
    -- A lane's hint can outlive its last ready entry, so it does not show that a dispatch has work.
    elseif more and reclaim(limit) then swept=1 end
    if op=='e:dispatch' then return packets().dispatch(swept==0 and hints) end
    return packets().joint()
end

-- A pause, lease change or split ACK may already have expanded the event.
-- Validate every group before accepting a late all-success confirmation.
if op=='e:fanout' then
    if not p.previous then return call('HLEN',B)>0 and -4 or 0 end
    local fields,keys={},{}
    local id
    for i,name in ipairs(p.groups) do
        local receipt=string.sub(p.previous,36*i-35,36*i)
        local gid=call('HGET',C,'n:'..p.lane..':'..name)
        local key=call('HGET',S,'t:'..receipt)
        if not gid or not key or string.sub(key,1,#key-37)~=gid then return -2 end
        id=id or string.sub(key,-36)
        if key~=gid..':'..id then return -2 end
        local d=get('d:'..key)
        if not d or d.joint~=i or d.attempt~=1 or d.state~='i' or d.receipt~=receipt or d.due<=now then return -2 end
        keys[i]=key
        fields[#fields+1]='d:'..key
        fields[#fields+1]='t:'..receipt
    end
    local e=get('e:'..id)
    if not e or e.joint~=#p.groups or e.refs~=#p.groups or (not not e.at)~=p.scheduled or e.grace~=0 or e.body~=id then return -2 end
    if call('HEXISTS',B,id)==0 then return err('missing fanout body') end
    local ok=redis.acl_check_cmd
    local allowed=ok('HDEL',S,id) and ok('HDEL',B,id) and ok('ZREM',T,id)
    if call('HLEN',B)==1 then
        if call('ZCARD',H)==0 then allowed=allowed and ok('DEL',S)
        elseif not p.persist then
            allowed=allowed and ok('ZREVRANGE',H,0,0) and ok('PEXPIREAT',S,now) and ok('PEXPIREAT',H,now)
        end
    end
    if not allowed then return redis.error_reply('NOPERM fanout settlement permissions required') end
    call('ZREM',T,unpack(keys))
    call('HDEL',S,'e:'..id,skey(id),unpack(fields))
    call('HDEL',B,id)
    freed=true
    return 1
end
-- Lua errors do not undo earlier writes. Check before creating any ready entries.
local publicationSeq,readyCount,timerCount
if op=='e:pack' or (op=='e:publish' and #p.items>1) then
    local ok=redis.acl_check_cmd
    if not (canSettle(ok,true) and ok('HSET',B,'x','x') and ok('PERSIST',S) and ok('PERSIST',H)
        and not (p.restore and p.restore.pages and not ok('HSET',idx(1),'x','x'))) then
        return redis.error_reply('NOPERM packed publication permissions required')
    end
    local invalid=eventKeysError(true,true)
    if invalid then return invalid end
    local seq,historyCount
    seq,readyCount,timerCount,historyCount=packetCounters()
    if not (counterValue(seq) and counterValue(readyCount) and counterValue(timerCount)
        and counterValue(historyCount)) then return err('invalid publication counter') end
    publicationSeq=seq
elseif op=='e:publish' and p.validateOnly then
    local invalid=eventKeysError(false,p.ttl)
    if invalid then return invalid end
    if not counterValue(call('HGET',S,'seq')) then return err('invalid publication counter') end
end
local progress,leaseHolder
if op~='e:claim' and op~='e:ack' then

function progress(done,ranges,page,size)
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
function leaseHolder()
    local lease=call('HGET',G,'#persist:lease')
    if not lease then return false,0 end
    local owner,expiry=string.match(lease,'^(.*)|(%d+)$')
    return owner,tonumber(expiry)
end

end
if op=='e:pack' then
    local dest,remember
    if p.routes then
        -- Decline the whole group before publication if any route needs individual handling.
        if p.separate
            or (p.grace~=0 and not p.digestVector and not p.validateOnly)
            or #p.routes<1 or #p.routes>32 or not redis.acl_check_cmd('HSET',G,'x','x')
            or not redis.acl_check_cmd('HMGET',G,'x') then return 0 end
        -- Read-only checks carry route identities and the sealed ID vector, without bodies.
        local checking=p.validateOnly and not p.frames
        local finish,fields,heads=0,{},{}
        for i,r in ipairs(p.routes) do
            if not checking then
                if r[5]<=finish or r[5]>#p.frames or r[5]%1~=0 or r[4]<finish or r[4]>=r[5] then return 0 end
                finish=r[5]
            end
            local head=heads[#heads]
            if head and r[1]==head[1] and r[2]==head[2] then
                r.head=head
            else
                heads[#heads+1]=r
                fields[#heads]='o'..r[1]
            end
        end
        if not checking and finish~=#p.frames then return 0 end
        local epochs=call('HMGET',G,unpack(fields))
        local cached
        if redis.acl_check_cmd('HMGET',C,'x') then
            for i,r in ipairs(heads) do fields[i]='route:'..r[1] end
            cached=call('HMGET',C,unpack(fields))
        end
        local lanes={}
        for i,r in ipairs(heads) do
            if epochs[i]~=publishEpoch and not canPublish(r[1]) then return 0 end
            -- Types on one lane share its filters.
            local route=lanes[r[1]]
            if not route then
                route={routing(r[1],cached and cached[i])}
                lanes[r[1]]=route
            end
            r.dest=recipients(route[1],r[2],r[1])
            r.remember=route[2] or route[1].update
            if r.remember then remember=true end
            if #r.dest==0 or #r.dest>16 then return 0 end
        end
        -- Adjacent routes can share a destination and still require different groups.
        for _,r in ipairs(p.routes) do
            if r[6] and not includesGroups((r.head or r).dest,r[6],r[1]) then return 0 end
        end
    elseif p.restore then
        -- Saved frames go back to their own subscriptions. Anything unusual restores item by item.
        local r=p.restore
        if not canPublish(p.lane) or #r.names<1 or #r.names>16 or not p.frames then return 0 end
        dest={}
        local seen={}
        for i,name in ipairs(r.names) do
            dest[i]=call('HGET',C,'n:'..p.lane..':'..name)
            if not dest[i] or seen[dest[i]] then return 0 end
            seen[dest[i]]=true
        end
        if r.pages then
            if leaseHolder()~=r.token then return 0 end
            -- Each saved copy is marked, the first in the calling object. A finished object takes no marks.
            local marked,total=0,0
            for i,m in ipairs(r.pages) do
                local done=call('HGET',idx(1),m[1])
                if done=='+' or not done then
                    if i==1 then return 0 end
                else
                    m.done=done
                    marked=marked+progress(done,m[3])
                    for j=2,#m[3],2 do total=total+m[3][j] end
                end
            end
            -- 3 means an earlier pass restored all of it. Part of it goes item by item.
            if marked>0 then return marked==total and 3 or 0 end
        end
        local due=p.at or now
        for i,frame in ipairs(p.frames) do
            local ex=r.expires[i]
            if ex then
                if ex<=due then return 0 end
                frame[3]=ex-due
            end
        end
    elseif p.fair then
        if not canPublish(p.lane) or p.separate or (not p.validateOnly and not eventState.fairAllowed()) then return 0 end
        local route,types
        route,remember=routing(p.lane,eventState.route)
        types={}
        for _,x in ipairs(p.fair) do
            local first=types[x[1]]
            if first then x.dest,x.groups,x.initial=first.dest,first.groups,first.initial
            else
                types[x[1]]=x
                x.dest,x.groups=recipients(route,x[1],p.lane),{}
                if #x.dest==0 or #x.dest>16 then return 0 end
                for _,gid in ipairs(x.dest) do x.groups[gid]='r' end
                x.initial=encode(x.groups)
            end
            if (p.requiredGroups and not includesGroups(x.dest,p.requiredGroups,p.lane))
                or (x[5] and not includesGroups(x.dest,x[5],p.lane)) then return 0 end
        end
        remember=remember or route.update
    else
        if not canPublish(p.lane) then return err('lane closed to publishing') end
        local route
        route,remember=routing(p.lane,eventState.route)
        dest=recipients(route,p.kind,p.lane)
        remember=remember or route.update
        if p.requiredGroups and not includesGroups(dest,p.requiredGroups,p.lane) then
            return err('required consumer group missing or not subscribed')
        end
        if #dest==0 then return 0 end
    end
    local keys
    if not p.vector or p.vector<1 or p.vector>1000 or p.vector%1~=0 or not ARGV[3] or #ARGV[3]~=16*p.vector then
        return err('invalid ID vector')
    end
    if rawIds then
        -- The unpacker returns a trailing cursor after the fixed-width fields.
        keys={struct.unpack(string.rep('c16',p.vector),ARGV[3])}
        keys[p.vector+1]=nil
        if not p.unique then
            local seen={}
            for i=1,p.vector do
                local key=keys[i]
                if seen[key] then return (p.routes or p.restore) and 0 or err('duplicate ID in batch') end
                seen[key]=true
            end
        end
    else
        keys={}
        local seen={}
        p.ids={}
        for i=1,p.vector do
            local id=textId(string.sub(ARGV[3],16*i-15,16*i))
            p.ids[i]=id
            if seen[id] then return (p.routes or p.restore) and 0 or err('duplicate ID in batch') end
            seen[id]=true
            keys[i]=skey(id)
        end
    end
    local count=#keys
    if p.grace>0 and not p.validateOnly and not p.digestVector then
        return err('missing digest vector')
    end
    if p.digestVector then
        digests=ARGV[#ARGV-(p.mins and 1 or 0)]
        if not digests or #digests~=32*count or not p.frames then
            return err('invalid digest vector')
        end
    end
    if not p.validateOnly or p.frames then
        -- A substring past the end silently truncates. Check frame boundaries before writes.
        local raw=p.mins and ARGV[#ARGV]
        if raw and (p.times or p.separate or #p.frames~=#p.mins or #p.mins~=#p.maxes or #raw~=3*count) then
            return err('invalid schedule vector')
        end
        local lone=p.fair and #p.fair-#p.frames or 0
        local bodies=p.separate and count or #p.frames+lone
        if #ARGV~=3+bodies+(raw and 1 or 0)+(digests and 1 or 0)
            or (p.times and #p.times~=count) then
            return err('invalid frame length')
        end
        local last=0
        for i,frame in ipairs(p.frames) do
            local ttl=frame[3]
            if ttl and (type(ttl)~='number' or ttl<1 or ttl>49999999999999 or ttl%1~=0) then return err('invalid frame TTL') end
            last=last+frame[2]
            if frame[2]<1 or frame[2]>64 or last%1~=0 or last>count then return err('invalid ID frame') end
            if raw then
                local a,b,c=string.byte(raw,3*last-2,3*last)
                if p.maxes[i]-p.mins[i]~=1024*a+4*b+bit.rshift(c,6) then return err('invalid schedule range') end
            end
        end
        if last+lone~=count then return err('invalid ID count') end
    end
    -- The state key is persistent while bodies are live. A refused write leaves the serial unchanged.
    local seq=publicationSeq
    local addPackets=not p.validateOnly and packets(true)
    local function countPackets(extra,timers)
        countExtra('ready',extra)
        countExtra('timers',timers)
        if dueWork then sweep(math.min(128,count)) end
        return 1
    end
    -- A restore marks its slots after its writes.
    local function settle(result)
        local r=p.restore
        if r and r.pages then
            for _,m in ipairs(r.pages) do
                if m.done then progress(m.done,m[3],m[1],m[2]) end
            end
        end
        return result
    end
    if layout and not remember and not p.validateOnly and not p.separate and not eventState.known
        -- Wider routes update ready entries directly and need the read-first path.
        and (not dest or #dest<=16) and #p.frames<=96 and publicationBodies>0
        and redis.acl_check_cmd('HSETEX',S,'FNX','FIELDS',1,'x','x') then
        if seq and #seq<=15 and string.match(seq,'^[1-9]%d*$') then
            local extra,timers=addPackets(dest,ts(tonumber(seq)+1),keys,true)
            if extra then
                -- No intervening counter edits in the guarded write. Persist one absolute update.
                if extra>0 and #seq<14 and #(readyCount or '')<14 and (timers==0 or #(timerCount or '')<14) then
                    local nextSeq,nextReady=tonumber(seq)+1,tonumber(readyCount or 0)+extra
                    if timers==0 then call('HSET',S,'seq',nextSeq,'ready',nextReady)
                    else call('HSET',S,'seq',nextSeq,'ready',nextReady,'timers',tonumber(timerCount or 0)+timers) end
                    if dueWork then sweep(math.min(128,count)) end
                    return settle(1)
                end
                call('HINCRBY',S,'seq',1)
                return settle(countPackets(extra,timers))
            end
            if p.routes then return 0 end
        end
    end
    -- Only a new binary layout proves the state hash (including retained IDs) is empty.
    local fresh=rawIds and not layout and redis.acl_check_cmd('HMGET',S,'x')
    local old=not fresh and call('HMGET',S,unpack(keys))
    for index=1,old and count or 0 do
        if old[index] then
            if p.fair then return {} end
            if p.restore then return 0 end
            if index==1 and old[count] and rawIds and p.validateOnly and not p.frames
                and (not p.routes or p.sizes) then return packets().replay(old,keys) end
            if p.routes or p.separate or not p.frames then return 0 end
            -- Verify intact retries in place. A different layout can still be read-only.
            local first=1
            for i,frame in ipairs(p.frames) do
                local record=old[first]
                if not record then return 0 end
                local key=packets().packetKey(record)
                local f=key and get('P:'..key)
                local last=first+frame[2]-1
                if not f or f.sparse or f.separate or f.lane~=p.lane or f.n~=frame[2]
                    or f.ids~=frameIds(first,last) then
                    if index==1 and old[count] and rawIds and not digests then
                        return packets().replay(old,keys)
                    end
                    return 0
                end
                if f.untilMs and (f.untilMs<=now or tonumber(call('ZSCORE',H,key))~=f.untilMs) then return 0 end
                for j=first,last do
                    local owner=rawIds and f.ref or f.ref..string.format('%02d',j-first)
                    if old[j]~=owner then return 0 end
                end
                if string.byte(f.ref)==35 then
                    if not digests then return 0 end
                    local parent=call('HGET',S,(rawIds and 'packet-reference:' or 'p:')..f.ref)
                    if parent~=key..string.sub(digests,32*first-31,32*last) then return 0 end
                else
                    if f.kind~=p.kind or f.fair or body(i)~=call('HGET',B,key) then return 0 end
                    local scheduled=not p.immediateFrames or i>p.immediateFrames
                    if scheduled and p.times then
                        if f.schedule or f.at==false then return 0 end
                        for j=first,last do
                            if (f.times and f.times[j-first+1] or f.at)~=p.times[j] then return 0 end
                        end
                    else
                        local minimum=scheduled and p.mins and p.mins[i]
                        if f.at~=(minimum or p.at) or f.times then return 0 end
                        if minimum and minimum~=p.maxes[i] then
                            if f.schedule~=string.sub(ARGV[#ARGV],3*first-2,3*last) then return 0 end
                        elseif f.schedule then return 0 end
                    end
                end
                first=last+1
            end
            return 2
        end
    end
    if p.validateOnly then return 1 end
    if p.routes and redis.acl_check_cmd('HSET',C,'x','x') then
        local updates,saved={},{}
        for _,r in ipairs(p.routes) do
            if r.remember and not saved[r[1]] then
                saved[r[1]]=true
                updates[#updates+1]='route:'..r[1]
                updates[#updates+1]=encode(r.remember)
            end
        end
        if #updates>0 then call('HSET',C,unpack(updates)) end
    elseif not p.routes and remember then rememberRoute(p.lane,remember) end
    -- Waking the state is no growing write, so a full server would accept the batch after it.
    if rawIds and not layout then call('HSET',S,'#bin',2) end
    local serial=ts(call('HINCRBY',S,'seq',1))
    wake(B,S,H,nil,publicationBodies)
    return settle(countPackets(addPackets(dest,serial,keys)))
end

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

local ring,tags,from=idx(4),idx(5),'-'
for _=1,100 do
    local head=call('ZRANGEBYLEX',ring,from,'+','LIMIT',0,1)[1]
    if not head then break end
    local gid=string.match(head,'^%d+')
    if call('HEXISTS',C,'g:'..gid)==1 then from='('..gid..'~'
    else
        local old=call('ZRANGEBYLEX',ring,'['..gid..'|','('..gid..'~','LIMIT',0,1000)
        local fields={gid}
        for _,member in ipairs(old) do

    local tag,keys,count=string.sub(member,#gid+2,#gid+17),string.sub(member,#gid+18),1
    if string.byte(keys)~=1 then fields[#fields+1]=gid..'|'..keys
    else
        local found={}
        count=0
        for name in string.gmatch(string.gsub(keys,'\001','\001'..gid..'|'),'[^\001]+') do count=count+1; found[count]=name end
        tag='p'..tag
        local old=call('HMGET',tags,unpack(found))
        for i=1,count do
            if old[i]==tag then fields[#fields+1]=found[i] end
        end
    end

        end
        call('ZREM',ring,unpack(old))
        eventState.bulk('HDEL',tags,fields)
    end
end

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

if op=='e:publish' then
    if not canPublish(p.lane) then return err('lane closed to publishing') end
    if not publishedRoute then publishedRoute,remembered=routing(p.lane,eventState.route) end
    if p.rows then

local reply=(function()
    local rows,ids=p.rows,p.items
    local keys,n,ones=rows.keys,#ids,{}
    local dest=recipients(publishedRoute,rows.type,p.lane)
    if #dest~=1 or escapes or (p.requiredGroups and not includesGroups(dest,p.requiredGroups,p.lane)) then return end
    local fields
    if rawIds then fields={struct.unpack(string.rep('c16',n),ARGV[3])}; fields[n+1]=nil
    else 
    fields={struct.unpack(string.rep('c'..#('s:')+#ids[1],#ids),'s:'..table.concat(ids,'s:'))}
    fields[#ids+1]=nil
 end
    local known=eventState.prior or call('HMGET',S,unpack(fields))
    for i=1,n do
        if known[i] then return end
        ones[i]=1
    end
    if p.validateOnly then return ones end
    local serial=redis.pcall('HINCRBY',S,'seq',1)
    if type(serial)=='table' then return serial end
    rememberRoute(p.lane,remembered or publishedRoute.update)
    wake(B,S,H,nil,publicationBodies)
    local gid,expiry=dest[1],p.ttl and string.format('%.0f',now+p.ttl)
    local stamp=stampMs(now)..':'..ts(serial)
    local count,costs,encoded=string.rep('%04d',n),rows.costs,rows.enc
    for i=1,n do known[i]=i end
    local places={struct.unpack(string.rep('c4',n),string.format(count,unpack(known)))}
    local signatures={struct.unpack(string.rep('c43',n),rows.sigs)}
    local head,queue='!["'..gid..'","'..rows.type..'#',gid..'|2|'
    local plain='",false,'..(expiry or 'false')..',false,"'..stamp
    local packed='",false,'..(expiry or 'false')..',true,"'..stamp
    local bodies,records,entries={},{},{}
    for i=1,n do
        local id,key,place=ids[i],keys[i],places[i]
        local cost=rows.cost or costs[i]
        local a,b=2*i-1,2*i
        bodies[a]=id; bodies[b]=ARGV[3+i]
        records[a]=fields[i]
        records[b]=signatures[i]..head..cost..'#'..key
            ..((encoded==true or encoded and encoded[i]) and packed or plain)..place..compactTail
        entries[a]='0'
        entries[b]=queue..key..'\001'..stamp..place..':'..cost..':'..id
        fair.note(gid,key)
    end
    eventState.bulk('HSET',B,bodies)
    eventState.bulk('HSET',S,records)
    eventState.bulk('ZADD',R,entries)
    if expiry then
        local timers

    timers={struct.unpack(string.rep('c'..#(gid..':')+#ids[1],#ids),gid..':'..table.concat(ids,gid..':'))}
    timers[#ids+1]=nil

        for i=n,1,-1 do timers[2*i]=timers[i]; timers[2*i-1]=expiry end
        eventState.bulk('ZADD',T,timers)
    end
    fair.join()
    sweep(n)
    return ones
end)()
if reply then return reply end
for i,id in ipairs(p.items) do
    local rows=p.rows
    p.items[i]={id,string.sub(rows.sigs,43*i-42,43*i),rows.type..'#'..(rows.cost or rows.costs[i])..'#'..rows.keys[i],
        false,i,false,rows.enc==true or rows.enc and rows.enc[i] or false}
end

    end
    local route,mask,seen,frames,expired,dests,costs,keys={},{},{},{},{},{},{},{}
    local added=0
    local priorRows,priorKeys=eventState.prior
    local items=p.items
    if #items>1 then
        local ids={}
        for i=1,#items do ids[i]=rawIds and skey(items[i][1]) or items[i][1] end
        if rawIds then priorKeys=ids else 
    priorKeys={struct.unpack(string.rep('c'..#('s:')+#ids[1],#ids),'s:'..table.concat(ids,'s:'))}
    priorKeys[#ids+1]=nil
 end
        priorRows=priorRows or call('HMGET',S,unpack(priorKeys))
    end
    local probes,framesToCheck,bytes={},{},0
    local lastOwner,lastExpiry
    local required=p.requiredGroups
    -- Validate the complete request before mutating the queue. Lua errors do not roll back writes.
    for i=1,#items do
        local x=items[i]
        local id,sig,kind=x[1],x[2],x[3]
        -- Every customer has a kind of its own, but they share the recipients of the type.
        local base=kind
        if fair then
            local cost,key,mark=eventState.fairParts(kind)
            costs[i],keys[i]=cost or false,key
            if mark then base=string.sub(kind,1,mark-1) end
        end
        if (required or x[9]) and includesGroups then
            local dest=route[base]
            if not dest then
                dest=recipients(publishedRoute,kind,p.lane)
                if p.requiredGroups and not includesGroups(dest,p.requiredGroups,p.lane) then
                    return err('required consumer group missing or not subscribed')
                end
                if #dest>0 then route[base]=dest end
            end
            if x[9] and not includesGroups(dest,x[9],p.lane) then
                return err('required consumer group missing or not subscribed')
            end
        end
        if seen[id] then return err('duplicate ID in batch') end
        seen[id]=true
        local field=priorKeys and priorKeys[i] or skey(id)
        local prior
        if priorRows then prior=priorRows[i] else prior=call('HGET',S,field) end
        if prior and string.byte(prior)~=64 then
            local h=packets().packetKey(prior) or id
            if h~=lastOwner then
                lastOwner=h
                lastExpiry=tonumber(call('ZSCORE',H,h))
            end
            if lastExpiry and lastExpiry<=now then expired[h]=true; prior=false end
        end
        if prior then
            if string.byte(prior)==64 then
                -- Compare bytes in the SDK only on collision. Recheck the frame ID on retry.
                local key=packets().packetKey(prior)
                if x[8]~=key then
                    local entry=framesToCheck[key]
                    if not entry then
                        local e=get('P:'..key) or get('e:'..id)
                        local data=call('HGET',B,key)
                        -- Bound the SDK's decompressed bytes per verification round.
                        bytes=bytes+bodySize(data,true)
                        if #probes>=64 or (#probes>0 and bytes>16777216) then return {-2,probes} end
                        entry={event=e,times=unpackTimes(e),slots={}}
                        framesToCheck[key]=entry
                        probes[#probes+1]={key,data,entry.slots}
                    end
                    local e=entry.event
                    local slot=packets().packetSlot(entry,prior,field)
                    if not slot or e.lane~=p.lane or (entry.times and entry.times[slot+1] or e.at)~=x[4]
                        or (e.fair and eventState.memberKind(e,slot+1) or e.kind)~=kind then return err('conflicting event ID') end
                    local slots=entry.slots
                    slots[#slots+1]={i,slot}
                end
            elseif string.byte(prior)==35 then
                if packets().packetDigest(prior,field)~=sig then return err('conflicting event ID') end
            elseif string.byte(prior)==126 then
                if digestText(string.sub(prior,2,33))~=sig then return err('conflicting event ID') end
            elseif string.sub(prior,1,43)~=sig then return err('conflicting event ID') end
            mask[i]=0
        else
            local dest=route[base]
            if not dest then
                dest=recipients(publishedRoute,kind,p.lane)
                if #dest==0 then return err('no subscriber for event type') end
                route[base]=dest
            end
            dests[i]=dest
            if x[6] then frames[x[5]]=(frames[x[5]] or 0)+1 end
            added=added+1; mask[i]=1
        end
    end
    if #probes>0 then return {-2,probes,added} end
    if p.validateOnly or added==0 then return mask end
    if p.packed and added<#p.items then return {-1} end
    if #p.items==1 and next(expired) and not (redis.acl_check_cmd('HDEL',S,'x')
        and redis.acl_check_cmd('ZREM',H,'x')) then
        return redis.error_reply('NOPERM history cleanup permissions required')
    end
    if #p.items==1 then
        local invalid=eventKeysError(false,p.ttl)
        if invalid then return invalid end
    end
    local serial=redis.pcall('HINCRBY',S,'seq',1)
    if type(serial)=='table' then return serial end
    rememberRoute(p.lane,remembered or publishedRoute.update)
    wake(B,S,H,nil,publicationBodies)
    serial=ts(serial)
    for h in pairs(expired) do packets().forgetHistory(h) end
    local stored={}
    local bodies,records,entries,timers={},{},{},{}
    local bodyCount,recordCount=0,0
    local commonTtl,dispatched,offset=p.ttl,A,p.vector and 3 or 2
    local lastDue,lastStamp,lastEx,expiry
    for i=1,#items do
        if mask[i]==1 then
            local x=items[i]
            local id,sig,kind,at,ix,pos=x[1],x[2],x[3],x[4],x[5],x[6]
            local dest=dests[i]
            local due=at or now
            if due~=lastDue then lastDue,lastStamp=due,stampMs(due)..':'..serial end
            local key=pos and (p.batch..':'..ix) or id
            if not pos or not stored[key] then
                bodies[bodyCount+1]=key; bodies[bodyCount+2]=ARGV[offset+ix]
                bodyCount=bodyCount+2
                if pos then call('HSET',S,'f:'..key,frames[ix]); stored[key]=true end
            end
            -- Slot 10 overrides the common lifetime, false for none.
            local ttl=x[10]
            if ttl==nil then ttl=commonTtl end
            local ex=ttl and due+ttl or false
            local keyed=dispatched and costs[i]
            local lone=#dest==1 and not pos and (not dispatched or keyed)
            local order=lone and string.format('%s%04d',lastStamp,i) or serial..string.format('%04d',i)
            local e=not lone and {lane=A and not keyed and p.lane or nil,kind=kind,at=at,ex=ex,refs=#dest,body=key,
                pos=pos,grace=p.grace,enc=x[7]}
            if lone then
                local n=recordCount
                recordCount=n+2
                if ex and ex~=lastEx then lastEx,expiry=ex,string.format('%.0f',ex) end
                records[n+1]=priorKeys and priorKeys[i] or skey(id)
                records[n+2],entries[n+2]=compact(dest[1],x,ex and expiry,order,costs[i],keys[i])
                entries[n+1]='0'
                if ex then timers[#timers+1]=expiry; timers[#timers+1]=row(dest[1],id) end
            elseif #dest==1 then
                e.gid=dest[1]; e.id=id; e.attempt=0
                ready(row(e.gid,id),e,e,due,order,sig)
            elseif #dest<=64 then
                share(id,sig,e,dest,due,order)
            else
                call('HSET',S,skey(id),sig,'e:'..id,encode(e))
                for _,gid in ipairs(dest) do
                    ready(row(gid,id),{gid=gid,id=id,attempt=0},e,due,order)
                end
            end
        end
    end
    eventState.bulk('HSET',B,bodies)
    eventState.bulk('HSET',S,records)
    eventState.bulk('ZADD',R,entries)
    eventState.bulk('ZADD',T,timers)
    if fair then fair.join() end
    if added>1 then sweep(added) end
    return mask
end

local gid=firstGroup or call('HGET',C,'n:'..p.lane..':'..p.name)
local raw=firstPolicy or eventState.raw or gid and call('HGET',C,'g:'..gid)
if not raw then return err('unknown consumer group') end
-- Full-range receipts carry their deadline. Only individual ACKs need the retry policy.
local g=op~='e:ack' and (eventState.policy or decode(raw))

local sent={}
local function emit(out,d,e,data)
    sent[e.body]=true
    out[#out+1]={encode({id=d.id,kind=e.kind,at=e.at,ex=e.ex,body=e.body,pos=e.pos,enc=e.enc,attempt=d.attempt,
        receipt=d.receipt,due=d.due,reason=d.reason,failed=d.failed,worker=d.worker}),data}
end
if op=='e:claim' then
    local ok=redis.acl_check_cmd
    if not firstPolicy and ((g.capacity and not ok('HSET',C,'x','x'))
        or (not (ok('HMGET',G,'x') and ok('HSET',G,'x','x')) and #bindings(p.lane)>0)) then
        return redis.error_reply('NOPERM quota permissions required')
    end
    if p.ids then
        local settled=settleBlocks(gid)
        if not settled then return -4 end
        if settled~=p.expected then return settled end
    end
    -- A replayed ACK must never claim a second event.
    if p.previous then
        local token=p.previous
        if string.byte(token,15)==52 and ackShared(token,gid)==1 then
            token=nil
        elseif string.sub(token,15,15)=='8' then
            local root=string.sub(token,1,34)
            local result=settlePacket(gid,root,p.whole or 1,tonumber(string.sub(token,35),16),true)
            if p.whole and result~=p.whole then return -4 end
            if result==0 then return false end
            if result then token=nil end
        end
        if token then
            local k=call('HGET',S,'t:'..token)
            if not k or string.sub(k,1,#k-37)~=gid then return false end
            local id=string.sub(k,-36)
            local d,e=delivery(k,id)
            if not d or d.gid~=gid or d.state~='i' or d.receipt~=token or expire(k,d,e,g) then return false end
            complete(k,d,e,token)
        end
    end
    local sweepLimit,more=math.min(256,math.max(16,p.limit))
    if not firstDue then more=select(2,sweep(sweepLimit)) end
    local open,policy=activePolicy(g,raw)
    if not open or p.limit==0 then return {} end
    local pre=p.fair and gid..'|3|' or prefix(gid,p.scheduled)
    local lo,hi='['..pre,'['..pre..stampMs(now)..'~'
    if more then reclaim(sweepLimit,{pre}) end
    local head=firstDue
    if not head and p.limit==1 and p.layout and not p.fair then
        head=call('ZRANGEBYLEX',R,lo,hi,'LIMIT',0,1)
        if #head==0 then return {} end
    end
    local n=firstLimit or allowance(p.lane,available(g,p.limit))
    if n==0 then
        if needsCredit and (head or call('ZRANGEBYLEX',R,lo,hi,'LIMIT',0,1)[1]
            or (p.fair and call('ZRANGEBYLEX',R,'['..gid..'|2|','('..pre,'LIMIT',0,1)[1])) then
            return shortage()
        end
        return {}
    end

    local out,claimed,bytes={},0,0
    if eventState.partial then out,claimed,bytes=unpack(eventState.partial) end
    local seed,shard,base,tail=p.seed
    -- The odd stride keeps 24-bit prefixes unique within the call. The first two digits name the shard.
    local function token()
        if claimed==0 then return seed end
        if not base then shard,base,tail=string.sub(seed,1,2),tonumber(string.sub(seed,3,8),16),string.sub(seed,9) end
        return string.format('%s%06x%s',shard,(base+claimed*10368889)%16777216,tail)
    end
    local missing,unreadable
    -- The bodies of the next few picks are read along.
    local loaded,largest,span=false,0,1
    local function readBody(key,enc,keys,at)
        if enc and not p.decode then unreadable=true; return nil end
        local data=loaded and loaded[key]
        if not data then
            local last=keys and math.min(#keys,at+span-1,at+math.floor((pageBytes-bytes)/math.max(1,largest))-1)
            if last and last>at then
                local found=call('HMGET',B,unpack(keys,at,last))
                loaded=loaded or {}
                for i=at,last do loaded[keys[i]]=found[i-at+1] end
                data=loaded[key]
            else data=call('HGET',B,key) end
            span=math.min(4,2*span)
        end
        largest=math.max(largest,data and #data or 0)
        -- False is reserved for a body already present in this reply.
        if not data then missing=true; return nil end
        if n>1 then
            bytes=bytes+bodySize(data,enc)
            if bytes>pageBytes and claimed>0 then return nil end
        end
        return data
    end


local units,short
local function fits(cost,spent)
    if not units then units=allowance(p.lane,available(g,999999999)) end
    if spent+cost<=units then return true end
    local borrow=true
    local function covers(q)
        if not q.capacity then return true end
        local start=window(q)
        if q.start~=start then roll(q,start) end
        local need=math.min(cost,tonumber(q.capacity))
        if spare(q.credit or q.slice or q.capacity,q.used,spent+need)-spent>=need then return true end
        if not q.slice or q.exhausted or q.drained then borrow=false end
    end
    local open=covers(g)
    local names,rows=policies(p.lane)
    for i=1,#names do open=covers(decode(rows[i])) and open end
    if open then units=spent+cost; return true end
    if spent==0 and borrow then short=cost end
    return false
end

    local extra=0
    -- Later events only get what an expensive one leaves.
    local function admit(kind)
        if p.fair or not string.find(kind,'#',1,true) then return true end
        local cost=tonumber(string.match(kind,'#(%d+)#'))
        if not fits(cost,claimed+extra) then return false end
        extra=extra+cost-1
        n=math.min(n,math.max(claimed+1,units-extra))
        return true
    end
    local function take(id,key)
        local k=row(gid,id)
        local sigKey=skey(id)
        local sig=call('HGET',S,sigKey)
        if key and sig and string.byte(sig,44)==33 then
            local a=decode(string.sub(sig,45))
            if a[6] and a[1]==gid and (not a[4] or a[4]>now) then
                local data=readBody(id,a[5])
                if not data or not admit(a[2]) then return false end
                out[#out+1]=leaseSingle(k,id,key,sigKey,sig,a,token(),now+g.ackTimeoutMs,data)
                claimed=claimed+1
                return
            end
        end
        local d,e=delivery(k,id,sig)
        if d and d.state=='r' and not expire(k,d,e,g) then
            local data=not sent[e.body] and readBody(e.body,e.enc)
            if data==nil or not admit(e.kind) then return false end
            call('ZREM',R,p.fair and key or d.key)
            d.key=nil; d.state='i'; d.attempt=d.attempt+1; d.worker=p.worker
            d.receipt=token(); d.due=now+g.ackTimeoutMs
            if d~=e and d.attempt==1 and not e.pos and not e.parent and not d.joint then
                out[#out+1]=lease(k,id,gid,e,d.receipt,d.due,data)
            else
                local encoded=encode(d)
                call('HSET',S,field(k,d),encoded,'t:'..d.receipt,k)
                if d==e and not e.pos then out[#out+1]={encoded,data}
                else emit(out,d,e,data) end
                call('ZADD',T,d.due,k)
            end
            claimed=claimed+1
        end
    end

if p.fair then
    -- A function of its own, for Lua's limit of 200 locals.
    return (function()
    local ring,tags=idx(1),idx(2)
    local sub,find=string.sub,string.find
    local moved=eventState.moved or call('ZRANGEBYLEX',R,lo,hi,'LIMIT',0,math.max(256,2*n))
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
                        adds[#adds+1]='0'; adds[#adds+1]=ready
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
                    adds[#adds+1]='0'; adds[#adds+1]=eventState.fairEntry(gid,cost,key,order,id)
                end
            end
        end
        eventState.bulk('ZREM',R,moved)
        eventState.bulk('ZADD',R,adds)
        eventState.join(names,refunds)
        eventState.clock=nil
    end
    local clock=tonumber(eventState.clock or call('HGET',tags,gid)) or 1000000000000
    -- Customers in tag order. Loaded lazily, because a page of n+1 usually fills the claim.
    local size=math.min(n,256)+1
    local page,at,rest={},1,true
    -- Queues read ahead for the page up to known: the first and last row of a customer with any.
    local rows,firsts,ends,known,width,open=nil,nil,nil,0,1,false
    local function waiting()
        if at>#page and rest then
            page=call('ZRANGEBYLEX',ring,#page>0 and '('..page[#page] or '['..gid..'|','('..gid..'}','LIMIT',0,size)
            at,rest,known=1,#page==size,0
        end
        return page[at]
    end
    local touched,heap,spent,turns,served={},{},0,0
    -- What the shortcut served has had its turn.
    if eventState.partial then turns,spent,served=eventState.partial[2],eventState.partial[4],eventState.partial[5] end
    local empties,scanned=0,false
    local function before(a,b) return a.tag<b.tag or (a.tag==b.tag and (a.turn or 0)<(b.turn or 0)) end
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
    -- The rows of c.list up to c.to, then more of the queue if c.want is set.
    local function pull(c)
        local i=c.i+1
        if i>c.to then
            if not c.want then c.entry=nil; return end
            local queue=gid..'|2|'..c.key
            local list=call('ZRANGEBYLEX',R,c.last and '('..c.last or '['..queue..'\001','('..queue..'\002','LIMIT',0,c.want)
            i=1
            c.list,c.to=list,#list
            c.last=list[c.to]
            c.want=c.to==c.want and math.min(256,2*c.want) or nil
        end
        c.i=i
        c.entry=c.list[i]
        return c.entry
    end
    local lastTag,lastNumber
    local stop=false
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
    local deadline=tostring(now+g.ackTimeoutMs)
    local leased='",'..deadline..','..encode(p.worker or false)
    local head='["'..gid..'",'
    while not stop and claimed<n do
        local picks,owners,costs,starts,orders,sigs,counts,ids={},{},{},{},{},{},{},{}
        local list,place,joins
        local planned,had,limited,batch=spent,claimed
        local room=n-claimed
        while #picks<128 and room>0 do
            local c

while true do
    if empties>=1000 and not scanned then
        -- After a mass expiry, thousands of empty queues can precede the ones with work. Find those directly.
        local names,seen,from,live={},{},'['..gid..'|2|',{}
        for _,c in ipairs(touched) do seen[c.key]=true end
        while #names<size do
            local entry=call('ZRANGEBYLEX',R,from,'('..gid..'|3|','LIMIT',0,1)[1]
            if not entry then break end
            local key=sub(entry,#gid+4,find(entry,'\001',1,true)-1)
            if not seen[key] then names[#names+1]=gid..'|'..key end
            from='('..gid..'|2|'..key..'\002'
        end
        for i,tag in ipairs(#names>0 and call('HMGET',tags,unpack(names)) or names) do
            if tag and string.byte(tag)~=112 then live[#live+1]=gid..'|'..tag..sub(names[i],#gid+2) end
        end
        table.sort(live)
        page,at,rest,known,scanned=live,1,false,0,true
    end
    local member=waiting()
    local top=heap[1]
    if not member then c=top; break end
    local text=sub(member,#gid+2,#gid+17)
    if text~=lastTag then lastTag,lastNumber=text,tonumber(text) end
    local tag=lastNumber
    if top and top.tag<tag then c=top; break end
    local last=at
    if at>known and width>1 then
        -- Customers with equal tags are in key order, like their queues, so one read can cover several.
        -- It covers more of them each time, as long as their queues turn out short.
        while last<at+width-1 and page[last+1] and sub(page[last+1],#gid+2,#gid+17)==text do last=last+1 end
    end
    if last>at then
        local limit,queue=2*(last-at+1),gid..'|2|'
        rows=call('ZRANGEBYLEX',R,'['..queue..sub(page[at],#gid+18)..'\001',
            '('..queue..sub(page[last],#gid+18)..'\002','LIMIT',0,limit)
        firsts,ends,known,open={},{},last,false
        local name
        for i=1,#rows do
            local key=sub(rows[i],#queue+1,find(rows[i],'\001',1,true)-1)
            if key==name then ends[key]=i else firsts[key]=i; name=key end
        end
        if #rows==limit then
            -- A full reply says nothing about the customers after its last one, which may have more.
            while known>=at and not firsts[sub(page[known],#gid+18)] do known=known-1 end
            open=name
        end
        width=known==last and math.min(256,4*width) or 1
    end
    local key,new=sub(member,#gid+18)
    local alone=at>known
    if alone or key==open then
        new={member=member,key=key,tag=tag,start=tag,list=rows,i=0,to=0,entry=false,turn=false,unused=0,kept=false,
            last=false,want=math.min(256,math.ceil(n/#page)+1)}
    -- Eight fields fill the table. The others are only set for a few customers.
    else new={member=member,key=key,tag=tag,start=tag,list=rows,i=0,to=0,entry=false} end
    if not alone and firsts[key] then new.i,new.to=firsts[key]-1,ends[key] or firsts[key] end
    if not alone and new.want then new.last=rows[new.to] end
    touched[#touched+1]=new
    at=at+1
    if pull(new) then
        if alone then width=new.want and 1 or math.max(4,width) end
        -- With equal tags, a customer not served yet goes first.
        local turn=served and served[key]
        if turn then new.turn=turn end
        push(new)
        if not turn then c=heap[1]; break end
    else empties=empties+1 end
end

            if not c then stop=true; break end
            local entry=c.entry
            local from=#gid+#c.key+5
            local colon=find(entry,':',from+17,true)
            local cost,count
            if string.byte(entry,-37)==64 then
                cost,count=string.match(entry,'^(%d+)x(%d+)',colon+1)
                cost,count=tonumber(cost),tonumber(count)
                local full=count>room or (p.maxCost and planned+cost>p.maxCost)
                if not full and (g.capacity or #fields>0) then
                    fits(0,planned)
                    full=planned+cost>units
                end
                if full then
                    -- Settle the picks first. The next round starts with this frame.
                    if #picks==0 then
                        stop=not (function()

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

                        end)()
                    end
                    break
                end
                batch=batch or leases()
            else cost=tonumber(sub(entry,colon+1,-38)) end
            -- An event above the limit is delivered alone, or it would block its customer forever.
            if not count and p.maxCost and planned+cost>p.maxCost and planned>0 then limited=true; break end
            if not count and (g.capacity or #fields>0) and not fits(cost,planned) then limited=true; break end
            planned=planned+cost
            room=room-(count or 1)
            local i=#picks+1
            counts[i]=count or false
            picks[i]=entry; owners[i]=c; costs[i]=cost; starts[i]=c.tag
            orders[i]=sub(entry,from,colon-1)
            local id=sub(entry,-36)
            ids[i]=id
            -- Entries next to each other in one read are next to each other in the index.
            if list==c.list and place==c.i-1 then joins=joins or {}; joins[i]=true end
            list,place=c.list,c.i
            sigs[i]=count and 'P:@'..id or skey(id)
            c.tag=c.tag+cost
            turns=turns+1
            if c.i<c.to or c.want then c.turn=turns end
            advance(c)
        end
        if limited and #picks==0 then stop=true end
        local removed,records,timers={},{},{}
        local joined,taker
        local found=#picks>0 and call('HMGET',S,unpack(sigs))
        for i,entry in ipairs(picks) do
            local c,cost,sig=owners[i],costs[i],found[i]
            local id=ids[i]
            local count,full,taken=claimed,false,cost
            -- A single record still has this entry's order. Swap that for the lease without decoding it.
            local from,to
            if sig and string.byte(sig,44)==33 then from,to=find(sig,orders[i],45,true) end
            local expires,enc
            if from and sub(sig,from-2,from-1)==',"' and sub(sig,45,44+#head)==head then
                if sub(sig,from-14,from-3)==',false,false' then expires,enc='false','false'
                else expires,enc=string.match(sub(sig,math.max(45,from-26),from-3),',([^,]+),(%a+)$') end
            end
            if counts[i] then

if not p.decode then unreadable=true; taken,full=0,true
else
    local t,key,size=token(),sub(entry,-37),counts[i]
    local root=sub(t,1,14)..'8'..sub(t,16,34)
    local reply,_,read
    if sig then reply,_,read=packedLease(sig,entry,key,gid,g,#out+1,pageBytes-bytes,size,batch,root,orders[i]) end
    if reply then
        out[#out+1]=reply
        claimed=claimed+size; bytes=bytes+read
    elseif reply==false then taken,full=0,true
    else
        local ops,f=packets(),sig and get('P:'..key,sig)
        if not f or f.lane~=p.lane or not ops.atHead(f,gid,entry) then
            call('ZREM',R,entry)
            taken=0
        elseif claimed>0 and bytes+f.bytes>pageBytes then taken,full=0,true
        elseif not f.sparse and f.ex and f.ex<=now then ops.expirePacket(f,gid); taken=0
        else
            local added=size
            if f.sparse then added=ops.claimSparse(f,gid,g,root,out,size)
            elseif not ops.claimPacket(f,gid,g,root,out,batch) then added=nil end
            if added then
                if added<size then taken=costOf(f,f.groups[gid].last-added,added) end
                claimed=claimed+added; bytes=bytes+f.bytes
            else missing=true; taken,full=0,true end
        end
    end
end

            elseif expires and (expires=='false' or tonumber(expires)>now) then
                local data=readBody(id,enc=='true',ids,i)
                if data then
                    local k,receipt=row(gid,id),token()
                    local rest=#sig-to>2 and sub(sig,to+20) or ']'
                    local record=sub(sig,1,from-3)..',false,"'..receipt..leased..rest
                    local m,j=#records,#timers
                    local r=#removed+1
                    if joins and joins[i] and taker==i-1 then joined=joined or {}; joined[r]=true end
                    removed[r]=entry
                    taker=i
                    records[m+1]=sigs[i]; records[m+2]=record
                    records[m+3]='t:'..receipt; records[m+4]=k
                    timers[j+1]=deadline; timers[j+2]=k
                    out[#out+1]={sub(record,45),data,id}
                    claimed=claimed+1
                else full=true end
            else full=take(id,entry)==false end
            if full then
                stop=true
                for j=i,#picks do
                    owners[j].unused=(owners[j].unused or 0)+costs[j]
                    owners[j].kept=true
                end
                break
            end
            if claimed>count then
                spent=spent+taken
                clock=math.max(clock,starts[i])
                if taken~=cost then c.unused=(c.unused or 0)+cost-taken end
            else
                if not counts[i] then removed[#removed+1]=entry end
                c.unused=(c.unused or 0)+cost
            end
        end
        if batch then flushLeases(batch) end
        if joined and redis.acl_check_cmd('ZREMRANGEBYLEX',R,'-','+') then
            local rest,from={},1
            for i=2,#removed+1 do
                if not joined[i] then
                    if i-from>3 then call('ZREMRANGEBYLEX',R,'['..removed[from],'['..removed[i-1])
                    else for j=from,i-1 do rest[#rest+1]=removed[j] end end
                    from=i
                end
            end
            removed=rest
        end
        eventState.bulk('ZREM',R,removed)
        eventState.bulk('HSET',S,records)
        eventState.bulk('ZADD',T,timers)
        -- Look further if only stale entries used the cost limit.
        if limited and claimed>had then stop=true end
    end
    -- A drained customer keeps its tag until the clock passes it, so it cannot skip the ones that wait.
    local busy=scanned or waiting()
    for _,c in ipairs(touched) do busy=busy or c.entry or c.kept end
    local drops,adds,rows,forget,front={},{},{},{},0
    local drained,seen,value
    for i,c in ipairs(touched) do
        local tag=c.tag-(c.unused or 0)
        local active=c.entry or c.kept
        if not active or tag~=c.start then
            -- The page began with the first customers, so those that all leave their places are one range.
            if front==i-1 and not scanned then front=i else drops[#drops+1]=c.member end
            if active or (busy and tag>clock) then
                if tag~=seen then seen,value=tag,ts(tag) end
                rows[#rows+1]=gid..'|'..c.key; rows[#rows+1]=(active and '' or 'p')..value
                if active then adds[#adds+1]='0'; adds[#adds+1]=gid..'|'..value..c.key
                else
                    drained=drained or {}
                    local group=drained[value] or {}
                    drained[value]=group
                    group[#group+1]=c.key
                end
            else forget[#forget+1]=gid..'|'..c.key end
        end
    end
    local low,high
    if front>3 and redis.acl_check_cmd('ZREMRANGEBYLEX',ring,'-','+') then low,high=touched[1].member,touched[front].member
    else for i=1,front do drops[#drops+1]=touched[i].member end end
    local tagKeys=tags

local vanish=not busy and redis.acl_check_cmd('UNLINK',ring,tagKeys)
    and not call('ZRANGEBYLEX',ring,'-','('..gid..'|','LIMIT',0,1)[1]
    and not call('ZRANGEBYLEX',ring,'['..gid..'~','+','LIMIT',0,1)[1]
if not vanish then
    -- Up to 128 customers with one tag share a member.
    for value,group in pairs(drained or {}) do
        for i=1,#group,128 do
            local keys=table.concat(group,'\001',i,math.min(#group,i+127))
            adds[#adds+1]='0'; adds[#adds+1]=gid..'}'..value..(#group>i and '\001' or '')..keys
        end
    end
    local budget,from,till=busy and 128 or 1000,'['..gid..'}','('..gid..(busy and '}'..string.format('%016.0f',clock+1) or '~')
    local size,more=4
    repeat
        local old=call('ZRANGEBYLEX',ring,from,till,'LIMIT',0,size)
        more=#old==size
        for _,member in ipairs(old) do
            if budget<=0 then more=true; break end
            drops[#drops+1]=member

    local tag,keys,count=string.sub(member,#gid+2,#gid+17),string.sub(member,#gid+18),1
    if string.byte(keys)~=1 then forget[#forget+1]=gid..'|'..keys
    else
        local found={}
        count=0
        for name in string.gmatch(string.gsub(keys,'\001','\001'..gid..'|'),'[^\001]+') do count=count+1; found[count]=name end
        tag='p'..tag
        local old=call('HMGET',tagKeys,unpack(found))
        for i=1,count do
            if old[i]==tag then forget[#forget+1]=found[i] end
        end
    end

            budget=budget-count
            -- Members of many customers are long, so read a few of them at a time.
            from='('..member; size=string.byte(keys)==1 and 4 or 128
        end
    until not more or budget<=0
    if not busy and not more then forget[#forget+1]=gid
    elseif claimed>0 then rows[#rows+1]=gid; rows[#rows+1]='0000000000000000000000000000000000000000000000000'..string.format('%016.0f',clock) end
end


if vanish then call('UNLINK',ring,tagKeys)
else
    if low then call('ZREMRANGEBYLEX',ring,'['..low,'['..high) end
    for i=1,#drops,1000 do call('ZREM',ring,unpack(drops,i,math.min(#drops,i+999))) end
    for i=1,#adds,1000 do call('ZADD',ring,unpack(adds,i,math.min(#adds,i+999))) end
    for i=1,#forget,1000 do call('HDEL',tagKeys,unpack(forget,i,math.min(#forget,i+999))) end
    for i=1,#rows,1000 do call('HSET',tagKeys,unpack(rows,i,math.min(#rows,i+999))) end
end

    if claimed>0 then chargeClaim(gid,g,policy,spent)
    elseif short then return shortage(short)
    elseif unreadable then return err('compressed events require a decoder')
    elseif missing then return err('missing event body') end
    return out
    end)()
end

    -- Retry once if expired records hid a due event.
    local expanded=0
    -- Even a small claim can fit in one packet. Avoid reading a full page of
    -- headers for it. The next pass covers short packets and single events.
    local first=claimed==0 and p.decode and ((rawIds and n>1) or (p.layout and n>=64)) and 0 or 1
    for page=first,2 do
        local limit=page==0 and math.ceil(n/64) or (page==2 and claimed==0) and 64 or n-claimed
        -- Estimate the remaining packets from page zero, then fall back to singles.
        local estimate=page==1 and claimed>0 and claimed>=16*#out and limit>=16
        if estimate then limit=math.ceil(limit*#out/claimed)+1 end
        local full=false
        local candidates=head or call('ZRANGEBYLEX',R,lo,hi,'LIMIT',0,limit)
        head=nil
        if not p.decode then
            local remaining=n-claimed
            for _,key in ipairs(candidates) do
                local packed=string.sub(key,-37,-37)=='@'
                local e
                if packed then e=get('P:'..string.sub(key,-37))
                else
                    local id=string.sub(key,-36)
                    local _,event=delivery(row(gid,id),id)
                    e=event
                end
                local available=packed and packets().availableInPacket(e,gid) or ((not e.ex or e.ex>now) and 1 or 0)
                if available>0 then
                    if e.enc then
                        if claimed>0 then full=true; break end
                        if p.previous then return {} end
                        return err('compressed events require a decoder')
                    end
                    remaining=remaining-available
                    if remaining<=0 then break end
                end
            end
        end
        if full then break end
        local records,batch
        if p.decode and #candidates>1 and #candidates<=32 and string.byte(candidates[1],-37)==64 then
            records=headers(candidates,true)
            if records then batch=leases() end
        end
        for i,key in ipairs(candidates) do
            if claimed>=n then break end
            if string.sub(key,-37,-37)=='@' then
                local body=string.sub(key,-37)
                local raw=firstPacket or records and records[i] or call('HGET',S,'P:'..body)
                firstPacket=nil
                local t=token()
                local root=string.sub(t,1,14)..'8'..string.sub(t,16,34)
                local reply,count,size
                if raw and p.decode and not edits then
                    reply,count,size=packedLease(raw,key,body,gid,g,#out+1,pageBytes-bytes,n-claimed,batch,root)
                end
                if reply==false then full=true; break end
                if reply then
                    out[#out+1]=reply
                    claimed=claimed+count
                    bytes=bytes+size
                else
                    local ops=packets()
                    local f=get('P:'..body,raw,false,gid,p.lane,n-claimed)
                    -- Never issue a second receipt from a stale ready entry.
                    if not f or f.lane~=p.lane or not ops.atHead(f,gid,key) then full=true; break end
                    local mixed=f.schedule or f.times
                    if not f.sparse and not mixed and f.ex and f.ex<=now then
                        local _,moved=ops.expirePacket(f,gid)
                        expanded=expanded+math.max(f.n,moved or 0)
                        if expanded>=256 then break end
                    else
                        local budget=n-claimed
                        local size=f.bytes
                        if not size or size>pageBytes then
                            budget,size=ops.fitPacket(f,gid,budget,pageBytes-bytes,claimed==0)
                        end
                        if not budget then missing=true; full=true; break end
                        if budget==0 or (claimed>0 and bytes+size>pageBytes) then full=true; break end
                        local allDue=not mixed or (f.latest and f.latest<=now and (not f.ex or f.ex>now))
                        if not f.sparse and allDue and f.n<=budget then
                            if not ops.claimPacket(f,gid,g,root,out,batch) then missing=true; full=true; break end
                            claimed=claimed+f.n
                        elseif not f.sparse and not mixed and p.layout and n==p.limit and n>=64 and claimed>0 then
                            full=true
                            break
                        else
                            local added=ops.claimSparse(f,gid,g,root,out,budget)
                            if not added then missing=true; full=true; break end
                            if added==0 then size=0 end
                            claimed=claimed+added
                        end
                        bytes=bytes+size
                    end
                end
            elseif take(string.sub(key,-36),key)==false then full=true; break end
        end
        if batch then flushLeases(batch) end
        if claimed==n or full or #candidates<limit or expanded>=256 or
            (page>0 and claimed>0 and not estimate) then break end
    end
    -- Return earlier leases or a committed ACK even if the next body is missing.
    if claimed>0 then chargeClaim(gid,g,policy,claimed+extra)
    elseif short then return shortage(short)
    elseif missing and not p.previous and not p.ids then return err('missing event body') end
    return out
end
local deadDelivery
if op~='e:claim' and op~='e:ack' then

function deadDelivery(id,raw,record)
    if raw==nil then raw=call('HGET',S,'e:'..id) end
    if raw and string.byte(raw)==64 then return packets().expiredDelivery(raw,gid,id) end
    return delivery(row(gid,id),id,nil,raw,record)
end

end

if op=='e:retire' then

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

if op=='e:dead' then
    local frames={}
    local out,bytes,count={},0,0
    local keys=p.keys
    if not keys then
        sweep(math.max(64,p.limit))
        local pre=gid..'|'
        local from=p.before and '('..pre..ts(p.before[1])..':'..p.before[2] or '['..pre..'~'
        keys=call('ZREVRANGEBYLEX',D,from,'['..pre,'LIMIT',0,p.limit)
    end
    -- Fetch metadata in bounded pages. A packed parent can cover several letters.
    local multi=#keys>1 and redis.acl_check_cmd('HMGET',S,'x')
    local records,offset
    for i,key in ipairs(keys) do
        local id=string.sub(key,-36)
        local d,e
        if multi then
            if not records or i>offset+64 then
                local fields={}
                offset=i-1
                for j=i,math.min(i+63,#keys) do
                    local other=string.sub(keys[j],-36)
                    fields[#fields+1]='e:'..other
                    fields[#fields+1]='d:'..row(gid,other)
                end
                records=call('HMGET',S,unpack(fields))
            end
            local j=(i-offset)*2
            d,e=deadDelivery(id,records[j-1],records[j])
        else d,e=deadDelivery(id) end
        if d and d.gid==gid and d.state=='x' and d.key==key then
            local data,size=false,0
            local seen=e.frame and frames or sent
            if not seen[e.body] then
                if p.peek and (d.bytes or not e.enc) then
                    size=d.bytes or call('HSTRLEN',B,e.body)
                else
                    data=call('HGET',B,e.body)
                    size=bodySize(data,e.enc)
                end
            end
            bytes=bytes+size
            local over=bytes>(p.budget or pageBytes) and (p.budget or #out>0)
            -- A peek names the first letter past the budget, so a merge cannot skip it.
            if over and p.peek then out[#out+1]={key,d.failed,size} end
            if over then break end
            if p.peek then
                seen[e.body]=true
                out[#out+1]={key,d.failed,size}
            elseif e.frame then
                -- One reply per expired frame. Each rank carries the global page offset.
                local f=e.frame
                if data then
                    local ranks={}
                    seen[e.body]=ranks
                    out[#out+1]={encode({kind=f.kind,fair=f.fair,at=f.at,ex=f.ex,ttl=f.ttl,bin=f.bin,
                        map=f.map,times=f.times,timeout=f.timeout}),data,f.ids,f.schedule or false,ranks}
                end
                local ranks=seen[e.body]
                ranks[#ranks+1]=count*64+e.slot-1
            else emit(out,d,e,data) end
            count=count+1
        end
    end
    if p.peek then return #out>0 and encode(out) or '[]' end
    return out
end
if op=='e:ack' or op=='e:fail' then
    local done=eventState.done or 0
    if op=='e:ack' and (#p.ids>1 or rawIds) and #p.ids<=96 and string.byte(p.ids[1],35)==35 then
        local n=settleBlocks(gid,#p.ids==1)
        if n then
            if #p.ids>1 then sweep(math.min(#p.ids,128)) end
            return done+n
        end
    end
    if #p.ids>1 then edits,editCount={},0 end
    local function individual(receipt)
        local k=call('HGET',S,'t:'..receipt)
        if k and string.sub(k,1,1)=='+' then
            if op=='e:ack' and not p.turn and string.sub(k,2,#k-37)==gid then
                local untilMs=call('ZSCORE',H,string.sub(k,-36))
                if not untilMs or tonumber(untilMs)>now then done=done+1 end
            end
        elseif k then
            local d,e=delivery(k,string.sub(k,-36))
            if d and d.gid==gid and d.state=='i' and d.receipt==receipt then
                if not g then g=decode(raw) end
                if not expire(k,d,e,g) then
                    if op=='e:ack' then
                        complete(k,d,e,receipt)
                    else fail(k,d,e,g,p.reasons and p.reasons[receipt] or p.reason,now) end
                    done=done+1
                end
            end
        end
    end
    local pending
    for _,receipt in ipairs(p.ids) do
        if string.sub(receipt,15,15)=='8' then
            local root=string.sub(receipt,1,34)
            local run=string.sub(receipt,35,35)=='#' and tonumber(string.sub(receipt,36))
            if run then
                local result=settlePacket(gid,root,run,0,p.turn,nil,receipt)
                if result then done=done+result
                else for i=1,run do individual(packets().ticket(root,i)) end end
            else
                pending=pending or {}
                local offsets=pending[root] or {}
                offsets[#offsets+1]=tonumber(string.sub(receipt,35),16)
                pending[root]=offsets
            end
        else individual(receipt) end
    end
    if pending then
        for root,offsets in pairs(pending) do
            local ordered=true
            for i,j in ipairs(offsets) do if j~=i-1 then ordered=false; break end end
            local result=settlePacket(gid,root,#offsets,0,p.turn,not ordered and offsets)
            if result then done=done+result
            else for _,j in ipairs(offsets) do individual(packets().ticket(root,j+1)) end end
        end
    end
    if edits then flushSparse(); sweep(math.min(#p.ids,128)) end
    return done
end
if deadOp then
    if #p.ids>1 then edits,editCount={},0 end
    local done,drop=0,{}
    local multi=#p.ids>1 and redis.acl_check_cmd('HMGET',S,'x')
    local pointers,offset
    local function ordinary(id,raw)
        local k=row(gid,id)
        local d,e=deadDelivery(id,raw)
        if not d then
            local sig=call('HGET',S,skey(id))
            local key=sig and packets().packetKey(sig)
            if key then
                local f=get('P:'..key)
                local v=f and f.groups[gid]
                local deadline=v and call('ZSCORE',T,row(f.clock or gid,key))
                if deadline and tonumber(deadline)<=now then
                    packets().expirePacket(f,gid); d,e=deadDelivery(id)
                    -- The packet's other members have records now.
                    pointers=nil
                end
            end
        end
        if d then
            expire(k,d,e,g)
            if d.state=='x' and (op=='e:discard' or not e.ex or e.ex>now) then
                drop[#drop+1]=d.key
                if op=='e:discard' then finish(k,d,e)
                elseif d==e then
                    d.reason=nil;d.failed=nil;d.worker=nil;d.attempt=0
                    ready(k,d,e,now,'redrive')
                else ready(k,{id=id,gid=gid,attempt=0},e,now,'redrive') end
                done=done+1
            end
        end
    end
    local release={}
    for i,id in ipairs(p.ids) do
        if multi and (not pointers or i>offset+128) then
            local fields={}
            offset=i-1
            for j=i,math.min(i+127,#p.ids) do fields[#fields+1]='e:'..p.ids[j] end
            pointers=call('HMGET',S,unpack(fields))
        end
        local raw=pointers and pointers[i-offset]
        if op=='e:discard' and raw and string.byte(raw)==64 then
            if packets().discardExpired(raw,gid,id,drop,release) then done=done+1 end
        else ordinary(id,raw) end
        if #drop==256 then call('ZREM',D,unpack(drop)); drop={} end
        if #release==512 then call('HDEL',S,unpack(release)); release={} end
    end
    if #release>0 then call('HDEL',S,unpack(release)) end
    if #drop>0 then call('ZREM',D,unpack(drop)) end
    if edits then flushSparse() end
    return done
end
return err('unknown event operation')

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

idle(B,S,H)
if p.leaseClock and type(reply)=='table' and #reply>0 then reply[#reply+1]=now end
return reply
end)()