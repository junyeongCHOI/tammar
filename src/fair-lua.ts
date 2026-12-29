// A keyed event stores "type#cost#key" as its type, so records, archives and restores carry both.
// Ready entries: gid|2|key\1due:order:cost:id is a customer's own queue. gid|3|due:order:id holds
// scheduled and returned events until a fair claim moves them into those queues.
// A frame holds events of one customer: gid|2|key\1due:order:costxcount:@id. It takes its turn as a whole.
// The ring keeps one tag per customer with work: the cost served so far, times TURN. The lowest tag goes next.
// gid|tag+key has work. gid}tag+key is a drained customer that keeps its tag. gid}tag+\1key\1key... are several, each
// with a tag of at most this one in the hash table.
// Before a clock, to keep the tags in a hash table. Valkey would scan up to 512 values of at most 64 bytes for each customer.
const CLOCK_ZEROS = '0'.repeat(49);
/** How far a cost of 1 moves a customer that is served. A customer that joins moves the next one to join by its cost alone. */
export const TURN = 1000;
/** How many of its own turns a customer that joins can be behind the clock. Without a bound, new customers could wait forever
 * while thousands that always have work are served. */
const TURNS_BEHIND = 4;

// The clock of a subscription is the highest tag served. Its fraction is the tag for the next customer to join, too small
// to change the number, so versions that know the clock alone read it right, and forget both together.
/** The value of a clock from two texts of 16 digits. */
export const clockValue = (clock: string, next: string) => `'${CLOCK_ZEROS}'..${clock}..'.00000'..${next}`;
/** Declare the clock and the tag for the next customer to join. */
export const readClock = (clock: string, next: string, saved: string) =>
  `local ${clock}=tonumber(${saved}) or 1000000000000 local ${next}=math.max(${clock},tonumber(string.sub(${saved} or '',-16)) or 0)`;
/** Set tag for one of the customers that join together at start, and move next for those that join later.
 * A drained customer keeps a higher tag of its own until the clock passes it. */
export const joinRing = (clock: string, start: string, next: string, cost: string, own: string) =>
  `local limit=${clock}+${TURNS_BEHIND * TURN}*${cost} tag=math.min(${start},limit)
  if ${own} and ${own}>${clock} and ${own}>=tag then tag=${own} else ${next}=math.max(${next},math.min(${next}+${cost},limit)) end`;

/** Send any number of arguments. */
export const bulk = (command: string, key: string, args: string) =>
  `for i=1,#${args},1000 do call('${command}',${key},unpack(${args},i,math.min(#${args},i+999))) end`;

export const fairHelpers = String.raw`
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
-- Give each listed customer a place in the ring, behind those that joined before. costs has its first turn.
-- Returned work instead lowers the tag by the unused cost.
function eventState.join(names,costs,refunds)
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
                local c=clocks[gid]
                if not c then
                    local saved=call('HGET',tags,gid)
                    ${readClock('clock', 'start', 'saved')}
                    c={clock=clock,start=start,next=start}
                    clocks[gid]=c
                end
                local key=string.sub(name,#gid+2)
                if old then
                    if parked then old=string.sub(old,2) end
                    drops[#drops+1]=gid..(parked and '}' or '|')..old..key
                    old=tonumber(old)
                end
                local tag
                if refund>0 then
                    tag=(old and not parked and old or math.max(old or 0,c.clock))-${TURN}*refund
                else ${joinRing('c.clock', 'c.start', 'c.next', 'costs[name]', 'old')} end
                if tag~=lastTag then lastTag,value=tag,ts(tag) end
                local n=#adds
                adds[n+1]='0'; adds[n+2]=gid..'|'..value..key
                n=#rows
                rows[n+1]=name; rows[n+2]=value
            end
        end
    end
    for gid,c in pairs(clocks) do
        rows[#rows+1]=gid; rows[#rows+1]=${clockValue('ts(c.clock)', 'ts(c.next)')}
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
`;

/** Add the customers of the drained ring member to names, if they have no higher tag by now. count is how many it lists. */
const parked = (names: string, tags: string) => String.raw`
    local tag,keys,count=string.sub(member,#gid+2,#gid+17),string.sub(member,#gid+18),1
    if string.byte(keys)~=1 then ${names}[#${names}+1]=gid..'|'..keys
    else
        local found={}
        count=0
        for name in string.gmatch(string.gsub(keys,'\001','\001'..gid..'|'),'[^\001]+') do count=count+1; found[count]=name end
        tag='p'..tag
        local old=call('HMGET',${tags},unpack(found))
        for i=1,count do
            if old[i] and string.byte(old[i])==112 and old[i]<=tag then ${names}[#${names}+1]=found[i] end
        end
    end
`;

/** Set group to that of the drained customers whose tags are about as far from the clock. */
export const groupOf = (tag: string) => `local _,far=math.frexp(${tag}-clock)
  group=drained[far]
  if not group then group={tag=${tag},value=value} drained[far]=group
  elseif group.tag<${tag} then group.tag,group.value=${tag},value end`;

// Plan the ring after a claim. The members from low to high leave it, like drops. The drained customers keep their tags
// until the clock passes them, in groups that it passes at about the same time. With no work left in any subscription,
// the tags and the ring vanish at once.
export const ringPlan = String.raw`
local vanish=not busy and redis.acl_check_cmd('UNLINK',ring,tagKeys)
    and not call('ZRANGEBYLEX',ring,'-','('..gid..'|','LIMIT',0,1)[1]
    and not call('ZRANGEBYLEX',ring,'['..gid..'~','+','LIMIT',0,1)[1]
if not vanish then
    -- Up to 128 customers share a member with the highest of their tags.
    for _,group in pairs(drained or {}) do
        for i=1,#group,128 do
            local keys=table.concat(group,'\001',i,math.min(#group,i+127))
            adds[#adds+1]='0'; adds[#adds+1]=gid..'}'..group.value..(#group>1 and '\001' or '')..keys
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
            ${parked('forget', 'tagKeys')}
            budget=budget-count
            -- Members of many customers are long, so read a few of them at a time.
            from='('..member; size=string.byte(keys)==1 and 4 or 128
        end
    until not more or budget<=0
    if not busy and not more then forget[#forget+1]=gid
    elseif claimed>0 then rows[#rows+1]=gid; rows[#rows+1]='${CLOCK_ZEROS}'..string.format('%016.0f',clock)..string.sub(eventState.clock or '',66) end
end
`;
export const ringWrite = String.raw`
if vanish then call('UNLINK',ring,tagKeys)
else
    if low then call('ZREMRANGEBYLEX',ring,'['..low,'['..high) end
    ${bulk('ZREM', 'ring', 'drops')}
    ${bulk('ZADD', 'ring', 'adds')}
    ${bulk('HDEL', 'tagKeys', 'forget')}
    ${bulk('HSET', 'tagKeys', 'rows')}
end
`;

export const fairPublish = String.raw`
local fair
if p.fair and not p.validateOnly and (op=='e:publish' or op=='e:pack') then
    if not eventState.fairAllowed() then return redis.error_reply('NOPERM fair ring permissions required') end
    local names,costs={},{}
    fair={}
    local count=0
    function fair.note(gid,key,cost)
        local name=gid..'|'..key
        if not names[name] then count=count+1; names[name]=gid; names[count]=name; costs[name]=cost end
    end
    -- Pass a cost, or false for none, and a key that are known already.
    function fair.entry(gid,kind,at,order,id,cost,key)
        if cost==nil then cost,key=eventState.fairParts(kind) end
        if not cost then return prefix(gid,at)..order..':'..id end
        if at then return gid..'|3|'..order..':'..id end
        fair.note(gid,key,cost)
        return eventState.fairEntry(gid,cost,key,order,id)
    end
    function fair.join() eventState.join(names,costs) end
end
`;

// Parts of the claim below, used once each. As functions they would capture some 25 locals on every call.
// Set c to the next customer. Its queue can be empty after an expiry or an archive.
const nextCustomer = String.raw`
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
`;

// Claim a frame whose size fits. Sets the cost taken, and full once the claim must end.
const wholeFrame = String.raw`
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
`;

// Take the events of a frame that still fit. Returns false once the claim is full.
const partFrame = String.raw`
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
    c.tag=c.tag+${TURN}*cost
end
if v.key then c.entry=v.key; return added==0 and v.key~=entry end
advance(c)
return true
`;

// Runs inside a claim, after its quota allowance and before any record is read.
export const fairClaim = String.raw`
if p.fair then
    -- A function of its own, for Lua's limit of 200 locals.
    return (function()
    local ring,tags=idx(1),idx(2)
    local sub,find=string.sub,string.find
    local moved=eventState.moved or call('ZRANGEBYLEX',R,lo,hi,'LIMIT',0,math.max(256,2*n))
    if #moved>0 then
        local names,costs,refunds,adds={},{},{},{}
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
                        if not names[name] then
                            names[name]=gid; names[#names+1]=name
                            costs[name]=tonumber(string.match(ready,'(%d+)x%d+:@[^@]*$'))
                        end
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
                    if not names[name] then names[name]=gid; names[#names+1]=name; costs[name]=tonumber(cost) end
                    if string.byte(order,18)==114 then refunds[name]=(refunds[name] or 0)+tonumber(cost) end
                    adds[#adds+1]='0'; adds[#adds+1]=eventState.fairEntry(gid,cost,key,order,id)
                end
            end
        end
        eventState.bulk('ZREM',R,moved)
        eventState.bulk('ZADD',R,adds)
        eventState.join(names,costs,refunds)
        eventState.clock=nil
    end
    eventState.clock=eventState.clock or call('HGET',tags,gid)
    local clock=tonumber(eventState.clock) or 1000000000000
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
            ${nextCustomer}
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
                            ${partFrame}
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
            c.tag=c.tag+${TURN}*cost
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
                ${wholeFrame}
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
        local tag=c.tag-${TURN}*(c.unused or 0)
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
                    local group
                    ${groupOf('tag')}
                    group[#group+1]=c.key
                end
            else forget[#forget+1]=gid..'|'..c.key end
        end
    end
    local low,high
    if front>3 and redis.acl_check_cmd('ZREMRANGEBYLEX',ring,'-','+') then low,high=touched[1].member,touched[front].member
    else for i=1,front do drops[#drops+1]=touched[i].member end end
    local tagKeys=tags
    ${ringPlan}
    ${ringWrite}
    if claimed>0 then chargeClaim(gid,g,policy,spent)
    elseif short then return shortage(short)
    elseif unreadable then return err('compressed events require a decoder')
    elseif missing then return err('missing event body') end
    return out
    end)()
end
`;

// Deleting a subscription can leave tags behind. Drop those of any subscription that is gone.
export const fairForget = String.raw`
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
            ${parked('fields', 'tags')}
        end
        call('ZREM',ring,unpack(old))
        eventState.bulk('HDEL',tags,fields)
    end
end
`;
