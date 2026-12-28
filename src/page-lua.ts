import { EVENT_PAGE_BYTES } from './events.js';
import { ringTurn } from './fair-lua.js';

export const sizes = String.raw`
local pageBytes=${EVENT_PAGE_BYTES}
local function bodySize(data,enc)
    if not enc then return #data end
    local a,b,c,d=string.byte(data,11,14)
    return math.max(#data,((a*256+b)*256+c)*256+d)
end
`;

export const bulk = String.raw`
function eventState.bulk(command,key,args)
    for i=1,#args,2048 do call(command,key,unpack(args,i,math.min(#args,i+2047))) end
end
`;

/** Drop the single events ids from the history, with their records, the keys, and every receipt those kept. */
export const forgetSingles = (bulk: string) => String.raw`
    local fields={}
    for i,record in ipairs(call('HMGET',S,unpack(keys))) do
        fields[#fields+1]=keys[i]
        if record then
            for j=string.byte(record)==126 and 34 or 44,#record,36 do fields[#fields+1]='t:'..string.sub(record,j,j+35) end
        end
    end
    ${bulk}('HDEL',S,fields)
    call('ZREM',H,unpack(ids))
`;

/** Put the prefix before each of the values and store them as out. All have the same length, up to 2,048 of them. */
export const prefixed = (out: string, prefix: string, values: string) => String.raw`
    ${out}={struct.unpack(string.rep('c'..#(${prefix})+#${values}[1],#${values}),${prefix}..table.concat(${values},${prefix}))}
    ${out}[#${values}+1]=nil
`;

// What a claim has gathered, its receipts and its bodies.
export const claimPage = String.raw`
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
`;

// Settles the live leases of single records together. The other receipts are left in eventState.rest.
const ackSingles = String.raw`
    local all,own,width,rest,done=p.ids,gid..':',#gid+37,{},0
    local ending,after,live,grace='',0
    for from=1,#all,512 do
        local receipts,marks,owners,events,count={},{},{},{},0
        for i=from,math.min(#all,from+511) do
            local receipt=all[i]
            if #receipt==36 and byte(receipt,15)==52 then count=count+1; receipts[count]=receipt
            else rest[#rest+1]=receipt end
        end
        if count>0 then
            local names
            ${prefixed('names', "'t:'", 'receipts')}
            local found=call('HMGET',S,unpack(names))
            local held=0
            for i=1,count do
                local k=found[i]
                if k and #k==width and sub(k,1,#own)==own then
                    held=held+1
                    receipts[held]=receipts[i]; marks[held]=names[i]; owners[held]=k; events[held]=sub(k,-36)
                elseif k then rest[#rest+1]=receipts[i] end
            end
            count=held
        end
        if count>0 then
            local fields=skeys(events)
            local found,settled=call('HMGET',S,unpack(fields))
            if grace~=false then ${prefixed('settled', "'+'", 'owners')} end
            local gone,kept,signed,timers,ids,history,seen,n,h={},{},{},{},{},{},{},0,0
            for i=1,count do
                local receipt,record=receipts[i],found[i]
                -- [..., false, receipt, deadline, worker, grace]. Leases of one read differ only in the receipt.
                if record and (sub(record,after)~=ending or sub(record,after-36,after-1)~=receipt) then
                    local _,at=string.find(record,',false,"'..receipt..'"',45,true)
                    ending=at and byte(record,44)==33 and sub(record,at) or ''
                    after=-#ending
                    live=(tonumber(string.match(ending,'^",(%d+),')) or 0)>now
                    grace=string.match(ending,',(%d+)%]$') or false
                    grace=grace and string.format('%.0f',now+grace)
                end
                if record and live and not seen[receipt] then
                    seen[receipt]=true
                    n=n+1
                    local id=events[i]
                    ids[n]=id; timers[n]=owners[i]
                    if grace then
                        h=h+1
                        history[2*h-1]=grace; history[2*h]=id
                        signed[2*h-1]=sub(record,1,43); signed[2*h]=receipt
                        kept[4*h-3]=fields[i]; kept[4*h-2]=''; kept[4*h-1]=marks[i]
                        kept[4*h]=settled and settled[i] or '+'..owners[i]
                    else gone[#gone+1]=fields[i]; gone[#gone+1]=marks[i] end
                else rest[#rest+1]=receipt end
            end
            if h>0 then
                -- A settled record keeps its signature and its receipt.
                signed={struct.unpack(string.rep('c79',h),table.concat(signed))}
                for i=1,h do kept[4*i-2]=signed[i] end
            end
            if n>0 then
                bulk('ZADD',H,history)
                bulk('HSET',S,kept)
                bulk('HDEL',S,gone)
                bulk('ZREM',T,timers)
                bulk('HDEL',B,ids)
                done=done+n
                freed=true
            end
        end
    end
    if #rest>0 then eventState.done,eventState.rest=done,rest; return end
    forgetDue(math.min(#p.ids,128))
    return done
`;

// Serves each customer once, in the order of the ring, as long as no customer is due a second turn.
const claimSingles = String.raw`
    local find,rep=string.find,string.rep
    clock=tonumber(clock) or 1000000000000
    local picks,keys,costs,tags,deep,joined,ids={},{},{},{},{},{},{}
    local at,known,r,width,limit,total,limited=1,1,1,rows[2] and 1 or 4,math.min(256,math.ceil(n/#page)+1),0
    local text,bound=sub(page[1],#gid+2,skip)
    local tag=tonumber(text)
    local numbers,maxCost,count={},p.maxCost,0
    local cut=find(rows[1],'\001',1,true)
    local head=sub(rows[1],#ready,cut-1)
    -- Leave the page to the full script from here on.
    local more=false
    while count<n do
        local member=page[at]
        if not member then
            if #page==size then
                page=call('ZRANGEBYLEX',ring,'('..page[size],'('..gid..'}','LIMIT',0,size)
                at,known=1,0
                member=page[1]
            end
            -- Everyone had a turn. Those with more work take another in the full script.
            if not member then more=next(deep)~=nil; break end
        end
        if at>known then
            local value=sub(member,#gid+2,skip)
            if value~=text then text,tag=value,tonumber(value) end
        end
        if bound and tag>bound then more=true; break end
        local key=sub(member,skip+1)
        if at>known then
            -- Customers with equal tags are in key order, like their queues, so one read covers several.
            local last,to=at,at+math.min(width,n-count)-1
            while last<to and page[last+1] and sub(page[last+1],#gid+2,skip)==text do last=last+1 end
            limit=2*(last-at+1)
            rows=call('ZRANGEBYLEX',R,ready..key..'\001','('..gid..'|2|'..sub(page[last],skip+1)..'\002','LIMIT',0,limit)
            known,r,width=last,1,4*width
            cut=rows[1] and find(rows[1],'\001',1,true)
            head=cut and sub(rows[1],#ready,cut-1)
        end
        local start=r
        while head and head~=key do
            r=r+1
            cut=rows[r] and find(rows[r],'\001',1,true)
            head=cut and sub(rows[r],#ready,cut-1)
        end
        local entry=rows[r]
        if entry and byte(entry,-37)==64 then more=true; break end
        local after=entry and rows[r+1]
        if not after and #rows==limit and start>1 then
            -- The reply ended before this customer's queue did.
            known,width=at-1,1
        elseif not entry then more=true; break
        else
            local colon=find(entry,':',cut+18,true)
            local digits=sub(entry,colon+1,-38)
            local cost=numbers[digits]
            if not cost then cost=tonumber(digits); numbers[digits]=cost end
            if maxCost and total+cost>maxCost and total>0 then limited=true; break end
            total=total+cost
            local i=count+1
            count=i
            picks[i]=entry; keys[i]=key; costs[i]=cost; tags[i]=tag; ids[i]=sub(entry,-36)
            joined[i]=r>1 and start==r
            r=r+1; at=at+1
            cut=after and find(after,'\001',1,true)
            head=cut and sub(after,#ready,cut-1)
            if head==key then
                deep[i]=true
                bound=math.min(bound or tag+cost,tag+cost)
            end
        end
    end
    local k=count
    if k==0 then return end
    local fields=skeys(ids)
    local found=call('HMGET',S,unpack(fields))
    if not permitted() or not forgetDue(math.min(256,math.max(16,n))) then return end
    -- The odd stride keeps 24-bit prefixes unique within the call. The first two digits name the shard.
    local seed=p.seed
    local base,starts=tonumber(sub(seed,3,8),16),{}
    for i=1,k do starts[i]=(base+(i-1)*10368889)%16777216 end
    local receipts={struct.unpack(rep('c38',k),string.format(rep('t:'..sub(seed,1,2)..'%06x'..sub(seed,9),k),unpack(starts)))}
    local owners
    ${prefixed('owners', "gid..':'", 'ids')}
    local deadline=tostring(now+decode(eventState.raw).ackTimeoutMs)
    local leased='",'..deadline..','..encode(p.worker or false)
    local out,records,timers={},{},{}
    local bodies,from,bytes,largest,claimed={},1,0,1,0
    local tail,state,enc='"]',' '
    for i=1,k do
        local record=found[i]
        -- [group, type, time, expiry, codec flag, order, false, false, false, grace], ready if it has an order.
        if not record then more=true; break end
        if sub(record,-#tail)~=tail then tail=string.match(record,'",false,false,false,%d+%]$') or '"]' end
        local stop=#record-#tail-37
        if sub(record,stop-#state+1,stop)~=state then
            local expires,flag
            state,expires,flag=string.match(sub(record,stop-21,stop),'(,([^,]+),(%a+),")$')
            enc=flag=='true'
            if not (enc or flag=='false') or expires~='false' and (tonumber(expires) or 0)<=now then more=true; break end
        end
        if byte(record,44)~=33 then more=true; break end
        if i>=from then
            -- Read a few bodies ahead. More could take far too much memory, as their sizes are unknown.
            local last=math.min(k,i+3,i+math.max(0,math.floor((pageBytes-bytes)/largest)-1))
            bodies=call('HMGET',B,unpack(ids,i,last))
            for j=last-i+1,1,-1 do bodies[j+i-1]=bodies[j] end
            from=last+1
        end
        local data=bodies[i]
        if not data then more=true; break end
        local length=#data
        if length>largest then largest=length end
        bytes=bytes+(enc and bodySize(data,enc) or length)
        if bytes>pageBytes and i>1 then break end
        local receipt=receipts[i]
        record=sub(record,1,stop-2)..',false,"'..sub(receipt,3)..leased..(#tail>2 and sub(tail,20) or ']')
        local m=4*i
        records[m-3]=fields[i]; records[m-2]=record; records[m-1]=receipt; records[m]=owners[i]
        timers[2*i-1]=deadline; timers[2*i]=owners[i]
        out[i]={sub(record,45),data,ids[i]}
        claimed=i
    end
    if claimed==0 then return end
    if claimed<k then limited=true end
    local removed,first={},1
    for i=2,claimed+1 do
        if i>claimed or not joined[i] then
            if i-first>3 then call('ZREMRANGEBYLEX',R,'['..picks[first],'['..picks[i-1])
            else for j=first,i-1 do removed[#removed+1]=picks[j] end end
            first=i
        end
    end
    bulk('ZREM',R,removed)
    bulk('HSET',S,records)
    bulk('ZADD',T,timers)
    clock=math.max(clock,tags[claimed])
    local busy=limited or more or next(deep) or page[at]
        or (#page==size and call('ZRANGEBYLEX',ring,'('..page[size],'('..gid..'}','LIMIT',0,1)[1])
    local drained,drops,adds,rows,forget={},{},{},{},{}
    local spent,set,last,value,parked,group,size=0,0
    for i=1,claimed do
        local cost,key=costs[i],keys[i]
        local place=tags[i]+cost
        if place~=last then
            last,value=place,string.format('%016.0f',place)
            parked,group=busy and place>clock and 'p'..value,drained[value]
            size=group and #group
        end
        local name=gid..'|'..key
        spent=spent+cost
        if deep[i] then
            rows[set+1]=name; rows[set+2]=value; set=set+2
            adds[#adds+1]='0'; adds[#adds+1]=gid..'|'..value..key
        elseif parked then
            if not group then group,size={},0; drained[value]=group end
            rows[set+1]=name; rows[set+2]=parked; set=set+2
            size=size+1; group[size]=key
        else forget[#forget+1]=name end
    end
    local function member(i) return gid..'|'..string.format('%016.0f',tags[i])..keys[i] end
    local low,high=member(1),member(claimed)
    ${ringTurn}
    eventState.ahead=nil
    if more then
        local served={}
        for i=1,claimed do served[keys[i]]=i end
        eventState.partial={out,claimed,bytes,spent,served}
        return
    end
    return out
`;

// Pages of single events need no limits, frames or retries, so they run before those helpers are built.
// The full script goes on with whatever else turns up.
export const singlePages = String.raw`
if (op=='e:claim' and p.fair and p.decode and p.limit>0 and not p.previous and not p.ids
    or op=='e:ack' and #p.ids>1 and string.byte(p.ids[1],15)==52)
    and not p.rev and not p.ticket and not p.blocked and not p.coalesced
    and (not p.layout or call('HGET',G,'#gate')==p.layout) then
    singleRoute=call('HGET',F,'p')
    local layout=redis.pcall('HGET',S,'#bin')
    local gid,n,reply=call('HGET',C,'n:'..p.lane..':'..p.name),p.limit
    local sub,byte=string.sub,string.byte
    -- The full script takes over whatever was read here. It builds many helpers, so leave before building any.
    repeat
        if singleRoute or not gid or (layout and layout~='2') then break end
        eventState.gid,eventState.layout=gid,layout
        local due=call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,n and math.min(256,math.max(16,n)) or 1)
        if n then eventState.due=due end
        if due[1] then break end
        local ring,ready,skip,size,clock,page,rows=idx(1),'['..gid..'|2|',#gid+17
        if n then
            local raw=call('HGET',C,'g:'..gid)
            eventState.raw=raw
            if not raw or string.find(raw,'paused":true',1,true) or not string.find(raw,'capacity":false',1,true) then break end
            due=gid..'|3|'
            eventState.moved=call('ZRANGEBYLEX',R,'['..due,'['..due..'000'..now..'~','LIMIT',0,math.max(256,2*n))
            if eventState.moved[1] then break end
            clock=call('HGET',idx(2),gid)
            size=math.min(n,256)+1
            page=call('ZRANGEBYLEX',ring,'['..gid..'|','('..gid..'}','LIMIT',0,size)
            if not page[1] then break end
            rows=call('ZRANGEBYLEX',R,ready..sub(page[1],skip+1)..'\001','('..gid..'|2|'..sub(page[1],skip+1)..'\002',
                'LIMIT',0,math.min(256,math.ceil(n/#page)+1))
            eventState.ahead={clock=clock,page=page,list=rows}
            -- A few customers with long queues take many turns.
            if not rows[1] or byte(rows[1],-37)==64 or (rows[2] and #page<=n/2)
                or (call('HGET',G,'l'..p.lane) or '[]')~='[]' then break end
        end
        reply=(function()
            ${bulk}
            local bulk=eventState.bulk
            local ok=redis.acl_check_cmd
            local function permitted()
                return ok('HMGET',S,'x') and ok('ZREMRANGEBYLEX',R,'-','+') and eventState.canSettle(ok,true)
                    and (not A or eventState.canDispatch(ok))
            end
            local function skeys(ids)
                local out={}
                if not layout then ${prefixed('out', "'s:'", 'ids')}; return out end
                for i=1,#ids do out[i]=eventState.rawId(ids[i]) end
                return out
            end
            -- Frames wait for the sweep of a call that handles frames, unless they fill the page.
            local function forgetDue(limit)
                local due,old=call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,limit),{}
                for _,id in ipairs(due) do if byte(id)~=64 then old[#old+1]=id end end
                if #old>0 then
                    local ids,keys=old,skeys(old)
                    ${forgetSingles('bulk')}
                    freed=true
                end
                return #old>0 or #due<limit
            end
            if not n then
                if not permitted() then return end
                ${ackSingles}
            end
            ${sizes}
            ${claimSingles}
        end)()
    until true
    if reply then
        idle(B,S,H)
        if p.leaseClock and p.limit then reply[#reply+1]=now end
        return reply
    end
end
`;
