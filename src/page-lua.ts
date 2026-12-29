import { EVENT_PAGE_BYTES } from './events.js';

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

// The ACK of a page of single events runs before the helpers for frames and limits are built.
// The full script goes on with whatever else turns up.
export const singlePages = String.raw`
if op=='e:ack' and #p.ids>1 and string.byte(p.ids[1],15)==52
    and not p.rev and not p.ticket and not p.blocked and not p.coalesced
    and (not p.layout or call('HGET',G,'#gate')==p.layout) then
    singleRoute=call('HGET',F,'p')
    local layout=redis.pcall('HGET',S,'#bin')
    local gid,reply=call('HGET',C,'n:'..p.lane..':'..p.name)
    local sub,byte=string.sub,string.byte
    if not singleRoute and gid and (not layout or layout=='2') then
        eventState.gid,eventState.layout=gid,layout
        if not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1] then reply=(function()
            ${bulk}
            local bulk=eventState.bulk
            local ok=redis.acl_check_cmd
            if not (ok('HMGET',S,'x') and ok('ZREMRANGEBYLEX',R,'-','+') and eventState.canSettle(ok,true)
                and (not A or eventState.canDispatch(ok))) then return end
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
            ${ackSingles}
        end)() end
    end
    if reply then
        idle(B,S,H)
        return reply
    end
end
`;
