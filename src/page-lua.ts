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
