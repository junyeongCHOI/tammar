
local f,j=KEYS[1],KEYS[2]
local call=redis.call
if KEYS[3] and call('HGET',KEYS[3],'#gate')~=ARGV[5] then return -1 end

local row=ARGV[4]
local immediate=string.byte(ARGV[1])==73
local id=ARGV[2]
if id=='' then id=immediate and string.sub(row,1,36) or string.sub(row,14,49) end
local a=call('HMGET',f,'p',id,'shape','seq','floor','first','bound')
if a[1]~=ARGV[1] then return -1 end
if a[2] then
    if string.sub(a[2],1,43)==ARGV[3] then return 0 end
    return redis.error_reply('ERR conflicting event ID')
end
local size=call('HLEN',f)
if size>=4106 or (a[7] and size>=tonumber(a[7])) then return -2 end
if not redis.acl_check_cmd('HSET',f,id,'') then return redis.error_reply('NOPERM HSET required') end
local at
if immediate then
    local t=call('TIME')
    at=t[1]..string.sub('000000'..t[2],-6,-4)
    row=at..row
else
    at=string.sub(row,1,13)
end
if at<a[5] then return -2 end
local shape=a[3]
if shape=='i' or shape==at then
    local depth=call('RPUSH',j,row)
    call('HSET',f,id,ARGV[3])
    return depth
end
local serial=a[4]+1
-- Promote an initially uniform schedule on the first differing offer.
if #shape==13 then
    local ok=redis.acl_check_cmd
    if not (ok('DEL',j) and ok('ZADD',j,0,'x')) then
        return redis.error_reply('NOPERM mixed schedule permissions required')
    end
    local rows=call('LRANGE',j,0,-1)
    local direct=shape<=a[6] and at<=a[6] and ok('ZPOPMIN',j)
    call('DEL',j)
    for first=1,#rows,128 do
        local fields={}
        for i=first,math.min(first+127,#rows) do
            fields[#fields+1]=shape
            fields[#fields+1]=(100000000+i)..rows[i]
        end
        call('ZADD',j,unpack(fields))
    end
    call('ZADD',j,at,(100000001+#rows)..row)
    call('HSET',f,id,ARGV[3],'shape',direct and 'z' or 'Z','seq',100000001+#rows)
    return size
end
if serial>=1000000000 then return -2 end
if shape=='z' or shape=='Z' then
    call('ZADD',j,at,serial..row)
    if shape=='z' and at>a[6] then call('HSET',f,id,ARGV[3],'seq',serial,'shape','Z')
    else call('HSET',f,id,ARGV[3],'seq',serial) end
else
    if size*shape>=12288 then return -2 end
    local suffix=at..serial..id
    if shape=='3' then call('ZADD',j,0,'A'..suffix,0,'B'..suffix,0,'C'..suffix)
    elseif shape=='2' then call('ZADD',j,0,'A'..suffix,0,'B'..suffix)
    else
        local fields={}
        for i=1,tonumber(shape) do
            fields[2*i-1]=0
            fields[2*i]=string.char(64+i)..suffix
        end
        call('ZADD',j,unpack(fields))
    end
    call('HSET',f,id,ARGV[3]..row,'seq',serial)
    -- Pace publishers by outstanding deliveries, including slow subscribers.
    return size+size*shape/4
end
return size
