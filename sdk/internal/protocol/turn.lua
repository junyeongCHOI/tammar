
local f,j=KEYS[1],KEYS[2]
local call=redis.call
if KEYS[3] and call('HGET',KEYS[3],'#gate')~=ARGV[5] then return -1 end

local function forgetShared(f,previous,id,history)
    if #history==74 then
        redis.call('HDEL',f,previous,id,'a'..id,'t'..string.sub(history,2,37),'t'..string.sub(history,39,74))
        return
    end
    local keys={previous,id,'a'..id}
    for i=1,#history,37 do keys[#keys+1]='t'..string.sub(history,i+1,i+36) end
    redis.call('HDEL',f,unpack(keys))
end

local previous='t'..ARGV[2]
local balance='~'..ARGV[1]
local a=call('HMGET',f,'@'..ARGV[1],'first','end','left','shape',previous,balance)
if not a[1] then return -1 end
local t=call('TIME')
local now=t[1]..string.sub('000000'..t[2],-6,-4)
if now<a[2] or now>=a[3] then return -3 end
local multi=a[7]
local slot=multi and string.sub(a[1],1,1) or 'A'
local ack=a[6]
if ARGV[2]~='' then
    if not ack or string.sub(ack,1,1)~=slot then return -2 end
    if not redis.acl_check_cmd('HDEL',f,previous) then return redis.error_reply('NOPERM HDEL required') end
end
local open=a[4]~='0' and multi~='0'
if not open then
    if KEYS[3] then return -4 end
    if a[4]=='0' and call('HGET',f,'cap')=='100000000' then return -3 end
end
local shape=a[5]
local row
local history,id,key
if ack and multi then id=string.sub(ack,15,50) end
if (open or id) and not redis.acl_check_cmd('HSET',f,'left','') then
    return redis.error_reply('NOPERM HSET required')
end
if open then
    if multi then
        -- Immediate pointers use publish time only for ordering.
        local mode=string.find(ARGV[1],'|',1,true)+1
        local upper=string.byte(ARGV[1],mode)==49 and now..'~' or '~'
        local ptr=call('ZRANGEBYLEX',j,'['..slot,'['..slot..upper,'LIMIT',0,1)[1]
        if ptr then
            key=string.sub(ptr,-36)
            if id then
                local pair=call('HMGET',f,key,'a'..id)
                row=string.sub(pair[1],44)
                history=pair[2] or ''
            else row=string.sub(call('HGET',f,key),44) end
            call('ZREM',j,ptr)
        end
    elseif shape=='z' then
        local v=call('ZPOPMIN',j)[1]
        if v then row=string.sub(v,10) end
    elseif shape=='Z' then
        local v=call('ZRANGEBYSCORE',j,'-inf',now,'LIMIT',0,1)[1]
        if v then row=string.sub(v,10); call('ZREM',j,v) end
    elseif shape=='i' or shape<=now then row=call('LPOP',j) end
end
if id then
    if not row then history=call('HGET',f,'a'..id) or '' end
    if #history==37*(tonumber(shape)-1) then
        forgetShared(f,previous,id,history)
        history=nil
    elseif not row then
        -- A delete must come first to acknowledge over maxmemory.
        call('HDEL',f,'')
        call('HSET',f,previous,'+'..slot,'a'..id,history..slot..ARGV[2])
    end
elseif ack then call('HDEL',f,previous,string.sub(ack,28,63)) end
if not row then return 0 end
local worker=ARGV[4]
if multi then
    local v=slot..now..key..worker
    if history then
        call('HSET',f,'left',a[4]-1,balance,multi-1,'t'..ARGV[3],v,
             previous,'+'..slot,'a'..id,history..slot..ARGV[2])
    else call('HSET',f,'left',a[4]-1,balance,multi-1,'t'..ARGV[3],v) end
    return now..string.sub(a[1],2)..row
end
call('HSET',f,'left',a[4]-1,'t'..ARGV[3],slot..now..row..worker..string.char(#worker))
return now..a[1]..row
