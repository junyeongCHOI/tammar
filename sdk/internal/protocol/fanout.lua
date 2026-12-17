
local f,j=KEYS[1],KEYS[2]
local call=redis.call
if KEYS[3] and call('HGET',KEYS[3],'#gate')~=ARGV[5] then return -1 end

local previous='t'..ARGV[2]
local a=call('HMGET',f,ARGV[1],'first','end','left','shape',previous)
if not a[1] then return -1 end
local t=call('TIME')
local now=t[1]..string.sub('000000'..t[2],-6,-4)
if now<a[2] or now>=a[3] then return -3 end
if ARGV[2]~='' then
    if not a[6] then return -2 end
    if not redis.acl_check_cmd('HDEL',f,previous) then return redis.error_reply('NOPERM HDEL required') end
end
-- The final ACK needs no credit. Keep the backlog compact until an independent read.
if a[4]=='0' then
    if not a[6] then return -4 end
    call('HDEL',f,previous,string.sub(a[6],28,63))
    return 1
end
if not redis.acl_check_cmd('HSET',f,'left','') then return redis.error_reply('NOPERM HSET required') end
local row
if a[5]=='z' then
    local v=call('ZPOPMIN',j)[1]
    if v then row=string.sub(v,10) end
elseif a[5]=='Z' then
    local v=call('ZRANGEBYSCORE',j,'-inf',now,'LIMIT',0,1)[1]
    if v then row=string.sub(v,10); call('ZREM',j,v) end
elseif a[5]=='i' or a[5]<=now then row=call('LPOP',j) end
if a[6] then call('HDEL',f,previous,string.sub(a[6],28,63)) end
if not row then return 0 end
call('HSET',f,'left',a[4]-1,'t'..ARGV[3],'A'..now..row..ARGV[4]..string.char(#ARGV[4]))
return now..a[1]..row
