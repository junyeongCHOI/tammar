local c,f,b=KEYS[1],KEYS[2],redis.call
if KEYS[3]and b('HGET',KEYS[3],'#gate')~=ARGV[5]then
return-1 end
local g='t'..ARGV[2]local a=b('HMGET',c,ARGV[1],'first','end','left','shape',g)if not a[1]then
return-1 end
local d=b'TIME'local d=d[1]..string.sub('000000'..d[2],-6,-4)if d<a[2]or d>=a[3]then
return-3 end
if ARGV[2]~=''then
if not a[6]then
return-2 end
if not redis.acl_check_cmd('HDEL',c,g)then
return redis.error_reply'NOPERM HDEL required'end end
if a[4]=='0'then
if not a[6]then
return-4 end
b('HDEL',c,g,string.sub(a[6],28,63))return 1 end
if not redis.acl_check_cmd('HSET',c,'left','')then
return redis.error_reply'NOPERM HSET required'end
local e
if a[5]=='z'then
local a=b('ZPOPMIN',f)[1]if a then
e=string.sub(a,10)end elseif a[5]=='Z'then
local a=b('ZRANGEBYSCORE',f,'-inf',d,'LIMIT',0,1)[1]if a then
e=string.sub(a,10)b('ZREM',f,a)end elseif a[5]=='i'or a[5]<=d then
e=b('LPOP',f)end
if a[6]then
b('HDEL',c,g,string.sub(a[6],28,63))end
if not e then
return 0 end
b('HSET',c,'left',a[4]-1,'t'..ARGV[3],'A'..d..e..ARGV[4]..string.char(#ARGV[4]))return d..a[1]..e