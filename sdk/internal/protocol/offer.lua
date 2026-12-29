local h,c,a=KEYS[1],KEYS[2],redis.call
if KEYS[3]and a('HGET',KEYS[3],'#gate')~=ARGV[5]then
return-1 end
local g,b,e=ARGV[4],string.byte(ARGV[1])==73,ARGV[2]if e==''then
e=b and string.sub(g,1,36)or string.sub(g,14,49)end
local d=a('HMGET',h,'p',e,'shape','seq','floor','first','bound')if d[1]~=ARGV[1]then
return-1 end
if d[2]then
if string.sub(d[2],1,43)==ARGV[3]then
return 0 end
return redis.error_reply'ERR conflicting event ID'end
local i=a('HLEN',h)if i>=4106 or(d[7]and i>=tonumber(d[7]))then
return-2 end
if not redis.acl_check_cmd('HSET',h,e,'')then
return redis.error_reply'NOPERM HSET required'end
local f
if b then
local a=a'TIME'f=a[1]..string.sub('000000'..a[2],-6,-4)g=f..g else
f=string.sub(g,1,13)end
if f<d[5]then
return-2 end
local b=d[3]if b=='i'or b==f then
local b=a('RPUSH',c,g)a('HSET',h,e,ARGV[3])return b end
local j=d[4]+1
if#b==13 then
local k=redis.acl_check_cmd
if not(k('DEL',c)and k('ZADD',c,0,'x'))then
return redis.error_reply'NOPERM mixed schedule permissions required'end
local j,d=a('LRANGE',c,0,-1),b<=d[6]and f<=d[6]and k('ZPOPMIN',c)a('DEL',c)for e=1,#j,128 do
local d={}for a=e,math.min(e+127,#j)do
d[#d+1]=b
d[#d+1]=(1e8+a)..j[a]end
a('ZADD',c,unpack(d))end
a('ZADD',c,f,(100000001+#j)..g)a('HSET',h,e,ARGV[3],'shape',d and'z'or'Z','seq',100000001+#j)return i end
if j>=1e9 then
return-2 end
if b=='z'or b=='Z'then
a('ZADD',c,f,j..g)if b=='z'and f>d[6]then
a('HSET',h,e,ARGV[3],'seq',j,'shape','Z')else
a('HSET',h,e,ARGV[3],'seq',j)end else
if i*b>=12288 then
return-2 end
local d=f..j..e
if b=='3'then
a('ZADD',c,0,'A'..d,0,'B'..d,0,'C'..d)elseif b=='2'then
a('ZADD',c,0,'A'..d,0,'B'..d)else
local e={}for a=1,tonumber(b)do
e[2*a-1]=0
e[2*a]=string.char(64+a)..d end
a('ZADD',c,unpack(e))end
a('HSET',h,e,ARGV[3]..g,'seq',j)return i+i*b/4 end
return i