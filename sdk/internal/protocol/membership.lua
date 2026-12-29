local a,b,e,f,c,d=KEYS[1],KEYS[2],ARGV[1],tonumber(ARGV[2]),tonumber(ARGV[3]),redis.call'TIME'local g=d[1]*1e3+math.floor(d[2]/1e3)local d=redis.call('ZREMRANGEBYSCORE',a,'-inf',g)if f==0 then
d=d+redis.call('ZREM',a,e)else
d=d+redis.call('ZADD',a,g+f,e)end
local f=redis.call('ZRANGE',a,-1,-1,'WITHSCORES')[2]if not f then
redis.call('DEL',b)return''end
if d>0 or redis.call('EXISTS',b)==0 then
local a=redis.call('ZRANGE',a,0,-1)table.sort(a)local d,f,e,g={},{},{},redis.call('HMGET',b,unpack(a,1,math.min(#a,c)))for b=1,math.min(#a,c)do
local e,c=a[b],math.floor(c/#a)+(b<=c%#a and 1 or 0)d[e]=c
local a={}for b in string.gmatch(g[b]or'','%d+')do
if#a>=c then
break end
a[#a+1]=b
f[tonumber(b)]=e end
d[b]=a end
for a=0,c-1 do
if not f[a]then
e[#e+1]=a end end
local c,f=1,{}for g,b in ipairs(d)do
local a=a[g]while#b<d[a]do
b[#b+1]=e[c]c=c+1 end
f[2*g-1]=a
f[2*g]=table.concat(b,',')end
redis.call('DEL',b)redis.call('HSET',b,unpack(f))end
redis.call('PEXPIREAT',a,f)redis.call('PEXPIREAT',b,f)return redis.call('HGET',b,e)or''