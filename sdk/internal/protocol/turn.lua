local b,j,a=KEYS[1],KEYS[2],redis.call
if KEYS[3]and a('HGET',KEYS[3],'#gate')~=ARGV[5]then
return-1 end
local function q(c,d,b,a)if#a==74 then
redis.call('HDEL',c,d,b,'a'..b,'t'..string.sub(a,2,37),'t'..string.sub(a,39,74))return end
local b={d,b,'a'..b}for c=1,#a,37 do
b[#b+1]='t'..string.sub(a,c+1,c+36)end
redis.call('HDEL',c,unpack(b))end
local k,o='t'..ARGV[2],'~'..ARGV[1]local c=a('HMGET',b,'@'..ARGV[1],'first','end','left','shape',k,o)if not c[1]then
return-1 end
local d=a'TIME'local e=d[1]..string.sub('000000'..d[2],-6,-4)if e<c[2]or e>=c[3]then
return-3 end
local i=c[7]local f,l=i and string.sub(c[1],1,1)or'A',c[6]if ARGV[2]~=''then
if not l or string.sub(l,1,1)~=f then
return-2 end
if not redis.acl_check_cmd('HDEL',b,k)then
return redis.error_reply'NOPERM HDEL required'end end
local p=c[4]~='0'and i~='0'if not p then
if KEYS[3]then
return-4 end
if c[4]=='0'and a('HGET',b,'cap')=='100000000'then
return-3 end end
local m=c[5]local d,h,g,n
if l and i then
g=string.sub(l,15,50)end
if(p or g)and not redis.acl_check_cmd('HSET',b,'left','')then
return redis.error_reply'NOPERM HSET required'end
if p then
if i then
local c=string.find(ARGV[1],'|',1,true)+1
local c=string.byte(ARGV[1],c)==49 and e..'~'or'~'local c=a('ZRANGEBYLEX',j,'['..f,'['..f..c,'LIMIT',0,1)[1]if c then
n=string.sub(c,-36)if g then
local a=a('HMGET',b,n,'a'..g)d=string.sub(a[1],44)h=a[2]or''else
d=string.sub(a('HGET',b,n),44)end
a('ZREM',j,c)end elseif m=='z'then
local a=a('ZPOPMIN',j)[1]if a then
d=string.sub(a,10)end elseif m=='Z'then
local b=a('ZRANGEBYSCORE',j,'-inf',e,'LIMIT',0,1)[1]if b then
d=string.sub(b,10)a('ZREM',j,b)end elseif m=='i'or m<=e then
d=a('LPOP',j)end end
if g then
if not d then
h=a('HGET',b,'a'..g)or''end
if#h==37*(tonumber(m)-1)then
q(b,k,g,h)h=nil elseif not d then
a('HDEL',b,'')a('HSET',b,k,'+'..f,'a'..g,h..f..ARGV[2])end elseif l then
a('HDEL',b,k,string.sub(l,28,63))end
if not d then
return 0 end
local j=ARGV[4]if i then
local j=f..e..n..j
if h then
a('HSET',b,'left',c[4]-1,o,i-1,'t'..ARGV[3],j,k,'+'..f,'a'..g,h..f..ARGV[2])else
a('HSET',b,'left',c[4]-1,o,i-1,'t'..ARGV[3],j)end
return e..string.sub(c[1],2)..d end
a('HSET',b,'left',c[4]-1,'t'..ARGV[3],f..e..d..j..string.char(#j))return e..c[1]..d