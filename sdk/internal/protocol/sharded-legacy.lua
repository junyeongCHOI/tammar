local f,a,b,m,h=ARGV[1],cjson.decode(ARGV[2]),redis.call,cjson.encode,cjson.decode
local c=b'TIME'local c=c[1]*1e3+math.floor(c[2]/1e3)local H,I
if f=='l:tick'and not a.rev and not a.ticket and not a.blocked and(not a.layout or b('HGET',KEYS[5],'#gate')==a.layout)then
H=b('ZRANGEBYSCORE',KEYS[11],'-inf',c,'LIMIT',0,a.limit)I=b('ZRANGEBYSCORE',KEYS[13],'-inf',c,'LIMIT',0,a.limit)if#H==0 and#I==0 then
return 0 end end
local p,A,d,B,g,j,C,s,d,e,n,k,i,d=unpack(KEYS)local d,r=KEYS[#KEYS-1],KEYS[#KEYS]local L
local o,y=a.dispatch and KEYS[#KEYS-2],false
local u,M
local N,l={}if l==nil and f~='e:publish'and f~='e:pack'and f~='l:put'and f~='e:restore'and f~='e:prime'then
redis.pcall('HDEL',p,'')end
local function T(b)return ARGV[(a.vector and 3 or 2)+b]end
local function q(a)return KEYS[14+a]end
return(function()local function U(c,d,e,a,f)if(f or b('HLEN',c))>0 then
return end
b('PERSIST',d)b('PERSIST',e)if a then
b('PERSIST',a)end end
local function O(e,f,d,c)if not y or b('HLEN',e)>0 then
return end
if e==A then
if redis.pcall('ZCARD',C)~=0 or redis.pcall('ZCARD',B)~=0 or redis.pcall('ZCARD',s)~=0 then
return end
if o then
b('DEL',o)end end
if b('ZCARD',d)>0 then
if not a.persist then
local a=b('ZREVRANGE',d,0,0,'WITHSCORES')[2]b('PEXPIREAT',f,a)b('PEXPIREAT',d,a)if c then
b('PEXPIREAT',c,a)end end
return end
b('DEL',f)if c then
b('DEL',c)end end
if l~=nil then
O(k,e,i,q(2))return l end
local P
local function z(c)local a=c==a.lane and N.links or b('HGET',g,'l'..c)return a and h(a)or{}end
local function V(d,f,h)local i,a,b={},nil,0
for c,e in ipairs(d)do
local c=f[h and e or c]local g=c and i[c]if g then
a=a or{}local b=a[g]or{}b[#b+1]=e
a[g]=b else
if c then
i[c]=e end
b=b+1
d[b]=e
if not h then
f[b]=c end end end
if a then
for a=b+1,#d do
d[a]=nil end
f.copies=a end end
local W,o,X,D
local function E(a)local a=z(a)local c=#a
if c==0 then
return a end
for b=1,c do
a[b]='q'..a[b]end
local c
if#a<=512 then
c=b('HMGET',g,unpack(a))else
c={}for d=1,#a,512 do
local a=b('HMGET',g,unpack(a,d,math.min(#a,d+511)))for b=1,#a do
c[d+b-1]=a[b]end end end
return a,c end
local function Y(c)if M==c then
return true end
if not a.layout and not u and redis.acl_check_cmd('HMGET',g,'x')then
local a,b=unpack(b('HMGET',g,'#policy','o'..c))if a and b==a then
return true end
if a and redis.acl_check_cmd('HSET',g,'x','x')then
u=a end end
local d,e=E(c)for a=1,#d do
local a=e[a]if not a then
return false end
if not string.find(a,'"state":"ACTIVE"',1,true)and not string.find(a,'"state":"PAUSED"',1,true)then
local a=h(a).state
if a and a~='ACTIVE'and a~='PAUSED'then
return false end end end
if u and#d>0 and not a.validateOnly then
b('HSET',g,'o'..c,u)end
return true end
local function l(a)if#a<=9 then
return 0,tonumber(a)end
return tonumber(string.sub(a,1,-10)),tonumber(string.sub(a,-9))end
local function F(a,c)if#a<=9 then
return tostring(tonumber(a)+c)end
local b,a=l(a)a=a+c
if a>=1e9 then
b=b+1
a=a-1e9 end
if a<0 then
b=b-1
a=a+1e9 end
if b==0 then
return tostring(a)end
return string.format('%.0f%09d',b,a)end
local function G(a,b,c)if not a then
return c end
if c==1 then
return(#a>#b or(#a==#b and a>b))and 1 or 0 end
if#a<=9 and#b<=9 then
local a=tonumber(a)-tonumber(b)if a<=0 then
return 0 end
return a<c and a or c end
local a,d=l(a)local b,e=l(b)if a>b+1 then
return c end
if a<b then
return 0 end
return math.min(c,math.max(0,(a-b)*1e9+d-e))end
local function v(a)local a=a.seconds*1e3
return c-c%a end
local function J(a,b)a.start=b
a.used='0'a.reserve=0
a.credit=nil
a.exhausted=nil
a.drained=nil
a.growth=nil
a.jointMax=nil end
local s=false
local function K(a,b)local c=G(a.credit or a.slice or a.capacity,a.used,b)if c==0 and b>0 and a.slice and a.capacity~='0'and not a.exhausted then
s=true end
return c end
local function Q(a,d)if a.paused or(a.state and a.state~='ACTIVE'and a.state~='DRAINING')then
return false end
if a.capacity and a.hold and c<a.hold then
return false end
local b=v(a)if a.start and a.start>b then
return false end
if not a.capacity then
return true end
local b=b==a.start
if b and a.jointMax==0 then
return false end
local c=b and a.exhausted and(a.credit or a.slice)or a.capacity
return G(c,b and a.used or'0',d+1)>d end
local function R(a,c,b)for b=b,#a do
local a=c[o and a[b]or b]if type(a)=='table'then
if a.exhausted then
return true end elseif a and string.find(a,'"exhausted":true',1,true)then
local a=h(a)if a.start==v(a)then
return true end end end
return false end
local function S(d)local b=a.layout and'^{"capacity":"%d+","slice":"(%d+)","state":"ACTIVE","seconds":(%d+),"delay":%d+,"start":(%d+),"used":"()(%d+)"}$'or'^{"capacity":"(%d+)","state":"ACTIVE","seconds":(%d+),"delay":%d+,"start":(%d+),"used":"()(%d+)"}$'local e,g,b,f,i=string.match(d,b)if f and c>=tonumber(b)and c<tonumber(b)+1e3*tonumber(g)then
return{prefix=string.sub(d,1,f-1),used=i,capacity=e,slice=a.layout and e}end
local a=h(d)if(a.state and a.state~='ACTIVE'and a.state~='DRAINING')or(a.capacity and a.hold and a.hold>c)then
return end
b=v(a)if a.start and a.start>b then
return end
if a.start~=b then
J(a,b)end
if not a.credit and not a.exhausted and not a.drained and not a.jointMax and a.state=='ACTIVE'and a.capacity and a.delay and a.reserve==0 and not(a.quantum or a.hold or a.cursor or a.waking or a.paused)then
local c=a.slice and',"slice":"'..a.slice..'"'or''a.prefix='{"capacity":"'..a.capacity..'"'..c..',"state":"ACTIVE","seconds":'..a.seconds..',"delay":'..a.delay..',"start":'..b..',"used":"'end
return a end
local x,l,t
local function w(b,d)x=nil
if d<=0 and not s then
return 0 end
local e,c
if o then
e,c=W[b],o else
e,c=E(b)if P then
for a,a in ipairs(e)do
if a==P then
s=false
return 0 end end end
if#e>=8 then
V(e,c,false)elseif d>0 and f=='e:claim'and#e>1 and c[1]and c[1]==c[2]then
local a=true
for b=3,#e do
if c[b]~=c[1]then
a=false
break end end
if a then
local a=S(c[1])if not a then
return 0 end
d=K(a,d)if d==0 then
return 0 end
c.uniform=a
x,l,t=b,e,c
return d end end end
if d<=0 then
s=not R(e,c,1)return 0 end
for g=1,#e do
local h=o and e[g]or g
local b=c[h]if not b then
return 0 end
if not o or type(b)=='string'then
local d=D and D[b]if d then
b={prefix=d.prefix,left=d.initial,delta=0,used=d.used,source=d}else
local c=b
b=S(c)if not b then
return 0 end
if a.coalesced and not a.layout and#e==1 and(b.quantum or 0)>0 then
return 0 end
if o and b.prefix then
b.left=G(b.slice or b.capacity,b.used,a.limit*#a.groups)b.delta=0
if D then
b.initial=b.left
D[c]=b end end end
c[h]=b end
if o and b.prefix then
if b.left<d then
d=b.left end
if d==0 and a.layout then
s=true end else
d=K(b,d)end
if d<=0 then
if s and f~='e:pages'and R(e,c,g+1)then
s=false end
return 0 end end
x,l,t=b,e,c
return d end
local function R(c,a)if c.copies then
for b=1,#a,2 do
local c=c.copies[a[b]]if c then
for c,c in ipairs(c)do
a[#a+1]=c
a[#a+1]=a[b+1]end end end end
for c=1,#a,1024 do
b('HSET',g,unpack(a,c,math.min(#a,c+1023)))end end
local function D(a,b,d)local c=a.reserve or 0
if d and d>0 and c<b then
c=G(a.capacity,a.used,math.max(d,b))end
a.reserve=c>b and c-b or 0
a.used=F(a.used,b)end
local function P(d,c)if c<=0 then
return end
if x~=d then
assert(w(d,c)==c,'Missing group allowance')end
x=nil
local d=#l
if d==0 then
return end
if t.uniform then
local e=t.uniform
local a
if e.prefix then
a=e.prefix..F(e.used,c)..'"}'else
D(e,c)a=m(e)end
if d==3 then
b('HSET',g,l[1],a,l[2],a,l[3],a)return end
if d==2 then
b('HSET',g,l[1],a,l[2],a)return end
for b=d,1,-1 do
l[2*b]=a
l[2*b-1]=l[b]end
b('HSET',g,unpack(l))return end
local e=not o and{}for f=1,d do
local g=l[f]local b=t[o and g or f]if o then
X[g]=b else
e[2*f-1]=g end
if b.prefix then
if o then
b.left=b.left-c
b.delta=b.delta+c else
e[2*f]=b.prefix..F(b.used,c)..'"}'end else
D(b,c,not a.layout and d==1 and not t.copies and b.quantum)if e then
e[2*f]=m(b)end end end
if e then
R(t,e)end end
local x,D,G,o,l
if L~=false or f=='e:prime'then
function x(a,b)if not b then
return h(a)end
assert(string.byte(a)==33,'Invalid fanout format')return h(string.sub(a,2))end
function D(s,o,q,i,a,t,f,u,l,r)local n,k,e,g=#a,math.huge,{},w(o,1e8)if l then
g=math.floor(g/n)end
if g==0 then
return false end
local p,w,x=math.huge,E(o)for a=1,#w do
local a=h(x[a])if a.capacity then
k=math.min(k,v(a)+a.seconds*1e3)end end
local o=o..(q and'|1|'or'|0|')for m,a in ipairs(a)do
local a=r and r[m]or h(b('HGET',j,'g:'..a))if not a.name or a.paused or(a.hold and a.hold>c)then
return false end
local d=v(a)if a.start and d<a.start then
return false end
if a.start~=d then
J(a,d)end
local b=K(a,1e8)if b==0 then
return false end
if a.capacity then
k=math.min(k,d+a.seconds*1e3)end
f=math.min(f,c+a.ackTimeoutMs)local d,c=string.char(64+m),string.format('%013d%09d',i or 0,a.ackTimeoutMs)if l then
if a.name~=l[m]then
return false end
g=math.min(g,b)p=math.min(p,a.ackTimeoutMs)elseif n==1 then
g=math.min(g,b)else
e[#e+1]='~'..o..a.name
e[#e+1]=b
e[#e+1]='c'..d
e[#e+1]=b
c=d..c end
if not l then
e[#e+1]='@'..o..a.name
e[#e+1]=c end end
if l then
e[1]='!'..o..table.concat(l,'\n')e[2]=string.format('%013d%09d',i or 0,p)if n>3 then
e[3]='bound'e[4]=math.floor(12288/n)end end
if i then
f=math.min(f,c+i)if q then
f=math.min(f,c+math.ceil(i/2),(u or math.huge)+i)end end
k=math.min(k,f)if k<=c then
return false end
local h=i and math.max(0,f-i)or 0
b('HSET',d,'p',s,'first',c,'end',k,'left',g,'cap',g,'ids',l and'!'..m(a)or m(a),'stale',f,'shape',t,'floor',string.format('%013d',h),unpack(e))return true end
function G(f,g,h,i,d,a)local k,e=#g>1 and not a,d.cap-d.left
if e>0 then
local l=c
c=tonumber(d.first)local a=a and e*#g or e
assert(w(f,a)==a,'Inconsistent single-event allowance')for c,a in ipairs(h)do
local h=string.char(64+c)local d=k and(d['c'..h]-d['~'..f..(i and'|1|'or'|0|')..a.name])or e
if d>0 and a.capacity then
local e=v(a)if a.start~=e then
J(a,e)end
a.used=F(a.used,d)b('HSET',j,'g:'..g[c],m(a))end end
P(f,a)c=l end end
function o(n)local e,o,i,m,p,a=unpack(b('HMGET',d,'first','stale','cap','left','shape','ids'))if c<tonumber(e)or c>=tonumber(o)then
return false end
local k,c,l,q,c=unpack(h(string.sub(n,2)))local a=x(a,c)local r=c and(#a>3 and 2 or 1)or(#a==1 and 1 or 3*#a)if f~='e:renew'and b('HLEN',d)<=10+r then
return false end
local i,m,e={first=e,cap=i,left=m},{},{'cap',m}for f,g in ipairs(a)do
local g=h(b('HGET',j,'g:'..g))m[f]=g
if not c and#a>1 then
local a,c='c'..string.char(64+f),'~'..k..(l and'|1|'or'|0|')..g.name
i[a],i[c]=unpack(b('HMGET',d,a,c))e[#e+1]=a
e[#e+1]=i[c]end end
local h=redis.acl_check_cmd
if not(h('HSET',d,'x','')and h('HSET',j,'x','')and h('HSET',g,'x','')and h('HMGET',g,'x'))then
return false end
G(k,a,m,l,i,c)b('HSET',d,unpack(e))if c and f=='g:info'then
return true end
return D(n,k,l,q,a,p,tonumber(o),nil,c,m)end
function l()local n=L
if n==nil then
n=b('HGET',d,'p')end
if not n then
return end
local e=tonumber(b('HGET',d,'end'))if f=='e:prime'then
return n==a.route and 1 or 0 end
if f=='e:sweep'and c<e then
return 0 end
if f=='e:ready'and c<e then
local f,e,g,e,i=unpack(h(string.sub(n,2)))if a.scheduled~=nil and a.scheduled~=g then
return{}end
local k
for a,b in ipairs(a.lanes)do
if b==f then
k=a
break end end
if not k then
return{}end
local l=f..(g and'|1|'or'|0|')..a.name
local e
if i then
local b
for c,c in ipairs(i)do
if c==a.name then
b=true
break end end
if not b then
return{}end else
local a=b('HGET',d,'@'..l)if not a then
return{}end
if#a==23 then
e=string.sub(a,1,1)end end
if e then
local a=g and c..'~'or'~'if not b('ZRANGEBYLEX',r,'['..e,'['..e..a,'LIMIT',0,1)[1]then
return{}end else
local a=b('HGET',d,'shape')if a=='z'or a=='Z'then
if not b('ZRANGEBYSCORE',r,'-inf',c,'LIMIT',0,1)[1]then
return{}end elseif(a~='i'and tonumber(a)>c)or not b('LRANGE',r,0,0)[1]then
return{}end end
if a.eligibleOnly then
local g=b('HGET',j,'n:'..f..':'..a.name)if not g then
return{}end
local a,k,m=unpack(b('HMGET',d,'cap','left','first'))if c<tonumber(m)then
return{}end
local a=a-k
local c=e and(b('HGET',d,'c'..e)-b('HGET',d,'~'..l))or a
if not Q(h(b('HGET',j,'g:'..g)),c)then
return{}end
if i then
a=a*#i end
local b,b=E(f,true)for b,b in ipairs(b or{})do
if not b or not Q(h(b),a)then
return{}end end end
return{g and-k or k}end
if not a.layout and not a.previous and(f=='e:claim'or(f=='e:fanout'and a.force))and c<e and b('HGET',d,'left')=='0'and c>=tonumber(b('HGET',d,'first'))then
local c,e,e,e,e=unpack(h(string.sub(n,2)))if e and c==a.lane then
local d=tonumber(b('HGET',d,'cap'))*#e
if w(c,d+1)==d then
if f=='e:fanout'then
return-4 end
if b('HEXISTS',j,'n:'..c..':'..a.name)==1 then
return{}end end end end
if f=='e:fanout'then
if b('HEXISTS',d,a.who)==0 then
return a.previous and-2 or-4 end
if a.previous then
if b('HEXISTS',d,'t'..a.previous)==0 then
return-2 end elseif not a.force then
return c<e and c>=tonumber(b('HGET',d,'first'))and 0 or-4 end end
if f=='e:renew'and c<e and c>=tonumber(b('HGET',d,'first'))and b('HGET',d,'left')~='0'then
return 1 end
if(f=='e:renew'or f=='g:info'or f=='e:sweep')and o(n)then
if f=='g:info'then
return end
return f=='e:renew'and 1 or 0 end
if f=='e:claim'and a.cold and c<e and a.limit==1 and b('HEXISTS',d,'@'..a.lane..(a.scheduled and'|1|'or'|0|')..a.name)==1 then
if a.cold=='probe'or(a.cold=='turn'and a.previous)then
return-1 end
if a.cold==true and not a.previous then
return{}end end
local e,o=b('HGETALL',d),{}for a=1,#e,2 do
o[e[a]]=e[a+1]end
local z,E,v,t,l=unpack(h(string.sub(n,2)))local a,x=x(o.ids,l),o.shape
local q=#a>1 and not l
local F=q or x=='z'or x=='Z'local s,u=F and b('ZRANGE',r,0,-1)or b('LRANGE',r,0,-1),{}for a,c in ipairs(a)do
u[a]=h(b('HGET',j,'g:'..c))end
local h,w=math.huge,{}for b=1,#e,2 do
local d,b=e[b],e[b+1]if#d==(l and 1+36*#a or 37)and string.sub(d,1,1)=='t'and string.sub(b,1,1)~='+'then
local g,e=string.byte(b)-64,tonumber(string.sub(b,2,14))local c=e+u[g].ackTimeoutMs
if l then
for a=2,#a do
c=math.min(c,e+u[a].ackTimeoutMs)end end
h=math.min(h,c)local a,f
if q then
a=string.sub(o[string.sub(b,15,50)],44)if#b>50 then
f=string.sub(b,51)end else
local c=string.byte(b,-1)if c>0 then
f=string.sub(b,-1-c,-2)end
a=string.sub(b,15,-2-c)end
w[#w+1]={g,a,string.sub(d,2),c,f,e}end end
local y=#w+#s
if f=='e:stats'then
local c=y
if q then
c=0
for a=1,#e,2 do
if#e[a]==36 and string.byte(e[a])~=64 and string.byte(e[a])~=126 then
c=c+1 end end end
local a=l and#a or 1
return m{ready=a*#s,dead=0,bodies=c,history=0,timers=a*(#w+(t and#s or 0)),legacyBodies=b('HLEN',k),legacyHistory=b('ZCARD',i)}end
for d,a in ipairs(s)do
local c,b=1,a
if q then
c=string.byte(a)-64
b=string.sub(o[string.sub(a,-36)],44)elseif F then
b=string.sub(a,10)end
s[d]={c,b}if t then
h=math.min(h,tonumber(string.sub(b,1,13))+t)end end
b('HLEN',p)b('HLEN',A)b('ZCARD',C)b('ZCARD',B)local e=redis.acl_check_cmd
if not(e('HSET',d,'x','')and e('HMGET',g,'x')and e('HSET',p,'x','')and e('HSET',g,'x','')and e('HSET',j,'x','')and e('HSET',A,'x','')and e('DEL',d,r)and e('ZADD',C,0,'x')and e('ZADD',B,0,'x'))then
return redis.error_reply'NOPERM queue migration permissions required'end
G(z,a,u,v,o,l)if(f=='e:renew'or f=='e:sweep'or f=='g:info')and c>=tonumber(o.first)and(y>0 or f=='e:renew')and D(n,z,v,t,a,x,h,nil,l,u)then
if f~='g:info'then
return f=='e:renew'and 1 or 0 end
return end
if y>0 then
b('HSET',p,'seq',1)end
local n={}local function e(d,w,f)local d,i,g,j,x,e=unpack(d,1,6)if f then
d=f
if g then
g=string.sub(g,36*f-35,36*f)j=e+u[f].ackTimeoutMs end end
local r,d,k=a[d],string.sub(i,14,49),tonumber(string.sub(i,1,13))local s,t=t and k+t or false,r..':'..d
local h={kind=E,at=v and k or false,ex=s,body=d,refs=1,grace=0,pos=false,enc=string.byte(i,50)==49}local e=(q or l)and{}or h
e.id=d
e.gid=r
if g then
e.joint=f
e.state='i'e.attempt=1
e.receipt=g
e.due=j
e.worker=x
b('HSET',p,'t:'..g,t)else
e.state='r'e.attempt=0
local a=v and k or math.min(k,c)e.key=r..(v and'|1|'or'|0|')..string.format('%016.0f',a)..':'..'0000000000000001'..string.format('%04d',w)..':'..d
b('ZADD',C,0,e.key)end
if q or l then
b('HSET',p,'d:'..t,m(e))end
if not n[d]then
local e=string.sub(o[d],1,43)if l then
n[d]=true
h.refs=#a
h.joint=#a elseif q then
n[d]=true
local c=o['a'..d]or''h.refs=#a-#c/37
for f=1,#c,37 do
local g=string.sub(c,f+1,f+36)e=e..g
b('HSET',p,'t:'..g,'+'..a[string.byte(c,f)-64]..':'..d)end end
b('HSET',p,'s:'..d,e,'e:'..d,m(h))b('HSET',A,d,string.sub(i,52+#E))end
if j or s then
b('ZADD',B,j or s,t)end end
local f=0
for b,c in ipairs(s)do
if b>1 and c[1]~=s[b-1][1]then
f=b-1 end
if l then
for a=1,#a do
e(c,b,a)end else
e(c,b-f)end end
for b,b in ipairs(w)do
if l then
for a=1,#a do
e(b,nil,a)end else
e(b)end end
b('DEL',d,r)end end
local function o(c)if c.layout~=a.layout then
error'shard topology mismatch'end
if#c.consumers>0 then
b('HSET',j,unpack(c.consumers))end
for a=1,#c.groups,1024 do
b('HSET',g,unpack(c.groups,a,math.min(a+1023,#c.groups)))end
b('HDEL',g,'#redo')end
local d
if f=='e:publish'or f=='e:pack'or f=='l:put'then
local b=b('HMGET',g,'#gate','#publishEpoch','o'..a.lane)d=b[1]u=b[2]or'0'if b[3]==u then
M=a.lane end else
d=N.gate or b('HGET',g,'#gate')end
if d=='0'then
if f=='e:joint'and a.coalesced then
return-4 end
o(h(b('HGET',g,'#redo')))d=a.layout end
if not d then
return redis.error_reply'ERR missing shard configuration'end
if d~=a.layout and not tonumber(d)then
return redis.error_reply'ERR shard topology mismatch'end
if d~=a.layout then
return-8 end
local function d()if f=='l:retire'then
local function d(a,c)local a=b('HGET',a,c)return a and h(a)end
local function i(a)return redis.error_reply('ERR '..a)end
local function k(a,c)return b('HGET',j,'n:'..a..':'..c)end
local function f(a)return'#retention:'..a end
local function b(a)return'#lease:'..a end
local function h(a)return a and a.pausedAt or(a and a.state=='PAUSED'and a.paused)end
local function l(b)local a={}for b,b in ipairs(z(b))do
if string.sub(b,1,9)=='customer:'then
a[#a+1]=b end end
if#a==0 then
return b end
table.sort(a)return m(a)end
local function e(a)if a.name and k(a.lane,a.name)~=a.gid then
return false end
if a.kind=='group'then
local e
local i=not a.key
local function k(b,c)return b and(b.action=='archive'and a.action=='discard'or c and b.action==a.action)end
for b,b in ipairs(z(a.lane))do
if b==a.key then
i=true
e=d(g,'q'..b)elseif k(d(g,f('g:'..b)),a.key and b<a.key)and h(d(g,'q'..b))then
return false end end
if not i then
return false end
if not a.key then
e=d(j,'g:'..a.gid)elseif a.name and k(d(g,f('p:'..a.lane..':'..a.name)),true)and h(d(j,'g:'..a.gid))then
return false end
local b=h(e)if not b or(e.pauseId or tostring(b))~=a.generation or b+a.afterMs>c then
return false end end
return true end
local b=d(g,b(a.id))if not b or b.token~=a.token then
return 0 end
local d=d(g,f(a.id))if not d or d.revision~=b.revision or b.untilMs<=c then
return 0 end
if b.sources then
for a,a in ipairs(b.sources)do
if l(a.lane)~=b.tenant or not e{key=b.key,lane=a.lane,name=a.name,gid=a.gid,kind=b.kind,generation=b.generation,action=b.action,afterMs=b.afterMs}then
return 0 end end elseif not e(b)then
return 0 end
if a.stamp then
if not d.pending or d.pending.digest~=a.stamp or d.pending.page~=b.page then
return 0 end
b=d.pending end
if b.gid then
return i'Invalid retention route'end
if a.stamp then
b.limit=math.min(b.limit,a.count)end
a.lane=b.lane
a.name=b.name
a.job=b
a.policy=d end
if a.blocked then
return redis.error_reply('ERR '..a.blocked)end
if l and f~='g:maintain'and f~='l:tick'then
local a=l()if a~=nil then
return a end end
if string.sub(f,1,2)=='l:'then
local l,j,d=q(1),q(2),redis.acl_check_cmd
local function o()return redis.error_reply'NOPERM legacy queue permissions required'end
local function A()return d('HDEL',e,'x')and d('ZREM',i,'x')and d('ZREM',j,'x')and d('HLEN',k)and d('ZCARD',i)and d('DEL',e)and d('DEL',j)and(a.persist or(d('ZREVRANGE',i,0,0)and d('PEXPIREAT',e,c)and d('PEXPIREAT',i,c)and d('PEXPIREAT',j,c)))end
local function B(a)return A()and d('HDEL',k,'x')and d('ZREM',n,'x')and d('HSET',e,'x','x')and d('ZADD',i,0,'x')and(not a or d('HINCRBY',e,'x',1))end
local function G(a)return B(a)and d('ZREM',l,'x')and d('ZADD',j,0,'x')end
local function N(b,c)return d('HGET',e,'x')and d('ZSCORE',i,'x')and B(b)and(not(c or(b and not b.index))or d('HMGET',e,'x'))and(not(a.reason or a.failed)or d('ZADD',j,0,'x'))end
local function p(c,a)local a=a
if a==nil then
a=b('HGET',e,c)end
if not a or string.sub(a,1,1)~='{'then
return end
local a=h(a)if a.o then
a.order=a.o..'|'..c
a.o=nil
a.g=0
if a.h then
a.id=string.sub(c,3)a.d=c else
a.b=string.sub(c,3,38)a.i=tonumber(string.sub(c,40))if a.id then
a.d='u:'..a.id else
a.fixed=true
a.d='b:'..a.b end end end
return a end
local function C(a,c)b('HSET',e,a,m(c))end
local function J(a)if string.sub(a,1,2)=='x:'then
b('ZREM',j,string.sub(a,3))end
b('HDEL',e,a)if b('ZREM',i,a)>0 then
y=true end end
local function u(f,d)if d==nil then
d=b('HGET',e,f)end
if not d then
return end
local b=b('ZSCORE',i,f)if b and tonumber(b)<=c then
if not a.validateOnly then
J(f)end
return nil end
return d end
local function D(a)if a<0 then
return'0'..string.format('%016.0f',9e15+a)end
return'1'..string.format('%016.0f',a)end
local function v(a,b,c)return a..'|'..b..'|'..c..'|'end
local function E(a,b,c)return a..':'..b..':'..c end
local function K(a,c)local d=v(a.l,a.m,a.s)..a.order
if c then
c[#c+1]=d
if a.m~='o'and a.m~='O'then
c[#c+1]=v(a.l,a.m,'*')..a.order end elseif a.m=='o'or a.m=='O'then
b('ZREM',l,d)else
b('ZREM',l,d,v(a.l,a.m,'*')..a.order)end end
local function t(b,a)return a.l..'|'..D(a.failed)..'|'..(a.r or'')..'|'..b end
local function r(a,c,d)local b=#a
a[b+1]=c
a[b+2]=d end
local function x(d,a,f)if f then
local e,b,g=f.keys,f.fields,f.letters
e[#e+1]=d
b[#b+1]=d
if a.fixed then
f.block=a.d
f.grace=a.g elseif a.g>0 then
f.history=f.history or{}r(f.history,c+a.g,a.d)elseif not a.h then
b[#b+1]=a.d end
if a.failed then
g[#g+1]=t(d,a)end
return end
b('ZREM',n,d)if a.failed then
b('ZREM',j,t(d,a))end
b('HDEL',k,d)y=true
if a.g==0 and not a.fixed then
if a.h then
b('HDEL',e,d)else
b('HDEL',e,d,a.d)end
return end
b('HDEL',e,d)if a.fixed then
local a='n:'..a.d
if b('HINCRBY',e,a,-1)>0 then
return end
b('HDEL',e,a)end
if a.g>0 then
b('ZADD',i,c+a.g,a.d)else
b('HDEL',e,a.d)end end
local function L(d,a)K(a)x(d,a)if a.g>0 then
a.reason='expired'a.failed=a.exp
local d=t(d,a)a.order=nil
C('x:'..d,a)b('ZADD',j,0,d)b('ZADD',i,c+a.g,'x:'..d)end end
local function F(d,a,f,e)if a.failed then
b('ZREM',j,t(d,a))end
a.failed=e and c or a.due
a.reason=f
a.err=e
b('ZREM',n,d)C(d,a)b('ZADD',j,0,t(d,a))end
local function M(g,h)local f,c=H or b('ZRANGEBYSCORE',n,'-inf',c,'LIMIT',0,g),I or b('ZRANGEBYSCORE',i,'-inf',c,'LIMIT',0,h or g)if#f>0 then
if not(d('HGET',e,'x')and G(true))then
return end elseif#c>0 and not A()then
return end
if a.validateOnly then
return 0 end
for a,a in ipairs(f)do
local c=p(a)if not c then
b('ZREM',n,a)elseif c.r then
F(a,c,'ack_timeout')else
L(a,c)end end
for a=1,#c,512 do
local f,d=math.min(#c,a+511),{}for a=a,f do
local a=c[a]if string.sub(a,1,2)=='x:'then
d[#d+1]=string.sub(a,3)end end
if#d>0 then
b('ZREM',j,unpack(d))end
b('HDEL',e,unpack(c,a,f))b('ZREM',i,unpack(c,a,f))y=true end
return#f+#c end
if f=='l:tick'then
return M(a.limit)or o()end
local function A(a,b)local a=redis.pcall(a,b)if type(a)=='table'then
return a end end
local function H(a)return not a or(a=='0'or(#a<=15 and string.match(a,'^%-?[1-9]%d*$')))end
if f=='l:put'then
local g,f=#a.rows,a.fixed
if not(d('HSET',e,'x','x')and d('HSET',k,'x','x')and d('HINCRBY',e,'order',1)and d('ZADD',l,0,'x')and(not a.ttl or d('ZADD',n,0,'x'))and d('HGET',e,'x')and d('ZSCORE',i,'x')and(f or g==1 or d('HMGET',e,'x'))and d('HLEN',k)and d('PERSIST',e)and d('PERSIST',i)and d('PERSIST',j))then
return o()end
local d=A('HLEN',k)or A('ZCARD',l)or A('ZCARD',j)or A('ZCARD',n)or A('ZCARD',i)if d then
return d end
if not H(b('HGET',e,'order'))then
return redis.error_reply'ERR invalid legacy publication counter'end
if not Y(a.lane)then
return redis.error_reply'ERR lane closed to publishing'end
if not M(math.min(1024,g),math.min(2048,2*g))then
return o()end
local p,q,s,t={},{},false,false
for d=1,(f and 1 or g),512 do
local g=f and 1 or math.min(g,d+511)local i
if d<g then
local c={}for b=d,g do
c[b-d+1]=a.rows[b].d end
i=b('HMGET',e,unpack(c))end
for g=d,g do
local e=f or a.rows[g]local j=e.d
local b=q[j]or u(j,i and i[g-d+1])if b then
local a=b
if string.sub(b,1,1)=='{'then
a=h(b).h elseif#b>44 then
a=string.sub(b,1,44)end
if a~=e.sig then
return redis.error_reply'ERR conflicting message ID'end
if f then
return{0}end
p[g]=0 else
if not t and a.ttl and e.at and e.at+a.ttl<=c then
if not G(f)then
return o()end
t=true end
p[g]=1
s=true end
q[j]=e.sig end end
if a.validateOnly or not s then
return p end
local u=string.format('%016.0f',b('HINCRBY',e,'order',1))U(k,e,i,j)if f then
b('HSET',e,f.d,f.sig,'n:'..f.d,g)end
local d={}for h=1,g,256 do
local o,w,q,s={},{},{},{}for l=h,math.min(g,h+255)do
if f or p[l]==1 then
local g=f or a.rows[l]local j,x,i,n=g.m,g.s,g.b,g.d
local p
if i then
p=d[i]or 0
d[i]=p+1 end
local h,y=a.ttl and(g.at or c)+a.ttl,a.grace==0
local t=y and not i
local k,u,d=i and E(j,i,p)or(t and n or'j:'..n),D(g.at or h or 9e15)..u..string.format('%05d',l),{l=a.lane,m=j,s=x,at=g.at,exp=h,enc=a.rows[l].enc}if y and(not h or h>c)then
d.o=u
if t then
d.h=g.sig else
d.id=g.id end else
d.id=g.id
d.d=n
d.b=i
d.i=p
d.g=a.grace
if f then
d.fixed=true end
d.order=u..'|'..k end
if h and h<=c then
if not f and a.grace>0 then
b('HSET',e,n,g.sig)end
L(k,d)else
if not f and not t then
r(o,n,g.sig)end
r(o,k,m(d))r(w,k,T(l))local b=d.order or u..'|'..k
r(q,0,v(a.lane,j,x)..b)if j~='o'and j~='O'then
r(q,0,v(a.lane,j,'*')..b)end
if h then
r(s,h,k)end end end end
if#o>0 then
b('HSET',e,unpack(o))b('HSET',k,unpack(w))b('ZADD',l,unpack(q))if#s>0 then
b('ZADD',n,unpack(s))end end end
if f then
return{1}end
return p end
local function A(a)local f,d,g=a.keys,a.fields,a.letters
if#f==0 then
return end
if a.block then
local g='n:'..a.block
if b('HINCRBY',e,g,-#f)==0 then
d[#d+1]=g
if a.grace>0 then
b('ZADD',i,c+a.grace,a.block)else
d[#d+1]=a.block end end end
if a.receipts then
b('HSET',e,unpack(a.receipts))end
if a.history then
b('ZADD',i,unpack(a.history))end
if#g>0 then
b('ZREM',j,unpack(g))end
b('ZREM',n,unpack(f))b('HDEL',k,unpack(f))b('HDEL',e,unpack(d))y=true end
local function H(d,h,i,j,c,g)if c==nil then
c=b('HGET',e,d.d)end
if not c then
return 0 end
local f,a
if string.sub(c,1,1)=='{'then
f=d.d
a=p(f,c)elseif#c>44 then
if h or not u(d.d,c)then
return 0 end
local a,b,c=string.match(c,'|([^|]+)|([^|]+)|([^|]+)$')if a==d.r and(not i or(b==i and c==j))then
return 2 end
return 0 else
f='j:'..d.d
a=p(f)end
if not a or a.r~=d.r then
return 0 end
if i and(a.l~=i or a.m~=j)then
return 0 end
if a.err then
return a.err==h and 2 or 0 end
if h then
F(f,a,'failed',h)else
if a.g>0 then
local c=c..'|'..d.r..'|'..a.l..'|'..a.m
if g then
g.receipts=g.receipts or{}r(g.receipts,a.d,c)else
b('HSET',e,a.d,c)end end
x(f,a,g)end
return 1 end
local function y(d,a)if a.left==0 and a.g==0 then
b('HDEL',e,d)return end
C(d,a)if a.left==0 then
b('ZADD',i,c+a.g,d)end end
local function I(c,f,d,g)local i='r:'..c.r
local a=u(i)if not a then
return 0 end
local a=h(a)if a.b~=c.b or a.i~=c.i or(d and(a.l~=d or a.m~=g))then
return 0 end
if c.index and(c.index<0 or c.index>=a.n)then
return 0 end
if not c.index and a.failed then
return 0 end
local d,g,h
if not c.index and not f and a.n>1 then
d={keys={},fields=a.g==0 and{i}or{},letters={}}g={}for b=1,a.n do
g[b]=E(a.m,a.b,a.i+b-1)end
h=b('HMGET',e,unpack(g))end
local j=false
for b=c.index or 0,c.index or a.n-1 do
local e,g=tostring(b),g and g[b+1]or E(a.m,a.b,a.i+b)if a.done[e]then
if f or a.done[e]~=1 then
return 0 end else
local b=p(g,h and h[b+1])if not b or b.r~=c.r then
return 0 end
if b.err then
return b.err==f and 2 or 0 end
if f then
F(g,b,'failed',f)a.failed=true else
x(g,b,d)if not d or a.g>0 then
a.done[e]=1
a.left=a.left-1 end end
j=true end end
if not j then
return 2 end
if d then
A(d)end
if not d or a.g>0 then
y(i,a)end
return 1 end
local function O(d,f)local i='r:'..d.r
local a=u(i)if not a then
return 0 end
local a=h(a)if(a.m~='u'and a.m~='U')or a.b~=d.b or a.i~=d.i or a.left~=a.n or a.failed or#f==0 or#f>a.n then
return 0 end
local g,c={},{}for b,b in ipairs(f)do
local b,c=b[1],b[2]if b<0 or b>=a.n or b%1~=0 or g[b]or type(c)~='string'then
return 0 end
g[b]=c end
for b=1,a.n do
c[b]=E(a.m,a.b,a.i+b-1)end
local e=b('HMGET',e,unpack(c))for b=1,a.n do
local a=p(c[b],e[b])if not a or a.r~=d.r or a.err then
return 0 end
e[b]=a end
local d={keys={},fields={},letters={}}for b=1,a.n do
local f=g[b-1]if f then
F(c[b],e[b],'failed',f)else
x(c[b],e[b],d)a.done[tostring(b-1)]=1 end end
A(d)a.failed=true
a.left=#f
y(i,a)return 1 end
if f=='l:settle'then
if a.reason and not a.block then
if not(d('HGET',e,'x')and d('HSET',e,'x','x')and d('ZREM',n,'x')and d('ZREM',j,'x')and d('ZADD',j,0,'x'))then
return o()end elseif not N(a.block,a.rows and#a.rows>1)then
return o()end
if a.block and a.failed then
return O(a.block,a.failed)end
if a.block then
return I(a.block,a.reason)>0 and 1 or 0 end
if#a.rows==1 then
return H(a.rows[1],a.reason)>0 and 1 or 0 end
local d=0
for c=1,#a.rows,512 do
local f,g,h=math.min(#a.rows,c+511),{},{keys={},fields={},letters={}}for b=c,f do
g[b-c+1]=a.rows[b].d end
local e=b('HMGET',e,unpack(g))for b=c,f do
if H(a.rows[b],a.reason,nil,nil,e[b-c+1],h)>0 then
d=d+1 end end
A(h)end
return d end
if f=='l:retire'then
local f,r,z,A,v,u,C,s=a.job,{},{},{},{},{},{},0
local w=not a.stamp and not a.previewOnly and f.action=='archive'local function E(d,e,h,g,j,l,i)if#r>=f.limit then
return false end
local k=h==k
local n=(k and'l:'or'e:')..g
local c=A[n]if not c then
local d
local e=0
if not i then
if redis.acl_check_cmd('HSTRLEN',h,g)then
e=b('HSTRLEN',h,g)if s+e>f.budget and#r>0 then
return false end end
d=b('HGET',h,g)if not d then
error'Missing retention payload'end
e=#d end
local b=e
if j and l and not i and string.sub(d,1,7)=='~pqz1:z'then
local c,a='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/',0
for b=21,26 do
local b=string.find(c,string.sub(d,b,b),1,true)if not b or#d<26 then
error'Invalid retention text'end
a=a*64+b-1 end
b=math.max(b,math.floor(a/4)%4294967296)elseif j and not l and not i and string.sub(d,1,8)=='\137PGQ\013\010\026\010'then
local c,d,e,a=string.byte(d,11,14)if not a then
error'Invalid retention payload'end
b=math.max(b,((c*256+d)*256+e)*256+a)end
if s+b>f.budget and#r>0 then
return false end
if a.memory and j and e+b+4194304>a.memory then
error'Decoded record exceeds archive memory budget'end
s=s+b
c=#u+1
u[c]={not i and g or false,e,k}A[n]=c
if f.action=='archive'then
local f=redis.sha1hex(d or'')C[c]={e,f,b}v[#v+1]=f
if w and a.stream and s>4194304 then
w=false
z={}end
if w then
z[c]=d or''end end end
local b=f.kind=='group'and d[4]if b and(not u[c][4]or b<u[c][4])then
u[c][4]=b end
local b=m(d)r[#r+1]={b,c,a.sourceIndex}if f.action=='archive'then
v[#v+1]=redis.sha1hex(e..b..':'..c)end
return true end
local function A()if#r==0 then
return 0 end
if f.action=='discard'then
return end
if f.action~='archive'then
return 0 end
if a.collect and#r<f.limit and s<f.budget then
return-1 end
local d=redis.sha1hex(table.concat(v))if not a.stamp then
if a.stream and not a.previewOnly and not w then
f.chunks=u
f.stamp=d
b('HSET',g,'#lease:'..f.id,m(f))end
return{d,r,z,s,C}end
if d~=a.stamp then
return 0 end
local d=redis.acl_check_cmd
if not d('HSET',g,'x','x')then
error'Retention policy update denied'end
if f.duration then
if not a.expires or not a.receipt then
return 0 end
if f.checkpoint then
a.expires=math.max(a.expires,c+f.duration)elseif a.expires<=c then
return 0 end
if not d('ZADD',q(3),a.expires,a.receipt)then
error'Archive expiry update denied'end
b('ZCARD',q(3))end
if f.cleanup and not d('ZREM',q(3),f.cleanup)then
error'Archive cleanup denied'end
if f.cleanup then
b('ZCARD',q(3))end end
local function s()if f.action=='archive'then
if f.duration then
b('ZADD',q(3),a.expires,a.receipt)end
if f.cleanup then
b('ZREM',q(3),f.cleanup)end
if a.archived then
b('ZADD',q(4),c,a.archived)end
a.policy.page=nil
a.policy.pending=nil
b('HSET',g,'#retention:'..f.id,m(a.policy))end
return#r end
if not B(true)or not d('ZREM',l,'x')then
return o()end
local d,g=f.kind=='dlq',a.lane..'|'local m=d and D(c-f.afterMs)or''local g=b('ZRANGEBYLEX',d and j or l,'['..g,'['..g..m..string.char(255),'LIMIT',0,f.limit*2)if#g==0 then
return 0 end
b('ZCARD',n)b('ZCARD',i)b('ZCARD',j)b('ZCARD',l)local j,l={},{}for g,i in ipairs(g)do
if#r>=f.limit then
break end
local g=string.match(i,'|([^|]+)$')if not l[g]then
l[g]=true
local e=d and b('HGET',e,'x:'..i)local b=e and h(e)or p(g)if not b or b.l~=a.lane or(d and(not b.failed or t(g,b)~=i))or(not d and(b.r or b.failed or not b.order))then
return redis.error_reply'ERR Invalid legacy retention record'end
if not d and b.exp and b.exp<=c then
break end
if d and b.failed+f.afterMs>c then
break end
if not E({b.id or g,b.m,b.at or false,b.exp or false,b.r and 1 or 0,b.failed or false,b.reason or false,false,b.enc or false,false,b.b or false,b.i or false,b.err or false,e and true or false},i,k,g,b.enc,b.m=='t'or b.m=='T',e)then
break end
j[#j+1]={g,b,e and i}end end
local a=A()if a then
return a end
for a,a in ipairs(j)do
local c,b,a=unpack(a)if a then
J('x:'..a)else
if not d then
K(b)elseif b.b then
local c='r:'..b.r
local a=p(c)if a then
a.done[tostring(b.i-a.i)]=2
a.left=a.left-1
a.failed=true
y(c,a)end end
x(c,b)end end
return s()end
if f=='l:dead'then
if not(d('HGET',e,'x')and d('HGET',k,'x')and d('ZSCORE',i,'x')and d('ZRANGEBYLEX',j,'-','+')and M(a.limit))then
return o()end
local c=a.lane..'|'local a,d=b('ZRANGEBYLEX',j,'['..c,'['..c..string.char(255),'LIMIT',0,a.limit),{}for a,a in ipairs(a)do
local e,f=string.match(a,'|([^|]+)$'),u('x:'..a)local c=f and h(f)or p(e)if c and c.reason and t(e,c)==a then
local b=not f and b('HGET',k,e)or''d[#d+1]={a,m(c),b}end end
return d end
if f=='l:discard'then
if b('ZSCORE',j,a.key)==false then
return 0 end
if not B(true)then
return o()end
local c,b=string.match(a.key,'|([^|]+)$'),u('x:'..a.key)if b then
if h(b).l~=a.lane then
return 0 end
J('x:'..a.key)return 1 end
local b=p(c)if not b or b.l~=a.lane or not b.reason or t(c,b)~=a.key then
return 0 end
if b.b then
local c='r:'..b.r
local a=p(c)if a then
a.done[tostring(b.i-a.i)]=2
a.left=a.left-1
a.failed=true
y(c,a)end end
x(c,b)return 1 end
if f=='l:get'or f=='l:wait'then
local t=f=='l:wait'local function J()return d('HGET',g,'x')and(d('HMGET',g,'x')or#z(a.lane)==0)end
local function f()return d('HGET',k,'x')and d('HSET',e,'x','x')and d('ZREM',l,'x')and d('ZADD',n,0,'x')and(d('HSET',g,'x','x')or#z(a.lane)==0)end
local x=0
if a.prev then
local b=a.prev
if not N(b.b and b)or(a.limit>0 and not(f()and J()and d('ZRANGEBYLEX',l,'-','+')))then
return o()end
local c=b.b and I(b,nil,a.lane,a.m)or H(b,nil,a.lane,a.m)if c~=1 then
return{c==2 and not b.b and(a.shardIndex and 2 or 1)or 0,{}}end
x=1 end
local i,u,z=v(a.lane,a.m,a.shard or'*'),t and 1 or w(a.lane,a.limit),(t or not a.scheduled)and''or D(c)if a.layout and not a.rebalanced and not t and u>0 and u<a.limit and(a.m=='b'or a.m=='B'or a.m=='u'or a.m=='U')and b('ZRANGEBYLEX',l,'['..i,'['..i..z..string.char(255),'LIMIT',u,1)[1]then
return-7 end
if u<=0 then
if s and b('ZRANGEBYLEX',l,'['..i,'['..i..z..string.char(255),'LIMIT',0,1)[1]then
return-7 end
return{x,{}}end
local j=b('ZRANGEBYLEX',l,'['..i,'['..i..z..string.char(255),'LIMIT',0,u)if#j>0 and not t and not a.prev and not f()then
return o()end
local f={}local g,H,y
local h,I=1,#j>1 and d('HMGET',e,'x')local s,A,v
local E,d=false,false
local B,q,D
if#j>1 then
B,q,D={},{},{}end
local function F()if not q or#q==0 then
return end
b('ZREM',l,unpack(B))b('HSET',e,unpack(q))b('ZADD',n,unpack(D))B,q,D={},{},{}end
while#f<u do
local y=j[h]if not y and E and not d then
F()j=b('ZRANGEBYLEX',l,'['..i,'['..i..z..string.char(255),'LIMIT',0,u-#f+16)h=1
A=nil
y=j[1]d=true end
if not y then
break end
local i,d
if I then
if not A or h>v+#s then
v=h-1
s={}for a=h,math.min(#j,h+63)do
s[a-v]=string.match(j[a],'|([^|]+)$')end
A=b('HMGET',e,unpack(s))end
i=s[h-v]d=p(i,A[h-v])else
i=string.match(y,'|([^|]+)$')d=p(i)end
h=h+1
if not d or d.r then
b('ZREM',l,y)elseif d.exp and d.exp<=c then
if not E and(not G(d.fixed)or(t and not J()))then
if#f>0 or x==1 then
break end
return o()end
L(i,d)E=true elseif t then
if w(a.lane,1)==0 then
return a.limit end
return math.min(a.limit,math.max(0,d.at-c))elseif not d.at or d.at<=c then
if g and(d.b~=g.b or d.i~=g.i+#f)then
break end
if d.enc and not a.decode then
if#f>0 or x==1 then
break end
return redis.error_reply'ERR compressed message requires a decoder'end
local h=b('HGET',k,i)if not h then
return redis.error_reply'ERR missing legacy payload'end
if d.b and not g then
g=d end
K(d,B)d.order=nil
d.r=a.tokens[d.b and 1 or#f+1]d.due=c+a.timeout
local c=m(d)if q then
r(q,i,c)r(D,d.due,i)if#q>=512 then
F()end else
b('HSET',e,i,c)b('ZADD',n,d.due,i)end
if a.brief then
if#f==0 then
H=d.exp elseif d.b then
c=(d.enc and'1'or'0')..(d.id or'')elseif d.m=='t'and d.exp==H then
c=(d.enc and'1'or'0')..d.id..d.r end end
f[#f+1]={c,h}end end
if t then
return a.limit end
if#f>0 then
F()P(a.lane,#f)if g then
y={b=g.b,i=g.i,n=#f,l=a.lane,m=a.m,g=g.g,done={},left=#f}C('r:'..g.r,y)end end
return{x,f}end end end
local b=d()O(k,e,i,q(2))if a.leaseClock and type(b)=='table'and#b>0 then
b[#b+1]=c end
return b end)()