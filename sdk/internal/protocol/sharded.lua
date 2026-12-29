local g,a,b,l,q=ARGV[1],cjson.decode(ARGV[2]),redis.call,cjson.encode,cjson.decode
local aF=b'TIME'local d=aF[1]*1e3+math.floor(aF[2]/1e3)local F,c
if g=='g:maintain'and not a.rev and not a.ticket and not a.blocked and(not a.layout or b('HGET',KEYS[5],'#gate')==a.layout)then
F=b('ZRANGEBYSCORE',KEYS[9],'-inf',d,'LIMIT',0,a.background and 16 or 1)if#F==0 then
return nil end end
local c,k,j,o,h,m,n,y,t,e,e,aG,L,r=unpack(KEYS)local u,B=KEYS[#KEYS-1],KEYS[#KEYS]local z
local p,x=a.dispatch and KEYS[#KEYS-2],false
local ag,E
local i,v={}local e
if g=='e:ack'or g=='e:claim'then
e=not a.layout or b('HGET',h,'#gate')==a.layout
if e then
i.gate=a.layout end else
e=(g=='e:publish'and not a.packed or g=='e:pack'and a.frames and not a.routes and not a.restore and not a.separate and not a.times and not a.coalesce)and not p and not a.validateOnly and not a.requiredGroups end
if e then
local s,f,r,w,t,e,B,A=string.byte,string.sub,string.find,string.match,redis.pcall,redis.acl_check_cmd,a.ids,a.items
local A=g=='e:ack'and not B[2]or g=='e:publish'and not a.rows and#A==1
local L
if not A then
function L(b,j,l,e,m)local f,d,g,k,h,c,a,i=string.byte,string.sub,string.find,string.match,{},{},0,0
for b=1,#e do
local a=e[b]h[b]=f(a)==64 and'P:'..a or m and struct.pack('>I4I2I2I2I6',tonumber(d(a,1,8),16),tonumber(d(a,10,13),16),tonumber(d(a,15,18),16),tonumber(d(a,20,23),16),tonumber(d(a,25),16))or's:'..a end
local m=b('HMGET',j,unpack(h))for j=1,#h do
local b=m[j]a=a+1
c[a]=h[j]if f(e[j])~=64 then
if b then
for e=f(b)==126 and 34 or 44,#b,36 do
a=a+1
c[a]='t:'..d(b,e,e+35)end end else
local e=b and f(b)==126 and f(b,2)local d=e and d(b,3+16*e)local f=d and g(d,'"refs":0',1,true)and not g(d,'"lease":',1,true)and not g(d,'"sparse":',1,true)and not g(d,'"separate":',1,true)and k(d,'"ref":"([@#]%d+)"')local d=f and k(d,'"groups":(%b{})')if not d then
return end
a=a+1
c[a]='packet-reference:'..f
for b in string.gmatch(d,'"%+([^"]+)"')do
a=a+1
c[a]='r:'..b end
local d={struct.unpack(string.rep('c16',e),b,3)}for b=1,e do
c[a+b]=d[b]end
a=a+e
i=i+1-e end end
return e,function()for a=1,#c,1e3 do
b('HDEL',j,unpack(c,a,math.min(#c,a+999)))end
b('ZREM',l,unpack(e))if i~=0 then
b('HINCRBY',j,'history',i)end end end end
if g=='e:ack'then
local E,g=#B,B[1]local h=g and s(g,15)if A and h==52 then
local h=t('HMGET',c,'t:'..g,'#bin')local i,y,n=h[1],h[2],not h.err and(not h[2]or h[2]=='2')if not i then
h=t('HMGET',u,'p','end','shape','t'..g)z=h[1]if z and d<tonumber(h[2])then
local e=b('HGET',u,'@'..a.lane..(s(z)==83 and'|1|'or'|0|')..a.name)if e then
local i,c,d='t'..g,h[4],f(e,1,1)if not c then
v=0 elseif#e==22 then
b('HDEL',u,i,f(c,28,63))v=1 elseif f(c,1,2)=='+'..d then
v=a.turn and 0 or 1 elseif f(c,1,1)~=d then
v=0 else
local a=f(c,15,50)local c=b('HGET',u,'a'..a)or''if#c==37*(tonumber(h[3])-1)then
local a={i,a,'a'..a}for b=1,#c,37 do
a[#a+1]='t'..f(c,b+1,b+36)end
b('HDEL',u,unpack(a))else
t('HDEL',u,'')b('HSET',u,i,'+'..d,'a'..a,c..d..g)end
v=1 end end elseif n and not h.err and not z and b('HGET',m,'n:'..a.lane..':'..a.name)then
v=0 end elseif n and s(i)==43 then
local b=b('HGET',m,'n:'..a.lane..':'..a.name)if b then
local b=not a.turn and f(i,2,-38)==b
local a=b and t('ZSCORE',j,f(i,-36))if type(a)~='table'then
v=b and(not a or tonumber(a)>d)and 1 or 0 end end elseif n and f(i,1,-38)==b('HGET',m,'n:'..a.lane..':'..a.name)then
local m=f(i,-36)local y=y and struct.pack('>I4I2I2I2I6',tonumber(f(m,1,8),16),tonumber(f(m,10,13),16),tonumber(f(m,15,18),16),tonumber(f(m,20,23),16),tonumber(f(m,25),16))or's:'..m
local n=b('HGET',c,y)if n and s(n,44)==33 then
local h,h=r(n,',false,"'..g..'",',45,true)local h=h and tonumber(w(n,'^%d+',h+1))if h and h>d then
local h=s(n,-2)local h,l=h>47 and h<58 and w(n,',(%d+)%]$',-16),b('HLEN',k)if e('HDEL',k)and(not h and e('HDEL',c)or h and e('HSET',c)and e('ZADD',j))and(l>1 or(e('ZCARD',j)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',j)and e('ZREVRANGE',j)))))and type(t('ZREM',o,i))=='number'then
if h then
b('ZADD',j,d+h,m)b('HSET',c,y,f(n,1,43)..g,'t:'..g,'+'..i)else
b('HDEL',c,y,'t:'..g)end
b('HDEL',k,m)x=l<2
v=1 end end elseif n then
h=b('HMGET',c,'d:'..i,'e:'..m)local w,r,u,h=h[1],h[2]if w and r and s(w)==105 and f(w,2,37)==g and tonumber(f(w,38,53))>d then
if s(r)==35 then
u=f(r,3,38)==m and s(r,2)else
h=q(r)u=not h.parent and not h.pos and h.body==m and(h.refs>1 or h.grace==0)and h.refs end end
if u and u>1 and u<=64 then
if e('HSET',c)and e('HDEL',c)and type(t('ZREM',o,i))=='number'then
if h then
h.refs=u-1
r=l(h)else
r='#'..string.char(u-1)..f(r,3)end
b('HSET',c,y,n..g,'t:'..g,'+'..i,'e:'..m,r)b('HDEL',c,'d:'..i)v=1 end elseif u==1 then
local d=b('HLEN',k)if e('HDEL',c)and e('HDEL',k)and(d>1 or(e('ZCARD',j)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',j)and e('ZREVRANGE',j)))))and type(t('ZREM',o,i))=='number'then
local a={y,'e:'..m,'d:'..i,'t:'..g}for b=44,#n,36 do
a[#a+1]='t:'..f(n,b,b+35)end
for d=1,#a,1e3 do
b('HDEL',c,unpack(a,d,math.min(#a,d+999)))end
b('HDEL',k,m)x=d<2
v=1 end end end end else
local A,T,aa,ab=bit.band,bit.bor,bit.lshift,bit.rshift
if h==56 then
local C=t('HGET',m,'n:'..a.lane..':'..a.name)local D,U,M,g=type(C)=='string'and{},{},{},0
for a=1,D and E or 0 do
local a=B[a]local c=s(a,15)==56 and s(a,35)if not c then
D=nil
break end
local b=f(a,1,34)if c~=35 and M[b]then
M[b][#M[b]+1]=a else
g=g+1
D[g]='r:'..b
U[g]=a
if c~=35 then
M[b]={a}end end end
local F,Z={}if D and E>1 then
if b('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,1)[1]then
D=nil else
F=b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,math.min(E,128))end end
if D then
i.gid=C
D[g+1],D[g+2],D[g+3]='#bin','timers','history'local V=t('HMGET',c,unpack(D))if V[g+1]=='2'then
local ad,ac,ae,_,G,u,H,O,m,R,I,N,E,K,z,h,B,P,W='"lane":"'..a.lane..'","refs":','{\n"lane":"'..a.lane..'","refs":','\n"groups":{"'..C..'":{"root":"','"'..C..'":',{},{},{},{},{},{},{},{},0,0,0,0,0,0,0
local J,X,S
local Y,Q={},{}for b=1,g do
local a=V[b]local c=a and Y[a]if not a or s(a)~=64 then
I[#I+1]=b elseif not c then
Y[a]=b
Q[#Q+1]=a elseif type(c)=='table'then
c[#c+1]=b else
Y[a]={c,b}end end
for e=1,#Q,96 do
local n={}for a=1,math.min(#Q-e+1,96)do
n[a]='P:'..Q[e+a-1]end
local g=b('HMGET',c,unpack(n))for o=1,#n do
local j,g,x=Q[e+o-1],g[o]local p=Y[j]local F=type(p)=='number'local Q=F and p or p[1]local v=U[Q]local t,y,L,e=f(v,1,34),f(v,36),s(g or'',1,2)if F and s(v,35)~=35 then
local a=M[t]for b=1,#a==e and e or 1 do
F=F and#a==e and tonumber(f(a[b],35),16)==b-1 end
y=tostring(e)end
local k=(L==126 or L==33)and e and e>0 and e<=64 and 3+(L==33 and 19 or 16)*e
local i=k and F and e==tonumber(y)and r(g,ac,k,true)==k and k+#ac
if i and r(g,'1,\t"n":'..y..',"bytes":',i,true)==i then
local l,a=w(g,'^(%d+),"body":"()',i+16+#y)local c=a and r(g,j,a,true)==a and r(g,',\t"ref":',a+37,true)local b,a
if c then
b,a=w(g,'^,\t"ref":"([@#]%d+)","grace":(%d+),',c)end
local c,i=r(g,ae..t..'","due":',c or#g,true)local k,c=i and w(g,'^(%d+)[,}]',i+1),a~='0'if b and k and tonumber(k)>d and r(g,'\n',i+1,true)==#g-2 and(not c or s(b)==35)and(J==nil or J==c)then
J=c
x=true
z=z+1
O[z]=j
if c then
if a~=X then
X,S=a,string.format('%d',d+a)end
H[B+1]=S
H[B+2]=j
B=B+2
u[h+1]=n[o]u[h+2]='~'..f(g,2,2+16*e)..'{"n":'..y..',"bin":true,"enc":true,"bytes":'..l..','..ad..'0,"body":"'..j..'","ref":"'..b..'","grace":'..a..',"untilMs":'..S..',"groups":{'.._..'"+'..t..'"}}'h=h+2
P=P+e-1 else
R[#R+1]=f(g,3,2+16*e)m[#m+1]=n[o]m[#m+1]='packet-reference:'..b
m[#m+1]=D[Q]end end elseif i then
local b=r(g,',',i,true)local e=b and tonumber(f(g,i,b-1))local a=e and e>1 and r(g,',\n"groups":{',b,true)if a and s(g,a+12)~=10 then
local a,a=r(g,_,a+12,true)local c='{"root":"'..t..'","due":'local j=a and f(g,a+1,a+#c)==c and w(g,'^(%d+)[,}]',a+#c+1)local c=j and tonumber(j)>d and r(g,'\n',a+#c+1,true)if c then
x=true
u[h+1]=n[o]u[h+2]=f(g,1,i-1)..(e-1)..f(g,b,a)..'"+'..t..'"'..f(g,c)h=h+2 end end elseif k and not r(g,'"+'..t,k,true)then
local e,i,w,D=q(f(g,k)),e,{},{}local a,q,v,I=e.bin and e.lane==a.lane and e.groups and e.groups[C],0,0,{}if type(a)~='table'or a.special or(J~=nil and J~=(e.grace>0))or(e.grace>0 and s(e.ref)~=35)or e.separate or e.expired or e.patch or e.clock or e.ttl or e.map or e.times then
a=nil end
if a and not e.sparse then
if a.root~=t or a.due<=d then
a=nil elseif not F or tonumber(y)~=i then
local g={}for d,c in pairs(e.groups)do
local b={last=i,parts={},nt=0}if c=='r'then
if e.fair and(type(e.fair.c)~='number'or e.at and d~=C)then
a=nil
break end
b.last=0
b.key=(e.fair and d..'|2|'..e.fair.k..'\001'..e.order..':'..string.format('%d',e.fair.c*(i-0))..'x'..(i-0)..':'..j or d..(e.at and'|1|'or'|0|')..e.order..':'..j)b.nt=e.ex and i or 0 elseif type(c)=='string'then
b.lo=-1
b.hi=-1
b.parts[1]={first=1,n=i,root=f(c,2)}else
c.first=1
c.n=i
b.parts[1]=c
b.nt=i end
g[d]=b end
e.groups=g
e.sparse=true
e.left=i
a=a and g[C]else
a=nil
x,J=true,e.grace>0
e.groups[C]='+'..t
e.refs=e.refs-1
G[#G+1]=C..':'..j
K=K+1-i
E=E+i
if e.refs==0 then
z=z+1
O[z]=j end
if e.refs>0 or J then
local a=k
if e.refs==0 then
a=3+16*i
e.untilMs=d+e.grace
e.kind=nil
e.fair=nil
e.ex=nil
e.at=nil
e.order=nil
e.seq=nil
e.due=nil
e.latest=nil
H[B+1]=e.untilMs
H[B+2]=j
B=B+2
P=P+i-1 end
u[h+1]=n[o]u[h+2]=(a==k and f(g,1,1)or'~')..f(g,2,a-1)..l(e)h=h+2 else
R[#R+1]=f(g,3,2+16*i)m[#m+1]=n[o]m[#m+1]='packet-reference:'..e.ref
for a,a in pairs(e.groups)do
m[#m+1]='r:'..(type(a)=='table'and a.root or f(a,2))end end end end
local function t(a,b)return a<=32 and A(aa(-1,a-1),ab(-1,32-math.min(b,32)))or 0,b>32 and A(aa(-1,math.max(a-32,1)-1),ab(-1,64-b))or 0 end
for b,b in ipairs(type(p)=='table'and p or{p})do
if not a then
break end
local i=U[b]local j,b=f(i,1,34),s(i,35)~=35 and M[f(i,1,34)]local c,h
local g=e.singles and r(e.singles,j,1,true)if g and g%48==2 then
if tonumber(f(e.singles,g+34,g+46))>d then
c,h=s(e.singles,g-1)-47,1 end
e.singles=f(e.singles,1,g-2)..f(e.singles,g+47)I[#I+1]='r:'..j else
for a,a in ipairs(a.parts)do
if a.root==j then
if a.due and a.due>d then
c,h=a.first,a.n end
break end end end
local d=b and#b or tonumber(f(i,36))if not c or d>h or(not b and d<h)then
a=nil
break end
if not b then
local b,c=t(c,c+d-1)if A(q,b)~=0 or A(v,c)~=0 then
a=nil
break end
q,v=q+b,v+c end
local g=#w
for e=1,d do
local d=b and tonumber(f(b[e],35),16)or e-1
if not d or d>=h then
a=nil
break end
w[g+e]=c+d
D[g+e]=b and b[e]or j..string.format('%02x',d)if b then
local b,c=t(c+d,c+d)if A(q,b)~=0 or A(v,c)~=0 then
a=nil
break end
q,v=q+b,v+c end end
if not a then
break end end
if a and(A(a.lo or 0,q)~=0 or A(a.hi or 0,v)~=0)then
a=nil end
local F,p,r,y=false,q,v
for b,b in pairs(a and e.groups or{})do
if b~=a then
F=true
p,r=A(p,b.lo or 0),A(r,b.hi or 0)end end
local M=p~=0 or r~=0
if a and M then
for b,b in pairs(e.groups)do
if b.closed or b.special then
a=nil end end
if a and e.grace>0 then
y=b('HGET',c,'packet-reference:'..e.ref)if not y or#y~=37+32*i or f(y,1,37)~=j then
a=nil end end end
if a then
x,J=true,e.grace>0
local c,x,b={},{},0
for e=1,M and#w or 0 do
local a,d,h=w[e]if F then
d,h=t(a,a)end
if not F or A(p,d)~=0 or A(r,h)~=0 then
local d=a
if L==33 then
d=1+A(s(g,2+16*i+3*a),63)end
b=b+1
x[b]=d
c[b]=f(g,16*d-13,16*d+2)w[b]=a
D[b]=D[e]end end
if b>0 and J then
if e.grace~=X then
X,S=e.grace,string.format('%d',d+e.grace)end
local d,i=string.format(string.rep('%08x-%04x-%04x-%04x-%08x%04x',b),struct.unpack('>'..string.rep('I4I2I2I2I4I2',b),table.concat(c))),'+'..C..':'for b=1,b do
local d,g,f=w[b],f(d,36*b-35,36*b),'~'..f(y,6+32*x[b],37+32*x[b])..D[b]u[h+1]='t:'..D[b]u[h+2]=i..g
h=h+2
if F then
for e,c in pairs(e.groups)do
for b,b in ipairs(c.parts)do
if c~=a and b.first<=d and d<b.first+b.n then
local a=b.root..string.format('%02x',d-b.first)f=f..a
u[h+1]='t:'..a
u[h+2]='+'..e..':'..g
h=h+2
break end end end end
u[h+1]=c[b]u[h+2]=f
h=h+2
H[B+1]=S
H[B+2]=g
B=B+2 end else
for a=1,b do
m[#m+1]=c[a]end end
for a=1,#I do
m[#m+1]=I[a]end
a.lo=T(a.lo or 0,q)a.hi=T(a.hi or 0,v)e.left=e.left-b
if b>0 then
e.lo=T(e.lo or 0,p)e.hi=T(e.hi or 0,r)for a,a in pairs(e.groups)do
local b={}for a,a in ipairs(a.parts)do
local c,d=t(a.first,a.first+a.n-1)if A(e.lo,c)==c and A(e.hi,d)==d then
m[#m+1]='r:'..a.root else
b[#b+1]=a end end
a.parts=b end end
local b=e.ex and a.last<i and i-a.last or 0
local d=b>0 and e.ex
if e.singles==''then
e.singles=nil
e.owner=nil elseif e.singles then
b=b+#e.singles/48
d=math.min(d or math.huge,tonumber(f(e.singles,36,48)))end
for c,c in ipairs(a.parts)do
if c.due then
local f,g=t(c.first,c.first+c.n-1)local a,e=A(f,a.lo),A(g,a.hi)if a==f and e==g then
c.due=nil
c.worker=nil else
b=b+c.n
while a~=0 do
a=A(a,a-1)b=b-1 end
while e~=0 do
e=A(e,e-1)b=b-1 end
if not d or c.due<d then
d=c.due end end end end
K=K+b-a.nt+(a.nt>0 and 1 or 0)-(b>0 and 1 or 0)a.nt=b
if e.left>0 then
u[h+1]=n[o]u[h+2]=f(g,1,k-1)..l(e)h=h+2 else
m[#m+1]=n[o]m[#m+1]='packet-reference:'..e.ref
z=z+1
O[z]=j end
if b>0 then
N[#N+1]=d
N[#N+1]=C..':'..j else
G[#G+1]=C..':'..j end
E=E+#w end end
if not x and k and s(v,35)==35 and r(g,_..'"+'..t..'"',k,true)and not r(g,'"sparse":true',k,true)then
local b=w(g,'"untilMs":(%d+)',k)x,i=true,nil
if not a.turn and(not b or tonumber(b)>d)then
W=W+math.min(tonumber(y),e)end end
if not x then
for a,a in ipairs(type(p)=='table'and p or{p})do
I[#I+1]=a end elseif i then
G[#G+1]=C..':'..j
K=K+1-e
E=E+e end end end
if F[1]then
F,Z=L(b,c,j,F,true)end
if F and(E>0 or not I[1])then
local d=z>0 and b('HLEN',k)or 1
if z<d and(E>0 or not F[1])or(e('ZCARD',j)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',j)and e('ZREVRANGE',j))))then
if K~=0 then
u[h+1]='timers'u[h+2]=(V[g+2]or 0)+K
h=h+2 end
if P>0 then
u[h+1]='history'u[h+2]=(V[g+3]or 0)+P end
if(not u[1]or e('HSET',c))and(B==0 or e('ZADD',j))and(z==0 or e('HDEL',k))and(not(m[1]or F[1])or e('HDEL',c))and(not F[1]or(e('ZREM',j)and e('HINCRBY',c)))and(not I[1]or(e('HDEL',c)and e('HDEL',k)and e('ZREM',o)and(e('ZCARD',j)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',j)and e('ZREVRANGE',j))))and e('HSET',c)and e('HINCRBY',c)and e('ZADD',y)and e('ZADD',o)and e('ZADD',j)and e('ZREM',n)and e('ZADD',n)and e('ZREM',j)and(not p or(e('ZADD',p)and e('ZREM',p)and e('ZRANGEBYSCORE',p)))))and(not N[1]or e('ZADD',o))and type(G[1]and t('ZREM',o,unpack(G))or t('HDEL',c,m[1]or'',unpack(m,2)))=='number'then
if not G[1]then
m={}end
for a=1,#u,1e3 do
b('HSET',c,unpack(u,a,math.min(#u,a+999)))end
if N[1]then
b('ZADD',o,unpack(N))end
if B>0 then
for a=1,#H,1e3 do
b('ZADD',j,unpack(H,a,math.min(#H,a+999)))end end
if z>0 then
for a=1,#O,1e3 do
b('HDEL',k,unpack(O,a,math.min(#O,a+999)))end end
x=z>=d or E==0 and F[1]~=nil
if m[1]and x and not I[1]and b('ZCARD',j)==0 and b('ZCARD',n)==0 and b('ZCARD',o)==0 and b('ZCARD',y)==0 then
b('DEL',c)if p then
b('DEL',p)end
x=false elseif m[1]then
local a=table.concat(R)for d=1,#a,8192 do
local a={struct.unpack(string.rep('c16',math.min(512,(#a-d+1)/16)),a,d)}a[#a]=nil
b('HDEL',c,unpack(a))end
for a=1,#m,1e3 do
b('HDEL',c,unpack(m,a,math.min(#m,a+999)))end end
if Z then
Z()end
if I[1]then
a.ids={}for b,b in ipairs(I)do
local b=U[b]for b,b in ipairs(s(b,35)~=35 and M[f(b,1,34)]or{b})do
a.ids[#a.ids+1]=b end end
i.done=E+W else
v=E+W end end end end end end elseif h==52 and E<=1e3 then
z=b('HGET',u,'p')local g=not z and b('HGET',m,'n:'..a.lane..':'..a.name)i.gid=g or nil
local m,N=g and not b('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,1)[1]and b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,math.min(E,128))if m then
local q,z,F,u,h,g=g..':',#g+37,{},{},{},0
for a=1,E do
local a=B[a]if#a==36 and s(a,15)==52 then
g=g+1
F[g]=a
u[g]='t:'..a else
h[#h+1]=a end end
u[g+1]='#bin'local O=t('HMGET',c,unpack(u))local B,H,I,J,l,C=O[g+1]or false,{},{},{},0,{}for c=1,(not B or B=='2')and g or 0 do
local b=O[c]if b and#b==z and r(b,q,1,true)==1 then
local a=f(b,-36)l=l+1
F[l]=F[c]u[l]=u[c]H[l]=b
I[l]=a
J[l]=B and struct.pack('>I4I2I2I2I6',tonumber(f(a,1,8),16),tonumber(f(a,10,13),16),tonumber(f(a,15,18),16),tonumber(f(a,20,23),16),tonumber(f(a,25),16))or's:'..a elseif b and#b==z+1 and not a.turn and r(b,'+'..q,1,true)==1 then
C[#C+1]=f(b,-36)elseif b then
h[#h+1]=F[c]end end
local R,E,K,P,D=l>0 and b('HMGET',c,unpack(J)),' ',-1
local Q,z,G,q,A,M,g={},{},{},{},0,0,0
for a=1,l do
local c,b=F[a],R[a]if b and not(r(b,E,K,true)and r(b,c,K-36,true)==#b+K-35)then
local a,a=r(b,',false,"'..c..'"',45,true)E=a and s(b,44)==33 and f(b,a)or' 'K=-#E
P=(tonumber(w(E,'^",(%d+),'))or 0)>d
D=w(E,',(%d+)%]$')D=D and string.format('%d',d+D)end
if b and P and not Q[c]then
Q[c]=true
g=g+1
local d,e=H[a],I[a]if g<a then
H[g]=d
I[g]=e end
if D then
z[A+1]=J[a]z[A+2]=f(b,1,43)..c
z[A+3]=u[a]z[A+4]='+'..d
A=A+4
G[M+1]=D
G[M+2]=e
M=M+2 else
q[#q+1]=J[a]q[#q+1]=u[a]end else
h[#h+1]=c end end
local f,l=0,C[1]and t('ZMSCORE',j,unpack(C))or C
for a=1,l.err and 0 or#C do
if not l[a]or tonumber(l[a])>d then
f=f+1 end end
if not O.err and not l.err and(not B or B=='2')and(g>0 or not h[1])then
if m[1]then
m,N=L(b,c,j,m,B)end
local d=b('HLEN',k)if m and(g<d or(e('ZCARD',j)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',j)and e('ZREVRANGE',j)))))and e('HDEL',k)and(A==0 or(e('HSET',c)and e('ZADD',j)))and(not(q[1]or m[1])or e('HDEL',c))and(not m[1]or(e('ZREM',j)and e('HINCRBY',c)))and(not h[1]or(e('HDEL',c)and e('HDEL',k)and e('ZREM',o)and(e('ZCARD',j)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',j)and e('ZREVRANGE',j))))and e('HSET',c)and e('HINCRBY',c)and e('ZADD',y)and e('ZADD',o)and e('ZADD',j)and e('ZREM',n)and e('ZADD',n)and e('ZREM',j)and(not p or(e('ZADD',p)and e('ZREM',p)and e('ZRANGEBYSCORE',p)))))and type(g>0 and t('ZREM',o,unpack(H,1,g))or t('HDEL',c,''))=='number'then
for a=1,#G,1e3 do
b('ZADD',j,unpack(G,a,math.min(#G,a+999)))end
for a=1,#z,1e3 do
b('HSET',c,unpack(z,a,math.min(#z,a+999)))end
for a=1,#q,1e3 do
b('HDEL',c,unpack(q,a,math.min(#q,a+999)))end
if g>0 then
b('HDEL',k,unpack(I,1,g))end
if N then
N()end
x=(g>0 or m[1]~=nil)and g>=d
if h[1]then
a.ids=h
i.done=g+f else
v=g+f end end end end end end elseif g=='e:claim'then
if a.decode and a.limit>0 and not a.previous and not B and not(a.fair and a.coalesced)then
local P,al,ad,Q,A=bit.band,bit.lshift,bit.rshift,a.lane,a.limit
z=b('HGET',u,'p')local g=not z and b('HGET',m,'n:'..Q..':'..a.name)local m=g and b('HGET',m,'g:'..g)i.gid,i.raw=g or nil,m or nil
local F,am=m and r(m,'"capacity":false',1,true)and not r(m,'"paused":true',1,true)and w(m,'"ackTimeoutMs":(%d+)'),A<16 and 16 or A>256 and 256 or A
if m and not F then
local e=q(m)i.policy=e
local f,g=e.capacity,e.used or'0'local e=e.paused or(f and not e.slice and not e.credit and e.start==d-d%(e.seconds*1e3)and(#g>#f or(#g==#f and g>=f)))local c=e and not a.probe and t('HGET',c,'#bin')if e and not a.probe and(not c or c=='2')and not b('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,1)[1]and not b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,1)[1]then
v={}end end
if F then
i.links=b('HGET',h,'l'..Q)or'[]'i.due=i.links=='[]'and b('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,am)or nil
if not i.due or i.due[1]then
F=nil end end
if a.fair then
local C,R=KEYS[15],KEYS[16]if F then
local a='['..g..'|3|'i.moved=b('ZRANGEBYLEX',n,a,a..string.format('%016d',d)..'~','LIMIT',0,math.max(256,2*A))if i.moved[1]then
F=nil end end
local M,G=F and b('HGET',R,g),math.min(A,8)+1
local z=F and b('ZRANGEBYLEX',C,'['..g..'|','('..g..'}','LIMIT',0,G)or{}if F and not z[1]then
local f=t('HGET',c,'#bin')or false
local d,g=(not f or f=='2')and b('EXISTS',C)==0 and b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,am)if d and d[1]then
d,g=L(b,c,j,d,f)end
if d and(not d[1]or(e('HDEL',c)and e('ZREM',j)and e('HINCRBY',c)and(e('ZCARD',j)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',j)and e('ZREVRANGE',j))))))then
if g then
g()end
x=d[1]~=nil
v=a.probe and A>1 and b('ZCARD',n)==0 and-11 or{}end elseif F then
i.clock=M
M=tonumber(M)or 1e12
local au,aG,ae,af,an,S,ag,av,ao,aw,ap,ah,aH,ax,h,J,Z,ay,aI,D,V,ai,B,x,_,aq,az,aJ=g..'|2|',#g+2,#g+18,#g+4,a.maxCost,{},{},{},{},{},{},{},{},{},0,A,0,{},{},1,0,1
local aA,aB
local N,W,aS,aK,ar,H,aj,aL,A,X,I,O,aC,u,E,m,T,U,ak,aT={},1,#z<G and math.ceil(A/#z)or 1,1,false,false,false,false,{},0,0,{},{},{},{},0,0,0
local Y,aD,as=string.format('%d',d+F),a.worker and l(a.worker),a.seed
local aM,aN,aU,aV,aW='",'..Y..','..(aD or'false'),'"'..g..'":"r"','{\n"lane":"'..Q..'","refs":',tonumber(f(as,3,8),16),'t:'..f(as,1,2)..'%06x'..f(as,9)local K,aa
local ab,aO,at,aE='"]',aM..']',' 'local aP,aQ,aR,aF,F,ac=nil,0,0,1,0,0
repeat
local o,j=h+1,{}while J>0 and h-o<255 do
local d=z[D]if not d and G and#z==G then
local a=z[G]G=math.min(J,256)+1
z=b('ZRANGEBYLEX',C,'('..a,'('..g..'}','LIMIT',0,G)D,V=1,0
d=z[1]if not d then
G=nil end end
if d and(D>V or az)then
local a=f(d,aG,ae-1)if a~=aA then
aA,aB=a,tonumber(a)end end
local a,i,e,g,p,q=N[W]if a and(not d or a.tag<aB)then
W=W+1
i,p,q=a.key,a.tag,a.open
B,x=a.list,a.row
e,g=B[x],B[x+1]V=D-1 elseif not d then
aL=true
break else
a=nil
i,p=f(d,ae),aB
if D>V then
local a,c=D,D+math.min(ai,J)-1
while a<c and z[a+1]and f(z[a+1],aG,ae-1)==aA do
a=a+1 end
local d=f(z[a],ae)az=false
if a<c and not aJ then
local b,e=a,d
while b<c and z[b+1]do
local a=f(z[b+1],ae)if a<=e then
break end
b,e=b+1,a end
if b-D>2 then
a,d,az=b,e,true end end
aq=a>D and 2*(a-D+1)or math.min(h>0 and 256 or 3,math.ceil(aS/aK)+1)B=b('ZRANGEBYLEX',n,'['..au..i..'\001','('..au..d..'\002','LIMIT',0,aq)V,x,ai=a,1,math.min(256,4*ai)local a=B[1]and r(B[1],'\001',1,true)_=a and f(B[1],af,a-1)end
local a=x
while _ and _~=i do
x=x+1
local a=B[x]and r(B[x],'\001',1,true)_=a and f(B[x],af,a-1)end
e=B[x]g=e and B[x+1]if not g and#B==aq and a>1 then
e=nil
V,ai,aJ=D-1,1,true elseif not e then
H=true
break else
D=D+1
if g then
local a=r(g,'\001',1,true)_=f(g,af,a-1)if _==i then
q=#B==aq
if V<D then
ai=1 end else
g=nil end end end end
if e then
local u,m=af+#i,s(e,-37)==64
if K==nil then
K=m and'2'or t('HGET',c,'#bin')or false
if K and K~='2'then
H=true
break end end
local l=f(e,r(e,':',u+18,true)+1,m and-39 or-38)local d,c,k=ay[l],1
if m then
c=aI[l]if not c then
d,c=w(l,'^(%d+)x(%d+)$')d,c=tonumber(d),tonumber(c)ay[l]=d
aI[l]=c end
aK=c elseif not d then
d=tonumber(l)ay[l]=d end
if c>J or an and Z+d>an and(m or Z>0)then
k=m and math.min(c,J)or 0
if an and m then
k=math.min(k,math.max(math.floor((an-Z)*c/d),Z>0 and 0 or 1))end
ar=k<c
if k==0 then
break end
d=d/c*k end
Z=Z+d
J=J-(k or c)h=h+1
local l=f(e,-36)S[h]=e
ag[h]=i
av[h]=d
ao[h]=p
aw[h]=l
if m then
ax[h]=k or c
j[h-o+1]='P:@'..l else
j[h-o+1]=K and struct.pack('>I4I2I2I2I6',tonumber(f(l,1,8),16),tonumber(f(l,10,13),16),tonumber(f(l,15,18),16),tonumber(f(l,20,23),16),tonumber(f(l,25),16))or's:'..l end
if x>1 and B[x-1]==S[h-1]then
aH[h]=true end
if a then
ah[h]=true
if g then
if f(g,1,u)~=f(e,1,u)then
g=nil end elseif q then
local c=J>0 and math.min(256,math.ceil(J/c/math.min(#z,#N-W+2))+1)or 1
local b=b('ZRANGEBYLEX',n,'('..e,'('..au..i..'\002','LIMIT',0,c)g=b[1]a.list=b
a.row=0
a.open=#b==c end elseif g then
a={key=i,list=B,row=x,open=q}end
x=x+1
if a then
ap[h]=a
if g then
a.row=a.row+1
a.tag=p+1e3*d
local b=#N
if b<W or N[b].tag<=a.tag then
N[b+1]=a else
local c=W
while c<b do
local d=math.floor((c+b)/2)if N[d].tag<=a.tag then
c=d+1 else
b=d end end
table.insert(N,c,a)end
ah[-h]=true end end
if ar then
break end end end
if h<o then
break end
local i=#j
if K and not aa then
j[i+1],j[i+2],j[i+3]='#bin','ready','timers'end
local n=t('HMGET',c,unpack(j))if n.err then
H=true
break end
if K and not aa then
aa={n[i+2],n[i+3]}if n[i+1]~='2'then
H=true
break end end
local p={'t:'..as}if h>1 then
for a=1,i do
p[a]=(aV+(o+a-2)*10368889)%16777216 end
p={struct.unpack(string.rep('c38',i),string.format(string.rep(aW,i),unpack(p)))}end
for c=o,h do
local i,B=c-o+1
local i,D,j,C=n[i],j[i],p[i],ax[c]if i and C then
local x,c,o,h=S[c],f(j,3),af+#ag[c],aU
local n,v,j=f(x,-37),s(i,1,2)if(v==126 or v==33)and j and j>0 and j<=64 then
local y=2+16*j
local t,z=y+1+(v==33 and 3*j or 0),f(c,1,14)..'8'..f(c,16,34)local p,F,c
if C==j and f(i,t,t+#h-1)==h then
p,F,c=w(i,'^%d+,\t"n":(%d+),"bytes":(%d+),()',t+#h)end
local o='"body":"'..n..'","order":"'..f(x,o+1,r(x,':',o+18,true)-1)..'"'local h
if c and tonumber(p)==j and f(i,c,c+#o-1)==o then
c=c+#o
local a=v==33 and tonumber((w(i,'^,"latest":(%d+),',c)))h=(v==126 or a and a<=d)and r(i,',\t"ref":',c,true)end
c=h and r(i,',\t"ex":',h+2,true)h=c and r(i,',\n"groups":',c+2,true)local p,c,G,H,o=h and f(i,c+2,h-1)if p then
c,G=w(p,'^"ex":(%w+),"at":(%w+),')end
if c and(c=='false'or tonumber(c)>d)and G=='false'then
H,o=r(i,aN,h+11,true)end
if o then
local a=tonumber(F)if X>0 and a>67108864-I then
aj=true
break end
I=I+a
local a,b='"root":"'..z..'","due":'..Y,f(i,3,y)u[m+1]=D
u[m+2]=f(i,1,2)..b..f(i,y+1,o-3)..'{'..a..(aD and',"worker":'..aD or'')..'}\n'..f(i,o+1)u[m+3]='r:'..z
u[m+4]=n
m=m+4
T=T+1-j
if c=='false'then
U=U+j-1 end
B=j
local c=#A+1
A[c]={'{'..p..','..a..'}',false,false,b,v==33 and f(i,y+1,t-1)}O[#O+1]=n
aC[#O]=c
E[#E+1]=Y
E[#E+1]=g..':'..n elseif r(i,aN,t,true)or s(i,t+1)==34 then
local c=q(f(i,t))local h=c.bin and c.seq and c.lane==Q and c.groups and c.groups[g]if h and c.bytes and(not c.ex or c.ex>d)and(v==126 or c.latest and c.latest<=d)and type(c.fair and c.fair.c)=='number'and not(c.separate or c.expired or c.patch or c.clock or c.ttl or c.map or c.times)then
local q,w=tonumber(Y),not c.sparse and j<=C
if w then
h=h=='r'and(c.fair and g..'|2|'..c.fair.k..'\001'..c.order..':'..string.format('%d',c.fair.c*(j-0))..'x'..(j-0)..':'..n or g..(c.at and'|1|'or'|0|')..c.order..':'..n)==x and{root=z,due=q,worker=a.worker}or nil
c.groups[g]=h elseif not c.sparse then
local e={}for d,b in pairs(c.groups)do
local a={last=j,parts={},nt=0}if b=='r'then
if c.fair and(type(c.fair.c)~='number'or c.at and d~=g)then
h=nil
break end
a.last=0
a.key=(c.fair and d..'|2|'..c.fair.k..'\001'..c.order..':'..string.format('%d',c.fair.c*(j-0))..'x'..(j-0)..':'..n or d..(c.at and'|1|'or'|0|')..c.order..':'..n)a.nt=c.ex and j or 0 elseif type(b)=='string'then
a.lo=-1
a.hi=-1
a.parts[1]={first=1,n=j,root=f(b,2)}else
b.first=1
b.n=j
a.parts[1]=b
a.nt=j end
e[d]=a end
c.groups=e
c.sparse=true
c.left=j
h=h and e[g]end
if h and not w and(h.key~=x or h.special)then
h=nil end
local d,r,p,o,D=h and not w and h.last,q
if d then
o=math.min(j,d+C)p=0
if c.ex and o<j then
p=j-o
r=math.min(q,c.ex)end
D=a.limit==1 and c.grace>0 and not h.parts[1]and not h.closed and#Y==13 and not next(c.groups,next(c.groups))and(not c.singles or c.owner==a.worker and q>=tonumber(f(c.singles,-13)))if D then
c.singles=(c.singles or'')..string.char(48+d)..z..Y
c.owner=a.worker
p=p+#c.singles/48
r=math.min(r,tonumber(f(c.singles,36,48)))end end
if h and d and not D then
if c.singles then
local b=h.parts
for a=1,#c.singles,48 do
b[#b+1]={first=s(c.singles,a)-47,n=1,root=f(c.singles,a+1,a+34),due=tonumber(f(c.singles,a+35,a+47)),worker=c.owner}end
c.singles=nil
c.owner=nil end
local function b(a,b)return a<=32 and P(al(-1,a-1),ad(-1,32-math.min(b,32)))or 0,b>32 and P(al(-1,math.max(a-32,1)-1),ad(-1,64-b))or 0 end
local f=h.parts
local e=#f
for a=1,e do
local a=f[a]if a.due then
local b,c=b(a.first,a.first+a.n-1)if P(h.lo or 0,b)~=0 or P(h.hi or 0,c)~=0 then
h=nil
break end
p=p+a.n
if a.due<r then
r=a.due end end end
local b=f[e]if b and not b.due and c.grace==0 then
if h then
h.closed=(h.closed or'')..b.root..string.char(47+b.first,46+b.first+b.n)end
e=e-1 end
f[e+1]={first=d+1,n=o-d,due=q,root=z,worker=a.worker}p=p+o-d end
local s,q,C,D=h and{bin=true,kind=c.kind,fair=c.fair,at=c.at,ex=c.ex,root=z,due=q,enc=c.enc}if h and d then
s.first,s.count=d+1,o-d end
if h and d and o-d<j then
q=Q..(c.at and'|1|'or'|0|')..'r'..(a.shardIndex or 0)..n..c.seq
s.frame=q
if(a.cache or c.reader)and e('HEXISTS',k)then
C=b('HEXISTS',k,n)==1
if not C then
h=nil end
for a,a in ipairs(a.cache or{})do
D=D or a==q end end end
if h then
if X>0 and c.bytes>67108864-I then
aj=true
break end
I=I+c.bytes
local b,e,k=#A+1,l(s),f(i,3,y)if D then
A[b]={e}elseif C and a.flight and(a.flight==c.reader or(a.window and a.window==c.window))then
A[b]={e,false,false,false,false,n,q}else
A[b]={e,false,false,k,v==33 and f(i,y+1,t-1)}if q and a.flight and c.bytes<=65536 then
c.reader=a.flight
c.window=a.window
A[b][6]=n end
O[#O+1]=n
aC[#O]=b end
B=j
if w then
T=T+1-j
if not c.ex then
U=U+j-1 end else
h.last=o
if o==j then
h.key=nil else
h.key=(c.fair and g..'|2|'..c.fair.k..'\001'..c.order..':'..string.format('%d',c.fair.c*(j-o))..'x'..(j-o)..':'..n or g..(c.at and'|1|'or'|0|')..c.order..':'..n)end
ak,aT=h.key~=x and h.key,h.key==x
T=T+d-o+(h.key and 0 or 1)U=U+p-h.nt+(h.nt>0 and 1 or 0)-1
h.nt=p
B=o-d end
u[m+1]='r:'..z
u[m+2]=n
u[m+3]='P:'..n
u[m+4]=f(i,1,2)..k..f(i,y+1,t-1)..l(c)m=m+4
E[#E+1]=r
E[#E+1]=g..':'..n end end end end elseif i then
if not r(i,ab,-#ab,true)then
ab=w(i,'",false,false,false,%d+%]$')or'"]'aO=aM..(#ab>2 and f(ab,20)or']')end
local a=#i-#ab-37
local e=a-#at+1
if r(i,at,e,true)~=e then
local b,c
at,b,c=w(f(i,a-21,a),'(,([^,]+),(%a+),")$')aE=c=='true'if not(aE or c=='false')or b~='false'and(tonumber(b)or 0)<=d then
at,a=' 'end end
if a and s(i,44)==33 then
local e=aw[c]if c>aR then
local a=math.min(h,c+3,c+math.max(0,math.floor((67108864-I)/aF)-1))for b=c+1,K and a or c do
if ax[b]then
a=b-1
break end end
aP=b('HMGET',k,unpack(aw,c,a))aQ,aR=c-1,a end
local d=aP[c-aQ]if d then
local b=#d
if b>aF then
aF=b end
if aE then
local a,c,d,e=s(d,11,14)b=math.max(b,((a*256+c)*256+d)*256+e)end
I=I+b
if I>67108864 and X>0 then
aj=true
break end
local a,b=f(i,1,a-2)..',false,"'..f(j,3)..aO,g..':'..e
u[m+1]=D
u[m+2]=a
u[m+3]=j
u[m+4]=b
E[m/2+1]=Y
E[m/2+2]=b
m=m+4
A[c]={f(a,45),d,e}B=1 end end end
if aj then
break end
if not B then
H=true
break end
X=X+B
F=c
if N[1]then
if not ah[c]then
ac=c end
local a=ap[c]if a then
a.first=a.first or c
a.last=c
a.taken=(a.taken or 0)+1 end else
ac=c end end until ar or H or aj or aL or J==0
if O[1]and F>0 then
local b=b('HMGET',k,unpack(O))for a=1,#O do
if b[a]then
A[aC[a]][2]=b[a]else
F=0 end end end
if F>0 then
local w,J=b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,am)if w[1]and not H then
w,J=L(b,c,j,w,K)end
M=math.max(M,ao[F])local z,D,q,h,r,l,s,L,x,G,f,B=F<h or ar or H or N[W]or z[D]or(G and#z==G and b('ZRANGEBYLEX',C,'('..z[G],'('..g..'}','LIMIT',0,1)[1]),{},{},{},{},{},0
for b=1,F do
local a=ap[b]if not a or a.last==b then
local c,a=ag[b],ao[b]+1e3*av[b]if a~=L then
L,x=a,string.format('%016.0f',a)G,f=z and a>M and'p'..x,nil end
local d=g..'|'..c
if ah[-b]or ak and b==F then
r[s+1]=d
r[s+2]=x
s=s+2
h[#h+1]='0'h[#h+1]=g..'|'..x..c elseif G then
r[s+1]=d
r[s+2]=G
s=s+2
if not f then
local b,b=math.frexp(a-M)f=D[b]if not f then
f={tag=a,value=x}D[b]=f elseif f.tag<a then
f.tag,f.value=a,x end
B=#f end
B=B+1
f[B]=c else
l[#l+1]=d end end end
local x,G
for a=1,ac,ac>3 and ac-1 or 1 do
if not ah[a]then
q[#q+1]=g..'|'..string.format('%016.0f',ao[a])..ag[a]end end
if ac>3 then
x,G=q[1],q[2]q={}end
local B=not z and redis.acl_check_cmd('UNLINK',C,R)and not b('ZRANGEBYLEX',C,'-','('..g..'|','LIMIT',0,1)[1]and not b('ZRANGEBYLEX',C,'['..g..'~','+','LIMIT',0,1)[1]if not B then
for a,a in pairs(D or{})do
for b=1,#a,128 do
local b=table.concat(a,'\001',b,math.min(#a,b+127))h[#h+1]='0'h[#h+1]=g..'}'..a.value..(#a>1 and'\001'or'')..b end end
local c,j,d,f,a=z and 128 or 1e3,'['..g..'}','('..g..(z and'}'..string.format('%016.0f',M+1)or'~'),4
repeat
local d=b('ZRANGEBYLEX',C,j,d,'LIMIT',0,f)a=#d==f
for d,d in ipairs(d)do
if c<=0 then
a=true
break end
q[#q+1]=d
local h,e,a=string.sub(d,#g+2,#g+17),string.sub(d,#g+18),1
if string.byte(e)~=1 then
l[#l+1]=g..'|'..e else
local c={}a=0
for b in string.gmatch(string.gsub(e,'\001','\001'..g..'|'),'[^\001]+')do
a=a+1
c[a]=b end
h='p'..h
local b=b('HMGET',R,unpack(c))for a=1,a do
if b[a]and string.byte(b[a])==112 and b[a]<=h then
l[#l+1]=c[a]end end end
c=c-a
j='('..d
f=string.byte(e)==1 and 4 or 128 end until not a or c<=0
if not z and not a then
l[#l+1]=g elseif X>0 then
r[#r+1]=g
r[#r+1]='0000000000000000000000000000000000000000000000000'..string.format('%016.0f',M)..string.sub(i.clock or'',66)end end
local f,s,g={},{}for a=1,F+1 do
local b=a<=F and ap[a]local c=b and b.taken>3
if g and(a>F or c or not aH[a])then
if a-g>3 then
f[#f+1]=g
f[#f+1]=a-1 else
for a=g,a-1 do
s[#s+1]=S[a]end end
g=nil end
if c then
if b.last==a then
f[#f+1]=b.first
f[#f+1]=a end else
g=g or a end end
if w and e('HSET',c)and e('ZADD',o)and(not ak or e('ZADD',n))and(not(f[1]and s[1])or e('ZREM',n))and(B or(not x or e('ZREMRANGEBYLEX',C))and(not q[1]or e('ZREM',C))and(not h[1]or e('ZADD',C))and(not l[1]or e('HDEL',R))and e('HSET',R))and(not w[1]or H or(e('HDEL',c)and e('ZREM',j)and e('HINCRBY',c)))and(not H or(e('HDEL',c)and e('HDEL',k)and e('ZREM',o)and(e('ZCARD',j)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',j)and e('ZREVRANGE',j))))and e('HSET',c)and e('HINCRBY',c)and e('ZADD',y)and e('ZADD',o)and e('ZADD',j)and e('ZREM',n)and e('ZADD',n)and e('ZREM',j)and(not p or(e('ZADD',p)and e('ZREM',p)and e('ZRANGEBYSCORE',p)))))and type(f[1]and t('ZREMRANGEBYLEX',n,'['..S[f[1]],'['..S[f[2]])or t('ZREM',n,unpack(s)))=='number'then
for a=3,#f,2 do
b('ZREMRANGEBYLEX',n,'['..S[f[a]],'['..S[f[a+1]])end
if f[1]and s[1]then
b('ZREM',n,unpack(s))end
if aa then
if T~=0 then
u[m+1]='ready'u[m+2]=(aa[1]or 0)+T
m=m+2 end
if U~=0 then
u[m+1]='timers'u[m+2]=(aa[2]or 0)+U end end
for a=1,#u,1e3 do
b('HSET',c,unpack(u,a,math.min(#u,a+999)))end
for a=1,#E,1e3 do
b('ZADD',o,unpack(E,a,math.min(#E,a+999)))end
if ak then
b('ZADD',n,0,ak)end
if B then
b('UNLINK',C,R)else
if x then
b('ZREMRANGEBYLEX',C,'['..x,'['..G)end
for a=1,#q,1e3 do
b('ZREM',C,unpack(q,a,math.min(#q,a+999)))end
for a=1,#h,1e3 do
b('ZADD',C,unpack(h,a,math.min(#h,a+999)))end
for a=1,#l,1e3 do
b('HDEL',R,unpack(l,a,math.min(#l,a+999)))end
for a=1,#r,1e3 do
b('HSET',R,unpack(r,a,math.min(#r,a+999)))end end
if H then
local c,a={},0
for b=1,F do
c[ag[b]]=b
a=a+av[b]end
i.partial,i.old,i.layout={A,X,I,a,c},w,K
i.tried,i.clock=true,nil else
if J then
J()end
v=A
if a.leaseClock then
A[#A+1]=d end end end end end else
local ae=a.scheduled
if F then
local T=g..(ae and'|1|'or'|0|')local _,af,C,R='['..T,'['..T..string.format('%016d',d)..'~',b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,am)local B,u,I,K,aa,X,z,D,m,M,N,G,Y,U,ab,ag,S,h,O,V,ac={},0,0,{},{},{},{},{},0,0,0,string.format('%d',d+F),a.worker and l(a.worker),a.seed,'{\n"lane":"'..Q..'","refs":','"'..g..'":"r"','["'..g..'",','2'local J,H,Z,ah=false,false
local W=A>1 and math.ceil(A/64)or 1
local E=b('ZRANGEBYLEX',n,_,af,'LIMIT',0,W)if E[1]and s(E[1],-37)~=64 then
if A==1 or f(E[1],-42,-38)=='retry'then
H=true
local y=E[1]local i=f(y,-36)local m=f(y,-42,-38)~='retry'and t('HMGET',c,'#bin','s:'..i)if m and not m.err then
h,O=m[1]or false,true end
if O and(not h or h=='2')then
local A=h and struct.pack('>I4I2I2I2I6',tonumber(f(i,1,8),16),tonumber(f(i,10,13),16),tonumber(f(i,15,18),16),tonumber(f(i,20,23),16),tonumber(f(i,25),16))or's:'..i
local m,p=h and b('HGET',c,A)or m[2],U
if m then
local z,u,x,B=g..':'..i
if s(m,44)==33 then
local a,c=r(m,',"'..f(y,#T+1,-38)..'"',45,true)local a=a and f(m,45,a-1)if a and f(a,1,#S)==S and not r(a,'#',1,true)then
local b='false'x='false'if f(a,-12)~=',false,false'then
b,x=w(a,',([^,]+),(%a+)$')end
if x and(b=='false'or(tonumber(b)or 0)>d)then
u=a..',false,"'..p..'",'..G..','..(Y or'false')..(#m-c>2 and f(m,c+19)or']')end end else
local b=b('HMGET',c,'d:'..z,'e:'..i)local a=b[2]if a and b[1]=='r'..f(y,#g+2,-38)then
B=true
if s(a)==35 then
local b
b,x=w(a,',([^,]+),(%a+)%]$',-24)if x and f(a,3,38)==i and not r(a,'#',40,true)and(b=='false'or(tonumber(b)or 0)>d)then
u=S..f(a,40,-2)..',false,"'..p..'",'..G..']'end else
a=q(a)if not a.pos and not a.parent and a.body==i and not r(a.kind,'#',1,true)and(not a.ex or a.ex>d)then
x=a.enc and'true'u=l{g,a.kind,a.at,a.ex,a.enc or false,false,p,d+F}end end end end
local g=u and b('HGET',k,i)if C[1]then
C,R=L(b,c,j,C,h)end
if g and C and e('HSET',c)and e('ZADD',o)and(not C[1]or(e('HDEL',c)and e('ZREM',j)and e('HINCRBY',c)))and type(t('ZREM',n,y))=='number'then
if B then
b('HSET',c,'d:'..z,'i'..p..'000'..G..(a.worker or''),'t:'..p,z)else
b('HSET',c,A,f(m,1,44)..u,'t:'..p,z)end
b('ZADD',o,G,z)if R then
R()end
v={{u,g,i}}if a.leaseClock then
v[2]=d end end end end else
h,O=b('HGET',c,'#bin')or false,true
W=math.min(256,A)E=nil end end
while not J and not H do
E=E or b('ZRANGEBYLEX',n,_,af,'LIMIT',0,W)local j,n=#E,{}if j==0 then
if not O then
h,O=t('HGET',c,'#bin')or false,true
H=h and h~='2'end
J=true
break end
for b=1,j do
local a=E[b]if s(a,-37)==64 then
n[b]='P:'..f(a,-37)else
local a=f(a,-36)n[b]=h and struct.pack('>I4I2I2I2I6',tonumber(f(a,1,8),16),tonumber(f(a,10,13),16),tonumber(f(a,15,18),16),tonumber(f(a,20,23),16),tonumber(f(a,25),16))or's:'..a end end
if not V then
n[j+1],n[j+2],n[j+3]='#bin','ready','timers'end
local i=t('HMGET',c,unpack(n))if i.err then
H=true
break end
if not V then
V={i[j+2],i[j+3]}H=h~=(i[j+1]or false)h,O=i[j+1]or false,true
if H then
break end end
local x={}for h=1,j do
local p,i,L,C=E[h],i[h],n[h]local o=U
if u>0 then
ac=ac or tonumber(f(U,3,8),16)o=string.format('%s%06x%s',f(U,1,2),(ac+u*10368889)%16777216,f(U,9))end
if i and s(p,-37)==64 then
local n,t,j=f(p,-37),s(i,1,2)if(t==126 or t==33)and j and j>0 and j<=64 then
local v=2+16*j
local x,y=v+1+(t==33 and 3*j or 0),f(o,1,14)..'8'..f(o,16,34)local E,F,c
if j<=A-u and f(i,x,x+#ab-1)==ab then
E,F,c=w(i,'^%d+,\t"n":(%d+),"bytes":(%d+),()',x+#ab)end
local o='"body":"'..n..'","order":"'..f(p,#T+1,-39)..'"'local h
if c and tonumber(E)==j and f(i,c,c+#o-1)==o then
c=c+#o
local a=t==33 and tonumber((w(i,'^,"latest":(%d+),',c)))h=(t==126 or a and a<=d)and r(i,',\t"ref":',c,true)end
c=h and r(i,',\t"ex":',h+2,true)h=c and r(i,',\n"groups":',c+2,true)local E,c,H,O,o=h and f(i,c+2,h-1)if E then
c,H=w(E,'^"ex":(%w+),"at":(%w+),')end
if c and(c=='false'or tonumber(c)>d)and(H=='false')~=ae then
O,o=r(i,ag,h+11,true)end
if o then
local a=tonumber(F)if u>0 and a>67108864-I then
J=true
break end
I=I+a
local a,b='"root":"'..y..'","due":'..G,f(i,3,v)z[m+1]=L
z[m+2]=f(i,1,2)..b..f(i,v+1,o-3)..'{'..a..(Y and',"worker":'..Y or'')..'}\n'..f(i,o+1)z[m+3]='r:'..y
z[m+4]=n
m=m+4
M=M+1-j
if c=='false'then
N=N+j-1 end
C=j
local c=#B+1
B[c]={'{'..E..','..a..'}',false,false,b,t==33 and f(i,v+1,x-1)}K[#K+1]=n
aa[#K]=c
D[#D+1]=G
D[#D+1]=g..':'..n elseif r(i,ag,x,true)or s(i,x+1)==34 then
local F,c=A-u,q(f(i,x))local h=c.bin and c.seq and c.lane==Q and c.groups and c.groups[g]if h and c.bytes and(not c.ex or c.ex>d)and(t==126 or c.latest and c.latest<=d)and not c.fair and not(c.separate or c.expired or c.patch or c.clock or c.ttl or c.map or c.times)then
local r,E=tonumber(G),not c.sparse and j<=F
if E then
h=h=='r'and(c.fair and g..'|2|'..c.fair.k..'\001'..c.order..':'..string.format('%d',c.fair.c*(j-0))..'x'..(j-0)..':'..n or g..(c.at and'|1|'or'|0|')..c.order..':'..n)==p and{root=y,due=r,worker=a.worker}or nil
c.groups[g]=h elseif not c.sparse then
if a.layout and A>=64 and u>0 and t==126 then
J=true
break end
local e={}for d,b in pairs(c.groups)do
local a={last=j,parts={},nt=0}if b=='r'then
if c.fair and(type(c.fair.c)~='number'or c.at and d~=g)then
h=nil
break end
a.last=0
a.key=(c.fair and d..'|2|'..c.fair.k..'\001'..c.order..':'..string.format('%d',c.fair.c*(j-0))..'x'..(j-0)..':'..n or d..(c.at and'|1|'or'|0|')..c.order..':'..n)a.nt=c.ex and j or 0 elseif type(b)=='string'then
a.lo=-1
a.hi=-1
a.parts[1]={first=1,n=j,root=f(b,2)}else
b.first=1
b.n=j
a.parts[1]=b
a.nt=j end
e[d]=a end
c.groups=e
c.sparse=true
c.left=j
h=h and e[g]end
if h and not E and(h.key~=p or h.special)then
h=nil end
local o,w,q,d,A=h and not E and h.last,r
if o then
d=math.min(j,o+F)q=0
if c.ex and d<j then
q=j-d
w=math.min(r,c.ex)end
A=a.limit==1 and c.grace>0 and not h.parts[1]and not h.closed and#G==13 and not next(c.groups,next(c.groups))and(not c.singles or c.owner==a.worker and r>=tonumber(f(c.singles,-13)))if A then
c.singles=(c.singles or'')..string.char(48+o)..y..G
c.owner=a.worker
q=q+#c.singles/48
w=math.min(w,tonumber(f(c.singles,36,48)))end end
if h and o and not A then
if c.singles then
local b=h.parts
for a=1,#c.singles,48 do
b[#b+1]={first=s(c.singles,a)-47,n=1,root=f(c.singles,a+1,a+34),due=tonumber(f(c.singles,a+35,a+47)),worker=c.owner}end
c.singles=nil
c.owner=nil end
local function b(a,b)return a<=32 and P(al(-1,a-1),ad(-1,32-math.min(b,32)))or 0,b>32 and P(al(-1,math.max(a-32,1)-1),ad(-1,64-b))or 0 end
local f=h.parts
local e=#f
for a=1,e do
local a=f[a]if a.due then
local b,c=b(a.first,a.first+a.n-1)if P(h.lo or 0,b)~=0 or P(h.hi or 0,c)~=0 then
h=nil
break end
q=q+a.n
if a.due<w then
w=a.due end end end
local b=f[e]if b and not b.due and c.grace==0 then
if h then
h.closed=(h.closed or'')..b.root..string.char(47+b.first,46+b.first+b.n)end
e=e-1 end
f[e+1]={first=o+1,n=d-o,due=r,root=y,worker=a.worker}q=q+d-o end
local A,r,F,G=h and{bin=true,kind=c.kind,fair=c.fair,at=c.at,ex=c.ex,root=y,due=r,enc=c.enc}if h and o then
A.first,A.count=o+1,d-o end
if h and o and d-o<j then
r=Q..(c.at and'|1|'or'|0|')..'r'..(a.shardIndex or 0)..n..c.seq
A.frame=r
if(a.cache or c.reader)and e('HEXISTS',k)then
F=b('HEXISTS',k,n)==1
if not F then
h=nil end
for a,a in ipairs(a.cache or{})do
G=G or a==r end end end
if h then
if u>0 and c.bytes>67108864-I then
J=true
break end
I=I+c.bytes
local b,e,k=#B+1,l(A),f(i,3,v)if G then
B[b]={e}elseif F and a.flight and(a.flight==c.reader or(a.window and a.window==c.window))then
B[b]={e,false,false,false,false,n,r}else
B[b]={e,false,false,k,t==33 and f(i,v+1,x-1)}if r and a.flight and c.bytes<=65536 then
c.reader=a.flight
c.window=a.window
B[b][6]=n end
K[#K+1]=n
aa[#K]=b end
C=j
if E then
M=M+1-j
if not c.ex then
N=N+j-1 end else
h.last=d
if d==j then
h.key=nil elseif t==33 then
local a,b,d=s(i,v+3*d+1,v+3*d+3)h.key=g..(c.at and'|1|'or'|0|')..string.format('%016d',c.at+1024*a+4*b+ad(d,6))..':'..c.seq..':'..n else
h.key=(c.fair and g..'|2|'..c.fair.k..'\001'..c.order..':'..string.format('%d',c.fair.c*(j-d))..'x'..(j-d)..':'..n or g..(c.at and'|1|'or'|0|')..c.order..':'..n)end
Z,ah=h.key~=p and h.key,h.key==p
M=M+o-d+(h.key and 0 or 1)N=N+q-h.nt+(h.nt>0 and 1 or 0)-1
h.nt=q
C=d-o end
z[m+1]='r:'..y
z[m+2]=n
z[m+3]='P:'..n
z[m+4]=f(i,1,2)..k..f(i,v+1,x-1)..l(c)m=m+4
D[#D+1]=w
D[#D+1]=g..':'..n end end end end elseif i then
local e=f(p,-36)local y,v,t,H=g..':'..e
if s(i,44)==33 then
local a,c=r(i,',"'..f(p,#T+1,-38)..'"',45,true)local a=a and f(i,45,a-1)if a and f(a,1,#S)==S and not r(a,'#',1,true)then
local b='false't='false'if f(a,-12)~=',false,false'then
b,t=w(a,',([^,]+),(%a+)$')end
if t and(b=='false'or(tonumber(b)or 0)>d)then
v=a..',false,"'..o..'",'..G..','..(Y or'false')..(#i-c>2 and f(i,c+19)or']')end end else
local b=b('HMGET',c,'d:'..y,'e:'..e)local a=b[2]if a and b[1]=='r'..f(p,#g+2,-38)then
H=true
if s(a)==35 then
local b
b,t=w(a,',([^,]+),(%a+)%]$',-24)if t and f(a,3,38)==e and not r(a,'#',40,true)and(b=='false'or(tonumber(b)or 0)>d)then
v=S..f(a,40,-2)..',false,"'..o..'",'..G..']'end else
a=q(a)if not a.pos and not a.parent and a.body==e and not r(a.kind,'#',1,true)and(not a.ex or a.ex>d)then
t=a.enc and'true'v=l{g,a.kind,a.at,a.ex,a.enc or false,false,o,d+F}end end end end
if v then
if x[h]==nil then
local a={e}for b=h+1,math.min(j,h+3,h+A-u-1)do
if s(E[b],-37)==64 then
break end
a[#a+1]=f(E[b],-36)end
if a[2]then
local b=b('HMGET',k,unpack(a))for a=1,#a do
x[h+a-1]=b[a]end else
x[h]=b('HGET',k,e)end end
local b=x[h]if b and A>1 then
local a=#b
if t=='true'then
local b,c,d,e=s(b,11,14)a=math.max(a,((b*256+c)*256+d)*256+e)end
I=I+a
if u>0 and I>67108864 then
J=true
break end end
if b then
if H then
z[m+1]='d:'..y
z[m+2]='i'..o..'000'..G..(a.worker or'')else
z[m+1]=n[h]z[m+2]=f(i,1,44)..v end
z[m+3]='t:'..o
z[m+4]=y
m=m+4
D[#D+1]=G
D[#D+1]=y
B[#B+1]={v,b,e}C=1 end end end
if J then
break end
if not C then
H=true
break end
if not ah then
X[#X+1]=p end
u=u+C
if u==A then
J=true
break end end
if j<W then
J=true end
if not J and not H then
_,E='('..E[j]W=u<16*#B and math.min(256,A-u)or math.ceil((A-u)*#B/u)+1 end end
local f=false
if K[1]then
local b=b('HMGET',k,unpack(K))for a=1,#K do
if b[a]then
B[aa[a]][2]=b[a]else
f=true end end end
if v then elseif f or u==0 and H then
i.page=not f and not C[1]and A==1 and E
if O then
i.layout=h end
i.old,i.tried=C,not f else
if C[1]and not H then
C,R=L(b,c,j,C,h)end
if C and(u==0 or(e('HSET',c)and e('ZADD',o)))and(not C[1]or H or(e('HDEL',c)and e('ZREM',j)and e('HINCRBY',c)))and(not H or(e('HDEL',c)and e('HDEL',k)and e('ZREM',o)and(e('ZCARD',j)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',j)and e('ZREVRANGE',j))))and e('HSET',c)and e('HINCRBY',c)and e('ZADD',y)and e('ZADD',o)and e('ZADD',j)and e('ZREM',n)and e('ZADD',n)and e('ZREM',j)and(not p or(e('ZADD',p)and e('ZREM',p)and e('ZRANGEBYSCORE',p)))))and(u>0 or not C[1]or(e('ZCARD',j)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',j)and e('ZREVRANGE',j)))))and(not Z or e('ZADD',n))and(u==0 or type(X[1]and t('ZREM',n,unpack(X))or t('HDEL',c,''))=='number')then
if u>0 then
if M~=0 then
z[m+1]='ready'z[m+2]=(V[1]or 0)+M
m=m+2 end
if N~=0 then
z[m+1]='timers'z[m+2]=(V[2]or 0)+N end
for a=1,#z,1e3 do
b('HSET',c,unpack(z,a,math.min(#z,a+999)))end
for a=1,#D,1e3 do
b('ZADD',o,unpack(D,a,math.min(#D,a+999)))end
if Z then
b('ZADD',n,0,Z)end end
if H then
i.partial,i.old,i.layout={B,u,I},C,h
i.tried=true else
if R then
R()end
v=B
if u==0 then
x=C[1]~=nil
if a.probe and A>1 and b('ZCARD',n)==0 then
v=-11 end elseif a.leaseClock then
B[#B+1]=d end end end end end end end elseif g=='e:pack'then
local J,A,B,K=t('HLEN',k),a.frames,a.vector,a.fair
if J==0 then
z=b('HGET',u,'p')elseif type(J)=='number'then
z=false end
local x=type(J)=='number'and not z and t('HMGET',c,'seq','ready','timers','history','#bin')if x and x.err then
x=nil end
i.bodies,i.counters=x and J,x
local X=x and J==0 and not x[5]and not x[1]and b('HLEN',c)==0
local C=x and(x[1]or X and'0')if C and(X or x[5]=='2')and#C<14 and#(x[2]or'')<14 and#(x[3]or'')<14 and w(C,'^%d+$')and#A<=96 and B<=1e3 and#ARGV[3]==16*B and not r(ARGV[2],'\\',1,true)then
local g
if a.layout then
g=t('HMGET',h,'#gate','#publishEpoch','o'..a.lane,'l'..a.lane)if g[1]~=a.layout or(g[3]~=(g[2]or'0')and(g[4]or'[]')~='[]')then
g=false end else
g=t('HMGET',h,'#policy','o'..a.lane,'l'..a.lane)if g.err or((not g[1]or g[1]~=g[2])and(g[3]or'[]')~='[]')then
g=false end end
if g then
E=a.lane end
local E,M,_=a.digestVector and ARGV[#ARGV-(a.mins and 1 or 0)],a.mins and ARGV[#ARGV],K and#K-#A or 0
local u,P=g and#ARGV==3+#A+_+(M and 1 or 0)+(E and 1 or 0)and(E and#E==32*B or not E and a.grace==0)and(not M or(a.at and#M==3*B and#a.mins==#A and#a.maxes==#A))and type(t('ZCARD',n))=='number',b('HGET',m,'route:'..a.lane)local N=P and w(P,'^%[%["(%d+)"%],%["%*"%]%]$')N=N and{N}local h=P and not N and q(P)if h and not(h[1]and h[2])then
h=false end
local g,z=N,a.kind
if u and not K then
if h then
g={}for b=1,h[3]and#h[1]or 1 do
for a,a in ipairs(h[3]and h[3][b]or h[2])do
if a=='*'or a==z or(f(a,-2)=='.*'and f(z,1,#a-1)==f(a,1,-2))then
if h[3]then
g[#g+1]=h[1][b]else
g=h[1]end
break end end end end
if g and not g[1]then
v,u=0,false end end
u=u and(N or h)and(K or(g[1]and#g<=16))local Q={struct.unpack(string.rep(string.rep('c16',16),math.floor(B/16))..string.rep('c16',B%16),ARGV[3])}Q[B+1]=nil
if u and not a.unique then
local a={}for b=1,B do
local b=Q[b]if a[b]then
u=false
break end
a[b]=true end end
local aa,ab,ae,af,F,R,O,G,m,q,S,T,ac,Y,C,Z,U,V=string.format('%d',C+1),string.format('%016d',C+1),E and'#'or'@','","enc":true,\t"ex":',{},{},{},{},0,1,0,0,{},{},{},{},KEYS[15],KEYS[16]local H,W,D,I,ad
for n=1,u and#A+_ or 0 do
local j,b,v=A[n],K and K[n]local e=j and j[2]or 1
local k,i,c=q+e-1,a.ttl
if e<1 or e>64 or e%1~=0 or k>B then
u=false
break end
if j and j[3]~=nil then
i=j[3]end
if i and(type(i)~='number'or i<1 or i>49999999999999 or i%1~=0)then
u=false
break end
if b then
z,D=b[1],b[4]c=ac[z]if c then
g,H,W=c[1],c[2],c[3]else
g=N
if h then
g={}for b=1,h[3]and#h[1]or 1 do
for a,a in ipairs(h[3]and h[3][b]or h[2])do
if a=='*'or a==z or(f(a,-2)=='.*'and f(z,1,#a-1)==f(a,1,-2))then
if h[3]then
g[#g+1]=h[1][b]else
g=h[1]end
break end end end end end
if not g[1]or#g>16 or b[5]or(not j and g[2])or r(z,'#',1,true)then
u=false
break end elseif M then
D=a.mins[n]else
D=a.at end
if not H or(b and not c)then
W=l(z)H={}for a=1,#g do
H[a]='"'..g[a]..'":"r"'end
H=',\n"groups":{'..table.concat(H,',')..'}}'if b then
ac[z]={g,H,W}end end
if(D or d)~=I then
I=D or d
ad=string.format('%016d',I)end
local h=i and string.format('%d',I+i)if h and I+i<=d then
u=false
break end
local p=string.format('%04d',q)local o,r,c=ad..':'..ab..p,ARGV[3+n],b and b[3]local w=c
local d,t
if j then
d='@'..j[1]local t=ae..aa..p
F[m+1]='packet-reference:'..t
F[m+2]=E and d..f(E,32*q-31,32*k)or d
m=m+3
for a=q,k do
F[m]=Q[a]F[m+1]=t
m=m+2 end
m=m-1
local r,j,x,y,z=#r,s(r,11,14)r=math.max(r,((j*256+x)*256+y)*256+z)local n,j=M and a.maxes[n],''if n then
local a,b,c=s(M,3*k-2,3*k)if n-I~=1024*a+4*b+bit.rshift(c,6)then
u=false
break end
if n~=I then
j=f(M,3*q-2,3*k)end end
if b then
v=',"fair":'..l{k=b[2],c=c}if type(c)=='table'then
local a=0
for b=1,e do
a=a+c[b]end
c=a else
c=c*e end end
F[m+1]='P:'..d
F[m+2]=(j~=''and'!'or'~')..string.char(e)..f(ARGV[3],16*q-15,16*k)..j..'{\n"lane":"'..a.lane..'","refs":'..#g..',\t"n":'..e..',"bytes":'..r..',"body":"'..d..'","order":"'..o..'"'..(j~=''and',"latest":'..string.format('%d',n)or'')..',\t"ref":"'..t..'","grace":'..a.grace..',"due":'..string.format('%d',I)..',"seq":"'..ab..p..af..(h or'false')..',"at":'..(D and string.format('%d',D)or'false')..',"kind":'..W..(v or'')..(j~=''and i and',"ttl":'..i or'')..',"bin":true'..H
m=m+2
S=S+(e-1)*#g
if h then
T=T+(e-1)*#g end
w=c
if c then
c=string.format('%d',c)..'x'..e end else
local e=f(ARGV[3],16*q-15,16*q)local e,f,i,j,k,l=struct.unpack('>I4I2I2I2I4I2',e)d=string.format('%08x-%04x-%04x-%04x-%08x%04x',e,f,i,j,k,l)F[m+1]=Q[q]F[m+2]=b[7]..'!["'..g[1]..'","'..z..'#'..c..'#'..b[2]..'",'..(D or'false')..','..(h or'false')..(b[6]and',true,"'or',false,"')..o..(a.grace>0 and'",false,false,false,'..a.grace..']'or'"]')m=m+2 end
R[2*n-1]=d
R[2*n]=r
for a=1,#g do
local a,e=g[a],#O
if b and not D then
O[e+2]=a..'|2|'..b[2]..'\001'..o..':'..c..':'..d
local b=a..'|'..b[2]if not C[b]then
C[b]=a
C[#C+1]=b
Z[#C]=w end else
O[e+2]=a..(b and'|3|'or D and'|1|'or'|0|')..o..':'..d end
O[e+1]='0'if h then
G[#G+1]=h
G[#G+1]=a..':'..d end end
q=k+1 end
local h,z,g={},{},{}if u and C[1]then
local a=t('HMGET',V,unpack(C))for e=1,a.err and 0 or#C do
local k,i=C[e],a[e]if not i or s(i)==112 then
local d=C[k]local a,c,j=Y[d]if not a then
local b=b('HGET',V,d)local c=tonumber(b)or 1e12
local b=math.max(c,tonumber(string.sub(b or'',-16))or 0)a={clock=c,start=b,next=b}Y[d]=a end
local b=f(k,#d+2)if i then
c=f(i,2)z[#z+1]=d..'}'..c..b
c=tonumber(c)end
local f=a.clock+4e3*Z[e]j=math.min(a.start,f)if c and c>a.clock and c>=j then
j=c else
a.next=math.max(a.next,math.min(a.next+Z[e],f))end
local a=string.format('%016d',j)h[#h+1]='0'h[#h+1]=d..'|'..a..b
g[#g+1]=k
g[#g+1]=a end end
for b,a in pairs(Y)do
g[#g+1]=b
g[#g+1]='0000000000000000000000000000000000000000000000000'..string.format('%016d',a.clock)..'.00000'..string.format('%016d',a.next)end
u=not a.err and(not h[1]or(e('HSET',V)and e('ZADD',U)and e('ZREM',U)))end
u=u and q==B+1
local q=u and b('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,1)[1]local l,C=u and not q and b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,math.min(B,128))or{}if l[1]then
l,C=L(b,c,j,l,true)end
if u and(l and not q or(e('HDEL',c)and e('HDEL',k)and e('ZREM',o)and(e('ZCARD',j)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',j)and e('ZREVRANGE',j))))and e('HSET',c)and e('HINCRBY',c)and e('ZADD',y)and e('ZADD',o)and e('ZADD',j)and e('ZREM',n)and e('ZADD',n)and e('ZREM',j)and(not p or(e('ZADD',p)and e('ZREM',p)and e('ZRANGEBYSCORE',p)))))and e('HSET',c)and e('HSET',k)and e('ZADD',n)and(not G[1]or e('ZADD',o))and(J>0 or(e('PERSIST',c)and e('PERSIST',j)))and(not l or not l[1]or(e('HDEL',c)and e('ZREM',j)and e('HINCRBY',c)))then
local e=t('HSETEX',c,'FNX','FIELDS',m/2,unpack(F))if e==1 then
if J==0 then
b('PERSIST',c)b('PERSIST',j)end
for a=1,#R,1e3 do
b('HSET',k,unpack(R,a,math.min(#R,a+999)))end
for a=1,#O,1e3 do
b('ZADD',n,unpack(O,a,math.min(#O,a+999)))end
for a=1,#G,1e3 do
b('ZADD',o,unpack(G,a,math.min(#G,a+999)))end
for a=1,#z,1e3 do
b('ZREM',U,unpack(z,a,math.min(#z,a+999)))end
for a=1,#h,1e3 do
b('ZADD',U,unpack(h,a,math.min(#h,a+999)))end
for a=1,#g,1e3 do
b('HSET',V,unpack(g,a,math.min(#g,a+999)))end
local a={'seq',aa}if X then
a[3]='#bin'a[4]='2'end
if S>0 then
a[#a+1]='ready'a[#a+1]=(x[2]or 0)+S end
if T>0 then
a[#a+1]='timers'a[#a+1]=(x[3]or 0)+T end
b('HSET',c,unpack(a))if q or not l then
i.published,i.added,i.bodies,i.counters=1,math.min(B,128),nil,nil else
if C then
C()end
v=1 end elseif e==0 then
i.known=true
if K then
v={}elseif E then
local h,i,k,g,e=b('HMGET',c,unpack(Q)),{},{},true,1
for b=1,#A do
local a=h[e]if not a or s(a)~=35 then
g=false
break end
for b=e+1,e+A[b][2]-1 do
if h[b]~=a then
g=false
break end end
if not g then
break end
i[b]='packet-reference:'..a
e=e+A[b][2]end
local h=g and b('HMGET',c,unpack(i))e=1
for a=1,g and#A or 0 do
local b=e+A[a][2]-1
if not h[a]or f(h[a],38)~=f(E,32*e-31,32*b)then
g=false
break end
k[a]='P:'..f(h[a],1,37)e=b+1 end
local c=g and b('HMGET',c,unpack(k))e=1
for l=1,g and#A or 0 do
local c,h=c[l],A[l][2]local i,m=s(c or'',1,2)local i=(i==126 or i==33)and m==h and 3+(i==33 and 19 or 16)*h
if not i or f(c,3,2+16*h)~=f(ARGV[3],16*e-15,16*(e+h-1))or not r(c,'"lane":"'..a.lane..'"',i,true)or r(c,'"sparse":true',i,true)or r(c,'"separate":true',i,true)then
g=false
break end
local a=w(c,'"untilMs":(%d+)',i)if a and(tonumber(a)<=d or tonumber(b('ZSCORE',j,f(k[l],3))or 0)~=tonumber(a))then
g=false
break end
e=e+h end
v=g and 2 or 0 end end end
i.route=P end elseif A then
local x=t('HLEN',k)if x==0 then
z=b('HGET',u,'p')elseif type(x)=='number'then
z=false
i.bodies=x end
local l=a.items[1]if type(x)=='number'and not z and not l[6]and not l[9]and l[10]==nil and not r(ARGV[2],'\\',1,true)then
local g
if a.layout then
g=t('HMGET',h,'#gate','#publishEpoch','o'..a.lane,'l'..a.lane)if g[1]~=a.layout or(g[3]~=(g[2]or'0')and(g[4]or'[]')~='[]')then
g=false end else
g=t('HMGET',h,'#policy','o'..a.lane,'l'..a.lane)if g.err or((not g[1]or g[1]~=g[2])and(g[3]or'[]')~='[]')then
g=false end end
if g then
E=a.lane end
local p,u,y=l[3]if a.fair then
local a=r(p,'#',1,true)u,y=w(p,'^(%d+)#(.+)$',a and a+1 or 1)p=a and f(p,1,a-1)or p end
local z=b('HGET',m,'route:'..a.lane)local m=z and w(z,'^%[%["(%d+)"%],%["%*"%]%]$')m=m and{m}local h=z and not m and q(z)if h and not(h[1]and h[2])then
h=false end
local m=m
if h then
m={}for b=1,h[3]and#h[1]or 1 do
for a,a in ipairs(h[3]and h[3][b]or h[2])do
if a=='*'or a==p or(f(a,-2)=='.*'and f(p,1,#a-1)==f(a,1,-2))then
if h[3]then
m[#m+1]=h[1][b]else
m=h[1]end
break end end end end
local h,q=l[1],l[4]local g=g and m and#m<=64 and t('HMGET',c,'#bin','seq','s:'..h)local p=g and not g.err and(g[1]=='2'and struct.pack('>I4I2I2I2I6',tonumber(f(h,1,8),16),tonumber(f(h,10,13),16),tonumber(f(h,15,18),16),tonumber(f(h,20,23),16),tonumber(f(h,25),16))or not g[1]and's:'..h)local w=p and(g[1]and b('HGET',c,p)or g[3])if w then
local k={}local function a(e,l,a,i)local g,h=f(e,1,43)==i and a
if s(e)==126 then
g,h=a,f(e,2,33)elseif s(e)==35 then
local a=k[e]if not a then
a={b('HGET',c,'packet-reference:'..e)}a[2]=a[1]and b('HGET',c,'P:'..f(a[1],1,37))or''k[e]=a end
local b,a=a[1],a[2]local c,d=s(a,1,2)local a=(c==126 or c==33)and r(a,l,3,true)if a and a%16==3 and a<2+16*d and#b==37+32*d then
g,h=f(b,1,37),f(b,2*a+32,2*a+63)end end
if h then
local c,a='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_',{}for b=1,31,3 do
local d,e,b=s(h,b,b+2)local d=d*65536+e*256+(b or 0)for b=18,b and 0 or 6,-6 do
local b=bit.band(bit.rshift(d,b),63)+1
a[#a+1]=f(c,b,b)end end
if table.concat(a)~=i then
g=nil end end
local a=g and t('ZSCORE',j,g)return g and type(a)~='table'and(not a or tonumber(a)>d)end
i.layout,i.prior=g[1]or false,{w}if a(w,p,h,l[2])then
v={0}end elseif p and not m[1]then
v=redis.error_reply'ERR no subscriber for event type'elseif p and(x>0 or(e('PERSIST',c)and e('PERSIST',j)))and e('HSET',c)and e('HSET',k)and(not a.ttl or(type(t('ZCARD',o))=='number'and e('ZADD',o)))then
local g,D,d=m[1],(g[2]or 0)+1,q or d
local A,i,B,r,E,C,w,d,z=a.ttl and string.format('%d',d+a.ttl),string.format('%016d:%016d0001',d,D),nil,nil,nil,nil,nil,nil,true
if u and not q and not m[2]then
d,w,B=KEYS[15],KEYS[16],g..'|'..y
local b=t('HMGET',w,B,g)local c=b[1]z=not b.err
if z and(not c or s(c)==112)then
z=e('HSET',w)and e('ZADD',d)and e('ZREM',d)local a,d
if c then
a=f(c,2)C=g..'}'..a..y
a=tonumber(a)end
local c=tonumber(b[2])or 1e12
local e=math.max(c,tonumber(string.sub(b[2]or'',-16))or 0)local b,f=e,c+4e3*u
d=math.min(e,f)if a and a>c and a>=d then
d=a else
b=math.max(b,math.min(b+u,f))end
r=string.format('%016d',d)E='0000000000000000000000000000000000000000000000000'..string.format('%016d',c)..'.00000'..string.format('%016d',b)end end
if not m[2]and z then
local e=u and(q and g..'|3|'..i..':'..h or g..'|2|'..y..'\001'..i..':'..u..':'..h)or g..(q and'|1|'or'|0|')..i..':'..h
if type(t('ZADD',n,0,e))=='number'then
b('HSET',c,'seq',string.format('%d',D),p,l[2]..'!["'..g..'","'..l[3]..'",'..(q or'false')..','..(A or'false')..(l[7]and',true,"'or',false,"')..i..((a.grace or 0)>0 and'",false,false,false,'..a.grace..']'or'"]'))b('HSET',k,h,ARGV[a.vector and 4 or 3])if A then
b('ZADD',o,A,g..':'..h)end
if x==0 then
b('PERSIST',c)b('PERSIST',j)end
if r then
if C then
b('ZREM',d,C)end
b('ZADD',d,0,g..'|'..r..y)b('HSET',w,g,E,B,r)end
v={1}end end end
i.route=z end else
local A,K=a.rows,a.items
local x=A and a.vector or#K
local g=x<=1e3 and not r(ARGV[2],'\\',1,true)for a=1,g and K and x or 0 do
local a=K[a]if a[6]or a[9]or a[10]~=nil then
g=false
break end end
local G=g and t('HLEN',k)if G==0 then
z=b('HGET',u,'p')elseif type(G)=='number'then
z=false
i.bodies=G end
local C
if type(G)=='number'and not z then
local b
if a.layout then
b=t('HMGET',h,'#gate','#publishEpoch','o'..a.lane,'l'..a.lane)if b[1]~=a.layout or(b[3]~=(b[2]or'0')and(b[4]or'[]')~='[]')then
b=false end else
b=t('HMGET',h,'#policy','o'..a.lane,'l'..a.lane)if b.err or((not b[1]or b[1]~=b[2])and(b[3]or'[]')~='[]')then
b=false end end
if b then
E=a.lane end
C=b and t('HMGET',c,'#bin','seq')end
if C and not C.err and(not C[1]or C[1]=='2')and#(C[2]or'')<14 then
local h=b('HGET',m,'route:'..a.lane)local l=h and w(h,'^%[%["(%d+)"%],%["%*"%]%]$')l=l and{l}local g=h and not l and q(h)if g and not(g[1]and g[2])then
g=false end
local F,D,O,P={},{},KEYS[15],KEYS[16]if A then
F={struct.unpack(string.rep('c36',x),A.ids)}F[x+1]=nil else
for a=1,x do
F[a]=K[a][1]end end
if not C[1]then
D={struct.unpack(string.rep('c38',x),'s:'..table.concat(F,'s:'))}D[x+1]=nil elseif A then
D={struct.unpack(string.rep('c16',x),ARGV[3])}D[x+1]=nil else
for b=1,x do
local a=F[b]D[b]=struct.pack('>I4I2I2I2I6',tonumber(f(a,1,8),16),tonumber(f(a,10,13),16),tonumber(f(a,15,18),16),tonumber(f(a,20,23),16),tonumber(f(a,25),16))end end
local H=b('HMGET',c,unpack(D))i.layout,i.prior,i.route=C[1]or false,H,h
local h=string.format('%d',(C[2]or 0)+1)local W,S,E,I,h,M,N,Q,T,R,U,J,z,u,l,q,m,B,V=string.format(':%016d',h),(a.grace or 0)>0 and'",false,false,false,'..a.grace..']'or'"]',{},{'seq',h},{},{},{},{},{},{},{},{},0,0,l
local X={}local function Y(e,k,a,i)local g,h=f(e,1,43)==i and a
if s(e)==126 then
g,h=a,f(e,2,33)elseif s(e)==35 then
local a=X[e]if not a then
a={b('HGET',c,'packet-reference:'..e)}a[2]=a[1]and b('HGET',c,'P:'..f(a[1],1,37))or''X[e]=a end
local b,a=a[1],a[2]local c,d=s(a,1,2)local a=(c==126 or c==33)and r(a,k,3,true)if a and a%16==3 and a<2+16*d and#b==37+32*d then
g,h=f(b,1,37),f(b,2*a+32,2*a+63)end end
if h then
local c,a='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_',{}for b=1,31,3 do
local d,e,b=s(h,b,b+2)local d=d*65536+e*256+(b or 0)for b=18,b and 0 or 6,-6 do
local b=bit.band(bit.rshift(d,b),63)+1
a[#a+1]=f(c,b,b)end end
if table.concat(a)~=i then
g=nil end end
local a=g and t('ZSCORE',j,g)return g and type(a)~='table'and(not a or tonumber(a)>d)end
if A then
q=A.type
if g then
l={}for b=1,g[3]and#g[1]or 1 do
for a,a in ipairs(g[3]and g[3][b]or g[2])do
if a=='*'or a==q or(f(a,-2)=='.*'and f(q,1,#a-1)==f(a,1,-2))then
if g[3]then
l[#l+1]=g[1][b]else
l=g[1]end
break end end end end
m=l and not l[2]and l[1]if l and not l[1]and not H[1]then
v=redis.error_reply'ERR no subscriber for event type'end
if not m then
h=nil end
local c,g,l,e=A.keys,A.cost,A.costs,A.enc
for a=1,x do
E[a]=a end
local f,n={struct.unpack(string.rep('c4',x),string.format(string.rep('%04d',x),unpack(E)))},{struct.unpack(string.rep('c43',x),A.sigs)}B=a.ttl and string.format('%d',d+a.ttl)local d=string.format('%016d',d)..W
local i,o='",false,'..(B or'false')..',false,"'..d,'",false,'..(B or'false')..',true,"'..d
if type(e)~='table'then
i,e=e and o or i,false end
d='\001'..d
local p,q,r,b=(m or'')..'|2|','!["'..(m or'')..'","'..q..'#'..(g and g..'#'or''),(m or'')..'|',-1
for a=1,h and x or 0 do
if H[a]then
if not Y(H[a],D[a],F[a],n[a])then
h=nil
break end
E[a]=0 else
E[a]=1
b=b+2
local j,c,k,f=F[a],c[a],f[a],b+1
M[b]=j
M[f]=ARGV[3+a]I[b+2]=D[a]h[b]='0'if g then
I[f+2]=n[a]..q..c..(e and e[a]and o or i)..k..S
h[f]=p..c..d..k..':'..g..':'..j else
I[f+2]=n[a]..q..l[a]..'#'..c..(e and e[a]and o or i)..k..S
h[f]=p..c..d..k..':'..l[a]..':'..j end
if not J[c]then
J[c]=true
u=u+1
T[u]=c
Q[u]=r..c
R[u]=g or l[a]end
if B then
N[b]=B
N[f]=m..':'..j end end end
z=(b+1)/2 else
local o,p,i
for b=1,x do
local c,e=F[b],K[b]local j,k,n=e[4]q=e[3]if a.fair then
local a=r(q,'#',1,true)k,n=w(q,'^(%d+)#(.+)$',a and a+1 or 1)q=a and f(q,1,a-1)or q end
if J[c]then
h=nil
break end
J[c]=true
if H[b]then
if not Y(H[b],D[b],c,e[2])then
h=nil
break end
E[b]=0 else
if q~=o then
o=q
if g then
l={}for b=1,g[3]and#g[1]or 1 do
for a,a in ipairs(g[3]and g[3][b]or g[2])do
if a=='*'or a==q or(f(a,-2)=='.*'and f(q,1,#a-1)==f(a,1,-2))then
if g[3]then
l[#l+1]=g[1][b]else
l=g[1]end
break end end end end
if l and not l[1]then
v=redis.error_reply'ERR no subscriber for event type'break end
if not l or l[2]then
h=nil
break end
m=l[1]p='!["'..m..'","'end
if(j or d)~=i then
i=j or d
B=a.ttl and string.format('%d',i+a.ttl)V=V or B and i+a.ttl<=d end
local f=string.format('%016d%s%04d',i,W,b)E[b]=1
z=z+1
local d,a=2*z-1,2*z
M[d]=c
M[a]=ARGV[2+e[5]]I[d+2]=D[b]I[a+2]=e[2]..p..e[3]..'",'..(j or'false')..','..(B or'false')..(e[7]and',true,"'or',false,"')..f..S
h[d]='0'if j or not k then
h[a]=m..(k and'|3|'or j and'|1|'or'|0|')..f..':'..c else
h[a]=m..'|2|'..n..'\001'..f..':'..k..':'..c
local a=m..'|'..n
if not J[a]then
J[a]=true
u=u+1
Q[u]=a
T[u]=n
R[u]=k
U[u]=m end end
if B then
N[d]=B
N[a]=m..':'..c end end end end
local l,q,g={},{},{}if h and v==nil and u>0 then
local d,k,i,a,o,n=t('HMGET',P,unpack(Q)),{}local c=-1
for e=1,d.err and 0 or u do
local j=d[e]if not j or s(j)==112 then
local p,d,h=T[e]if(U[e]or m)~=i then
i=U[e]or m
a=k[i]if not a then
local b=b('HGET',P,i)local c=tonumber(b)or 1e12
local b=math.max(c,tonumber(string.sub(b or'',-16))or 0)a={clock=c,start=b,next=b}k[i]=a end end
if j then
d=f(j,2)q[#q+1]=i..'}'..d..p
d=tonumber(d)end
local b=a.clock+4e3*R[e]h=math.min(a.start,b)if d and d>a.clock and d>=h then
h=d else
a.next=math.max(a.next,math.min(a.next+R[e],b))end
if h~=o then
o,n=h,string.format('%016d',h)end
c=c+2
l[c]='0'l[c+1]=i..'|'..n..p
g[c]=Q[e]g[c+1]=n end end
for b,a in pairs(k)do
c=c+2
g[c]=b
g[c+1]='0000000000000000000000000000000000000000000000000'..string.format('%016d',a.clock)..'.00000'..string.format('%016d',a.next)end
if d.err or(l[1]and not(e('HSET',P)and e('ZADD',O)and e('ZREM',O)))then
h=nil end end
if v==nil and h and z==0 then
v=E elseif v==nil and h and e('HSET',c)and e('HSET',k)and(not a.ttl or e('ZADD',o))and(G>0 or(e('PERSIST',c)and e('PERSIST',j)))then
local f=(z>1 or a.ttl)and b('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,1)[1]local f=z>1 and(V or f)local d,m=z>1 and not f and b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,z)or{}if d[1]then
d,m=L(b,c,j,d,C[1])end
if(not d or d[1])and not(e('HDEL',c)and e('ZREM',j)and e('HINCRBY',c))or(f or not d)and not(e('HDEL',c)and e('HDEL',k)and e('ZREM',o)and(e('ZCARD',j)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',j)and e('ZREVRANGE',j))))and e('HSET',c)and e('HINCRBY',c)and e('ZADD',y)and e('ZADD',o)and e('ZADD',j)and e('ZREM',n)and e('ZADD',n)and e('ZREM',j)and(not p or(e('ZADD',p)and e('ZREM',p)and e('ZRANGEBYSCORE',p))))then
h=nil end
if h and type(t('ZADD',n,unpack(h)))=='number'then
b('HSET',c,unpack(I))b('HSET',k,unpack(M))if B then
b('ZADD',o,unpack(N))end
if G==0 then
b('PERSIST',c)b('PERSIST',j)end
for a=1,#q,1e3 do
b('ZREM',O,unpack(q,a,math.min(#q,a+999)))end
for a=1,#l,1e3 do
b('ZADD',O,unpack(l,a,math.min(#l,a+999)))end
for a=1,#g,1e3 do
b('HSET',P,unpack(g,a,math.min(#g,a+999)))end
if f or not d then
i.published,i.added,i.bodies=E,z,nil else
if m then
m()end
v=E end end end end end
if v~=nil and not x then
return v end end
if v==nil and g~='e:publish'and g~='e:pack'and g~='l:put'and g~='e:restore'and g~='e:prime'then
redis.pcall('HDEL',c,'')end
local function V(b)return ARGV[(a.vector and 3 or 2)+b]end
local function f(a)return KEYS[14+a]end
return(function()local function aw(c,d,e,a,f)if(f or b('HLEN',c))>0 then
return end
b('PERSIST',d)b('PERSIST',e)if a then
b('PERSIST',a)end end
local function C(e,f,d,c)if not x or b('HLEN',e)>0 then
return end
if e==k then
if redis.pcall('ZCARD',n)~=0 or redis.pcall('ZCARD',o)~=0 or redis.pcall('ZCARD',y)~=0 then
return end
if p then
b('DEL',p)end end
if b('ZCARD',d)>0 then
if not a.persist then
local a=b('ZREVRANGE',d,0,0,'WITHSCORES')[2]b('PEXPIREAT',f,a)b('PEXPIREAT',d,a)if c then
b('PEXPIREAT',c,a)end end
return end
b('DEL',f)if c then
b('DEL',c)end end
if v~=nil then
C(k,c,j)return v end
if a.rows then
a.items={struct.unpack(string.rep('c36',#a.rows.keys),a.rows.ids)}a.items[#a.rows.keys+1]=nil end
local M=g=='e:publish'and#a.items==1
function i.rawId(a)local b=string.sub
return struct.pack('>I4I2I2I2I6',tonumber(b(a,1,8),16),tonumber(b(a,10,13),16),tonumber(b(a,15,18),16),tonumber(b(a,20,23),16),tonumber(b(a,25),16))end
local U,aO=i
if not M or p then
function i.canRelease(b)return b('HDEL',c,'x')and b('HDEL',k,'x')and b('ZREM',o,'x')and b('HLEN',k)and b('ZCARD',j)and b('DEL',c)and(a.persist or(b('PEXPIREAT',c,d)and b('PEXPIREAT',j,d)and b('ZREVRANGE',j,0,0)))end
function i.canSettle(a,b)return i.canRelease(a)and a('HGET',c,'x')and a('HGET',m,'x')and a('HSET',c,'x','x')and a('HINCRBY',c,'x',1)and a('ZADD',y,0,'x')and a('ZADD',o,0,'x')and a('ZADD',j,0,'x')and a('ZREM',n,'x')and a('ZADD',n,0,'x')and(not b or(a('ZREM',j,'x')and a('ZRANGEBYSCORE',o,'-inf',d)and a('ZRANGEBYSCORE',j,'-inf',d)))end
if p then
function i.canDispatch(a)return a('ZADD',p,0,'x')and a('ZREM',p,'x')and a('ZRANGEBYSCORE',p,'-inf',d)and a('DEL',p)end end
if g=='e:stats'then
function i.stats()local function a(a,d)return b('ZCARD',a)+tonumber(b('HGET',c,d)or 0)end
return l{ready=a(n,'ready'),dead=b('ZCARD',y),bodies=b('HLEN',k),history=a(j,'history'),timers=a(o,'timers'),legacyBodies=b('HLEN',aG),legacyHistory=b('ZCARD',L)}end end
local e=g=='e:claim'and a.limit>1 and not a.previous and not a.ids and redis.pcall('ZCARD',n)==0 and(not a.fair or b('EXISTS',f(1))==0)if(e or g=='e:stats'or g=='e:sweep')and not a.rev and not a.ticket and not a.blocked and not a.coalesced and(not a.layout or b('HGET',h,'#gate')==a.layout)then
z=b('HGET',u,'p')local e,c=redis.acl_check_cmd,not z and redis.pcall('HGET',c,'#bin')if not z and type(c)~='table'and(not p or i.canDispatch(e))then
if c and c~='2'then
return redis.error_reply'ERR unsupported ID layout'end
if g=='e:stats'then
return i.stats()end
local c=redis.pcall('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,1)if not c.err and not c[1]then
c=redis.pcall('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,1)end
if g=='e:sweep'and not c.err and not c[1]then
return 0 end
if g=='e:claim'and not c.err and not c[1]and i.canSettle(e,true)then
if e('HGET',h,'x')and e('HGET',k,'x')and e('ZRANGEBYLEX',n,'-','+')and e('HMGET',h,'x')and e('HSET',h,'x','x')and e('HSET',m,'x','x')then
local c=b('HGET',m,'n:'..a.lane..':'..a.name)if not c or not b('HGET',m,'g:'..c)then
return redis.error_reply'ERR unknown consumer group'end
return a.probe and-11 or{}end end end end
function U.drop(a,f,d,g,e)local a={f,'e:'..a}if e then
a[3]='d:'..g
a[4]='t:'..e end
for b=44,#d,36 do
a[#a+1]='t:'..string.sub(d,b,b+35)end
for d=1,#a,512 do
b('HDEL',c,unpack(a,d,math.min(#a,d+511)))end end
function U.shared(a,d,e,f,g,h)b('HSET',c,f,g,'t:'..h,'+'..a,'e:'..d,e)b('HDEL',c,'d:'..a)b('ZREM',o,a)end
function U.single(e,f,g,i,a,h)if h>0 then
b('ZADD',j,d+h,f)b('HSET',c,g,i..a,'t:'..a,'+'..e)else
b('HDEL',c,g,'t:'..a)end
b('ZREM',o,e)b('HDEL',k,f)x=true end
function aO(h,p)local n=redis.acl_check_cmd
if not n('HMGET',c,'x')then
return end
local e,g=unpack(b('HMGET',c,'t:'..h,'#bin'))if e and(not g or g=='2')and string.byte(e)~=43 and string.sub(e,1,#e-37)==(p or b('HGET',m,'n:'..a.lane..':'..a.name))then
local f=string.sub(e,-36)local m=g and i.rawId(f)or's:'..f
local a=b('HMGET',c,'d:'..e,'e:'..f,m)local g=a[1]if not g and not a[2]and a[3]and string.byte(a[3],44)==33 then
local b=q(string.sub(a[3],45))if b[6]or b[7]~=h or b[8]<=d or b[1]..':'..f~=e then
return end
local b=b[10]or 0
if not p and(not i.canRelease(n)or(b>0 and not(n('HSET',c,'x','x')and n('ZADD',j,0,'x'))))then
return redis.error_reply'NOPERM delivery permissions required'end
U.single(e,f,m,string.sub(a[3],1,43),h,b)if not p then
C(k,c,j)end
return 1 end
if g and a[2]and a[3]and string.byte(g)==105 and string.sub(g,2,37)==h and tonumber(string.sub(g,38,53))>d then
local g,d
if string.byte(a[2])==35 then
if string.sub(a[2],3,38)==f then
g=string.byte(a[2],2)end else
d=q(a[2])if not d.parent and not d.pos and d.body==f and d.refs and(d.refs>1 or(d.refs==1 and d.grace==0))then
g=d.refs end end
if g and g>=1 and g<=64 then
if not p and(not i.canRelease(n)or(g>1 and not n('HSET',c,'x','x')))then
return redis.error_reply'NOPERM delivery permissions required'end
if g>1 then
if d then
d.refs=g-1 end
local b=d and l(d)or'#'..string.char(g-1)..string.sub(a[2],3)U.shared(e,f,b,m,a[3]..h,h)else
U.drop(f,m,a[3],e,h)b('ZREM',o,e)b('HDEL',k,f)x=true
if not p then
C(k,c,j)end end
return 1 end end end end end
local aP,aH
if g=='e:dispatch'then
aH=math.max(8,a.maxPages)if not a.pages and p and not a.blocked and not a.rev and not a.ticket then
z=b('HGET',u,'p')if not z then
local c=d+(tonumber(aF[2])%1e3)/1e3
aP=b('ZRANGEBYSCORE',p,'-inf',c,'LIMIT',0,aH)if#aP==0 and(not a.layout or b('HGET',h,'#gate')==a.layout)and not b('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,1)[1]and not b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,1)[1]then
return a.probe and-11 or{}end end end end
local w
local function aa(c)local a=c==a.lane and i.links or b('HGET',h,'l'..c)return a and q(a)or{}end
local function N(d,f,h)local i,a,b={},nil,0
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
local Q,e,ah,ao
local function ab(a)local a=aa(a)local c=#a
if c==0 then
return a end
for b=1,c do
a[b]='q'..a[b]end
local c
if#a<=512 then
c=b('HMGET',h,unpack(a))else
c={}for d=1,#a,512 do
local a=b('HMGET',h,unpack(a,d,math.min(#a,d+511)))for b=1,#a do
c[d+b-1]=a[b]end end end
return a,c end
local function ac(c)if E==c then
return true end
if not a.layout and not ag and redis.acl_check_cmd('HMGET',h,'x')then
local a,b=unpack(b('HMGET',h,'#policy','o'..c))if a and b==a then
return true end
if a and redis.acl_check_cmd('HSET',h,'x','x')then
ag=a end end
local d,e=ab(c)for a=1,#d do
local a=e[a]if not a then
return false end
if not string.find(a,'"state":"ACTIVE"',1,true)and not string.find(a,'"state":"PAUSED"',1,true)then
local a=q(a).state
if a and a~='ACTIVE'and a~='PAUSED'then
return false end end end
if ag and#d>0 and not a.validateOnly then
b('HSET',h,'o'..c,ag)end
return true end
local function s(a)if#a<=9 then
return 0,tonumber(a)end
return tonumber(string.sub(a,1,-10)),tonumber(string.sub(a,-9))end
local function J(a,c)if#a<=9 then
return tostring(tonumber(a)+c)end
local b,a=s(a)a=a+c
if a>=1e9 then
b=b+1
a=a-1e9 end
if a<0 then
b=b-1
a=a+1e9 end
if b==0 then
return tostring(a)end
return string.format('%.0f%09d',b,a)end
local function K(a,b,c)if not a then
return c end
if c==1 then
return(#a>#b or(#a==#b and a>b))and 1 or 0 end
if#a<=9 and#b<=9 then
local a=tonumber(a)-tonumber(b)if a<=0 then
return 0 end
return a<c and a or c end
local a,d=s(a)local b,e=s(b)if a>b+1 then
return c end
if a<b then
return 0 end
return math.min(c,math.max(0,(a-b)*1e9+d-e))end
local function H(a)local a=a.seconds*1e3
return d-d%a end
local function ai(a,b)a.start=b
a.used='0'a.reserve=0
a.credit=nil
a.exhausted=nil
a.drained=nil
a.growth=nil
a.jointMax=nil end
local I=false
local function ad(a,b)local c=K(a.credit or a.slice or a.capacity,a.used,b)if c==0 and b>0 and a.slice and a.capacity~='0'and not a.exhausted then
I=true end
return c end
local function ax(a,c)if a.paused or(a.state and a.state~='ACTIVE'and a.state~='DRAINING')then
return false end
if a.capacity and a.hold and d<a.hold then
return false end
local b=H(a)if a.start and a.start>b then
return false end
if not a.capacity then
return true end
local b=b==a.start
if b and a.jointMax==0 then
return false end
local d=b and a.exhausted and(a.credit or a.slice)or a.capacity
return K(d,b and a.used or'0',c+1)>c end
local function A(a,c,b)for b=b,#a do
local a=c[e and a[b]or b]if type(a)=='table'then
if a.exhausted then
return true end elseif a and string.find(a,'"exhausted":true',1,true)then
local a=q(a)if a.start==H(a)then
return true end end end
return false end
local function G(c)local b=a.layout and'^{"capacity":"%d+","slice":"(%d+)","state":"ACTIVE","seconds":(%d+),"delay":%d+,"start":(%d+),"used":"()(%d+)"}$'or'^{"capacity":"(%d+)","state":"ACTIVE","seconds":(%d+),"delay":%d+,"start":(%d+),"used":"()(%d+)"}$'local e,g,b,f,h=string.match(c,b)if f and d>=tonumber(b)and d<tonumber(b)+1e3*tonumber(g)then
return{prefix=string.sub(c,1,f-1),used=h,capacity=e,slice=a.layout and e}end
local a=q(c)if(a.state and a.state~='ACTIVE'and a.state~='DRAINING')or(a.capacity and a.hold and a.hold>d)then
return end
b=H(a)if a.start and a.start>b then
return end
if a.start~=b then
ai(a,b)end
if not a.credit and not a.exhausted and not a.drained and not a.jointMax and a.state=='ACTIVE'and a.capacity and a.delay and a.reserve==0 and not(a.quantum or a.hold or a.cursor or a.waking or a.paused)then
local c=a.slice and',"slice":"'..a.slice..'"'or''a.prefix='{"capacity":"'..a.capacity..'"'..c..',"state":"ACTIVE","seconds":'..a.seconds..',"delay":'..a.delay..',"start":'..b..',"used":"'end
return a end
local v,D,s
local function W(b,d)v=nil
if d<=0 and not I then
return 0 end
local f,c
if e then
f,c=Q[b],e else
f,c=ab(b)if w then
for a,a in ipairs(f)do
if a==w then
I=false
return 0 end end end
if#f>=8 then
N(f,c,false)elseif d>0 and g=='e:claim'and#f>1 and c[1]and c[1]==c[2]then
local a=true
for b=3,#f do
if c[b]~=c[1]then
a=false
break end end
if a then
local a=G(c[1])if not a then
return 0 end
d=ad(a,d)if d==0 then
return 0 end
c.uniform=a
v,D,s=b,f,c
return d end end end
if d<=0 then
I=not A(f,c,1)return 0 end
for h=1,#f do
local i=e and f[h]or h
local b=c[i]if not b then
return 0 end
if not e or type(b)=='string'then
local d=ao and ao[b]if d then
b={prefix=d.prefix,left=d.initial,delta=0,used=d.used,source=d}else
local c=b
b=G(c)if not b then
return 0 end
if a.coalesced and not a.layout and#f==1 and(b.quantum or 0)>0 then
return 0 end
if e and b.prefix then
b.left=K(b.slice or b.capacity,b.used,a.limit*#a.groups)b.delta=0
if ao then
b.initial=b.left
ao[c]=b end end end
c[i]=b end
if e and b.prefix then
if b.left<d then
d=b.left end
if d==0 and a.layout then
I=true end else
d=ad(b,d)end
if d<=0 then
if I and g~='e:pages'and A(f,c,h+1)then
I=false end
return 0 end end
v,D,s=b,f,c
return d end
local function P(c,a)if c.copies then
for b=1,#a,2 do
local c=c.copies[a[b]]if c then
for c,c in ipairs(c)do
a[#a+1]=c
a[#a+1]=a[b+1]end end end end
for c=1,#a,1024 do
b('HSET',h,unpack(a,c,math.min(#a,c+1023)))end end
local function A(a,b,d)local c=a.reserve or 0
if d and d>0 and c<b then
c=K(a.capacity,a.used,math.max(d,b))end
a.reserve=c>b and c-b or 0
a.used=J(a.used,b)end
local function aQ(d,c)if c<=0 then
return end
if v~=d then
assert(W(d,c)==c,'Missing group allowance')end
v=nil
local d=#D
if d==0 then
return end
if s.uniform then
local e=s.uniform
local a
if e.prefix then
a=e.prefix..J(e.used,c)..'"}'else
A(e,c)a=l(e)end
if d==3 then
b('HSET',h,D[1],a,D[2],a,D[3],a)return end
if d==2 then
b('HSET',h,D[1],a,D[2],a)return end
for b=d,1,-1 do
D[2*b]=a
D[2*b-1]=D[b]end
b('HSET',h,unpack(D))return end
local f=not e and{}for g=1,d do
local h=D[g]local b=s[e and h or g]if e then
ah[h]=b else
f[2*g-1]=h end
if b.prefix then
if e then
b.left=b.left-c
b.delta=b.delta+c else
f[2*g]=b.prefix..J(b.used,c)..'"}'end else
A(b,c,not a.layout and d==1 and not s.copies and b.quantum)if f then
f[2*g]=l(b)end end end
if f then
P(s,f)end end
local A,O,G,s,v
if z~=false or g=='e:prime'then
function A(a,b)if not b then
return q(a)end
assert(string.byte(a)==33,'Invalid fanout format')return q(string.sub(a,2))end
function O(s,k,p,g,a,t,e,v,i,r)local j,h,c,f=#a,math.huge,{},W(k,1e8)if i then
f=math.floor(f/j)end
if f==0 then
return false end
local n,o,w=math.huge,ab(k)for a=1,#o do
local a=q(w[a])if a.capacity then
h=math.min(h,H(a)+a.seconds*1e3)end end
local o=k..(p and'|1|'or'|0|')for l,a in ipairs(a)do
local a=r and r[l]or q(b('HGET',m,'g:'..a))if not a.name or a.paused or(a.hold and a.hold>d)then
return false end
local k=H(a)if a.start and k<a.start then
return false end
if a.start~=k then
ai(a,k)end
local b=ad(a,1e8)if b==0 then
return false end
if a.capacity then
h=math.min(h,k+a.seconds*1e3)end
e=math.min(e,d+a.ackTimeoutMs)local e,d=string.char(64+l),string.format('%013d%09d',g or 0,a.ackTimeoutMs)if i then
if a.name~=i[l]then
return false end
f=math.min(f,b)n=math.min(n,a.ackTimeoutMs)elseif j==1 then
f=math.min(f,b)else
c[#c+1]='~'..o..a.name
c[#c+1]=b
c[#c+1]='c'..e
c[#c+1]=b
d=e..d end
if not i then
c[#c+1]='@'..o..a.name
c[#c+1]=d end end
if i then
c[1]='!'..o..table.concat(i,'\n')c[2]=string.format('%013d%09d',g or 0,n)if j>3 then
c[3]='bound'c[4]=math.floor(12288/j)end end
if g then
e=math.min(e,d+g)if p then
e=math.min(e,d+math.ceil(g/2),(v or math.huge)+g)end end
h=math.min(h,e)if h<=d then
return false end
local g=g and math.max(0,e-g)or 0
b('HSET',u,'p',s,'first',d,'end',h,'left',f,'cap',f,'ids',i and'!'..l(a)or l(a),'stale',e,'shape',t,'floor',string.format('%013d',g),unpack(c))return true end
function G(f,g,h,i,c,a)local j,e=#g>1 and not a,c.cap-c.left
if e>0 then
local k=d
d=tonumber(c.first)local a=a and e*#g or e
assert(W(f,a)==a,'Inconsistent single-event allowance')for d,a in ipairs(h)do
local h=string.char(64+d)local c=j and(c['c'..h]-c['~'..f..(i and'|1|'or'|0|')..a.name])or e
if c>0 and a.capacity then
local e=H(a)if a.start~=e then
ai(a,e)end
a.used=J(a.used,c)b('HSET',m,'g:'..g[d],l(a))end end
aQ(f,a)d=k end end
function s(l)local e,n,k,f,o,a=unpack(b('HMGET',u,'first','stale','cap','left','shape','ids'))if d<tonumber(e)or d>=tonumber(n)then
return false end
local i,c,j,p,c=unpack(q(string.sub(l,2)))local a=A(a,c)local d=c and(#a>3 and 2 or 1)or(#a==1 and 1 or 3*#a)if g~='e:renew'and b('HLEN',u)<=10+d then
return false end
local e,k,d={first=e,cap=k,left=f},{},{'cap',f}for f,g in ipairs(a)do
local g=q(b('HGET',m,'g:'..g))k[f]=g
if not c and#a>1 then
local a,c='c'..string.char(64+f),'~'..i..(j and'|1|'or'|0|')..g.name
e[a],e[c]=unpack(b('HMGET',u,a,c))d[#d+1]=a
d[#d+1]=e[c]end end
local f=redis.acl_check_cmd
if not(f('HSET',u,'x','')and f('HSET',m,'x','')and f('HSET',h,'x','')and f('HMGET',h,'x'))then
return false end
G(i,a,k,j,e,c)b('HSET',u,unpack(d))if c and g=='g:info'then
return true end
return O(l,i,j,p,a,o,tonumber(n),nil,c,k)end
function v()local f=z
if f==nil then
f=b('HGET',u,'p')end
if not f then
return end
local e=tonumber(b('HGET',u,'end'))if g=='e:prime'then
return f==a.route and 1 or 0 end
if g=='e:sweep'and d<e then
return 0 end
if g=='e:ready'and d<e then
local e,c,f,c,g=unpack(q(string.sub(f,2)))if a.scheduled~=nil and a.scheduled~=f then
return{}end
local h
for a,b in ipairs(a.lanes)do
if b==e then
h=a
break end end
if not h then
return{}end
local i=e..(f and'|1|'or'|0|')..a.name
local c
if g then
local b
for c,c in ipairs(g)do
if c==a.name then
b=true
break end end
if not b then
return{}end else
local a=b('HGET',u,'@'..i)if not a then
return{}end
if#a==23 then
c=string.sub(a,1,1)end end
if c then
local a=f and d..'~'or'~'if not b('ZRANGEBYLEX',B,'['..c,'['..c..a,'LIMIT',0,1)[1]then
return{}end else
local a=b('HGET',u,'shape')if a=='z'or a=='Z'then
if not b('ZRANGEBYSCORE',B,'-inf',d,'LIMIT',0,1)[1]then
return{}end elseif(a~='i'and tonumber(a)>d)or not b('LRANGE',B,0,0)[1]then
return{}end end
if a.eligibleOnly then
local f=b('HGET',m,'n:'..e..':'..a.name)if not f then
return{}end
local a,h,j=unpack(b('HMGET',u,'cap','left','first'))if d<tonumber(j)then
return{}end
local a=a-h
local c=c and(b('HGET',u,'c'..c)-b('HGET',u,'~'..i))or a
if not ax(q(b('HGET',m,'g:'..f)),c)then
return{}end
if g then
a=a*#g end
local b,b=ab(e,true)for b,b in ipairs(b or{})do
if not b or not ax(q(b),a)then
return{}end end end
return{f and-h or h}end
if not a.layout and not a.previous and(g=='e:claim'or(g=='e:fanout'and a.force))and d<e and b('HGET',u,'left')=='0'and d>=tonumber(b('HGET',u,'first'))then
local c,d,d,d,d=unpack(q(string.sub(f,2)))if d and c==a.lane then
local d=tonumber(b('HGET',u,'cap'))*#d
if W(c,d+1)==d then
if g=='e:fanout'then
return-4 end
if b('HEXISTS',m,'n:'..c..':'..a.name)==1 then
return{}end end end end
if g=='e:fanout'then
if b('HEXISTS',u,a.who)==0 then
return a.previous and-2 or-4 end
if a.previous then
if b('HEXISTS',u,'t'..a.previous)==0 then
return-2 end elseif not a.force then
return d<e and d>=tonumber(b('HGET',u,'first'))and 0 or-4 end end
if g=='e:renew'and d<e and d>=tonumber(b('HGET',u,'first'))and b('HGET',u,'left')~='0'then
return 1 end
if(g=='e:renew'or g=='g:info'or g=='e:sweep')and s(f)then
if g=='g:info'then
return end
return g=='e:renew'and 1 or 0 end
if g=='e:claim'and a.cold and d<e and a.limit==1 and b('HEXISTS',u,'@'..a.lane..(a.scheduled and'|1|'or'|0|')..a.name)==1 then
if a.cold=='probe'or(a.cold=='turn'and a.previous)then
return-1 end
if a.cold==true and not a.previous then
return{}end end
local e,j=b('HGETALL',u),{}for a=1,#e,2 do
j[e[a]]=e[a+1]end
local z,C,v,s,i=unpack(q(string.sub(f,2)))local a,x=A(j.ids,i),j.shape
local p=#a>1 and not i
local A=p or x=='z'or x=='Z'local r,t=A and b('ZRANGE',B,0,-1)or b('LRANGE',B,0,-1),{}for a,c in ipairs(a)do
t[a]=q(b('HGET',m,'g:'..c))end
local q,w=math.huge,{}for b=1,#e,2 do
local d,b=e[b],e[b+1]if#d==(i and 1+36*#a or 37)and string.sub(d,1,1)=='t'and string.sub(b,1,1)~='+'then
local g,e=string.byte(b)-64,tonumber(string.sub(b,2,14))local c=e+t[g].ackTimeoutMs
if i then
for a=2,#a do
c=math.min(c,e+t[a].ackTimeoutMs)end end
q=math.min(q,c)local a,f
if p then
a=string.sub(j[string.sub(b,15,50)],44)if#b>50 then
f=string.sub(b,51)end else
local c=string.byte(b,-1)if c>0 then
f=string.sub(b,-1-c,-2)end
a=string.sub(b,15,-2-c)end
w[#w+1]={g,a,string.sub(d,2),c,f,e}end end
local y=#w+#r
if g=='e:stats'then
local c=y
if p then
c=0
for a=1,#e,2 do
if#e[a]==36 and string.byte(e[a])~=64 and string.byte(e[a])~=126 then
c=c+1 end end end
local a=i and#a or 1
return l{ready=a*#r,dead=0,bodies=c,history=0,timers=a*(#w+(s and#r or 0)),legacyBodies=b('HLEN',aG),legacyHistory=b('ZCARD',L)}end
for d,a in ipairs(r)do
local c,b=1,a
if p then
c=string.byte(a)-64
b=string.sub(j[string.sub(a,-36)],44)elseif A then
b=string.sub(a,10)end
r[d]={c,b}if s then
q=math.min(q,tonumber(string.sub(b,1,13))+s)end end
b('HLEN',c)b('HLEN',k)b('ZCARD',n)b('ZCARD',o)local e=redis.acl_check_cmd
if not(e('HSET',u,'x','')and e('HMGET',h,'x')and e('HSET',c,'x','')and e('HSET',h,'x','')and e('HSET',m,'x','')and e('HSET',k,'x','')and e('DEL',u,B)and e('ZADD',n,0,'x')and e('ZADD',o,0,'x'))then
return redis.error_reply'NOPERM queue migration permissions required'end
G(z,a,t,v,j,i)if(g=='e:renew'or g=='e:sweep'or g=='g:info')and d>=tonumber(j.first)and(y>0 or g=='e:renew')and O(f,z,v,s,a,x,q,nil,i,t)then
if g~='g:info'then
return g=='e:renew'and 1 or 0 end
return end
if y>0 then
b('HSET',c,'seq',1)end
local x={}local function e(e,y,g)local e,q,h,r,z,f=unpack(e,1,6)if g then
e=g
if h then
h=string.sub(h,36*g-35,36*g)r=f+t[g].ackTimeoutMs end end
local u,e,t=a[e],string.sub(q,14,49),tonumber(string.sub(q,1,13))local s,w=s and t+s or false,u..':'..e
local m={kind=C,at=v and t or false,ex=s,body=e,refs=1,grace=0,pos=false,enc=string.byte(q,50)==49}local f=(p or i)and{}or m
f.id=e
f.gid=u
if h then
f.joint=g
f.state='i'f.attempt=1
f.receipt=h
f.due=r
f.worker=z
b('HSET',c,'t:'..h,w)else
f.state='r'f.attempt=0
local a=v and t or math.min(t,d)f.key=u..(v and'|1|'or'|0|')..string.format('%016.0f',a)..':'..'0000000000000001'..string.format('%04d',y)..':'..e
b('ZADD',n,0,f.key)end
if p or i then
b('HSET',c,'d:'..w,l(f))end
if not x[e]then
local f=string.sub(j[e],1,43)if i then
x[e]=true
m.refs=#a
m.joint=#a elseif p then
x[e]=true
local d=j['a'..e]or''m.refs=#a-#d/37
for g=1,#d,37 do
local h=string.sub(d,g+1,g+36)f=f..h
b('HSET',c,'t:'..h,'+'..a[string.byte(d,g)-64]..':'..e)end end
b('HSET',c,'s:'..e,f,'e:'..e,l(m))b('HSET',k,e,string.sub(q,52+#C))end
if r or s then
b('ZADD',o,r or s,w)end end
local d=0
for b,c in ipairs(r)do
if b>1 and c[1]~=r[b-1][1]then
d=b-1 end
if i then
for a=1,#a do
e(c,b,a)end else
e(c,b-d)end end
for b,b in ipairs(w)do
if i then
for a=1,#a do
e(b,nil,a)end else
e(b)end end
b('DEL',u,B)end end
local function ap(i,k,l)local d,c,f={},{},{}for a,a in ipairs(i)do
local a=k and a or string.sub(a,2)if not d[a]then
d[a]=#c+1
c[#c+1]='l'..a end end
local i,j=b('HMGET',h,unpack(c)),{}c={}for e,a in pairs(d)do
local b=i[a]or''local a=j[b]if not a then
a=b~=''and q(b)or{}if#a>512 then
return end
for d,b in ipairs(a)do
local b='q'..b
a[d]=b
if not f[b]then
c[#c+1]=b
f[b]=true end end
if#c>1024 then
return end
j[b]=a end
d[e]=a end
if l then
return d end
local i,l=w and f[w]and{[w]=true},#c
if#c>0 then
local b=b('HMGET',h,unpack(c))for d,c in ipairs(c)do
local b=b[d]f[c]=b
if(g=='e:dispatch'or a.scan)and b and string.find(b,'"state":"PAUSED"',1,true)then
i=i or{}i[c]=true end end end
if not k and l>=8 and not i then
local a,b=next(j)if not next(j,a)then
N(b,f,true)end end
Q,e,ah=d,f,{}ao=not k and l>=8 and{}if i then
local a={}for b,c in pairs(d)do
for c,c in ipairs(c)do
if i[c]then
a[b]=true
break end end end
return a end end
local function aR(f,d,b,c)if b and not ax(b,c or 0)then
return false end
local c,b
if a.scan and e then
c,b=Q[f],e else
c,b=ab(f)end
for c,f in ipairs(c)do
local c=b[b==e and f or c]local b
if type(c)=='table'then
b=c.prefix and q(c.prefix..J(c.used,c.delta)..'"}')or c else
b=c and q(c)end
if not b or(a.scan and not ax(b,0))then
return false end
if b and b.capacity then
local a=H(b)local a=b.start==a
if a and(b.exhausted or(b.jointMax and b.jointMax<d))then
return false end
if K(b.capacity,a and b.used or'0',d)<d then
return false end end end
return true end
local function aS()local b={}for c,a in pairs(ah)do
b[#b+1]=c
if a.prefix then
local c=a.source or a
if a.delta~=c.spent then
c.value=a.prefix..J(a.used,a.delta)..'"}'c.spent=a.delta end
b[#b+1]=c.value else
b[#b+1]=l(a)end end
P(e,b)end
local function G(a)local c=redis.acl_check_cmd
if not(c('HSET',h,'x','x')and c('HDEL',h,'x')and c('ZADD',r,0,'x')and c('ZREM',r,'x'))then
return'NOPERM retention configuration required'end
local c=redis.pcall('ZCARD',r)if type(c)=='table'then
return c.err end
if a.key then
local a=b('HGET',h,'q'..a.key)if not a or not q(a).state then
return'ERR Unknown retention group'end elseif a.name then
local a=b('HGET',m,'n:'..a.lane..':'..a.name)if not a then
return'ERR Unknown retention subscription'end
return nil,a end end
local function L(c)if c.layout~=a.layout then
error'shard topology mismatch'end
if#c.consumers>0 then
b('HSET',m,unpack(c.consumers))end
for a=1,#c.groups,1024 do
b('HSET',h,unpack(c.groups,a,math.min(a+1023,#c.groups)))end
b('HDEL',h,'#redo')end
local s
if g=='e:publish'or g=='e:pack'or g=='l:put'then
local b=b('HMGET',h,'#gate','#publishEpoch','o'..a.lane)s=b[1]ag=b[2]or'0'if b[3]==ag then
E=a.lane end else
s=i.gate or b('HGET',h,'#gate')end
if s=='0'then
if g=='e:joint'and a.coalesced then
return-4 end
L(q(b('HGET',h,'#redo')))s=a.layout end
if not s then
return redis.error_reply'ERR missing shard configuration'end
if s~=a.layout and not tonumber(s)then
return redis.error_reply'ERR shard topology mismatch'end
local function A(a,c)local a=b('HGET',m,'n:'..a.lane..':'..(c or a.name))return a and'g:'..a end
if g=='m:begin'then
local f,c,e,g,i=unpack(b('HMGET',h,'#seq','#request','#transfer','#empty','#transferSeq'))if not c then
if not a.request then
return false end
if not redis.acl_check_cmd('HDEL',h,'#request')then
return redis.error_reply'ERR Shard recovery permissions required'end
c=a.request
local i=tonumber(a.borrow and(i or 0)or(f or 0))+1
if i>=9007199254740992 then
return redis.error_reply'ERR revision exhausted'end
local i=string.format('%.0f',i)if a.borrow then
e=i
b('HSET',h,'#transferSeq',e,'#transfer',e,'#request',c)else
f=i
if g then
b('HDEL',h,'#empty')g=false end
b('HSET',h,'#seq',f,'#request',c,'#helpAfter',d+3)end elseif a.passive and not e then
local a=tonumber(b('HGET',h,'#helpAfter')or 0)-d
if a>0 and a<=3 then
return a end
b('HSET',h,'#helpAfter',d+3)end
return{f or'0',c,e,g}end
if g=='m:finish'then
local c=b('HGET',h,'#transfer')if c then
if c==a.ticket then
if a.empty then
b('HSET',h,'#empty',a.empty)end
b('HDEL',h,'#request','#transfer')end elseif a.rev and b('HGET',h,'#seq')==a.rev then
if s==a.rev then
if not redis.acl_check_cmd('HDEL',h,'#snapshot','#request')then
return redis.error_reply'ERR Shard recovery permissions required'end
b('HSET',h,'#gate',a.layout,'#done',a.rev)b('HDEL',h,'#snapshot','#request')else
b('HDEL',h,'#request')end end
return 1 end
if g=='m:check'then
local function c(a,b)return(a or cjson.null)==(b or cjson.null)end
local function g(c,b,a)for b,b in ipairs{'ackTimeoutMs','maxRetries','retryDelayMs','retryMaxMs','required','capacity','seconds'}do
if c[b]~=a[b]then
return'ERR consumer group already has another policy'end end
if l(b)~=l(a.filters)then
return'ERR consumer group already has other filters'end end
local function d(e,a)local f=b('HGET',m,'n:'..a.lane..':'..a.name)if e=='g:deleteConsumer'then
return not f and'true'end
local d=f and q(b('HGET',m,'g:'..f))if not d then
return end
local b=d.filters or q(b('HGET',m,'f:'..f))if e=='e:create'then
local a=g(d,b,a.config)return a and'!'..a or f end
return(e=='e:pause'and c(d.paused,a.paused)or e=='e:filters'and l(b)==l(a.filters)or e=='e:rate'and c(d.capacity,a.capacity)and d.seconds==a.seconds)and'1'end
local function e(a,c)local f,e,d=a=='g:lane'and b('HEXISTS',h,'l'..c.lane)==1,{},{}for d,d in ipairs(aa(c.lane))do
local b=q(b('HGET',h,'q'..d)).state
if a=='g:lane'or(a=='g:groups'and b)or(a=='g:quotas'and not b)or d==c.key then
e[d]=true end end
if a=='g:attach'then
d[c.key]=true end
for a,a in ipairs(c.keys or{})do
d[a]=true end
local a=a~='g:lane'or f
for b in pairs(e)do
a=a and d[b]end
for b in pairs(d)do
a=a and e[b]end
return a and'true'or f and'!ERR Conflicting lane configuration'end
local function f(a,d)local b=b('HGET',h,'q'..d.key)if a=='g:delete'or a=='g:deleteQuota'then
return not b and'true'end
local b=b and q(b)if not b then
return end
local e=c(b.capacity,d.capacity)and b.seconds==d.seconds
if a=='g:create'or a=='g:quota'then
return not e and'!ERR Conflicting quota policy'or(a=='g:quota'or b.state)and'true'end
return(a=='g:rate'and e and(not d.resume or b.state=='ACTIVE')or a=='g:state'and b.state==d.state or a=='g:delay'and c(b.delay,d.afterSeconds)or a=='g:scale'and c(b.quantum,d.quantum))and'true'end
local function g(a,a)local b=b('HGET',h,'#retention:'..a.policy.id)local a,b=b and q(b),a.policy
if b.action=='keep'then
return not a and'true'end
return a and a.action==b.action and c(a.afterMs,b.afterMs)and c(a.duration,b.duration)and'true'end
local function b(b,a)local c=a.policy and g or a.name and d or a.lane and e or f
return c(b,a)or'!Concurrent policy change completed. Read current settings.'end
if not a.params.items then
return b(a.op,a.params)end
local c={}for d,a in ipairs(a.params.items)do
c[d]=b(a.op,a.params)end
return l(c)end
if a.ticket then
local c=b('HGET',h,'#ticket')if s~=a.layout or(b('HGET',h,'#done')or'0')~=a.epoch then
return-9 end
if c and(#c>#a.ticket or(#c==#a.ticket and c>a.ticket))then
return-9 end
if c==a.ticket then
if g=='m:quote'then
return b('HGET',h,'#quote')end
local a=b('HGET',h,'#paid')if a and a~=''then
return a end end
if v then
local a=v()if a~=nil then
return a end end
if g=='m:quote'then
local g,c,e,o=a.empty and q(a.empty),string.match(b('HGET',h,'#need')or'','^(%d+)|([^|]+)|(%d+)$')o=e==a.lane and d-c<5e3 and tonumber(o)or 0
local j,k,e={},tonumber(b('HGET',h,'#donor')),a.name and A(a)local c
local function p()if c then
return c end
c=0
if e and a.scheduled~=nil and a.required>1 and a.chunk>a.required and redis.acl_check_cmd('ZRANGEBYLEX',n,'-','+')then
local e='['..string.sub(e,3)..(a.scheduled and'|1|'or'|0|')local d,f=e..string.format('%016.0f',d)..'~',math.min(16,math.ceil(a.chunk/a.required))for b,b in ipairs(b('ZRANGEBYLEX',n,e,d,'LIMIT',0,f))do
if string.byte(b,-37)~=64 then
break end
c=c+math.min(a.required,64)end end
return c end
local function f(e,f,c)local m=f and m or h
if c==nil then
c=e and b('HGET',m,e)end
if not c then
return false end
local c=q(c)if c.paused or(c.state and c.state~='ACTIVE'and c.state~='DRAINING')then
return false end
if not c.capacity then
return true end
local i=H(c)if(c.start and c.start>i)or(c.hold and c.hold>d)then
return false end
if c.start~=i then
ai(c,i)end
if c.exhausted or c.capacity=='0'then
return false end
if g and g.key==e and g.consumer==f and g.start==i then
c.exhausted=true
b('HSET',m,e,l(c))return false end
local m,n=not f and a.groups and#a.groups or 1,math.min(o,tonumber(c.capacity))local d=math.max(a.required*m,n)local g=K(c.credit or c.slice,c.used,d)if g<d then
local l,o=c.quantum and c.quantum>0 and c.quantum or a.chunk,0
if not f and not c.growth and d>1 and l>d and g==0 then
local a=tonumber(b('HGET',h,'n'..string.sub(e,2))or'0')if a>=8 then
local b=math.min(K(c.slice,'0',8*l),K(c.used,'0',8*l))o=math.min(d*a,math.floor(b/8))end end
local b=math.max(n-g,math.min(l,math.max(d-g,c.growth or o,p()-g)))j[#j+1]={key=e,consumer=f,start=i,units=b,more=g+b<m or nil}if tonumber(c.capacity)<a.size then
if string.sub(a.layout,1,3)=='v2-'then
local b=f and('n:'..a.lane..':'..c.name)or e
local b=tonumber(string.sub(redis.sha1hex(b),1,8),16)k=(b+a.shardIndex%tonumber(c.capacity))%a.size elseif not k then
k=a.shardIndex%tonumber(c.capacity)end end end
return true end
local c=not a.name or f(e,true)if a.groups then
for b,b in ipairs(a.groups)do
if not f(A(a,b),true)then
c=false
break end end end
if c then
local a,b=ab(a.lane,true)for a,d in ipairs(a)do
if not f(d,false,b[a])then
c=false
break end end end
local c=c and#j>0 and l{needs=j,donor=k}or'{}'b('HSET',h,'#ticket',a.ticket,'#quote',c,'#paid','')return c end
if a.receive and c~=a.ticket then
return redis.error_reply'ERR missing credit request'end
local e,j,c,i={},not a.receive,{},{}for f,d in ipairs(a.items)do
local g=d.consumer and m or h
local b=q(b('HGET',g,d.key))if H(b)~=d.start or(b.start and b.start>d.start)then
if not a.receive then
e[f]=-1 end else
if b.start~=d.start then
ai(b,d.start)end
local g=b.credit or b.slice
if a.receive then
if d.units>0 then
b.credit=J(g,d.units)b.growth=math.min(65536,2*d.units)b.exhausted=nil
b.drained=nil end
if d.empty then
local a=K(b.credit or g,b.used,16)if a==0 then
b.exhausted=true
e.empty={key=d.key,consumer=d.consumer,start=d.start}else
b.drained=true
if not d.consumer and a<16 then
b.jointMax=a end end end else
e[f]=K(g,b.used,d.units)if e[f]>0 then
b.credit=J(g,-e[f])end
if(b.credit or g)~=b.used then
j=false end end
if(a.receive and(d.units>0 or d.empty))or(not a.receive and e[f]>0)then
local a=d.consumer and i or c
a[#a+1]=d.key
a[#a+1]=l(b)end end end
if j then
e[#a.items+1]=1 end
local d=l(e)if a.donor then
c[#c+1]='#donor'c[#c+1]=a.donor
c[#c+1]='#refill'c[#c+1]=0 end
c[#c+1]='#ticket'c[#c+1]=a.ticket
c[#c+1]='#paid'c[#c+1]=d
if#i==0 and#c<=1024 then
b('HSET',h,unpack(c))else
c[#c+1]='#gate'c[#c+1]=a.layout
local a={layout=a.layout,groups=c,consumers=i}b('HSET',h,'#gate','0','#redo',l(a))L(a)end
return d end
if g=='m:hold'then
local f,e=unpack(b('HMGET',h,'#done','#snapshot'))local g=tonumber(f or 0)if f==a.rev and s==a.layout and e and e~=''then
return e end
if g>=tonumber(a.rev)then
return 0 end
if g+1~=tonumber(a.rev)then
return redis.error_reply'ERR shard revision mismatch'end
if s==a.rev and e and e~=''then
return e end
if s==a.rev or not redis.acl_check_cmd('HDEL',h,'#snapshot')then
if s~=a.rev then
b('HSET',h,'#gate',a.rev,'#snapshot','')end
local a=a.op=='e:batch'and'Subscription permissions required'or'Shard recovery permissions required'return l{now=d,blocked=a}end
local e,k,p
if a.op=='e:batch'then
local a=redis.acl_check_cmd
if not(a('HSET',m,'x','x')and a('HDEL',m,'x')and pcall(b,'HGET',m,'gid'))then
e='Subscription permissions required'end end
if v and not e then
local a=v()if a~=nil then
return a end end
local i,f={},a.parallel
local j
if f and a.states then
local b=b('HMGET',h,unpack(a.states))if a.op=='g:state'and b[1]then
local b=q(b[1]).state
if b=='ACTIVE'or b=='PAUSED'then
j=a.states[1]end end
for a,a in ipairs(b)do
if not a or not string.find(a,'"state":',1,true)or string.find(a,'"CANCELLED"',1,true)then
f=false
break end end end
local function g(c,d,e)local b=c and b('HGET',d and m or h,c)if b then
local b=q(b)if not b.state or b.state=='CANCELLED'then
f=false end
if a.op=='g:rate'and(b.state=='ACTIVE'or b.state=='PAUSED')then
j=c end
i[#i+1]={index=e,key=c,consumer=d,capacity=b.capacity,seconds=b.seconds,start=b.start,used=b.used,hold=b.hold}else
f=false end end
if not e and(a.op=='g:batch'or a.op=='e:batch')then
for a,a in ipairs(a.rates)do
if a.key then
g('q'..a.key,false,a.index)else
g(A(a),true,a.index)end end elseif a.op=='g:rate'then
g('q'..a.key,false)elseif a.op=='e:rate'then
g(A(a),true)end
if a.op=='g:batch'or a.timers then
local c=redis.acl_check_cmd
if a.timers and not(c('ZADD',t,0,'x')and c('ZREM',t,'x'))then
e='Group timer permissions required'elseif a.lanes and not(c('ZADD',r,0,'x')and c('ZREM',r,'x')and c('HINCRBY',h,'x',1)and c('HDEL',h,'x')and c('HEXISTS',h,'x'))then
e='Group binding permissions required'end
if(a.timers and not pcall(b,'ZCARD',t))or(a.lanes and not pcall(b,'ZCARD',r))then
e='Group index preflight failed'end end
if a.op=='g:delete'or a.op=='g:deleteQuota'or a.op=='g:deleteConsumer'then
local function f(f,e)local a=f=='g:delete'and b('HGET',h,'#retention:g:'..e.key)if f=='g:deleteConsumer'then
local c=e.lane..':'..e.name
a=b('HGET',h,'#retention:p:'..c)or b('HGET',h,'#retention:d:'..c)end
if a then
local a=redis.acl_check_cmd
if not(a('HDEL',h,'x')and a('ZREM',r,'x'))then
return'Retention cleanup permissions required'end
b('ZCARD',r)end
local function g(a)if a.hold and a.hold>d then
return true end
return a.capacity and a.start and a.start+a.seconds*1e3>d and a.used~='0'end
if f=='g:deleteConsumer'then
local a=b('HGET',m,'n:'..e.lane..':'..e.name)local d=a and b('HGET',m,'g:'..a)if not d then
return'Unknown consumer group'end
local f,h='['..a..'|','('..a..'}'if b('ZRANGEBYLEX',n,f,h,'LIMIT',0,1)[1]then
return'Consumer group has queued deliveries'end
if b('ZRANGEBYLEX',y,f,h,'LIMIT',0,1)[1]then
return'Consumer group has dead letters'end
if g(q(d))then
return'Rate window still in use'end
local f,d={},false
for b,b in ipairs(q(b('HGET',m,'a:'..e.lane)or'[]'))do
if b==a then
if d then
return'Repeated consumer group'end
d=true else
f[b]=true end end
if not d then
return'Missing consumer group binding'end
local function j(f)local d=b('HGET',c,'P:'..f)if not d then
return end
local b,c=string.byte(d,1,2)if b==123 or b==124 then
return false end
if(b~=126 and b~=33)or not c or c<1 or c>64 then
return end
local b=q(string.sub(d,3+c*(b==33 and 19 or 16)))if b.lane~=e.lane or b.body~=f or b.n~=c then
return end
if not b.clock then
return false end
if b.lease then
return string.find(','..b.lease.order..',',','..a..',',1,true)~=nil end
if b.groups then
return b.groups[a]~=nil end end
local h,e,g,i,d={},0,'Consumer group has in-flight deliveries','Too many timers to verify drainage safely','0'for c=1,64 do
local c
if not next(f)then
c=b('ZSCAN',o,d,'MATCH',a..':*','COUNT',256)if#c[2]>0 then
return g end else
c=b('ZSCAN',o,d,'COUNT',256)for b=1,#c[2],2 do
local c=c[2][b]local b=string.match(c,'^(%d+):')if b==a then
return g end
if f[b]and string.byte(c,#b+2)==64 then
local a=string.sub(c,#b+2)if not h[a]then
if e>=256 then
return i end
local b=j(a)if b==nil then
return'Cannot verify shared timer'end
if b then
return g end
e=e+1
h[a]=true end end end end
d=c[1]if d=='0'then
return nil,a end end
return i end
local a=e.key
local c=b('HGET',h,'q'..a)local c=c and q(c)if f=='g:delete'then
if not c or not c.state then
return'Unknown group'end elseif not c or c.state then
return'Unknown quota'end
if(b('HGET',h,'n'..a)or'0')~='0'or(b('HGET',h,'z'..a)or'0')~='0'or b('ZRANGEBYLEX',r,'['..a..'\000','('..a..'\001','LIMIT',0,1)[1]then
return'Detach lanes before deletion'end
if g(c)then
return'Rate window still in use'end
b('ZSCORE',t,a)return nil,a end
local b
b,e,k=pcall(f,a.op,a)if not b then
e='Deletion preflight failed'end end
if a.op=='g:retention'then
local b
b,e,p=pcall(G,a.policy)if not b then
e='Retention configuration preflight failed'end end
local c=l{now=d,policies=i,blocked=e,removal=k,retention=p,ready=f or nil,scope=f and not e and j or nil}b('HSET',h,'#gate',a.rev,'#snapshot',c)return c end
if g=='m:release'then
if s==a.rev then
local c=redis.acl_check_cmd('HDEL',h,'#snapshot')if not c and(b('HGET',h,'#snapshot')or'')~=''then
return redis.error_reply'ERR Shard recovery permissions required'end
b('HSET',h,'#gate',a.layout,'#done',a.rev)if c then
b('HDEL',h,'#snapshot')end end
return 1 end
if a.rev then
if b('HGET',h,'#applied')==a.rev then
return b('HGET',h,'#reply')end
if s~=a.rev then
return-9 end
d=a.instant elseif s~=a.layout then
if g~='e:dispatch'and g~='e:pack'and g~='e:publish'then
return-8 end
local a=b('HGET',h,'#snapshot')local a=a and a~=''and q(a)if not a or not a.scope or d<a.now or d-a.now>=5 then
return-8 end
if g=='e:dispatch'then
w=a.scope end end
local function s(a,b)a.growth=nil
a.slice=b.slice
a.hold=b.hold
a.reserve=0
a.start=b.start
a.used=b.used
a.credit=b.credit
a.exhausted=nil
a.drained=nil
a.jointMax=b.jointMax end
local function w()if g=='g:retention'or string.sub(g,1,2)=='r:'or g=='e:retire'then
local function i(a,c)local a=b('HGET',a,c)return a and q(a)end
local function o(a)return redis.error_reply('ERR '..a)end
local function x(a,c)return b('HGET',m,'n:'..a..':'..c)end
local function j(a)return'#retention:'..a end
local function p(a)return'#lease:'..a end
local function s(a)return a and a.pausedAt or(a and a.state=='PAUSED'and a.paused)end
if g=='g:retention'then
if a.blocked then
return o(a.blocked)end
local a=a.policy
local c,d=G(a)if c then
return redis.error_reply(c)end
a.gid=d
local c=i(h,j(a.id))if c and c.action==a.action and c.afterMs==a.afterMs and c.duration==a.duration and c.gid==d then
return'true'end
if a.action=='keep'then
b('ZREM',r,'\000'..a.id)b('HDEL',h,j(a.id),p(a.id))else
b('HSET',h,j(a.id),l(a))b('ZADD',r,0,'\000'..a.id)b('HDEL',h,p(a.id))end
return'true'end
if g=='r:policy'then
return b('HGET',h,j(a.id))end
if g=='r:due'then
local c={}for a,a in ipairs(b('ZRANGEBYSCORE',f(3),'-inf',d,'LIMIT',0,a.limit))do
local e=q(a)local g=e.uncommitted and i(h,j(e.id))if g and g.pending and g.pending.page==e.page then
b('ZADD',f(3),d+1.8e5,a)else
c[#c+1]=a end end
return c end
if g=='r:defer'then
local c=tonumber(b('ZSCORE',f(3),a.receipt))if c and c<=d then
b('ZADD',f(3),d+6e4,a.receipt)end
return 0 end
if g=='r:deleted'then
local c=tonumber(b('ZSCORE',f(3),a.receipt))if c and c<=d then
return b('ZREM',f(3),a.receipt)end
return 0 end
local function z(b)local a={}for b,b in ipairs(aa(b))do
if string.sub(b,1,9)=='customer:'then
a[#a+1]=b end end
if#a==0 then
return b end
table.sort(a)return l(a)end
local function w(a)if a.name and x(a.lane,a.name)~=a.gid then
return false end
if a.kind=='group'then
local c
local e=not a.key
local function f(b,c)return b and(b.action=='archive'and a.action=='discard'or c and b.action==a.action)end
for b,b in ipairs(aa(a.lane))do
if b==a.key then
e=true
c=i(h,'q'..b)elseif f(i(h,j('g:'..b)),a.key and b<a.key)and s(i(h,'q'..b))then
return false end end
if not e then
return false end
if not a.key then
c=i(m,'g:'..a.gid)elseif a.name and f(i(h,j('p:'..a.lane..':'..a.name)),true)and s(i(m,'g:'..a.gid))then
return false end
local b=s(c)if not b or(c.pauseId or tostring(b))~=a.generation or b+a.afterMs>d then
return false end end
return true end
if g=='r:next'then
local e,t=b('HGET',h,'#retentionCursor'),0
local function k(c)local q=string.sub(c,2)local c=i(h,j(q))if not c then
return o'Missing retention policy'end
if c.action=='archive'and not a.archive then
return nil end
local e=i(h,p(q))if e and e.untilMs>d then
return nil end
if c.pending then
local c=c.pending
c.token=a.token
c.untilMs=d+a.leaseMs
local a=l(c)b('HSET',h,p(q),a)return a end
local k,u,g,o,e={},nil,c.lane,c.name,c.gid
local v
if c.key then
local p=i(h,'q'..c.key)if not s(p)or d<p.paused+c.afterMs then
return nil end
v=p.pauseId or tostring(p.paused)local p=c.action=='archive'and a.bundle
local function d(a)local a=b('ZRANGEBYLEX',r,a,'('..c.key..'\001','LIMIT',0,32)for a,a in ipairs(a)do
g=string.sub(a,#c.key+23)local h=i(m,'a:'..g)or{}for d=(c.member==a and c.sub or 1),#h+1 do
e=h[d]c.member=a
c.sub=e and d+1 or nil
local h=(e or g)..'|'if b('ZRANGEBYLEX',e and n or f(1),'['..h,'('..(e or g)..'}','LIMIT',0,1)[1]then
if not e then
if#k>0 then
c.sub=d end
o=nil
return true end
local b=i(m,'g:'..e)if not b or not b.name then
error'Missing retention subscription'end
o=b.name
if not p then
return true end
if w{key=c.key,kind=c.kind,lane=g,gid=e,name=o,action=c.action,afterMs=c.afterMs,generation=v}then
local b=z(g)if u and u~=b then
c.sub=d
return true end
u=b
k[#k+1]={lane=g,name=o,gid=e,member=a,sub=d}if#k==96 then
return true end end end
t=t+1
if t>=128 then
return false end end
c.member=a
c.sub=nil end
if#a==32 then
return false end end
local f,i='['..c.key..'\000',c.member and(c.sub and'['or'(')..c.member
local a=d(i or f)if i and a==nil and#k==0 then
a=d(f)end
if#k>0 then
local a=k[1]g,o,e=a.lane,a.name,a.gid elseif not a then
b('HSET',h,j(q),l(c))return nil end elseif o then
if x(g,o)~=e then
return nil end
if c.kind=='group'then
local a=i(m,'g:'..e)if not s(a)or d<a.pausedAt+c.afterMs then
return nil end
v=a.pauseId or tostring(a.pausedAt)end end
if not c.key then
local h,g,i=(e or g)..'|',n,'('..(e or g)..'}'if c.kind=='dlq'then
local a=d-c.afterMs
local b=string.format('%016.0f',math.max(0,a))if not e then
b=a<0 and'0'..string.format('%016.0f',9e15+a)or'1'..b end
g=e and y or f(2)i='['..h..b..string.char(255)end
if not b('ZRANGEBYLEX',g,'['..h,i,'LIMIT',0,1)[1]then
return nil end end
c.page=c.page or a.token
local d={id=q,page=c.page,revision=c.revision,key=c.key,kind=c.kind,action=c.action,lane=g,name=o,gid=e,generation=v,duration=c.duration,afterMs=c.afterMs,untilMs=d+a.leaseMs,token=a.token,limit=a.limit,budget=a.budget}if#k>1 then
d.sources=k
d.tenant=u
d.perSource=a.limit
d.limit=math.min(2048,#k*a.limit)end
local a=l(d)b('HSET',h,p(q),a,j(q),l(c))return a end
local i=e and'('..e or'[\000'local f,g
local d=a.from
for c=1,64 do
local c=b('ZRANGEBYLEX',r,i,'(\001','LIMIT',0,1)[1]if not c and e then
c=b('ZRANGEBYLEX',r,'[\000','['..e,'LIMIT',0,1)[1]end
if not c or g==c or c==a.from then
d=false
break end
g=g or c
f=c
local a=k(c)if a then
if e~=c then
b('HSET',h,'#retentionCursor',c)end
return a end
if c==e then
d=false
break end
if t>=64 then
break end
i='('..c end
if f and f~=e then
b('HSET',h,'#retentionCursor',f)end
return d and l{from=d~=''and d or g}or nil end
local c=i(h,p(a.id))if not c or c.token~=a.token then
return 0 end
if g=='r:release'then
return b('HDEL',h,p(a.id))end
local e=i(h,j(a.id))if not e or e.revision~=c.revision or c.untilMs<=d then
return 0 end
if g=='r:cancel'then
if e.pending and e.pending.page==c.page then
e.pending=nil
e.page=nil
b('HSET',h,j(c.id),l(e))end
return 1 end
if c.sources then
for a,a in ipairs(c.sources)do
if z(a.lane)~=c.tenant or not w{key=c.key,lane=a.lane,name=a.name,gid=a.gid,kind=c.kind,generation=c.generation,action=c.action,afterMs=c.afterMs}then
return 0 end end elseif not w(c)then
return 0 end
if g=='r:chunk'then
local h,e,f=a.index,a.offset,a.length
local function g(a,b)return type(a)=='number'and a>=b and a%1==0 end
if c.action~='archive'or not c.stamp or c.stamp~=a.stamp or not c.chunks or not g(h,1)or not g(e,0)or not g(f,1)or f>2097152 then
return 0 end
local a=c.chunks[h]if not a or not a[1]or e>=a[2]or e+f>a[2]or(a[4]and a[4]<=d)then
return 0 end
local b=b('HGET',a[3]and aG or k,a[1])if not b or#b~=a[2]then
return 0 end
return string.sub(b,e+1,e+f)end
if g=='r:stage'then
if c.action~='archive'or not a.count or a.count<1 or a.count>c.limit then
return 0 end
if e.pending and(e.pending.digest~=a.digest or e.pending.page~=c.page)then
return 0 end
if c.sources then
local b
for d,c in ipairs(c.sources)do
c.count=a.counts[d]if c.count==0 and not b then
b=c end end
if b then
e.member=b.member
e.sub=b.sub end end
c.chunks=nil
c.stamp=nil
c.untilMs=nil
c.token=nil
c.digest=a.digest
c.limit=a.count
if a.checkpoint then
if c.checkpoint and c.checkpoint.key~=a.checkpoint.key then
return o'Archive destination changed'end
local e=redis.acl_check_cmd
if not(e('ZREM',f(3),'x')and e('ZADD',f(3),0,'x')and e('HSET',h,'x','x'))then
return o'Archive checkpoint permissions required'end
if c.cleanup then
b('ZREM',f(3),c.cleanup)end
c.checkpoint=a.checkpoint
c.cleanup=l{uncommitted=a.checkpoint,id=c.id,page=c.page}b('ZADD',f(3),d+1.8e5,c.cleanup)end
e.pending=c
b('HSET',h,j(e.id),l(e))return 1 end
if a.stamp then
if not e.pending or e.pending.digest~=a.stamp or e.pending.page~=c.page then
return 0 end
c=e.pending end
if not c.gid then
return o'Invalid retention route'end
if a.stamp then
c.limit=math.min(c.limit,a.count)end
a.lane=c.lane
a.name=c.name
a.job=c
a.policy=e end
if a.blocked then
return redis.error_reply('ERR '..a.blocked)end
local function aI()if a.layout then
local a=b('HGET',h,'#applied')or''if g=='e:pages'then
return a end
return a..':'..(b('HGET',h,'#ticket')or'')end
return(b('HGET',h,'#policy')or'')..':'..(b('HGET',m,'#policy')or'')end
if a.denied and(g=='e:ready'or g=='e:pages')then
local e,f,g,a=unpack(a.denied)if d<f or d>=g or aI()~=e then
return-6 end
if a and(b('HGET',c,'#idle')~=a or b('HGET',c,'seq')~=string.match(a,'^%d+')or b('HGET',u,'p'))then
return-6 end end
if(g=='e:pages'and a.ids)or a.coalesced then
z=b('HGET',u,'p')if z then
return-4 end end
if v and g~='g:maintain'and g~='l:tick'then
local a=v()if a~=nil then
return a end end
if string.sub(g,1,2)=='g:'then
local function i(a)local a=b('HGET',h,'q'..a)return a and q(a)end
if g=='g:info'then
local function e(b)if not b or not b.state then
return false end
local c=b.start==H(b)and J(b.used,b.reserve or 0)or'0'if a.totals then
return c end
local a
if b.capacity and b.hold and b.hold>d then
a=b.hold end
return l{state=b.state,capacity=b.capacity,seconds=b.seconds,used=c,hold=a}end
if not a.keys then
return e(i(a.key))end
local c={}if#a.keys>1 and redis.acl_check_cmd('HMGET',h,'x')then
for a,b in ipairs(a.keys)do
c[a]='q'..b end
c=b('HMGET',h,unpack(c))for b,a in ipairs(c)do
c[b]=e(a and q(a))end else
for a,b in ipairs(a.keys)do
c[a]=e(i(b))end end
if a.totals~=nil then
c[#a.keys+1]=b('HGET',h,'#done')or'0'end
return c end
local j=(g=='g:batch'or(g=='g:rate'and a.rev))and{}local function n(c,d)if j then
j['q'..c]=d
return end
if a.change then
b('HSET',h,'q'..c,l(d),'#policy',a.change)else
b('HSET',h,'q'..c,l(d))end end
local function k(a)if a.paused and a.delay then
return a.paused+a.delay*1e3 end end
local function p(c,e,a)local f,a=b('HEXISTS',h,'s'..c)==1,a or false
if not a then
for b,b in ipairs(e)do
local b=k(i(b))if b and b<=d then
a=true
break end end end
if f==a then
return 0,a end
if a then
b('HSET',h,'s'..c,'1')else
b('HDEL',h,'s'..c)end
for c,c in ipairs(e)do
b('HINCRBY',h,'z'..c,a and 1 or-1)end
return 1,a end
local function u(e,c)local a=k(c)c.cursor=nil
c.waking=nil
if(not a or a>d)and tonumber(b('HGET',h,'z'..e)or'0')>0 then
a=d
c.waking=true end
if a then
b('ZADD',t,a,e)else
b('ZREM',t,e)end end
local function v(c,a,f)local d=c..'\000'local e='['..d
if a and a~=cjson.null then
e='('..d..a..'\255'end
return b('ZRANGEBYLEX',r,e,'('..c..'\001','LIMIT',0,f)end
local c=a.background and 1024
local function o(l,j,m,f)if f<2 or not redis.acl_check_cmd('HMGET',h,'x')then
return end
local g,i={},{}for a=1,f do
g[a]=string.sub(m[a],#l+23)i[a]='s'..g[a]end
Q,e=nil,nil
local l=ap(g,true,j)or Q
if not l then
return end
local n,m=b('HMGET',h,unpack(i)),{}if not j then
for b,a in pairs(e)do
if a and string.find(a,'"paused":',1,true)then
local a=k(q(a))if a and a<=d then
m[b]=true end end end end
local a,e,k={},{},{}local d
for b,g in ipairs(g)do
local g=l[g]d=j or false
if not d then
for a,a in ipairs(g)do
if m[a]then
d=true
break end end end
if d~=(not not n[b])then
if d then
a[#a+1]=i[b]a[#a+1]='1'else
e[#e+1]=i[b]end
local b=d and 1 or-1
for a,a in ipairs(g)do
k[a]=(k[a]or 0)+b end end
if c then
c=c-#g
if c<=0 then
f=b
break end end end
if#a>0 then
b('HSET',h,unpack(a))end
if#e>0 then
b('HDEL',h,unpack(e))end
for c,a in pairs(k)do
if a~=0 then
b('HINCRBY',h,'z'..string.sub(c,2),a)end end
return g[f],d,#a/2+#e,f end
local function f(a,f)local e=i(a)local g=v(a,e.cursor,f+1)local f,h=math.min(#g,f),k(e)local i=h and h<=d
local d,j,h,l=o(a,i,g,f)if l then
f=l else
h=0
for b=1,f do
d=string.sub(g[b],#a+23)local a=aa(d)local e
e,j=p(d,a,i)h=h+e
if c then
c=c-#a
if c<=0 then
f=b
break end end end end
if#g>f then
e.cursor=string.sub(g[f],#a+2,#a+21)else
e.cursor=nil
b('ZREM',t,a)if e.waking then
e.waking=nil
local c=k(e)if c then
b('ZADD',t,c,a)end end end
n(a,e)return f,d,j,h end
local function w(a,e)local a,b=math.min(a,256),F or b('ZRANGEBYSCORE',t,'-inf',d,'LIMIT',0,e and 16 or 1)for b,b in ipairs(b)do
local d,b,f,g=f(b,a)if not e then
if not b then
return nil end
return l{laneId=b,phase=f and'HIBERNATED'or'ACTIVE',changed=g}end
a=a-d
if a==0 or c<=0 then
break end end
return nil end
local function e(e,c)local a,f=c.lane,c.key
local function g(a)return redis.error_reply('ERR '..a)end
local function o(a)if a~=cjson.null then
return a end end
if e=='g:maintain'then
return w(c.limit,c.background)end
if e=='g:delete'or e=='g:deleteQuota'or e=='g:deleteConsumer'then
local d=c.removal
if not d then
return g'Missing deletion preflight'end
local function g(a)if not b('HGET',h,'#retention:'..a)then
return end
b('ZREM',r,'\000'..a)b('HDEL',h,'#retention:'..a,'#lease:'..a)end
if e=='g:deleteConsumer'then
g('p:'..a..':'..c.name)g('d:'..a..':'..c.name)b('HDEL',m,'only:'..a,'route:'..a)local f='a:'..a
local e=q(b('HGET',m,f))for a,b in ipairs(e)do
if b==d then
table.remove(e,a)break end end
if#e==0 then
b('HDEL',m,f)else
b('HSET',m,f,l(e))end
b('HDEL',m,'n:'..a..':'..c.name,'g:'..d,'f:'..d)else
if e=='g:delete'then
g('g:'..f)end
b('ZREM',t,f)b('HDEL',h,'q'..f,'n'..f,'z'..f)end
return'true'end
if e=='g:create'or e=='g:quota'then
local b,a=o(c.capacity),i(f)if a and(a.capacity~=b or a.seconds~=c.seconds)then
return g'Conflicting quota policy'end
if not a then
a={capacity=b,slice=c.slice,seconds=c.seconds,used='0',delay=3600}end
if e=='g:create'and not a.state then
a.state='ACTIVE'end
n(f,a)return'true'end
if e=='g:members'then
local a=i(f)if not a or not a.state then
return'[]'end
local a=v(f,c.after,c.limit)for b,c in ipairs(a)do
a[b]=string.sub(c,#f+23)end
return#a==0 and'[]'or l(a)end
if e=='g:list'then
local b={}for a,a in ipairs(aa(a))do
if i(a).state then
b[#b+1]=a end end
return#b==0 and'[]'or l(b)end
if a then
local k,m,j=aa(a),{},{}for a,a in ipairs(k)do
m[a]=true
local b=i(a).state
if(e=='g:attach'or e=='g:detach')and a~=f or e=='g:groups'and not b or e=='g:quotas'and b then
j[a]=true end end
if f then
local a=i(f)if not a or not a.state then
return g'Unknown group'end
if e=='g:attach'then
j[f]=true end end
for a,b in ipairs(c.keys or{})do
local a=i(b)if not a or(e=='g:groups'and not a.state)or(e=='g:quotas'and a.state)then
return g'Unknown or incompatible quota or group'end
j[b]=true end
local d={}for a in pairs(j)do
d[#d+1]=a end
table.sort(d)if e=='g:lane'and b('HEXISTS',h,'l'..a)==1 then
if#k~=#d then
return g'Conflicting lane configuration'end
for a,b in ipairs(d)do
if k[a]~=b then
return g'Conflicting lane configuration'end end
return'true'end
local g=b('HEXISTS',h,'s'..a)==1
local function f(d,e)local a=d..'\000'..c.ordinal..':'..a
if e>0 then
b('ZADD',r,0,a)else
b('ZREM',r,a)end
b('HINCRBY',h,'n'..d,e)if g then
b('HINCRBY',h,'z'..d,e)end end
for a in pairs(m)do
if not j[a]then
f(a,-1)end end
for a in pairs(j)do
if not m[a]then
f(a,1)end end
b('HDEL',h,'o'..a)if#d==0 and e~='g:lane'then
b('HDEL',h,'l'..a)if c.change then
b('HSET',h,'#policy',c.change)end elseif c.change then
b('HSET',h,'l'..a,l(d),'#policy',c.change)else
b('HSET',h,'l'..a,l(d))end
p(a,d)return'true'end
local a=i(f)if not a or not a.state then
if e=='g:sleep'then
return nil end
return g'Unknown group'end
if e=='g:sleep'then
local g,b,e,c,f=tonumber(b('HGET',h,'n'..f)or'0'),tonumber(b('HGET',h,'z'..f)or'0'),a.state,0,k(a)if f and f<=d then
c=g-b
e=c==0 and'HIBERNATED'or'HIBERNATING'elseif a.waking and b>0 then
e='RESUMING'c=b end
return l{state=a.state,afterSeconds=a.delay,pausedAt=a.paused,dueAt=f,phase=e,lanes=g,sleeping=b,pending=c}end
if e=='g:state'and a.state==c.state then
return'true'end
local i=e=='g:rate'and c.resume and a.state~='ACTIVE'if e=='g:rate'and not i and a.capacity==o(c.capacity)and a.seconds==c.seconds then
if j then
n(f,a)end
return'true'end
if a.state=='CANCELLED'then
return g'Group cancelled'end
if e=='g:delay'then
a.delay=o(c.afterSeconds)if a.paused then
u(f,a)end elseif e=='g:scale'then
a.quantum=c.quantum elseif e=='g:rate'then
a.capacity=o(c.capacity)if a.seconds~=c.seconds then
a.seconds=c.seconds
if a.start or(a.hold and a.hold>d)then
a.hold=math.max(a.hold or 0,H(a)+a.seconds*1e3)end
a.start=nil
a.used='0'end elseif e~='g:state'then
return g'Unknown group operation'end
if e=='g:state'or i then
a.state=i and'ACTIVE'or c.state
if c.layout and a.state~='ACTIVE'and a.state~='PAUSED'then
b('HINCRBY',h,'#publishEpoch',1)end
a.paused=a.state=='PAUSED'and d or nil
a.pauseId=a.paused and(c.rev or c.change)or nil
u(f,a)end
a.reserve=0
n(f,a)return'true'end
if not j then
return e(g,a)end
local c={}for d,b in ipairs(a.items or{a})do
b.rev=a.rev
b.layout=a.layout
local a=e(b.op or g,b)c[d]=type(a)=='table'and'!'..a.err or a end
for a,a in ipairs(a.adjust)do
local b=j[a.key]if b then
s(b,a)end end
local d=a.items and l(c)or c[1]local c={'#applied',a.rev,'#reply',d}if a.open and not string.find(d,'!',1,true)then
c[5]='#gate'c[6]=a.layout
c[7]='#done'c[8]=a.rev end
for a,b in pairs(j)do
c[#c+1]=a
c[#c+1]=l(b)end
b('HSET',h,unpack(c))return d end
local aq=i.canSettle
if a.denied and((g=='e:ready'and#a.lanes==0)or(g=='e:pages'and not a.ids and#a.scan==0))then
if not b('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,1)[1]and not b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,1)[1]then
return{}end
if g=='e:pages'and a.denied[4]then
return-6 end end
local C=67108864
local function R(a,b)if not b then
return#a end
local b,c,d,e=string.byte(a,11,14)return math.max(#a,((b*256+c)*256+d)*256+e)end
local function F(a)local a=b('HGET',m,a)if a then
return q(a)end end
local function P(a,c)b('HSET',m,a,l(c))end
local function aT(b,a,c)local d,c=J(b.used,c),a and',"used":"'..b.used..'"}'if a and string.sub(a,-#c)==c then
a=string.sub(a,1,-#c-1)else
b.used=nil
a=string.sub(l(b),1,-2)end
b.used=d
return a..',"used":"'..d..'"}'end
local function r(a)return redis.error_reply('ERR '..a)end
local function Z(c,a,d)if a==nil then
a=b('HGET',m,'f:'..c)end
if a then
return q(a)end
return(d or F('g:'..c)).filters end
local function z(a)return string.format('%016.0f',math.max(0,a))end
if g=='e:born'then
return b('HGET',m,'#born')end
if g=='e:create'or g=='e:pause'or g=='e:filters'or g=='e:rate'or g=='e:batch'then
local h=a.rev or a.change
local function c(f,a)local g='n:'..a.lane..':'..a.name
local e=b('HGET',m,g)local c=e and b('HGET',m,'g:'..e)local c=c and q(c)if f=='e:create'then
if not b('HGET',m,'#born')then
b('HSET',m,'#born',z(d))end
if c then
local function d(c,b,a)for b,b in ipairs{'ackTimeoutMs','maxRetries','retryDelayMs','retryMaxMs','required','capacity','seconds'}do
if c[b]~=a[b]then
return'ERR consumer group already has another policy'end end
if l(b)~=l(a.filters)then
return'ERR consumer group already has other filters'end end
local d=d(c,Z(e,nil,c),a.config)if d then
return redis.error_reply(d)end
if not c.name or c.filters then
c.name=a.name
c.filters=nil
b('HSET',m,'g:'..e,l(c),'f:'..e,l(a.config.filters))end
return e end
e=J(b('HGET',m,'gid')or'0',1)if#e>19 or(#e==19 and e>'9223372036854775807')then
return r'consumer ID exhausted'end
local c=F('a:'..a.lane)or{}c[#c+1]=e
a.config.slice=a.slice
a.config.name=a.name
a.config.lane=a.lane
if a.config.paused then
a.config.pausedAt=d
a.config.pauseId=h or z(d)end
if#c==2 then
b('HDEL',m,'only:'..a.lane)end
local d=a.config.filters
a.config.filters=nil
local f=#c==1 and#d<=64 and l{c,d}or'false'b('HSET',m,'gid',e,'#policy',e,'a:'..a.lane,l(c),'g:'..e,l(a.config),'f:'..e,l(d),g,e,'route:'..a.lane,f)return e end
if not c then
return r'unknown consumer group'end
if f=='e:pause'or f=='e:filters'or f=='e:rate'then
if f=='e:pause'then
if a.paused and not c.paused then
c.pausedAt=d
c.pauseId=h end
if not a.paused then
c.pausedAt=nil
c.pauseId=nil end
c.paused=a.paused elseif f=='e:filters'then
local d=F('a:'..a.lane)local d=#d==1 and#a.filters<=64 and l{d,a.filters}or'false'if c.filters then
c.filters=nil
b('HSET',m,'g:'..e,l(c),'f:'..e,l(a.filters),'route:'..a.lane,d)else
b('HSET',m,'f:'..e,l(a.filters),'route:'..a.lane,d)end
return 1 else
if c.seconds~=a.seconds then
c.seconds=a.seconds
if c.start or(c.hold and c.hold>d)then
c.hold=math.max(c.hold or 0,H(c)+c.seconds*1e3)end
c.start=nil
c.used='0'end
c.capacity=a.capacity end
if a.change then
b('HSET',m,'g:'..e,l(c),'#policy',a.change)else
P('g:'..e,c)end
return 1 end end
if g~='e:batch'then
return c(g,a)end
local b={}for d,a in ipairs(a.items)do
local a=c(a.op,a)b[d]=type(a)=='table'and'!'..a.err or tostring(a)end
return l(b)end
if not redis.acl_check_cmd('HGET',c,'#bin')or(g=='e:pack'and not redis.acl_check_cmd('HLEN',c))then
return redis.error_reply'NOPERM state read permissions required'end
if p and not i.canDispatch(redis.acl_check_cmd)then
return redis.error_reply'NOPERM active lane index permissions required'end
local function N(a)if a>=1e12 and a<1e13 then
return'000'..a end
return z(a)end
local function G(a,b)return a..(b and'|1|'or'|0|')end
local function v(a,b)return a..':'..b end
local ay,az,aU,aV,ar
if not M then
function ay(a,c)if a.paused or(a.capacity and a.hold and d<a.hold)then
return false end
local b=H(a)if a.start and b<a.start then
return false end
if b~=a.start then
ai(a,b)c=nil end
return true,c end
function az(e,c,f,d)aQ(a.lane,d)if c.capacity then
b('HSET',m,'g:'..e,aT(c,f,d))end end
function aU(g,h,i,d,e,f,j,k)local a='i'..e..N(f)..(a.worker or'')b('HSET',c,'d:'..g,a,'t:'..e,g)b('ZADD',o,f,g)if k then
return{'["'..i..'",'..string.sub(k,40,-2)..',false,"'..e..'",'..f..']',j,h}end
return{l{i,d.kind,d.at,d.ex,d.enc,false,e,f},j,h}end
function aV(e,h,i,j,k,d,f,g,m)d[6]=false
d[7]=f
d[8]=g
d[9]=a.worker or false
local a=l(d)b('ZREM',n,i)b('HSET',c,j,string.sub(k,1,44)..a,'t:'..f,e)b('ZADD',o,g,e)return{a,m,h}end
function ar(c)if c then
if a.rebalanced then
return{}end
if redis.acl_check_cmd('HSET',h,'#need','')then
b('HSET',h,'#need',d..'|'..a.lane..'|'..c)end end
if not a.rebalanced then
local a=tonumber(b('HGET',h,'#refill'))if a and d>=a and d<a+16 then
return-10 end
if redis.acl_check_cmd('HSET',h,'#refill',d)then
b('HSET',h,'#refill',d)end end
return-7 end end
if not M or a.fair then
function i.bulk(d,e,a)for c=1,#a,2048 do
b(d,e,unpack(a,c,math.min(#a,c+2047)))end end
do
local c,d=string.find,string.sub
function i.fairParts(a)local b=c(a,'#',1,true)local c=b and c(a,'#',b+2,true)if c and c<#a then
return d(a,b+1,c-1),d(a,c+1),b end
return nil,nil,b end end
function i.fairEntry(a,b,c,d,e)return a..'|2|'..c..'\001'..d..':'..b..':'..e end
function i.readyKeys(a,b)local b,d=i.fairParts(b.kind)if not b then
return a.key end
local c=string.match(a.key,'^%d+|%d|(.*)$')return a.gid..'|3|'..c,i.fairEntry(a.gid,b,d,string.sub(c,1,-38),a.id)end
function i.queuedAs(b,c,a)local b,c=i.readyKeys(b,c)return b==a or c==a end
function i.memberCost(a,b)local a=a.fair.c
return type(a)=='table'and a[b]or a end
function i.memberKind(a,b)return a.fair and a.kind..'#'..i.memberCost(a,b)..'#'..a.fair.k or a.kind end
function i.frameEntry(a,c,d,b)if b and string.sub(b,#c+1,#c+3)=='|3|'then
return b end
local b=0
if type(a.fair.c)=='table'then
for c=d+1,a.n do
b=b+a.fair.c[c]end else
b=a.fair.c*(a.n-d)end
return c..'|2|'..a.fair.k..'\001'..a.order..':'..string.format('%.0f',b)..'x'..(a.n-d)..':'..a.body end
function i.queued(a,b)return a.at and b..'|3|'..a.order..':'..a.body or i.frameEntry(a,b,0)end
function i.currentEntry(a,c)local d=i.queued(a,c)return a.at and not b('ZSCORE',n,d)and i.frameEntry(a,c,0)or d end
if a.fair then
function i.join(c,n,h)local a,j,k,g,l,d=f(1),f(2),{},{},{},{}local o,m
for a=1,#c,512 do
local e=math.min(#c,a+511)local f=b('HMGET',j,unpack(c,a,e))for e=a,e do
local e,a=c[e],f[e-a+1]local f,i,h=c[e],h and h[e]or 0,a and string.byte(a)==112
if not a or h or i>0 then
local c=k[f]if not c then
local a=b('HGET',j,f)local b=tonumber(a)or 1e12
local a=math.max(b,tonumber(string.sub(a or'',-16))or 0)c={clock=b,start=a,next=a}k[f]=c end
local j=string.sub(e,#f+2)if a then
if h then
a=string.sub(a,2)end
l[#l+1]=f..(h and'}'or'|')..a..j
a=tonumber(a)end
local b
if i>0 then
b=(a and not h and a or math.max(a or 0,c.clock))-1e3*i else
local d=c.clock+4e3*n[e]b=math.min(c.start,d)if a and a>c.clock and a>=b then
b=a else
c.next=math.max(c.next,math.min(c.next+n[e],d))end end
if b~=o then
o,m=b,z(b)end
local a=#g
g[a+1]='0'g[a+2]=f..'|'..m..j
a=#d
d[a+1]=e
d[a+2]=m end end end
for b,a in pairs(k)do
d[#d+1]=b
d[#d+1]='0000000000000000000000000000000000000000000000000'..z(a.clock)..'.00000'..z(a.next)end
i.bulk('ZREM',a,l)i.bulk('ZADD',a,g)i.bulk('HSET',j,d)end
function i.fairAllowed()local a=redis.acl_check_cmd
return a('HMGET',f(2),'x')and a('HGET',f(2),'x')and a('HSET',f(2),'x','x')and a('HDEL',f(2),'x')and a('ZADD',f(1),0,'x')and a('ZREM',f(1),'x')and a('ZRANGEBYLEX',f(1),'-','+')end end end
local A
if a.fair and not a.validateOnly and(g=='e:publish'or g=='e:pack')then
if not i.fairAllowed()then
return redis.error_reply'NOPERM fair ring permissions required'end
local a,d={},{}A={}local c=0
function A.note(e,b,f)local b=e..'|'..b
if not a[b]then
c=c+1
a[b]=e
a[c]=b
d[b]=f end end
function A.entry(b,g,f,c,d,a,e)if a==nil then
a,e=i.fairParts(g)end
if not a then
return G(b,f)..c..':'..d end
if f then
return b..'|3|'..c..':'..d end
A.note(b,e,a)return i.fairEntry(b,a,e,c,d)end
function A.join()i.join(a,d)end end
local X,S,E=i.page,i.gid,i.layout
if g=='e:claim'and a.limit==1 and not i.tried and a.decode and not a.fair and(not a.previous or string.byte(a.previous,15)==52)and not b('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,1)[1]and not b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,1)[1]then
S=b('HGET',m,'n:'..a.lane..':'..a.name)local g=S
if not g then
return r'unknown consumer group'end
local e='['..G(g,a.scheduled)X=b('ZRANGEBYLEX',n,e,e..N(d)..'~','LIMIT',0,1)local t=X[1]if t and string.byte(t,-37)~=64 then
local e=string.sub(t,-36)local u=v(g,e)local l,j,p
if redis.acl_check_cmd('HMGET',c,'x')then
l,j,E,p=unpack(b('HMGET',c,'d:'..u,'e:'..e,'#bin','s:'..e))else
E=b('HGET',c,'#bin')l=b('HGET',c,'d:'..u)if l and string.byte(l)==114 then
j=b('HGET',c,'e:'..e)end end
if E and E~='2'then
return r'unsupported ID layout'end
if E and not l and not j then
p=b('HGET',c,i.rawId(e))end
local f,s=p and string.byte(p,44)==33 and q(string.sub(p,45)),l and string.byte(l)==114 and j
local l=s and string.byte(j)==35 and string.sub(j,3,38)==e and j
local j,s=s and not l and q(j),l and string.match(l,',([^,]+),%a+%]$',-24)if not string.find(f and f[2]or l or j and j.kind or'','#',l and 40 or 1,true)and((f and f[6]and f[1]==g and(not f[4]or f[4]>d))or(l and(s=='false'or tonumber(s)>d))or(j and not j.pos and not j.parent and(not j.ex or j.ex>d)))then
local s=b('HGET',m,'g:'..g)local q=q(s)local s,v=ay(q,s)if s and W(a.lane,ad(q,1))>0 then
local s=redis.acl_check_cmd
if not(s('ZREM',n,'x')and s('HSET',c,'x','x')and s('ZADD',o,0,'x')and(not q.capacity or s('HSET',m,'x','x'))and(#D==0 or s('HSET',h,'x','x')))then
return redis.error_reply'NOPERM delivery permissions required'end
local c=b('HGET',k,e)if not c then
return r'missing event body'end
if not a.previous or(aq(s,true)and aO(a.previous,g)==1)then
local h
if f then
h=aV(u,e,t,E and i.rawId(e)or's:'..e,p,f,a.seed,d+q.ackTimeoutMs,c)else
b('ZREM',n,t)h=aU(u,e,g,j,a.seed,d+q.ackTimeoutMs,c,l)end
az(g,q,v,1)return{h}end elseif not a.previous then
return I and ar()or{}end end end end
local s
if E==nil then
if g=='e:pack'and redis.acl_check_cmd('HMGET',c,'seq')then
s=i.counters or b('HMGET',c,'seq','ready','timers','history','#bin')E=s[5]else
E=b('HGET',c,'#bin')end
if E and E~='2'then
return r'unsupported ID layout'end end
if X and not X[1]and not a.previous then
return{}end
if g=='e:stats'then
return i.stats()end
local t=E=='2'if not E and g=='e:pack'and not a.separate then
local d=b('HLEN',c)t=d==0
if d>0 and d<=4096 and s and not a.validateOnly and(s[2]or'0')=='0'and(s[3]or'0')=='0'and(s[4]or'0')=='0'and redis.acl_check_cmd('HKEYS',c)and redis.acl_check_cmd('HSET',c,'x','x')and redis.acl_check_cmd('HDEL',c,'x')then
local a={}for b,b in ipairs(b('HKEYS',c))do
local c=string.sub(b,1,2)if c=='P:'then
a=nil
break end
if c=='s:'then
a[#a+1]=b end end
if a then
for e=1,#a,512 do
local f=math.min(#a,e+511)local d=b('HMGET',c,unpack(a,e,f))for b=#d,1,-1 do
d[2*b]=d[b]d[2*b-1]=i.rawId(string.sub(a[e+b-1],3))end
b('HSET',c,unpack(d))b('HDEL',c,unpack(a,e,f))end
b('HSET',c,'#bin',2)E,t='2',true end end end
local function w(a)return t and i.rawId(a)or's:'..a end
local L,T,aW
local function aJ(c,e,a)if not p or not c then
return end
local c=(e and'1'or'0')..c
a=math.max(d,a)if g=='e:fail'and c==L and a>=T then
return end
b('ZADD',p,'LT',a,c)L,T=c,a end
local aK,aj,Y,as,L,T,aA
if g=='e:publish'or g=='e:pack'or g=='e:prime'or g=='e:renew'then
function aK(d,e,a,i,j,h)local f=not a.pos and not a.lane and a.grace==0 and a.body==d
local f=f and'#'..string.char(#i)..d..l{a.kind,a.at,a.ex,a.enc or false}or l(a)local f,g,e,h={w(d),e,'e:'..d,f},{},a.ex and{},(a.at and'1|'or'0|')..N(j)..':'..h
local k='r'..h
for b,c in ipairs(i)do
local i,b=v(c,d),b*2
f[b+3]='d:'..i
f[b+4]=k
g[b-1]=0
g[b]=A and A.entry(c,a.kind,a.at,string.sub(h,3),d)or c..'|'..h..':'..d
if e then
e[b-1]=a.ex
e[b]=i end end
b('HSET',c,unpack(f))if e then
b('ZADD',o,unpack(e))end
b('ZADD',n,unpack(g))aJ(a.lane,a.at,j)end
local function d(a,b)for a,a in ipairs(a)do
if a=='*'or b==a or(string.sub(a,-2)=='.*'and string.sub(b,1,#a-1)==string.sub(a,1,-2))then
return true end end
return false end
local function e(a)local a,c,d,e=F('a:'..a)or{},{},true,0
local f
if#a>=2 and#a<=16 and redis.acl_check_cmd('HMGET',m,'x')then
local c={}for a,b in ipairs(a)do
c[a]='f:'..b end
f=b('HMGET',m,unpack(c))end
for b,a in ipairs(a)do
local a=Z(a,f and f[b])c[b]=a
e=e+#a
if d and b>1 then
if#a~=#c[1]then
d=false else
for a,b in ipairs(a)do
if b~=c[1][a]then
d=false
break end end end end end
if d then
return{a,c[1]or{}},#(c[1]or{})end
return{a,{},c},e end
function aj(d,c)local b
if c==nil then
b=F('route:'..d)elseif c then
b=q(c)end
if b then
return b end
local b,c=e(d)if a.validateOnly or#b[1]==0 or#b[1]>16 then
return b end
if c<=64 then
return b,b end
return{recent={},lists=b}end
local function f(a,c)if not a[3]then
return d(a[2],c)and a[1]or{}end
local b={}for e,f in ipairs(a[3])do
if d(f,c)then
b[#b+1]=a[1][e]end end
return b end
function Y(c,d,g)if a.fair then
d=string.match(d,'^[^#]*')end
local b=c.recent
if not b then
return f(c,d)end
for a,a in ipairs(b)do
if a[1]==d then
return a[2]end end
c.lists=c.lists or e(g)local e=f(c.lists,d)if#e>0 and not a.validateOnly then
if#b>=16 then
table.remove(b,1)end
b[#b+1]={d,e}c.update={recent=b}end
return e end
function as(b,a)if a and redis.acl_check_cmd('HSET',m,'x','x')then
P('route:'..b,a)end end
if a.requiredGroups or a.routes or a.fair or(g=='e:publish'and(#a.items>1 or a.items[1][9]))then
local d,c,a
function L(e,g,f)if a~=f then
d,c,a={},{},f end
local a=c[e]if not a then
a={}for b,b in ipairs(e)do
a[b]=true end
c[e]=a end
for c,e in ipairs(g)do
local c=d[e]if not c then
c=b('HGET',m,'n:'..f..':'..e)d[e]=c end
if not a[c]then
return false end end
return true end end
if g=='e:renew'then
return 0 end
if g=='e:prime'then
if b('HLEN',c)>0 or b('HLEN',k)>0 or b('ZCARD',j)>0 then
return 0 end
local e,c,h,j,d=unpack(q(string.sub(a.route,2)))if not ac(e)then
return 0 end
local i,k=aj(e)local c=Y(i,c,e)if#c==0 or#c>16 then
return 0 end
local g
if d then
if#d~=#c then
return 0 end
local a,b={},{}g={}for b,c in ipairs(d)do
a[c]=b end
for c,c in ipairs(c)do
local d=F('g:'..c)local a=a[d.name]if not a or b[a]then
return 0 end
b[a]=c
g[a]=d end
c=b end
local l=not d and#c>1 and tostring(#c)or(h and tostring(a.at)or'i')local f
if#c>1 and not d then
f=redis.pcall('ZCARD',B)if type(f)=='table'then
return f end else
local a=redis.pcall('LRANGE',B,0,0)if a.err then
return a end
f=#a end
if f~=0 then
return redis.error_reply'ERR orphaned compact ready index'end
if not O(a.route,e,h,j,c,l,math.huge,a.at,d,g)then
return 0 end
as(e,k or i.update)b('HSET',u,'seq',1e8)return 1 end end
local Z
local aL=false
local u,at,B,au,a7
if g~='e:claim'and g~='e:ack'then
function u(a,b)local a=redis.pcall(a,b)if type(a)=='table'then
return a end end
function at(a)return not a or(a=='0'or(#a<=15 and string.match(a,'^%-?[1-9]%d*$')))end
function B(a)local a=redis.pcall('ZRANGEBYSCORE',a,'-inf',d,'LIMIT',0,1)if a.err then
return a end
if a[1]then
aL=true end end
function au(a,b)Z=i.bodies or redis.pcall('HLEN',k)if type(Z)=='table'then
return Z end
return u('ZCARD',n)or(not a and b and u('ZCARD',o))or(a and(B(o)or B(j)or u('ZCARD',y)))or(p and u('ZCARD',p))end
function a7()if s then
return unpack(s,1,4)end
if redis.acl_check_cmd('HMGET',c,'seq')then
return unpack(b('HMGET',c,'seq','ready','timers','history'))end
return b('HGET',c,'seq'),b('HGET',c,'ready'),b('HGET',c,'timers'),b('HGET',c,'history')end end
local a8,a9=(a.grace or 0)>0 and'",false,false,false,'..a.grace..']'or'"]',string.find(ARGV[2],'\\',1,true)local function aX(b,a,d,c,e,f)local g=a9 and string.sub(l(a[3]),2,-2)or a[3]return a[2]..'!["'..b..'","'..g..'",'..(a[4]or'false')..','..(d or'false')..(a[7]and',true,"'or',false,"')..c..a8,A and A.entry(b,a[3],a[4],c,a[1],e,f)or G(b,a[4])..c..':'..a[1]end
i.fair,i.compact,i.share=A,aX,aK
if M and not a.validateOnly then
local b=redis.acl_check_cmd
if not(b('HSET',c,'x','x')and b('HSET',k,'x','x')and b('HINCRBY',c,'seq',1)and b('ZADD',n,0,'x')and(not a.ttl or b('ZADD',o,0,'x'))and b('PERSIST',c)and b('PERSIST',j))then
return redis.error_reply'NOPERM publication permissions required'end end
if M and not a.validateOnly and not p and not a.packed then
local e=a.items[1]local g=e[1]T,aA=aj(a.lane,i.route)local f,l=Y(T,e[3],a.lane),w(g)if#f>0 and#f<=64 and b('HEXISTS',c,l)==0 then
if L and((a.requiredGroups and not L(f,a.requiredGroups,a.lane))or(e[9]and not L(f,e[9],a.lane)))then
return r'required consumer group missing or not subscribed'end
local m,h=f[1],au(false,a.ttl)if h then
return h end
if not ac(a.lane)then
return r'lane closed to publishing'end
local h=redis.pcall('HINCRBY',c,'seq',1)if type(h)=='table'then
return h end
as(a.lane,aA or T.update)aw(k,c,j,nil,Z)local i=e[4]or d
local d=a.ttl and i+a.ttl or false
b('HSET',k,g,V(1))if#f>1 then
aK(g,e[2],{kind=e[3],at=e[4],ex=d,refs=#f,body=g,pos=false,grace=a.grace,enc=e[7]},f,i,z(h)..'0001')else
local a,e=aX(m,e,d,N(i)..':'..z(h)..'0001')b('HSET',c,l,a)b('ZADD',n,0,e)if d then
b('ZADD',o,d,v(m,g))end end
if A then
A.join()end
return{1}end end
if g=='e:publish'and not i.bulk then
function i.bulk(d,e,a)for c=1,#a,2048 do
b(d,e,unpack(a,c,math.min(#a,c+2047)))end end end
local aB,u='{\n"lane":"',',\n"groups":'local ak
local function M(d,a)if a~=0 then
b('HINCRBY',c,d,a)end end
local aY,aC=false,false
if g=='e:claim'or g=='e:joint'or g=='e:pages'or g=='e:dispatch'then
function aY(f,g,d,e,h,i,j,k,a)if a then
local b=#a.timers
a.ready[#a.ready+1]=g
a.timers[b+1]=j
a.timers[b+2]=v(f,d)local c=a.fields
b=#c
c[b+1]='r:'..i
c[b+2]=d
c[b+3]='P:'..d
c[b+4]=k
a.r=a.r+1-e
if not h then
a.t=a.t+e-1 end else
b('ZREM',n,g)b('ZADD',o,j,v(f,d))b('HSET',c,'r:'..i,d,'P:'..d,k)M('ready',1-e)if not h then
M('timers',e-1)end end end
local B
function aC(c,C,r,h,s,H,I,m,i,x,A)local e,n,j,p,D,E=string.sub,string.byte,string.find,string.match,x or g=='e:pages'or(a.coalesced and#h==1),x and h or h[1]local t,f=n(c,1,2)if(t~=126 and t~=33)or not f or f<1 or f>64 or f>m then
return end
if a.coalesced and not a.tail and f~=a.perRoute then
return end
local F=2+f*16
local v,y=F+1+(t==33 and f*3 or 0),aB..a.lane..'","refs":'if e(c,v,v+#y-1)~=y then
return end
local m=j(c,',',v+#y,true)if not m or n(c,m+1)~=9 then
return end
local z,w=nil,m+2
if n(c,w+1)==99 then
if D then
return end
z,w=p(c,'^"clock":"(%d+)",()',w)if not z then
return end end
local g,n,o=p(c,'^"n":(%d+),"bytes":(%d+),()',w)if not o or tonumber(g)~=f then
return end
local n,g=tonumber(n),j(c,',\t',m+2,true)local G=g and j(c,',\t',g+2,true)local g=G and j(c,u,G+2,true)if not g then
return end
A=A or e(C,#E+4,-39)local A='"body":"'..r..'","order":"'..A..'"'if e(c,o,o+#A-1)~=A then
return end
if t==33 then
local a=tonumber((p(c,'^,"latest":(%d+),',o+#A)))if not a or a>d then
return end end
local o=e(c,G+2,g-1)local p=tonumber((p(o..',','"ex":(%d+),')))if(p and p<=d)or(not p and not j(o,'"ex":false',1,true))then
return end
if(j(o,'"at":false',1,true)~=nil)==a.scheduled then
return end
local G,A
if D then
G,A=j(c,'"'..E..'":"r"',g+#u,true)if not A then
return end else
if tonumber(e(c,v+#y,m-1))~=#h then
return end
local a=e(c,g+#u,-2)if h.ready~=a then
local c,b=q(a),0
for a in pairs(c)do
b=b+1 end
if b~=#h then
return end
for a,a in ipairs(h)do
if c[a]~='r'then
return end end
h.ready=a end end
if a.coalesced then
n=n*#h end
if(H>1 or a.coalesced)and n>I then
return false end
local b=b('HGET',k,r)if not b then
return end
local k,q=e(c,3,F),t==33 and e(c,F+1,v-1)if not D then
local j=ak.sharedLease(h,s)local x={body=r,groups=not j and{},ex=p,clock=j and z}local t,y=ak.grant(x,h,s,i,C,0,f)local v=#i.fields
i.fields[v+1]='P:'..r
if j then
i.fields[v+2]=e(c,1,g-1)..j..t..'"}}'else
local a
if z then
if p then
i.t=i.t+1-#h end
a=e(c,1,m+1)..e(c,w,g+#u-1)else
a=e(c,1,g+#u-1)end
i.fields[v+2]=a..l(x.groups)..'}'end
if a.coalesced then
local a={}for b,c in ipairs(s)do
a[b]=d+c.ackTimeoutMs end
return{'{'..o..'}',b,k,q,t,a},f,n end
local a='{'..o..',"roots":"'..t..'","first":1,"count":'..f..',"due":'..y..'}'return{a,b,k,q},f,n end
if not B or a.workers then
local a=a.workers and a.workers[a.offset+1]or a.worker
B=a and',"worker":'..l(a)or''end
local a,d=x or ak.jointRoot(),d+(x and s or s[1]).ackTimeoutMs
local g='"root":"'..a..'","due":'..d
local c=e(c,1,A-3)..'{'..g..B..'}\n'..e(c,A+1)aY(E,C,r,f,p,a,d,c,i)return{'{'..o..','..g..'}',b,false,k,q},f,n end end
local al,ae,am
if g=='e:claim'and t and a.decode and a.limit>1 and a.limit<=64 and not a.fair and not i.tried and not a.previous and not a.ids then
local e=redis.acl_check_cmd
if e('HGET',h,'x')and e('HMGET',h,'x')and e('HGET',m,'x')and e('ZRANGEBYLEX',n,'-','+')and e('ZRANGEBYSCORE',o,'-inf',d)and e('ZRANGEBYSCORE',j,'-inf',d)and not b('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,1)[1]and not b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,1)[1]then
S=S or b('HGET',m,'n:'..a.lane..':'..a.name)ae=i.raw or S and b('HGET',m,'g:'..S)if not ae then
return r'unknown consumer group'end
local f='['..G(S,a.scheduled)X=b('ZRANGEBYLEX',n,f,f..N(d)..'~','LIMIT',0,1)local f=X[1]if not f then
return{}end
local g,d,j=string.byte(f,-37)==64 and string.sub(f,-37)al=g and b('HGET',c,'P:'..g)or nil
if al and string.byte(al,2)==a.limit then
local b
d=i.policy or q(ae)b,j=ay(d,ae)if not b then
return{}end
am=W(a.lane,ad(d,a.limit))if am==0 then
return I and ar()or{}end end
if not(aq(e,true)and e('HGET',k,'x')and e('HSET',h,'x','x')and e('HSET',m,'x','x'))then
X,al,ae,am=nil,nil,nil,nil elseif am==a.limit then
local a=string.sub(a.seed,1,14)..'8'..string.sub(a.seed,16,34)local a=aC(al,f,g,S,d,1,C,am,nil,a)if a then
az(S,d,j,am)return{a}end end end end
local s
local function aZ(b)if a.limit==1 then
local a,b,c,d,e,f=struct.unpack('>I4I2I2I2I4I2',b)return string.format('%08x-%04x-%04x-%04x-%08x%04x',a,b,c,d,e,f)end
s=s or{[0]='00','01','02','03','04','05','06','07','08','09','0a','0b','0c','0d','0e','0f','10','11','12','13','14','15','16','17','18','19','1a','1b','1c','1d','1e','1f','20','21','22','23','24','25','26','27','28','29','2a','2b','2c','2d','2e','2f','30','31','32','33','34','35','36','37','38','39','3a','3b','3c','3d','3e','3f','40','41','42','43','44','45','46','47','48','49','4a','4b','4c','4d','4e','4f','50','51','52','53','54','55','56','57','58','59','5a','5b','5c','5d','5e','5f','60','61','62','63','64','65','66','67','68','69','6a','6b','6c','6d','6e','6f','70','71','72','73','74','75','76','77','78','79','7a','7b','7c','7d','7e','7f','80','81','82','83','84','85','86','87','88','89','8a','8b','8c','8d','8e','8f','90','91','92','93','94','95','96','97','98','99','9a','9b','9c','9d','9e','9f','a0','a1','a2','a3','a4','a5','a6','a7','a8','a9','aa','ab','ac','ad','ae','af','b0','b1','b2','b3','b4','b5','b6','b7','b8','b9','ba','bb','bc','bd','be','bf','c0','c1','c2','c3','c4','c5','c6','c7','c8','c9','ca','cb','cc','cd','ce','cf','d0','d1','d2','d3','d4','d5','d6','d7','d8','d9','da','db','dc','dd','de','df','e0','e1','e2','e3','e4','e5','e6','e7','e8','e9','ea','eb','ec','ed','ee','ef','f0','f1','f2','f3','f4','f5','f6','f7','f8','f9','fa','fb','fc','fd','fe','ff'}local a,b,c,d,e,f,g,h,i,j,k,l,m,n,o,p=string.byte(b,1,16)return s[a]..s[b]..s[c]..s[d]..'-'..s[e]..s[f]..'-'..s[g]..s[h]..'-'..s[i]..s[j]..'-'..s[k]..s[l]..s[m]..s[n]..s[o]..s[p]end
local function ba(b,c)if t then
return string.sub(ARGV[3],16*b-15,16*c)end
return table.concat(a.ids,'',b,c)end
local function bb(a)local b=a.schedule
if not b then
return a.times end
local c={}for d=1,a.n do
local d,e,b=string.byte(b,3*d-2,3*d)local f=1+bit.band(b,63)c[f]=a.at+1024*d+4*e+bit.rshift(b,6)end
return c end
local function s(a)return'\t{"lo":'..(a.lo or 0)..',"hi":'..(a.hi or 0)..','end
local function B(a)local b,c,d=s(a),a.lo,a.hi
a.lo=nil
a.hi=nil
local e=l(a)a.lo=c
a.hi=d
return b..string.sub(e,2)end
local function af(b,a,j,k,r,f,l)if string.byte(b,a+1)~=10 then
return end
local c=aB..r..'","refs":'local m=a+#c
if string.sub(b,a,m-1)~=c then
return end
local h=string.find(b,',',m,true)if not h then
return end
local i=tonumber(string.sub(b,m,h-1))if not i or i%1~=0 or i<1 or(not f and i==1)then
return end
local n=string.find(b,u,h,true)if not n or not string.match(k,'^%d+$')then
return end
local o=n+#u+1
local p=string.byte(b,o)==10
if not p and f==false and not l then
return end
if not p and f and j>f then
return end
local a,c=string.find(b,(p and'\n"'or'"')..k..'":',o,true)if not c then
return end
local a,e,g
if p then
e=string.find(b,'\n',c+1,true)if not e then
return end
g=q(string.sub(b,c+1,e-1))if not f then
if g.special then
return end
local d=s(g)local a=string.find(b,d,o,true)if a==c+1 then
a=string.find(b,d,e,true)end
if not a and((g.lo==0 and g.hi==0)or not string.find(b,'\t{"lo":0,"hi":0,',o,true))then
return end end
e=e+1
a=q('{'..string.sub(b,h+1,n-1)..'}')if not a.sparse or a.n~=j or a.grace~=0 or a.separate or a.expired then
return end
if f and a.ex and a.ex<=d then
return end elseif f then
if string.sub(b,c+1,c+3)~='"r"'then
return end
a=q('{'..string.sub(b,h+1,n-1)..'}')if a.clock or a.n~=j or a.sparse or a.separate or not a.bytes or a.bytes>C or((a.times or string.byte(b)==33)and not a.latest)or(a.latest and a.latest>d)or(a.ex and a.ex<=d)then
return end
e=c+4
g='r'else
if not l or j~=tonumber(string.sub(l,36))then
return end
local f=string.sub(l,1,34)local a='{"root":"'..f..'","due":'if string.sub(b,c+1,c+#a)~=a then
return end
local g=string.match(b,'^(%d+)[,}]',c+#a+1)if not g or tonumber(g)<=d then
return end
e=string.find(b,'\n',c+#a+1,true)if not e then
return end
local a=string.sub(b,1,m-1)..(i-1)..string.sub(b,h,c)..'"+'..f..'"'..string.sub(b,e)return{lane=r,n=j,settled=a}end
a.lane=r
a.refs=i
a.groups={[k]=g}a.patch={b,c,e,k}return a end
local function O(a,c)if a.patch then
local b,d,e,c=unpack(a.patch)local c=a.groups[c]return string.sub(b,1,d)..(a.sparse and B(c)or l(c))..'\n'..string.sub(b,e)end
local b=a.schedule
if not a.bin and not b then
return l(a)end
local e=a.ids
if a.bin then
a.ids=nil end
a.schedule=nil
local f=b and(a.bin and'!'or'|')or'~'local d
if a.sparse and a.bin and a.refs>=8 and a.grace==0 and not a.expired and not a.separate then
local b={}for a,c in pairs(a.groups)do
b[#b+1]='\n"'..a..'":'..B(c)..'\n'end
c='{'..table.concat(b,',')..'}'end
if c then
local e,f,b=a.lane,a.refs,a.groups
a.lane=nil
a.refs=nil
a.groups=nil
if not a.sparse and a.bin and not a.separate and not a.times and not a.map then
local b='"n":'..a.n..',"bytes":'..a.bytes..',"body":'..l(a.body)..',"order":"'..a.order..'"'if a.clock then
b='"clock":"'..a.clock..'",'..b end
if a.latest then
b=b..',"latest":'..a.latest end
local g,h='"ref":"'..a.ref..'",',a.ttl and',"ttl":'..a.ttl or''d=aB..e..'","refs":'..f..',\t'..b..',\t'..g..'"grace":'..a.grace..',"due":'..a.due..',"seq":"'..a.seq..'","enc":true,\t"ex":'..tostring(a.ex)..',"at":'..tostring(a.at or false)..',"kind":'..l(a.kind)..(a.fair and',"fair":'..l(a.fair)or'')..h..',"bin":true'..u..c..'}'else
d=aB..e..'","refs":'..f..','..string.sub(l(a),2,-2)..u..c..'}'end
a.lane=e
a.refs=f
a.groups=b else
d=l(a)end
local c=f..string.char(a.n)..(a.bin and e or'')..(b or'')..d
a.ids=e
a.schedule=b
return c end
local B,_
local function a_()if _>0 then
local a={}for b,c in pairs(B)do
a[#a+1]=b
a[#a+1]=O(c)end
b('HSET',c,unpack(a))end
B=nil
_=0 end
local function bc(a)local b,b=next(a.groups)local c=b.parts
for b=1,#a.singles,48 do
c[#c+1]={first=string.byte(a.singles,b)-47,n=1,root=string.sub(a.singles,b+1,b+34),due=tonumber(string.sub(a.singles,b+35,b+47)),worker=a.owner}end
a.singles=nil
a.owner=nil
return a end
local function P(b,c,e)if b.singles and(g~='e:claim'or a.limit~=1 or not a.decode or not c or not b.groups[c]or(e~=1 and e~=false)or b.owner~=a.worker or(b.ex and b.ex<=d)or tonumber(string.sub(b.singles,36,48))<=d)then
return bc(b)end
return b end
local s,an
local function u(d,a,i,e,f,g,j)if B and B[d]then
return B[d]end
if a and a==an and g==1 and e and s.groups[e]then
return s end
local a=a or b('HGET',c,d)if not a then
return end
local c=string.byte(a)if c==35 then
local b=q(string.sub(a,39))return{refs=string.byte(a,2),kind=b[1],at=b[2],ex=b[3],enc=b[4],body=string.sub(a,3,38),pos=false,grace=0}end
if c==64 then
return end
if c==114 or c==105 then
local b,d=string.sub(d,-36),string.sub(d,3,#d-37)if c==114 then
return{id=b,gid=d,state='r',attempt=0,key=d..'|'..string.sub(a,2)..':'..b}end
return{id=b,gid=d,state='i',attempt=1,receipt=string.sub(a,2,37),due=tonumber(string.sub(a,38,53)),worker=#a>53 and string.sub(a,54)or nil}end
if c==126 or c==33 or c==124 then
local b=string.byte(a,2)local d=c==124 and 2 or 2+16*b
local h=c==126 and d or d+3*b
local b=e and d>2 and af(a,h+1,b,e,f,g,j)if not b then
b=q(string.sub(a,h+1))end
if b.settled then
return b end
local f=b.lease
if f and not i then
if b.clock then
b.clockDue=f.due end
local a=0
b.groups={}for c in string.gmatch(f.order,'%d+')do
local d=string.sub(f.roots,34*a+1,34*a+34)a=a+1
b.groups[c]={root=d,joint=a,due=f.due,worker=f.worker}end
b.lease=nil end
if d>2 then
b.ids=string.sub(a,3,d)end
if c~=126 and(not i or b.sparse)then
b.schedule=string.sub(a,d+1,h)end
if b.singles then
return P(b,e,g)end
return b end
local a=q(a)if a.singles then
return P(a,e,g)end
return a end
if g=='e:frame'then
if a.due<=d or b('HGET',c,'r:'..a.root)~=a.body then
return false end
local c=u('P:'..a.body)if not c or not c.seq or c.separate or not c.bytes or c.bytes>65536 or a.frame~=G(c.lane,c.at)..'r'..(a.shardIndex or 0)..c.body..c.seq then
return false end
return{b('HGET',k,a.body),c.ids,c.schedule or false}end
local function af(f,d)local e=(d.bin or d.schedule)and O(d)or l(d)b('HSET',c,f,e)if d.sparse and not d.patch and g=='e:claim'and a.limit==1 then
s,an=d,e end end
local function aM(b,a)if a.kind then
return'e:'..a.id end
return'd:'..b end
local function an(e,a,d,g,f,h)local i=f=='retry'or f=='redrive'if not aW and i then
b('HDEL',c,'#idle')aW=true end
local f=N(g)..':'..f
a.key=G(a.gid,d.at)..f..':'..a.id
a.state='r'if h then
b('HSET',c,w(a.id),h,aM(e,a),l(a))else
af(aM(e,a),a)end
b('ZADD',n,0,A and not i and A.entry(a.gid,d.kind,d.at,f,a.id)or string.find(d.kind,'#%d+#.')and a.gid..'|3|'..f..':'..a.id or a.key)aJ(d.lane,d.at,g)if d.ex then
b('ZADD',o,d.ex,e)end end
local function bi(d,a)if a then
local d=string.byte(a)==126 and 34 or 44
for d=d,#a,36 do
b('HDEL',c,'t:'..string.sub(a,d,d+35))end end
b('HDEL',c,w(d))b('ZREM',j,d)end
local function aD(c,b)local a=q(string.sub(b,45))local b={id=c,gid=a[1],kind=a[2],at=a[3],ex=a[4],enc=a[5],refs=1,grace=a[10]or 0,body=c,pos=false,signature=string.sub(b,1,43)}if a[6]then
b.state='r'b.attempt=0
b.key=G(b.gid,b.at)..a[6]..':'..c else
b.state='i'b.attempt=1
b.receipt=a[7]b.due=a[8]b.worker=a[9]or nil end
return b end
local function av(a)if a.signature then
b('HSET',c,w(a.id),a.signature)a.signature=nil end end
local s
local function P(e,d,a,f,g)if not f then
a=a or b('HGET',c,w(d))if not a then
return nil end
if string.byte(a,44)==33 then
local a=aD(d,a)if v(a.gid,d)==e then
return a,a end
return nil end end
local a=f~=false and u('e:'..d,f)if a and a.gid then
if v(a.gid,d)==e then
return a,a end
return nil end
if g~=false then
return u('d:'..e,g),a end end
local function aN(f,e,a,g,h)if a.parent then
return s().finishSparse(f,e,a)end
if e~=a then
b('HDEL',c,'d:'..f)end
b('ZREM',o,f)a.refs=a.refs-1
if a.refs>0 then
af('e:'..e.id,a)return end
if not a.pos or b('HINCRBY',c,'f:'..a.body,-1)==0 then
b('HDEL',k,a.body)x=true
if a.pos then
b('HDEL',c,'f:'..a.body)end end
if a.grace==0 then
local d=g or w(e.id)if e==a then
b('HDEL',c,d,'e:'..e.id)else
U.drop(e.id,d,h or b('HGET',c,d))end else
if e.signature then
av(e)else
b('HDEL',c,'e:'..e.id)end
b('ZADD',j,d+a.grace,e.id)end end
local function a0(g,d,a,f,e,h)if a.parent then
return s().finishSparse(g,d,a,f)end
e=e or w(d.id)if d.signature then
return U.single(g,d.id,e,d.signature,f,a.grace)end
if d==a and a.grace==0 and not a.pos then
b('HDEL',c,'t:'..f,e,'e:'..d.id)b('ZREM',o,g)b('HDEL',k,d.id)x=true
return end
if a.grace>0 or a.refs>1 then
local h=(h or b('HGET',c,e))..f
if a.refs>1 then
a.refs=a.refs-1
U.shared(g,d.id,l(a),e,h,f)return end
b('HSET',c,e,h,'t:'..f,'+'..g)else
b('HDEL',c,'t:'..f)end
aN(g,d,a,e,h)end
if g=='e:ack'and#a.ids==1 and not i.done and string.byte(a.ids[1],15)==52 then
local h=a.ids[1]local e,f=b('HGET',c,'t:'..h),b('HGET',m,'n:'..a.lane..':'..a.name)if not f then
return r'unknown consumer group'end
if not e then
return 0 end
local g=string.sub(e,-36)if string.byte(e)==43 then
if a.turn or string.sub(e,2,#e-37)~=f then
return 0 end
local a=b('ZSCORE',j,g)return(not a or tonumber(a)>d)and 1 or 0 end
if string.sub(e,1,#e-37)~=f then
return 0 end
local k=w(g)local l=b('HGET',c,k)local b,a=P(e,g,l)if b and a and b.gid==f and b.state=='i'and b.receipt==h and b.due>d and not a.parent and not a.pos and a.body==g then
local d=redis.acl_check_cmd
if not i.canRelease(d)or((a.refs>1 or a.grace>0)and not d('HSET',c,'x','x'))or(a.refs==1 and a.grace>0 and not d('ZADD',j,0,'x'))then
return redis.error_reply'NOPERM delivery permissions required'end
a0(e,b,a,h,k,l)return 1 end end
local function a1(e,a,c,f,d)av(a)a.state='x'a.reason=f
a.failed=d
if c.enc and not a.bytes then
a.bytes=c.bytes
if not a.bytes and redis.acl_check_cmd('HGET',k,c.body)then
a.bytes=R(b('HGET',k,c.body),true)end end
a.key=a.gid..'|'..z(d)..':'..a.id
b('ZADD',y,0,a.key)af(aM(e,a),a)end
local function U(d,a)b('HDEL',c,'t:'..a.receipt)b('ZREM',o,d)a.receipt=nil
a.due=nil end
local function a2(c,a,b,e,g,f)if a.receipt then
av(a)U(c,a)end
if g==false then
a.attempt=a.attempt-1
a.worker=nil
return an(c,a,b,f,'retry')end
local h=f+math.min(e.retryMaxMs,e.retryDelayMs*2^math.min(40,a.attempt-1))if a.attempt<=e.maxRetries and(not b.ex or math.max(h,d)<b.ex)then
an(c,a,b,h,'retry')else
a1(c,a,b,g,f)end end
local function aD(e,a,c,f)if a.state=='i'and a.due<=d then
a2(e,a,c,f,'ack_timeout',a.due)return true elseif a.state=='r'and c.ex and c.ex<=d then
b('ZREM',n,i.readyKeys(a,c))b('ZREM',o,e)if f.required or a.attempt>0 then
a1(e,a,c,'expired',c.ex)else
aN(e,a,c)end
return true end
return false end
local U
local function bd(c)local d,b='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_',{}local function a(a)return string.sub(d,a+1,a+1)end
for d=1,30,3 do
local c,d,e=string.byte(c,d,d+2)b[#b+1]=a(bit.rshift(c,2))..a(bit.band(c,3)*16+bit.rshift(d,4))..a(bit.band(d,15)*4+bit.rshift(e,6))..a(bit.band(e,63))end
local c,d=string.byte(c,31,32)b[11]=a(bit.rshift(c,2))..a(bit.band(c,3)*16+bit.rshift(d,4))..a(bit.band(d,15)*4)return table.concat(b)end
local be=t and'packet-reference:'or'p:'local function av(d,e,a)for c=1,#a,512 do
b(d,e,unpack(a,c,math.min(#a,c+511)))end end
local function bf(a)if a.vectors then
local e=#a.vectors==1 and a.vectors[1]or table.concat(a.vectors)for f=1,#e,8192 do
local d=math.min(512,(#e-f+1)/16)local g={struct.unpack(string.rep('c16',d),e,f)}if f+8192>#e then
while#a>0 and d<1024 do
d=d+1
g[d]=a[#a]a[#a]=nil end end
b('HDEL',c,unpack(g,1,d))end end
av('HDEL',c,a)end
local function a3(f,g,d,a)local j,k=string.sub,string.byte
d=d or 1
local h,i=not g and not a,math.min(d+(a and 32 or 96)-1,#f)if(i<=d and not a)or not redis.acl_check_cmd('HMGET',c,'x')then
return end
local e={}if h then
a={}end
for b=d,i do
local b=g and j(f[b],-37)or f[b]if b and k(b)==64 and not(a and a[b])then
e[#e+1]='P:'..b
if a then
a[b]=#e end elseif not h then
return end end
if#e==0 then
return end
return b('HMGET',c,unpack(e)),a end
local function a4()return{ready={},timers={},fields={},roots={},subscriptions={},r=0,t=0}end
local function a5(a)if#a.ready>0 then
av('ZREM',n,a.ready)end
if a.next then
av('ZADD',n,a.next)end
if#a.fields>0 then
av('ZADD',o,a.timers)av('HSET',c,a.fields)M('ready',a.r)M('timers',a.t)end end
local function bg()local d={}for b,a in ipairs(a.ids)do
if string.byte(a,15)~=56 or string.byte(a,35)~=35 then
return end
d[b]='r:'..string.sub(a,1,34)end
if not redis.acl_check_cmd('HMGET',c,'x')then
return end
local a=b('HMGET',c,unpack(d))return d,a end
local bh,aE,a6
if a.ids or a.previous then
function bh(w,q,F,e)local m,z,D,A,B,G,C,r=string.sub,string.find,string.byte,string.match,'{\n"lane":"'..a.lane..'","refs":1,\t"n":',',\n"groups":{"'..w..'":{"root":"',{},0
local t,s,i,u
for g,h in ipairs(q)do
local e,E=e[g],a.ids[g]if not e then
return end
local n,f=D(e,1,2)if(n~=126 and n~=33)or not f or f<1 or f>64 or f~=tonumber(m(E,36))then
return end
local n=3+(n==33 and 19 or 16)*f
if m(e,n,n+#B-1)~=B then
return end
local p,H,n=A(e,'^(%d+),"bytes":(%d+),"body":"()',n+#B)if tonumber(p)~=f or m(e,n,n+36)~=h then
return end
local y=z(e,',\t"ref":',n+37,true)if not y then
return end
local p,n=A(e,'^,\t"ref":"([@#]%d+)","grace":(%d+),',y)if not p then
return end
local B=n~='0'if(B and D(p)~=35)or(g>1 and B~=(i~=nil))then
return end
local D=m(E,1,34)local y,y=z(e,G..D..'","due":',y,true)local A=y and A(e,'^(%d+)[,}]',y+1)if not A or tonumber(A)<=d or z(e,'\n',y+1,true)~=#e-2 or m(e,-2)~='}}'then
return end
C[g]=v(w,h)if B then
n=tonumber(n)local d=d+n
local e='~'..m(e,2,2+16*f)..l{n=f,bin=true,enc=true,bytes=tonumber(H),lane=a.lane,refs=0,body=h,ref=p,grace=n,untilMs=d,groups={[w]='+'..D}}if#q==1 then
b('ZREM',o,C[g])M('timers',1-f)b('HSET',c,'P:'..h,e)b('ZADD',j,d,h)M('history',f-1)b('HDEL',k,h)x=true
return f end
if not i then
i,u={},{}end
local a=g*2
i[a-1]=d
i[a]=h
u[a-1]='P:'..h
u[a]=e else
if not t then
t,s={},{}end
t[g]=m(e,3,2+16*f)local a=g*3
s[a-2]='P:'..h
s[a-1]=be..p
s[a]=F[g]end
r=r+f end
b('ZREM',o,unpack(C))M('timers',#q-r)if i then
b('HSET',c,unpack(u))b('ZADD',j,unpack(i))M('history',r-#q)end
b('HDEL',k,unpack(q))x=true
if i then
return r end
x=b('HLEN',k)==0
if not x or b('ZCARD',j)>0 or redis.pcall('ZCARD',n)~=0 or redis.pcall('ZCARD',o)~=0 or redis.pcall('ZCARD',y)~=0 then
s.vectors=t
bf(s)elseif not p and g=='e:ack'and#q==1 then
b('DEL',c)x=false end
return r end
function aE(h,i,j,k,m,l,e,f,n)f=f or b('HGET',c,'r:'..i)if not f then
return false end
local p=not B and g~='e:fail'and h
local e=u('P:'..f,n,false,p,a.lane,false,e)if not e then
return false end
if e.settled then
b('ZREM',o,v(h,f))M('timers',1-e.n)b('HSET',c,'P:'..f,e.settled)return e.n end
if a.whole then
local b=e.groups[h]if e.lane~=a.lane or e.sparse or k~=0 or j~=e.n or type(b)~='table'or b.root~=i or b.due<=d then
return 0 end end
if k>=e.n then
return 0 end
if not e.sparse then
local a=e.groups[h]if type(a)=='string'and a=='+'..i then
if m or g~='e:ack'or(e.untilMs and e.untilMs<=d)then
return 0 end
if not l then
return math.min(j,e.n)end
local a=0
for b,b in ipairs(l)do
if b<e.n then
a=a+1 end end
return a end
if type(a)~='table'or a.root~=i then
return 0 end end
return s().settleLoaded(f,e,h,i,j,k,m,l)end
function a6(g,h)if t and#a.ids<=32 then
local f,e,d
if#a.ids==1 then
local a=a.ids[1]if string.byte(a,15)~=56 or string.byte(a,35)~=35 then
return end
local g='r:'..string.sub(a,1,34)local a=b('HGET',c,g)if not a or string.byte(a)~=64 then
return end
f,e,d={g},{a},{b('HGET',c,'P:'..a)}else
f,e=bg()if not f then
return end
d=a3(e,false,1,{})if not d then
return end end
local b=bh(g,e,f,d)if b then
return b end
if h then
local b=a.ids[1]local c=tonumber(string.sub(b,36))if c and d[1]then
return aE(g,string.sub(b,1,34),c,0,a.turn,nil,b,e[1],d[1])end
return end
return s().settleMany(g,nil,f,e,d)end
return s().settleMany(g)end end
local av,aY={M,aY,aC,G,v,z,bc,be,av,bf,a3,a4,a5,bg},{}s=function(A)if ak and not A then
return ak end
local z,aw,aI,E,s,H,aC,X,v,ac,ai,P,aK,aG=unpack(av)local function f(b,a)if b.bin then
return aZ(string.sub(b.ids,16*a-15,16*a))end
return string.sub(b.ids,36*a-35,36*a)end
local function Y(a,b)if a.fair then
return i.frameEntry(a,b,0)end
return E(b,a.at)..a.order..':'..a.body end
if A then
local function q(q,m,c,u,g,v,h)local j,l=c[2],c[3]if l==nil then
l=a.ttl end
local r,e='@'..c[1],a.at or d
local c,w={n=j,lane=a.lane,bin=t,kind=a.kind,body=r,at=a.at,fair=a.member,separate=a.separate,enc=not a.separate or a.enc,seq=m,refs=#q,groups=h.groups,grace=a.grace},not a.immediateFrames or u>a.immediateFrames
if w and a.mins and(a.at or a.immediateFrames)then
e=a.mins[u]if a.maxes[u]~=e then
c.schedule=string.sub(ARGV[#ARGV],3*g-2,3*(g+j-1))c.ttl=l
c.latest=a.maxes[u]end
c.at=e elseif w and a.times and(not a.routes or a.at or a.immediateFrames)then
local b,d,f={},{},true
for c=1,j do
b[c]=a.times[g+c-1]d[c]=c
if c>1 and b[c]<b[c-1]then
f=false end end
if not f then
table.sort(d,function(a,c)return b[a]<b[c]or(b[a]==b[c]and a<c)end)c.map=d end
e=b[d[1]]if e~=b[d[j]]then
c.times=b
c.ttl=l
c.latest=b[d[j]]end
c.at=e end
c.due=e
c.ex=l and e+l or false
if c.ex and c.ex<=d then
aL=true end
local l=e
if a.coalesce then
l=math.max(e,d)if c.latest and c.latest>l then
l=math.min(c.latest,l+a.coalesce)if c.ex then
l=math.min(l,c.ex-1)end end end
c.order=H(l)..':'..m
local e=h.fields
local d,m=#e,(U and'#'or'@')..string.gsub(m,'^0+','')c.ref=m
e[d+1]=X..m
e[d+2]=U and r..string.sub(U,32*g-31,32*(g+j-1))or r
d=d+2
if t then
local a=g+j-1
for a=g,a-3,4 do
e[d+1]=v[a]e[d+2]=m
e[d+3]=v[a+1]e[d+4]=m
e[d+5]=v[a+2]e[d+6]=m
e[d+7]=v[a+3]e[d+8]=m
d=d+8 end
for a=a-j%4+1,a do
e[d+1]=v[a]e[d+2]=m
d=d+2 end else
for a=1,j do
e[d+2*a-1]=v[g+a-1]e[d+2*a]=m..string.format('%02d',a-1)end end
c.ids=ba(g,g+j-1)if#q<=16 then
local b,d=h.ready,h.timers
if#q>=2 and h.initial and(p or a.coalesce)and not c.times then
c.clock=q[1]if c.ex then
h.timerExtra=h.timerExtra+#q-1 end end
local f=#b
for a,e in ipairs(q)do
b[f+2*a-1]=0
b[f+2*a]=c.fair and i.queued(c,e)or Y(c,e)if c.ex and(a==1 or not c.clock)then
local a=#d
d[a+1]=c.ex
d[a+2]=s(e,r)end end else
for a,a in ipairs(q)do
b('ZADD',n,0,Y(c,a))if c.ex then
b('ZADD',o,c.ex,s(a,r))end end end
if c.separate then
local a={}c.bytes=0
for b=g,g+j-1 do
c.bytes=c.bytes+R(V(b),c.enc)a[#a+1]=f(c,b-g+1)a[#a+1]=V(b)end
b('HSET',k,unpack(a))else
c.bytes=R(V(u),true)h.bodies[#h.bodies+1]=r
h.bodies[#h.bodies+1]=V(u)end
e[#e+1]='P:'..r
e[#e+1]=O(c,h.initial)return l,c.ex end
local function u(c,b,j)local e,k,h=1,0,{}c.unseen={}local function l()return b..string.format('%04d',e)end
for m,b in ipairs(a.fair)do
local f,g=b.dest,a.frames[m]if g then
a.kind,a.member,a.at=b[1],{k=b[2],c=b[3]},b[4]c.groups=b.groups
c.initial=t and b.initial
if not b[4]then
local a=b[3]if type(a)=='table'then
a=0
for c=1,g[2]do
a=a+b[3][c]end else
a=a*g[2]end
for c,c in ipairs(f)do
i.fair.note(c,b[2],a)end end
local a,b=q(f,l(),g,m,e,j,c)local a=(g[2]-1)*#f
k=k+a
if b then
c.timerExtra=c.timerExtra+a end
e=e+g[2]else
local g,k=aZ(string.sub(ARGV[3],16*e-15,16*e)),b[4]or d
local d,n=a.ttl and k+a.ttl or false,b[1]..'#'..b[3]..'#'..b[2]if#f>1 then
c.unseen[#h+1]=j[e]h[#h+1]={g,b[7],{kind=n,at=b[4],ex=d,refs=#f,body=g,pos=false,grace=a.grace,enc=b[6]},f,k,l()}else
local a,c,h,b,i=c.fields,c.ready,c.timers,i.compact(f[1],{g,b[7],n,b[4],[7]=b[6]},d,H(k)..':'..l())a[#a+1]=j[e]a[#a+1]=b
c[#c+1]=0
c[#c+1]=i
if d then
h[#h+1]=d
h[#h+1]=s(f[1],g)end end
c.bodies[#c.bodies+1]=g
c.bodies[#c.bodies+1]=V(m)e=e+1 end end
a.member=nil
return k,h end
local function e(f,m,r,w)local g,j,h,e=1,1,0,{fields={},ready={},timers={},bodies={},timerExtra=0}local s
if a.fair then
h,s=u(e,m,r)end
for i=1,a.fair and 0 or a.routes and#a.routes or 1 do
local c,d=#a.frames
if a.routes then
local b=a.routes[i]d=b.head
a.lane,a.kind,a.at,c,f=b[1],b[2],b[3],b[5],(d or b).dest
a.immediateFrames=b[4]>=j and b[4]or nil end
local b
if not d then
e.groups={}for a,a in ipairs(f)do
e.groups[a]='r'end
e.initial=t and not a.separate and l(e.groups)end
for c=j,c do
local d=a.frames[c]local i,j=q(f,m..string.format('%04d',g),d,c,g,r,e)if p and(not a.immediateFrames or c>a.immediateFrames)and(not b or i<b)then
b=i end
g=g+d[2]local a=(d[2]-1)*#f
h=h+a
if j then
e.timerExtra=e.timerExtra+a end end
if a.routes then
a.routes[i].due=b else
e.due=b end
j=c+1 end
if w then
if e.unseen and e.unseen[1]then
for a,a in ipairs(b('HMGET',c,unpack(e.unseen)))do
if a then
return end end end
local a=e.fields
if b('HSETEX',c,'FNX','FIELDS',#a/2,unpack(a))==0 then
return end else
v('HSET',c,e.fields)end
v('HSET',k,e.bodies)v('ZADD',n,e.ready)v('ZADD',o,e.timers)if a.fair then
for a,a in ipairs(s)do
i.share(unpack(a))end
i.fair.join()elseif p and a.routes then
local e,c=0,{}for a,a in ipairs(a.routes)do
if a[4]>e then
c[#c+1]=d
c[#c+1]='0'..a[1]end
c[#c+1]=math.max(d,a.due)c[#c+1]=(a[3]or a[4]>e)and'1'..a[1]or'0'..a[1]e=a[5]end
b('ZADD',p,'LT',unpack(c))elseif p then
if a.immediateFrames then
aJ(a.lane,false,d)end
aJ(a.lane,a.at or a.immediateFrames,e.due)end
return h,e.timerExtra end
return e end
local function L(b,a)if t then
return string.sub(b.ids,16*a-15,16*a)end
return's:'..string.sub(b.ids,36*a-35,36*a)end
local function aj(a)local b={}for c=1,a.n do
b[c]=f(a,c)end
return unpack(b)end
local function aa(a,b)return a..string.format('%02x',b-1)end
local function ae(a,c,b)a[#a+1]='P:'..c
a[#a+1]=X..b.ref
if t then
local c=a.vectors or{}c[#c+1]=b.ids
a.vectors=c else
local d=#a
for c=1,b.n do
a[d+c]=L(b,c)end end
if b.lease then
local b=b.lease.roots
for c=1,#b,34 do
a[#a+1]='r:'..string.sub(b,c,c+33)end
return end
for b,b in pairs(b.groups)do
if b~='r'then
a[#a+1]='r:'..(type(b)=='table'and b.root or string.sub(b,2))end end end
local function al(c,a)local d={}ae(d,c,a)ac(d)if a.grace>0 and b('ZREM',j,c)>0 then
z('history',1-a.n)end end
local A
local function D(d)A=A or{}local a=A[d]if not a then
local b=b('HGET',c,X..d)if not b then
error'Missing digest vector'end
a={key=string.sub(b,1,37),vector=b,slots={}}A[d]=a end
return a end
local function aJ(a)if string.byte(a)==35 then
return D(t and a or string.sub(a,1,-3)).key end
if string.byte(a)==64 then
return b('HGET',c,X..(t and a or string.sub(a,1,-3)))end end
local function am(a,b,c)if not t then
return tonumber(string.sub(b,-2))end
if not a.byId then
local b=a.event
if#a.slots<8 then
local a=string.find(b.ids,c,1,true)if a and a%16==1 then
return(a-1)/16 end end
local c={}for a=1,b.n do
c[string.sub(b.ids,16*a-15,16*a)]=a-1 end
a.byId=c end
return a.byId[c]end
local function an(b,d,c,f)local e=(c or t)and b or string.sub(b,1,-3)local a=D(e)if not a.event then
local b=f or u('P:'..a.key)if not b or b.body~=a.key or b.ref~=e or#a.vector~=37+32*b.n then
error'Invalid digest vector'end
a.event=b end
local b=c and c-1 or am(a,b,d)if not b or b<0 or b>=a.event.n or L(a.event,b+1)~=d then
error'Invalid digest position'end
local b=38+32*b
local a=string.sub(a.vector,b,b+31)return c and'~'..a or bd(a)end
local function aL(o,h)if not redis.acl_check_cmd('HGET',k,'x')then
return 0 end
local e,f,d,i,j=#h,{},1,0,0
for g,m in ipairs(a.routes or{{a.lane,a.kind}})do
local a=a.routes and d+a.sizes[g]-1 or e
if a<d or a>e then
return 0 end
local n,l={},{}for f=d,a do
local e=o[f]if not e or string.byte(e)~=64 then
return 0 end
local g=t and e or string.sub(e,1,-3)local a=n[g]if not a then
i=i+1
if i>64 then
return 0 end
local d=b('HGET',c,X..g)local c=d and u('P:'..d)if not c or not c.bin or c.ref~=g or c.lane~=m[1]or c.kind~=m[2]or c.fair then
return 0 end
local b=b('HGET',k,d)if not b then
return 0 end
j=j+R(b,true)if j>16777216 then
return 0 end
a={event=c,times=bb(c),slots={}}n[g]=a
l[#l+1]={b,a.slots}end
local b,c,e=am(a,e,h[f]),a.event,a.slots
if not b or b>=c.n or(not t and L(c,b+1)~=h[f])then
return 0 end
e[#e+1]={f-d,b,a.times and a.times[b+1]or c.at}end
f[g]=l
d=a+1 end
if d~=e+1 then
return 0 end
return a.routes and f or f[1]end
local function aq(a)if string.sub(a,1,1)=='@'then
local b=u('P:'..a)if b then
al(a,b)end else
bi(a,b('HGET',c,w(a)))end end
local function aM(a)if#a==1 then
return aq(a[1])end
if b('HLEN',k)==0 and b('ZCARD',j)==#a and redis.acl_check_cmd('DEL',c,j)then
b('DEL',c,j)return end
local g=redis.acl_check_cmd('HMGET',c,'x')for h=1,#a,32 do
local e,f,d={},{},{}for b=h,math.min(h+31,#a)do
local a=a[b]if string.byte(a)==64 then
e[#e+1]=a
f[#f+1]='P:'..a elseif g then
d[#d+1]=a else
aq(a)end end
if#d>0 then
local a={}for b=1,#d do
a[b]=w(d[b])end
local e,d,a=d,a,{}for c,b in ipairs(b('HMGET',c,unpack(d)))do
a[#a+1]=d[c]if b then
for c=string.byte(b)==126 and 34 or 44,#b,36 do
a[#a+1]='t:'..string.sub(b,c,c+35)end end end
v('HDEL',c,a)b('ZREM',j,unpack(e))end
local d,a,g,c=g and#e>1 and b('HMGET',c,unpack(f)),{},{},0
for b,e in ipairs(e)do
local b=u(f[b],d and d[b])if b and b.grace>0 then
ae(g,e,b)a[#a+1]=e
c=c+1-b.n end end
if#a>0 then
ac(g)b('ZREM',j,unpack(a))z('history',c)end end end
local function ax(a,b,c)local d=a.groups[b]if a.sparse then
return d and d.key==c end
return d=='r'and(Y(a,b)==c or(a.fair and i.queued(a,b)==c))end
local w
local function az(c,i,m,e,h,d)local j
local i={bin=c.bin,kind=c.kind,fair=c.fair,at=c.at,ex=c.ex,root=i,due=m,separate=c.separate,enc=c.enc,first=e,count=h,map=c.map,times=c.times,ttl=c.ttl}if g=='e:claim'and h and h<c.n and not c.separate and c.bytes then
local d=E(c.lane,c.at)..'r'..(a.shardIndex or 0)..c.body..c.seq
i.frame=d
if(a.cache or c.reader)and redis.acl_check_cmd('HEXISTS',k,c.body)then
if b('HEXISTS',k,c.body)==0 then
return end
if a.cache then
for a,a in ipairs(a.cache)do
if a==d then
return{l(i)}end end end
if a.flight and(a.flight==c.reader or(a.window and a.window==c.window))then
return{l(i),false,false,false,false,c.body,d}end end
if a.flight and not c.patch and c.bytes<=65536 then
c.reader=a.flight
c.window=a.window
j=c.body end end
if c.separate then
if w==nil then
w=redis.acl_check_cmd('HMGET',k,'x')end
if not w then
d={}for a=e or 1,(e or 1)+(h or c.n)-1 do
d[#d+1]=b('HGET',k,f(c,c.map and c.map[a]or a))end elseif e then
local a={}for b=e,e+h-1 do
a[#a+1]=f(c,c.map and c.map[b]or b)end
d=b('HMGET',k,unpack(a))else
d=b('HMGET',k,aj(c))end
for a=1,#d do
if not d[a]then
return end end elseif not d then
d=b('HGET',k,c.body)if not d then
return end end
if j then
return{l(i),d,false,c.ids,c.schedule or false,j}end
return{l(i),d,false,c.ids,c.schedule}end
local function av(b,c,d,a,e,f)local b=az(b,c,d,e,f)if not b then
return false end
a[#a+1]=b
return true end
local function D(a,b)if a.schedule then
return 1+bit.band(string.byte(a.schedule,3*b),63)end
return a.map and a.map[b]or b end
local function M(a,b)if a.schedule then
local b,c,d=string.byte(a.schedule,3*b-2,3*b)return a.at+1024*b+4*c+bit.rshift(d,6)end
return a.times and a.times[D(a,b)]or a.due end
local function ar(c,b,a)if a==b or(c.latest and c.latest<=d)or M(c,a)<=d then
return a end
while a>b+1 do
local e=math.floor((b+a)/2)if M(c,e)<=d then
b=e else
a=e end end
return b end
local function A(a,b)return a.ttl and M(a,b)+a.ttl or a.ex end
local function w(a,b)local a=b<=32 and(a.lo or 0)or a.hi
return a and bit.band(a,bit.lshift(1,(b-1)%32))~=0 end
local function K(a,b)local c=b<=32 and'lo'or'hi'a[c]=bit.bor(a[c]or 0,bit.lshift(1,(b-1)%32))end
local function V(a,b)return bit.band(bit.lshift(-1,a-1),bit.rshift(-1,32-b))end
local function Z(a,b,c)return(a.lo and b<=32 and bit.band(a.lo,V(b,math.min(c,32)))~=0)or(a.hi and c>32 and bit.band(a.hi,V(math.max(b-32,1),c-32))~=0)end
local function ab(a,b)return a.special and a.special[tostring(b)]end
local function U(a,b,c)a.special=a.special or{}a.special[tostring(b)]=c end
local function S(a)if a.sparse then
return end
a.sparse=true
a.left=a.n
for d,c in pairs(a.groups)do
local b={last=a.n,parts={},nt=0}if c=='r'then
b.last=0
b.key=a.fair and i.currentEntry(a,d)or Y(a,d)b.nt=a.ex and a.n or 0 elseif type(c)=='string'then
b.lo=-1
b.hi=-1
b.parts[1]={first=1,n=a.n,root=string.sub(c,2)}else
c.first=1
c.n=a.n
b.parts[1]=c
b.nt=a.n end
a.groups[d]=b end end
local function aA(f,b,e)local c=b.parts
local d=#c
local a=c[d]if a and not a.due and not b.special and f.grace==0 then
b.closed=(b.closed or'')..a.root..string.char(47+a.first,46+a.first+a.n)c[d]=e else
c[d+1]=e end end
local function aN(d,a,e,f,g,b)local c=a.closed
local a=string.find(c,e,1,true)if not a or a%36~=1 then
return 0 end
local e,h=string.byte(c,a+34,a+35)local a=0
for c=1,f do
local b=e+(b and b[c]or g+c-1)if b<=h and not w(d,b-47)then
a=a+1 end end
return a end
local function ag(a,c)local f,e=a.clock,a.clockDue or a.ex
a.clock=nil
a.clockDue=nil
if not e then
return end
local d=c and c.timers or{}for b in pairs(a.groups)do
if b~=f then
local c=#d
d[c+1]=e
d[c+2]=s(b,a.body)end end
if c then
c.t=c.t+1-a.refs else
b('ZADD',o,unpack(d))z('timers',1-a.refs)end end
local function G(c,g,a,f,d)if c.clock then
ag(c,d)end
if f~=a.last then
local e=a.last<c.n and(c.fair and i.frameEntry(c,g,a.last,a.key)or E(g,c.at)..H(M(c,a.last+1))..':'..c.seq..':'..c.body)or nil
if e~=a.key then
if a.key then
if d then
d.ready[#d.ready+1]=a.key else
b('ZREM',n,a.key)end end
a.key=e
if e then
if d then
local a=d.next or{}a[#a+1]=0
a[#a+1]=e
d.next=a else
b('ZADD',n,0,e)end end end
local a=f-a.last+(f<c.n and 1 or 0)-(e and 1 or 0)if d then
d.r=d.r+a else
z('ready',a)end end
local e,f=0,nil
if c.ex and a.last<c.n then
e=c.n-a.last
f=A(c,a.last+1)end
if c.singles then
e=e+#c.singles/48
local a=tonumber(string.sub(c.singles,36,48))if not f or a<f then
f=a end end
for b,b in ipairs(a.parts)do
if b.due then
local d=b.first+b.n-1
local c=not a.special and not Z(a,b.first,d)if c then
e=e+b.n else
for b=b.first,d do
if not w(a,b)and not ab(a,b)then
c=true
e=e+1 end end end
if c then
f=math.min(f or b.due,b.due)else
b.due=nil
b.worker=nil end end end
local h=e-a.nt+(a.nt>0 and 1 or 0)-(e>0 and 1 or 0)if d then
d.t=d.t+h
if f then
local a=d.timers
a[#a+1]=f
a[#a+1]=s(g,c.body)elseif a.nt>0 then
d.remove[#d.remove+1]=s(g,c.body)end else
if f then
b('ZADD',o,f,s(g,c.body))elseif a.nt>0 then
b('ZREM',o,s(g,c.body))end
z('timers',h)end
a.nt=e end
local function T(a,e,l,i)if w(a,e)then
return end
for a,a in pairs(a.groups)do
if not w(a,e)then
return end end
K(a,e)a.left=a.left-1
local g=D(a,e)local h,f=L(a,g),l or((a.grace>0 or a.separate)and f(a,g))if a.expired then
if a.grace==0 and not a.timeout then
b('HDEL',c,'e:'..f,h)return end
b('HDEL',c,'e:'..f)end
local g=a.grace>0 and an(a.ref,h,g,a)if i then
b('HSET',c,h,g..i,'t:'..i,'+'..s(next(a.groups),f))b('ZADD',j,d+a.grace,f)if a.separate then
b('HDEL',k,f)end
return end
for h,d in pairs(a.groups)do
local a=ab(d,e)if g and not a then
for b,b in ipairs(d.parts)do
if b.first<=e and e<b.first+b.n then
a=aa(b.root,e-b.first+1)break end end end
if a and a~='-'then
if g then
g=g..a
b('HSET',c,'t:'..a,'+'..s(h,f))else
b('HDEL',c,'t:'..a)end end end
if g then
b('HSET',c,h,g)b('ZADD',j,d+a.grace,f)else
b('HDEL',c,h)end
a.released=true
if a.separate then
b('HDEL',k,f)end end
local function as(a,e,d)local c,b=a.closed,d and{}for a=1,#c,36 do
local f,g=string.byte(c,a+34,a+35)if d and Z(d,f-47,g-47)then
b[#b+1]=string.sub(c,a,a+35)else
e[#e+1]='r:'..string.sub(c,a,a+33)end end
if b then
a.closed=#b>0 and table.concat(b)or nil end end
local function at(a)local e,d={lo=bit.bnot(a.lo or 0),hi=bit.bnot(a.hi or 0)},{}for a,a in pairs(a.groups)do
if a.closed then
as(a,d,e)end
local c,a=a.parts,0
for f,b in ipairs(c)do
if Z(e,b.first,b.first+b.n-1)then
a=a+1
if a~=f then
c[a]=b end else
d[#d+1]='r:'..b.root end end
for a=#c,a+1,-1 do
c[a]=nil end end
v('HDEL',c,d)end
local function N(a)local d='P:'..a.body
if a.left>0 then
if a.released then
a.released=nil
at(a)end
if not B then
af(d,a)return end
if not B[d]then
if _==16 then
a_()B={}end
_=_+1 end
B[d]=a
return end
if B and B[d]then
B[d]=nil
_=_-1 end
local d={d,X..a.ref}for a,a in pairs(a.groups)do
if a.closed then
as(a,d)end
for a,a in ipairs(a.parts)do
d[#d+1]='r:'..a.root end end
v('HDEL',c,d)if not a.separate then
b('HDEL',k,a.body)end
x=true end
local function aO(d,e,a,g)local f=a.frame or u('P:'..a.parent)local h=f.groups[e.gid]if not a.frame then
a.refs=a.refs-1
if a.refs==0 then
b('HDEL',c,'d:'..d,'e:'..e.id)else
b('HDEL',c,'d:'..d)af('e:'..e.id,a)end
b('ZREM',o,d)U(h,a.slot,g or'-')end
K(h,a.slot)T(f,a.slot,e.id)if g and not w(f,a.slot)then
b('HSET',c,'t:'..g,'+'..d)end
N(f)end
local function X(a,b,c,d,e)return{parent=a.body,slot=b,lane=not a.fair and a.lane or nil,kind=i.memberKind(a,c),at=a.at and M(a,b),ex=A(a,b),grace=a.grace,body=a.separate and d or a.body,pos=not a.separate and(c-1),enc=a.enc,refs=e,bytes=not a.separate and a.bytes or nil}end
local function _(b,d,j,c,e,k,g,h)local i=D(b,c)local a=f(b,i)local f,b=s(d,a),u('e:'..a)or X(b,c,i,a,0)b.refs=b.refs+1
af('e:'..a,b)U(j,c,'!')local a={gid=d,id=a,attempt=0}if e then
a.attempt=1
a.worker=e.worker
a2(f,a,b,k,g,h)else
a1(f,a,b,g,h)end end
local function au(a,g)a.expired=true
local d,e,h={},{},a.timeout and H(a.timeout.due)or(not a.ttl and H(a.ex))for b=1,a.n do
if not w(a,b)then
local c=f(a,D(a,b))d[#d+1]='e:'..c
d[#d+1]=a.body..string.char(b)local a='|'..(h or H(A(a,b)))..':'..c
for b,b in ipairs(g)do
e[#e+1]=0
e[#e+1]=b..a end end end
d[#d+1]='P:'..a.body
d[#d+1]=O(a)b('HSET',c,unpack(d))v('ZADD',y,e)end
local function y(a,b,c)local b=F('g:'..b)return b.maxRetries>0 and(not a.ex or math.max(d,c+math.min(b.retryMaxMs,b.retryDelayMs))<A(a,a.n))end
local function aD(a)local e=a.clockDue
if e>d or a.sparse or not a.bin or a.separate then
return end
local d,f={},{}for b,c in pairs(a.groups)do
if y(a,b,e)then
return end
d[#d+1]=b
f[#f+1]='r:'..c.root end
local g=s(a.clock,a.body)a.timeout={due=e,worker=a.groups[a.clock].worker}a.clock=nil
a.clockDue=nil
a.sparse=true
a.left=a.n
for b,b in ipairs(d)do
a.groups[b]={last=a.n,nt=0,parts={}}end
au(a,d)b('HDEL',c,unpack(f))b('ZREM',o,g)z('timers',1-a.n*#d)return a.n*#d end
local function aE(a,f,b)if not a.bin or a.separate or a.clock or b.last<a.n or b.special then
return end
for c,b in pairs(a.groups)do
if c~=f and Z({lo=bit.bnot(b.lo or 0),hi=bit.bnot(b.hi or 0)},1,a.n)then
return end end
local e
local g={}for a,a in ipairs(b.parts)do
if a.due then
if e and(a.due~=e.due or a.worker~=e.worker)then
return end
e={due=a.due,worker=a.worker}end
g[#g+1]='r:'..a.root end
if not e or e.due>d or y(a,f,e.due)then
return end
if b.closed then
as(b,g)b.closed=nil end
a.timeout=e
b.parts={}G(a,f,b,b.last)au(a,{f})v('HDEL',c,g)return a.left end
local function aP(a)if a.sparse or not a.ex or a.ex>d or((a.schedule or a.times)and A(a,a.n)>d)or a.refs>64 then
return end
local d,e,c,f={},{},{},a.clock
for b,g in pairs(a.groups)do
if g~='r'then
return end
if F('g:'..b).required then
if a.separate or(#c+1)*a.n>64*16 then
return end
c[#c+1]=b end
d[#d+1]=Y(a,b)if a.fair and a.at then
d[#d+1]=i.queued(a,b)end
if not f or f==b then
e[#e+1]=s(b,a.body)end end
if#c==0 then
if a.grace~=0 then
return end
al(a.body,a)if a.separate then
b('HDEL',k,aj(a))else
b('HDEL',k,a.body)end
x=true else
a.clock=nil
S(a)for b,b in pairs(a.groups)do
b.key=nil
b.last=a.n
b.nt=0
b.lo=-1
b.hi=-1 end
for b,b in ipairs(c)do
local a=a.groups[b]a.lo=nil
a.hi=nil end
au(a,c)end
b('ZREM',n,unpack(d))b('ZREM',o,unpack(e))local b=a.refs
z('ready',(1-a.n)*b)z('timers',#e-a.n*b)return#c*a.n end
local i,y={},0
local function as(a,d,e)local c,b='P:'..string.sub(a,1,-2),string.byte(a,-1)local a=i[c]or u(c)if not a or not a.expired or b<1 or b>a.n then
return end
if g=='e:dead'and not i[c]and y<16 then
i[c]=a
y=y+1 end
local c=a.groups[d]if not c or w(c,b)then
return end
local d=D(a,b)if f(a,d)~=e then
return end
return a,c,b,d end
local au,i,y
local function aU(a,e,c,f,d)local a,g,b,h=as(a,e,c)if not a then
return false end
f[#f+1]=e..'|'..H(a.timeout and a.timeout.due or A(a,b))..':'..c
K(g,b)if a.grace>0 then
T(a,b,c)else
if au~=a then
au,i,y=a,-1,-1
for a,a in pairs(a.groups)do
if a~=g then
i=bit.band(i,a.lo or 0)y=bit.band(y,a.hi or 0)if i==0 and y==0 then
break end end end end
if bit.band(b<=32 and i or y,bit.lshift(1,(b-1)%32))~=0 then
K(a,b)a.left=a.left-1
d[#d+1]='e:'..c
d[#d+1]=L(a,h)end end
N(a)return true end
local function aV(a,f,e)local a,h,h,o=as(a,f,e)if not a then
return end
local i,j=a.timeout,A(a,h)local k=i and i.due or j
local m='|'..H(k)..':'..e
local n={gid=f,state='x',id=e,failed=k,bytes=a.bytes,key=f..m}if g=='e:redrive'then
if not i or(j and j<=d)then
return end
local d,g={},1
for b,c in pairs(a.groups)do
if b~=f and not w(c,h)then
g=g+1
d[#d+1]='d:'..s(b,e)d[#d+1]=l{gid=b,id=e,state='x',key=b..m,bytes=a.bytes,attempt=1,reason='ack_timeout',failed=k,worker=i.worker}end end
local a=X(a,h,o,e,g)d[#d+1]='e:'..e
d[#d+1]=l(a)b('HSET',c,unpack(d))return n,a end
return n,{body=a.body,frame=a,parent=a.body,slot=h,enc=a.enc,ex=j}end
local function as(a,e,f)local c=f and a.clockDue and aD(a)if c then
return true,c end
c=g~='e:discard'and g~='e:redrive'and aP(a)if c then
return true,c end
S(a)local b=a.groups[e]c=f and aE(a,e,b)if c then
return true,c end
local f,c=F('g:'..e),b.last
while b.last<a.n and a.ex and A(a,b.last+1)<=d do
b.last=b.last+1
local c=b.last
if f.required then
_(a,e,b,c,nil,f,'expired',A(a,c))else
K(b,c)U(b,c,'-')T(a,c)end end
for c,c in ipairs(b.parts)do
if c.due and c.due<=d then
for d=c.first,c.first+c.n-1 do
if not w(b,d)and not ab(b,d)then
_(a,e,b,d,c,f,'ack_timeout',c.due)end end end end
G(a,e,b,c)N(a)end
local function aP(e,h,l,k,m,j)S(e)local f=e.groups[h]if e.ex and f.last<e.n and A(e,f.last+1)<=d then
as(e,h)end
local i=f.last
f.last=ar(e,i,math.min(i+j,e.n))local j=f.last-i
if j==0 then
return 0 end
local d={first=i+1,n=j,due=d+l.ackTimeoutMs,root=k,worker=a.worker}if not av(e,k,d.due,m,d.first,j)then
return false end
if g=='e:claim'and a.limit==1 and j==1 and not e.patch and e.grace>0 and not f.special and#f.parts==0 and not f.closed and next(e.groups)==h and not next(e.groups,h)and d.due>=1e12 and d.due<1e13 and(not e.singles or d.due>=tonumber(string.sub(e.singles,-13)))then
e.singles=(e.singles or'')..string.char(47+d.first)..k..d.due
e.owner=a.worker else
if e.singles then
aC(e)end
aA(e,f,d)end
G(e,h,f,i)b('HSET',c,'r:'..k,e.body,'P:'..e.body,O(e))return j end
local function aC(a,c,b)local e,h=b.first,b.first+b.n-1
if not b.due or b.due<=d or Z(c,e,h)then
return false end
local g,h=e<=32 and V(e,math.min(h,32))or 0,h>32 and V(math.max(1,e-32),h-32)or 0
if a.grace>0 then
local k=next(a.groups)if not t or not a.bin or a.separate or a.patch or a.expired or c.special or next(a.groups,k)or not a.ref or string.byte(a.ref)~=35 then
return false end
local i,j,l={},{},d+a.grace
for c=1,b.n do
local d=D(a,e+c-1)local e,f,b=L(a,d),f(a,d),aa(b.root,c)i[4*c-3]=e
i[4*c-2]=an(a.ref,e,d,a)..b
i[4*c-1]='t:'..b
i[4*c]='+'..s(k,f)j[2*c-1]=l
j[2*c]=f end
return{f=a,v=c,a=b,lo=g,hi=h,release=true,fields=i,history=j}end
if a.patch then
return not c.special and{f=a,v=c,a=b,lo=g,hi=h}end
local d,e=g,h
for a,a in pairs(a.groups)do
if a.special then
return false end
if c~=a then
d=bit.band(d,a.lo or 0)e=bit.band(e,a.hi or 0)end end
local f=d~=0 or e~=0
if f and(d~=g or e~=h)then
return false end
return{f=a,v=c,a=b,lo=g,hi=h,release=f}end
local function aD(b)local a=b.v
a.lo=bit.bor(a.lo or 0,b.lo)a.hi=bit.bor(a.hi or 0,b.hi)end
local function aE(i,d,e)local a,h,g,l,m=d.f,d.v,d.a,d.lo,d.hi
if d.release then
if d.history then
b('HSET',c,unpack(d.fields))b('ZADD',j,unpack(d.history))else
local h,e,d=g.first,{},a.separate and{}for b=1,g.n do
local c=D(a,h+b-1)e[b]=L(a,c)if d then
d[b]=f(a,c)end end
b('HDEL',c,unpack(e))if d then
b('HDEL',k,unpack(d))end end
a.lo=bit.bor(a.lo or 0,l)a.hi=bit.bor(a.hi or 0,m)a.left=a.left-g.n
if a.left>0 then
at(a)end end
if not d.more then
aD(d)end
g.due=nil
g.worker=nil
if e and e.defer and h.key and not d.release then
e.defer[a]=d
return end
G(a,i,h,h.last,e)if d.more then
return end
if e and a.left>0 then
local b=e.fields
b[#b+1]='P:'..a.body
b[#b+1]=O(a)else
N(a)end end
local function au(e,i,k,m,o,q,p)S(e)local h=e.groups[i]if not h then
return 0 end
if e.singles then
local a=string.find(e.singles,k,1,true)if not a or a%48~=2 or o~=0 or m~=1 then
return 0 end
local d=string.byte(e.singles,a-1)-47
if#e.singles==48 then
e.singles=nil
e.owner=nil else
e.singles=string.sub(e.singles,1,a-2)..string.sub(e.singles,a+47)end
K(h,d)T(e,d,nil,k..'00')b('HDEL',c,'r:'..k)G(e,i,h,h.last)N(e)return 1 end
for l,l in ipairs(h.parts)do
if l.root==k then
if l.due and l.due<=d then
if e.patch then
return au(u('P:'..e.body),i,k,m,o,q,p)end
as(e,i)end
if g=='e:ack'and not p and o==0 and m==l.n and m>=2 then
local a=aC(e,h,l)if a then
aE(i,a)return m end end
local n,s,r=0,false,g=='e:fail'and F('g:'..i)for g=1,m do
local m=p and p[g]or o+g-1
local g=l.first+m
if m<l.n and not ab(h,g)then
if w(h,g)then
if not q and not r then
if not w(e,g)then
n=n+1 elseif e.grace>0 and b('HEXISTS',c,'t:'..aa(k,m+1))==1 then
local a=b('ZSCORE',j,f(e,D(e,g)))if a and tonumber(a)>d then
n=n+1 end end end else
if r then
local a=a.reasons and a.reasons[aa(k,m+1)]or a.reason
_(e,i,h,g,l,r,a,d)else
K(h,g)if not e.patch then
T(e,g)end end
n=n+1
s=true end end end
if s then
G(e,i,h,h.last)N(e)end
return n end end
if h.closed and not q and g=='e:ack'then
return aN(e,h,k,m,o,p)end
return 0 end
local function aN(a,d,e,g)S(a)local c=a.groups[d]local b=c.last
if e then
for c=b+1,a.n do
local d=D(a,c)local f=f(a,d)if not e(f,X(a,c,d,f,0))then
return c-1-b end end
return a.n-b end
for b=b+1,b+g do
K(c,b)U(c,b,'-')T(a,b)end
c.last=b+g
G(a,d,c,b)N(a)end
local function aW(a,c)local b=a.frame
local a=X(b,a.slot,D(b,a.slot),c,0)return a,b.timeout end
local function aX(a,c)S(a)if a.separate or a.schedule or a.map or a.times or a.ttl then
return end
local b,c=a.bin and 16 or 36,a.groups[c].last
return c,string.sub(a.ids,b*c+1,b*a.n),b end
local function aZ(a,b)local b=a.sparse and a.groups[b].last or 0
if not(a.times or a.schedule)then
return(not a.ex or a.ex>d)and a.n-b or 0 end
if not a.ex or a.ex>d then
return ar(a,b,a.n)-b end
local c=0
for b=b+1,a.n do
if M(a,b)>d then
break end
if not a.ex or A(a,b)>d then
c=c+1 end end
return c end
local function a_(a,c,g,h,i)if not a.separate then
local a=b('HGET',k,a.body)if not a then
return end
return g,R(a,true)end
local c=a.sparse and a.groups[c].last or 0
if a.ex then
while c<a.n and A(a,c+1)<=d do
c=c+1 end end
local e,j=0,not a.enc and redis.acl_check_cmd('HSTRLEN',k,'x')for g=c+1,math.min(c+g,a.n)do
if M(a,g)>d then
break end
local f=f(a,D(a,g))local d
if j then
d=b('HSTRLEN',k,f)else
local b=b('HGET',k,f)if not b then
return end
d=R(b,a.enc)end
if e+d>h and(not i or g>c+1)then
return g-c-1,e end
e=e+d end
return g,e end
local function a0(b,c,g,e,h,f)local d=d+g.ackTimeoutMs
if not av(b,e,d,h,b.times and 1 or nil,b.times and b.n or nil)then
return false end
if b.clock then
ag(b,f)end
b.groups[c]={root=e,due=d,worker=a.worker}aw(c,Y(b,c),b.body,b.n,b.ex,e,d,O(b),f)return true end
local function av(a)a.untilMs=d+a.grace
a.kind=nil
a.fair=nil
a.ex=nil
a.at=nil
a.order=nil
a.seq=nil
a.due=nil
a.schedule=nil
a.times=nil
a.map=nil
a.latest=nil
a.ttl=nil end
local U,y
local function i(b)local c,a,d={},{},{}for e,b in ipairs(b)do
if not a[b]then
c[#c+1]=b end
d[e]=a[b]a[b]=e end
return c,a,d end
local function aw(h,w,e,n,A)if not e then
e,n=aG()if not e then
return end end
local D,t
if a.names then
n,D,t=i(n)if#n>96 then
return end end
local F,B,i,E,l,p,m,e,q,r,C={},1,0,0,0,nil,{},{},{},{},{}for b,g in ipairs(n)do
if not A or b>=B+32 then
B=b
A=ai(n,false,B,F)if not A then
return end end
local c=D and D[g]or b
if w then
h=w[c]end
local k,j=w and a.lanes[c]or a.lane,t and t[c]local b=u('P:'..g,A[b-B+1],false,not j and h,k,nil,a.ids[c])if not b or not h or b.clock or b.lane~=k then
return end
if b.settled then
m[#m+1]=s(h,g)l=l+1-b.n
i=i+b.n
e[#e+1]='P:'..g
e[#e+1]=b.settled else
local j
repeat
local e,f=b.groups[h],a.ids[c]if type(e)~='table'then
return end
local f,n,o=tonumber(string.sub(f,36)),string.sub(f,1,34),t and t[c]if b.sparse then
local a
for c,c in ipairs(e.parts)do
if c.root==n and c.n==f and c.due and c.due>d then
a=aC(b,e,c)break end end
if not a then
return end
if j and(j.first~=a.a.first or j.n~=f)then
return end
if o then
if a.release then
return end
j=a.a
aD(a)a.more=true end
p=p or{}a.gid=h
p[#p+1]=a else
if b.n~=f or e.root~=n or e.due<=d then
return end
m[#m+1]=s(h,g)l=l+1-f
b.groups[h]='+'..e.root
b.refs=b.refs-1 end
i=i+f
c=o
if c then
h=w[c]if not h or a.lanes[c]~=k then
return end end until not c
if not b.sparse then
if b.refs==0 then
if b.separate then
for a=1,b.n do
q[#q+1]=f(b,a)end else
q[#q+1]=g end
if b.grace==0 then
C[g]=b else
av(b)r[#r+1]=b.untilMs
r[#r+1]=g
E=E+b.n-1 end end
if not C[g]then
e[#e+1]='P:'..g
e[#e+1]=O(b)end end end end
if p then
local c={timers={},remove=m,t=0,fields=e}if g=='e:pages'and i==a.expected and not b('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,1)[1]and not b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,1)[1]then
y={}c.defer=y end
for a,a in ipairs(p)do
aE(a.gid,a,c)if g=='e:pages'and a.v.key then
U=U or{}U[a.v.key]=a.f end end
l=l+c.t
if#c.timers>0 then
b('ZADD',o,unpack(c.timers))end end
if#m>0 then
b('ZREM',o,unpack(m))end
z('timers',l)if#e>0 then
b('HSET',c,unpack(e))end
if#r>0 then
b('ZADD',j,unpack(r))z('history',E)end
if#q>0 then
v('HDEL',k,q)x=true
if next(C)then
if b('HLEN',k)==0 and b('ZCARD',j)==0 then
b('DEL',c)return i end
local a={}for b,c in pairs(C)do
ae(a,b,c)end
ac(a)end end
return i end
local function aC(d)local c={}for b,e in ipairs(a.lanes)do
c[b]='n:'..e..':'..(d or a.names[b])end
local a=b('HMGET',m,unpack(c))return aw(nil,a)or-4 end
local function a1(f,c,h,i,e,l,n,m)if c.sparse then
return au(c,h,i,e,l,n,m)end
local p=c.groups[h]if m or e~=c.n or l~=0 or(g~='e:ack'and not a.whole)or p.due<=d then
return au(c,h,i,e,l,n,m)end
if c.clock then
ag(c)end
b('ZREM',o,s(h,f))z('timers',1-c.n)c.groups[h]='+'..i
c.refs=c.refs-1
if c.refs==0 then
if c.separate then
b('HDEL',k,aj(c))else
b('HDEL',k,f)end
x=true
if c.grace==0 then
al(f,c)return e end
av(c)b('ZADD',j,c.untilMs,f)z('history',e-1)end
af('P:'..f,c)return e end
local aj,f,X,Y,al,w=0,string.sub,string.byte,string.find,string.match,g=='e:pages'local _=(w or a.coalesced or a.pages or(a.maxPages and a.maxPages>1)or(a.groups and#a.groups>=4))and redis.acl_check_cmd('HMGET',m,'x')local i,K=_ and{},_ and g=='e:dispatch'and{}local function af(g,h)local e,c={},{}for b,b in ipairs(g)do
local b=h and b[1]or f(b,2)if i[b]==nil then
i[b]=false
e[#e+1]=b
local d='n:'..b..':'for a,a in ipairs(a.groups)do
c[#c+1]=d..a end
if K then
c[#c+1]='a:'..b end end end
local d,c=#c>0 and b('HMGET',m,unpack(c)),0
for b,e in ipairs(e)do
local b,f={},true
for a=1,#a.groups do
b[a]=d[c+a]if not b[a]then
f=false end end
c=c+#a.groups
if K then
c=c+1
K[e]=d[c]end
if f then
i[e]=b end end
if h or a.limit==1 then
return end
local c,e={},{}for a,a in ipairs(g)do
local a=i[f(a,2)]if a and not e[a]then
e[a]=#c
for a,a in ipairs(a)do
c[#c+1]='g:'..a end elseif a and K then
a.twin=true end end
if#c<=#a.groups then
return end
d=b('HMGET',m,unpack(c))for a,b in pairs(e)do
a.raw={unpack(d,b+1,b+#a)}end end
local function au()if _ then
if i[a.lane]==nil then
af({{a.lane}},true)end
return i[a.lane]end
local d,c='n:'..a.lane..':',{}for a,e in ipairs(a.groups)do
c[a]=b('HGET',m,d..e)if not c[a]then
return end end
return c end
local aE=a.seed and f(a.seed,1,2)local function aD()local b=aY
if not b.tail then
local a=redis.sha1hex(a.seed..':roots')b.base=tonumber(f(a,1,6),16)b.tail='-'..f(a,9,12)..'-8'..f(a,14,16)..'-a'..f(a,18,20)..'-'..f(a,21,30)b.n=0 end
local a=b.n+1
b.n=a
return aE..string.format('%06x',(b.base+a*10368889)%16777216)..b.tail end
local function aE(a)a.order=a.order or table.concat(a,',')return a.order end
local function aY(b,c)if b.lease~=nil then
return b.lease end
b.lease=false
if a.coalesced or#b<2 then
return end
local e=c[1].ackTimeoutMs
for a=2,#b do
if c[a].ackTimeoutMs~=e then
return end end
b.deadline=d+e
local a=a.worker and',"worker":'..l(a.worker)or''b.lease=',\n"lease":{"order":"'..aE(b)..'","due":'..b.deadline..a..',"roots":"'return b.lease end
local function aG(b,c,m,e,n,j,l)local i,o,g=e.fields,e.ready,e.timers
local p,t,u,h,q=#i,#o,not b.sparse and#c>1 and f(n,#c[1]+1),c.deadline or d+m[1].ackTimeoutMs,e.roots
local r
for f=1,#c do
local c,k=c[f],aD()if w then
r=k else
q[f]=k end
i[p+2*f-1]='r:'..k
i[p+2*f]=b.body
local i=h
if b.groups then
i=d+m[f].ackTimeoutMs
if i<h then
h=i end
local d=a.workers and a.workers[a.offset+f]or a.worker
local a={root=k,due=i,worker=d,joint=not w and not a.coalesced and f or nil}if b.sparse then
local d=b.groups[c]a.first=j+1
a.n=l-j
aA(b,d,a)d.last=l
G(b,c,d,j,e)else
b.groups[c]=a end end
if not b.sparse then
o[t+f]=f==1 and n or c..u
if not b.clock then
local a=#g
g[a+1]=i
g[a+2]=s(c,b.body)end end end
if not b.sparse then
if b.clock then
local a=#g
g[a+1]=h
g[a+2]=s(b.clock,b.body)end
local a=l-j
e.r=e.r+(1-a)*#c
if not b.ex then
e.t=e.t+a*#c-(b.clock and 1 or#c)end end
return r or table.concat(q,'',1,#c),h end
local function aA(c,h,p,f,i,n,g,j,o)if not c or c.separate or c.lane~=a.lane or(not w and c.refs~=#h)or(not not c.at)~=a.scheduled then
return end
if not ax(c,h[1],o)then
return end
if i>1 and c.bytes and c.bytes>n then
return false end
local e=0
for b,a in ipairs(h)do
local a=c.groups[a]if c.sparse then
if not a or(b>1 and a.last~=e)or not a.key then
return end
e=a.last elseif a~='r'then
return end end
if j and i>1 and f<c.n-e and not c.sparse then
return false end
local f=math.min(e+f,c.n)if c.sparse or f<c.n or(c.latest and c.latest>d)then
f=ar(c,e,f)if f==e or(c.ex and A(c,e+1)<=d)then
return end
S(c)elseif c.ex and c.ex<=d then
return end
local j,m
if a.cache and c.bin and f-e<c.n then
j=E(c.lane,c.at)..(a.shardIndex or 0)..c.body..c.seq
for a,a in ipairs(a.cache)do
if a==j then
m=c.bytes and redis.acl_check_cmd('HEXISTS',k,c.body)and b('HEXISTS',k,c.body)==1
break end end end
local b=m or b('HGET',k,c.body)if not b then
return end
local d=c.bytes or R(b,true)if i>1 and d>n then
return false end
if c.clock then
ag(c,g)end
local i,k=aG(c,h,p,g,o,e,f)local a,h=f-e,g.fields
if y then
y[c]=nil end
h[#h+1]='P:'..c.body
h[#h+1]=O(c)if c.sparse and not w and f<c.n then
local a=M(c,f+1)if not g.nextDue or a<g.nextDue then
g.nextDue=a end end
if w then
return az(c,i,k,e+1,a,b),a,d end
local e={roots=i,frame=j,first=e+1,count=a,kind=c.kind,at=c.at,ex=c.ex,ttl=c.ttl,map=c.map,times=c.times,due=k,bin=c.bin}if m then
return{l(e)},a,d end
return{l(e),b,c.ids,c.schedule or false},a,d end
local A,R,l=0,0,(w and(a.scan or#a.routes>2)or K and a.maxPages>1)and{}local function az(c,e,d)local a=e[d]local b=l and l[a]if not b then
local c=a and q(a)or F('g:'..c[d])if not c then
return end
local g,f=ay(c,a)if not g then
return end
if not l or not a then
e[d]=f
return c end
b={policy=c,source=f}l[a]=b end
return b.policy end
local function S(a,d,c)local b=l and l[a.raw[d]]if not b then
return aT(c,a.raw[d],a.pending)end
if b.pending~=a.pending then
local d=c.used
b.raw=aT(c,b.source,a.pending)b.pending=a.pending
c.used=d end
return b.raw end
local function M(a)if y then
a.remove={}for b,c in pairs(y)do
if c.ids then
for c,c in ipairs(c.ids)do
local d=b.groups[c]G(b,c,d,d.last,a)end else
G(b,c.gid,c.v,c.v.last,a)end
a.fields[#a.fields+1]='P:'..b.body
a.fields[#a.fields+1]=O(b)end
y=nil
if#a.remove>0 then
v('ZREM',o,a.remove)end end
aK(a)if#a.subscriptions>0 then
local b={}for a,a in ipairs(a.subscriptions)do
for c,d in ipairs(a.policies)do
if d.capacity then
b[#b+1]='g:'..a[c]a.raw[c]=S(a,c,d)b[#b+1]=a.raw[c]end end
a.pending=nil
a.policies=nil end
v('HSET',m,b)end end
local l
local function ag(c,b)local b=f(c,#b+1,#b+16)if b<=l then
return true end
if a.wake then
a.wake=math.min(a.wake,tonumber(b))end
return false end
local function ar(f,h,c)local g=E(f[1],true)local b=b('ZRANGEBYLEX',n,'['..h,'['..g..(a.wake and''or l)..'~','LIMIT',0,2*c)if#b==0 then
f.later=b
return b end
local e,d={},{}for b,b in ipairs(b)do
if b>=g then
if#d<c and(not a.wake or ag(b,g))then
d[#d+1]=b end elseif#e<c and ag(b,h)then
e[#e+1]=b end end
if#b<2*c or#d==c then
f.later=d end
return e end
local function aK(h,a)local g,e=h[1],math.max(3,a+1)local a=b('ZRANGEBYLEX',n,'['..g..'|0|','['..g..'|1|~','LIMIT',0,e)local c=#a
local d=c
while d>0 and X(a[d],#g+2)==49 do
d=d-1 end
if d==c then
return{[false]=a}end
local e={[false]={unpack(a,1,d)},[true]={unpack(a,d+1)},partial=c==e}if e.partial or d==0 then
return e end
for b=1,c do
a[b]=f(a[b],#g+1)end
for d=2,#h do
local d=h[d]local b=b('ZRANGEBYLEX',n,'['..d..'|0|','['..d..'|1|~','LIMIT',0,c+1)if#b~=c or b[1]~=d..a[1]or b[c]~=d..a[c]then
return e end
for c=2,c-1 do
if f(b[c],#d+1)~=a[c]then
return e end end end
e.aligned=true
return e end
local function ay(a,b)local c
while#a>0 do
local b=f(a[#a],b+1,b+16)if b<=l then
break end
c=b
a[#a]=nil end
return c end
local function S(z,y)I=false
local e=au()if not e then
return-4 end
local h,s,t,q,i,r=nil,e.policies or{},e.raw or{},e.pending,a.perRoute and math.min(a.perRoute,a.limit-A)or(a.limit-A),g=='e:dispatch'local j
l=l or H(d)local v=math.min(96,math.floor(512/#e))-R
if v<=0 then
return false end
local o=a.coalesced and 2 or(g=='e:joint'and i==1)and 1 or math.min(v,math.ceil(i/64)+(w and 1 or 4))if e.twin==true then
e.twin=aK(e,o)end
local g=e.twin and e.twin[a.scheduled]if g and a.scheduled and e.twin.partial and#g<o then
g=nil end
local B=g and e.twin.aligned and#g<=v
local x
if B then
h=g
j=ay(h,#e[1]+3)end
for m=1,h and 0 or#e do
local p=e[m]local k,i,o=E(p,a.scheduled),(m==1 or a.coalesced)and o or(r and#h+1 or 1),r and'~'or l..'~'local c
if m==1 and g then
c=g
if#c>i then
x=f(c[i+1],#k+1,#k+16)<=l
for a=#c,i+1,-1 do
c[a]=nil end end elseif y then
c=ar(e,k,i)elseif w and(a.scan or e.later)then
c=a.scan and not a.scheduled and e.first or e.later
for a=#c,i+1,-1 do
c[a]=nil end else
c=b('ZRANGEBYLEX',n,'['..k,'['..k..o,'LIMIT',0,i)end
if a.coalesced and#c>1 then
a.tail=false
c[2]=nil end
if r then
local b,a=#c==i,ay(c,#k)if a and(not j or a<j)then
j=a end
r=(not b or a~=nil)and#c*#e<=64 and(m==1 or#c==#h)end
if m==1 then
h=c elseif c[1]~=nil or h[1]~=nil then
if not c[1]or not h[1]then
return-4,false,d end
local b=a.coalesced and#p+1 or-37
if f(c[1],b)~=f(h[1],a.coalesced and#e[1]+1 or-37)then
return-4,false,d end end end
if not h[1]then
return{},r,tonumber(j)end
local g=w and Q and Q[a.lane]if g and g.dry then
return g.dry end
if _ and not e.raw then
for a,b in ipairs(e)do
t[a]='g:'..b end
t=b('HMGET',m,unpack(t))end
for c,b in ipairs(e)do
local b=s[c]or az(e,t,c)if not b then
return a.scan and{}or-4,false,d end
local e=b.used
if q and b.capacity then
b.used=J(e,q)end
i=ad(b,i)if q then
b.used=e end
if i==0 and(w or b.exhausted)then
if a.scan and(not I or not aR(a.lane,1,b,q))then
return{}end
return-4,false,d end
s[c]=b end
local k=W(a.lane,i*#e)i=math.floor(k/#e)if a.coalesced and i==0 then
return-4 end
if i==0 then
if a.scan and(not I or not aR(a.lane,1))then
if g then
g.dry={}end
return{}end
if g then
g.dry=-4 end
if not w and a.layout and not a.rebalanced and(I or k>0)and aR(a.lane,#e)then
return-7,false,d end
return-4,false,d end
local k=z or P()k.nextDue=nil
local m,g,p,y,D,F={},0,C,false,not w and a.limit>=128,not w and a.limit>=64
repeat
local t,j=ai(h,true,1),#m
for l,n in ipairs(h)do
local o=f(n,-37)if X(o)~=64 then
break end
local d,q,r
local f,h=U and U[n],t and t[l]if not f then
h=h or b('HGET',c,'P:'..o)if not h then
break end
d,q,r=aI(h,n,o,e,s,R+j+l,p,i-g,k)end
if a.coalesced and not d then
return-4 end
if d==nil then
f=f or u('P:'..o,h,false,w and e[1],a.lane,i-g)d,q,r=aA(f,e,s,i-g,R+j+l,p,k,D and i==a.limit-A,n)if d and f.sparse and F then
D=true end end
if d==false and g==0 then
return false end
if not d then
break end
m[j+l]=d
p=p-r
g=g+q
if g==i or p<=0 then
break end end
y=#m-j<#h
if y or B or#h<o or g==i or p<=0 then
break end
o=math.min(32,i-g,v-#m,math.ceil((i-g)*#m/g)+1)if o<=0 then
break end
x=nil
local a='['..E(e[1],a.scheduled)..l..'~'h=b('ZRANGEBYLEX',n,'('..h[#h],a,'LIMIT',0,o)until#h==0
if g==0 then
return-4,false,d end
aQ(a.lane,g*#e)e.policies,e.raw=s,t
if not q then
k.subscriptions[#k.subscriptions+1]=e end
e.pending=(q or 0)+g
if not z then
M(k)end
C=p
A=A+g
R=R+#m
if y or x then
return m,false,d end
j=tonumber(j)if k.nextDue and(not j or k.nextDue<j)then
j=k.nextDue end
return m,r,j end
local function I()local c,d,g,e={},{},{},':'..a.groups[1]for a,a in ipairs(a.routes)do
local a=f(a,2)if not i[a]then
d[#d+1]=a
c[#d]='n:'..a..e
i[a]=#d end end
if a.ids then
for a,a in ipairs(a.lanes)do
if not i[a]then
c[#c+1]='n:'..a..e
i[a]=#c end end end
local e=b('HMGET',m,unpack(c))for a=1,#d do
if not e[a]then
return r'unknown consumer group'end
g[a]='g:'..e[a]end
local b=b('HMGET',m,unpack(g))if a.ids then
for a,b in ipairs(a.lanes)do
c[a]=e[i[b]]end end
for a,c in ipairs(d)do
if not b[a]then
return r'unknown consumer group'end
i[c]={e[a],raw={b[a]}}end
if a.ids then
local b=aw(nil,c)if not b then
return-4 end
if b~=a.expected then
return b end end end
local function w(c,d)local b,g=ap(a.routes),P()for e,h in ipairs(a.routes)do
a.lane=f(h,2)a.scheduled=X(h)==49
if not b or not b[a.lane]then
local b=S(g,not d and not a.scheduled and a.routes[e+1]=='1'..a.lane)if b==false then
C=0
break end
if type(b)=='number'or#b>0 then
c[#c+1]={d and d[e]or e,b}end
if C<=0 or A==a.limit or#c==a.maxPages then
break end end end
if ah then
aS()end
M(g)return b end
local function J(f,c)for c,c in ipairs(c)do
if c and Y(c,'"paused":true',1,true)then
local c,d,e={},{},{}for e,b in ipairs(f)do
if b then
c[#c+1]='g:'..b
d[#c]=a.scan[e]end end
for b,a in ipairs(b('HMGET',m,unpack(c)))do
if a and Y(a,'"paused":true',1,true)then
e[d[b]]=true end end
return e end end end
local function r()if#a.scan==0 or b('ZCARD',n)==0 then
return{}end
local c,p=a.scan,a.scheduled
if not a.ids and(a.denied or#c>=4)then
a.wake=d+1e3 end
local o,f=math.floor(a.cursor/2),':'..a.groups[1]local function q(d,e)local a={}for b=d,e do
a[#a+1]='n:'..c[b]..f end
return b('HMGET',m,unpack(a))end
local k=a.ids and#c>=64 and o+16<=#c
local r=k and q(o+1,o+16)or q(1,#c)l=H(d)local function u(c,d,e)local c=E(c,d)local b=b('ZRANGEBYLEX',n,'['..c,'['..c..(a.wake and''or l)..'~','LIMIT',0,e)if a.wake then
while#b>0 and not ag(b[#b],c)do
b[#b]=nil end end
return b end
local f,n={},p==nil and a.cursor%2==1
local g,d,h=#c-(n and 0 or 1),0,nil
while d<=g do
local j,s,l={},{},{}a.routes={}local t=math.ceil(math.min(a.perRoute,a.limit-A)/64)+1
repeat
local m=(o+d)%#c+1
if k and d==16 then
r=q(1,#c)k=false end
local e=r[k and d+1 or m]if e and not(h and h[c[m]])then
local c,b,f,d=c[m],{e},p~=true and not(n and d==0),p~=false and not(n and d==g)if f then
b.first=d and ar(b,E(e,false),t)or u(e,false,t)if#b.first>0 then
a.routes[#a.routes+1]='0'..c
j[#j+1]=m end end
if d then
b.later=b.later or u(e,true,t)if#b.later>0 then
a.routes[#a.routes+1]='1'..c
j[#j+1]=-m end end
if(b.first and#b.first>0)or(b.later and#b.later>0)then
a.wake=nil
i[c]=b
s[#s+1]=b
l[#l+1]='g:'..e end end
d=d+1 until d>g or#j>=a.maxPages-#f or(n and d==g and#l>0)if#l==0 then
break end
local b=b('HMGET',m,unpack(l))for a,c in ipairs(s)do
c.raw={b[a]}end
local l,i=#f,w(f,j)if#f==a.maxPages or A==a.limit or C<=0 or R>=96 then
break end
if not h and#f==l and#c>=4 and(g-d>=16 or d>g or#f==0)then
if i then
h=d>g and i or ap(c,true)elseif not k then
h=J(r,b)end end
e,Q,ah,ao=nil,nil,nil,nil end
if h and not a.denied then
local a={}for b,c in ipairs(c)do
if not h[c]then
a[#a+1]=b end end
if#f==0 or#a*2<=#c then
return f,a end end
return f end
local function l(c,e,g)if a.scan then
if a.ids then
local b=aC(a.groups[1])if b~=a.expected then
return b end end else
local a=I()if a then
return a end end
local b=math.min(256,math.max(16,a.limit))local c,d=c(b)if d then
local d=a.scan and g(a.scan,a.groups[1])or{}for b,a in ipairs(a.scan and{}or a.routes)do
d[b]=E(i[f(a,2)][1],X(a)==49)end
if e(b,d)then
c=1 end end
if c>0 then
U=nil end
if a.scan then
local b,c=r()if d then
a.wake=nil end
if y then
M(P())end
return b,c end
local a={}w(a)return a end
local function r(a,b,c)local c=b+c-1
if b<=32 then
a.lo=bit.bor(a.lo or 0,V(b,math.min(c,32)))end
if c>32 then
a.hi=bit.bor(a.hi or 0,V(math.max(b-32,1),c-32))end end
local function w(b,d,e)local c,g=X(b,1,2)if g~=e or(c~=33 and c~=126)then
return end
local g,c=3+e*(c==33 and 19 or 16),d.head
if not c then
c=aB..a.lane..'","refs":'..#d..',\t"clock":"'d.head=c end
if f(b,g,g+#c-1)~=c then
return end
local h=al(b,'^(%d+)"',g+#c)local c=h and Y(b,',\t',g+#c,true)if not c then
return end
local i,g=al(b,'^"ref":"([@#]%d+)","grace":(%d+),',c+2)if not i then
return end
g=tonumber(g)local j=Y(b,',\n"lease":',c+2,true)if not j then
return end
local k,j=al(b,'^,\n"lease":{"order":"([%d,]+)","due":(%d+)[,}]',j)if not j then
return end
return{lane=a.lane,refs=#d,n=e,at=not Y(b,'"at":false',c+2,true),clock=h,ref=i,grace=g,bin=true,ids=f(b,3,2+e*16),lease={order=k,due=tonumber(j),roots=f(b,-3-34*#d,-4)}}end
local function H(i,m,k,l,e)if not k or l[k]then
return 0 end
local h=tonumber(f(m,34*#i+1))local e=e and t and not B and w(e,i,h)or u('P:'..k,e,true)if not e or e.lane~=a.lane or e.refs~=#i or(a.scheduled~=nil and(not not e.at)~=a.scheduled)or(not e.sparse and e.n~=h)then
return 0 end
local j,n
if e.lease then
local a=e.lease
if a.order~=aE(i)or a.roots~=f(m,1,34*#i)or a.due<=d then
return 0 end else
n=e.sparse and{}for c,a in ipairs(i)do
local f,b=f(m,34*c-33,34*c),e.groups[a]if type(b)~='table'then
return 0 end
local a=b
if e.sparse then
for b,b in ipairs(b.parts)do
if b.root==f then
a=b
break end end
if a.n~=h or(j and a.first~=j)then
return 0 end
j=a.first
n[c]=a
if Z(b,j,j+h-1)then
return 0 end
if b.special then
for a=j,j+h-1 do
if ab(b,a)then
return 0 end end end end
if a.root~=f or a.joint~=c or not a.due or a.due<=d then
return 0 end end end
if e.sparse then
local a=g=='e:joint'and#a.pages==1 and#a.pages[1][3]==1 and e.grace==0 and e.left>h and e.groups[i[1]].key
for c,d in ipairs(i)do
local b=e.groups[d]n[c].due=nil
n[c].worker=nil
r(b,j,h)if not a then
G(e,d,b,b.last)end end
if e.grace==0 then
local a={}for b=j,j+h-1 do
a[#a+1]=L(e,D(e,b))end
b('HDEL',c,unpack(a))e.left=e.left-h
r(e,j,h)e.released=true else
for a=j,j+h-1 do
T(e,a)end end
if a then
e.released=nil
at(e)U={[a]=e}y={[e]={ids=i}}else
N(e)end else
aj=aj+(e.clock and 1 or#i)-h*#i
l[k]=e
l.bodies[#l.bodies+1]=k
if e.clock then
l.timers[#l.timers+1]=s(e.clock,k)e.clock=nil else
for a,a in ipairs(i)do
l.timers[#l.timers+1]=s(a,k)end end
if e.grace>0 then
e.body=k
e.groups=e.groups or{}for a,b in ipairs(i)do
e.groups[b]='+'..f(m,34*a-33,34*a)end
e.lease=nil
e.refs=0
av(e)local a=l.history
if not a then
a={timers={},states={},extra=0}l.history=a end
local b=#a.timers
a.timers[b+1]=e.untilMs
a.timers[b+2]=k
a.states[b+1]='P:'..k
a.states[b+2]=O(e)a.extra=a.extra+h-1 end end
return h end
local function g()local d,g={bodies={},timers={}},a.pages or{{a.lane,a.scheduled,a.ids}}local e,q,l,m
if(#g>1 or#g[1][3]>1)and redis.acl_check_cmd('HMGET',c,'x')then
local d={}for a,a in ipairs(g)do
for a,a in ipairs(a[3])do
d[#d+1]='r:'..f(a,1,34)end end
if#d<=512 then
e=b('HMGET',c,unpack(d))if not e[1]and not a.ends then
local a=false
for b=2,#e do
if e[b]then
a=true
break end end
if not a then
return 0 end end end end
if _ and#g>1 then
af(g,true)end
local h,n,i=0,0,a.ends and{}for k,g in ipairs(g)do
a.lane,a.scheduled=g[1],g[2]if a.scheduled==cjson.null then
a.scheduled=nil end
local j=au()if j then
for g,i in ipairs(g[3])do
local a,k
local g=n+g
if e then
a=e[g]if not l or g>=l+96 then
l=g
q,m=ai(e,false,l)end
local b=m and m[a]if b then
k=q[b]m[a]=nil end else
a=b('HGET',c,'r:'..f(i,1,34))end
h=h+H(j,i,a,d,k)end end
n=n+#g[3]if i and a.ends[#i+1]==k then
i[#i+1]=h
h=0 end end
if#d.bodies>0 then
v('ZREM',o,d.timers)v('HDEL',k,d.bodies)x=b('HLEN',k)==0
if d.history then
v('ZADD',j,d.history.timers)v('HSET',c,d.history.states)z('history',d.history.extra)elseif x and b('ZCARD',j)==0 then
if p then
b('DEL',p)end
b('DEL',c)x=false
return i or h,true end
local b={}for a,a in ipairs(d.bodies)do
if d[a].grace==0 then
ae(b,a,d[a])end end
ac(b)end
z('timers',aj)return i or h end
local function c()if a.coalesced then
af(a.routes,false)ap(a.routes)if not e then
return-4 end
local b,c={},P()for d,e in ipairs(a.routes)do
a.lane=f(e,2)a.scheduled=X(e)==49
a.offset=(d-1)*#a.groups
a.tail=true
local a=S(c)if type(a)~='table'or#a>1 then
return-4 end
b[d]=a[1]or{}end
aS()M(c)return b end
if not a.pages then
return S()end
local c,d,b=a.lane,a.scheduled,g()if b~=(a.expected or 1)then
return b end
a.lane,a.scheduled=c,d
local a=S()if y then
M(P())end
return a end
local function o(a,e,f)local c
for a,a in ipairs(f or F('a:'..a)or{})do
local a=E(a,e)local b=b('ZRANGEBYLEX',n,'['..a,'['..a..'~','LIMIT',0,1)[1]if b then
local a=tonumber(string.sub(b,#a+1,#a+16))if a<=d then
return d end
c=math.min(c or a,a)end end
return c end
local function f(c)local f,g,j,k={},{},{},d+(tonumber(aF[2])%1e3)/1e3
local function l(a,b,c)if b then
g[#g+1]=math.max(c and k+5 or k,b)g[#g+1]=a else
j[#j+1]=a end end
local i,m=nil,0
for f=0,63,aH do
local g=math.min(aH,64-f)c=c or b('ZRANGEBYSCORE',p,'-inf',k,'LIMIT',f,g)if#c<2 or(a.maxPages==1 and not redis.acl_check_cmd('HMGET',h,'x'))then
break end
local h=ap(c)if not h then
break end
local b={}for e,a in ipairs(c)do
local c=string.sub(a,2)if not h[c]then
b[#b+1]=a elseif i and m>=8 then
l(a,k+4+(f+e)/128)else
m=m+1
local e=string.byte(a)==49
local b=o(c,e)l(a,b,b and b<=d)if b and b<=d and not i then
i={c,e and 1 or 0,-4}end end end
if#b>0 or#c<g or f+g==64 then
c=b
break end
e,Q,ah=nil,nil,nil
c=nil end
local e=K and#c>1 and a.maxPages>1 and P()if e then
af(c,false)end
for b,g in ipairs(c)do
a.lane=string.sub(g,2)a.scheduled=string.byte(g)==49
local b,h,c=S(e)if b==false or(b==-7 and#f>0)then
break end
if not c or c>d then
local b=K and K[a.lane]if type(b)=='string'then
b=q(b)K[a.lane]=b elseif not b then
b=F('a:'..a.lane)or{}end
if not h or#b~=#a.groups then
if e and#e.ready>0 then
M(e)e=P()end
c=o(a.lane,a.scheduled,b)end end
if c and c<=d and type(b)=='table'and#b==0 then
b=-4 end
l(g,c,type(b)=='number')if(type(b)=='table'and#b>0)or(type(b)=='number'and c)then
f[#f+1]={a.lane,a.scheduled and 1 or 0,b}if b==-7 or#f==a.maxPages or A>=a.limit or C<=0 then
break end end end
if ah then
aS()end
if e then
M(e)end
if#j>0 then
b('ZREM',p,unpack(j))end
if#g>0 then
b('ZADD',p,unpack(g))end
if#f==0 and i then
f[1]=i end
return f end
ak={retirePacket=aN,persistPacket=aX,archiveExpired=aW,atHead=ax,grant=aG,sharedLease=aY,jointRoot=aD,settleMany=aw,replay=aL,dispatch=f,readPages=l,settlePages=aC,joint=c,jointAck=g,availableInPacket=aZ,fitPacket=a_,forgetHistory=aq,forgetExpired=aM,packetKey=aJ,packetSlot=am,packetDigest=an,expiredDelivery=aV,discardExpired=aU,ticket=aa,settleLoaded=a1,claimPacket=a0,expirePacket=as,claimSparse=aP,finishSparse=aO}return ak end
local function ah(e,h,a,f)local i={}for c,c in ipairs(e)do
if a>=h or f>=256 then
return a,true end
local g=string.match(c,':(@.+)$')if g then
if not i[g]then
local d=u('P:'..g)if d then
local b=d.clock
local j,c=s().expirePacket(d,b or string.match(c,'^([^:]+)'),true)if j then
i[g]=true elseif b then
for a in pairs(d.groups)do
if#e>=h then
break end
if a~=b then
e[#e+1]=v(a,g)end end end
f=f+(c or d.n)a=a+math.max(d.n,c or 0)else
b('ZREM',o,c)end end else
local d,e=P(c,string.sub(c,-36))if d then
aD(c,d,e,F('g:'..d.gid))else
b('ZREM',o,c)end
a=a+1
f=f+1 end end
return a,#e>=h end
local function J(a,e)local f=i.due or b('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,a)i.due=nil
local c=e and math.min(256,a)or a
if e then
c=math.max(math.floor(c/2),c-#f)end
local b=i.old or b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,c)i.old=nil
if#b>0 then
x=true
s().forgetExpired(b)end
local c=e and#b or 0
local d,e=ah(f,a,c,c)return math.min(a,d)+#b-c,e end
if i.published then
J(i.added)return i.published end
local function O(g,e)local c=N(d)..'~'for a,a in ipairs(e or{})do
if b('ZRANGEBYLEX',n,'['..a,'['..a..c,'LIMIT',0,1)[1]then
return end end
local c,f={},{}for a,a in ipairs(e or{})do
c[string.match(a,'^%d+')]=true end
for b,d in ipairs(b('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,1024))do
local b=string.match(d,'^%d+')if c[b]==nil and not e then
local d=F('g:'..b)c[b]=false
for a,a in ipairs(a.groups)do
if d and d.name==a then
c[b]=true end end end
if c[b]then
f[#f+1]=d end end
return ah(f,g,0,0)>0 end
local function aF(e,f)local d,c={},{}for a,b in ipairs(e)do
d[a]='n:'..b..':'..f end
for b,b in ipairs(#d>0 and b('HMGET',m,unpack(d))or d)do
if b then
if a.scheduled~=true then
c[#c+1]=G(b,false)end
if a.scheduled~=false then
c[#c+1]=G(b,true)end end end
return c end
if g=='e:sweep'or(g=='e:dead'and not a.keys)then
local b=redis.acl_check_cmd
if not aq(b,true)or(g=='e:dead'and not(b('ZREVRANGEBYLEX',y,'+','-')and b('HGET',k,'x')and(not a.peek or b('HSTRLEN',k,'x'))))then
return redis.error_reply'NOPERM maintenance permissions required'end end
if g=='e:sweep'then
return J(a.limit,true)end
local ah=g=='e:pages'local ak,ao,av=g=='e:joint'or g=='e:jointAck'or g=='e:dispatch'or ah or g=='e:acks',g=='e:discard'or g=='e:redrive',g=='e:ready'if av or ak or ao or(g=='e:claim'and not ae)or g=='e:ack'or g=='e:fail'then
local b=redis.acl_check_cmd
if g=='e:joint'and a.coalesced and not(b('HMGET',m,'x')and b('HMGET',h,'x')and b('HSET',m,'x','x')and b('HSET',h,'x','x'))then
return-4 end
if g=='e:acks'and a.coalesced and not(b('HMGET',m,'x')and b('HEXISTS',c,'x')and b('ZSCORE',j,'x'))then
return-4 end
local d=ah or av or g=='e:claim'or g=='e:joint'or g=='e:dispatch'local e,f=d or(not ak and not ao and#a.ids>1),g=='e:ack'or(g=='e:claim'and a.ids)if not(aq(b,e)and(not d or(b('HGET',h,'x')and b('HGET',k,'x')and b('ZRANGEBYLEX',n,'-','+')))and(not av or(b('HMGET',m,'x')and b('ZCARD',n)and(not a.eligibleOnly or b('HMGET',h,'x'))))and(not ao or(b('ZREM',y,'x')and b('ZSCORE',o,'x')))and(not f or(b('HEXISTS',c,'x')and b('ZSCORE',j,'x')))and(not ah or(b('HMGET',m,'x')and b('HMGET',h,'x')and(not a.scan or b('ZCARD',n))))and(g~='e:acks'or b('HMGET',m,'x'))and(not ak or g=='e:acks'or(b('HSET',m,'x','x')and b('HSET',h,'x','x')))and(g~='e:dispatch'or(a.maxPages==1 and not a.pages)or b('HMGET',h,'x')))then
return redis.error_reply'NOPERM delivery permissions required'end end
local function aB(f,g)local e=b('HGET',c,'seq')if not e then
return{}end
local a=b('HGET',c,'#idle')if not a or string.match(a,'^%d+')~=e then
a=e..':'..f
b('HSET',c,'#idle',a)end
return{aI(),d,g,{},{},a}end
if av then
local c,c=J(64,true)if a.denied and a.denied[4]and(aW or c)then
return-6 end
if#a.lanes==0 then
return{}end
if c then
O(64,aF(a.lanes,a.name))a.probe=nil end
local c=b('ZCARD',n)if c==0 then
return{}end
local j,g,h,f=0,d+1e3,a.probe,N(d)local i
local function k(a,b)if not a then
return false end
local a=string.sub(a,b,b+15)if a<=f then
return true end
if h then
g=math.min(g,tonumber(a))end
return false end
if c<=#a.lanes*(a.scheduled==nil and 2 or 1)then
i={}for b,b in ipairs(b('ZRANGEBYLEX',n,'-','+','LIMIT',0,c))do
local c=string.find(b,'|',1,true)if string.byte(b,c+1)<50 and k(b,c+3)then
local d=string.byte(b,c+1)==49
if a.scheduled==nil or a.scheduled==d then
local a=string.sub(b,1,c-1)i[a]=bit.bor(i[a]or 0,d and 2 or 1)end end end
if not next(i)then
return h and aB(h,g)or{}end end
local c={}for b,d in ipairs(a.lanes)do
c[b]='n:'..d..':'..a.name end
local f,o=b('HMGET',m,unpack(c)),{}if a.eligibleOnly then
local k={}local function l(e)if not e then
return 0 end
if k[e]~=nil then
return k[e]end
local b,c=q(e),false
if b.paused or(b.state and b.state~='ACTIVE'and b.state~='DRAINING')then
c=d+1e3 elseif b.capacity and b.hold and b.hold>d then
c=b.hold elseif not ax(b,0)then
local d,a=H(b),not a.layout and b.capacity or b.exhausted and(b.credit or b.slice)if b.start and b.start>d then
c=b.start elseif b.start==d and(b.jointMax==0 or(a and K(a,b.used,1)==0))then
c=d+b.seconds*1e3 else
c=0 end end
k[e]=c
return c end
local function k(a,b)f[a]=false
if b==0 then
h=nil else
o[a]=true
j=j+1
g=math.min(g,b)end end
local c={}for b,d in ipairs(f)do
if d and(not i or i[d])then
c[#c+1]=a.lanes[b]else
f[b]=false end end
if#c==0 then
return h and aB(h,g)or{}end
ap(c,true)local c,g={},{}for b,h in ipairs(f)do
if h then
local a=a.lanes[b]local d,f
if e then
d,f=Q[a],e else
d,f=ab(a,true)end
local a
for b,c in ipairs(d)do
a=l(f[e and c or b])if a then
break end end
if a then
k(b,a)else
c[#c+1]='g:'..h
g[#c]=b end end end
if#c>0 then
local a=b('HMGET',m,unpack(c))for b,c in ipairs(g)do
local a=l(a[b])if a then
k(c,a)end end end end
local function l(a)return k(b('ZRANGEBYLEX',n,'['..a,'['..a..'~','LIMIT',0,1)[1],#a+1)end
local c={}for e,d in ipairs(f)do
if d and i then
local a=i[d]if a and a~=2 then
c[#c+1]=e end
if a and a~=1 then
c[#c+1]=-e end elseif d and a.scheduled==nil then
local f=G(d,true)local b=b('ZRANGEBYLEX',n,'['..G(d,false),'['..f..'~','LIMIT',0,2)local a=b[1]if a and a<f then
if k(a,#f+1)then
c[#c+1]=e end
a=b[2]end
if a then
if a<f then
if l(f)then
c[#c+1]=-e end elseif k(a,#f+1)then
c[#c+1]=-e end end elseif d then
if a.scheduled~=true and l(G(d,false))then
c[#c+1]=e end
if a.scheduled~=false and l(G(d,true))then
c[#c+1]=-e end end end
if h and#c==0 and j<#f then
return aB(h,g)end
if j>=4 and(#f-j<=32 or j*2>=#f)then
local a={}for b=1,#f do
if not o[b]then
a[#a+1]=b end end
return{aI(),d,g,a,c}end
return c end
if ak then
if ah then
local b,c=s().readPages(J,O,aF)if a.wake then
return aB(a.seed,a.wake)end
if c then
return{aI(),d,d+1e3,c,b}end
return b end
if g=='e:acks'then
return s().settlePages(a.name)end
if g=='e:jointAck'then
return s().jointAck()end
if g=='e:dispatch'and a.pages then
local b,c=s().jointAck()if b~=a.expected then
return b end
if c then
return{}end end
if a.coalesced then
if b('ZRANGEBYSCORE',o,'-inf',d,'LIMIT',0,1)[1]or b('ZRANGEBYSCORE',j,'-inf',d,'LIMIT',0,1)[1]then
return-4 end
return s().joint()end
local c=math.min(256,math.max(16,a.limit))local d,e=J(c)if e and g=='e:joint'then
local d={}for c,e in ipairs(a.groups)do
d[c]=G(b('HGET',m,'n:'..a.lane..':'..e)or 0,a.scheduled)end
O(c,d)elseif e and O(c)then
d=1 end
if g=='e:dispatch'then
return s().dispatch(d==0 and aP)end
return s().joint()end
if g=='e:fanout'then
if not a.previous then
return b('HLEN',k)>0 and-4 or 0 end
local g,l={},{}local e
for f,i in ipairs(a.groups)do
local h,i=string.sub(a.previous,36*f-35,36*f),b('HGET',m,'n:'..a.lane..':'..i)local a=b('HGET',c,'t:'..h)if not i or not a or string.sub(a,1,#a-37)~=i then
return-2 end
e=e or string.sub(a,-36)if a~=i..':'..e then
return-2 end
local b=u('d:'..a)if not b or b.joint~=f or b.attempt~=1 or b.state~='i'or b.receipt~=h or b.due<=d then
return-2 end
l[f]=a
g[#g+1]='d:'..a
g[#g+1]='t:'..h end
local f=u('e:'..e)if not f or f.joint~=#a.groups or f.refs~=#a.groups or(not not f.at)~=a.scheduled or f.grace~=0 or f.body~=e then
return-2 end
if b('HEXISTS',k,e)==0 then
return r'missing fanout body'end
local f=redis.acl_check_cmd
local h=f('HDEL',c,e)and f('HDEL',k,e)and f('ZREM',o,e)if b('HLEN',k)==1 then
if b('ZCARD',j)==0 then
h=h and f('DEL',c)elseif not a.persist then
h=h and f('ZREVRANGE',j,0,0)and f('PEXPIREAT',c,d)and f('PEXPIREAT',j,d)end end
if not h then
return redis.error_reply'NOPERM fanout settlement permissions required'end
b('ZREM',o,unpack(l))b('HDEL',c,'e:'..e,w(e),unpack(g))b('HDEL',k,e)x=true
return 1 end
local ap,x,Q
if g=='e:pack'or(g=='e:publish'and#a.items>1)then
local b=redis.acl_check_cmd
if not(aq(b,true)and b('HSET',k,'x','x')and b('PERSIST',c)and b('PERSIST',j)and not(a.restore and a.restore.pages and not b('HSET',f(1),'x','x')))then
return redis.error_reply'NOPERM packed publication permissions required'end
local a=au(true,true)if a then
return a end
local a,b
a,x,Q,b=a7()if not(at(a)and at(x)and at(Q)and at(b))then
return r'invalid publication counter'end
ap=a elseif g=='e:publish'and a.validateOnly then
local a=au(false,a.ttl)if a then
return a end
if not at(b('HGET',c,'seq'))then
return r'invalid publication counter'end end
local ah,ak
if g~='e:claim'and g~='e:ack'then
function ah(a,d,g,i)local e,c,h={},{},0
for b=1,#d,2 do
for d=d[b],d[b]+d[b+1]-1 do
local b=math.floor(d/8)+1
if g then
if not e[b]then
e[b]=0
c[#c+1]=b end
e[b]=bit.bor(e[b],bit.lshift(1,d%8))elseif bit.band(string.byte(a,b)or 0,bit.lshift(1,d%8))~=0 then
h=h+1 end end end
if not g then
return h end
if#c==0 then
return end
table.sort(c)local d=math.max(c[#c],math.ceil(i/8),2)if#a<d then
a=a..string.rep('\0',d-#a)end
local d,h={},1
for b,b in ipairs(c)do
d[#d+1]=string.sub(a,h,b-1)d[#d+1]=string.char(bit.bor(string.byte(a,b),e[b]))h=b+1 end
d[#d+1]=string.sub(a,h)b('HSET',f(1),g,table.concat(d))end
function ak()local a=b('HGET',h,'#persist:lease')if not a then
return false,0 end
local a,b=string.match(a,'^(.*)|(%d+)$')return a,tonumber(b)end end
if g=='e:pack'then
local e,n
if a.routes then
if a.separate or(a.grace~=0 and not a.digestVector and not a.validateOnly)or#a.routes<1 or#a.routes>32 or not redis.acl_check_cmd('HSET',h,'x','x')or not redis.acl_check_cmd('HMGET',h,'x')then
return 0 end
local f,d,e,c=a.validateOnly and not a.frames,0,{},{}for b,b in ipairs(a.routes)do
if not f then
if b[5]<=d or b[5]>#a.frames or b[5]%1~=0 or b[4]<d or b[4]>=b[5]then
return 0 end
d=b[5]end
local a=c[#c]if a and b[1]==a[1]and b[2]==a[2]then
b.head=a else
c[#c+1]=b
e[#c]='o'..b[1]end end
if not f and d~=#a.frames then
return 0 end
local f=b('HMGET',h,unpack(e))local d
if redis.acl_check_cmd('HMGET',m,'x')then
for a,b in ipairs(c)do
e[a]='route:'..b[1]end
d=b('HMGET',m,unpack(e))end
local e={}for c,a in ipairs(c)do
if f[c]~=ag and not ac(a[1])then
return 0 end
local b=e[a[1]]if not b then
b={aj(a[1],d and d[c])}e[a[1]]=b end
a.dest=Y(b[1],a[2],a[1])a.remember=b[2]or b[1].update
if a.remember then
n=true end
if#a.dest==0 or#a.dest>16 then
return 0 end end
for a,a in ipairs(a.routes)do
if a[6]and not L((a.head or a).dest,a[6],a[1])then
return 0 end end elseif a.restore then
local c=a.restore
if not ac(a.lane)or#c.names<1 or#c.names>16 or not a.frames then
return 0 end
e={}local g={}for c,d in ipairs(c.names)do
e[c]=b('HGET',m,'n:'..a.lane..':'..d)if not e[c]or g[e[c]]then
return 0 end
g[e[c]]=true end
if c.pages then
if ak()~=c.token then
return 0 end
local d,e=0,0
for c,a in ipairs(c.pages)do
local b=b('HGET',f(1),a[1])if b=='+'or not b then
if c==1 then
return 0 end else
a.done=b
d=d+ah(b,a[3])for b=2,#a[3],2 do
e=e+a[3][b]end end end
if d>0 then
return d==e and 3 or 0 end end
local b=a.at or d
for a,d in ipairs(a.frames)do
local a=c.expires[a]if a then
if a<=b then
return 0 end
d[3]=a-b end end elseif a.fair then
if not ac(a.lane)or a.separate or(not a.validateOnly and not i.fairAllowed())then
return 0 end
local d,e
d,n=aj(a.lane,i.route)e={}for b,b in ipairs(a.fair)do
local c=e[b[1]]if c then
b.dest,b.groups,b.initial=c.dest,c.groups,c.initial else
e[b[1]]=b
b.dest,b.groups=Y(d,b[1],a.lane),{}if#b.dest==0 or#b.dest>16 then
return 0 end
for a,a in ipairs(b.dest)do
b.groups[a]='r'end
b.initial=l(b.groups)end
if(a.requiredGroups and not L(b.dest,a.requiredGroups,a.lane))or(b[5]and not L(b.dest,b[5],a.lane))then
return 0 end end
n=n or d.update else
if not ac(a.lane)then
return r'lane closed to publishing'end
local b
b,n=aj(a.lane,i.route)e=Y(b,a.kind,a.lane)n=n or b.update
if a.requiredGroups and not L(e,a.requiredGroups,a.lane)then
return r'required consumer group missing or not subscribed'end
if#e==0 then
return 0 end end
local f
if not a.vector or a.vector<1 or a.vector>1e3 or a.vector%1~=0 or not ARGV[3]or#ARGV[3]~=16*a.vector then
return r'invalid ID vector'end
if t then
f={struct.unpack(string.rep('c16',a.vector),ARGV[3])}f[a.vector+1]=nil
if not a.unique then
local b={}for c=1,a.vector do
local c=f[c]if b[c]then
return(a.routes or a.restore)and 0 or r'duplicate ID in batch'end
b[c]=true end end else
f={}local d={}a.ids={}for b=1,a.vector do
local c=aZ(string.sub(ARGV[3],16*b-15,16*b))a.ids[b]=c
if d[c]then
return(a.routes or a.restore)and 0 or r'duplicate ID in batch'end
d[c]=true
f[b]=w(c)end end
local g=#f
if a.grace>0 and not a.validateOnly and not a.digestVector then
return r'missing digest vector'end
if a.digestVector then
U=ARGV[#ARGV-(a.mins and 1 or 0)]if not U or#U~=32*g or not a.frames then
return r'invalid digest vector'end end
if not a.validateOnly or a.frames then
local c=a.mins and ARGV[#ARGV]if c and(a.times or a.separate or#a.frames~=#a.mins or#a.mins~=#a.maxes or#c~=3*g)then
return r'invalid schedule vector'end
local d=a.fair and#a.fair-#a.frames or 0
local b=a.separate and g or#a.frames+d
if#ARGV~=3+b+(c and 1 or 0)+(U and 1 or 0)or(a.times and#a.times~=g)then
return r'invalid frame length'end
local b=0
for f,e in ipairs(a.frames)do
local d=e[3]if d and(type(d)~='number'or d<1 or d>49999999999999 or d%1~=0)then
return r'invalid frame TTL'end
b=b+e[2]if e[2]<1 or e[2]>64 or b%1~=0 or b>g then
return r'invalid ID frame'end
if c then
local b,c,d=string.byte(c,3*b-2,3*b)if a.maxes[f]-a.mins[f]~=1024*b+4*c+bit.rshift(d,6)then
return r'invalid schedule range'end end end
if b+d~=g then
return r'invalid ID count'end end
local h,p=ap,not a.validateOnly and s(true)local function q(a,b)M('ready',a)M('timers',b)if aL then
J(math.min(128,g))end
return 1 end
local function o(b)local a=a.restore
if a and a.pages then
for a,a in ipairs(a.pages)do
if a.done then
ah(a.done,a[3],a[1],a[2])end end end
return b end
if E and not n and not a.validateOnly and not a.separate and not i.known and(not e or#e<=16)and#a.frames<=96 and Z>0 and redis.acl_check_cmd('HSETEX',c,'FNX','FIELDS',1,'x','x')then
if h and#h<=15 and string.match(h,'^[1-9]%d*$')then
local d,e=p(e,z(tonumber(h)+1),f,true)if d then
if d>0 and#h<14 and#(x or'')<14 and(e==0 or#(Q or'')<14)then
local a,d=tonumber(h)+1,tonumber(x or 0)+d
if e==0 then
b('HSET',c,'seq',a,'ready',d)else
b('HSET',c,'seq',a,'ready',d,'timers',tonumber(Q or 0)+e)end
if aL then
J(math.min(128,g))end
return o(1)end
b('HINCRBY',c,'seq',1)return o(q(d,e))end
if a.routes then
return 0 end end end
local h=t and not E and redis.acl_check_cmd('HMGET',c,'x')local i=not h and b('HMGET',c,unpack(f))for o=1,i and g or 0 do
if i[o]then
if a.fair then
return{}end
if a.restore then
return 0 end
if o==1 and i[g]and t and a.validateOnly and not a.frames and(not a.routes or a.sizes)then
return s().replay(i,f)end
if a.routes or a.separate or not a.frames then
return 0 end
local h=1
for n,p in ipairs(a.frames)do
local e=i[h]if not e then
return 0 end
local m=s().packetKey(e)local e,l=m and u('P:'..m),h+p[2]-1
if not e or e.sparse or e.separate or e.lane~=a.lane or e.n~=p[2]or e.ids~=ba(h,l)then
if o==1 and i[g]and t and not U then
return s().replay(i,f)end
return 0 end
if e.untilMs and(e.untilMs<=d or tonumber(b('ZSCORE',j,m))~=e.untilMs)then
return 0 end
for a=h,l do
local b=t and e.ref or e.ref..string.format('%02d',a-h)if i[a]~=b then
return 0 end end
if string.byte(e.ref)==35 then
if not U then
return 0 end
local a=b('HGET',c,(t and'packet-reference:'or'p:')..e.ref)if a~=m..string.sub(U,32*h-31,32*l)then
return 0 end else
if e.kind~=a.kind or e.fair or V(n)~=b('HGET',k,m)then
return 0 end
local b=not a.immediateFrames or n>a.immediateFrames
if b and a.times then
if e.schedule or e.at==false then
return 0 end
for b=h,l do
if(e.times and e.times[b-h+1]or e.at)~=a.times[b]then
return 0 end end else
local b=b and a.mins and a.mins[n]if e.at~=(b or a.at)or e.times then
return 0 end
if b and b~=a.maxes[n]then
if e.schedule~=string.sub(ARGV[#ARGV],3*h-2,3*l)then
return 0 end elseif e.schedule then
return 0 end end end
h=l+1 end
return 2 end end
if a.validateOnly then
return 1 end
if a.routes and redis.acl_check_cmd('HSET',m,'x','x')then
local c,d={},{}for a,a in ipairs(a.routes)do
if a.remember and not d[a[1]]then
d[a[1]]=true
c[#c+1]='route:'..a[1]c[#c+1]=l(a.remember)end end
if#c>0 then
b('HSET',m,unpack(c))end elseif not a.routes and n then
as(a.lane,n)end
if t and not E then
b('HSET',c,'#bin',2)end
local a=z(b('HINCRBY',c,'seq',1))aw(k,c,j,nil,Z)return o(q(p(e,a,f)))end
if g=='p:sources'then
local c={}for d,a in ipairs(a.gids)do
c[d]={b('HGET',m,'g:'..a)or false,b('HGET',m,'f:'..a)or false}end
return c end
if g=='p:names'then
return b('HSCAN',m,a.cursor,'MATCH','n:*','COUNT',1e3)end
if g=='p:bodies'then
return b('HMGET',k,unpack(a.keys))end
if g=='p:pages'then
if a.forget then
b('DEL',f(1),f(2))b('ZREM',f(3),a.id)local d,h,c=f(4),f(5),'-'for a=1,100 do
local a=b('ZRANGEBYLEX',d,c,'+','LIMIT',0,1)[1]if not a then
break end
local a=string.match(a,'^%d+')if b('HEXISTS',m,'g:'..a)==1 then
c='('..a..'~'else
local e,c=b('ZRANGEBYLEX',d,'['..a..'|','('..a..'~','LIMIT',0,1e3),{a}for d,d in ipairs(e)do
local e,f,d=string.sub(d,#a+2,#a+17),string.sub(d,#a+18),1
if string.byte(f)~=1 then
c[#c+1]=a..'|'..f else
local g={}d=0
for a in string.gmatch(string.gsub(f,'\001','\001'..a..'|'),'[^\001]+')do
d=d+1
g[d]=a end
e='p'..e
local b=b('HMGET',h,unpack(g))for a=1,d do
if b[a]and string.byte(b[a])==112 and b[a]<=e then
c[#c+1]=g[a]end end end end
b('ZREM',d,unpack(e))i.bulk('HDEL',h,c)end end
return{}end
local c=b('HGET',m,'n:'..a.lane..':'..a.name)local c=c and F('g:'..c)if c and c.paused then
if a.start then
return r'resume the subscription before restoring'end
b('ZREM',f(3),a.id)return{}end
for a,a in ipairs(a.done)do
b('ZREM',f(1),a)b('HDEL',f(2),a)end
local c=a.start and tostring(d)or b('HGET',f(2),'#until')if a.start then
b('HSET',f(2),'#until',c)end
if not c then
b('ZREM',f(3),a.id)return{}end
local c=b('ZRANGEBYSCORE',f(1),'-inf',c,'LIMIT',a.offset,16)if#c==0 and a.offset==0 then
b('DEL',f(2))b('ZREM',f(3),a.id)else
b('ZADD',f(3),d+3e4,a.id)end
for a,a in ipairs(c)do
b('HSETNX',f(2),a,'')end
return c end
if g=='p:restores'then
return b('ZRANGEBYSCORE',f(1),'-inf',d,'LIMIT',0,16)end
if g=='p:progress'then
if a.clear then
return b('HGET',h,'#persist')==a.epoch and b('DEL',f(1))or 0 end
local c={}for d,a in ipairs(a.fields)do
c[d]=b('HSETNX',f(1),a,'')==1 and''or b('HGET',f(1),a)end
return c end
if g=='p:lease'or g=='p:scan'then
local e,j=ak()local c=b('HGET',h,'#persist')or false
if g=='p:lease'then
if e~=a.token and(j>d or a.held)then
return{0,c}end
if a.release then
b('HDEL',h,'#persist:lease')return{0,c}end
if a.epoch and c==a.expect then
for a,d in ipairs(a.fields or{})do
local b,a=b('HGET',f(1),d),V(a)if b~=a then
if not b or a=='+'then
return{0,c}end
for d=1,#a do
local a=string.byte(a,d)if bit.band(string.byte(b,d)or 0,a)~=a then
return{0,c}end end end end
for a,a in ipairs(a.fields or{})do
b('HSET',f(1),a,'+')end
c=a.epoch
b('HSET',h,'#persist',c)end
b('HSET',h,'#persist:lease',a.token..'|'..(d+a.ttl))return{1,c}end
if(e~=a.token and j>d)or c~=a.epoch then
return{-1}end
if a.ttl then
b('HSET',h,'#persist:lease',a.token..'|'..(d+a.ttl))end
local j,m,f,c,h,e=z(d-a.age+1),{},{},{},{},0
local function g(a)return a and string.format('%.0f',a)or'false'end
local function o(b)local a=h[b]if not a then
a=l(b)h[b]=a end
return a end
local h,l={},0
local function p(a)if not h[a]then
h[a]=true
l=l+b('HSTRLEN',k,a)end end
local function k(b,a,c,f)if a.frame then
a=s().archiveExpired(a,b)end
if a.ex and a.ex<=d then
return true end
e=e+1
p(a.body)m[#m+1]=f..'|'..a.body..'|["'..b..'",'..o(a.kind)..','..g(a.at)..','..g(a.ex)..','..(c and c.attempt or 0)..',false,false,false,'..tostring(a.enc==true)..','..g(a.pos)..']'return true end
local function h()return e>=a.entries or(a.bytes and l>=a.bytes)end
local function l(c)local b=string.match(c,'^(%d+)|')if string.byte(c,-37)==64 then
local a,h=u('P:'..string.sub(c,-37)),s()if a and h.atHead(a,b,c)then
local j,c,i
if not a.fair then
j,c,i=h.persistPacket(a,b)end
if not c then
h.retirePacket(a,b,function(a,c)return k(a,c,nil,b)end)elseif#c>0 and not(a.ex and a.ex<=d)then
e=e+1+#c/i/64
p(a.body)f[#f+1]=b..'|'..a.body..'|'..j..'|'..i..'|'..g(a.at and a.due)..'|'..g(a.ex)..'|'..tostring(a.enc==true)..'|'..o(a.kind)f[#f+1]=c end end else
local d=string.sub(c,-36)local a,e=P(v(b,d),d)if a and e and a.state=='r'and i.queuedAs(a,e,c)then
k(d,e,a,b)end end end
local d={}local function g(a,b)d[#d+1]=a
d[#d+1]=b and string.sub(b,#a+1,#a+16)or''end
local function i(d,e,f)local i=a.limit-#c
local f,e=b('ZRANGEBYLEX',n,e and(not f or e>=f)and'('..e or'['..(f or d),'('..d..j,'LIMIT',0,i),0
for b,b in ipairs(f)do
if a.read and#c>0 and h()then
break end
if a.read then
l(b)end
c[#c+1]=b
e=e+1 end
if e==#f and e<i then
g(d,b('ZRANGEBYLEX',n,'['..d..j,'('..d..'~','LIMIT',0,1)[1])return true end
return false,f[e]end
local e=false
if a.bases then
e=0
for b,b in ipairs(a.bases)do
if#c>=a.limit or(#c>0 and h())or not i(b[1],b[2])then
break end
e=e+1 end elseif a.members then
for a,a in ipairs(a.members)do
if#c>0 and h()then
break end
l(a)c[#c+1]=a end else
local d,f,k=a.from or'',0,a.cursors or{}while true do
if f>=a.steps or#c>=a.limit or h()then
e=d
break end
f=f+1
local c=b('ZRANGEBYLEX',n,d==''and'-'or'('..d,'+','LIMIT',0,1)[1]if not c then
break end
local b=string.match(c,'^%d+|[013]|')or string.match(c,'^%d+|2|[^\001]*\001')if not b then
d=c elseif a.upto and b>a.upto then
e=d
break elseif c>=b..j then
g(b,c)d=b..'~'else
local c,a=i(b,k[b],c)if c then
d=b..'~'elseif a then
d=a end end end end
return{e,table.concat(c,'\n'),table.concat(m,'\n'),f,d}end
if g=='e:restore'then
local e=redis.acl_check_cmd
if not(e('HSET',c,'x','x')and e('HSET',k,'x','x')and e('ZADD',n,0,'x')and e('ZADD',o,0,'x')and e('ZREM',j,'x')and e('HDEL',c,'x')and(not a.page or e('HSET',f(1),'x','x')))then
return redis.error_reply'NOPERM restore permissions required'end
local e=au(false,true)if e then
return e end
if a.page and a.recover and ak()~=a.recover then
return{}end
local y,e=not ac(a.lane),''if a.page then
e=b('HGET',f(1),a.page)if not e or e=='+'then
return{}end end
local o={}for c,d in ipairs(a.names)do
o[c]=b('HGET',m,'n:'..a.lane..':'..d)or false end
local m=a.due
if a.front and not m then
local a=o[1]local b=a and b('ZRANGEBYLEX',n,'['..a..'|0|','('..a..'|0|~','LIMIT',0,1)[1]m=b and math.min(d,tonumber(string.sub(b,#a+4,#a+19))-1)or d end
local n,h,q={},{}for r,f in ipairs(a.items)do
local g,x,A,B,t,C,D,i=unpack(f)local f
local e=i and string.byte(e,math.floor(i/8)+1)if e and bit.band(e,bit.lshift(1,i%8))~=0 then
f=0 elseif t and t<=d then
f=4 elseif y then
f=6 else
local w=w(g)local h=b('HGET',c,w)local e
if h and string.byte(h)~=64 then
local c=s().packetKey(h)or g
if b('ZSCORE',j,c)then
if a.recover then
f=0 else
s().forgetHistory(c)h=nil end end end
if not f and h then
local a=b('HGET',c,'e:'..g)local b=a and string.byte(a)e=(b==35 or b==123)and u('e:'..g,a)if string.byte(h)==64 or not e or e.gid or e.parent or e.frame then
f=2 elseif string.sub(h,1,43)~=x then
f=5 end end
if not f then
local i,n={},0
for a,a in ipairs(D)do
local a=o[a]if not a then
n=n+1 elseif not(e and b('HEXISTS',c,'d:'..v(a,g))==1)then
i[#i+1]=a end end
if#i==0 then
f=n>0 and 3 or 0 else
if not q then
q=z(b('HINCRBY',c,'seq',1))aw(k,c,j,nil,Z)end
if not e then
e={lane=p and a.lane or nil,kind=A,at=B,ex=t,refs=0,body=g,pos=false,grace=a.grace,enc=C}b('HSET',k,g,V(r))end
e.refs=e.refs+#i
if h then
b('HSET',c,'e:'..g,l(e))else
b('HSET',c,w,x,'e:'..g,l(e))end
local b=q..string.format('%04d',r)for a,a in ipairs(i)do
an(v(a,g),{gid=a,id=g,attempt=0},e,e.at or m or d,b)end
f=1 end end end
n[r]=f
if i and f~=2 then
h[#h+1]=i
h[#h+1]=1 end end
if a.page then
ah(e,h,a.page,a.size)end
n[#n+1]=m or false
return n end
if g=='e:publish'then
if not ac(a.lane)then
return r'lane closed to publishing'end
if not T then
T,aA=aj(a.lane,i.route)end
if a.rows then
local b=(function()local g,e=a.rows,a.items
local s,f,l,m=g.keys,#e,{},Y(T,g.type,a.lane)if#m~=1 or a9 or(a.requiredGroups and not L(m,a.requiredGroups,a.lane))then
return end
local h
if t then
h={struct.unpack(string.rep('c16',f),ARGV[3])}h[f+1]=nil else
h={struct.unpack(string.rep('c'..#('s:')+#e[1],#e),'s:'..table.concat(e,'s:'))}h[#e+1]=nil end
local p=i.prior or b('HMGET',c,unpack(h))for a=1,f do
if p[a]then
return end
l[a]=1 end
if a.validateOnly then
return l end
local q=redis.pcall('HINCRBY',c,'seq',1)if type(q)=='table'then
return q end
as(a.lane,aA or T.update)aw(k,c,j,nil,Z)local b,j,d,a,t,m=m[1],a.ttl and string.format('%.0f',d+a.ttl),N(d)..':'..z(q),string.rep('%04d',f),g.costs,g.enc
for a=1,f do
p[a]=a end
local u,v,w,x,y,z,p,q,r={struct.unpack(string.rep('c4',f),string.format(a,unpack(p)))},{struct.unpack(string.rep('c43',f),g.sigs)},'!["'..b..'","'..g.type..'#',b..'|2|','",false,'..(j or'false')..',false,"'..d,'",false,'..(j or'false')..',true,"'..d,{},{},{}for a=1,f do
local i,c,j,e,f,g=e[a],s[a],u[a],g.cost or t[a],2*a-1,2*a
p[f]=i
p[g]=ARGV[3+a]q[f]=h[a]q[g]=v[a]..w..e..'#'..c..((m==true or m and m[a])and z or y)..j..a8
r[f]='0'r[g]=x..c..'\001'..d..j..':'..e..':'..i
A.note(b,c,e)end
i.bulk('HSET',k,p)i.bulk('HSET',c,q)i.bulk('ZADD',n,r)if j then
local a
a={struct.unpack(string.rep('c'..#(b..':')+#e[1],#e),b..':'..table.concat(e,b..':'))}a[#e+1]=nil
for b=f,1,-1 do
a[2*b]=a[b]a[2*b-1]=j end
i.bulk('ZADD',o,a)end
A.join()J(f)return l end)()if b then
return b end
for c,d in ipairs(a.items)do
local b=a.rows
a.items[c]={d,string.sub(b.sigs,43*c-42,43*c),b.type..'#'..(b.cost or b.costs[c])..'#'..b.keys[c],false,c,false,b.enc==true or b.enc and b.enc[c]or false}end end
local y,x,G,C,D,H,E,I,h,B,m={},{},{},{},{},{},{},{},0,i.prior
local e=a.items
if#e>1 then
local a={}for b=1,#e do
a[b]=t and w(e[b][1])or e[b][1]end
if t then
m=a else
m={struct.unpack(string.rep('c'..#('s:')+#a[1],#a),'s:'..table.concat(a,'s:'))}m[#a+1]=nil end
B=B or b('HMGET',c,unpack(m))end
local q,K,t={},{},0
local M,F
local O=a.requiredGroups
for g=1,#e do
local f=e[g]local n,p,l=f[1],f[2],f[3]local o=l
if A then
local b,c,a=i.fairParts(l)E[g],I[g]=b or false,c
if a then
o=string.sub(l,1,a-1)end end
if(O or f[9])and L then
local b=y[o]if not b then
b=Y(T,l,a.lane)if a.requiredGroups and not L(b,a.requiredGroups,a.lane)then
return r'required consumer group missing or not subscribed'end
if#b>0 then
y[o]=b end end
if f[9]and not L(b,f[9],a.lane)then
return r'required consumer group missing or not subscribed'end end
if G[n]then
return r'duplicate ID in batch'end
G[n]=true
local m=m and m[g]or w(n)local e
if B then
e=B[g]else
e=b('HGET',c,m)end
if e and string.byte(e)~=64 then
local a=s().packetKey(e)or n
if a~=M then
M=a
F=tonumber(b('ZSCORE',j,a))end
if F and F<=d then
D[a]=true
e=false end end
if e then
if string.byte(e)==64 then
local d=s().packetKey(e)if f[8]~=d then
local c=K[d]if not c then
local a,b=u('P:'..d)or u('e:'..n),b('HGET',k,d)t=t+R(b,true)if#q>=64 or(#q>0 and t>16777216)then
return{-2,q}end
c={event=a,times=bb(a),slots={}}K[d]=c
q[#q+1]={d,b,c.slots}end
local b,d=c.event,s().packetSlot(c,e,m)if not d or b.lane~=a.lane or(c.times and c.times[d+1]or b.at)~=f[4]or(b.fair and i.memberKind(b,d+1)or b.kind)~=l then
return r'conflicting event ID'end
local a=c.slots
a[#a+1]={g,d}end elseif string.byte(e)==35 then
if s().packetDigest(e,m)~=p then
return r'conflicting event ID'end elseif string.byte(e)==126 then
if bd(string.sub(e,2,33))~=p then
return r'conflicting event ID'end elseif string.sub(e,1,43)~=p then
return r'conflicting event ID'end
x[g]=0 else
local b=y[o]if not b then
b=Y(T,l,a.lane)if#b==0 then
return r'no subscriber for event type'end
y[o]=b end
H[g]=b
if f[6]then
C[f[5]]=(C[f[5]]or 0)+1 end
h=h+1
x[g]=1 end end
if#q>0 then
return{-2,q,h}end
if a.validateOnly or h==0 then
return x end
if a.packed and h<#a.items then
return{-1}end
if#a.items==1 and next(D)and not(redis.acl_check_cmd('HDEL',c,'x')and redis.acl_check_cmd('ZREM',j,'x'))then
return redis.error_reply'NOPERM history cleanup permissions required'end
if#a.items==1 then
local a=au(false,a.ttl)if a then
return a end end
local q=redis.pcall('HINCRBY',c,'seq',1)if type(q)=='table'then
return q end
as(a.lane,aA or T.update)aw(k,c,j,nil,Z)q=z(q)for a in pairs(D)do
s().forgetHistory(a)end
local z,s,t,u,j,r,B,L,D,M={},{},{},{},{},0,0,a.ttl,p,a.vector and 3 or 2
local F,G,K,y
for f=1,#e do
if x[f]==1 then
local g=e[f]local e,x,J,A,i,k,h=g[1],g[2],g[3],g[4],g[5],g[6],H[f]local d=A or d
if d~=F then
F,G=d,N(d)..':'..q end
local n=k and(a.batch..':'..i)or e
if not k or not z[n]then
s[r+1]=n
s[r+2]=ARGV[M+i]r=r+2
if k then
b('HSET',c,'f:'..n,C[i])z[n]=true end end
local i=g[10]if i==nil then
i=L end
local i,s=i and d+i or false,D and E[f]local r=#h==1 and not k and(not D or s)local o,a=r and string.format('%s%04d',G,f)or q..string.format('%04d',f),not r and{lane=p and not s and a.lane or nil,kind=J,at=A,ex=i,refs=#h,body=n,pos=k,grace=a.grace,enc=g[7]}if r then
local a=B
B=a+2
if i and i~=K then
K,y=i,string.format('%.0f',i)end
t[a+1]=m and m[f]or w(e)t[a+2],u[a+2]=aX(h[1],g,i and y,o,E[f],I[f])u[a+1]='0'if i then
j[#j+1]=y
j[#j+1]=v(h[1],e)end elseif#h==1 then
a.gid=h[1]a.id=e
a.attempt=0
an(v(a.gid,e),a,a,d,o,x)elseif#h<=64 then
aK(e,x,a,h,d,o)else
b('HSET',c,w(e),x,'e:'..e,l(a))for b,b in ipairs(h)do
an(v(b,e),{gid=b,id=e,attempt=0},a,d,o)end end end end
i.bulk('HSET',k,s)i.bulk('HSET',c,t)i.bulk('ZADD',n,u)i.bulk('ZADD',o,j)if A then
A.join()end
if h>1 then
J(h)end
return x end
local e=S or b('HGET',m,'n:'..a.lane..':'..a.name)local x=ae or i.raw or e and b('HGET',m,'g:'..e)if not x then
return r'unknown consumer group'end
local p,L=g~='e:ack'and(i.policy or q(x)),{}local function Q(c,a,b,d)L[b.body]=true
c[#c+1]={l{id=a.id,kind=b.kind,at=b.at,ex=b.ex,body=b.body,pos=b.pos,enc=b.enc,attempt=a.attempt,receipt=a.receipt,due=a.due,reason=a.reason,failed=a.failed,worker=a.worker},d}end
if g=='e:claim'then
local g=redis.acl_check_cmd
if not ae and((p.capacity and not g('HSET',m,'x','x'))or(not(g('HMGET',h,'x')and g('HSET',h,'x','x'))and#aa(a.lane)>0))then
return redis.error_reply'NOPERM quota permissions required'end
if a.ids then
local b=a6(e)if not b then
return-4 end
if b~=a.expected then
return b end end
if a.previous then
local d=a.previous
if string.byte(d,15)==52 and aO(d,e)==1 then
d=nil elseif string.sub(d,15,15)=='8'then
local b=string.sub(d,1,34)local b=aE(e,b,a.whole or 1,tonumber(string.sub(d,35),16),true)if a.whole and b~=a.whole then
return-4 end
if b==0 then
return false end
if b then
d=nil end end
if d then
local a=b('HGET',c,'t:'..d)if not a or string.sub(a,1,#a-37)~=e then
return false end
local b=string.sub(a,-36)local b,c=P(a,b)if not b or b.gid~=e or b.state~='i'or b.receipt~=d or aD(a,b,c,p)then
return false end
a0(a,b,c,d)end end
local g,h=math.min(256,math.max(16,a.limit))if not X then
h=select(2,J(g))end
local j,S=ay(p,x)if not j or a.limit==0 then
return{}end
local A=a.fair and e..'|3|'or G(e,a.scheduled)local F,G='['..A,'['..A..N(d)..'~'if h then
O(g,{A})end
local x=X
if not x and a.limit==1 and a.layout and not a.fair then
x=b('ZRANGEBYLEX',n,F,G,'LIMIT',0,1)if#x==0 then
return{}end end
local j=am or W(a.lane,ad(p,a.limit))if j==0 then
if I and(x or b('ZRANGEBYLEX',n,F,G,'LIMIT',0,1)[1]or(a.fair and b('ZRANGEBYLEX',n,'['..e..'|2|','('..A,'LIMIT',0,1)[1]))then
return ar()end
return{}end
local h,g,m={},0,0
if i.partial then
h,g,m=unpack(i.partial)end
local y,J,E,M=a.seed
local function I()if g==0 then
return y end
if not E then
J,E,M=string.sub(y,1,2),tonumber(string.sub(y,3,8),16),string.sub(y,9)end
return string.format('%s%06x%s',J,(E+g*10368889)%16777216,M)end
local E,N
local y,J,M=false,0,1
local function V(f,e,d,c)if e and not a.decode then
N=true
return nil end
local a=y and y[f]if not a then
local e=d and math.min(#d,c+M-1,c+math.floor((C-m)/math.max(1,J))-1)if e and e>c then
local b=b('HMGET',k,unpack(d,c,e))y=y or{}for a=c,e do
y[d[a]]=b[a-c+1]end
a=y[f]else
a=b('HGET',k,f)end
M=math.min(4,2*M)end
J=math.max(J,a and#a or 0)if not a then
E=true
return nil end
if j>1 then
m=m+R(a,e)if m>C and g>0 then
return nil end end
return a end
local J,M
local function O(c,b)if not J then
J=W(a.lane,ad(p,999999999))end
if b+c<=J then
return true end
local e=true
local function f(a)if not a.capacity then
return true end
local d=H(a)if a.start~=d then
ai(a,d)end
local c=math.min(c,tonumber(a.capacity))if K(a.credit or a.slice or a.capacity,a.used,b+c)-b>=c then
return true end
if not a.slice or a.exhausted or a.drained then
e=false end end
local d,a,g=f(p),ab(a.lane)for a=1,#a do
d=f(q(g[a]))and d end
if d then
J=b+c
return true end
if b==0 and e then
M=c end
return false end
local k=0
local function y(b)if a.fair or not string.find(b,'#',1,true)then
return true end
local a=tonumber(string.match(b,'#(%d+)#'))if not O(a,g+k)then
return false end
k=k+a-1
j=math.min(j,math.max(g+1,J-k))return true end
local function ah(k,r)local j,i=v(e,k),w(k)local f=b('HGET',c,i)if r and f and string.byte(f,44)==33 then
local a=q(string.sub(f,45))if a[6]and a[1]==e and(not a[4]or a[4]>d)then
local b=V(k,a[5])if not b or not y(a[2])then
return false end
h[#h+1]=aV(j,k,r,i,f,a,I(),d+p.ackTimeoutMs,b)g=g+1
return end end
local f,i=P(j,k,f)if f and f.state=='r'and not aD(j,f,i,p)then
local m=not L[i.body]and V(i.body,i.enc)if m==nil or not y(i.kind)then
return false end
b('ZREM',n,a.fair and r or f.key)f.key=nil
f.state='i'f.attempt=f.attempt+1
f.worker=a.worker
f.receipt=I()f.due=d+p.ackTimeoutMs
if f~=i and f.attempt==1 and not i.pos and not i.parent and not f.joint then
h[#h+1]=aU(j,k,e,i,f.receipt,f.due,m)else
local a=l(f)b('HSET',c,aM(j,f),a,'t:'..f.receipt,j)if f==i and not i.pos then
h[#h+1]={a,m}else
Q(h,f,i,m)end
b('ZADD',o,f.due,j)end
g=g+1 end end
if a.fair then
return(function()local x,W,f,Q,k=f(1),f(2),string.sub,string.find,i.moved or b('ZRANGEBYLEX',n,F,G,'LIMIT',0,math.max(256,2*j))if#k>0 then
local a,l,m,d={},{},{},{}for f=1,#k,256 do
local g,h=math.min(#k,f+255),{}for b=f,g do
local a=k[b]h[b-f+1]=string.byte(a,-37)==64 and'P:'..string.sub(a,-37)or w(string.sub(a,-36))end
local b=b('HMGET',c,unpack(h))for j=f,g do
local g,c=k[j],b[j-f+1]local k,n=string.sub(g,-36),string.sub(g,#A+1,-38)if string.byte(g,-37)==64 then
local b=c and u(h[j-f+1],c)if b and b.fair and s().atHead(b,e,g)then
local c=b.sparse and b.groups[e]local g=i.frameEntry(b,e,c and c.last or 0)if c then
c.key=g
af(h[j-f+1],b)end
local b=e..'|'..b.fair.k
if not a[b]then
a[b]=e
a[#a+1]=b
l[b]=tonumber(string.match(g,'(%d+)x%d+:@[^@]*$'))end
d[#d+1]='0'd[#d+1]=g end
c=nil end
local b,f=v(e,k),c and string.byte(c,44)==33 and q(string.sub(c,45))local h,j
if not f and string.byte(g,-37)~=64 then
h,j=P(b,k,c)end
local b,g
if f and f[6]and f[1]==e then
b,g=i.fairParts(f[2])elseif h and j and h.state=='r'then
b,g=i.fairParts(j.kind)end
if b then
local c=e..'|'..g
if not a[c]then
a[c]=e
a[#a+1]=c
l[c]=tonumber(b)end
if string.byte(n,18)==114 then
m[c]=(m[c]or 0)+tonumber(b)end
d[#d+1]='0'd[#d+1]=i.fairEntry(e,b,g,n,k)end end end
i.bulk('ZREM',n,k)i.bulk('ZADD',n,d)i.join(a,l,m)i.clock=nil end
i.clock=i.clock or b('HGET',W,e)local B,X,q,t,Y,F,H,Z,y,K,_=tonumber(i.clock)or 1e12,math.min(j,256)+1,{},1,true,nil,nil,nil,0,1,false
local function ai()if t>#q and Y then
q=b('ZRANGEBYLEX',x,#q>0 and'('..q[#q]or'['..e..'|','('..e..'}','LIMIT',0,X)t,Y,y=1,#q==X,0 end
return q[t]end
local G,k,A,P,aa={},{},0,0
if i.partial then
P,A,aa=i.partial[2],i.partial[4],i.partial[5]end
local ab,R=0,false
local function L(a,b)return a.tag<b.tag or(a.tag==b.tag and(a.turn or 0)<(b.turn or 0))end
local function T(c)local b,d=1,#k
while true do
local a=2*b
if a>d then
break end
if a<d and L(k[a+1],k[a])then
a=a+1 end
if not L(k[a],c)then
break end
k[b]=k[a]b=a end
k[b]=c end
local function as(c)local a=#k+1
while a>1 do
local b=math.floor(a/2)if not L(c,k[b])then
break end
k[a]=k[b]a=b end
k[a]=c end
local function aj(a)local c=a.i+1
if c>a.to then
if not a.want then
a.entry=nil
return end
local d=e..'|2|'..a.key
local b=b('ZRANGEBYLEX',n,a.last and'('..a.last or'['..d..'\001','('..d..'\002','LIMIT',0,a.want)c=1
a.list,a.to=b,#b
a.last=b[a.to]a.want=a.to==a.want and math.min(256,2*a.want)or nil end
a.i=c
a.entry=a.list[c]return a.entry end
local ak,al
local L=false
local function ac(a)if aj(a)then
T(a)else
local b=table.remove(k)if b~=a then
T(b)end end end
local function am(c,b,d)local a=0
for b=b+1,b+d do
a=a+i.memberCost(c,b)end
return a end
local an=tostring(d+p.ackTimeoutMs)local at,ao='",'..an..','..l(a.worker or false),'["'..e..'",'while not L and g<j do
local r,z,ad,ap,ae,af,S,ag={},{},{},{},{},{},{},{}local aq,ar,M
local l,au,T,x=A,g
local U=j-g
while#r<128 and U>0 do
local c
while true do
if ab>=1e3 and not R then
local a,d,g,c={},{},'['..e..'|2|',{}for a,a in ipairs(G)do
d[a.key]=true end
while#a<X do
local b=b('ZRANGEBYLEX',n,g,'('..e..'|3|','LIMIT',0,1)[1]if not b then
break end
local b=f(b,#e+4,Q(b,'\001',1,true)-1)if not d[b]then
a[#a+1]=e..'|'..b end
g='('..e..'|2|'..b..'\002'end
for d,b in ipairs(#a>0 and b('HMGET',W,unpack(a))or a)do
if b and string.byte(b)~=112 then
c[#c+1]=e..'|'..b..f(a[d],#e+2)end end
table.sort(c)q,t,Y,y,R=c,1,false,0,true end
local d,a=ai(),k[1]if not d then
c=a
break end
local h=f(d,#e+2,#e+17)if h~=ak then
ak,al=h,tonumber(h)end
local g=al
if a and a.tag<g then
c=a
break end
local a=t
if t>y and K>1 then
while a<t+K-1 and q[a+1]and f(q[a+1],#e+2,#e+17)==h do
a=a+1 end end
if a>t then
local g,c=2*(a-t+1),e..'|2|'F=b('ZRANGEBYLEX',n,'['..c..f(q[t],#e+18)..'\001','('..c..f(q[a],#e+18)..'\002','LIMIT',0,g)H,Z,y,_={},{},a,false
local d
for a=1,#F do
local b=f(F[a],#c+1,Q(F[a],'\001',1,true)-1)if b==d then
Z[b]=a else
H[b]=a
d=b end end
if#F==g then
while y>=t and not H[f(q[y],#e+18)]do
y=y-1 end
_=d end
K=y==a and math.min(256,4*K)or 1 end
local b,a=f(d,#e+18)local e=t>y
if e or b==_ then
a={member=d,key=b,tag=g,start=g,list=F,i=0,to=0,entry=false,turn=false,unused=0,kept=false,last=false,want=math.min(256,math.ceil(j/#q)+1)}else
a={member=d,key=b,tag=g,start=g,list=F,i=0,to=0,entry=false}end
if not e and H[b]then
a.i,a.to=H[b]-1,Z[b]or H[b]end
if not e and a.want then
a.last=F[a.to]end
G[#G+1]=a
t=t+1
if aj(a)then
if e then
K=a.want and 1 or math.max(4,K)end
local b=aa and aa[b]if b then
a.turn=b end
as(a)if not b then
c=k[1]break end else
ab=ab+1 end end
if not c then
L=true
break end
local o,t=c.entry,#e+#c.key+5
local q=Q(o,':',t+17,true)local d,k
if string.byte(o,-37)==64 then
d,k=string.match(o,'^(%d+)x(%d+)',q+1)d,k=tonumber(d),tonumber(k)local f=k>U or(a.maxCost and l+d>a.maxCost)if not f and(p.capacity or#D>0)then
O(0,l)f=l+d>J end
if f then
if#r==0 then
L=not(function()local k=c.entry
local d=string.sub(k,-37)local l,d=s(),u('P:'..d)if not d or not l.atHead(d,e,k)then
b('ZREM',n,k)ac(c)return true end
local n,f,b=d.sparse and d.groups[e].last or 0,0,0
while f<j-g and n+f<d.n do
local c=i.memberCost(d,n+f+1)if a.maxCost and A+b+c>a.maxCost and A+b>0 then
break end
if(p.capacity or#D>0)and not O(c,A+b)then
break end
f=f+1
b=b+c end
if f==0 or(g>0 and m+d.bytes>C)then
return false end
if not a.decode then
N=true
return false end
local a=l.claimSparse(d,e,p,string.sub(I(),1,14)..'8'..string.sub(I(),16,34),h,f)if not a then
E=true
return false end
local e=d.groups[e]if a>0 then
b=am(d,e.last-a,a)g=g+a
A=A+b
m=m+d.bytes
B=math.max(B,c.tag)c.tag=c.tag+1e3*b end
if e.key then
c.entry=e.key
return a==0 and e.key~=k end
ac(c)return true end)()end
break end
x=x or a4()else
d=tonumber(f(o,q+1,-38))end
if not k and a.maxCost and l+d>a.maxCost and l>0 then
T=true
break end
if not k and(p.capacity or#D>0)and not O(d,l)then
T=true
break end
l=l+d
U=U-(k or 1)local a=#r+1
S[a]=k or false
r[a]=o
z[a]=c
ad[a]=d
ap[a]=c.tag
ae[a]=f(o,t,q-1)local b=f(o,-36)ag[a]=b
if aq==c.list and ar==c.i-1 then
M=M or{}M[a]=true end
aq,ar=c.list,c.i
af[a]=k and'P:@'..b or w(b)c.tag=c.tag+1e3*d
P=P+1
if c.i<c.to or c.want then
c.turn=P end
ac(c)end
if T and#r==0 then
L=true end
local j,t,D={},{},{}local w,O
local k=#r>0 and b('HMGET',c,unpack(af))for c,o in ipairs(r)do
local F,G,i,H=z[c],ad[c],k[c],ag[c]local P,q,k=g,false,G
local l,J
if i and string.byte(i,44)==33 then
l,J=Q(i,ae[c],45,true)end
local y,K
if l and f(i,l-2,l-1)==',"'and f(i,45,44+#ao)==ao then
if f(i,l-14,l-3)==',false,false'then
y,K='false','false'else
y,K=string.match(f(i,math.max(45,l-26),l-3),',([^,]+),(%a+)$')end end
if S[c]then
if not a.decode then
N=true
k,q=0,true else
local l,r,j=I(),f(o,-37),S[c]local l=f(l,1,14)..'8'..f(l,16,34)local f,v,t
if i then
f,v,t=aC(i,o,r,e,p,#h+1,C-m,j,x,l,ae[c])end
if f then
h[#h+1]=f
g=g+j
m=m+t elseif f==false then
k,q=0,true else
local f,c=s(),i and u('P:'..r,i)if not c or c.lane~=a.lane or not f.atHead(c,e,o)then
b('ZREM',n,o)k=0 elseif g>0 and m+c.bytes>C then
k,q=0,true elseif not c.sparse and c.ex and c.ex<=d then
f.expirePacket(c,e)k=0 else
local a=j
if c.sparse then
a=f.claimSparse(c,e,p,l,h,j)elseif not f.claimPacket(c,e,p,l,h,x)then
a=nil end
if a then
if a<j then
k=am(c,c.groups[e].last-a,a)end
g=g+a
m=m+c.bytes else
E=true
k,q=0,true end end end end elseif y and(y=='false'or tonumber(y)>d)then
local b=V(H,K=='true',ag,c)if b then
local d,e,a=v(e,H),I(),#i-J>2 and f(i,J+20)or']'local i,a,k,l=f(i,1,l-3)..',false,"'..e..at..a,#t,#D,#j+1
if M and M[c]and O==c-1 then
w=w or{}w[l]=true end
j[l]=o
O=c
t[a+1]=af[c]t[a+2]=i
t[a+3]='t:'..e
t[a+4]=d
D[k+1]=an
D[k+2]=d
h[#h+1]={f(i,45),b,H}g=g+1 else
q=true end else
q=ah(H,o)==false end
if q then
L=true
for a=c,#r do
z[a].unused=(z[a].unused or 0)+ad[a]z[a].kept=true end
break end
if g>P then
A=A+k
B=math.max(B,ap[c])if k~=G then
F.unused=(F.unused or 0)+G-k end else
if not S[c]then
j[#j+1]=o end
F.unused=(F.unused or 0)+G end end
if x then
a5(x)end
if w and redis.acl_check_cmd('ZREMRANGEBYLEX',n,'-','+')then
local d,c={},1
for a=2,#j+1 do
if not w[a]then
if a-c>3 then
b('ZREMRANGEBYLEX',n,'['..j[c],'['..j[a-1])else
for a=c,a-1 do
d[#d+1]=j[a]end end
c=a end end
j=d end
i.bulk('ZREM',n,j)i.bulk('HSET',c,t)i.bulk('ZADD',o,D)if T and g>au then
L=true end end
local j=R or ai()for a,a in ipairs(G)do
j=j or a.entry or a.kept end
local f,a,c,d,k={},{},{},{},0
local l,n,m
for i,b in ipairs(G)do
local g,h=b.tag-1e3*(b.unused or 0),b.entry or b.kept
if not h or g~=b.start then
if k==i-1 and not R then
k=i else
f[#f+1]=b.member end
if h or(j and g>B)then
if g~=n then
n,m=g,z(g)end
c[#c+1]=e..'|'..b.key
c[#c+1]=(h and''or'p')..m
if h then
a[#a+1]='0'a[#a+1]=e..'|'..m..b.key else
l=l or{}local a
local c,c=math.frexp(g-B)a=l[c]if not a then
a={tag=g,value=m}l[c]=a elseif a.tag<g then
a.tag,a.value=g,m end
a[#a+1]=b.key end else
d[#d+1]=e..'|'..b.key end end end
local m,n
if k>3 and redis.acl_check_cmd('ZREMRANGEBYLEX',x,'-','+')then
m,n=G[1].member,G[k].member else
for a=1,k do
f[#f+1]=G[a].member end end
local k=W
local o=not j and redis.acl_check_cmd('UNLINK',x,k)and not b('ZRANGEBYLEX',x,'-','('..e..'|','LIMIT',0,1)[1]and not b('ZRANGEBYLEX',x,'['..e..'~','+','LIMIT',0,1)[1]if not o then
for b,b in pairs(l or{})do
for c=1,#b,128 do
local c=table.concat(b,'\001',c,math.min(#b,c+127))a[#a+1]='0'a[#a+1]=e..'}'..b.value..(#b>1 and'\001'or'')..c end end
local h,m,n,l,a=j and 128 or 1e3,'['..e..'}','('..e..(j and'}'..string.format('%016.0f',B+1)or'~'),4
repeat
local c=b('ZRANGEBYLEX',x,m,n,'LIMIT',0,l)a=#c==l
for c,c in ipairs(c)do
if h<=0 then
a=true
break end
f[#f+1]=c
local g,f,a=string.sub(c,#e+2,#e+17),string.sub(c,#e+18),1
if string.byte(f)~=1 then
d[#d+1]=e..'|'..f else
local c={}a=0
for b in string.gmatch(string.gsub(f,'\001','\001'..e..'|'),'[^\001]+')do
a=a+1
c[a]=b end
g='p'..g
local b=b('HMGET',k,unpack(c))for a=1,a do
if b[a]and string.byte(b[a])==112 and b[a]<=g then
d[#d+1]=c[a]end end end
h=h-a
m='('..c
l=string.byte(f)==1 and 4 or 128 end until not a or h<=0
if not j and not a then
d[#d+1]=e elseif g>0 then
c[#c+1]=e
c[#c+1]='0000000000000000000000000000000000000000000000000'..string.format('%016.0f',B)..string.sub(i.clock or'',66)end end
if o then
b('UNLINK',x,k)else
if m then
b('ZREMRANGEBYLEX',x,'['..m,'['..n)end
for a=1,#f,1e3 do
b('ZREM',x,unpack(f,a,math.min(#f,a+999)))end
for c=1,#a,1e3 do
b('ZADD',x,unpack(a,c,math.min(#a,c+999)))end
for a=1,#d,1e3 do
b('HDEL',k,unpack(d,a,math.min(#d,a+999)))end
for a=1,#c,1e3 do
b('HSET',k,unpack(c,a,math.min(#c,a+999)))end end
if g>0 then
az(e,p,S,A)elseif M then
return ar(M)elseif N then
return r'compressed events require a decoder'elseif E then
return r'missing event body'end
return h end)()end
local o,f=0,g==0 and a.decode and((t and j>1)or(a.layout and j>=64))and 0 or 1
for q=f,2 do
local k=q==0 and math.ceil(j/64)or(q==2 and g==0)and 64 or j-g
local t=q==1 and g>0 and g>=16*#h and k>=16
if t then
k=math.ceil(k*#h/g)+1 end
local f,i=false,x or b('ZRANGEBYLEX',n,F,G,'LIMIT',0,k)x=nil
if not a.decode then
local c=j-g
for b,h in ipairs(i)do
local i=string.sub(h,-37,-37)=='@'local b
if i then
b=u('P:'..string.sub(h,-37))else
local a=string.sub(h,-36)local a,a=P(v(e,a),a)b=a end
local d=i and s().availableInPacket(b,e)or((not b.ex or b.ex>d)and 1 or 0)if d>0 then
if b.enc then
if g>0 then
f=true
break end
if a.previous then
return{}end
return r'compressed events require a decoder'end
c=c-d
if c<=0 then
break end end end end
if f then
break end
local n,l
if a.decode and#i>1 and#i<=32 and string.byte(i[1],-37)==64 then
n=a3(i,true)if n then
l=a4()end end
for k,i in ipairs(i)do
if g>=j then
break end
if string.sub(i,-37,-37)=='@'then
local q=string.sub(i,-37)local c=al or n and n[k]or b('HGET',c,'P:'..q)al=nil
local b=I()local n=string.sub(b,1,14)..'8'..string.sub(b,16,34)local b,k,r
if c and a.decode and not B then
b,k,r=aC(c,i,q,e,p,#h+1,C-m,j-g,l,n)end
if b==false then
f=true
break end
if b then
h[#h+1]=b
g=g+k
m=m+r else
local k,b=s(),u('P:'..q,c,false,e,a.lane,j-g)if not b or b.lane~=a.lane or not k.atHead(b,e,i)then
f=true
break end
local q=b.schedule or b.times
if not b.sparse and not q and b.ex and b.ex<=d then
local a,a=k.expirePacket(b,e)o=o+math.max(b.n,a or 0)if o>=256 then
break end else
local c,i=j-g,b.bytes
if not i or i>C then
c,i=k.fitPacket(b,e,c,C-m,g==0)end
if not c then
E=true
f=true
break end
if c==0 or(g>0 and m+i>C)then
f=true
break end
local d=not q or(b.latest and b.latest<=d and(not b.ex or b.ex>d))if not b.sparse and d and b.n<=c then
if not k.claimPacket(b,e,p,n,h,l)then
E=true
f=true
break end
g=g+b.n elseif not b.sparse and not q and a.layout and j==a.limit and j>=64 and g>0 then
f=true
break else
local a=k.claimSparse(b,e,p,n,h,c)if not a then
E=true
f=true
break end
if a==0 then
i=0 end
g=g+a end
m=m+i end end elseif ah(string.sub(i,-36),i)==false then
f=true
break end end
if l then
a5(l)end
if g==j or f or#i<k or o>=256 or(q>0 and g>0 and not t)then
break end end
if g>0 then
az(e,p,S,g+k)elseif M then
return ar(M)elseif E and not a.previous and not a.ids then
return r'missing event body'end
return h end
local m
if g~='e:claim'and g~='e:ack'then
function m(d,a,f)if a==nil then
a=b('HGET',c,'e:'..d)end
if a and string.byte(a)==64 then
return s().expiredDelivery(a,e,d)end
return P(v(e,d),d,nil,a,f)end end
if g=='e:retire'then
local c,g,x,A,t,q,B,p=a.job,{},{},{},{},{},{},0
local w=not a.stamp and not a.previewOnly and c.action=='archive'local function C(e,f,i,h,k,m,j)if#g>=c.limit then
return false end
local n=i==aG
local o=(n and'l:'or'e:')..h
local d=A[o]if not d then
local e
local f=0
if not j then
if redis.acl_check_cmd('HSTRLEN',i,h)then
f=b('HSTRLEN',i,h)if p+f>c.budget and#g>0 then
return false end end
e=b('HGET',i,h)if not e then
error'Missing retention payload'end
f=#e end
local b=f
if k and m and not j and string.sub(e,1,7)=='~pqz1:z'then
local c,a='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/',0
for b=21,26 do
local b=string.find(c,string.sub(e,b,b),1,true)if not b or#e<26 then
error'Invalid retention text'end
a=a*64+b-1 end
b=math.max(b,math.floor(a/4)%4294967296)elseif k and not m and not j and string.sub(e,1,8)=='\137PGQ\013\010\026\010'then
local c,d,e,a=string.byte(e,11,14)if not a then
error'Invalid retention payload'end
b=math.max(b,((c*256+d)*256+e)*256+a)end
if p+b>c.budget and#g>0 then
return false end
if a.memory and k and f+b+4194304>a.memory then
error'Decoded record exceeds archive memory budget'end
p=p+b
d=#q+1
q[d]={not j and h or false,f,n}A[o]=d
if c.action=='archive'then
local c=redis.sha1hex(e or'')B[d]={f,c,b}t[#t+1]=c
if w and a.stream and p>4194304 then
w=false
x={}end
if w then
x[d]=e or''end end end
local b=c.kind=='group'and e[4]if b and(not q[d][4]or b<q[d][4])then
q[d][4]=b end
local b=l(e)g[#g+1]={b,d,a.sourceIndex}if c.action=='archive'then
t[#t+1]=redis.sha1hex(f..b..':'..d)end
return true end
local function A()if#g==0 then
return 0 end
if c.action=='discard'then
return end
if c.action~='archive'then
return 0 end
if a.collect and#g<c.limit and p<c.budget then
return-1 end
local e=redis.sha1hex(table.concat(t))if not a.stamp then
if a.stream and not a.previewOnly and not w then
c.chunks=q
c.stamp=e
b('HSET',h,'#lease:'..c.id,l(c))end
return{e,g,x,p,B}end
if e~=a.stamp then
return 0 end
local e=redis.acl_check_cmd
if not e('HSET',h,'x','x')then
error'Retention policy update denied'end
if c.duration then
if not a.expires or not a.receipt then
return 0 end
if c.checkpoint then
a.expires=math.max(a.expires,d+c.duration)elseif a.expires<=d then
return 0 end
if not e('ZADD',f(3),a.expires,a.receipt)then
error'Archive expiry update denied'end
b('ZCARD',f(3))end
if c.cleanup and not e('ZREM',f(3),c.cleanup)then
error'Archive cleanup denied'end
if c.cleanup then
b('ZCARD',f(3))end end
local function p()if c.action=='archive'then
if c.duration then
b('ZADD',f(3),a.expires,a.receipt)end
if c.cleanup then
b('ZREM',f(3),c.cleanup)end
if a.archived then
b('ZADD',f(4),d,a.archived)end
a.policy.page=nil
a.policy.pending=nil
b('HSET',h,'#retention:'..c.id,l(a.policy))end
return#g end
local f=redis.acl_check_cmd
if not(aq(f,true)and f('ZREM',y,'x')and f('HGET',k,'x')and f('ZCARD',y))then
return redis.error_reply'NOPERM retention settlement required'end
local f=c.kind=='dlq'local q=f and z(d-c.afterMs)..'~'or'~'b('ZCARD',o)b('ZCARD',j)b('ZCARD',y)b('ZCARD',n)local h={}local function l(e,a,b,g)local c
if a.frame then
a,c=s().archiveExpired(a,e)b.reason=c and'ack_timeout'or'expired'b.attempt=c and 1 or 0
b.worker=c and c.worker end
if not f and a.ex and a.ex<=d then
return false end
return C({e,a.kind,a.at or false,a.ex or false,b and b.attempt or 0,b and b.failed or false,b and b.reason or false,b and b.worker or false,a.enc or false,a.pos or false},g,k,a.body,a.enc)end
local function j(e,j,k)local a=e..'|'local a=b('ZRANGEBYLEX',f and y or n,'['..a,'['..a..q,'LIMIT',0,k)for a,a in ipairs(a)do
if#g>=c.limit then
break end
if not f and string.byte(a,-37)==64 then
local c=string.sub(a,-37)local b,d=u('P:'..c),s()if not b or b.lane~=j or not d.atHead(b,e,a)then
return r'Invalid retention packet'end
local a=d.retirePacket(b,e,function(b,c)return l(b,c,nil,a)end)if a>0 then
h[#h+1]={c,a,e}end
if a==0 or a<b.n-b.groups[e].last then
break end else
local g=string.sub(a,-36)local k=v(e,g)local b,j
if f then
b,j=m(g)else
b,j=P(k,g)end
if not b or not j or b.state~=(f and'x'or'r')or not(b.key==a or(not f and i.queuedAs(b,j,a)))then
return r'Invalid retention delivery'end
if f and b.failed+c.afterMs>d then
break end
if not l(g,j,b,a)then
break end
h[#h+1]={g,nil,e}end end end
if c.sources then
local b=c.limit
for e,d in ipairs(c.sources)do
if#g>=b then
break end
a.sourceIndex=e
c.limit=math.min(b,#g+(d.count or c.perSource))if c.limit>#g then
local a=j(d.gid,d.lane,c.limit-#g)if a then
return a end end end
c.limit=b else
local a=j(e,c.lane,c.limit)if a then
return a end end
local a=A()if a then
return a end
for a,a in ipairs(h)do
local c,d=a[1],a[3]if a[2]then
s().retirePacket(u('P:'..c),d,nil,a[2])else
local e=v(d,c)local a,d
if f then
a,d=m(c)else
a,d=P(e,c)end
if f then
b('ZREM',y,a.key)else
b('ZREM',n,i.readyKeys(a,d))end
aN(e,a,d)end end
return p()end
if g=='e:dead'then
local s,f,o,p,h={},{},0,0,a.keys
if not h then
J(math.max(64,a.limit))local c=e..'|'local d=a.before and'('..c..z(a.before[1])..':'..a.before[2]or'['..c..'~'h=b('ZREVRANGEBYLEX',y,d,'['..c,'LIMIT',0,a.limit)end
local t=#h>1 and redis.acl_check_cmd('HMGET',c,'x')local j,q
for i,n in ipairs(h)do
local r=string.sub(n,-36)local g,d
if t then
if not j or i>q+64 then
local a={}q=i-1
for b=i,math.min(i+63,#h)do
local b=string.sub(h[b],-36)a[#a+1]='e:'..b
a[#a+1]='d:'..v(e,b)end
j=b('HMGET',c,unpack(a))end
local a=(i-q)*2
g,d=m(r,j[a-1],j[a])else
g,d=m(r)end
if g and g.gid==e and g.state=='x'and g.key==n then
local c,e,h=false,0,d.frame and s or L
if not h[d.body]then
if a.peek and(g.bytes or not d.enc)then
e=g.bytes or b('HSTRLEN',k,d.body)else
c=b('HGET',k,d.body)e=R(c,d.enc)end end
o=o+e
local b=o>(a.budget or C)and(a.budget or#f>0)if b and a.peek then
f[#f+1]={n,g.failed,e}end
if b then
break end
if a.peek then
h[d.body]=true
f[#f+1]={n,g.failed,e}elseif d.frame then
local a=d.frame
if c then
local b={}h[d.body]=b
f[#f+1]={l{kind=a.kind,fair=a.fair,at=a.at,ex=a.ex,ttl=a.ttl,bin=a.bin,map=a.map,times=a.times,timeout=a.timeout},c,a.ids,a.schedule or false,b}end
local a=h[d.body]a[#a+1]=p*64+d.slot-1 else
Q(f,g,d,c)end
p=p+1 end end
if a.peek then
return#f>0 and l(f)or'[]'end
return f end
if g=='e:ack'or g=='e:fail'then
local f=i.done or 0
if g=='e:ack'and(#a.ids>1 or t)and#a.ids<=96 and string.byte(a.ids[1],35)==35 then
local b=a6(e,#a.ids==1)if b then
if#a.ids>1 then
J(math.min(#a.ids,128))end
return f+b end end
if#a.ids>1 then
B,_={},0 end
local function h(h)local c=b('HGET',c,'t:'..h)if c and string.sub(c,1,1)=='+'then
if g=='e:ack'and not a.turn and string.sub(c,2,#c-37)==e then
local a=b('ZSCORE',j,string.sub(c,-36))if not a or tonumber(a)>d then
f=f+1 end end elseif c then
local b,i=P(c,string.sub(c,-36))if b and b.gid==e and b.state=='i'and b.receipt==h then
if not p then
p=q(x)end
if not aD(c,b,i,p)then
if g=='e:ack'then
a0(c,b,i,h)else
a2(c,b,i,p,a.reasons and a.reasons[h]or a.reason,d)end
f=f+1 end end end end
local c
for b,b in ipairs(a.ids)do
if string.sub(b,15,15)=='8'then
local d,g=string.sub(b,1,34),string.sub(b,35,35)=='#'and tonumber(string.sub(b,36))if g then
local a=aE(e,d,g,0,a.turn,nil,b)if a then
f=f+a else
for a=1,g do
h(s().ticket(d,a))end end else
c=c or{}local a=c[d]or{}a[#a+1]=tonumber(string.sub(b,35),16)c[d]=a end else
h(b)end end
if c then
for c,b in pairs(c)do
local d=true
for a,b in ipairs(b)do
if b~=a-1 then
d=false
break end end
local a=aE(e,c,#b,0,a.turn,not d and b)if a then
f=f+a else
for a,a in ipairs(b)do
h(s().ticket(c,a+1))end end end end
if B then
a_()J(math.min(#a.ids,128))end
return f end
if ao then
if#a.ids>1 then
B,_={},0 end
local i,f,n=0,{},#a.ids>1 and redis.acl_check_cmd('HMGET',c,'x')local j,k
local function q(k,a)local l,a,h=v(e,k),m(k,a)if not a then
local c=b('HGET',c,w(k))local f=c and s().packetKey(c)if f then
local c=u('P:'..f)local g=c and c.groups[e]local b=g and b('ZSCORE',o,v(c.clock or e,f))if b and tonumber(b)<=d then
s().expirePacket(c,e)a,h=m(k)j=nil end end end
if a then
aD(l,a,h,p)if a.state=='x'and(g=='e:discard'or not h.ex or h.ex>d)then
f[#f+1]=a.key
if g=='e:discard'then
aN(l,a,h)elseif a==h then
a.reason=nil
a.failed=nil
a.worker=nil
a.attempt=0
an(l,a,h,d,'redrive')else
an(l,{id=k,gid=e,attempt=0},h,d,'redrive')end
i=i+1 end end end
local d={}for h,l in ipairs(a.ids)do
if n and(not j or h>k+128)then
local d={}k=h-1
for b=h,math.min(h+127,#a.ids)do
d[#d+1]='e:'..a.ids[b]end
j=b('HMGET',c,unpack(d))end
local a=j and j[h-k]if g=='e:discard'and a and string.byte(a)==64 then
if s().discardExpired(a,e,l,f,d)then
i=i+1 end else
q(l,a)end
if#f==256 then
b('ZREM',y,unpack(f))f={}end
if#d==512 then
b('HDEL',c,unpack(d))d={}end end
if#d>0 then
b('HDEL',c,unpack(d))end
if#f>0 then
b('ZREM',y,unpack(f))end
if B then
a_()end
return i end
return r'unknown event operation'end
local e=w()if a.rev then
if(g=='g:batch'or g=='g:rate')and type(e)=='string'then
return e end
local c
if type(e)=='table'and e.err then
c='!'..e.err else
for c,c in ipairs(a.adjust or{})do
local d,a=c.consumer and m or h,c.key or A(a)local e=q(b('HGET',d,a))s(e,c)b('HSET',d,a,l(e))end
c=tostring(e)end
if a.open and c=='true'then
b('HSET',h,'#applied',a.rev,'#reply',c,'#gate',a.layout,'#done',a.rev)else
b('HSET',h,'#applied',a.rev,'#reply',c)end
return c end
C(k,c,j)if a.leaseClock and type(e)=='table'and#e>0 then
e[#e+1]=d end
return e end)()