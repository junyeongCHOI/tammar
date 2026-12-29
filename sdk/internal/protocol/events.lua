local g,a,b,o,q=ARGV[1],cjson.decode(ARGV[2]),redis.call,cjson.encode,cjson.decode
local aF=b'TIME'local d=aF[1]*1e3+math.floor(aF[2]/1e3)local C,c
if g=='g:maintain'and not a.rev and not a.ticket and not a.blocked and(not a.layout or b('HGET',KEYS[5],'#gate')==a.layout)then
C=b('ZRANGEBYSCORE',KEYS[9],'-inf',d,'LIMIT',0,a.background and 16 or 1)if#C==0 then
return nil end end
local c,k,i,m,j,n,l,y,t,e,e,aG,F,r=unpack(KEYS)local u,s=KEYS[#KEYS-1],KEYS[#KEYS]local z
local p,x=a.dispatch and KEYS[#KEYS-2],false
local au,D
local h,v={}local e
if g=='e:ack'or g=='e:claim'then
e=not a.layout or b('HGET',j,'#gate')==a.layout
if e then
h.gate=a.layout end else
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
local E,g=#B,B[1]local j=g and s(g,15)if A and j==52 then
local h=t('HMGET',c,'t:'..g,'#bin')local j,y,l=h[1],h[2],not h.err and(not h[2]or h[2]=='2')if not j then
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
v=1 end end elseif l and not h.err and not z and b('HGET',n,'n:'..a.lane..':'..a.name)then
v=0 end elseif l and s(j)==43 then
local b=b('HGET',n,'n:'..a.lane..':'..a.name)if b then
local b=not a.turn and f(j,2,-38)==b
local a=b and t('ZSCORE',i,f(j,-36))if type(a)~='table'then
v=b and(not a or tonumber(a)>d)and 1 or 0 end end elseif l and f(j,1,-38)==b('HGET',n,'n:'..a.lane..':'..a.name)then
local l=f(j,-36)local y=y and struct.pack('>I4I2I2I2I6',tonumber(f(l,1,8),16),tonumber(f(l,10,13),16),tonumber(f(l,15,18),16),tonumber(f(l,20,23),16),tonumber(f(l,25),16))or's:'..l
local n=b('HGET',c,y)if n and s(n,44)==33 then
local h,h=r(n,',false,"'..g..'",',45,true)local h=h and tonumber(w(n,'^%d+',h+1))if h and h>d then
local h=s(n,-2)local h,o=h>47 and h<58 and w(n,',(%d+)%]$',-16),b('HLEN',k)if e('HDEL',k)and(not h and e('HDEL',c)or h and e('HSET',c)and e('ZADD',i))and(o>1 or(e('ZCARD',i)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',i)and e('ZREVRANGE',i)))))and type(t('ZREM',m,j))=='number'then
if h then
b('ZADD',i,d+h,l)b('HSET',c,y,f(n,1,43)..g,'t:'..g,'+'..j)else
b('HDEL',c,y,'t:'..g)end
b('HDEL',k,l)x=o<2
v=1 end end elseif n then
h=b('HMGET',c,'d:'..j,'e:'..l)local w,r,u,h=h[1],h[2]if w and r and s(w)==105 and f(w,2,37)==g and tonumber(f(w,38,53))>d then
if s(r)==35 then
u=f(r,3,38)==l and s(r,2)else
h=q(r)u=not h.parent and not h.pos and h.body==l and(h.refs>1 or h.grace==0)and h.refs end end
if u and u>1 and u<=64 then
if e('HSET',c)and e('HDEL',c)and type(t('ZREM',m,j))=='number'then
if h then
h.refs=u-1
r=o(h)else
r='#'..string.char(u-1)..f(r,3)end
b('HSET',c,y,n..g,'t:'..g,'+'..j,'e:'..l,r)b('HDEL',c,'d:'..j)v=1 end elseif u==1 then
local d=b('HLEN',k)if e('HDEL',c)and e('HDEL',k)and(d>1 or(e('ZCARD',i)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',i)and e('ZREVRANGE',i)))))and type(t('ZREM',m,j))=='number'then
local a={y,'e:'..l,'d:'..j,'t:'..g}for b=44,#n,36 do
a[#a+1]='t:'..f(n,b,b+35)end
for d=1,#a,1e3 do
b('HDEL',c,unpack(a,d,math.min(#a,d+999)))end
b('HDEL',k,l)x=d<2
v=1 end end end end else
local A,T,aa,ab=bit.band,bit.bor,bit.lshift,bit.rshift
if j==56 then
local C=t('HGET',n,'n:'..a.lane..':'..a.name)local D,U,M,g=type(C)=='string'and{},{},{},0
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
if b('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,1)[1]then
D=nil else
F=b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,math.min(E,128))end end
if D then
h.gid=C
D[g+1],D[g+2],D[g+3]='#bin','timers','history'local V=t('HMGET',c,unpack(D))if V[g+1]=='2'then
local ad,ac,ae,_,G,u,H,O,n,R,I,N,E,K,z,j,B,P,W='"lane":"'..a.lane..'","refs":','{\n"lane":"'..a.lane..'","refs":','\n"groups":{"'..C..'":{"root":"','"'..C..'":',{},{},{},{},{},{},{},{},0,0,0,0,0,0,0
local J,X,S
local Y,Q={},{}for b=1,g do
local a=V[b]local c=a and Y[a]if not a or s(a)~=64 then
I[#I+1]=b elseif not c then
Y[a]=b
Q[#Q+1]=a elseif type(c)=='table'then
c[#c+1]=b else
Y[a]={c,b}end end
for e=1,#Q,96 do
local l={}for a=1,math.min(#Q-e+1,96)do
l[a]='P:'..Q[e+a-1]end
local g=b('HMGET',c,unpack(l))for m=1,#l do
local i,g,x=Q[e+m-1],g[m]local p=Y[i]local F=type(p)=='number'local Q=F and p or p[1]local v=U[Q]local t,y,L,e=f(v,1,34),f(v,36),s(g or'',1,2)if F and s(v,35)~=35 then
local a=M[t]for b=1,#a==e and e or 1 do
F=F and#a==e and tonumber(f(a[b],35),16)==b-1 end
y=tostring(e)end
local k=(L==126 or L==33)and e and e>0 and e<=64 and 3+(L==33 and 19 or 16)*e
local h=k and F and e==tonumber(y)and r(g,ac,k,true)==k and k+#ac
if h and r(g,'1,\t"n":'..y..',"bytes":',h,true)==h then
local o,a=w(g,'^(%d+),"body":"()',h+16+#y)local c=a and r(g,i,a,true)==a and r(g,',\t"ref":',a+37,true)local b,a
if c then
b,a=w(g,'^,\t"ref":"([@#]%d+)","grace":(%d+),',c)end
local c,h=r(g,ae..t..'","due":',c or#g,true)local k,c=h and w(g,'^(%d+)[,}]',h+1),a~='0'if b and k and tonumber(k)>d and r(g,'\n',h+1,true)==#g-2 and(not c or s(b)==35)and(J==nil or J==c)then
J=c
x=true
z=z+1
O[z]=i
if c then
if a~=X then
X,S=a,string.format('%d',d+a)end
H[B+1]=S
H[B+2]=i
B=B+2
u[j+1]=l[m]u[j+2]='~'..f(g,2,2+16*e)..'{"n":'..y..',"bin":true,"enc":true,"bytes":'..o..','..ad..'0,"body":"'..i..'","ref":"'..b..'","grace":'..a..',"untilMs":'..S..',"groups":{'.._..'"+'..t..'"}}'j=j+2
P=P+e-1 else
R[#R+1]=f(g,3,2+16*e)n[#n+1]=l[m]n[#n+1]='packet-reference:'..b
n[#n+1]=D[Q]end end elseif h then
local b=r(g,',',h,true)local e=b and tonumber(f(g,h,b-1))local a=e and e>1 and r(g,',\n"groups":{',b,true)if a and s(g,a+12)~=10 then
local a,a=r(g,_,a+12,true)local c='{"root":"'..t..'","due":'local i=a and f(g,a+1,a+#c)==c and w(g,'^(%d+)[,}]',a+#c+1)local c=i and tonumber(i)>d and r(g,'\n',a+#c+1,true)if c then
x=true
u[j+1]=l[m]u[j+2]=f(g,1,h-1)..(e-1)..f(g,b,a)..'"+'..t..'"'..f(g,c)j=j+2 end end elseif k and not r(g,'"+'..t,k,true)then
local e,h,w,D=q(f(g,k)),e,{},{}local a,q,v,I=e.bin and e.lane==a.lane and e.groups and e.groups[C],0,0,{}if type(a)~='table'or a.special or(J~=nil and J~=(e.grace>0))or(e.grace>0 and s(e.ref)~=35)or e.separate or e.expired or e.patch or e.clock or e.ttl or e.map or e.times then
a=nil end
if a and not e.sparse then
if a.root~=t or a.due<=d then
a=nil elseif not F or tonumber(y)~=h then
local g={}for d,c in pairs(e.groups)do
local b={last=h,parts={},nt=0}if c=='r'then
if e.fair and(type(e.fair.c)~='number'or e.at and d~=C)then
a=nil
break end
b.last=0
b.key=(e.fair and d..'|2|'..e.fair.k..'\001'..e.order..':'..string.format('%d',e.fair.c*(h-0))..'x'..(h-0)..':'..i or d..(e.at and'|1|'or'|0|')..e.order..':'..i)b.nt=e.ex and h or 0 elseif type(c)=='string'then
b.lo=-1
b.hi=-1
b.parts[1]={first=1,n=h,root=f(c,2)}else
c.first=1
c.n=h
b.parts[1]=c
b.nt=h end
g[d]=b end
e.groups=g
e.sparse=true
e.left=h
a=a and g[C]else
a=nil
x,J=true,e.grace>0
e.groups[C]='+'..t
e.refs=e.refs-1
G[#G+1]=C..':'..i
K=K+1-h
E=E+h
if e.refs==0 then
z=z+1
O[z]=i end
if e.refs>0 or J then
local a=k
if e.refs==0 then
a=3+16*h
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
H[B+2]=i
B=B+2
P=P+h-1 end
u[j+1]=l[m]u[j+2]=(a==k and f(g,1,1)or'~')..f(g,2,a-1)..o(e)j=j+2 else
R[#R+1]=f(g,3,2+16*h)n[#n+1]=l[m]n[#n+1]='packet-reference:'..e.ref
for a,a in pairs(e.groups)do
n[#n+1]='r:'..(type(a)=='table'and a.root or f(a,2))end end end end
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
y=b('HGET',c,'packet-reference:'..e.ref)if not y or#y~=37+32*h or f(y,1,37)~=i then
a=nil end end end
if a then
x,J=true,e.grace>0
local c,x,b={},{},0
for e=1,M and#w or 0 do
local a,d,i=w[e]if F then
d,i=t(a,a)end
if not F or A(p,d)~=0 or A(r,i)~=0 then
local d=a
if L==33 then
d=1+A(s(g,2+16*h+3*a),63)end
b=b+1
x[b]=d
c[b]=f(g,16*d-13,16*d+2)w[b]=a
D[b]=D[e]end end
if b>0 and J then
if e.grace~=X then
X,S=e.grace,string.format('%d',d+e.grace)end
local d,h=string.format(string.rep('%08x-%04x-%04x-%04x-%08x%04x',b),struct.unpack('>'..string.rep('I4I2I2I2I4I2',b),table.concat(c))),'+'..C..':'for b=1,b do
local d,g,f=w[b],f(d,36*b-35,36*b),'~'..f(y,6+32*x[b],37+32*x[b])..D[b]u[j+1]='t:'..D[b]u[j+2]=h..g
j=j+2
if F then
for e,c in pairs(e.groups)do
for b,b in ipairs(c.parts)do
if c~=a and b.first<=d and d<b.first+b.n then
local a=b.root..string.format('%02x',d-b.first)f=f..a
u[j+1]='t:'..a
u[j+2]='+'..e..':'..g
j=j+2
break end end end end
u[j+1]=c[b]u[j+2]=f
j=j+2
H[B+1]=S
H[B+2]=g
B=B+2 end else
for a=1,b do
n[#n+1]=c[a]end end
for a=1,#I do
n[#n+1]=I[a]end
a.lo=T(a.lo or 0,q)a.hi=T(a.hi or 0,v)e.left=e.left-b
if b>0 then
e.lo=T(e.lo or 0,p)e.hi=T(e.hi or 0,r)for a,a in pairs(e.groups)do
local b={}for a,a in ipairs(a.parts)do
local c,d=t(a.first,a.first+a.n-1)if A(e.lo,c)==c and A(e.hi,d)==d then
n[#n+1]='r:'..a.root else
b[#b+1]=a end end
a.parts=b end end
local b=e.ex and a.last<h and h-a.last or 0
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
u[j+1]=l[m]u[j+2]=f(g,1,k-1)..o(e)j=j+2 else
n[#n+1]=l[m]n[#n+1]='packet-reference:'..e.ref
z=z+1
O[z]=i end
if b>0 then
N[#N+1]=d
N[#N+1]=C..':'..i else
G[#G+1]=C..':'..i end
E=E+#w end end
if not x and k and s(v,35)==35 and r(g,_..'"+'..t..'"',k,true)and not r(g,'"sparse":true',k,true)then
local b=w(g,'"untilMs":(%d+)',k)x,h=true,nil
if not a.turn and(not b or tonumber(b)>d)then
W=W+math.min(tonumber(y),e)end end
if not x then
for a,a in ipairs(type(p)=='table'and p or{p})do
I[#I+1]=a end elseif h then
G[#G+1]=C..':'..i
K=K+1-e
E=E+e end end end
if F[1]then
F,Z=L(b,c,i,F,true)end
if F and(E>0 or not I[1])then
local d=z>0 and b('HLEN',k)or 1
if z<d and(E>0 or not F[1])or(e('ZCARD',i)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',i)and e('ZREVRANGE',i))))then
if K~=0 then
u[j+1]='timers'u[j+2]=(V[g+2]or 0)+K
j=j+2 end
if P>0 then
u[j+1]='history'u[j+2]=(V[g+3]or 0)+P end
if(not u[1]or e('HSET',c))and(B==0 or e('ZADD',i))and(z==0 or e('HDEL',k))and(not(n[1]or F[1])or e('HDEL',c))and(not F[1]or(e('ZREM',i)and e('HINCRBY',c)))and(not I[1]or(e('HDEL',c)and e('HDEL',k)and e('ZREM',m)and(e('ZCARD',i)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',i)and e('ZREVRANGE',i))))and e('HSET',c)and e('HINCRBY',c)and e('ZADD',y)and e('ZADD',m)and e('ZADD',i)and e('ZREM',l)and e('ZADD',l)and e('ZREM',i)and(not p or(e('ZADD',p)and e('ZREM',p)and e('ZRANGEBYSCORE',p)))))and(not N[1]or e('ZADD',m))and type(G[1]and t('ZREM',m,unpack(G))or t('HDEL',c,n[1]or'',unpack(n,2)))=='number'then
if not G[1]then
n={}end
for a=1,#u,1e3 do
b('HSET',c,unpack(u,a,math.min(#u,a+999)))end
if N[1]then
b('ZADD',m,unpack(N))end
if B>0 then
for a=1,#H,1e3 do
b('ZADD',i,unpack(H,a,math.min(#H,a+999)))end end
if z>0 then
for a=1,#O,1e3 do
b('HDEL',k,unpack(O,a,math.min(#O,a+999)))end end
x=z>=d or E==0 and F[1]~=nil
if n[1]and x and not I[1]and b('ZCARD',i)==0 and b('ZCARD',l)==0 and b('ZCARD',m)==0 and b('ZCARD',y)==0 then
b('DEL',c)if p then
b('DEL',p)end
x=false elseif n[1]then
local a=table.concat(R)for d=1,#a,8192 do
local a={struct.unpack(string.rep('c16',math.min(512,(#a-d+1)/16)),a,d)}a[#a]=nil
b('HDEL',c,unpack(a))end
for a=1,#n,1e3 do
b('HDEL',c,unpack(n,a,math.min(#n,a+999)))end end
if Z then
Z()end
if I[1]then
a.ids={}for b,b in ipairs(I)do
local b=U[b]for b,b in ipairs(s(b,35)~=35 and M[f(b,1,34)]or{b})do
a.ids[#a.ids+1]=b end end
h.done=E+W else
v=E+W end end end end end end elseif j==52 and E<=1e3 then
z=b('HGET',u,'p')local g=not z and b('HGET',n,'n:'..a.lane..':'..a.name)h.gid=g or nil
local o,N=g and not b('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,1)[1]and b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,math.min(E,128))if o then
local q,z,F,u,j,g=g..':',#g+37,{},{},{},0
for a=1,E do
local a=B[a]if#a==36 and s(a,15)==52 then
g=g+1
F[g]=a
u[g]='t:'..a else
j[#j+1]=a end end
u[g+1]='#bin'local O=t('HMGET',c,unpack(u))local B,H,I,J,n,C=O[g+1]or false,{},{},{},0,{}for c=1,(not B or B=='2')and g or 0 do
local b=O[c]if b and#b==z and r(b,q,1,true)==1 then
local a=f(b,-36)n=n+1
F[n]=F[c]u[n]=u[c]H[n]=b
I[n]=a
J[n]=B and struct.pack('>I4I2I2I2I6',tonumber(f(a,1,8),16),tonumber(f(a,10,13),16),tonumber(f(a,15,18),16),tonumber(f(a,20,23),16),tonumber(f(a,25),16))or's:'..a elseif b and#b==z+1 and not a.turn and r(b,'+'..q,1,true)==1 then
C[#C+1]=f(b,-36)elseif b then
j[#j+1]=F[c]end end
local R,E,K,P,D=n>0 and b('HMGET',c,unpack(J)),' ',-1
local Q,z,G,q,A,M,g={},{},{},{},0,0,0
for a=1,n do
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
j[#j+1]=c end end
local f,n=0,C[1]and t('ZMSCORE',i,unpack(C))or C
for a=1,n.err and 0 or#C do
if not n[a]or tonumber(n[a])>d then
f=f+1 end end
if not O.err and not n.err and(not B or B=='2')and(g>0 or not j[1])then
if o[1]then
o,N=L(b,c,i,o,B)end
local d=b('HLEN',k)if o and(g<d or(e('ZCARD',i)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',i)and e('ZREVRANGE',i)))))and e('HDEL',k)and(A==0 or(e('HSET',c)and e('ZADD',i)))and(not(q[1]or o[1])or e('HDEL',c))and(not o[1]or(e('ZREM',i)and e('HINCRBY',c)))and(not j[1]or(e('HDEL',c)and e('HDEL',k)and e('ZREM',m)and(e('ZCARD',i)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',i)and e('ZREVRANGE',i))))and e('HSET',c)and e('HINCRBY',c)and e('ZADD',y)and e('ZADD',m)and e('ZADD',i)and e('ZREM',l)and e('ZADD',l)and e('ZREM',i)and(not p or(e('ZADD',p)and e('ZREM',p)and e('ZRANGEBYSCORE',p)))))and type(g>0 and t('ZREM',m,unpack(H,1,g))or t('HDEL',c,''))=='number'then
for a=1,#G,1e3 do
b('ZADD',i,unpack(G,a,math.min(#G,a+999)))end
for a=1,#z,1e3 do
b('HSET',c,unpack(z,a,math.min(#z,a+999)))end
for a=1,#q,1e3 do
b('HDEL',c,unpack(q,a,math.min(#q,a+999)))end
if g>0 then
b('HDEL',k,unpack(I,1,g))end
if N then
N()end
x=(g>0 or o[1]~=nil)and g>=d
if j[1]then
a.ids=j
h.done=g+f else
v=g+f end end end end end end elseif g=='e:claim'then
if a.decode and a.limit>0 and not a.previous and not B and not(a.fair and a.coalesced)then
local P,al,ad,Q,A=bit.band,bit.lshift,bit.rshift,a.lane,a.limit
z=b('HGET',u,'p')local g=not z and b('HGET',n,'n:'..Q..':'..a.name)local n=g and b('HGET',n,'g:'..g)h.gid,h.raw=g or nil,n or nil
local F,am=n and r(n,'"capacity":false',1,true)and not r(n,'"paused":true',1,true)and w(n,'"ackTimeoutMs":(%d+)'),A<16 and 16 or A>256 and 256 or A
if n and not F then
local e=q(n)h.policy=e
local f,g=e.capacity,e.used or'0'local e=e.paused or(f and not e.slice and not e.credit and e.start==d-d%(e.seconds*1e3)and(#g>#f or(#g==#f and g>=f)))local c=e and not a.probe and t('HGET',c,'#bin')if e and not a.probe and(not c or c=='2')and not b('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,1)[1]and not b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,1)[1]then
v={}end end
if F then
h.links=b('HGET',j,'l'..Q)or'[]'h.due=h.links=='[]'and b('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,am)or nil
if not h.due or h.due[1]then
F=nil end end
if a.fair then
local C,R=KEYS[15],KEYS[16]if F then
local a='['..g..'|3|'h.moved=b('ZRANGEBYLEX',l,a,a..string.format('%016d',d)..'~','LIMIT',0,math.max(256,2*A))if h.moved[1]then
F=nil end end
local M,G=F and b('HGET',R,g),math.min(A,8)+1
local z=F and b('ZRANGEBYLEX',C,'['..g..'|','('..g..'}','LIMIT',0,G)or{}if F and not z[1]then
local f=t('HGET',c,'#bin')or false
local d,g=(not f or f=='2')and b('EXISTS',C)==0 and b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,am)if d and d[1]then
d,g=L(b,c,i,d,f)end
if d and(not d[1]or(e('HDEL',c)and e('ZREM',i)and e('HINCRBY',c)and(e('ZCARD',i)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',i)and e('ZREVRANGE',i))))))then
if g then
g()end
x=d[1]~=nil
v=a.probe and A>1 and b('ZCARD',l)==0 and-11 or{}end elseif F then
h.clock=M
M=tonumber(M)or 1e12
local au,aG,ae,af,an,S,ag,av,ao,aw,ap,ah,aH,ax,j,J,Z,ay,aI,D,V,ai,B,x,_,aq,az,aJ=g..'|2|',#g+2,#g+18,#g+4,a.maxCost,{},{},{},{},{},{},{},{},{},0,A,0,{},{},1,0,1
local aA,aB
local N,W,aS,aK,ar,H,aj,aL,A,X,I,O,aC,u,E,n,T,U,ak,aT={},1,#z<G and math.ceil(A/#z)or 1,1,false,false,false,false,{},0,0,{},{},{},{},0,0,0
local Y,aD,as=string.format('%d',d+F),a.worker and o(a.worker),a.seed
local aM,aN,aU,aV,aW='",'..Y..','..(aD or'false'),'"'..g..'":"r"','{\n"lane":"'..Q..'","refs":',tonumber(f(as,3,8),16),'t:'..f(as,1,2)..'%06x'..f(as,9)local K,aa
local ab,aO,at,aE='"]',aM..']',' 'local aP,aQ,aR,aF,F,ac=nil,0,0,1,0,0
repeat
local p,i=j+1,{}while J>0 and j-p<255 do
local d=z[D]if not d and G and#z==G then
local a=z[G]G=math.min(J,256)+1
z=b('ZRANGEBYLEX',C,'('..a,'('..g..'}','LIMIT',0,G)D,V=1,0
d=z[1]if not d then
G=nil end end
if d and(D>V or az)then
local a=f(d,aG,ae-1)if a~=aA then
aA,aB=a,tonumber(a)end end
local a,h,e,g,o,q=N[W]if a and(not d or a.tag<aB)then
W=W+1
h,o,q=a.key,a.tag,a.open
B,x=a.list,a.row
e,g=B[x],B[x+1]V=D-1 elseif not d then
aL=true
break else
a=nil
h,o=f(d,ae),aB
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
aq=a>D and 2*(a-D+1)or math.min(j>0 and 256 or 3,math.ceil(aS/aK)+1)B=b('ZRANGEBYLEX',l,'['..au..h..'\001','('..au..d..'\002','LIMIT',0,aq)V,x,ai=a,1,math.min(256,4*ai)local a=B[1]and r(B[1],'\001',1,true)_=a and f(B[1],af,a-1)end
local a=x
while _ and _~=h do
x=x+1
local a=B[x]and r(B[x],'\001',1,true)_=a and f(B[x],af,a-1)end
e=B[x]g=e and B[x+1]if not g and#B==aq and a>1 then
e=nil
V,ai,aJ=D-1,1,true elseif not e then
H=true
break else
D=D+1
if g then
local a=r(g,'\001',1,true)_=f(g,af,a-1)if _==h then
q=#B==aq
if V<D then
ai=1 end else
g=nil end end end end
if e then
local u,n=af+#h,s(e,-37)==64
if K==nil then
K=n and'2'or t('HGET',c,'#bin')or false
if K and K~='2'then
H=true
break end end
local m=f(e,r(e,':',u+18,true)+1,n and-39 or-38)local d,c,k=ay[m],1
if n then
c=aI[m]if not c then
d,c=w(m,'^(%d+)x(%d+)$')d,c=tonumber(d),tonumber(c)ay[m]=d
aI[m]=c end
aK=c elseif not d then
d=tonumber(m)ay[m]=d end
if c>J or an and Z+d>an and(n or Z>0)then
k=n and math.min(c,J)or 0
if an and n then
k=math.min(k,math.max(math.floor((an-Z)*c/d),Z>0 and 0 or 1))end
ar=k<c
if k==0 then
break end
d=d/c*k end
Z=Z+d
J=J-(k or c)j=j+1
local m=f(e,-36)S[j]=e
ag[j]=h
av[j]=d
ao[j]=o
aw[j]=m
if n then
ax[j]=k or c
i[j-p+1]='P:@'..m else
i[j-p+1]=K and struct.pack('>I4I2I2I2I6',tonumber(f(m,1,8),16),tonumber(f(m,10,13),16),tonumber(f(m,15,18),16),tonumber(f(m,20,23),16),tonumber(f(m,25),16))or's:'..m end
if x>1 and B[x-1]==S[j-1]then
aH[j]=true end
if a then
ah[j]=true
if g then
if f(g,1,u)~=f(e,1,u)then
g=nil end elseif q then
local c=J>0 and math.min(256,math.ceil(J/c/math.min(#z,#N-W+2))+1)or 1
local b=b('ZRANGEBYLEX',l,'('..e,'('..au..h..'\002','LIMIT',0,c)g=b[1]a.list=b
a.row=0
a.open=#b==c end elseif g then
a={key=h,list=B,row=x,open=q}end
x=x+1
if a then
ap[j]=a
if g then
a.row=a.row+1
a.tag=o+1e3*d
local b=#N
if b<W or N[b].tag<=a.tag then
N[b+1]=a else
local c=W
while c<b do
local d=math.floor((c+b)/2)if N[d].tag<=a.tag then
c=d+1 else
b=d end end
table.insert(N,c,a)end
ah[-j]=true end end
if ar then
break end end end
if j<p then
break end
local h=#i
if K and not aa then
i[h+1],i[h+2],i[h+3]='#bin','ready','timers'end
local l=t('HMGET',c,unpack(i))if l.err then
H=true
break end
if K and not aa then
aa={l[h+2],l[h+3]}if l[h+1]~='2'then
H=true
break end end
local m={'t:'..as}if j>1 then
for a=1,h do
m[a]=(aV+(p+a-2)*10368889)%16777216 end
m={struct.unpack(string.rep('c38',h),string.format(string.rep(aW,h),unpack(m)))}end
for c=p,j do
local h,B=c-p+1
local i,D,h,C=l[h],i[h],m[h],ax[c]if i and C then
local x,c,m,h=S[c],f(h,3),af+#ag[c],aU
local l,v,j=f(x,-37),s(i,1,2)if(v==126 or v==33)and j and j>0 and j<=64 then
local y=2+16*j
local t,z=y+1+(v==33 and 3*j or 0),f(c,1,14)..'8'..f(c,16,34)local p,F,c
if C==j and f(i,t,t+#h-1)==h then
p,F,c=w(i,'^%d+,\t"n":(%d+),"bytes":(%d+),()',t+#h)end
local m='"body":"'..l..'","order":"'..f(x,m+1,r(x,':',m+18,true)-1)..'"'local h
if c and tonumber(p)==j and f(i,c,c+#m-1)==m then
c=c+#m
local a=v==33 and tonumber((w(i,'^,"latest":(%d+),',c)))h=(v==126 or a and a<=d)and r(i,',\t"ref":',c,true)end
c=h and r(i,',\t"ex":',h+2,true)h=c and r(i,',\n"groups":',c+2,true)local p,c,G,H,m=h and f(i,c+2,h-1)if p then
c,G=w(p,'^"ex":(%w+),"at":(%w+),')end
if c and(c=='false'or tonumber(c)>d)and G=='false'then
H,m=r(i,aN,h+11,true)end
if m then
local a=tonumber(F)if X>0 and a>67108864-I then
aj=true
break end
I=I+a
local a,b='"root":"'..z..'","due":'..Y,f(i,3,y)u[n+1]=D
u[n+2]=f(i,1,2)..b..f(i,y+1,m-3)..'{'..a..(aD and',"worker":'..aD or'')..'}\n'..f(i,m+1)u[n+3]='r:'..z
u[n+4]=l
n=n+4
T=T+1-j
if c=='false'then
U=U+j-1 end
B=j
local c=#A+1
A[c]={'{'..p..','..a..'}',false,false,b,v==33 and f(i,y+1,t-1)}O[#O+1]=l
aC[#O]=c
E[#E+1]=Y
E[#E+1]=g..':'..l elseif r(i,aN,t,true)or s(i,t+1)==34 then
local c=q(f(i,t))local h=c.bin and c.seq and c.lane==Q and c.groups and c.groups[g]if h and c.bytes and(not c.ex or c.ex>d)and(v==126 or c.latest and c.latest<=d)and type(c.fair and c.fair.c)=='number'and not(c.separate or c.expired or c.patch or c.clock or c.ttl or c.map or c.times)then
local q,w=tonumber(Y),not c.sparse and j<=C
if w then
h=h=='r'and(c.fair and g..'|2|'..c.fair.k..'\001'..c.order..':'..string.format('%d',c.fair.c*(j-0))..'x'..(j-0)..':'..l or g..(c.at and'|1|'or'|0|')..c.order..':'..l)==x and{root=z,due=q,worker=a.worker}or nil
c.groups[g]=h elseif not c.sparse then
local e={}for d,b in pairs(c.groups)do
local a={last=j,parts={},nt=0}if b=='r'then
if c.fair and(type(c.fair.c)~='number'or c.at and d~=g)then
h=nil
break end
a.last=0
a.key=(c.fair and d..'|2|'..c.fair.k..'\001'..c.order..':'..string.format('%d',c.fair.c*(j-0))..'x'..(j-0)..':'..l or d..(c.at and'|1|'or'|0|')..c.order..':'..l)a.nt=c.ex and j or 0 elseif type(b)=='string'then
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
local d,r,p,m,D=h and not w and h.last,q
if d then
m=math.min(j,d+C)p=0
if c.ex and m<j then
p=j-m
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
f[e+1]={first=d+1,n=m-d,due=q,root=z,worker=a.worker}p=p+m-d end
local s,q,C,D=h and{bin=true,kind=c.kind,fair=c.fair,at=c.at,ex=c.ex,root=z,due=q,enc=c.enc}if h and d then
s.first,s.count=d+1,m-d end
if h and d and m-d<j then
q=Q..(c.at and'|1|'or'|0|')..'r'..(a.shardIndex or 0)..l..c.seq
s.frame=q
if(a.cache or c.reader)and e('HEXISTS',k)then
C=b('HEXISTS',k,l)==1
if not C then
h=nil end
for a,a in ipairs(a.cache or{})do
D=D or a==q end end end
if h then
if X>0 and c.bytes>67108864-I then
aj=true
break end
I=I+c.bytes
local b,e,k=#A+1,o(s),f(i,3,y)if D then
A[b]={e}elseif C and a.flight and(a.flight==c.reader or(a.window and a.window==c.window))then
A[b]={e,false,false,false,false,l,q}else
A[b]={e,false,false,k,v==33 and f(i,y+1,t-1)}if q and a.flight and c.bytes<=65536 then
c.reader=a.flight
c.window=a.window
A[b][6]=l end
O[#O+1]=l
aC[#O]=b end
B=j
if w then
T=T+1-j
if not c.ex then
U=U+j-1 end else
h.last=m
if m==j then
h.key=nil else
h.key=(c.fair and g..'|2|'..c.fair.k..'\001'..c.order..':'..string.format('%d',c.fair.c*(j-m))..'x'..(j-m)..':'..l or g..(c.at and'|1|'or'|0|')..c.order..':'..l)end
ak,aT=h.key~=x and h.key,h.key==x
T=T+d-m+(h.key and 0 or 1)U=U+p-h.nt+(h.nt>0 and 1 or 0)-1
h.nt=p
B=m-d end
u[n+1]='r:'..z
u[n+2]=l
u[n+3]='P:'..l
u[n+4]=f(i,1,2)..k..f(i,y+1,t-1)..o(c)n=n+4
E[#E+1]=r
E[#E+1]=g..':'..l end end end end elseif i then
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
local a=math.min(j,c+3,c+math.max(0,math.floor((67108864-I)/aF)-1))for b=c+1,K and a or c do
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
local a,b=f(i,1,a-2)..',false,"'..f(h,3)..aO,g..':'..e
u[n+1]=D
u[n+2]=a
u[n+3]=h
u[n+4]=b
E[n/2+1]=Y
E[n/2+2]=b
n=n+4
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
local w,J=b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,am)if w[1]and not H then
w,J=L(b,c,i,w,K)end
M=math.max(M,ao[F])local z,D,q,j,r,o,s,L,x,G,f,B=F<j or ar or H or N[W]or z[D]or(G and#z==G and b('ZRANGEBYLEX',C,'('..z[G],'('..g..'}','LIMIT',0,1)[1]),{},{},{},{},{},0
for b=1,F do
local a=ap[b]if not a or a.last==b then
local c,a=ag[b],ao[b]+1e3*av[b]if a~=L then
L,x=a,string.format('%016.0f',a)G,f=z and a>M and'p'..x,nil end
local d=g..'|'..c
if ah[-b]or ak and b==F then
r[s+1]=d
r[s+2]=x
s=s+2
j[#j+1]='0'j[#j+1]=g..'|'..x..c elseif G then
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
o[#o+1]=d end end end
local x,G
for a=1,ac,ac>3 and ac-1 or 1 do
if not ah[a]then
q[#q+1]=g..'|'..string.format('%016.0f',ao[a])..ag[a]end end
if ac>3 then
x,G=q[1],q[2]q={}end
local B=not z and redis.acl_check_cmd('UNLINK',C,R)and not b('ZRANGEBYLEX',C,'-','('..g..'|','LIMIT',0,1)[1]and not b('ZRANGEBYLEX',C,'['..g..'~','+','LIMIT',0,1)[1]if not B then
for a,a in pairs(D or{})do
for b=1,#a,128 do
local b=table.concat(a,'\001',b,math.min(#a,b+127))j[#j+1]='0'j[#j+1]=g..'}'..a.value..(#a>1 and'\001'or'')..b end end
local c,i,d,f,a=z and 128 or 1e3,'['..g..'}','('..g..(z and'}'..string.format('%016.0f',M+1)or'~'),4
repeat
local d=b('ZRANGEBYLEX',C,i,d,'LIMIT',0,f)a=#d==f
for d,d in ipairs(d)do
if c<=0 then
a=true
break end
q[#q+1]=d
local h,e,a=string.sub(d,#g+2,#g+17),string.sub(d,#g+18),1
if string.byte(e)~=1 then
o[#o+1]=g..'|'..e else
local c={}a=0
for b in string.gmatch(string.gsub(e,'\001','\001'..g..'|'),'[^\001]+')do
a=a+1
c[a]=b end
h='p'..h
local b=b('HMGET',R,unpack(c))for a=1,a do
if b[a]and string.byte(b[a])==112 and b[a]<=h then
o[#o+1]=c[a]end end end
c=c-a
i='('..d
f=string.byte(e)==1 and 4 or 128 end until not a or c<=0
if not z and not a then
o[#o+1]=g elseif X>0 then
r[#r+1]=g
r[#r+1]='0000000000000000000000000000000000000000000000000'..string.format('%016.0f',M)..string.sub(h.clock or'',66)end end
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
if w and e('HSET',c)and e('ZADD',m)and(not ak or e('ZADD',l))and(not(f[1]and s[1])or e('ZREM',l))and(B or(not x or e('ZREMRANGEBYLEX',C))and(not q[1]or e('ZREM',C))and(not j[1]or e('ZADD',C))and(not o[1]or e('HDEL',R))and e('HSET',R))and(not w[1]or H or(e('HDEL',c)and e('ZREM',i)and e('HINCRBY',c)))and(not H or(e('HDEL',c)and e('HDEL',k)and e('ZREM',m)and(e('ZCARD',i)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',i)and e('ZREVRANGE',i))))and e('HSET',c)and e('HINCRBY',c)and e('ZADD',y)and e('ZADD',m)and e('ZADD',i)and e('ZREM',l)and e('ZADD',l)and e('ZREM',i)and(not p or(e('ZADD',p)and e('ZREM',p)and e('ZRANGEBYSCORE',p)))))and type(f[1]and t('ZREMRANGEBYLEX',l,'['..S[f[1]],'['..S[f[2]])or t('ZREM',l,unpack(s)))=='number'then
for a=3,#f,2 do
b('ZREMRANGEBYLEX',l,'['..S[f[a]],'['..S[f[a+1]])end
if f[1]and s[1]then
b('ZREM',l,unpack(s))end
if aa then
if T~=0 then
u[n+1]='ready'u[n+2]=(aa[1]or 0)+T
n=n+2 end
if U~=0 then
u[n+1]='timers'u[n+2]=(aa[2]or 0)+U end end
for a=1,#u,1e3 do
b('HSET',c,unpack(u,a,math.min(#u,a+999)))end
for a=1,#E,1e3 do
b('ZADD',m,unpack(E,a,math.min(#E,a+999)))end
if ak then
b('ZADD',l,0,ak)end
if B then
b('UNLINK',C,R)else
if x then
b('ZREMRANGEBYLEX',C,'['..x,'['..G)end
for a=1,#q,1e3 do
b('ZREM',C,unpack(q,a,math.min(#q,a+999)))end
for a=1,#j,1e3 do
b('ZADD',C,unpack(j,a,math.min(#j,a+999)))end
for a=1,#o,1e3 do
b('HDEL',R,unpack(o,a,math.min(#o,a+999)))end
for a=1,#r,1e3 do
b('HSET',R,unpack(r,a,math.min(#r,a+999)))end end
if H then
local c,a={},0
for b=1,F do
c[ag[b]]=b
a=a+av[b]end
h.partial,h.old,h.layout={A,X,I,a,c},w,K
h.tried,h.clock=true,nil else
if J then
J()end
v=A
if a.leaseClock then
A[#A+1]=d end end end end end else
local ae=a.scheduled
if F then
local T=g..(ae and'|1|'or'|0|')local _,af,C,R='['..T,'['..T..string.format('%016d',d)..'~',b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,am)local B,u,I,K,aa,X,z,D,n,M,N,G,Y,U,ab,ag,S,j,O,V,ac={},0,0,{},{},{},{},{},0,0,0,string.format('%d',d+F),a.worker and o(a.worker),a.seed,'{\n"lane":"'..Q..'","refs":','"'..g..'":"r"','["'..g..'",','2'local J,H,Z,ah=false,false
local W=A>1 and math.ceil(A/64)or 1
local E=b('ZRANGEBYLEX',l,_,af,'LIMIT',0,W)if E[1]and s(E[1],-37)~=64 then
if A==1 or f(E[1],-42,-38)=='retry'then
H=true
local y=E[1]local h=f(y,-36)local n=f(y,-42,-38)~='retry'and t('HMGET',c,'#bin','s:'..h)if n and not n.err then
j,O=n[1]or false,true end
if O and(not j or j=='2')then
local A=j and struct.pack('>I4I2I2I2I6',tonumber(f(h,1,8),16),tonumber(f(h,10,13),16),tonumber(f(h,15,18),16),tonumber(f(h,20,23),16),tonumber(f(h,25),16))or's:'..h
local n,p=j and b('HGET',c,A)or n[2],U
if n then
local z,u,x,B=g..':'..h
if s(n,44)==33 then
local a,c=r(n,',"'..f(y,#T+1,-38)..'"',45,true)local a=a and f(n,45,a-1)if a and f(a,1,#S)==S and not r(a,'#',1,true)then
local b='false'x='false'if f(a,-12)~=',false,false'then
b,x=w(a,',([^,]+),(%a+)$')end
if x and(b=='false'or(tonumber(b)or 0)>d)then
u=a..',false,"'..p..'",'..G..','..(Y or'false')..(#n-c>2 and f(n,c+19)or']')end end else
local b=b('HMGET',c,'d:'..z,'e:'..h)local a=b[2]if a and b[1]=='r'..f(y,#g+2,-38)then
B=true
if s(a)==35 then
local b
b,x=w(a,',([^,]+),(%a+)%]$',-24)if x and f(a,3,38)==h and not r(a,'#',40,true)and(b=='false'or(tonumber(b)or 0)>d)then
u=S..f(a,40,-2)..',false,"'..p..'",'..G..']'end else
a=q(a)if not a.pos and not a.parent and a.body==h and not r(a.kind,'#',1,true)and(not a.ex or a.ex>d)then
x=a.enc and'true'u=o{g,a.kind,a.at,a.ex,a.enc or false,false,p,d+F}end end end end
local g=u and b('HGET',k,h)if C[1]then
C,R=L(b,c,i,C,j)end
if g and C and e('HSET',c)and e('ZADD',m)and(not C[1]or(e('HDEL',c)and e('ZREM',i)and e('HINCRBY',c)))and type(t('ZREM',l,y))=='number'then
if B then
b('HSET',c,'d:'..z,'i'..p..'000'..G..(a.worker or''),'t:'..p,z)else
b('HSET',c,A,f(n,1,44)..u,'t:'..p,z)end
b('ZADD',m,G,z)if R then
R()end
v={{u,g,h}}if a.leaseClock then
v[2]=d end end end end else
j,O=b('HGET',c,'#bin')or false,true
W=math.min(256,A)E=nil end end
while not J and not H do
E=E or b('ZRANGEBYLEX',l,_,af,'LIMIT',0,W)local h,l=#E,{}if h==0 then
if not O then
j,O=t('HGET',c,'#bin')or false,true
H=j and j~='2'end
J=true
break end
for b=1,h do
local a=E[b]if s(a,-37)==64 then
l[b]='P:'..f(a,-37)else
local a=f(a,-36)l[b]=j and struct.pack('>I4I2I2I2I6',tonumber(f(a,1,8),16),tonumber(f(a,10,13),16),tonumber(f(a,15,18),16),tonumber(f(a,20,23),16),tonumber(f(a,25),16))or's:'..a end end
if not V then
l[h+1],l[h+2],l[h+3]='#bin','ready','timers'end
local i=t('HMGET',c,unpack(l))if i.err then
H=true
break end
if not V then
V={i[h+2],i[h+3]}H=j~=(i[h+1]or false)j,O=i[h+1]or false,true
if H then
break end end
local x={}for j=1,h do
local p,i,L,C=E[j],i[j],l[j]local m=U
if u>0 then
ac=ac or tonumber(f(U,3,8),16)m=string.format('%s%06x%s',f(U,1,2),(ac+u*10368889)%16777216,f(U,9))end
if i and s(p,-37)==64 then
local l,t,j=f(p,-37),s(i,1,2)if(t==126 or t==33)and j and j>0 and j<=64 then
local v=2+16*j
local x,y=v+1+(t==33 and 3*j or 0),f(m,1,14)..'8'..f(m,16,34)local E,F,c
if j<=A-u and f(i,x,x+#ab-1)==ab then
E,F,c=w(i,'^%d+,\t"n":(%d+),"bytes":(%d+),()',x+#ab)end
local m='"body":"'..l..'","order":"'..f(p,#T+1,-39)..'"'local h
if c and tonumber(E)==j and f(i,c,c+#m-1)==m then
c=c+#m
local a=t==33 and tonumber((w(i,'^,"latest":(%d+),',c)))h=(t==126 or a and a<=d)and r(i,',\t"ref":',c,true)end
c=h and r(i,',\t"ex":',h+2,true)h=c and r(i,',\n"groups":',c+2,true)local E,c,H,O,m=h and f(i,c+2,h-1)if E then
c,H=w(E,'^"ex":(%w+),"at":(%w+),')end
if c and(c=='false'or tonumber(c)>d)and(H=='false')~=ae then
O,m=r(i,ag,h+11,true)end
if m then
local a=tonumber(F)if u>0 and a>67108864-I then
J=true
break end
I=I+a
local a,b='"root":"'..y..'","due":'..G,f(i,3,v)z[n+1]=L
z[n+2]=f(i,1,2)..b..f(i,v+1,m-3)..'{'..a..(Y and',"worker":'..Y or'')..'}\n'..f(i,m+1)z[n+3]='r:'..y
z[n+4]=l
n=n+4
M=M+1-j
if c=='false'then
N=N+j-1 end
C=j
local c=#B+1
B[c]={'{'..E..','..a..'}',false,false,b,t==33 and f(i,v+1,x-1)}K[#K+1]=l
aa[#K]=c
D[#D+1]=G
D[#D+1]=g..':'..l elseif r(i,ag,x,true)or s(i,x+1)==34 then
local F,c=A-u,q(f(i,x))local h=c.bin and c.seq and c.lane==Q and c.groups and c.groups[g]if h and c.bytes and(not c.ex or c.ex>d)and(t==126 or c.latest and c.latest<=d)and not c.fair and not(c.separate or c.expired or c.patch or c.clock or c.ttl or c.map or c.times)then
local r,E=tonumber(G),not c.sparse and j<=F
if E then
h=h=='r'and(c.fair and g..'|2|'..c.fair.k..'\001'..c.order..':'..string.format('%d',c.fair.c*(j-0))..'x'..(j-0)..':'..l or g..(c.at and'|1|'or'|0|')..c.order..':'..l)==p and{root=y,due=r,worker=a.worker}or nil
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
a.key=(c.fair and d..'|2|'..c.fair.k..'\001'..c.order..':'..string.format('%d',c.fair.c*(j-0))..'x'..(j-0)..':'..l or d..(c.at and'|1|'or'|0|')..c.order..':'..l)a.nt=c.ex and j or 0 elseif type(b)=='string'then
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
local m,w,q,d,A=h and not E and h.last,r
if m then
d=math.min(j,m+F)q=0
if c.ex and d<j then
q=j-d
w=math.min(r,c.ex)end
A=a.limit==1 and c.grace>0 and not h.parts[1]and not h.closed and#G==13 and not next(c.groups,next(c.groups))and(not c.singles or c.owner==a.worker and r>=tonumber(f(c.singles,-13)))if A then
c.singles=(c.singles or'')..string.char(48+m)..y..G
c.owner=a.worker
q=q+#c.singles/48
w=math.min(w,tonumber(f(c.singles,36,48)))end end
if h and m and not A then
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
f[e+1]={first=m+1,n=d-m,due=r,root=y,worker=a.worker}q=q+d-m end
local A,r,F,G=h and{bin=true,kind=c.kind,fair=c.fair,at=c.at,ex=c.ex,root=y,due=r,enc=c.enc}if h and m then
A.first,A.count=m+1,d-m end
if h and m and d-m<j then
r=Q..(c.at and'|1|'or'|0|')..'r'..(a.shardIndex or 0)..l..c.seq
A.frame=r
if(a.cache or c.reader)and e('HEXISTS',k)then
F=b('HEXISTS',k,l)==1
if not F then
h=nil end
for a,a in ipairs(a.cache or{})do
G=G or a==r end end end
if h then
if u>0 and c.bytes>67108864-I then
J=true
break end
I=I+c.bytes
local b,e,k=#B+1,o(A),f(i,3,v)if G then
B[b]={e}elseif F and a.flight and(a.flight==c.reader or(a.window and a.window==c.window))then
B[b]={e,false,false,false,false,l,r}else
B[b]={e,false,false,k,t==33 and f(i,v+1,x-1)}if r and a.flight and c.bytes<=65536 then
c.reader=a.flight
c.window=a.window
B[b][6]=l end
K[#K+1]=l
aa[#K]=b end
C=j
if E then
M=M+1-j
if not c.ex then
N=N+j-1 end else
h.last=d
if d==j then
h.key=nil elseif t==33 then
local a,b,d=s(i,v+3*d+1,v+3*d+3)h.key=g..(c.at and'|1|'or'|0|')..string.format('%016d',c.at+1024*a+4*b+ad(d,6))..':'..c.seq..':'..l else
h.key=(c.fair and g..'|2|'..c.fair.k..'\001'..c.order..':'..string.format('%d',c.fair.c*(j-d))..'x'..(j-d)..':'..l or g..(c.at and'|1|'or'|0|')..c.order..':'..l)end
Z,ah=h.key~=p and h.key,h.key==p
M=M+m-d+(h.key and 0 or 1)N=N+q-h.nt+(h.nt>0 and 1 or 0)-1
h.nt=q
C=d-m end
z[n+1]='r:'..y
z[n+2]=l
z[n+3]='P:'..l
z[n+4]=f(i,1,2)..k..f(i,v+1,x-1)..o(c)n=n+4
D[#D+1]=w
D[#D+1]=g..':'..l end end end end elseif i then
local e=f(p,-36)local y,v,t,H=g..':'..e
if s(i,44)==33 then
local a,c=r(i,',"'..f(p,#T+1,-38)..'"',45,true)local a=a and f(i,45,a-1)if a and f(a,1,#S)==S and not r(a,'#',1,true)then
local b='false't='false'if f(a,-12)~=',false,false'then
b,t=w(a,',([^,]+),(%a+)$')end
if t and(b=='false'or(tonumber(b)or 0)>d)then
v=a..',false,"'..m..'",'..G..','..(Y or'false')..(#i-c>2 and f(i,c+19)or']')end end else
local b=b('HMGET',c,'d:'..y,'e:'..e)local a=b[2]if a and b[1]=='r'..f(p,#g+2,-38)then
H=true
if s(a)==35 then
local b
b,t=w(a,',([^,]+),(%a+)%]$',-24)if t and f(a,3,38)==e and not r(a,'#',40,true)and(b=='false'or(tonumber(b)or 0)>d)then
v=S..f(a,40,-2)..',false,"'..m..'",'..G..']'end else
a=q(a)if not a.pos and not a.parent and a.body==e and not r(a.kind,'#',1,true)and(not a.ex or a.ex>d)then
t=a.enc and'true'v=o{g,a.kind,a.at,a.ex,a.enc or false,false,m,d+F}end end end end
if v then
if x[j]==nil then
local a={e}for b=j+1,math.min(h,j+3,j+A-u-1)do
if s(E[b],-37)==64 then
break end
a[#a+1]=f(E[b],-36)end
if a[2]then
local b=b('HMGET',k,unpack(a))for a=1,#a do
x[j+a-1]=b[a]end else
x[j]=b('HGET',k,e)end end
local b=x[j]if b and A>1 then
local a=#b
if t=='true'then
local b,c,d,e=s(b,11,14)a=math.max(a,((b*256+c)*256+d)*256+e)end
I=I+a
if u>0 and I>67108864 then
J=true
break end end
if b then
if H then
z[n+1]='d:'..y
z[n+2]='i'..m..'000'..G..(a.worker or'')else
z[n+1]=l[j]z[n+2]=f(i,1,44)..v end
z[n+3]='t:'..m
z[n+4]=y
n=n+4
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
if h<W then
J=true end
if not J and not H then
_,E='('..E[h]W=u<16*#B and math.min(256,A-u)or math.ceil((A-u)*#B/u)+1 end end
local f=false
if K[1]then
local b=b('HMGET',k,unpack(K))for a=1,#K do
if b[a]then
B[aa[a]][2]=b[a]else
f=true end end end
if v then elseif f or u==0 and H then
h.page=not f and not C[1]and A==1 and E
if O then
h.layout=j end
h.old,h.tried=C,not f else
if C[1]and not H then
C,R=L(b,c,i,C,j)end
if C and(u==0 or(e('HSET',c)and e('ZADD',m)))and(not C[1]or H or(e('HDEL',c)and e('ZREM',i)and e('HINCRBY',c)))and(not H or(e('HDEL',c)and e('HDEL',k)and e('ZREM',m)and(e('ZCARD',i)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',i)and e('ZREVRANGE',i))))and e('HSET',c)and e('HINCRBY',c)and e('ZADD',y)and e('ZADD',m)and e('ZADD',i)and e('ZREM',l)and e('ZADD',l)and e('ZREM',i)and(not p or(e('ZADD',p)and e('ZREM',p)and e('ZRANGEBYSCORE',p)))))and(u>0 or not C[1]or(e('ZCARD',i)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',i)and e('ZREVRANGE',i)))))and(not Z or e('ZADD',l))and(u==0 or type(X[1]and t('ZREM',l,unpack(X))or t('HDEL',c,''))=='number')then
if u>0 then
if M~=0 then
z[n+1]='ready'z[n+2]=(V[1]or 0)+M
n=n+2 end
if N~=0 then
z[n+1]='timers'z[n+2]=(V[2]or 0)+N end
for a=1,#z,1e3 do
b('HSET',c,unpack(z,a,math.min(#z,a+999)))end
for a=1,#D,1e3 do
b('ZADD',m,unpack(D,a,math.min(#D,a+999)))end
if Z then
b('ZADD',l,0,Z)end end
if H then
h.partial,h.old,h.layout={B,u,I},C,j
h.tried=true else
if R then
R()end
v=B
if u==0 then
x=C[1]~=nil
if a.probe and A>1 and b('ZCARD',l)==0 then
v=-11 end elseif a.leaseClock then
B[#B+1]=d end end end end end end end elseif g=='e:pack'then
local J,A,B,K=t('HLEN',k),a.frames,a.vector,a.fair
if J==0 then
z=b('HGET',u,'p')elseif type(J)=='number'then
z=false end
local x=type(J)=='number'and not z and t('HMGET',c,'seq','ready','timers','history','#bin')if x and x.err then
x=nil end
h.bodies,h.counters=x and J,x
local X=x and J==0 and not x[5]and not x[1]and b('HLEN',c)==0
local C=x and(x[1]or X and'0')if C and(X or x[5]=='2')and#C<14 and#(x[2]or'')<14 and#(x[3]or'')<14 and w(C,'^%d+$')and#A<=96 and B<=1e3 and#ARGV[3]==16*B and not r(ARGV[2],'\\',1,true)then
local g
if a.layout then
g=t('HMGET',j,'#gate','#publishEpoch','o'..a.lane,'l'..a.lane)if g[1]~=a.layout or(g[3]~=(g[2]or'0')and(g[4]or'[]')~='[]')then
g=false end else
g=t('HMGET',j,'#policy','o'..a.lane,'l'..a.lane)if g.err or((not g[1]or g[1]~=g[2])and(g[3]or'[]')~='[]')then
g=false end end
if g then
D=a.lane end
local E,M,_=a.digestVector and ARGV[#ARGV-(a.mins and 1 or 0)],a.mins and ARGV[#ARGV],K and#K-#A or 0
local u,P=g and#ARGV==3+#A+_+(M and 1 or 0)+(E and 1 or 0)and(E and#E==32*B or not E and a.grace==0)and(not M or(a.at and#M==3*B and#a.mins==#A and#a.maxes==#A))and type(t('ZCARD',l))=='number',b('HGET',n,'route:'..a.lane)local N=P and w(P,'^%[%["(%d+)"%],%["%*"%]%]$')N=N and{N}local j=P and not N and q(P)if j and not(j[1]and j[2])then
j=false end
local g,z=N,a.kind
if u and not K then
if j then
g={}for b=1,j[3]and#j[1]or 1 do
for a,a in ipairs(j[3]and j[3][b]or j[2])do
if a=='*'or a==z or(f(a,-2)=='.*'and f(z,1,#a-1)==f(a,1,-2))then
if j[3]then
g[#g+1]=j[1][b]else
g=j[1]end
break end end end end
if g and not g[1]then
v,u=0,false end end
u=u and(N or j)and(K or(g[1]and#g<=16))local Q={struct.unpack(string.rep(string.rep('c16',16),math.floor(B/16))..string.rep('c16',B%16),ARGV[3])}Q[B+1]=nil
if u and not a.unique then
local a={}for b=1,B do
local b=Q[b]if a[b]then
u=false
break end
a[b]=true end end
local aa,ab,ae,af,F,R,O,G,n,q,S,T,ac,Y,C,Z,U,V=string.format('%d',C+1),string.format('%016d',C+1),E and'#'or'@','","enc":true,\t"ex":',{},{},{},{},0,1,0,0,{},{},{},{},KEYS[15],KEYS[16]local H,W,D,I,ad
for l=1,u and#A+_ or 0 do
local i,b,v=A[l],K and K[l]local e=i and i[2]or 1
local k,h,c=q+e-1,a.ttl
if e<1 or e>64 or e%1~=0 or k>B then
u=false
break end
if i and i[3]~=nil then
h=i[3]end
if h and(type(h)~='number'or h<1 or h>49999999999999 or h%1~=0)then
u=false
break end
if b then
z,D=b[1],b[4]c=ac[z]if c then
g,H,W=c[1],c[2],c[3]else
g=N
if j then
g={}for b=1,j[3]and#j[1]or 1 do
for a,a in ipairs(j[3]and j[3][b]or j[2])do
if a=='*'or a==z or(f(a,-2)=='.*'and f(z,1,#a-1)==f(a,1,-2))then
if j[3]then
g[#g+1]=j[1][b]else
g=j[1]end
break end end end end end
if not g[1]or#g>16 or b[5]or(not i and g[2])or r(z,'#',1,true)then
u=false
break end elseif M then
D=a.mins[l]else
D=a.at end
if not H or(b and not c)then
W=o(z)H={}for a=1,#g do
H[a]='"'..g[a]..'":"r"'end
H=',\n"groups":{'..table.concat(H,',')..'}}'if b then
ac[z]={g,H,W}end end
if(D or d)~=I then
I=D or d
ad=string.format('%016d',I)end
local j=h and string.format('%d',I+h)if j and I+h<=d then
u=false
break end
local p=string.format('%04d',q)local m,r,c=ad..':'..ab..p,ARGV[3+l],b and b[3]local w=c
local d,t
if i then
d='@'..i[1]local t=ae..aa..p
F[n+1]='packet-reference:'..t
F[n+2]=E and d..f(E,32*q-31,32*k)or d
n=n+3
for a=q,k do
F[n]=Q[a]F[n+1]=t
n=n+2 end
n=n-1
local r,i,x,y,z=#r,s(r,11,14)r=math.max(r,((i*256+x)*256+y)*256+z)local l,i=M and a.maxes[l],''if l then
local a,b,c=s(M,3*k-2,3*k)if l-I~=1024*a+4*b+bit.rshift(c,6)then
u=false
break end
if l~=I then
i=f(M,3*q-2,3*k)end end
if b then
v=',"fair":'..o{k=b[2],c=c}if type(c)=='table'then
local a=0
for b=1,e do
a=a+c[b]end
c=a else
c=c*e end end
F[n+1]='P:'..d
F[n+2]=(i~=''and'!'or'~')..string.char(e)..f(ARGV[3],16*q-15,16*k)..i..'{\n"lane":"'..a.lane..'","refs":'..#g..',\t"n":'..e..',"bytes":'..r..',"body":"'..d..'","order":"'..m..'"'..(i~=''and',"latest":'..string.format('%d',l)or'')..',\t"ref":"'..t..'","grace":'..a.grace..',"due":'..string.format('%d',I)..',"seq":"'..ab..p..af..(j or'false')..',"at":'..(D and string.format('%d',D)or'false')..',"kind":'..W..(v or'')..(i~=''and h and',"ttl":'..h or'')..',"bin":true'..H
n=n+2
S=S+(e-1)*#g
if j then
T=T+(e-1)*#g end
w=c
if c then
c=string.format('%d',c)..'x'..e end else
local e=f(ARGV[3],16*q-15,16*q)local e,f,h,i,k,l=struct.unpack('>I4I2I2I2I4I2',e)d=string.format('%08x-%04x-%04x-%04x-%08x%04x',e,f,h,i,k,l)F[n+1]=Q[q]F[n+2]=b[7]..'!["'..g[1]..'","'..z..'#'..c..'#'..b[2]..'",'..(D or'false')..','..(j or'false')..(b[6]and',true,"'or',false,"')..m..(a.grace>0 and'",false,false,false,'..a.grace..']'or'"]')n=n+2 end
R[2*l-1]=d
R[2*l]=r
for a=1,#g do
local a,e=g[a],#O
if b and not D then
O[e+2]=a..'|2|'..b[2]..'\001'..m..':'..c..':'..d
local b=a..'|'..b[2]if not C[b]then
C[b]=a
C[#C+1]=b
Z[#C]=w end else
O[e+2]=a..(b and'|3|'or D and'|1|'or'|0|')..m..':'..d end
O[e+1]='0'if j then
G[#G+1]=j
G[#G+1]=a..':'..d end end
q=k+1 end
local j,z,g={},{},{}if u and C[1]then
local a=t('HMGET',V,unpack(C))for e=1,a.err and 0 or#C do
local k,h=C[e],a[e]if not h or s(h)==112 then
local d=C[k]local a,c,i=Y[d]if not a then
local b=b('HGET',V,d)local c=tonumber(b)or 1e12
local b=math.max(c,tonumber(string.sub(b or'',-16))or 0)a={clock=c,start=b,next=b}Y[d]=a end
local b=f(k,#d+2)if h then
c=f(h,2)z[#z+1]=d..'}'..c..b
c=tonumber(c)end
local f=a.clock+4e3*Z[e]i=math.min(a.start,f)if c and c>a.clock and c>=i then
i=c else
a.next=math.max(a.next,math.min(a.next+Z[e],f))end
local a=string.format('%016d',i)j[#j+1]='0'j[#j+1]=d..'|'..a..b
g[#g+1]=k
g[#g+1]=a end end
for b,a in pairs(Y)do
g[#g+1]=b
g[#g+1]='0000000000000000000000000000000000000000000000000'..string.format('%016d',a.clock)..'.00000'..string.format('%016d',a.next)end
u=not a.err and(not j[1]or(e('HSET',V)and e('ZADD',U)and e('ZREM',U)))end
u=u and q==B+1
local q=u and b('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,1)[1]local o,C=u and not q and b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,math.min(B,128))or{}if o[1]then
o,C=L(b,c,i,o,true)end
if u and(o and not q or(e('HDEL',c)and e('HDEL',k)and e('ZREM',m)and(e('ZCARD',i)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',i)and e('ZREVRANGE',i))))and e('HSET',c)and e('HINCRBY',c)and e('ZADD',y)and e('ZADD',m)and e('ZADD',i)and e('ZREM',l)and e('ZADD',l)and e('ZREM',i)and(not p or(e('ZADD',p)and e('ZREM',p)and e('ZRANGEBYSCORE',p)))))and e('HSET',c)and e('HSET',k)and e('ZADD',l)and(not G[1]or e('ZADD',m))and(J>0 or(e('PERSIST',c)and e('PERSIST',i)))and(not o or not o[1]or(e('HDEL',c)and e('ZREM',i)and e('HINCRBY',c)))then
local e=t('HSETEX',c,'FNX','FIELDS',n/2,unpack(F))if e==1 then
if J==0 then
b('PERSIST',c)b('PERSIST',i)end
for a=1,#R,1e3 do
b('HSET',k,unpack(R,a,math.min(#R,a+999)))end
for a=1,#O,1e3 do
b('ZADD',l,unpack(O,a,math.min(#O,a+999)))end
for a=1,#G,1e3 do
b('ZADD',m,unpack(G,a,math.min(#G,a+999)))end
for a=1,#z,1e3 do
b('ZREM',U,unpack(z,a,math.min(#z,a+999)))end
for a=1,#j,1e3 do
b('ZADD',U,unpack(j,a,math.min(#j,a+999)))end
for a=1,#g,1e3 do
b('HSET',V,unpack(g,a,math.min(#g,a+999)))end
local a={'seq',aa}if X then
a[3]='#bin'a[4]='2'end
if S>0 then
a[#a+1]='ready'a[#a+1]=(x[2]or 0)+S end
if T>0 then
a[#a+1]='timers'a[#a+1]=(x[3]or 0)+T end
b('HSET',c,unpack(a))if q or not o then
h.published,h.added,h.bodies,h.counters=1,math.min(B,128),nil,nil else
if C then
C()end
v=1 end elseif e==0 then
h.known=true
if K then
v={}elseif E then
local h,j,k,g,e=b('HMGET',c,unpack(Q)),{},{},true,1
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
j[b]='packet-reference:'..a
e=e+A[b][2]end
local h=g and b('HMGET',c,unpack(j))e=1
for a=1,g and#A or 0 do
local b=e+A[a][2]-1
if not h[a]or f(h[a],38)~=f(E,32*e-31,32*b)then
g=false
break end
k[a]='P:'..f(h[a],1,37)e=b+1 end
local c=g and b('HMGET',c,unpack(k))e=1
for l=1,g and#A or 0 do
local c,h=c[l],A[l][2]local j,m=s(c or'',1,2)local j=(j==126 or j==33)and m==h and 3+(j==33 and 19 or 16)*h
if not j or f(c,3,2+16*h)~=f(ARGV[3],16*e-15,16*(e+h-1))or not r(c,'"lane":"'..a.lane..'"',j,true)or r(c,'"sparse":true',j,true)or r(c,'"separate":true',j,true)then
g=false
break end
local a=w(c,'"untilMs":(%d+)',j)if a and(tonumber(a)<=d or tonumber(b('ZSCORE',i,f(k[l],3))or 0)~=tonumber(a))then
g=false
break end
e=e+h end
v=g and 2 or 0 end end end
h.route=P end elseif A then
local x=t('HLEN',k)if x==0 then
z=b('HGET',u,'p')elseif type(x)=='number'then
z=false
h.bodies=x end
local o=a.items[1]if type(x)=='number'and not z and not o[6]and not o[9]and o[10]==nil and not r(ARGV[2],'\\',1,true)then
local g
if a.layout then
g=t('HMGET',j,'#gate','#publishEpoch','o'..a.lane,'l'..a.lane)if g[1]~=a.layout or(g[3]~=(g[2]or'0')and(g[4]or'[]')~='[]')then
g=false end else
g=t('HMGET',j,'#policy','o'..a.lane,'l'..a.lane)if g.err or((not g[1]or g[1]~=g[2])and(g[3]or'[]')~='[]')then
g=false end end
if g then
D=a.lane end
local p,u,y=o[3]if a.fair then
local a=r(p,'#',1,true)u,y=w(p,'^(%d+)#(.+)$',a and a+1 or 1)p=a and f(p,1,a-1)or p end
local z=b('HGET',n,'route:'..a.lane)local n=z and w(z,'^%[%["(%d+)"%],%["%*"%]%]$')n=n and{n}local j=z and not n and q(z)if j and not(j[1]and j[2])then
j=false end
local n=n
if j then
n={}for b=1,j[3]and#j[1]or 1 do
for a,a in ipairs(j[3]and j[3][b]or j[2])do
if a=='*'or a==p or(f(a,-2)=='.*'and f(p,1,#a-1)==f(a,1,-2))then
if j[3]then
n[#n+1]=j[1][b]else
n=j[1]end
break end end end end
local j,q=o[1],o[4]local g=g and n and#n<=64 and t('HMGET',c,'#bin','seq','s:'..j)local p=g and not g.err and(g[1]=='2'and struct.pack('>I4I2I2I2I6',tonumber(f(j,1,8),16),tonumber(f(j,10,13),16),tonumber(f(j,15,18),16),tonumber(f(j,20,23),16),tonumber(f(j,25),16))or not g[1]and's:'..j)local w=p and(g[1]and b('HGET',c,p)or g[3])if w then
local k={}local function a(e,l,a,j)local g,h=f(e,1,43)==j and a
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
if table.concat(a)~=j then
g=nil end end
local a=g and t('ZSCORE',i,g)return g and type(a)~='table'and(not a or tonumber(a)>d)end
h.layout,h.prior=g[1]or false,{w}if a(w,p,j,o[2])then
v={0}end elseif p and not n[1]then
v=redis.error_reply'ERR no subscriber for event type'elseif p and(x>0 or(e('PERSIST',c)and e('PERSIST',i)))and e('HSET',c)and e('HSET',k)and(not a.ttl or(type(t('ZCARD',m))=='number'and e('ZADD',m)))then
local g,D,d=n[1],(g[2]or 0)+1,q or d
local A,h,B,r,E,C,w,d,z=a.ttl and string.format('%d',d+a.ttl),string.format('%016d:%016d0001',d,D),nil,nil,nil,nil,nil,nil,true
if u and not q and not n[2]then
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
if not n[2]and z then
local e=u and(q and g..'|3|'..h..':'..j or g..'|2|'..y..'\001'..h..':'..u..':'..j)or g..(q and'|1|'or'|0|')..h..':'..j
if type(t('ZADD',l,0,e))=='number'then
b('HSET',c,'seq',string.format('%d',D),p,o[2]..'!["'..g..'","'..o[3]..'",'..(q or'false')..','..(A or'false')..(o[7]and',true,"'or',false,"')..h..((a.grace or 0)>0 and'",false,false,false,'..a.grace..']'or'"]'))b('HSET',k,j,ARGV[a.vector and 4 or 3])if A then
b('ZADD',m,A,g..':'..j)end
if x==0 then
b('PERSIST',c)b('PERSIST',i)end
if r then
if C then
b('ZREM',d,C)end
b('ZADD',d,0,g..'|'..r..y)b('HSET',w,g,E,B,r)end
v={1}end end end
h.route=z end else
local A,K=a.rows,a.items
local o=A and a.vector or#K
local g=o<=1e3 and not r(ARGV[2],'\\',1,true)for a=1,g and K and o or 0 do
local a=K[a]if a[6]or a[9]or a[10]~=nil then
g=false
break end end
local G=g and t('HLEN',k)if G==0 then
z=b('HGET',u,'p')elseif type(G)=='number'then
z=false
h.bodies=G end
local C
if type(G)=='number'and not z then
local b
if a.layout then
b=t('HMGET',j,'#gate','#publishEpoch','o'..a.lane,'l'..a.lane)if b[1]~=a.layout or(b[3]~=(b[2]or'0')and(b[4]or'[]')~='[]')then
b=false end else
b=t('HMGET',j,'#policy','o'..a.lane,'l'..a.lane)if b.err or((not b[1]or b[1]~=b[2])and(b[3]or'[]')~='[]')then
b=false end end
if b then
D=a.lane end
C=b and t('HMGET',c,'#bin','seq')end
if C and not C.err and(not C[1]or C[1]=='2')and#(C[2]or'')<14 then
local j=b('HGET',n,'route:'..a.lane)local n=j and w(j,'^%[%["(%d+)"%],%["%*"%]%]$')n=n and{n}local g=j and not n and q(j)if g and not(g[1]and g[2])then
g=false end
local F,D,O,P={},{},KEYS[15],KEYS[16]if A then
F={struct.unpack(string.rep('c36',o),A.ids)}F[o+1]=nil else
for a=1,o do
F[a]=K[a][1]end end
if not C[1]then
D={struct.unpack(string.rep('c38',o),'s:'..table.concat(F,'s:'))}D[o+1]=nil elseif A then
D={struct.unpack(string.rep('c16',o),ARGV[3])}D[o+1]=nil else
for b=1,o do
local a=F[b]D[b]=struct.pack('>I4I2I2I2I6',tonumber(f(a,1,8),16),tonumber(f(a,10,13),16),tonumber(f(a,15,18),16),tonumber(f(a,20,23),16),tonumber(f(a,25),16))end end
local H=b('HMGET',c,unpack(D))h.layout,h.prior,h.route=C[1]or false,H,j
local j=string.format('%d',(C[2]or 0)+1)local W,S,E,I,j,M,N,Q,T,R,U,J,z,x,n,u,q,B,V=string.format(':%016d',j),(a.grace or 0)>0 and'",false,false,false,'..a.grace..']'or'"]',{},{'seq',j},{},{},{},{},{},{},{},{},0,0,n
local X={}local function Y(e,k,a,j)local g,h=f(e,1,43)==j and a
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
if table.concat(a)~=j then
g=nil end end
local a=g and t('ZSCORE',i,g)return g and type(a)~='table'and(not a or tonumber(a)>d)end
if A then
u=A.type
if g then
n={}for b=1,g[3]and#g[1]or 1 do
for a,a in ipairs(g[3]and g[3][b]or g[2])do
if a=='*'or a==u or(f(a,-2)=='.*'and f(u,1,#a-1)==f(a,1,-2))then
if g[3]then
n[#n+1]=g[1][b]else
n=g[1]end
break end end end end
q=n and not n[2]and n[1]if n and not n[1]and not H[1]then
v=redis.error_reply'ERR no subscriber for event type'end
if not q then
j=nil end
local c,g,l,e=A.keys,A.cost,A.costs,A.enc
for a=1,o do
E[a]=a end
local f,m={struct.unpack(string.rep('c4',o),string.format(string.rep('%04d',o),unpack(E)))},{struct.unpack(string.rep('c43',o),A.sigs)}B=a.ttl and string.format('%d',d+a.ttl)local d=string.format('%016d',d)..W
local h,n='",false,'..(B or'false')..',false,"'..d,'",false,'..(B or'false')..',true,"'..d
if type(e)~='table'then
h,e=e and n or h,false end
d='\001'..d
local p,r,s,b=(q or'')..'|2|','!["'..(q or'')..'","'..u..'#'..(g and g..'#'or''),(q or'')..'|',-1
for a=1,j and o or 0 do
if H[a]then
if not Y(H[a],D[a],F[a],m[a])then
j=nil
break end
E[a]=0 else
E[a]=1
b=b+2
local i,c,k,f=F[a],c[a],f[a],b+1
M[b]=i
M[f]=ARGV[3+a]I[b+2]=D[a]j[b]='0'if g then
I[f+2]=m[a]..r..c..(e and e[a]and n or h)..k..S
j[f]=p..c..d..k..':'..g..':'..i else
I[f+2]=m[a]..r..l[a]..'#'..c..(e and e[a]and n or h)..k..S
j[f]=p..c..d..k..':'..l[a]..':'..i end
if not J[c]then
J[c]=true
x=x+1
T[x]=c
Q[x]=s..c
R[x]=g or l[a]end
if B then
N[b]=B
N[f]=q..':'..i end end end
z=(b+1)/2 else
local m,p,h
for b=1,o do
local c,e=F[b],K[b]local i,k,l=e[4]u=e[3]if a.fair then
local a=r(u,'#',1,true)k,l=w(u,'^(%d+)#(.+)$',a and a+1 or 1)u=a and f(u,1,a-1)or u end
if J[c]then
j=nil
break end
J[c]=true
if H[b]then
if not Y(H[b],D[b],c,e[2])then
j=nil
break end
E[b]=0 else
if u~=m then
m=u
if g then
n={}for b=1,g[3]and#g[1]or 1 do
for a,a in ipairs(g[3]and g[3][b]or g[2])do
if a=='*'or a==u or(f(a,-2)=='.*'and f(u,1,#a-1)==f(a,1,-2))then
if g[3]then
n[#n+1]=g[1][b]else
n=g[1]end
break end end end end
if n and not n[1]then
v=redis.error_reply'ERR no subscriber for event type'break end
if not n or n[2]then
j=nil
break end
q=n[1]p='!["'..q..'","'end
if(i or d)~=h then
h=i or d
B=a.ttl and string.format('%d',h+a.ttl)V=V or B and h+a.ttl<=d end
local f=string.format('%016d%s%04d',h,W,b)E[b]=1
z=z+1
local d,a=2*z-1,2*z
M[d]=c
M[a]=ARGV[2+e[5]]I[d+2]=D[b]I[a+2]=e[2]..p..e[3]..'",'..(i or'false')..','..(B or'false')..(e[7]and',true,"'or',false,"')..f..S
j[d]='0'if i or not k then
j[a]=q..(k and'|3|'or i and'|1|'or'|0|')..f..':'..c else
j[a]=q..'|2|'..l..'\001'..f..':'..k..':'..c
local a=q..'|'..l
if not J[a]then
J[a]=true
x=x+1
Q[x]=a
T[x]=l
R[x]=k
U[x]=q end end
if B then
N[d]=B
N[a]=q..':'..c end end end end
local n,o,g={},{},{}if j and v==nil and x>0 then
local d,k,h,a,m,l=t('HMGET',P,unpack(Q)),{}local c=-1
for e=1,d.err and 0 or x do
local j=d[e]if not j or s(j)==112 then
local p,d,i=T[e]if(U[e]or q)~=h then
h=U[e]or q
a=k[h]if not a then
local b=b('HGET',P,h)local c=tonumber(b)or 1e12
local b=math.max(c,tonumber(string.sub(b or'',-16))or 0)a={clock=c,start=b,next=b}k[h]=a end end
if j then
d=f(j,2)o[#o+1]=h..'}'..d..p
d=tonumber(d)end
local b=a.clock+4e3*R[e]i=math.min(a.start,b)if d and d>a.clock and d>=i then
i=d else
a.next=math.max(a.next,math.min(a.next+R[e],b))end
if i~=m then
m,l=i,string.format('%016d',i)end
c=c+2
n[c]='0'n[c+1]=h..'|'..l..p
g[c]=Q[e]g[c+1]=l end end
for b,a in pairs(k)do
c=c+2
g[c]=b
g[c+1]='0000000000000000000000000000000000000000000000000'..string.format('%016d',a.clock)..'.00000'..string.format('%016d',a.next)end
if d.err or(n[1]and not(e('HSET',P)and e('ZADD',O)and e('ZREM',O)))then
j=nil end end
if v==nil and j and z==0 then
v=E elseif v==nil and j and e('HSET',c)and e('HSET',k)and(not a.ttl or e('ZADD',m))and(G>0 or(e('PERSIST',c)and e('PERSIST',i)))then
local f=(z>1 or a.ttl)and b('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,1)[1]local f=z>1 and(V or f)local d,q=z>1 and not f and b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,z)or{}if d[1]then
d,q=L(b,c,i,d,C[1])end
if(not d or d[1])and not(e('HDEL',c)and e('ZREM',i)and e('HINCRBY',c))or(f or not d)and not(e('HDEL',c)and e('HDEL',k)and e('ZREM',m)and(e('ZCARD',i)and e('DEL',c)and(not p or e('DEL',p))and(a.persist or(e('PEXPIREAT',c)and e('PEXPIREAT',i)and e('ZREVRANGE',i))))and e('HSET',c)and e('HINCRBY',c)and e('ZADD',y)and e('ZADD',m)and e('ZADD',i)and e('ZREM',l)and e('ZADD',l)and e('ZREM',i)and(not p or(e('ZADD',p)and e('ZREM',p)and e('ZRANGEBYSCORE',p))))then
j=nil end
if j and type(t('ZADD',l,unpack(j)))=='number'then
b('HSET',c,unpack(I))b('HSET',k,unpack(M))if B then
b('ZADD',m,unpack(N))end
if G==0 then
b('PERSIST',c)b('PERSIST',i)end
for a=1,#o,1e3 do
b('ZREM',O,unpack(o,a,math.min(#o,a+999)))end
for a=1,#n,1e3 do
b('ZADD',O,unpack(n,a,math.min(#n,a+999)))end
for a=1,#g,1e3 do
b('HSET',P,unpack(g,a,math.min(#g,a+999)))end
if f or not d then
h.published,h.added,h.bodies=E,z,nil else
if q then
q()end
v=E end end end end end
if v~=nil and not x then
return v end end
if v==nil and g~='e:publish'and g~='e:pack'and g~='l:put'and g~='e:restore'and g~='e:prime'then
redis.pcall('HDEL',c,'')end
local function U(b)return ARGV[(a.vector and 3 or 2)+b]end
local function f(a)return KEYS[14+a]end
return(function()local function av(c,d,e,a,f)if(f or b('HLEN',c))>0 then
return end
b('PERSIST',d)b('PERSIST',e)if a then
b('PERSIST',a)end end
local function B(e,f,d,c)if not x or b('HLEN',e)>0 then
return end
if e==k then
if redis.pcall('ZCARD',l)~=0 or redis.pcall('ZCARD',m)~=0 or redis.pcall('ZCARD',y)~=0 then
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
B(k,c,i)return v end
if a.rows then
a.items={struct.unpack(string.rep('c36',#a.rows.keys),a.rows.ids)}a.items[#a.rows.keys+1]=nil end
local J=g=='e:publish'and#a.items==1
function h.rawId(a)local b=string.sub
return struct.pack('>I4I2I2I2I6',tonumber(b(a,1,8),16),tonumber(b(a,10,13),16),tonumber(b(a,15,18),16),tonumber(b(a,20,23),16),tonumber(b(a,25),16))end
local T,aO=h
if not J or p then
function h.canRelease(b)return b('HDEL',c,'x')and b('HDEL',k,'x')and b('ZREM',m,'x')and b('HLEN',k)and b('ZCARD',i)and b('DEL',c)and(a.persist or(b('PEXPIREAT',c,d)and b('PEXPIREAT',i,d)and b('ZREVRANGE',i,0,0)))end
function h.canSettle(a,b)return h.canRelease(a)and a('HGET',c,'x')and a('HGET',n,'x')and a('HSET',c,'x','x')and a('HINCRBY',c,'x',1)and a('ZADD',y,0,'x')and a('ZADD',m,0,'x')and a('ZADD',i,0,'x')and a('ZREM',l,'x')and a('ZADD',l,0,'x')and(not b or(a('ZREM',i,'x')and a('ZRANGEBYSCORE',m,'-inf',d)and a('ZRANGEBYSCORE',i,'-inf',d)))end
if p then
function h.canDispatch(a)return a('ZADD',p,0,'x')and a('ZREM',p,'x')and a('ZRANGEBYSCORE',p,'-inf',d)and a('DEL',p)end end
if g=='e:stats'then
function h.stats()local function a(a,d)return b('ZCARD',a)+tonumber(b('HGET',c,d)or 0)end
return o{ready=a(l,'ready'),dead=b('ZCARD',y),bodies=b('HLEN',k),history=a(i,'history'),timers=a(m,'timers'),legacyBodies=b('HLEN',aG),legacyHistory=b('ZCARD',F)}end end
local e=g=='e:claim'and a.limit>1 and not a.previous and not a.ids and redis.pcall('ZCARD',l)==0 and(not a.fair or b('EXISTS',f(1))==0)if(e or g=='e:stats'or g=='e:sweep')and not a.rev and not a.ticket and not a.blocked and not a.coalesced and(not a.layout or b('HGET',j,'#gate')==a.layout)then
z=b('HGET',u,'p')local e,c=redis.acl_check_cmd,not z and redis.pcall('HGET',c,'#bin')if not z and type(c)~='table'and(not p or h.canDispatch(e))then
if c and c~='2'then
return redis.error_reply'ERR unsupported ID layout'end
if g=='e:stats'then
return h.stats()end
local c=redis.pcall('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,1)if not c.err and not c[1]then
c=redis.pcall('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,1)end
if g=='e:sweep'and not c.err and not c[1]then
return 0 end
if g=='e:claim'and not c.err and not c[1]and h.canSettle(e,true)then
if e('HGET',j,'x')and e('HGET',k,'x')and e('ZRANGEBYLEX',l,'-','+')and e('HMGET',j,'x')and e('HSET',j,'x','x')and e('HSET',n,'x','x')then
local c=b('HGET',n,'n:'..a.lane..':'..a.name)if not c or not b('HGET',n,'g:'..c)then
return redis.error_reply'ERR unknown consumer group'end
return a.probe and-11 or{}end end end end
function T.drop(a,f,d,g,e)local a={f,'e:'..a}if e then
a[3]='d:'..g
a[4]='t:'..e end
for b=44,#d,36 do
a[#a+1]='t:'..string.sub(d,b,b+35)end
for d=1,#a,512 do
b('HDEL',c,unpack(a,d,math.min(#a,d+511)))end end
function T.shared(a,d,e,f,g,h)b('HSET',c,f,g,'t:'..h,'+'..a,'e:'..d,e)b('HDEL',c,'d:'..a)b('ZREM',m,a)end
function T.single(e,f,g,j,a,h)if h>0 then
b('ZADD',i,d+h,f)b('HSET',c,g,j..a,'t:'..a,'+'..e)else
b('HDEL',c,g,'t:'..a)end
b('ZREM',m,e)b('HDEL',k,f)x=true end
function aO(j,p)local l=redis.acl_check_cmd
if not l('HMGET',c,'x')then
return end
local e,g=unpack(b('HMGET',c,'t:'..j,'#bin'))if e and(not g or g=='2')and string.byte(e)~=43 and string.sub(e,1,#e-37)==(p or b('HGET',n,'n:'..a.lane..':'..a.name))then
local f=string.sub(e,-36)local n=g and h.rawId(f)or's:'..f
local a=b('HMGET',c,'d:'..e,'e:'..f,n)local g=a[1]if not g and not a[2]and a[3]and string.byte(a[3],44)==33 then
local b=q(string.sub(a[3],45))if b[6]or b[7]~=j or b[8]<=d or b[1]..':'..f~=e then
return end
local b=b[10]or 0
if not p and(not h.canRelease(l)or(b>0 and not(l('HSET',c,'x','x')and l('ZADD',i,0,'x'))))then
return redis.error_reply'NOPERM delivery permissions required'end
T.single(e,f,n,string.sub(a[3],1,43),j,b)if not p then
B(k,c,i)end
return 1 end
if g and a[2]and a[3]and string.byte(g)==105 and string.sub(g,2,37)==j and tonumber(string.sub(g,38,53))>d then
local g,d
if string.byte(a[2])==35 then
if string.sub(a[2],3,38)==f then
g=string.byte(a[2],2)end else
d=q(a[2])if not d.parent and not d.pos and d.body==f and d.refs and(d.refs>1 or(d.refs==1 and d.grace==0))then
g=d.refs end end
if g and g>=1 and g<=64 then
if not p and(not h.canRelease(l)or(g>1 and not l('HSET',c,'x','x')))then
return redis.error_reply'NOPERM delivery permissions required'end
if g>1 then
if d then
d.refs=g-1 end
local b=d and o(d)or'#'..string.char(g-1)..string.sub(a[2],3)T.shared(e,f,b,n,a[3]..j,j)else
T.drop(f,n,a[3],e,j)b('ZREM',m,e)b('HDEL',k,f)x=true
if not p then
B(k,c,i)end end
return 1 end end end end end
local aP,aH
if g=='e:dispatch'then
aH=math.max(8,a.maxPages)if not a.pages and p and not a.blocked and not a.rev and not a.ticket then
z=b('HGET',u,'p')if not z then
local c=d+(tonumber(aF[2])%1e3)/1e3
aP=b('ZRANGEBYSCORE',p,'-inf',c,'LIMIT',0,aH)if#aP==0 and(not a.layout or b('HGET',j,'#gate')==a.layout)and not b('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,1)[1]and not b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,1)[1]then
return a.probe and-11 or{}end end end end
local w
local function ad(c)local a=c==a.lane and h.links or b('HGET',j,'l'..c)return a and q(a)or{}end
local function G(d,f,h)local i,a,b={},nil,0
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
local O,e,ae,am
local function af(a)local a=ad(a)local c=#a
if c==0 then
return a end
for b=1,c do
a[b]='q'..a[b]end
local c
if#a<=512 then
c=b('HMGET',j,unpack(a))else
c={}for d=1,#a,512 do
local a=b('HMGET',j,unpack(a,d,math.min(#a,d+511)))for b=1,#a do
c[d+b-1]=a[b]end end end
return a,c end
local function _(c)if D==c then
return true end
if not a.layout and not au and redis.acl_check_cmd('HMGET',j,'x')then
local a,b=unpack(b('HMGET',j,'#policy','o'..c))if a and b==a then
return true end
if a and redis.acl_check_cmd('HSET',j,'x','x')then
au=a end end
local d,e=af(c)for a=1,#d do
local a=e[a]if not a then
return false end
if not string.find(a,'"state":"ACTIVE"',1,true)and not string.find(a,'"state":"PAUSED"',1,true)then
local a=q(a).state
if a and a~='ACTIVE'and a~='PAUSED'then
return false end end end
if au and#d>0 and not a.validateOnly then
b('HSET',j,'o'..c,au)end
return true end
local function v(a)if#a<=9 then
return 0,tonumber(a)end
return tonumber(string.sub(a,1,-10)),tonumber(string.sub(a,-9))end
local function P(a,c)if#a<=9 then
return tostring(tonumber(a)+c)end
local b,a=v(a)a=a+c
if a>=1e9 then
b=b+1
a=a-1e9 end
if a<0 then
b=b-1
a=a+1e9 end
if b==0 then
return tostring(a)end
return string.format('%.0f%09d',b,a)end
local function ag(a,b,c)if not a then
return c end
if c==1 then
return(#a>#b or(#a==#b and a>b))and 1 or 0 end
if#a<=9 and#b<=9 then
local a=tonumber(a)-tonumber(b)if a<=0 then
return 0 end
return a<c and a or c end
local a,d=v(a)local b,e=v(b)if a>b+1 then
return c end
if a<b then
return 0 end
return math.min(c,math.max(0,(a-b)*1e9+d-e))end
local function I(a)local a=a.seconds*1e3
return d-d%a end
local function aw(a,b)a.start=b
a.used='0'a.reserve=0
a.credit=nil
a.exhausted=nil
a.drained=nil
a.growth=nil
a.jointMax=nil end
local H=false
local function aa(a,b)local c=ag(a.credit or a.slice or a.capacity,a.used,b)if c==0 and b>0 and a.slice and a.capacity~='0'and not a.exhausted then
H=true end
return c end
local function ax(a,c)if a.paused or(a.state and a.state~='ACTIVE'and a.state~='DRAINING')then
return false end
if a.capacity and a.hold and d<a.hold then
return false end
local b=I(a)if a.start and a.start>b then
return false end
if not a.capacity then
return true end
local b=b==a.start
if b and a.jointMax==0 then
return false end
local d=b and a.exhausted and(a.credit or a.slice)or a.capacity
return ag(d,b and a.used or'0',c+1)>c end
local function E(a,c,b)for b=b,#a do
local a=c[e and a[b]or b]if type(a)=='table'then
if a.exhausted then
return true end elseif a and string.find(a,'"exhausted":true',1,true)then
local a=q(a)if a.start==I(a)then
return true end end end
return false end
local function K(c)local b=a.layout and'^{"capacity":"%d+","slice":"(%d+)","state":"ACTIVE","seconds":(%d+),"delay":%d+,"start":(%d+),"used":"()(%d+)"}$'or'^{"capacity":"(%d+)","state":"ACTIVE","seconds":(%d+),"delay":%d+,"start":(%d+),"used":"()(%d+)"}$'local e,g,b,f,h=string.match(c,b)if f and d>=tonumber(b)and d<tonumber(b)+1e3*tonumber(g)then
return{prefix=string.sub(c,1,f-1),used=h,capacity=e,slice=a.layout and e}end
local a=q(c)if(a.state and a.state~='ACTIVE'and a.state~='DRAINING')or(a.capacity and a.hold and a.hold>d)then
return end
b=I(a)if a.start and a.start>b then
return end
if a.start~=b then
aw(a,b)end
if not a.credit and not a.exhausted and not a.drained and not a.jointMax and a.state=='ACTIVE'and a.capacity and a.delay and a.reserve==0 and not(a.quantum or a.hold or a.cursor or a.waking or a.paused)then
local c=a.slice and',"slice":"'..a.slice..'"'or''a.prefix='{"capacity":"'..a.capacity..'"'..c..',"state":"ACTIVE","seconds":'..a.seconds..',"delay":'..a.delay..',"start":'..b..',"used":"'end
return a end
local A,D,v
local function V(b,d)A=nil
if d<=0 and not H then
return 0 end
local f,c
if e then
f,c=O[b],e else
f,c=af(b)if w then
for a,a in ipairs(f)do
if a==w then
H=false
return 0 end end end
if#f>=8 then
G(f,c,false)elseif d>0 and g=='e:claim'and#f>1 and c[1]and c[1]==c[2]then
local a=true
for b=3,#f do
if c[b]~=c[1]then
a=false
break end end
if a then
local a=K(c[1])if not a then
return 0 end
d=aa(a,d)if d==0 then
return 0 end
c.uniform=a
A,D,v=b,f,c
return d end end end
if d<=0 then
H=not E(f,c,1)return 0 end
for h=1,#f do
local i=e and f[h]or h
local b=c[i]if not b then
return 0 end
if not e or type(b)=='string'then
local d=am and am[b]if d then
b={prefix=d.prefix,left=d.initial,delta=0,used=d.used,source=d}else
local c=b
b=K(c)if not b then
return 0 end
if a.coalesced and not a.layout and#f==1 and(b.quantum or 0)>0 then
return 0 end
if e and b.prefix then
b.left=ag(b.slice or b.capacity,b.used,a.limit*#a.groups)b.delta=0
if am then
b.initial=b.left
am[c]=b end end end
c[i]=b end
if e and b.prefix then
if b.left<d then
d=b.left end
if d==0 and a.layout then
H=true end else
d=aa(b,d)end
if d<=0 then
if H and g~='e:pages'and E(f,c,h+1)then
H=false end
return 0 end end
A,D,v=b,f,c
return d end
local function K(c,a)if c.copies then
for b=1,#a,2 do
local c=c.copies[a[b]]if c then
for c,c in ipairs(c)do
a[#a+1]=c
a[#a+1]=a[b+1]end end end end
for c=1,#a,1024 do
b('HSET',j,unpack(a,c,math.min(#a,c+1023)))end end
local function E(a,b,d)local c=a.reserve or 0
if d and d>0 and c<b then
c=ag(a.capacity,a.used,math.max(d,b))end
a.reserve=c>b and c-b or 0
a.used=P(a.used,b)end
local function aQ(d,c)if c<=0 then
return end
if A~=d then
assert(V(d,c)==c,'Missing group allowance')end
A=nil
local d=#D
if d==0 then
return end
if v.uniform then
local e=v.uniform
local a
if e.prefix then
a=e.prefix..P(e.used,c)..'"}'else
E(e,c)a=o(e)end
if d==3 then
b('HSET',j,D[1],a,D[2],a,D[3],a)return end
if d==2 then
b('HSET',j,D[1],a,D[2],a)return end
for b=d,1,-1 do
D[2*b]=a
D[2*b-1]=D[b]end
b('HSET',j,unpack(D))return end
local f=not e and{}for g=1,d do
local h=D[g]local b=v[e and h or g]if e then
ae[h]=b else
f[2*g-1]=h end
if b.prefix then
if e then
b.left=b.left-c
b.delta=b.delta+c else
f[2*g]=b.prefix..P(b.used,c)..'"}'end else
E(b,c,not a.layout and d==1 and not v.copies and b.quantum)if f then
f[2*g]=o(b)end end end
if f then
K(v,f)end end
local v,L,A,M,E
if z~=false or g=='e:prime'then
function v(a,b)if not b then
return q(a)end
assert(string.byte(a)==33,'Invalid fanout format')return q(string.sub(a,2))end
function L(s,k,p,g,a,t,e,v,i,r)local j,h,c,f=#a,math.huge,{},V(k,1e8)if i then
f=math.floor(f/j)end
if f==0 then
return false end
local l,m,w=math.huge,af(k)for a=1,#m do
local a=q(w[a])if a.capacity then
h=math.min(h,I(a)+a.seconds*1e3)end end
local m=k..(p and'|1|'or'|0|')for o,a in ipairs(a)do
local a=r and r[o]or q(b('HGET',n,'g:'..a))if not a.name or a.paused or(a.hold and a.hold>d)then
return false end
local k=I(a)if a.start and k<a.start then
return false end
if a.start~=k then
aw(a,k)end
local b=aa(a,1e8)if b==0 then
return false end
if a.capacity then
h=math.min(h,k+a.seconds*1e3)end
e=math.min(e,d+a.ackTimeoutMs)local e,d=string.char(64+o),string.format('%013d%09d',g or 0,a.ackTimeoutMs)if i then
if a.name~=i[o]then
return false end
f=math.min(f,b)l=math.min(l,a.ackTimeoutMs)elseif j==1 then
f=math.min(f,b)else
c[#c+1]='~'..m..a.name
c[#c+1]=b
c[#c+1]='c'..e
c[#c+1]=b
d=e..d end
if not i then
c[#c+1]='@'..m..a.name
c[#c+1]=d end end
if i then
c[1]='!'..m..table.concat(i,'\n')c[2]=string.format('%013d%09d',g or 0,l)if j>3 then
c[3]='bound'c[4]=math.floor(12288/j)end end
if g then
e=math.min(e,d+g)if p then
e=math.min(e,d+math.ceil(g/2),(v or math.huge)+g)end end
h=math.min(h,e)if h<=d then
return false end
local g=g and math.max(0,e-g)or 0
b('HSET',u,'p',s,'first',d,'end',h,'left',f,'cap',f,'ids',i and'!'..o(a)or o(a),'stale',e,'shape',t,'floor',string.format('%013d',g),unpack(c))return true end
function A(f,g,h,i,c,a)local j,e=#g>1 and not a,c.cap-c.left
if e>0 then
local k=d
d=tonumber(c.first)local a=a and e*#g or e
assert(V(f,a)==a,'Inconsistent single-event allowance')for d,a in ipairs(h)do
local h=string.char(64+d)local c=j and(c['c'..h]-c['~'..f..(i and'|1|'or'|0|')..a.name])or e
if c>0 and a.capacity then
local e=I(a)if a.start~=e then
aw(a,e)end
a.used=P(a.used,c)b('HSET',n,'g:'..g[d],o(a))end end
aQ(f,a)d=k end end
function M(l)local e,m,k,f,o,a=unpack(b('HMGET',u,'first','stale','cap','left','shape','ids'))if d<tonumber(e)or d>=tonumber(m)then
return false end
local h,c,i,p,c=unpack(q(string.sub(l,2)))local a=v(a,c)local d=c and(#a>3 and 2 or 1)or(#a==1 and 1 or 3*#a)if g~='e:renew'and b('HLEN',u)<=10+d then
return false end
local e,k,d={first=e,cap=k,left=f},{},{'cap',f}for f,g in ipairs(a)do
local g=q(b('HGET',n,'g:'..g))k[f]=g
if not c and#a>1 then
local a,c='c'..string.char(64+f),'~'..h..(i and'|1|'or'|0|')..g.name
e[a],e[c]=unpack(b('HMGET',u,a,c))d[#d+1]=a
d[#d+1]=e[c]end end
local f=redis.acl_check_cmd
if not(f('HSET',u,'x','')and f('HSET',n,'x','')and f('HSET',j,'x','')and f('HMGET',j,'x'))then
return false end
A(h,a,k,i,e,c)b('HSET',u,unpack(d))if c and g=='g:info'then
return true end
return L(l,h,i,p,a,o,tonumber(m),nil,c,k)end
function E()local f=z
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
local a=f and d..'~'or'~'if not b('ZRANGEBYLEX',s,'['..c,'['..c..a,'LIMIT',0,1)[1]then
return{}end else
local a=b('HGET',u,'shape')if a=='z'or a=='Z'then
if not b('ZRANGEBYSCORE',s,'-inf',d,'LIMIT',0,1)[1]then
return{}end elseif(a~='i'and tonumber(a)>d)or not b('LRANGE',s,0,0)[1]then
return{}end end
if a.eligibleOnly then
local f=b('HGET',n,'n:'..e..':'..a.name)if not f then
return{}end
local a,h,j=unpack(b('HMGET',u,'cap','left','first'))if d<tonumber(j)then
return{}end
local a=a-h
local c=c and(b('HGET',u,'c'..c)-b('HGET',u,'~'..i))or a
if not ax(q(b('HGET',n,'g:'..f)),c)then
return{}end
if g then
a=a*#g end
local b,b=af(e,true)for b,b in ipairs(b or{})do
if not b or not ax(q(b),a)then
return{}end end end
return{f and-h or h}end
if not a.layout and not a.previous and(g=='e:claim'or(g=='e:fanout'and a.force))and d<e and b('HGET',u,'left')=='0'and d>=tonumber(b('HGET',u,'first'))then
local c,d,d,d,d=unpack(q(string.sub(f,2)))if d and c==a.lane then
local d=tonumber(b('HGET',u,'cap'))*#d
if V(c,d+1)==d then
if g=='e:fanout'then
return-4 end
if b('HEXISTS',n,'n:'..c..':'..a.name)==1 then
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
if(g=='e:renew'or g=='g:info'or g=='e:sweep')and M(f)then
if g=='g:info'then
return end
return g=='e:renew'and 1 or 0 end
if g=='e:claim'and a.cold and d<e and a.limit==1 and b('HEXISTS',u,'@'..a.lane..(a.scheduled and'|1|'or'|0|')..a.name)==1 then
if a.cold=='probe'or(a.cold=='turn'and a.previous)then
return-1 end
if a.cold==true and not a.previous then
return{}end end
local e,i=b('HGETALL',u),{}for a=1,#e,2 do
i[e[a]]=e[a+1]end
local B,C,w,t,h=unpack(q(string.sub(f,2)))local a,y=v(i.ids,h),i.shape
local p=#a>1 and not h
local D=p or y=='z'or y=='Z'local r,v=D and b('ZRANGE',s,0,-1)or b('LRANGE',s,0,-1),{}for a,c in ipairs(a)do
v[a]=q(b('HGET',n,'g:'..c))end
local q,x=math.huge,{}for b=1,#e,2 do
local d,b=e[b],e[b+1]if#d==(h and 1+36*#a or 37)and string.sub(d,1,1)=='t'and string.sub(b,1,1)~='+'then
local g,e=string.byte(b)-64,tonumber(string.sub(b,2,14))local c=e+v[g].ackTimeoutMs
if h then
for a=2,#a do
c=math.min(c,e+v[a].ackTimeoutMs)end end
q=math.min(q,c)local a,f
if p then
a=string.sub(i[string.sub(b,15,50)],44)if#b>50 then
f=string.sub(b,51)end else
local c=string.byte(b,-1)if c>0 then
f=string.sub(b,-1-c,-2)end
a=string.sub(b,15,-2-c)end
x[#x+1]={g,a,string.sub(d,2),c,f,e}end end
local z=#x+#r
if g=='e:stats'then
local c=z
if p then
c=0
for a=1,#e,2 do
if#e[a]==36 and string.byte(e[a])~=64 and string.byte(e[a])~=126 then
c=c+1 end end end
local a=h and#a or 1
return o{ready=a*#r,dead=0,bodies=c,history=0,timers=a*(#x+(t and#r or 0)),legacyBodies=b('HLEN',aG),legacyHistory=b('ZCARD',F)}end
for d,a in ipairs(r)do
local c,b=1,a
if p then
c=string.byte(a)-64
b=string.sub(i[string.sub(a,-36)],44)elseif D then
b=string.sub(a,10)end
r[d]={c,b}if t then
q=math.min(q,tonumber(string.sub(b,1,13))+t)end end
b('HLEN',c)b('HLEN',k)b('ZCARD',l)b('ZCARD',m)local e=redis.acl_check_cmd
if not(e('HSET',u,'x','')and e('HMGET',j,'x')and e('HSET',c,'x','')and e('HSET',j,'x','')and e('HSET',n,'x','')and e('HSET',k,'x','')and e('DEL',u,s)and e('ZADD',l,0,'x')and e('ZADD',m,0,'x'))then
return redis.error_reply'NOPERM queue migration permissions required'end
A(B,a,v,w,i,h)if(g=='e:renew'or g=='e:sweep'or g=='g:info')and d>=tonumber(i.first)and(z>0 or g=='e:renew')and L(f,B,w,t,a,y,q,nil,h,v)then
if g~='g:info'then
return g=='e:renew'and 1 or 0 end
return end
if z>0 then
b('HSET',c,'seq',1)end
local y={}local function e(e,x,g)local e,q,j,r,z,f=unpack(e,1,6)if g then
e=g
if j then
j=string.sub(j,36*g-35,36*g)r=f+v[g].ackTimeoutMs end end
local u,e,s=a[e],string.sub(q,14,49),tonumber(string.sub(q,1,13))local t,v=t and s+t or false,u..':'..e
local n={kind=C,at=w and s or false,ex=t,body=e,refs=1,grace=0,pos=false,enc=string.byte(q,50)==49}local f=(p or h)and{}or n
f.id=e
f.gid=u
if j then
f.joint=g
f.state='i'f.attempt=1
f.receipt=j
f.due=r
f.worker=z
b('HSET',c,'t:'..j,v)else
f.state='r'f.attempt=0
local a=w and s or math.min(s,d)f.key=u..(w and'|1|'or'|0|')..string.format('%016.0f',a)..':'..'0000000000000001'..string.format('%04d',x)..':'..e
b('ZADD',l,0,f.key)end
if p or h then
b('HSET',c,'d:'..v,o(f))end
if not y[e]then
local f=string.sub(i[e],1,43)if h then
y[e]=true
n.refs=#a
n.joint=#a elseif p then
y[e]=true
local d=i['a'..e]or''n.refs=#a-#d/37
for g=1,#d,37 do
local h=string.sub(d,g+1,g+36)f=f..h
b('HSET',c,'t:'..h,'+'..a[string.byte(d,g)-64]..':'..e)end end
b('HSET',c,'s:'..e,f,'e:'..e,o(n))b('HSET',k,e,string.sub(q,52+#C))end
if r or t then
b('ZADD',m,r or t,v)end end
local d=0
for b,c in ipairs(r)do
if b>1 and c[1]~=r[b-1][1]then
d=b-1 end
if h then
for a=1,#a do
e(c,b,a)end else
e(c,b-d)end end
for b,b in ipairs(x)do
if h then
for a=1,#a do
e(b,nil,a)end else
e(b)end end
b('DEL',u,s)end end
local function an(h,k,l)local d,c,f={},{},{}for a,a in ipairs(h)do
local a=k and a or string.sub(a,2)if not d[a]then
d[a]=#c+1
c[#c+1]='l'..a end end
local h,i=b('HMGET',j,unpack(c)),{}c={}for e,a in pairs(d)do
local b=h[a]or''local a=i[b]if not a then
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
i[b]=a end
d[e]=a end
if l then
return d end
local h,l=w and f[w]and{[w]=true},#c
if#c>0 then
local b=b('HMGET',j,unpack(c))for d,c in ipairs(c)do
local b=b[d]f[c]=b
if(g=='e:dispatch'or a.scan)and b and string.find(b,'"state":"PAUSED"',1,true)then
h=h or{}h[c]=true end end end
if not k and l>=8 and not h then
local a,b=next(i)if not next(i,a)then
G(b,f,true)end end
O,e,ae=d,f,{}am=not k and l>=8 and{}if h then
local a={}for b,c in pairs(d)do
for c,c in ipairs(c)do
if h[c]then
a[b]=true
break end end end
return a end end
local function aR(f,d,b,c)if b and not ax(b,c or 0)then
return false end
local c,b
if a.scan and e then
c,b=O[f],e else
c,b=af(f)end
for c,f in ipairs(c)do
local c=b[b==e and f or c]local b
if type(c)=='table'then
b=c.prefix and q(c.prefix..P(c.used,c.delta)..'"}')or c else
b=c and q(c)end
if not b or(a.scan and not ax(b,0))then
return false end
if b and b.capacity then
local a=I(b)local a=b.start==a
if a and(b.exhausted or(b.jointMax and b.jointMax<d))then
return false end
if ag(b.capacity,a and b.used or'0',d)<d then
return false end end end
return true end
local function aS()local b={}for c,a in pairs(ae)do
b[#b+1]=c
if a.prefix then
local c=a.source or a
if a.delta~=c.spent then
c.value=a.prefix..P(a.used,a.delta)..'"}'c.spent=a.delta end
b[#b+1]=c.value else
b[#b+1]=o(a)end end
K(e,b)end
local function v(a)local c=redis.acl_check_cmd
if not(c('HSET',j,'x','x')and c('HDEL',j,'x')and c('ZADD',r,0,'x')and c('ZREM',r,'x'))then
return'NOPERM retention configuration required'end
local c=redis.pcall('ZCARD',r)if type(c)=='table'then
return c.err end
if a.key then
local a=b('HGET',j,'q'..a.key)if not a or not q(a).state then
return'ERR Unknown retention group'end elseif a.name then
local a=b('HGET',n,'n:'..a.lane..':'..a.name)if not a then
return'ERR Unknown retention subscription'end
return nil,a end end
local function w()if g=='g:retention'or string.sub(g,1,2)=='r:'or g=='e:retire'then
local function h(a,c)local a=b('HGET',a,c)return a and q(a)end
local function m(a)return redis.error_reply('ERR '..a)end
local function x(a,c)return b('HGET',n,'n:'..a..':'..c)end
local function i(a)return'#retention:'..a end
local function p(a)return'#lease:'..a end
local function s(a)return a and a.pausedAt or(a and a.state=='PAUSED'and a.paused)end
if g=='g:retention'then
if a.blocked then
return m(a.blocked)end
local a=a.policy
local c,d=v(a)if c then
return redis.error_reply(c)end
a.gid=d
local c=h(j,i(a.id))if c and c.action==a.action and c.afterMs==a.afterMs and c.duration==a.duration and c.gid==d then
return'true'end
if a.action=='keep'then
b('ZREM',r,'\000'..a.id)b('HDEL',j,i(a.id),p(a.id))else
b('HSET',j,i(a.id),o(a))b('ZADD',r,0,'\000'..a.id)b('HDEL',j,p(a.id))end
return'true'end
if g=='r:policy'then
return b('HGET',j,i(a.id))end
if g=='r:due'then
local c={}for a,a in ipairs(b('ZRANGEBYSCORE',f(3),'-inf',d,'LIMIT',0,a.limit))do
local e=q(a)local g=e.uncommitted and h(j,i(e.id))if g and g.pending and g.pending.page==e.page then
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
local function z(b)local a={}for b,b in ipairs(ad(b))do
if string.sub(b,1,9)=='customer:'then
a[#a+1]=b end end
if#a==0 then
return b end
table.sort(a)return o(a)end
local function w(a)if a.name and x(a.lane,a.name)~=a.gid then
return false end
if a.kind=='group'then
local c
local e=not a.key
local function f(b,c)return b and(b.action=='archive'and a.action=='discard'or c and b.action==a.action)end
for b,b in ipairs(ad(a.lane))do
if b==a.key then
e=true
c=h(j,'q'..b)elseif f(h(j,i('g:'..b)),a.key and b<a.key)and s(h(j,'q'..b))then
return false end end
if not e then
return false end
if not a.key then
c=h(n,'g:'..a.gid)elseif a.name and f(h(j,i('p:'..a.lane..':'..a.name)),true)and s(h(n,'g:'..a.gid))then
return false end
local b=s(c)if not b or(c.pauseId or tostring(b))~=a.generation or b+a.afterMs>d then
return false end end
return true end
if g=='r:next'then
local e,t=b('HGET',j,'#retentionCursor'),0
local function k(c)local q=string.sub(c,2)local c=h(j,i(q))if not c then
return m'Missing retention policy'end
if c.action=='archive'and not a.archive then
return nil end
local e=h(j,p(q))if e and e.untilMs>d then
return nil end
if c.pending then
local c=c.pending
c.token=a.token
c.untilMs=d+a.leaseMs
local a=o(c)b('HSET',j,p(q),a)return a end
local k,u,g,m,e={},nil,c.lane,c.name,c.gid
local v
if c.key then
local p=h(j,'q'..c.key)if not s(p)or d<p.paused+c.afterMs then
return nil end
v=p.pauseId or tostring(p.paused)local p=c.action=='archive'and a.bundle
local function d(a)local a=b('ZRANGEBYLEX',r,a,'('..c.key..'\001','LIMIT',0,32)for a,a in ipairs(a)do
g=string.sub(a,#c.key+23)local i=h(n,'a:'..g)or{}for d=(c.member==a and c.sub or 1),#i+1 do
e=i[d]c.member=a
c.sub=e and d+1 or nil
local i=(e or g)..'|'if b('ZRANGEBYLEX',e and l or f(1),'['..i,'('..(e or g)..'}','LIMIT',0,1)[1]then
if not e then
if#k>0 then
c.sub=d end
m=nil
return true end
local b=h(n,'g:'..e)if not b or not b.name then
error'Missing retention subscription'end
m=b.name
if not p then
return true end
if w{key=c.key,kind=c.kind,lane=g,gid=e,name=m,action=c.action,afterMs=c.afterMs,generation=v}then
local b=z(g)if u and u~=b then
c.sub=d
return true end
u=b
k[#k+1]={lane=g,name=m,gid=e,member=a,sub=d}if#k==96 then
return true end end end
t=t+1
if t>=128 then
return false end end
c.member=a
c.sub=nil end
if#a==32 then
return false end end
local f,h='['..c.key..'\000',c.member and(c.sub and'['or'(')..c.member
local a=d(h or f)if h and a==nil and#k==0 then
a=d(f)end
if#k>0 then
local a=k[1]g,m,e=a.lane,a.name,a.gid elseif not a then
b('HSET',j,i(q),o(c))return nil end elseif m then
if x(g,m)~=e then
return nil end
if c.kind=='group'then
local a=h(n,'g:'..e)if not s(a)or d<a.pausedAt+c.afterMs then
return nil end
v=a.pauseId or tostring(a.pausedAt)end end
if not c.key then
local h,g,i=(e or g)..'|',l,'('..(e or g)..'}'if c.kind=='dlq'then
local a=d-c.afterMs
local b=string.format('%016.0f',math.max(0,a))if not e then
b=a<0 and'0'..string.format('%016.0f',9e15+a)or'1'..b end
g=e and y or f(2)i='['..h..b..string.char(255)end
if not b('ZRANGEBYLEX',g,'['..h,i,'LIMIT',0,1)[1]then
return nil end end
c.page=c.page or a.token
local d={id=q,page=c.page,revision=c.revision,key=c.key,kind=c.kind,action=c.action,lane=g,name=m,gid=e,generation=v,duration=c.duration,afterMs=c.afterMs,untilMs=d+a.leaseMs,token=a.token,limit=a.limit,budget=a.budget}if#k>1 then
d.sources=k
d.tenant=u
d.perSource=a.limit
d.limit=math.min(2048,#k*a.limit)end
local a=o(d)b('HSET',j,p(q),a,i(q),o(c))return a end
local h=e and'('..e or'[\000'local f,g
local d=a.from
for c=1,64 do
local c=b('ZRANGEBYLEX',r,h,'(\001','LIMIT',0,1)[1]if not c and e then
c=b('ZRANGEBYLEX',r,'[\000','['..e,'LIMIT',0,1)[1]end
if not c or g==c or c==a.from then
d=false
break end
g=g or c
f=c
local a=k(c)if a then
if e~=c then
b('HSET',j,'#retentionCursor',c)end
return a end
if c==e then
d=false
break end
if t>=64 then
break end
h='('..c end
if f and f~=e then
b('HSET',j,'#retentionCursor',f)end
return d and o{from=d~=''and d or g}or nil end
local c=h(j,p(a.id))if not c or c.token~=a.token then
return 0 end
if g=='r:release'then
return b('HDEL',j,p(a.id))end
local e=h(j,i(a.id))if not e or e.revision~=c.revision or c.untilMs<=d then
return 0 end
if g=='r:cancel'then
if e.pending and e.pending.page==c.page then
e.pending=nil
e.page=nil
b('HSET',j,i(c.id),o(e))end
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
return m'Archive destination changed'end
local e=redis.acl_check_cmd
if not(e('ZREM',f(3),'x')and e('ZADD',f(3),0,'x')and e('HSET',j,'x','x'))then
return m'Archive checkpoint permissions required'end
if c.cleanup then
b('ZREM',f(3),c.cleanup)end
c.checkpoint=a.checkpoint
c.cleanup=o{uncommitted=a.checkpoint,id=c.id,page=c.page}b('ZADD',f(3),d+1.8e5,c.cleanup)end
e.pending=c
b('HSET',j,i(e.id),o(e))return 1 end
if a.stamp then
if not e.pending or e.pending.digest~=a.stamp or e.pending.page~=c.page then
return 0 end
c=e.pending end
if not c.gid then
return m'Invalid retention route'end
if a.stamp then
c.limit=math.min(c.limit,a.count)end
a.lane=c.lane
a.name=c.name
a.job=c
a.policy=e end
if a.blocked then
return redis.error_reply('ERR '..a.blocked)end
local function aI()if a.layout then
local a=b('HGET',j,'#applied')or''if g=='e:pages'then
return a end
return a..':'..(b('HGET',j,'#ticket')or'')end
return(b('HGET',j,'#policy')or'')..':'..(b('HGET',n,'#policy')or'')end
if a.denied and(g=='e:ready'or g=='e:pages')then
local e,f,g,a=unpack(a.denied)if d<f or d>=g or aI()~=e then
return-6 end
if a and(b('HGET',c,'#idle')~=a or b('HGET',c,'seq')~=string.match(a,'^%d+')or b('HGET',u,'p'))then
return-6 end end
if(g=='e:pages'and a.ids)or a.coalesced then
z=b('HGET',u,'p')if z then
return-4 end end
if E and g~='g:maintain'and g~='l:tick'then
local a=E()if a~=nil then
return a end end
if string.sub(g,1,2)=='g:'then
local function h(a)local a=b('HGET',j,'q'..a)return a and q(a)end
if g=='g:info'then
local function e(b)if not b or not b.state then
return false end
local c=b.start==I(b)and P(b.used,b.reserve or 0)or'0'if a.totals then
return c end
local a
if b.capacity and b.hold and b.hold>d then
a=b.hold end
return o{state=b.state,capacity=b.capacity,seconds=b.seconds,used=c,hold=a}end
if not a.keys then
return e(h(a.key))end
local c={}if#a.keys>1 and redis.acl_check_cmd('HMGET',j,'x')then
for a,b in ipairs(a.keys)do
c[a]='q'..b end
c=b('HMGET',j,unpack(c))for b,a in ipairs(c)do
c[b]=e(a and q(a))end else
for a,b in ipairs(a.keys)do
c[a]=e(h(b))end end
if a.totals~=nil then
c[#a.keys+1]=b('HGET',j,'#done')or'0'end
return c end
local function s(c,d)if a.change then
b('HSET',j,'q'..c,o(d),'#policy',a.change)else
b('HSET',j,'q'..c,o(d))end end
local function k(a)if a.paused and a.delay then
return a.paused+a.delay*1e3 end end
local function u(c,e,a)local f,a=b('HEXISTS',j,'s'..c)==1,a or false
if not a then
for b,b in ipairs(e)do
local b=k(h(b))if b and b<=d then
a=true
break end end end
if f==a then
return 0,a end
if a then
b('HSET',j,'s'..c,'1')else
b('HDEL',j,'s'..c)end
for c,c in ipairs(e)do
b('HINCRBY',j,'z'..c,a and 1 or-1)end
return 1,a end
local function v(e,c)local a=k(c)c.cursor=nil
c.waking=nil
if(not a or a>d)and tonumber(b('HGET',j,'z'..e)or'0')>0 then
a=d
c.waking=true end
if a then
b('ZADD',t,a,e)else
b('ZREM',t,e)end end
local function w(c,a,f)local d=c..'\000'local e='['..d
if a and a~=cjson.null then
e='('..d..a..'\255'end
return b('ZRANGEBYLEX',r,e,'('..c..'\001','LIMIT',0,f)end
local f=a.background and 1024
local function p(c,l,m,g)if g<2 or not redis.acl_check_cmd('HMGET',j,'x')then
return end
local h,i={},{}for a=1,g do
h[a]=string.sub(m[a],#c+23)i[a]='s'..h[a]end
O,e=nil,nil
local m=an(h,true,l)or O
if not m then
return end
local o,n=b('HMGET',j,unpack(i)),{}if not l then
for b,a in pairs(e)do
if a and string.find(a,'"paused":',1,true)then
local a=k(q(a))if a and a<=d then
n[b]=true end end end end
local a,d,e={},{},{}local c
for b,h in ipairs(h)do
local h=m[h]c=l or false
if not c then
for a,a in ipairs(h)do
if n[a]then
c=true
break end end end
if c~=(not not o[b])then
if c then
a[#a+1]=i[b]a[#a+1]='1'else
d[#d+1]=i[b]end
local b=c and 1 or-1
for a,a in ipairs(h)do
e[a]=(e[a]or 0)+b end end
if f then
f=f-#h
if f<=0 then
g=b
break end end end
if#a>0 then
b('HSET',j,unpack(a))end
if#d>0 then
b('HDEL',j,unpack(d))end
for c,a in pairs(e)do
if a~=0 then
b('HINCRBY',j,'z'..string.sub(c,2),a)end end
return h[g],c,#a/2+#d,g end
local function e(a,e)local c=h(a)local g=w(a,c.cursor,e+1)local e,h=math.min(#g,e),k(c)local i=h and h<=d
local d,j,h,l=p(a,i,g,e)if l then
e=l else
h=0
for b=1,e do
d=string.sub(g[b],#a+23)local a=ad(d)local c
c,j=u(d,a,i)h=h+c
if f then
f=f-#a
if f<=0 then
e=b
break end end end end
if#g>e then
c.cursor=string.sub(g[e],#a+2,#a+21)else
c.cursor=nil
b('ZREM',t,a)if c.waking then
c.waking=nil
local c=k(c)if c then
b('ZADD',t,c,a)end end end
s(a,c)return e,d,j,h end
local function x(a,c)local a,b=math.min(a,256),C or b('ZRANGEBYSCORE',t,'-inf',d,'LIMIT',0,c and 16 or 1)for b,b in ipairs(b)do
local d,b,e,g=e(b,a)if not c then
if not b then
return nil end
return o{laneId=b,phase=e and'HIBERNATED'or'ACTIVE',changed=g}end
a=a-d
if a==0 or f<=0 then
break end end
return nil end
local function e(f,e)local a,g=e.lane,e.key
local function i(a)return redis.error_reply('ERR '..a)end
local function p(a)if a~=cjson.null then
return a end end
if f=='g:maintain'then
return x(e.limit,e.background)end
if f=='g:delete'or f=='g:deleteQuota'or f=='g:deleteConsumer'then
local h=e.removal
local function k(f,e)local a=f=='g:delete'and b('HGET',j,'#retention:g:'..e.key)if f=='g:deleteConsumer'then
local c=e.lane..':'..e.name
a=b('HGET',j,'#retention:p:'..c)or b('HGET',j,'#retention:d:'..c)end
if a then
local a=redis.acl_check_cmd
if not(a('HDEL',j,'x')and a('ZREM',r,'x'))then
return'Retention cleanup permissions required'end
b('ZCARD',r)end
local function g(a)if a.hold and a.hold>d then
return true end
return a.capacity and a.start and a.start+a.seconds*1e3>d and a.used~='0'end
if f=='g:deleteConsumer'then
local a=b('HGET',n,'n:'..e.lane..':'..e.name)local d=a and b('HGET',n,'g:'..a)if not d then
return'Unknown consumer group'end
local f,h='['..a..'|','('..a..'}'if b('ZRANGEBYLEX',l,f,h,'LIMIT',0,1)[1]then
return'Consumer group has queued deliveries'end
if b('ZRANGEBYLEX',y,f,h,'LIMIT',0,1)[1]then
return'Consumer group has dead letters'end
if g(q(d))then
return'Rate window still in use'end
local f,d={},false
for b,b in ipairs(q(b('HGET',n,'a:'..e.lane)or'[]'))do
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
c=b('ZSCAN',m,d,'MATCH',a..':*','COUNT',256)if#c[2]>0 then
return g end else
c=b('ZSCAN',m,d,'COUNT',256)for b=1,#c[2],2 do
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
local c=b('HGET',j,'q'..a)local c=c and q(c)if f=='g:delete'then
if not c or not c.state then
return'Unknown group'end elseif not c or c.state then
return'Unknown quota'end
if(b('HGET',j,'n'..a)or'0')~='0'or(b('HGET',j,'z'..a)or'0')~='0'or b('ZRANGEBYLEX',r,'['..a..'\000','('..a..'\001','LIMIT',0,1)[1]then
return'Detach lanes before deletion'end
if g(c)then
return'Rate window still in use'end
b('ZSCORE',t,a)return nil,a end
local c
c,h=k(f,e)if c then
return i(c)end
if not h then
return i'Missing deletion preflight'end
local function c(a)if not b('HGET',j,'#retention:'..a)then
return end
b('ZREM',r,'\000'..a)b('HDEL',j,'#retention:'..a,'#lease:'..a)end
if f=='g:deleteConsumer'then
c('p:'..a..':'..e.name)c('d:'..a..':'..e.name)b('HDEL',n,'only:'..a,'route:'..a)local d='a:'..a
local c=q(b('HGET',n,d))for a,b in ipairs(c)do
if b==h then
table.remove(c,a)break end end
if#c==0 then
b('HDEL',n,d)else
b('HSET',n,d,o(c))end
b('HDEL',n,'n:'..a..':'..e.name,'g:'..h,'f:'..h)else
if f=='g:delete'then
c('g:'..g)end
b('ZREM',t,g)b('HDEL',j,'q'..g,'n'..g,'z'..g)end
return'true'end
if f=='g:create'or f=='g:quota'then
local b,a=p(e.capacity),h(g)if a and(a.capacity~=b or a.seconds~=e.seconds)then
return i'Conflicting quota policy'end
if not a then
a={capacity=b,slice=e.slice,seconds=e.seconds,used='0',delay=3600}end
if f=='g:create'and not a.state then
a.state='ACTIVE'end
s(g,a)return'true'end
if f=='g:members'then
local a=h(g)if not a or not a.state then
return'[]'end
local a=w(g,e.after,e.limit)for b,c in ipairs(a)do
a[b]=string.sub(c,#g+23)end
return#a==0 and'[]'or o(a)end
if f=='g:list'then
local b={}for a,a in ipairs(ad(a))do
if h(a).state then
b[#b+1]=a end end
return#b==0 and'[]'or o(b)end
if a then
local k,l,d=ad(a),{},{}for a,a in ipairs(k)do
l[a]=true
local b=h(a).state
if(f=='g:attach'or f=='g:detach')and a~=g or f=='g:groups'and not b or f=='g:quotas'and b then
d[a]=true end end
if g then
local a=h(g)if not a or not a.state then
return i'Unknown group'end
if f=='g:attach'then
d[g]=true end end
for a,b in ipairs(e.keys or{})do
local a=h(b)if not a or(f=='g:groups'and not a.state)or(f=='g:quotas'and a.state)then
return i'Unknown or incompatible quota or group'end
d[b]=true end
local c={}for a in pairs(d)do
c[#c+1]=a end
table.sort(c)if f=='g:lane'and b('HEXISTS',j,'l'..a)==1 then
if#k~=#c then
return i'Conflicting lane configuration'end
for a,b in ipairs(c)do
if k[a]~=b then
return i'Conflicting lane configuration'end end
return'true'end
local h=b('HEXISTS',j,'s'..a)==1
local function g(c,d)local a=c..'\000'..e.ordinal..':'..a
if d>0 then
b('ZADD',r,0,a)else
b('ZREM',r,a)end
b('HINCRBY',j,'n'..c,d)if h then
b('HINCRBY',j,'z'..c,d)end end
for a in pairs(l)do
if not d[a]then
g(a,-1)end end
for a in pairs(d)do
if not l[a]then
g(a,1)end end
b('HDEL',j,'o'..a)if#c==0 and f~='g:lane'then
b('HDEL',j,'l'..a)if e.change then
b('HSET',j,'#policy',e.change)end elseif e.change then
b('HSET',j,'l'..a,o(c),'#policy',e.change)else
b('HSET',j,'l'..a,o(c))end
u(a,c)return'true'end
local a=h(g)if not a or not a.state then
if f=='g:sleep'then
return nil end
return i'Unknown group'end
if f=='g:sleep'then
local h,b,e,c,f=tonumber(b('HGET',j,'n'..g)or'0'),tonumber(b('HGET',j,'z'..g)or'0'),a.state,0,k(a)if f and f<=d then
c=h-b
e=c==0 and'HIBERNATED'or'HIBERNATING'elseif a.waking and b>0 then
e='RESUMING'c=b end
return o{state=a.state,afterSeconds=a.delay,pausedAt=a.paused,dueAt=f,phase=e,lanes=h,sleeping=b,pending=c}end
if f=='g:state'and a.state==e.state then
return'true'end
local c=f=='g:rate'and e.resume and a.state~='ACTIVE'if f=='g:rate'and not c and a.capacity==p(e.capacity)and a.seconds==e.seconds then
return'true'end
if a.state=='CANCELLED'then
return i'Group cancelled'end
if f=='g:delay'then
a.delay=p(e.afterSeconds)if a.paused then
v(g,a)end elseif f=='g:scale'then
a.quantum=e.quantum elseif f=='g:rate'then
a.capacity=p(e.capacity)if a.seconds~=e.seconds then
a.seconds=e.seconds
if a.start or(a.hold and a.hold>d)then
a.hold=math.max(a.hold or 0,I(a)+a.seconds*1e3)end
a.start=nil
a.used='0'end elseif f~='g:state'then
return i'Unknown group operation'end
if f=='g:state'or c then
a.state=c and'ACTIVE'or e.state
if e.layout and a.state~='ACTIVE'and a.state~='PAUSED'then
b('HINCRBY',j,'#publishEpoch',1)end
a.paused=a.state=='PAUSED'and d or nil
a.pauseId=a.paused and(e.rev or e.change)or nil
v(g,a)end
a.reserve=0
s(g,a)return'true'end
return e(g,a)end
local ao=h.canSettle
if a.denied and((g=='e:ready'and#a.lanes==0)or(g=='e:pages'and not a.ids and#a.scan==0))then
if not b('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,1)[1]and not b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,1)[1]then
return{}end
if g=='e:pages'and a.denied[4]then
return-6 end end
local C=67108864
local function Q(a,b)if not b then
return#a end
local b,c,d,e=string.byte(a,11,14)return math.max(#a,((b*256+c)*256+d)*256+e)end
local function F(a)local a=b('HGET',n,a)if a then
return q(a)end end
local function N(a,c)b('HSET',n,a,o(c))end
local function aT(b,a,c)local d,c=P(b.used,c),a and',"used":"'..b.used..'"}'if a and string.sub(a,-#c)==c then
a=string.sub(a,1,-#c-1)else
b.used=nil
a=string.sub(o(b),1,-2)end
b.used=d
return a..',"used":"'..d..'"}'end
local function r(a)return redis.error_reply('ERR '..a)end
local function Y(c,a,d)if a==nil then
a=b('HGET',n,'f:'..c)end
if a then
return q(a)end
return(d or F('g:'..c)).filters end
local function z(a)return string.format('%016.0f',math.max(0,a))end
if g=='e:born'then
return b('HGET',n,'#born')end
if g=='e:create'or g=='e:pause'or g=='e:filters'or g=='e:rate'or g=='e:batch'then
local h=a.rev or a.change
local function c(f,a)local g='n:'..a.lane..':'..a.name
local e=b('HGET',n,g)local c=e and b('HGET',n,'g:'..e)local c=c and q(c)if f=='e:create'then
if not b('HGET',n,'#born')then
b('HSET',n,'#born',z(d))end
if c then
local function d(c,b,a)for b,b in ipairs{'ackTimeoutMs','maxRetries','retryDelayMs','retryMaxMs','required','capacity','seconds'}do
if c[b]~=a[b]then
return'ERR consumer group already has another policy'end end
if o(b)~=o(a.filters)then
return'ERR consumer group already has other filters'end end
local d=d(c,Y(e,nil,c),a.config)if d then
return redis.error_reply(d)end
if not c.name or c.filters then
c.name=a.name
c.filters=nil
b('HSET',n,'g:'..e,o(c),'f:'..e,o(a.config.filters))end
return e end
e=P(b('HGET',n,'gid')or'0',1)if#e>19 or(#e==19 and e>'9223372036854775807')then
return r'consumer ID exhausted'end
local c=F('a:'..a.lane)or{}c[#c+1]=e
a.config.slice=a.slice
a.config.name=a.name
a.config.lane=a.lane
if a.config.paused then
a.config.pausedAt=d
a.config.pauseId=h or z(d)end
if#c==2 then
b('HDEL',n,'only:'..a.lane)end
local d=a.config.filters
a.config.filters=nil
local f=#c==1 and#d<=64 and o{c,d}or'false'b('HSET',n,'gid',e,'#policy',e,'a:'..a.lane,o(c),'g:'..e,o(a.config),'f:'..e,o(d),g,e,'route:'..a.lane,f)return e end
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
local d=F('a:'..a.lane)local d=#d==1 and#a.filters<=64 and o{d,a.filters}or'false'if c.filters then
c.filters=nil
b('HSET',n,'g:'..e,o(c),'f:'..e,o(a.filters),'route:'..a.lane,d)else
b('HSET',n,'f:'..e,o(a.filters),'route:'..a.lane,d)end
return 1 else
if c.seconds~=a.seconds then
c.seconds=a.seconds
if c.start or(c.hold and c.hold>d)then
c.hold=math.max(c.hold or 0,I(c)+c.seconds*1e3)end
c.start=nil
c.used='0'end
c.capacity=a.capacity end
if a.change then
b('HSET',n,'g:'..e,o(c),'#policy',a.change)else
N('g:'..e,c)end
return 1 end end
if g~='e:batch'then
return c(g,a)end
local b={}for d,a in ipairs(a.items)do
local a=c(a.op,a)b[d]=type(a)=='table'and'!'..a.err or tostring(a)end
return o(b)end
if not redis.acl_check_cmd('HGET',c,'#bin')or(g=='e:pack'and not redis.acl_check_cmd('HLEN',c))then
return redis.error_reply'NOPERM state read permissions required'end
if p and not h.canDispatch(redis.acl_check_cmd)then
return redis.error_reply'NOPERM active lane index permissions required'end
local function M(a)if a>=1e12 and a<1e13 then
return'000'..a end
return z(a)end
local function G(a,b)return a..(b and'|1|'or'|0|')end
local function v(a,b)return a..':'..b end
local ay,az,aU,aV,ap
if not J then
function ay(a,c)if a.paused or(a.capacity and a.hold and d<a.hold)then
return false end
local b=I(a)if a.start and b<a.start then
return false end
if b~=a.start then
aw(a,b)c=nil end
return true,c end
function az(e,c,f,d)aQ(a.lane,d)if c.capacity then
b('HSET',n,'g:'..e,aT(c,f,d))end end
function aU(g,h,i,d,e,f,j,k)local a='i'..e..M(f)..(a.worker or'')b('HSET',c,'d:'..g,a,'t:'..e,g)b('ZADD',m,f,g)if k then
return{'["'..i..'",'..string.sub(k,40,-2)..',false,"'..e..'",'..f..']',j,h}end
return{o{i,d.kind,d.at,d.ex,d.enc,false,e,f},j,h}end
function aV(e,h,i,j,k,d,f,g,n)d[6]=false
d[7]=f
d[8]=g
d[9]=a.worker or false
local a=o(d)b('ZREM',l,i)b('HSET',c,j,string.sub(k,1,44)..a,'t:'..f,e)b('ZADD',m,g,e)return{a,n,h}end
function ap(c)if c then
if a.rebalanced then
return{}end
if redis.acl_check_cmd('HSET',j,'#need','')then
b('HSET',j,'#need',d..'|'..a.lane..'|'..c)end end
if not a.rebalanced then
local a=tonumber(b('HGET',j,'#refill'))if a and d>=a and d<a+16 then
return-10 end
if redis.acl_check_cmd('HSET',j,'#refill',d)then
b('HSET',j,'#refill',d)end end
return-7 end end
if not J or a.fair then
function h.bulk(d,e,a)for c=1,#a,2048 do
b(d,e,unpack(a,c,math.min(#a,c+2047)))end end
do
local c,d=string.find,string.sub
function h.fairParts(a)local b=c(a,'#',1,true)local c=b and c(a,'#',b+2,true)if c and c<#a then
return d(a,b+1,c-1),d(a,c+1),b end
return nil,nil,b end end
function h.fairEntry(a,b,c,d,e)return a..'|2|'..c..'\001'..d..':'..b..':'..e end
function h.readyKeys(a,b)local b,d=h.fairParts(b.kind)if not b then
return a.key end
local c=string.match(a.key,'^%d+|%d|(.*)$')return a.gid..'|3|'..c,h.fairEntry(a.gid,b,d,string.sub(c,1,-38),a.id)end
function h.queuedAs(b,c,a)local b,c=h.readyKeys(b,c)return b==a or c==a end
function h.memberCost(a,b)local a=a.fair.c
return type(a)=='table'and a[b]or a end
function h.memberKind(a,b)return a.fair and a.kind..'#'..h.memberCost(a,b)..'#'..a.fair.k or a.kind end
function h.frameEntry(a,c,d,b)if b and string.sub(b,#c+1,#c+3)=='|3|'then
return b end
local b=0
if type(a.fair.c)=='table'then
for c=d+1,a.n do
b=b+a.fair.c[c]end else
b=a.fair.c*(a.n-d)end
return c..'|2|'..a.fair.k..'\001'..a.order..':'..string.format('%.0f',b)..'x'..(a.n-d)..':'..a.body end
function h.queued(a,b)return a.at and b..'|3|'..a.order..':'..a.body or h.frameEntry(a,b,0)end
function h.currentEntry(a,c)local d=h.queued(a,c)return a.at and not b('ZSCORE',l,d)and h.frameEntry(a,c,0)or d end
if a.fair then
function h.join(c,n,m)local a,i,j,g,k,d=f(1),f(2),{},{},{},{}local o,l
for a=1,#c,512 do
local e=math.min(#c,a+511)local f=b('HMGET',i,unpack(c,a,e))for e=a,e do
local e,a=c[e],f[e-a+1]local f,m,h=c[e],m and m[e]or 0,a and string.byte(a)==112
if not a or h or m>0 then
local c=j[f]if not c then
local a=b('HGET',i,f)local b=tonumber(a)or 1e12
local a=math.max(b,tonumber(string.sub(a or'',-16))or 0)c={clock=b,start=a,next=a}j[f]=c end
local i=string.sub(e,#f+2)if a then
if h then
a=string.sub(a,2)end
k[#k+1]=f..(h and'}'or'|')..a..i
a=tonumber(a)end
local b
if m>0 then
b=(a and not h and a or math.max(a or 0,c.clock))-1e3*m else
local d=c.clock+4e3*n[e]b=math.min(c.start,d)if a and a>c.clock and a>=b then
b=a else
c.next=math.max(c.next,math.min(c.next+n[e],d))end end
if b~=o then
o,l=b,z(b)end
local a=#g
g[a+1]='0'g[a+2]=f..'|'..l..i
a=#d
d[a+1]=e
d[a+2]=l end end end
for b,a in pairs(j)do
d[#d+1]=b
d[#d+1]='0000000000000000000000000000000000000000000000000'..z(a.clock)..'.00000'..z(a.next)end
h.bulk('ZREM',a,k)h.bulk('ZADD',a,g)h.bulk('HSET',i,d)end
function h.fairAllowed()local a=redis.acl_check_cmd
return a('HMGET',f(2),'x')and a('HGET',f(2),'x')and a('HSET',f(2),'x','x')and a('HDEL',f(2),'x')and a('ZADD',f(1),0,'x')and a('ZREM',f(1),'x')and a('ZRANGEBYLEX',f(1),'-','+')end end end
local A
if a.fair and not a.validateOnly and(g=='e:publish'or g=='e:pack')then
if not h.fairAllowed()then
return redis.error_reply'NOPERM fair ring permissions required'end
local a,d={},{}A={}local c=0
function A.note(e,b,f)local b=e..'|'..b
if not a[b]then
c=c+1
a[b]=e
a[c]=b
d[b]=f end end
function A.entry(b,g,f,c,d,a,e)if a==nil then
a,e=h.fairParts(g)end
if not a then
return G(b,f)..c..':'..d end
if f then
return b..'|3|'..c..':'..d end
A.note(b,e,a)return h.fairEntry(b,a,e,c,d)end
function A.join()h.join(a,d)end end
local W,R,E=h.page,h.gid,h.layout
if g=='e:claim'and a.limit==1 and not h.tried and a.decode and not a.fair and(not a.previous or string.byte(a.previous,15)==52)and not b('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,1)[1]and not b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,1)[1]then
R=b('HGET',n,'n:'..a.lane..':'..a.name)local g=R
if not g then
return r'unknown consumer group'end
local e='['..G(g,a.scheduled)W=b('ZRANGEBYLEX',l,e,e..M(d)..'~','LIMIT',0,1)local t=W[1]if t and string.byte(t,-37)~=64 then
local e=string.sub(t,-36)local u=v(g,e)local o,i,p
if redis.acl_check_cmd('HMGET',c,'x')then
o,i,E,p=unpack(b('HMGET',c,'d:'..u,'e:'..e,'#bin','s:'..e))else
E=b('HGET',c,'#bin')o=b('HGET',c,'d:'..u)if o and string.byte(o)==114 then
i=b('HGET',c,'e:'..e)end end
if E and E~='2'then
return r'unsupported ID layout'end
if E and not o and not i then
p=b('HGET',c,h.rawId(e))end
local f,s=p and string.byte(p,44)==33 and q(string.sub(p,45)),o and string.byte(o)==114 and i
local o=s and string.byte(i)==35 and string.sub(i,3,38)==e and i
local i,s=s and not o and q(i),o and string.match(o,',([^,]+),%a+%]$',-24)if not string.find(f and f[2]or o or i and i.kind or'','#',o and 40 or 1,true)and((f and f[6]and f[1]==g and(not f[4]or f[4]>d))or(o and(s=='false'or tonumber(s)>d))or(i and not i.pos and not i.parent and(not i.ex or i.ex>d)))then
local s=b('HGET',n,'g:'..g)local q=q(s)local s,v=ay(q,s)if s and V(a.lane,aa(q,1))>0 then
local s=redis.acl_check_cmd
if not(s('ZREM',l,'x')and s('HSET',c,'x','x')and s('ZADD',m,0,'x')and(not q.capacity or s('HSET',n,'x','x'))and(#D==0 or s('HSET',j,'x','x')))then
return redis.error_reply'NOPERM delivery permissions required'end
local c=b('HGET',k,e)if not c then
return r'missing event body'end
if not a.previous or(ao(s,true)and aO(a.previous,g)==1)then
local j
if f then
j=aV(u,e,t,E and h.rawId(e)or's:'..e,p,f,a.seed,d+q.ackTimeoutMs,c)else
b('ZREM',l,t)j=aU(u,e,g,i,a.seed,d+q.ackTimeoutMs,c,o)end
az(g,q,v,1)return{j}end elseif not a.previous then
return H and ap()or{}end end end end
local B
if E==nil then
if g=='e:pack'and redis.acl_check_cmd('HMGET',c,'seq')then
B=h.counters or b('HMGET',c,'seq','ready','timers','history','#bin')E=B[5]else
E=b('HGET',c,'#bin')end
if E and E~='2'then
return r'unsupported ID layout'end end
if W and not W[1]and not a.previous then
return{}end
if g=='e:stats'then
return h.stats()end
local t=E=='2'if not E and g=='e:pack'and not a.separate then
local d=b('HLEN',c)t=d==0
if d>0 and d<=4096 and B and not a.validateOnly and(B[2]or'0')=='0'and(B[3]or'0')=='0'and(B[4]or'0')=='0'and redis.acl_check_cmd('HKEYS',c)and redis.acl_check_cmd('HSET',c,'x','x')and redis.acl_check_cmd('HDEL',c,'x')then
local a={}for b,b in ipairs(b('HKEYS',c))do
local c=string.sub(b,1,2)if c=='P:'then
a=nil
break end
if c=='s:'then
a[#a+1]=b end end
if a then
for e=1,#a,512 do
local f=math.min(#a,e+511)local d=b('HMGET',c,unpack(a,e,f))for b=#d,1,-1 do
d[2*b]=d[b]d[2*b-1]=h.rawId(string.sub(a[e+b-1],3))end
b('HSET',c,unpack(d))b('HDEL',c,unpack(a,e,f))end
b('HSET',c,'#bin',2)E,t='2',true end end end
local function w(a)return t and h.rawId(a)or's:'..a end
local K,S,aW
local function aJ(c,e,a)if not p or not c then
return end
local c=(e and'1'or'0')..c
a=math.max(d,a)if g=='e:fail'and c==K and a>=S then
return end
b('ZADD',p,'LT',a,c)K,S=c,a end
local aK,ah,X,aq,K,S,aA
if g=='e:publish'or g=='e:pack'or g=='e:prime'or g=='e:renew'then
function aK(d,e,a,i,j,h)local f=not a.pos and not a.lane and a.grace==0 and a.body==d
local f=f and'#'..string.char(#i)..d..o{a.kind,a.at,a.ex,a.enc or false}or o(a)local f,g,e,h={w(d),e,'e:'..d,f},{},a.ex and{},(a.at and'1|'or'0|')..M(j)..':'..h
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
b('ZADD',m,unpack(e))end
b('ZADD',l,unpack(g))aJ(a.lane,a.at,j)end
local function d(a,b)for a,a in ipairs(a)do
if a=='*'or b==a or(string.sub(a,-2)=='.*'and string.sub(b,1,#a-1)==string.sub(a,1,-2))then
return true end end
return false end
local function e(a)local a,c,d,e=F('a:'..a)or{},{},true,0
local f
if#a>=2 and#a<=16 and redis.acl_check_cmd('HMGET',n,'x')then
local c={}for a,b in ipairs(a)do
c[a]='f:'..b end
f=b('HMGET',n,unpack(c))end
for b,a in ipairs(a)do
local a=Y(a,f and f[b])c[b]=a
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
function ah(d,c)local b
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
function X(c,d,g)if a.fair then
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
function aq(b,a)if a and redis.acl_check_cmd('HSET',n,'x','x')then
N('route:'..b,a)end end
if a.requiredGroups or a.routes or a.fair or(g=='e:publish'and(#a.items>1 or a.items[1][9]))then
local d,c,a
function K(e,g,f)if a~=f then
d,c,a={},{},f end
local a=c[e]if not a then
a={}for b,b in ipairs(e)do
a[b]=true end
c[e]=a end
for c,e in ipairs(g)do
local c=d[e]if not c then
c=b('HGET',n,'n:'..f..':'..e)d[e]=c end
if not a[c]then
return false end end
return true end end
if g=='e:renew'then
return 0 end
if g=='e:prime'then
if b('HLEN',c)>0 or b('HLEN',k)>0 or b('ZCARD',i)>0 then
return 0 end
local e,c,h,j,d=unpack(q(string.sub(a.route,2)))if not _(e)then
return 0 end
local i,k=ah(e)local c=X(i,c,e)if#c==0 or#c>16 then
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
f=redis.pcall('ZCARD',s)if type(f)=='table'then
return f end else
local a=redis.pcall('LRANGE',s,0,0)if a.err then
return a end
f=#a end
if f~=0 then
return redis.error_reply'ERR orphaned compact ready index'end
if not L(a.route,e,h,j,c,l,math.huge,a.at,d,g)then
return 0 end
aq(e,k or i.update)b('HSET',u,'seq',1e8)return 1 end end
local Y
local aL=false
local s,ar,u,as,a7
if g~='e:claim'and g~='e:ack'then
function s(a,b)local a=redis.pcall(a,b)if type(a)=='table'then
return a end end
function ar(a)return not a or(a=='0'or(#a<=15 and string.match(a,'^%-?[1-9]%d*$')))end
function u(a)local a=redis.pcall('ZRANGEBYSCORE',a,'-inf',d,'LIMIT',0,1)if a.err then
return a end
if a[1]then
aL=true end end
function as(a,b)Y=h.bodies or redis.pcall('HLEN',k)if type(Y)=='table'then
return Y end
return s('ZCARD',l)or(not a and b and s('ZCARD',m))or(a and(u(m)or u(i)or s('ZCARD',y)))or(p and s('ZCARD',p))end
function a7()if B then
return unpack(B,1,4)end
if redis.acl_check_cmd('HMGET',c,'seq')then
return unpack(b('HMGET',c,'seq','ready','timers','history'))end
return b('HGET',c,'seq'),b('HGET',c,'ready'),b('HGET',c,'timers'),b('HGET',c,'history')end end
local a8,a9=(a.grace or 0)>0 and'",false,false,false,'..a.grace..']'or'"]',string.find(ARGV[2],'\\',1,true)local function aX(b,a,d,c,e,f)local g=a9 and string.sub(o(a[3]),2,-2)or a[3]return a[2]..'!["'..b..'","'..g..'",'..(a[4]or'false')..','..(d or'false')..(a[7]and',true,"'or',false,"')..c..a8,A and A.entry(b,a[3],a[4],c,a[1],e,f)or G(b,a[4])..c..':'..a[1]end
h.fair,h.compact,h.share=A,aX,aK
if J and not a.validateOnly then
local b=redis.acl_check_cmd
if not(b('HSET',c,'x','x')and b('HSET',k,'x','x')and b('HINCRBY',c,'seq',1)and b('ZADD',l,0,'x')and(not a.ttl or b('ZADD',m,0,'x'))and b('PERSIST',c)and b('PERSIST',i))then
return redis.error_reply'NOPERM publication permissions required'end end
if J and not a.validateOnly and not p and not a.packed then
local e=a.items[1]local g=e[1]S,aA=ah(a.lane,h.route)local f,j=X(S,e[3],a.lane),w(g)if#f>0 and#f<=64 and b('HEXISTS',c,j)==0 then
if K and((a.requiredGroups and not K(f,a.requiredGroups,a.lane))or(e[9]and not K(f,e[9],a.lane)))then
return r'required consumer group missing or not subscribed'end
local n,h=f[1],as(false,a.ttl)if h then
return h end
if not _(a.lane)then
return r'lane closed to publishing'end
local h=redis.pcall('HINCRBY',c,'seq',1)if type(h)=='table'then
return h end
aq(a.lane,aA or S.update)av(k,c,i,nil,Y)local i=e[4]or d
local d=a.ttl and i+a.ttl or false
b('HSET',k,g,U(1))if#f>1 then
aK(g,e[2],{kind=e[3],at=e[4],ex=d,refs=#f,body=g,pos=false,grace=a.grace,enc=e[7]},f,i,z(h)..'0001')else
local a,e=aX(n,e,d,M(i)..':'..z(h)..'0001')b('HSET',c,j,a)b('ZADD',l,0,e)if d then
b('ZADD',m,d,v(n,g))end end
if A then
A.join()end
return{1}end end
if g=='e:publish'and not h.bulk then
function h.bulk(d,e,a)for c=1,#a,2048 do
b(d,e,unpack(a,c,math.min(#a,c+2047)))end end end
local aB,u='{\n"lane":"',',\n"groups":'local ai
local function L(d,a)if a~=0 then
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
b('ZREM',l,g)b('ZADD',m,j,v(f,d))b('HSET',c,'r:'..i,d,'P:'..d,k)L('ready',1-e)if not h then
L('timers',e-1)end end end
local B
function aC(c,C,r,h,s,H,I,l,i,x,A)local e,m,j,p,D,E=string.sub,string.byte,string.find,string.match,x or g=='e:pages'or(a.coalesced and#h==1),x and h or h[1]local t,f=m(c,1,2)if(t~=126 and t~=33)or not f or f<1 or f>64 or f>l then
return end
if a.coalesced and not a.tail and f~=a.perRoute then
return end
local F=2+f*16
local v,y=F+1+(t==33 and f*3 or 0),aB..a.lane..'","refs":'if e(c,v,v+#y-1)~=y then
return end
local l=j(c,',',v+#y,true)if not l or m(c,l+1)~=9 then
return end
local z,w=nil,l+2
if m(c,w+1)==99 then
if D then
return end
z,w=p(c,'^"clock":"(%d+)",()',w)if not z then
return end end
local g,m,n=p(c,'^"n":(%d+),"bytes":(%d+),()',w)if not n or tonumber(g)~=f then
return end
local m,g=tonumber(m),j(c,',\t',l+2,true)local G=g and j(c,',\t',g+2,true)local g=G and j(c,u,G+2,true)if not g then
return end
A=A or e(C,#E+4,-39)local A='"body":"'..r..'","order":"'..A..'"'if e(c,n,n+#A-1)~=A then
return end
if t==33 then
local a=tonumber((p(c,'^,"latest":(%d+),',n+#A)))if not a or a>d then
return end end
local n=e(c,G+2,g-1)local p=tonumber((p(n..',','"ex":(%d+),')))if(p and p<=d)or(not p and not j(n,'"ex":false',1,true))then
return end
if(j(n,'"at":false',1,true)~=nil)==a.scheduled then
return end
local G,A
if D then
G,A=j(c,'"'..E..'":"r"',g+#u,true)if not A then
return end else
if tonumber(e(c,v+#y,l-1))~=#h then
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
m=m*#h end
if(H>1 or a.coalesced)and m>I then
return false end
local b=b('HGET',k,r)if not b then
return end
local k,q=e(c,3,F),t==33 and e(c,F+1,v-1)if not D then
local j=ai.sharedLease(h,s)local x={body=r,groups=not j and{},ex=p,clock=j and z}local t,y=ai.grant(x,h,s,i,C,0,f)local v=#i.fields
i.fields[v+1]='P:'..r
if j then
i.fields[v+2]=e(c,1,g-1)..j..t..'"}}'else
local a
if z then
if p then
i.t=i.t+1-#h end
a=e(c,1,l+1)..e(c,w,g+#u-1)else
a=e(c,1,g+#u-1)end
i.fields[v+2]=a..o(x.groups)..'}'end
if a.coalesced then
local a={}for b,c in ipairs(s)do
a[b]=d+c.ackTimeoutMs end
return{'{'..n..'}',b,k,q,t,a},f,m end
local a='{'..n..',"roots":"'..t..'","first":1,"count":'..f..',"due":'..y..'}'return{a,b,k,q},f,m end
if not B or a.workers then
local a=a.workers and a.workers[a.offset+1]or a.worker
B=a and',"worker":'..o(a)or''end
local a,d=x or ai.jointRoot(),d+(x and s or s[1]).ackTimeoutMs
local g='"root":"'..a..'","due":'..d
local c=e(c,1,A-3)..'{'..g..B..'}\n'..e(c,A+1)aY(E,C,r,f,p,a,d,c,i)return{'{'..n..','..g..'}',b,false,k,q},f,m end end
local aj,ab,ak
if g=='e:claim'and t and a.decode and a.limit>1 and a.limit<=64 and not a.fair and not h.tried and not a.previous and not a.ids then
local e=redis.acl_check_cmd
if e('HGET',j,'x')and e('HMGET',j,'x')and e('HGET',n,'x')and e('ZRANGEBYLEX',l,'-','+')and e('ZRANGEBYSCORE',m,'-inf',d)and e('ZRANGEBYSCORE',i,'-inf',d)and not b('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,1)[1]and not b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,1)[1]then
R=R or b('HGET',n,'n:'..a.lane..':'..a.name)ab=h.raw or R and b('HGET',n,'g:'..R)if not ab then
return r'unknown consumer group'end
local f='['..G(R,a.scheduled)W=b('ZRANGEBYLEX',l,f,f..M(d)..'~','LIMIT',0,1)local f=W[1]if not f then
return{}end
local g,d,i=string.byte(f,-37)==64 and string.sub(f,-37)aj=g and b('HGET',c,'P:'..g)or nil
if aj and string.byte(aj,2)==a.limit then
local b
d=h.policy or q(ab)b,i=ay(d,ab)if not b then
return{}end
ak=V(a.lane,aa(d,a.limit))if ak==0 then
return H and ap()or{}end end
if not(ao(e,true)and e('HGET',k,'x')and e('HSET',j,'x','x')and e('HSET',n,'x','x'))then
W,aj,ab,ak=nil,nil,nil,nil elseif ak==a.limit then
local a=string.sub(a.seed,1,14)..'8'..string.sub(a.seed,16,34)local a=aC(aj,f,g,R,d,1,C,ak,nil,a)if a then
az(R,d,i,ak)return{a}end end end end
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
local e=o(a)a.lo=c
a.hi=d
return b..string.sub(e,2)end
local function ac(b,a,j,k,r,f,l)if string.byte(b,a+1)~=10 then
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
local function J(a,c)if a.patch then
local b,d,e,c=unpack(a.patch)local c=a.groups[c]return string.sub(b,1,d)..(a.sparse and B(c)or o(c))..'\n'..string.sub(b,e)end
local b=a.schedule
if not a.bin and not b then
return o(a)end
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
local b='"n":'..a.n..',"bytes":'..a.bytes..',"body":'..o(a.body)..',"order":"'..a.order..'"'if a.clock then
b='"clock":"'..a.clock..'",'..b end
if a.latest then
b=b..',"latest":'..a.latest end
local g,h='"ref":"'..a.ref..'",',a.ttl and',"ttl":'..a.ttl or''d=aB..e..'","refs":'..f..',\t'..b..',\t'..g..'"grace":'..a.grace..',"due":'..a.due..',"seq":"'..a.seq..'","enc":true,\t"ex":'..tostring(a.ex)..',"at":'..tostring(a.at or false)..',"kind":'..o(a.kind)..(a.fair and',"fair":'..o(a.fair)or'')..h..',"bin":true'..u..c..'}'else
d=aB..e..'","refs":'..f..','..string.sub(o(a),2,-2)..u..c..'}'end
a.lane=e
a.refs=f
a.groups=b else
d=o(a)end
local c=f..string.char(a.n)..(a.bin and e or'')..(b or'')..d
a.ids=e
a.schedule=b
return c end
local B,Z
local function a_()if Z>0 then
local a={}for b,c in pairs(B)do
a[#a+1]=b
a[#a+1]=J(c)end
b('HSET',c,unpack(a))end
B=nil
Z=0 end
local function bc(a)local b,b=next(a.groups)local c=b.parts
for b=1,#a.singles,48 do
c[#c+1]={first=string.byte(a.singles,b)-47,n=1,root=string.sub(a.singles,b+1,b+34),due=tonumber(string.sub(a.singles,b+35,b+47)),worker=a.owner}end
a.singles=nil
a.owner=nil
return a end
local function N(b,c,e)if b.singles and(g~='e:claim'or a.limit~=1 or not a.decode or not c or not b.groups[c]or(e~=1 and e~=false)or b.owner~=a.worker or(b.ex and b.ex<=d)or tonumber(string.sub(b.singles,36,48))<=d)then
return bc(b)end
return b end
local s,al
local function u(d,a,i,e,f,g,j)if B and B[d]then
return B[d]end
if a and a==al and g==1 and e and s.groups[e]then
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
local b=e and d>2 and ac(a,h+1,b,e,f,g,j)if not b then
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
return N(b,e,g)end
return b end
local a=q(a)if a.singles then
return N(a,e,g)end
return a end
if g=='e:frame'then
if a.due<=d or b('HGET',c,'r:'..a.root)~=a.body then
return false end
local c=u('P:'..a.body)if not c or not c.seq or c.separate or not c.bytes or c.bytes>65536 or a.frame~=G(c.lane,c.at)..'r'..(a.shardIndex or 0)..c.body..c.seq then
return false end
return{b('HGET',k,a.body),c.ids,c.schedule or false}end
local function ac(f,d)local e=(d.bin or d.schedule)and J(d)or o(d)b('HSET',c,f,e)if d.sparse and not d.patch and g=='e:claim'and a.limit==1 then
s,al=d,e end end
local function aM(b,a)if a.kind then
return'e:'..a.id end
return'd:'..b end
local function al(e,a,d,g,f,h)local i=f=='retry'or f=='redrive'if not aW and i then
b('HDEL',c,'#idle')aW=true end
local f=M(g)..':'..f
a.key=G(a.gid,d.at)..f..':'..a.id
a.state='r'if h then
b('HSET',c,w(a.id),h,aM(e,a),o(a))else
ac(aM(e,a),a)end
b('ZADD',l,0,A and not i and A.entry(a.gid,d.kind,d.at,f,a.id)or string.find(d.kind,'#%d+#.')and a.gid..'|3|'..f..':'..a.id or a.key)aJ(d.lane,d.at,g)if d.ex then
b('ZADD',m,d.ex,e)end end
local function bi(d,a)if a then
local d=string.byte(a)==126 and 34 or 44
for d=d,#a,36 do
b('HDEL',c,'t:'..string.sub(a,d,d+35))end end
b('HDEL',c,w(d))b('ZREM',i,d)end
local function aD(c,b)local a=q(string.sub(b,45))local b={id=c,gid=a[1],kind=a[2],at=a[3],ex=a[4],enc=a[5],refs=1,grace=a[10]or 0,body=c,pos=false,signature=string.sub(b,1,43)}if a[6]then
b.state='r'b.attempt=0
b.key=G(b.gid,b.at)..a[6]..':'..c else
b.state='i'b.attempt=1
b.receipt=a[7]b.due=a[8]b.worker=a[9]or nil end
return b end
local function at(a)if a.signature then
b('HSET',c,w(a.id),a.signature)a.signature=nil end end
local s
local function N(e,d,a,f,g)if not f then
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
b('ZREM',m,f)a.refs=a.refs-1
if a.refs>0 then
ac('e:'..e.id,a)return end
if not a.pos or b('HINCRBY',c,'f:'..a.body,-1)==0 then
b('HDEL',k,a.body)x=true
if a.pos then
b('HDEL',c,'f:'..a.body)end end
if a.grace==0 then
local d=g or w(e.id)if e==a then
b('HDEL',c,d,'e:'..e.id)else
T.drop(e.id,d,h or b('HGET',c,d))end else
if e.signature then
at(e)else
b('HDEL',c,'e:'..e.id)end
b('ZADD',i,d+a.grace,e.id)end end
local function a0(g,d,a,f,e,h)if a.parent then
return s().finishSparse(g,d,a,f)end
e=e or w(d.id)if d.signature then
return T.single(g,d.id,e,d.signature,f,a.grace)end
if d==a and a.grace==0 and not a.pos then
b('HDEL',c,'t:'..f,e,'e:'..d.id)b('ZREM',m,g)b('HDEL',k,d.id)x=true
return end
if a.grace>0 or a.refs>1 then
local h=(h or b('HGET',c,e))..f
if a.refs>1 then
a.refs=a.refs-1
T.shared(g,d.id,o(a),e,h,f)return end
b('HSET',c,e,h,'t:'..f,'+'..g)else
b('HDEL',c,'t:'..f)end
aN(g,d,a,e,h)end
if g=='e:ack'and#a.ids==1 and not h.done and string.byte(a.ids[1],15)==52 then
local j=a.ids[1]local e,f=b('HGET',c,'t:'..j),b('HGET',n,'n:'..a.lane..':'..a.name)if not f then
return r'unknown consumer group'end
if not e then
return 0 end
local g=string.sub(e,-36)if string.byte(e)==43 then
if a.turn or string.sub(e,2,#e-37)~=f then
return 0 end
local a=b('ZSCORE',i,g)return(not a or tonumber(a)>d)and 1 or 0 end
if string.sub(e,1,#e-37)~=f then
return 0 end
local k=w(g)local l=b('HGET',c,k)local b,a=N(e,g,l)if b and a and b.gid==f and b.state=='i'and b.receipt==j and b.due>d and not a.parent and not a.pos and a.body==g then
local d=redis.acl_check_cmd
if not h.canRelease(d)or((a.refs>1 or a.grace>0)and not d('HSET',c,'x','x'))or(a.refs==1 and a.grace>0 and not d('ZADD',i,0,'x'))then
return redis.error_reply'NOPERM delivery permissions required'end
a0(e,b,a,j,k,l)return 1 end end
local function a1(e,a,c,f,d)at(a)a.state='x'a.reason=f
a.failed=d
if c.enc and not a.bytes then
a.bytes=c.bytes
if not a.bytes and redis.acl_check_cmd('HGET',k,c.body)then
a.bytes=Q(b('HGET',k,c.body),true)end end
a.key=a.gid..'|'..z(d)..':'..a.id
b('ZADD',y,0,a.key)ac(aM(e,a),a)end
local function T(d,a)b('HDEL',c,'t:'..a.receipt)b('ZREM',m,d)a.receipt=nil
a.due=nil end
local function a2(c,a,b,e,g,f)if a.receipt then
at(a)T(c,a)end
if g==false then
a.attempt=a.attempt-1
a.worker=nil
return al(c,a,b,f,'retry')end
local h=f+math.min(e.retryMaxMs,e.retryDelayMs*2^math.min(40,a.attempt-1))if a.attempt<=e.maxRetries and(not b.ex or math.max(h,d)<b.ex)then
al(c,a,b,h,'retry')else
a1(c,a,b,g,f)end end
local function aD(e,a,c,f)if a.state=='i'and a.due<=d then
a2(e,a,c,f,'ack_timeout',a.due)return true elseif a.state=='r'and c.ex and c.ex<=d then
b('ZREM',l,h.readyKeys(a,c))b('ZREM',m,e)if f.required or a.attempt>0 then
a1(e,a,c,'expired',c.ex)else
aN(e,a,c)end
return true end
return false end
local T
local function bd(c)local d,b='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_',{}local function a(a)return string.sub(d,a+1,a+1)end
for d=1,30,3 do
local c,d,e=string.byte(c,d,d+2)b[#b+1]=a(bit.rshift(c,2))..a(bit.band(c,3)*16+bit.rshift(d,4))..a(bit.band(d,15)*4+bit.rshift(e,6))..a(bit.band(e,63))end
local c,d=string.byte(c,31,32)b[11]=a(bit.rshift(c,2))..a(bit.band(c,3)*16+bit.rshift(d,4))..a(bit.band(d,15)*4)return table.concat(b)end
local be=t and'packet-reference:'or'p:'local function at(d,e,a)for c=1,#a,512 do
b(d,e,unpack(a,c,math.min(#a,c+511)))end end
local function bf(a)if a.vectors then
local e=#a.vectors==1 and a.vectors[1]or table.concat(a.vectors)for f=1,#e,8192 do
local d=math.min(512,(#e-f+1)/16)local g={struct.unpack(string.rep('c16',d),e,f)}if f+8192>#e then
while#a>0 and d<1024 do
d=d+1
g[d]=a[#a]a[#a]=nil end end
b('HDEL',c,unpack(g,1,d))end end
at('HDEL',c,a)end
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
at('ZREM',l,a.ready)end
if a.next then
at('ZADD',l,a.next)end
if#a.fields>0 then
at('ZADD',m,a.timers)at('HSET',c,a.fields)L('ready',a.r)L('timers',a.t)end end
local function bg()local d={}for b,a in ipairs(a.ids)do
if string.byte(a,15)~=56 or string.byte(a,35)~=35 then
return end
d[b]='r:'..string.sub(a,1,34)end
if not redis.acl_check_cmd('HMGET',c,'x')then
return end
local a=b('HMGET',c,unpack(d))return d,a end
local bh,aE,a6
if a.ids or a.previous then
function bh(w,q,F,e)local n,z,D,A,B,G,C,r=string.sub,string.find,string.byte,string.match,'{\n"lane":"'..a.lane..'","refs":1,\t"n":',',\n"groups":{"'..w..'":{"root":"',{},0
local t,s,j,u
for g,h in ipairs(q)do
local e,E=e[g],a.ids[g]if not e then
return end
local l,f=D(e,1,2)if(l~=126 and l~=33)or not f or f<1 or f>64 or f~=tonumber(n(E,36))then
return end
local l=3+(l==33 and 19 or 16)*f
if n(e,l,l+#B-1)~=B then
return end
local p,H,l=A(e,'^(%d+),"bytes":(%d+),"body":"()',l+#B)if tonumber(p)~=f or n(e,l,l+36)~=h then
return end
local y=z(e,',\t"ref":',l+37,true)if not y then
return end
local p,l=A(e,'^,\t"ref":"([@#]%d+)","grace":(%d+),',y)if not p then
return end
local B=l~='0'if(B and D(p)~=35)or(g>1 and B~=(j~=nil))then
return end
local D=n(E,1,34)local y,y=z(e,G..D..'","due":',y,true)local A=y and A(e,'^(%d+)[,}]',y+1)if not A or tonumber(A)<=d or z(e,'\n',y+1,true)~=#e-2 or n(e,-2)~='}}'then
return end
C[g]=v(w,h)if B then
l=tonumber(l)local d=d+l
local e='~'..n(e,2,2+16*f)..o{n=f,bin=true,enc=true,bytes=tonumber(H),lane=a.lane,refs=0,body=h,ref=p,grace=l,untilMs=d,groups={[w]='+'..D}}if#q==1 then
b('ZREM',m,C[g])L('timers',1-f)b('HSET',c,'P:'..h,e)b('ZADD',i,d,h)L('history',f-1)b('HDEL',k,h)x=true
return f end
if not j then
j,u={},{}end
local a=g*2
j[a-1]=d
j[a]=h
u[a-1]='P:'..h
u[a]=e else
if not t then
t,s={},{}end
t[g]=n(e,3,2+16*f)local a=g*3
s[a-2]='P:'..h
s[a-1]=be..p
s[a]=F[g]end
r=r+f end
b('ZREM',m,unpack(C))L('timers',#q-r)if j then
b('HSET',c,unpack(u))b('ZADD',i,unpack(j))L('history',r-#q)end
b('HDEL',k,unpack(q))x=true
if j then
return r end
x=b('HLEN',k)==0
if not x or b('ZCARD',i)>0 or redis.pcall('ZCARD',l)~=0 or redis.pcall('ZCARD',m)~=0 or redis.pcall('ZCARD',y)~=0 then
s.vectors=t
bf(s)elseif not p and g=='e:ack'and#q==1 then
b('DEL',c)x=false end
return r end
function aE(h,i,j,k,n,l,e,f,o)f=f or b('HGET',c,'r:'..i)if not f then
return false end
local p=not B and g~='e:fail'and h
local e=u('P:'..f,o,false,p,a.lane,false,e)if not e then
return false end
if e.settled then
b('ZREM',m,v(h,f))L('timers',1-e.n)b('HSET',c,'P:'..f,e.settled)return e.n end
if a.whole then
local b=e.groups[h]if e.lane~=a.lane or e.sparse or k~=0 or j~=e.n or type(b)~='table'or b.root~=i or b.due<=d then
return 0 end end
if k>=e.n then
return 0 end
if not e.sparse then
local a=e.groups[h]if type(a)=='string'and a=='+'..i then
if n or g~='e:ack'or(e.untilMs and e.untilMs<=d)then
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
return s().settleLoaded(f,e,h,i,j,k,n,l)end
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
local at,aY={L,aY,aC,G,v,z,bc,be,at,bf,a3,a4,a5,bg},{}s=function(A)if ai and not A then
return ai end
local z,aw,aI,E,s,I,aC,W,v,af,aj,R,aK,aG=unpack(at)local function f(b,a)if b.bin then
return aZ(string.sub(b.ids,16*a-15,16*a))end
return string.sub(b.ids,36*a-35,36*a)end
local function X(a,b)if a.fair then
return h.frameEntry(a,b,0)end
return E(b,a.at)..a.order..':'..a.body end
if A then
local function n(q,o,c,u,g,v,i)local j,n=c[2],c[3]if n==nil then
n=a.ttl end
local r,e='@'..c[1],a.at or d
local c,w={n=j,lane=a.lane,bin=t,kind=a.kind,body=r,at=a.at,fair=a.member,separate=a.separate,enc=not a.separate or a.enc,seq=o,refs=#q,groups=i.groups,grace=a.grace},not a.immediateFrames or u>a.immediateFrames
if w and a.mins and(a.at or a.immediateFrames)then
e=a.mins[u]if a.maxes[u]~=e then
c.schedule=string.sub(ARGV[#ARGV],3*g-2,3*(g+j-1))c.ttl=n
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
c.ttl=n
c.latest=b[d[j]]end
c.at=e end
c.due=e
c.ex=n and e+n or false
if c.ex and c.ex<=d then
aL=true end
local n=e
if a.coalesce then
n=math.max(e,d)if c.latest and c.latest>n then
n=math.min(c.latest,n+a.coalesce)if c.ex then
n=math.min(n,c.ex-1)end end end
c.order=I(n)..':'..o
local e=i.fields
local d,o=#e,(T and'#'or'@')..string.gsub(o,'^0+','')c.ref=o
e[d+1]=W..o
e[d+2]=T and r..string.sub(T,32*g-31,32*(g+j-1))or r
d=d+2
if t then
local a=g+j-1
for a=g,a-3,4 do
e[d+1]=v[a]e[d+2]=o
e[d+3]=v[a+1]e[d+4]=o
e[d+5]=v[a+2]e[d+6]=o
e[d+7]=v[a+3]e[d+8]=o
d=d+8 end
for a=a-j%4+1,a do
e[d+1]=v[a]e[d+2]=o
d=d+2 end else
for a=1,j do
e[d+2*a-1]=v[g+a-1]e[d+2*a]=o..string.format('%02d',a-1)end end
c.ids=ba(g,g+j-1)if#q<=16 then
local b,d=i.ready,i.timers
if#q>=2 and i.initial and(p or a.coalesce)and not c.times then
c.clock=q[1]if c.ex then
i.timerExtra=i.timerExtra+#q-1 end end
local f=#b
for a,e in ipairs(q)do
b[f+2*a-1]=0
b[f+2*a]=c.fair and h.queued(c,e)or X(c,e)if c.ex and(a==1 or not c.clock)then
local a=#d
d[a+1]=c.ex
d[a+2]=s(e,r)end end else
for a,a in ipairs(q)do
b('ZADD',l,0,X(c,a))if c.ex then
b('ZADD',m,c.ex,s(a,r))end end end
if c.separate then
local a={}c.bytes=0
for b=g,g+j-1 do
c.bytes=c.bytes+Q(U(b),c.enc)a[#a+1]=f(c,b-g+1)a[#a+1]=U(b)end
b('HSET',k,unpack(a))else
c.bytes=Q(U(u),true)i.bodies[#i.bodies+1]=r
i.bodies[#i.bodies+1]=U(u)end
e[#e+1]='P:'..r
e[#e+1]=J(c,i.initial)return n,c.ex end
local function u(c,b,j)local e,k,i=1,0,{}c.unseen={}local function l()return b..string.format('%04d',e)end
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
h.fair.note(c,b[2],a)end end
local a,b=n(f,l(),g,m,e,j,c)local a=(g[2]-1)*#f
k=k+a
if b then
c.timerExtra=c.timerExtra+a end
e=e+g[2]else
local g,k=aZ(string.sub(ARGV[3],16*e-15,16*e)),b[4]or d
local d,n=a.ttl and k+a.ttl or false,b[1]..'#'..b[3]..'#'..b[2]if#f>1 then
c.unseen[#i+1]=j[e]i[#i+1]={g,b[7],{kind=n,at=b[4],ex=d,refs=#f,body=g,pos=false,grace=a.grace,enc=b[6]},f,k,l()}else
local a,c,i,b,h=c.fields,c.ready,c.timers,h.compact(f[1],{g,b[7],n,b[4],[7]=b[6]},d,I(k)..':'..l())a[#a+1]=j[e]a[#a+1]=b
c[#c+1]=0
c[#c+1]=h
if d then
i[#i+1]=d
i[#i+1]=s(f[1],g)end end
c.bodies[#c.bodies+1]=g
c.bodies[#c.bodies+1]=U(m)e=e+1 end end
a.member=nil
return k,i end
local function e(f,q,r,w)local g,j,i,e=1,1,0,{fields={},ready={},timers={},bodies={},timerExtra=0}local s
if a.fair then
i,s=u(e,q,r)end
for h=1,a.fair and 0 or a.routes and#a.routes or 1 do
local c,d=#a.frames
if a.routes then
local b=a.routes[h]d=b.head
a.lane,a.kind,a.at,c,f=b[1],b[2],b[3],b[5],(d or b).dest
a.immediateFrames=b[4]>=j and b[4]or nil end
local b
if not d then
e.groups={}for a,a in ipairs(f)do
e.groups[a]='r'end
e.initial=t and not a.separate and o(e.groups)end
for c=j,c do
local d=a.frames[c]local h,j=n(f,q..string.format('%04d',g),d,c,g,r,e)if p and(not a.immediateFrames or c>a.immediateFrames)and(not b or h<b)then
b=h end
g=g+d[2]local a=(d[2]-1)*#f
i=i+a
if j then
e.timerExtra=e.timerExtra+a end end
if a.routes then
a.routes[h].due=b else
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
v('HSET',k,e.bodies)v('ZADD',l,e.ready)v('ZADD',m,e.timers)if a.fair then
for a,a in ipairs(s)do
h.share(unpack(a))end
h.fair.join()elseif p and a.routes then
local e,c=0,{}for a,a in ipairs(a.routes)do
if a[4]>e then
c[#c+1]=d
c[#c+1]='0'..a[1]end
c[#c+1]=math.max(d,a.due)c[#c+1]=(a[3]or a[4]>e)and'1'..a[1]or'0'..a[1]e=a[5]end
b('ZADD',p,'LT',unpack(c))elseif p then
if a.immediateFrames then
aJ(a.lane,false,d)end
aJ(a.lane,a.at or a.immediateFrames,e.due)end
return i,e.timerExtra end
return e end
local function L(b,a)if t then
return string.sub(b.ids,16*a-15,16*a)end
return's:'..string.sub(b.ids,36*a-35,36*a)end
local function ak(a)local b={}for c=1,a.n do
b[c]=f(a,c)end
return unpack(b)end
local function ab(a,b)return a..string.format('%02x',b-1)end
local function ag(a,c,b)a[#a+1]='P:'..c
a[#a+1]=W..b.ref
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
local function al(c,a)local d={}ag(d,c,a)af(d)if a.grace>0 and b('ZREM',i,c)>0 then
z('history',1-a.n)end end
local A
local function D(d)A=A or{}local a=A[d]if not a then
local b=b('HGET',c,W..d)if not b then
error'Missing digest vector'end
a={key=string.sub(b,1,37),vector=b,slots={}}A[d]=a end
return a end
local function aJ(a)if string.byte(a)==35 then
return D(t and a or string.sub(a,1,-3)).key end
if string.byte(a)==64 then
return b('HGET',c,W..(t and a or string.sub(a,1,-3)))end end
local function ao(a,b,c)if not t then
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
local function ap(b,d,c,f)local e=(c or t)and b or string.sub(b,1,-3)local a=D(e)if not a.event then
local b=f or u('P:'..a.key)if not b or b.body~=a.key or b.ref~=e or#a.vector~=37+32*b.n then
error'Invalid digest vector'end
a.event=b end
local b=c and c-1 or ao(a,b,d)if not b or b<0 or b>=a.event.n or L(a.event,b+1)~=d then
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
local d=b('HGET',c,W..g)local c=d and u('P:'..d)if not c or not c.bin or c.ref~=g or c.lane~=m[1]or c.kind~=m[2]or c.fair then
return 0 end
local b=b('HGET',k,d)if not b then
return 0 end
j=j+Q(b,true)if j>16777216 then
return 0 end
a={event=c,times=bb(c),slots={}}n[g]=a
l[#l+1]={b,a.slots}end
local b,c,e=ao(a,e,h[f]),a.event,a.slots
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
if b('HLEN',k)==0 and b('ZCARD',i)==#a and redis.acl_check_cmd('DEL',c,i)then
b('DEL',c,i)return end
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
v('HDEL',c,a)b('ZREM',i,unpack(e))end
local d,a,g,c=g and#e>1 and b('HMGET',c,unpack(f)),{},{},0
for b,e in ipairs(e)do
local b=u(f[b],d and d[b])if b and b.grace>0 then
ag(g,e,b)a[#a+1]=e
c=c+1-b.n end end
if#a>0 then
af(g)b('ZREM',i,unpack(a))z('history',c)end end end
local function ax(a,b,c)local d=a.groups[b]if a.sparse then
return d and d.key==c end
return d=='r'and(X(a,b)==c or(a.fair and h.queued(a,b)==c))end
local w
local function az(c,i,l,e,h,d)local j
local i={bin=c.bin,kind=c.kind,fair=c.fair,at=c.at,ex=c.ex,root=i,due=l,separate=c.separate,enc=c.enc,first=e,count=h,map=c.map,times=c.times,ttl=c.ttl}if g=='e:claim'and h and h<c.n and not c.separate and c.bytes then
local d=E(c.lane,c.at)..'r'..(a.shardIndex or 0)..c.body..c.seq
i.frame=d
if(a.cache or c.reader)and redis.acl_check_cmd('HEXISTS',k,c.body)then
if b('HEXISTS',k,c.body)==0 then
return end
if a.cache then
for a,a in ipairs(a.cache)do
if a==d then
return{o(i)}end end end
if a.flight and(a.flight==c.reader or(a.window and a.window==c.window))then
return{o(i),false,false,false,false,c.body,d}end end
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
d=b('HMGET',k,ak(c))end
for a=1,#d do
if not d[a]then
return end end elseif not d then
d=b('HGET',k,c.body)if not d then
return end end
if j then
return{o(i),d,false,c.ids,c.schedule or false,j}end
return{o(i),d,false,c.ids,c.schedule}end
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
local function Y(a,b)return bit.band(bit.lshift(-1,a-1),bit.rshift(-1,32-b))end
local function _(a,b,c)return(a.lo and b<=32 and bit.band(a.lo,Y(b,math.min(c,32)))~=0)or(a.hi and c>32 and bit.band(a.hi,Y(math.max(b-32,1),c-32))~=0)end
local function ad(a,b)return a.special and a.special[tostring(b)]end
local function U(a,b,c)a.special=a.special or{}a.special[tostring(b)]=c end
local function S(a)if a.sparse then
return end
a.sparse=true
a.left=a.n
for d,c in pairs(a.groups)do
local b={last=a.n,parts={},nt=0}if c=='r'then
b.last=0
b.key=a.fair and h.currentEntry(a,d)or X(a,d)b.nt=a.ex and a.n or 0 elseif type(c)=='string'then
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
local function ah(a,c)local f,e=a.clock,a.clockDue or a.ex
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
b('ZADD',m,unpack(d))z('timers',1-a.refs)end end
local function G(c,g,a,f,d)if c.clock then
ah(c,d)end
if f~=a.last then
local e=a.last<c.n and(c.fair and h.frameEntry(c,g,a.last,a.key)or E(g,c.at)..I(M(c,a.last+1))..':'..c.seq..':'..c.body)or nil
if e~=a.key then
if a.key then
if d then
d.ready[#d.ready+1]=a.key else
b('ZREM',l,a.key)end end
a.key=e
if e then
if d then
local a=d.next or{}a[#a+1]=0
a[#a+1]=e
d.next=a else
b('ZADD',l,0,e)end end end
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
local c=not a.special and not _(a,b.first,d)if c then
e=e+b.n else
for b=b.first,d do
if not w(a,b)and not ad(a,b)then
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
b('ZADD',m,f,s(g,c.body))elseif a.nt>0 then
b('ZREM',m,s(g,c.body))end
z('timers',h)end
a.nt=e end
local function T(a,e,l,j)if w(a,e)then
return end
for a,a in pairs(a.groups)do
if not w(a,e)then
return end end
K(a,e)a.left=a.left-1
local g=D(a,e)local h,f=L(a,g),l or((a.grace>0 or a.separate)and f(a,g))if a.expired then
if a.grace==0 and not a.timeout then
b('HDEL',c,'e:'..f,h)return end
b('HDEL',c,'e:'..f)end
local g=a.grace>0 and ap(a.ref,h,g,a)if j then
b('HSET',c,h,g..j,'t:'..j,'+'..s(next(a.groups),f))b('ZADD',i,d+a.grace,f)if a.separate then
b('HDEL',k,f)end
return end
for h,d in pairs(a.groups)do
local a=ad(d,e)if g and not a then
for b,b in ipairs(d.parts)do
if b.first<=e and e<b.first+b.n then
a=ab(b.root,e-b.first+1)break end end end
if a and a~='-'then
if g then
g=g..a
b('HSET',c,'t:'..a,'+'..s(h,f))else
b('HDEL',c,'t:'..a)end end end
if g then
b('HSET',c,h,g)b('ZADD',i,d+a.grace,f)else
b('HDEL',c,h)end
a.released=true
if a.separate then
b('HDEL',k,f)end end
local function as(a,e,d)local c,b=a.closed,d and{}for a=1,#c,36 do
local f,g=string.byte(c,a+34,a+35)if d and _(d,f-47,g-47)then
b[#b+1]=string.sub(c,a,a+35)else
e[#e+1]='r:'..string.sub(c,a,a+33)end end
if b then
a.closed=#b>0 and table.concat(b)or nil end end
local function at(a)local e,d={lo=bit.bnot(a.lo or 0),hi=bit.bnot(a.hi or 0)},{}for a,a in pairs(a.groups)do
if a.closed then
as(a,d,e)end
local c,a=a.parts,0
for f,b in ipairs(c)do
if _(e,b.first,b.first+b.n-1)then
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
ac(d,a)return end
if not B[d]then
if Z==16 then
a_()B={}end
Z=Z+1 end
B[d]=a
return end
if B and B[d]then
B[d]=nil
Z=Z-1 end
local d={d,W..a.ref}for a,a in pairs(a.groups)do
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
b('HDEL',c,'d:'..d)ac('e:'..e.id,a)end
b('ZREM',m,d)U(h,a.slot,g or'-')end
K(h,a.slot)T(f,a.slot,e.id)if g and not w(f,a.slot)then
b('HSET',c,'t:'..g,'+'..d)end
N(f)end
local function W(a,b,c,d,e)return{parent=a.body,slot=b,lane=not a.fair and a.lane or nil,kind=h.memberKind(a,c),at=a.at and M(a,b),ex=A(a,b),grace=a.grace,body=a.separate and d or a.body,pos=not a.separate and(c-1),enc=a.enc,refs=e,bytes=not a.separate and a.bytes or nil}end
local function Z(b,d,j,c,e,k,g,h)local i=D(b,c)local a=f(b,i)local f,b=s(d,a),u('e:'..a)or W(b,c,i,a,0)b.refs=b.refs+1
ac('e:'..a,b)U(j,c,'!')local a={gid=d,id=a,attempt=0}if e then
a.attempt=1
a.worker=e.worker
a2(f,a,b,k,g,h)else
a1(f,a,b,g,h)end end
local function au(a,g)a.expired=true
local d,e,h={},{},a.timeout and I(a.timeout.due)or(not a.ttl and I(a.ex))for b=1,a.n do
if not w(a,b)then
local c=f(a,D(a,b))d[#d+1]='e:'..c
d[#d+1]=a.body..string.char(b)local a='|'..(h or I(A(a,b)))..':'..c
for b,b in ipairs(g)do
e[#e+1]=0
e[#e+1]=b..a end end end
d[#d+1]='P:'..a.body
d[#d+1]=J(a)b('HSET',c,unpack(d))v('ZADD',y,e)end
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
au(a,d)b('HDEL',c,unpack(f))b('ZREM',m,g)z('timers',1-a.n*#d)return a.n*#d end
local function aE(a,f,b)if not a.bin or a.separate or a.clock or b.last<a.n or b.special then
return end
for c,b in pairs(a.groups)do
if c~=f and _({lo=bit.bnot(b.lo or 0),hi=bit.bnot(b.hi or 0)},1,a.n)then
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
d[#d+1]=X(a,b)if a.fair and a.at then
d[#d+1]=h.queued(a,b)end
if not f or f==b then
e[#e+1]=s(b,a.body)end end
if#c==0 then
if a.grace~=0 then
return end
al(a.body,a)if a.separate then
b('HDEL',k,ak(a))else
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
b('ZREM',l,unpack(d))b('ZREM',m,unpack(e))local b=a.refs
z('ready',(1-a.n)*b)z('timers',#e-a.n*b)return#c*a.n end
local h,y={},0
local function as(a,d,e)local c,b='P:'..string.sub(a,1,-2),string.byte(a,-1)local a=h[c]or u(c)if not a or not a.expired or b<1 or b>a.n then
return end
if g=='e:dead'and not h[c]and y<16 then
h[c]=a
y=y+1 end
local c=a.groups[d]if not c or w(c,b)then
return end
local d=D(a,b)if f(a,d)~=e then
return end
return a,c,b,d end
local au,h,y
local function aU(a,e,c,f,d)local a,g,b,i=as(a,e,c)if not a then
return false end
f[#f+1]=e..'|'..I(a.timeout and a.timeout.due or A(a,b))..':'..c
K(g,b)if a.grace>0 then
T(a,b,c)else
if au~=a then
au,h,y=a,-1,-1
for a,a in pairs(a.groups)do
if a~=g then
h=bit.band(h,a.lo or 0)y=bit.band(y,a.hi or 0)if h==0 and y==0 then
break end end end end
if bit.band(b<=32 and h or y,bit.lshift(1,(b-1)%32))~=0 then
K(a,b)a.left=a.left-1
d[#d+1]='e:'..c
d[#d+1]=L(a,i)end end
N(a)return true end
local function aV(a,f,e)local a,h,h,n=as(a,f,e)if not a then
return end
local i,j=a.timeout,A(a,h)local k=i and i.due or j
local l='|'..I(k)..':'..e
local m={gid=f,state='x',id=e,failed=k,bytes=a.bytes,key=f..l}if g=='e:redrive'then
if not i or(j and j<=d)then
return end
local d,g={},1
for b,c in pairs(a.groups)do
if b~=f and not w(c,h)then
g=g+1
d[#d+1]='d:'..s(b,e)d[#d+1]=o{gid=b,id=e,state='x',key=b..l,bytes=a.bytes,attempt=1,reason='ack_timeout',failed=k,worker=i.worker}end end
local a=W(a,h,n,e,g)d[#d+1]='e:'..e
d[#d+1]=o(a)b('HSET',c,unpack(d))return m,a end
return m,{body=a.body,frame=a,parent=a.body,slot=h,enc=a.enc,ex=j}end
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
Z(a,e,b,c,nil,f,'expired',A(a,c))else
K(b,c)U(b,c,'-')T(a,c)end end
for c,c in ipairs(b.parts)do
if c.due and c.due<=d then
for d=c.first,c.first+c.n-1 do
if not w(b,d)and not ad(b,d)then
Z(a,e,b,d,c,f,'ack_timeout',c.due)end end end end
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
G(e,h,f,i)b('HSET',c,'r:'..k,e.body,'P:'..e.body,J(e))return j end
local function aC(a,c,b)local e,h=b.first,b.first+b.n-1
if not b.due or b.due<=d or _(c,e,h)then
return false end
local g,h=e<=32 and Y(e,math.min(h,32))or 0,h>32 and Y(math.max(1,e-32),h-32)or 0
if a.grace>0 then
local k=next(a.groups)if not t or not a.bin or a.separate or a.patch or a.expired or c.special or next(a.groups,k)or not a.ref or string.byte(a.ref)~=35 then
return false end
local i,j,l={},{},d+a.grace
for c=1,b.n do
local d=D(a,e+c-1)local e,f,b=L(a,d),f(a,d),ab(b.root,c)i[4*c-3]=e
i[4*c-2]=ap(a.ref,e,d,a)..b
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
local function aE(j,d,e)local a,h,g,l,m=d.f,d.v,d.a,d.lo,d.hi
if d.release then
if d.history then
b('HSET',c,unpack(d.fields))b('ZADD',i,unpack(d.history))else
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
G(a,j,h,h.last,e)if d.more then
return end
if e and a.left>0 then
local b=e.fields
b[#b+1]='P:'..a.body
b[#b+1]=J(a)else
N(a)end end
local function au(e,j,k,m,o,q,p)S(e)local h=e.groups[j]if not h then
return 0 end
if e.singles then
local a=string.find(e.singles,k,1,true)if not a or a%48~=2 or o~=0 or m~=1 then
return 0 end
local d=string.byte(e.singles,a-1)-47
if#e.singles==48 then
e.singles=nil
e.owner=nil else
e.singles=string.sub(e.singles,1,a-2)..string.sub(e.singles,a+47)end
K(h,d)T(e,d,nil,k..'00')b('HDEL',c,'r:'..k)G(e,j,h,h.last)N(e)return 1 end
for l,l in ipairs(h.parts)do
if l.root==k then
if l.due and l.due<=d then
if e.patch then
return au(u('P:'..e.body),j,k,m,o,q,p)end
as(e,j)end
if g=='e:ack'and not p and o==0 and m==l.n and m>=2 then
local a=aC(e,h,l)if a then
aE(j,a)return m end end
local n,s,r=0,false,g=='e:fail'and F('g:'..j)for g=1,m do
local m=p and p[g]or o+g-1
local g=l.first+m
if m<l.n and not ad(h,g)then
if w(h,g)then
if not q and not r then
if not w(e,g)then
n=n+1 elseif e.grace>0 and b('HEXISTS',c,'t:'..ab(k,m+1))==1 then
local a=b('ZSCORE',i,f(e,D(e,g)))if a and tonumber(a)>d then
n=n+1 end end end else
if r then
local a=a.reasons and a.reasons[ab(k,m+1)]or a.reason
Z(e,j,h,g,l,r,a,d)else
K(h,g)if not e.patch then
T(e,g)end end
n=n+1
s=true end end end
if s then
G(e,j,h,h.last)N(e)end
return n end end
if h.closed and not q and g=='e:ack'then
return aN(e,h,k,m,o,p)end
return 0 end
local function aN(a,d,e,g)S(a)local c=a.groups[d]local b=c.last
if e then
for c=b+1,a.n do
local d=D(a,c)local f=f(a,d)if not e(f,W(a,c,d,f,0))then
return c-1-b end end
return a.n-b end
for b=b+1,b+g do
K(c,b)U(c,b,'-')T(a,b)end
c.last=b+g
G(a,d,c,b)N(a)end
local function aW(a,c)local b=a.frame
local a=W(b,a.slot,D(b,a.slot),c,0)return a,b.timeout end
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
return g,Q(a,true)end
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
d=Q(b,a.enc)end
if e+d>h and(not i or g>c+1)then
return g-c-1,e end
e=e+d end
return g,e end
local function a0(b,c,g,e,h,f)local d=d+g.ackTimeoutMs
if not av(b,e,d,h,b.times and 1 or nil,b.times and b.n or nil)then
return false end
if b.clock then
ah(b,f)end
b.groups[c]={root=e,due=d,worker=a.worker}aw(c,X(b,c),b.body,b.n,b.ex,e,d,J(b),f)return true end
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
local function K(b)local c,a,d={},{},{}for e,b in ipairs(b)do
if not a[b]then
c[#c+1]=b end
d[e]=a[b]a[b]=e end
return c,a,d end
local function aw(h,w,e,o,A)if not e then
e,o=aG()if not e then
return end end
local D,t
if a.names then
o,D,t=K(o)if#o>96 then
return end end
local F,B,j,E,l,p,n,e,q,r,C={},1,0,0,0,nil,{},{},{},{},{}for b,g in ipairs(o)do
if not A or b>=B+32 then
B=b
A=aj(o,false,B,F)if not A then
return end end
local c=D and D[g]or b
if w then
h=w[c]end
local k,i=w and a.lanes[c]or a.lane,t and t[c]local b=u('P:'..g,A[b-B+1],false,not i and h,k,nil,a.ids[c])if not b or not h or b.clock or b.lane~=k then
return end
if b.settled then
n[#n+1]=s(h,g)l=l+1-b.n
j=j+b.n
e[#e+1]='P:'..g
e[#e+1]=b.settled else
local i
repeat
local e,f=b.groups[h],a.ids[c]if type(e)~='table'then
return end
local f,m,o=tonumber(string.sub(f,36)),string.sub(f,1,34),t and t[c]if b.sparse then
local a
for c,c in ipairs(e.parts)do
if c.root==m and c.n==f and c.due and c.due>d then
a=aC(b,e,c)break end end
if not a then
return end
if i and(i.first~=a.a.first or i.n~=f)then
return end
if o then
if a.release then
return end
i=a.a
aD(a)a.more=true end
p=p or{}a.gid=h
p[#p+1]=a else
if b.n~=f or e.root~=m or e.due<=d then
return end
n[#n+1]=s(h,g)l=l+1-f
b.groups[h]='+'..e.root
b.refs=b.refs-1 end
j=j+f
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
e[#e+1]=J(b)end end end end
if p then
local c={timers={},remove=n,t=0,fields=e}if g=='e:pages'and j==a.expected and not b('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,1)[1]and not b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,1)[1]then
y={}c.defer=y end
for a,a in ipairs(p)do
aE(a.gid,a,c)if g=='e:pages'and a.v.key then
U=U or{}U[a.v.key]=a.f end end
l=l+c.t
if#c.timers>0 then
b('ZADD',m,unpack(c.timers))end end
if#n>0 then
b('ZREM',m,unpack(n))end
z('timers',l)if#e>0 then
b('HSET',c,unpack(e))end
if#r>0 then
b('ZADD',i,unpack(r))z('history',E)end
if#q>0 then
v('HDEL',k,q)x=true
if next(C)then
if b('HLEN',k)==0 and b('ZCARD',i)==0 then
b('DEL',c)return j end
local a={}for b,c in pairs(C)do
ag(a,b,c)end
af(a)end end
return j end
local function aC(d)local c={}for b,e in ipairs(a.lanes)do
c[b]='n:'..e..':'..(d or a.names[b])end
local a=b('HMGET',n,unpack(c))return aw(nil,a)or-4 end
local function a1(f,c,h,j,e,l,o,n)if c.sparse then
return au(c,h,j,e,l,o,n)end
local p=c.groups[h]if n or e~=c.n or l~=0 or(g~='e:ack'and not a.whole)or p.due<=d then
return au(c,h,j,e,l,o,n)end
if c.clock then
ah(c)end
b('ZREM',m,s(h,f))z('timers',1-c.n)c.groups[h]='+'..j
c.refs=c.refs-1
if c.refs==0 then
if c.separate then
b('HDEL',k,ak(c))else
b('HDEL',k,f)end
x=true
if c.grace==0 then
al(f,c)return e end
av(c)b('ZADD',i,c.untilMs,f)z('history',e-1)end
ac('P:'..f,c)return e end
local ak,f,W,X,al,w=0,string.sub,string.byte,string.find,string.match,g=='e:pages'local Z=(w or a.coalesced or a.pages or(a.maxPages and a.maxPages>1)or(a.groups and#a.groups>=4))and redis.acl_check_cmd('HMGET',n,'x')local h,K=Z and{},Z and g=='e:dispatch'and{}local function ac(g,i)local e,c={},{}for b,b in ipairs(g)do
local b=i and b[1]or f(b,2)if h[b]==nil then
h[b]=false
e[#e+1]=b
local d='n:'..b..':'for a,a in ipairs(a.groups)do
c[#c+1]=d..a end
if K then
c[#c+1]='a:'..b end end end
local d,c=#c>0 and b('HMGET',n,unpack(c)),0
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
h[e]=b end end
if i or a.limit==1 then
return end
local c,e={},{}for a,a in ipairs(g)do
local a=h[f(a,2)]if a and not e[a]then
e[a]=#c
for a,a in ipairs(a)do
c[#c+1]='g:'..a end elseif a and K then
a.twin=true end end
if#c<=#a.groups then
return end
d=b('HMGET',n,unpack(c))for a,b in pairs(e)do
a.raw={unpack(d,b+1,b+#a)}end end
local function au()if Z then
if h[a.lane]==nil then
ac({{a.lane}},true)end
return h[a.lane]end
local d,c='n:'..a.lane..':',{}for a,e in ipairs(a.groups)do
c[a]=b('HGET',n,d..e)if not c[a]then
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
local a=a.worker and',"worker":'..o(a.worker)or''b.lease=',\n"lease":{"order":"'..aE(b)..'","due":'..b.deadline..a..',"roots":"'return b.lease end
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
local function aA(c,h,p,f,i,m,g,j,n)if not c or c.separate or c.lane~=a.lane or(not w and c.refs~=#h)or(not not c.at)~=a.scheduled then
return end
if not ax(c,h[1],n)then
return end
if i>1 and c.bytes and c.bytes>m then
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
local j,l
if a.cache and c.bin and f-e<c.n then
j=E(c.lane,c.at)..(a.shardIndex or 0)..c.body..c.seq
for a,a in ipairs(a.cache)do
if a==j then
l=c.bytes and redis.acl_check_cmd('HEXISTS',k,c.body)and b('HEXISTS',k,c.body)==1
break end end end
local b=l or b('HGET',k,c.body)if not b then
return end
local d=c.bytes or Q(b,true)if i>1 and d>m then
return false end
if c.clock then
ah(c,g)end
local i,k=aG(c,h,p,g,n,e,f)local a,h=f-e,g.fields
if y then
y[c]=nil end
h[#h+1]='P:'..c.body
h[#h+1]=J(c)if c.sparse and not w and f<c.n then
local a=M(c,f+1)if not g.nextDue or a<g.nextDue then
g.nextDue=a end end
if w then
return az(c,i,k,e+1,a,b),a,d end
local e={roots=i,frame=j,first=e+1,count=a,kind=c.kind,at=c.at,ex=c.ex,ttl=c.ttl,map=c.map,times=c.times,due=k,bin=c.bin}if l then
return{o(e)},a,d end
return{o(e),b,c.ids,c.schedule or false},a,d end
local A,Q,o=0,0,(w and(a.scan or#a.routes>2)or K and a.maxPages>1)and{}local function az(c,e,d)local a=e[d]local b=o and o[a]if not b then
local c=a and q(a)or F('g:'..c[d])if not c then
return end
local g,f=ay(c,a)if not g then
return end
if not o or not a then
e[d]=f
return c end
b={policy=c,source=f}o[a]=b end
return b.policy end
local function S(a,d,c)local b=o and o[a.raw[d]]if not b then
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
a.fields[#a.fields+1]=J(b)end
y=nil
if#a.remove>0 then
v('ZREM',m,a.remove)end end
aK(a)if#a.subscriptions>0 then
local b={}for a,a in ipairs(a.subscriptions)do
for c,d in ipairs(a.policies)do
if d.capacity then
b[#b+1]='g:'..a[c]a.raw[c]=S(a,c,d)b[#b+1]=a.raw[c]end end
a.pending=nil
a.policies=nil end
v('HSET',n,b)end end
local o
local function ah(c,b)local b=f(c,#b+1,#b+16)if b<=o then
return true end
if a.wake then
a.wake=math.min(a.wake,tonumber(b))end
return false end
local function ar(f,h,c)local g=E(f[1],true)local b=b('ZRANGEBYLEX',l,'['..h,'['..g..(a.wake and''or o)..'~','LIMIT',0,2*c)if#b==0 then
f.later=b
return b end
local e,d={},{}for b,b in ipairs(b)do
if b>=g then
if#d<c and(not a.wake or ah(b,g))then
d[#d+1]=b end elseif#e<c and ah(b,h)then
e[#e+1]=b end end
if#b<2*c or#d==c then
f.later=d end
return e end
local function aK(h,a)local g,e=h[1],math.max(3,a+1)local a=b('ZRANGEBYLEX',l,'['..g..'|0|','['..g..'|1|~','LIMIT',0,e)local c=#a
local d=c
while d>0 and W(a[d],#g+2)==49 do
d=d-1 end
if d==c then
return{[false]=a}end
local e={[false]={unpack(a,1,d)},[true]={unpack(a,d+1)},partial=c==e}if e.partial or d==0 then
return e end
for b=1,c do
a[b]=f(a[b],#g+1)end
for d=2,#h do
local d=h[d]local b=b('ZRANGEBYLEX',l,'['..d..'|0|','['..d..'|1|~','LIMIT',0,c+1)if#b~=c or b[1]~=d..a[1]or b[c]~=d..a[c]then
return e end
for c=2,c-1 do
if f(b[c],#d+1)~=a[c]then
return e end end end
e.aligned=true
return e end
local function ay(a,b)local c
while#a>0 do
local b=f(a[#a],b+1,b+16)if b<=o then
break end
c=b
a[#a]=nil end
return c end
local function S(z,y)H=false
local e=au()if not e then
return-4 end
local h,s,t,q,i,r=nil,e.policies or{},e.raw or{},e.pending,a.perRoute and math.min(a.perRoute,a.limit-A)or(a.limit-A),g=='e:dispatch'local j
o=o or I(d)local v=math.min(96,math.floor(512/#e))-Q
if v<=0 then
return false end
local p=a.coalesced and 2 or(g=='e:joint'and i==1)and 1 or math.min(v,math.ceil(i/64)+(w and 1 or 4))if e.twin==true then
e.twin=aK(e,p)end
local g=e.twin and e.twin[a.scheduled]if g and a.scheduled and e.twin.partial and#g<p then
g=nil end
local B=g and e.twin.aligned and#g<=v
local x
if B then
h=g
j=ay(h,#e[1]+3)end
for m=1,h and 0 or#e do
local n=e[m]local k,i,p=E(n,a.scheduled),(m==1 or a.coalesced)and p or(r and#h+1 or 1),r and'~'or o..'~'local c
if m==1 and g then
c=g
if#c>i then
x=f(c[i+1],#k+1,#k+16)<=o
for a=#c,i+1,-1 do
c[a]=nil end end elseif y then
c=ar(e,k,i)elseif w and(a.scan or e.later)then
c=a.scan and not a.scheduled and e.first or e.later
for a=#c,i+1,-1 do
c[a]=nil end else
c=b('ZRANGEBYLEX',l,'['..k,'['..k..p,'LIMIT',0,i)end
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
local b=a.coalesced and#n+1 or-37
if f(c[1],b)~=f(h[1],a.coalesced and#e[1]+1 or-37)then
return-4,false,d end end end
if not h[1]then
return{},r,tonumber(j)end
local g=w and O and O[a.lane]if g and g.dry then
return g.dry end
if Z and not e.raw then
for a,b in ipairs(e)do
t[a]='g:'..b end
t=b('HMGET',n,unpack(t))end
for c,b in ipairs(e)do
local b=s[c]or az(e,t,c)if not b then
return a.scan and{}or-4,false,d end
local e=b.used
if q and b.capacity then
b.used=P(e,q)end
i=aa(b,i)if q then
b.used=e end
if i==0 and(w or b.exhausted)then
if a.scan and(not H or not aR(a.lane,1,b,q))then
return{}end
return-4,false,d end
s[c]=b end
local k=V(a.lane,i*#e)i=math.floor(k/#e)if a.coalesced and i==0 then
return-4 end
if i==0 then
if a.scan and(not H or not aR(a.lane,1))then
if g then
g.dry={}end
return{}end
if g then
g.dry=-4 end
if not w and a.layout and not a.rebalanced and(H or k>0)and aR(a.lane,#e)then
return-7,false,d end
return-4,false,d end
local k=z or R()k.nextDue=nil
local m,g,n,y,D,F={},0,C,false,not w and a.limit>=128,not w and a.limit>=64
repeat
local t,j=aj(h,true,1),#m
for l,o in ipairs(h)do
local p=f(o,-37)if W(p)~=64 then
break end
local d,q,r
local f,h=U and U[o],t and t[l]if not f then
h=h or b('HGET',c,'P:'..p)if not h then
break end
d,q,r=aI(h,o,p,e,s,Q+j+l,n,i-g,k)end
if a.coalesced and not d then
return-4 end
if d==nil then
f=f or u('P:'..p,h,false,w and e[1],a.lane,i-g)d,q,r=aA(f,e,s,i-g,Q+j+l,n,k,D and i==a.limit-A,o)if d and f.sparse and F then
D=true end end
if d==false and g==0 then
return false end
if not d then
break end
m[j+l]=d
n=n-r
g=g+q
if g==i or n<=0 then
break end end
y=#m-j<#h
if y or B or#h<p or g==i or n<=0 then
break end
p=math.min(32,i-g,v-#m,math.ceil((i-g)*#m/g)+1)if p<=0 then
break end
x=nil
local a='['..E(e[1],a.scheduled)..o..'~'h=b('ZRANGEBYLEX',l,'('..h[#h],a,'LIMIT',0,p)until#h==0
if g==0 then
return-4,false,d end
aQ(a.lane,g*#e)e.policies,e.raw=s,t
if not q then
k.subscriptions[#k.subscriptions+1]=e end
e.pending=(q or 0)+g
if not z then
M(k)end
C=n
A=A+g
Q=Q+#m
if y or x then
return m,false,d end
j=tonumber(j)if k.nextDue and(not j or k.nextDue<j)then
j=k.nextDue end
return m,r,j end
local function H()local c,d,g,e={},{},{},':'..a.groups[1]for a,a in ipairs(a.routes)do
local a=f(a,2)if not h[a]then
d[#d+1]=a
c[#d]='n:'..a..e
h[a]=#d end end
if a.ids then
for a,a in ipairs(a.lanes)do
if not h[a]then
c[#c+1]='n:'..a..e
h[a]=#c end end end
local e=b('HMGET',n,unpack(c))for a=1,#d do
if not e[a]then
return r'unknown consumer group'end
g[a]='g:'..e[a]end
local b=b('HMGET',n,unpack(g))if a.ids then
for a,b in ipairs(a.lanes)do
c[a]=e[h[b]]end end
for a,c in ipairs(d)do
if not b[a]then
return r'unknown consumer group'end
h[c]={e[a],raw={b[a]}}end
if a.ids then
local b=aw(nil,c)if not b then
return-4 end
if b~=a.expected then
return b end end end
local function w(c,d)local b,g=an(a.routes),R()for e,h in ipairs(a.routes)do
a.lane=f(h,2)a.scheduled=W(h)==49
if not b or not b[a.lane]then
local b=S(g,not d and not a.scheduled and a.routes[e+1]=='1'..a.lane)if b==false then
C=0
break end
if type(b)=='number'or#b>0 then
c[#c+1]={d and d[e]or e,b}end
if C<=0 or A==a.limit or#c==a.maxPages then
break end end end
if ae then
aS()end
M(g)return b end
local function P(f,c)for c,c in ipairs(c)do
if c and X(c,'"paused":true',1,true)then
local c,d,e={},{},{}for e,b in ipairs(f)do
if b then
c[#c+1]='g:'..b
d[#c]=a.scan[e]end end
for b,a in ipairs(b('HMGET',n,unpack(c)))do
if a and X(a,'"paused":true',1,true)then
e[d[b]]=true end end
return e end end end
local function r()if#a.scan==0 or b('ZCARD',l)==0 then
return{}end
local c,p=a.scan,a.scheduled
if not a.ids and(a.denied or#c>=4)then
a.wake=d+1e3 end
local m,f=math.floor(a.cursor/2),':'..a.groups[1]local function q(d,e)local a={}for b=d,e do
a[#a+1]='n:'..c[b]..f end
return b('HMGET',n,unpack(a))end
local k=a.ids and#c>=64 and m+16<=#c
local r=k and q(m+1,m+16)or q(1,#c)o=I(d)local function u(c,d,e)local c=E(c,d)local b=b('ZRANGEBYLEX',l,'['..c,'['..c..(a.wake and''or o)..'~','LIMIT',0,e)if a.wake then
while#b>0 and not ah(b[#b],c)do
b[#b]=nil end end
return b end
local f,o={},p==nil and a.cursor%2==1
local g,d,i=#c-(o and 0 or 1),0,nil
while d<=g do
local j,s,l={},{},{}a.routes={}local t=math.ceil(math.min(a.perRoute,a.limit-A)/64)+1
repeat
local m=(m+d)%#c+1
if k and d==16 then
r=q(1,#c)k=false end
local e=r[k and d+1 or m]if e and not(i and i[c[m]])then
local c,b,f,d=c[m],{e},p~=true and not(o and d==0),p~=false and not(o and d==g)if f then
b.first=d and ar(b,E(e,false),t)or u(e,false,t)if#b.first>0 then
a.routes[#a.routes+1]='0'..c
j[#j+1]=m end end
if d then
b.later=b.later or u(e,true,t)if#b.later>0 then
a.routes[#a.routes+1]='1'..c
j[#j+1]=-m end end
if(b.first and#b.first>0)or(b.later and#b.later>0)then
a.wake=nil
h[c]=b
s[#s+1]=b
l[#l+1]='g:'..e end end
d=d+1 until d>g or#j>=a.maxPages-#f or(o and d==g and#l>0)if#l==0 then
break end
local b=b('HMGET',n,unpack(l))for a,c in ipairs(s)do
c.raw={b[a]}end
local l,h=#f,w(f,j)if#f==a.maxPages or A==a.limit or C<=0 or Q>=96 then
break end
if not i and#f==l and#c>=4 and(g-d>=16 or d>g or#f==0)then
if h then
i=d>g and h or an(c,true)elseif not k then
i=P(r,b)end end
e,O,ae,am=nil,nil,nil,nil end
if i and not a.denied then
local a={}for b,c in ipairs(c)do
if not i[c]then
a[#a+1]=b end end
if#f==0 or#a*2<=#c then
return f,a end end
return f end
local function I(c,e,g)if a.scan then
if a.ids then
local b=aC(a.groups[1])if b~=a.expected then
return b end end else
local a=H()if a then
return a end end
local b=math.min(256,math.max(16,a.limit))local c,d=c(b)if d then
local d=a.scan and g(a.scan,a.groups[1])or{}for b,a in ipairs(a.scan and{}or a.routes)do
d[b]=E(h[f(a,2)][1],W(a)==49)end
if e(b,d)then
c=1 end end
if c>0 then
U=nil end
if a.scan then
local b,c=r()if d then
a.wake=nil end
if y then
M(R())end
return b,c end
local a={}w(a)return a end
local function o(a,b,c)local c=b+c-1
if b<=32 then
a.lo=bit.bor(a.lo or 0,Y(b,math.min(c,32)))end
if c>32 then
a.hi=bit.bor(a.hi or 0,Y(math.max(b-32,1),c-32))end end
local function n(b,d,e)local c,g=W(b,1,2)if g~=e or(c~=33 and c~=126)then
return end
local g,c=3+e*(c==33 and 19 or 16),d.head
if not c then
c=aB..a.lane..'","refs":'..#d..',\t"clock":"'d.head=c end
if f(b,g,g+#c-1)~=c then
return end
local h=al(b,'^(%d+)"',g+#c)local c=h and X(b,',\t',g+#c,true)if not c then
return end
local i,g=al(b,'^"ref":"([@#]%d+)","grace":(%d+),',c+2)if not i then
return end
g=tonumber(g)local j=X(b,',\n"lease":',c+2,true)if not j then
return end
local k,j=al(b,'^,\n"lease":{"order":"([%d,]+)","due":(%d+)[,}]',j)if not j then
return end
return{lane=a.lane,refs=#d,n=e,at=not X(b,'"at":false',c+2,true),clock=h,ref=i,grace=g,bin=true,ids=f(b,3,2+e*16),lease={order=k,due=tonumber(j),roots=f(b,-3-34*#d,-4)}}end
local function r(i,m,k,l,e)if not k or l[k]then
return 0 end
local h=tonumber(f(m,34*#i+1))local e=e and t and not B and n(e,i,h)or u('P:'..k,e,true)if not e or e.lane~=a.lane or e.refs~=#i or(a.scheduled~=nil and(not not e.at)~=a.scheduled)or(not e.sparse and e.n~=h)then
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
if _(b,j,j+h-1)then
return 0 end
if b.special then
for a=j,j+h-1 do
if ad(b,a)then
return 0 end end end end
if a.root~=f or a.joint~=c or not a.due or a.due<=d then
return 0 end end end
if e.sparse then
local a=g=='e:joint'and#a.pages==1 and#a.pages[1][3]==1 and e.grace==0 and e.left>h and e.groups[i[1]].key
for c,d in ipairs(i)do
local b=e.groups[d]n[c].due=nil
n[c].worker=nil
o(b,j,h)if not a then
G(e,d,b,b.last)end end
if e.grace==0 then
local a={}for b=j,j+h-1 do
a[#a+1]=L(e,D(e,b))end
b('HDEL',c,unpack(a))e.left=e.left-h
o(e,j,h)e.released=true else
for a=j,j+h-1 do
T(e,a)end end
if a then
e.released=nil
at(e)U={[a]=e}y={[e]={ids=i}}else
N(e)end else
ak=ak+(e.clock and 1 or#i)-h*#i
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
a.states[b+2]=J(e)a.extra=a.extra+h-1 end end
return h end
local function g()local d,g={bodies={},timers={}},a.pages or{{a.lane,a.scheduled,a.ids}}local e,q,l,n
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
if Z and#g>1 then
ac(g,true)end
local h,o,j=0,0,a.ends and{}for k,g in ipairs(g)do
a.lane,a.scheduled=g[1],g[2]if a.scheduled==cjson.null then
a.scheduled=nil end
local i=au()if i then
for g,j in ipairs(g[3])do
local a,k
local g=o+g
if e then
a=e[g]if not l or g>=l+96 then
l=g
q,n=aj(e,false,l)end
local b=n and n[a]if b then
k=q[b]n[a]=nil end else
a=b('HGET',c,'r:'..f(j,1,34))end
h=h+r(i,j,a,d,k)end end
o=o+#g[3]if j and a.ends[#j+1]==k then
j[#j+1]=h
h=0 end end
if#d.bodies>0 then
v('ZREM',m,d.timers)v('HDEL',k,d.bodies)x=b('HLEN',k)==0
if d.history then
v('ZADD',i,d.history.timers)v('HSET',c,d.history.states)z('history',d.history.extra)elseif x and b('ZCARD',i)==0 then
if p then
b('DEL',p)end
b('DEL',c)x=false
return j or h,true end
local b={}for a,a in ipairs(d.bodies)do
if d[a].grace==0 then
ag(b,a,d[a])end end
af(b)end
z('timers',ak)return j or h end
local function c()if a.coalesced then
ac(a.routes,false)an(a.routes)if not e then
return-4 end
local b,c={},R()for d,e in ipairs(a.routes)do
a.lane=f(e,2)a.scheduled=W(e)==49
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
M(R())end
return a end
local function n(a,e,f)local c
for a,a in ipairs(f or F('a:'..a)or{})do
local a=E(a,e)local b=b('ZRANGEBYLEX',l,'['..a,'['..a..'~','LIMIT',0,1)[1]if b then
local a=tonumber(string.sub(b,#a+1,#a+16))if a<=d then
return d end
c=math.min(c or a,a)end end
return c end
local function f(c)local f,g,i,k={},{},{},d+(tonumber(aF[2])%1e3)/1e3
local function l(a,b,c)if b then
g[#g+1]=math.max(c and k+5 or k,b)g[#g+1]=a else
i[#i+1]=a end end
local h,m=nil,0
for f=0,63,aH do
local g=math.min(aH,64-f)c=c or b('ZRANGEBYSCORE',p,'-inf',k,'LIMIT',f,g)if#c<2 or(a.maxPages==1 and not redis.acl_check_cmd('HMGET',j,'x'))then
break end
local i=an(c)if not i then
break end
local b={}for e,a in ipairs(c)do
local c=string.sub(a,2)if not i[c]then
b[#b+1]=a elseif h and m>=8 then
l(a,k+4+(f+e)/128)else
m=m+1
local e=string.byte(a)==49
local b=n(c,e)l(a,b,b and b<=d)if b and b<=d and not h then
h={c,e and 1 or 0,-4}end end end
if#b>0 or#c<g or f+g==64 then
c=b
break end
e,O,ae=nil,nil,nil
c=nil end
local e=K and#c>1 and a.maxPages>1 and R()if e then
ac(c,false)end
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
M(e)e=R()end
c=n(a.lane,a.scheduled,b)end end
if c and c<=d and type(b)=='table'and#b==0 then
b=-4 end
l(g,c,type(b)=='number')if(type(b)=='table'and#b>0)or(type(b)=='number'and c)then
f[#f+1]={a.lane,a.scheduled and 1 or 0,b}if b==-7 or#f==a.maxPages or A>=a.limit or C<=0 then
break end end end
if ae then
aS()end
if e then
M(e)end
if#i>0 then
b('ZREM',p,unpack(i))end
if#g>0 then
b('ZADD',p,unpack(g))end
if#f==0 and h then
f[1]=h end
return f end
ai={retirePacket=aN,persistPacket=aX,archiveExpired=aW,atHead=ax,grant=aG,sharedLease=aY,jointRoot=aD,settleMany=aw,replay=aL,dispatch=f,readPages=I,settlePages=aC,joint=c,jointAck=g,availableInPacket=aZ,fitPacket=a_,forgetHistory=aq,forgetExpired=aM,packetKey=aJ,packetSlot=ao,packetDigest=ap,expiredDelivery=aV,discardExpired=aU,ticket=ab,settleLoaded=a1,claimPacket=a0,expirePacket=as,claimSparse=aP,finishSparse=aO}return ai end
local function ae(e,h,a,f)local i={}for c,c in ipairs(e)do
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
b('ZREM',m,c)end end else
local d,e=N(c,string.sub(c,-36))if d then
aD(c,d,e,F('g:'..d.gid))else
b('ZREM',m,c)end
a=a+1
f=f+1 end end
return a,#e>=h end
local function J(a,e)local f=h.due or b('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,a)h.due=nil
local c=e and math.min(256,a)or a
if e then
c=math.max(math.floor(c/2),c-#f)end
local b=h.old or b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,c)h.old=nil
if#b>0 then
x=true
s().forgetExpired(b)end
local c=e and#b or 0
local d,e=ae(f,a,c,c)return math.min(a,d)+#b-c,e end
if h.published then
J(h.added)return h.published end
local function P(g,e)local c=M(d)..'~'for a,a in ipairs(e or{})do
if b('ZRANGEBYLEX',l,'['..a,'['..a..c,'LIMIT',0,1)[1]then
return end end
local c,f={},{}for a,a in ipairs(e or{})do
c[string.match(a,'^%d+')]=true end
for b,d in ipairs(b('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,1024))do
local b=string.match(d,'^%d+')if c[b]==nil and not e then
local d=F('g:'..b)c[b]=false
for a,a in ipairs(a.groups)do
if d and d.name==a then
c[b]=true end end end
if c[b]then
f[#f+1]=d end end
return ae(f,g,0,0)>0 end
local function aF(e,f)local d,c={},{}for a,b in ipairs(e)do
d[a]='n:'..b..':'..f end
for b,b in ipairs(#d>0 and b('HMGET',n,unpack(d))or d)do
if b then
if a.scheduled~=true then
c[#c+1]=G(b,false)end
if a.scheduled~=false then
c[#c+1]=G(b,true)end end end
return c end
if g=='e:sweep'or(g=='e:dead'and not a.keys)then
local b=redis.acl_check_cmd
if not ao(b,true)or(g=='e:dead'and not(b('ZREVRANGEBYLEX',y,'+','-')and b('HGET',k,'x')and(not a.peek or b('HSTRLEN',k,'x'))))then
return redis.error_reply'NOPERM maintenance permissions required'end end
if g=='e:sweep'then
return J(a.limit,true)end
local ae=g=='e:pages'local ai,am,at=g=='e:joint'or g=='e:jointAck'or g=='e:dispatch'or ae or g=='e:acks',g=='e:discard'or g=='e:redrive',g=='e:ready'if at or ai or am or(g=='e:claim'and not ab)or g=='e:ack'or g=='e:fail'then
local b=redis.acl_check_cmd
if g=='e:joint'and a.coalesced and not(b('HMGET',n,'x')and b('HMGET',j,'x')and b('HSET',n,'x','x')and b('HSET',j,'x','x'))then
return-4 end
if g=='e:acks'and a.coalesced and not(b('HMGET',n,'x')and b('HEXISTS',c,'x')and b('ZSCORE',i,'x'))then
return-4 end
local d=ae or at or g=='e:claim'or g=='e:joint'or g=='e:dispatch'local e,f=d or(not ai and not am and#a.ids>1),g=='e:ack'or(g=='e:claim'and a.ids)if not(ao(b,e)and(not d or(b('HGET',j,'x')and b('HGET',k,'x')and b('ZRANGEBYLEX',l,'-','+')))and(not at or(b('HMGET',n,'x')and b('ZCARD',l)and(not a.eligibleOnly or b('HMGET',j,'x'))))and(not am or(b('ZREM',y,'x')and b('ZSCORE',m,'x')))and(not f or(b('HEXISTS',c,'x')and b('ZSCORE',i,'x')))and(not ae or(b('HMGET',n,'x')and b('HMGET',j,'x')and(not a.scan or b('ZCARD',l))))and(g~='e:acks'or b('HMGET',n,'x'))and(not ai or g=='e:acks'or(b('HSET',n,'x','x')and b('HSET',j,'x','x')))and(g~='e:dispatch'or(a.maxPages==1 and not a.pages)or b('HMGET',j,'x')))then
return redis.error_reply'NOPERM delivery permissions required'end end
local function aB(f,g)local e=b('HGET',c,'seq')if not e then
return{}end
local a=b('HGET',c,'#idle')if not a or string.match(a,'^%d+')~=e then
a=e..':'..f
b('HSET',c,'#idle',a)end
return{aI(),d,g,{},{},a}end
if at then
local c,c=J(64,true)if a.denied and a.denied[4]and(aW or c)then
return-6 end
if#a.lanes==0 then
return{}end
if c then
P(64,aF(a.lanes,a.name))a.probe=nil end
local c=b('ZCARD',l)if c==0 then
return{}end
local j,g,h,f=0,d+1e3,a.probe,M(d)local i
local function k(a,b)if not a then
return false end
local a=string.sub(a,b,b+15)if a<=f then
return true end
if h then
g=math.min(g,tonumber(a))end
return false end
if c<=#a.lanes*(a.scheduled==nil and 2 or 1)then
i={}for b,b in ipairs(b('ZRANGEBYLEX',l,'-','+','LIMIT',0,c))do
local c=string.find(b,'|',1,true)if string.byte(b,c+1)<50 and k(b,c+3)then
local d=string.byte(b,c+1)==49
if a.scheduled==nil or a.scheduled==d then
local a=string.sub(b,1,c-1)i[a]=bit.bor(i[a]or 0,d and 2 or 1)end end end
if not next(i)then
return h and aB(h,g)or{}end end
local c={}for b,d in ipairs(a.lanes)do
c[b]='n:'..d..':'..a.name end
local f,o=b('HMGET',n,unpack(c)),{}if a.eligibleOnly then
local k={}local function l(e)if not e then
return 0 end
if k[e]~=nil then
return k[e]end
local b,c=q(e),false
if b.paused or(b.state and b.state~='ACTIVE'and b.state~='DRAINING')then
c=d+1e3 elseif b.capacity and b.hold and b.hold>d then
c=b.hold elseif not ax(b,0)then
local d,a=I(b),not a.layout and b.capacity or b.exhausted and(b.credit or b.slice)if b.start and b.start>d then
c=b.start elseif b.start==d and(b.jointMax==0 or(a and ag(a,b.used,1)==0))then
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
an(c,true)local c,g={},{}for b,h in ipairs(f)do
if h then
local a=a.lanes[b]local d,f
if e then
d,f=O[a],e else
d,f=af(a,true)end
local a
for b,c in ipairs(d)do
a=l(f[e and c or b])if a then
break end end
if a then
k(b,a)else
c[#c+1]='g:'..h
g[#c]=b end end end
if#c>0 then
local a=b('HMGET',n,unpack(c))for b,c in ipairs(g)do
local a=l(a[b])if a then
k(c,a)end end end end
local function m(a)return k(b('ZRANGEBYLEX',l,'['..a,'['..a..'~','LIMIT',0,1)[1],#a+1)end
local c={}for e,d in ipairs(f)do
if d and i then
local a=i[d]if a and a~=2 then
c[#c+1]=e end
if a and a~=1 then
c[#c+1]=-e end elseif d and a.scheduled==nil then
local f=G(d,true)local b=b('ZRANGEBYLEX',l,'['..G(d,false),'['..f..'~','LIMIT',0,2)local a=b[1]if a and a<f then
if k(a,#f+1)then
c[#c+1]=e end
a=b[2]end
if a then
if a<f then
if m(f)then
c[#c+1]=-e end elseif k(a,#f+1)then
c[#c+1]=-e end end elseif d then
if a.scheduled~=true and m(G(d,false))then
c[#c+1]=e end
if a.scheduled~=false and m(G(d,true))then
c[#c+1]=-e end end end
if h and#c==0 and j<#f then
return aB(h,g)end
if j>=4 and(#f-j<=32 or j*2>=#f)then
local a={}for b=1,#f do
if not o[b]then
a[#a+1]=b end end
return{aI(),d,g,a,c}end
return c end
if ai then
if ae then
local b,c=s().readPages(J,P,aF)if a.wake then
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
if b('ZRANGEBYSCORE',m,'-inf',d,'LIMIT',0,1)[1]or b('ZRANGEBYSCORE',i,'-inf',d,'LIMIT',0,1)[1]then
return-4 end
return s().joint()end
local c=math.min(256,math.max(16,a.limit))local d,e=J(c)if e and g=='e:joint'then
local d={}for c,e in ipairs(a.groups)do
d[c]=G(b('HGET',n,'n:'..a.lane..':'..e)or 0,a.scheduled)end
P(c,d)elseif e and P(c)then
d=1 end
if g=='e:dispatch'then
return s().dispatch(d==0 and aP)end
return s().joint()end
if g=='e:fanout'then
if not a.previous then
return b('HLEN',k)>0 and-4 or 0 end
local g,j={},{}local e
for f,i in ipairs(a.groups)do
local h,i=string.sub(a.previous,36*f-35,36*f),b('HGET',n,'n:'..a.lane..':'..i)local a=b('HGET',c,'t:'..h)if not i or not a or string.sub(a,1,#a-37)~=i then
return-2 end
e=e or string.sub(a,-36)if a~=i..':'..e then
return-2 end
local b=u('d:'..a)if not b or b.joint~=f or b.attempt~=1 or b.state~='i'or b.receipt~=h or b.due<=d then
return-2 end
j[f]=a
g[#g+1]='d:'..a
g[#g+1]='t:'..h end
local f=u('e:'..e)if not f or f.joint~=#a.groups or f.refs~=#a.groups or(not not f.at)~=a.scheduled or f.grace~=0 or f.body~=e then
return-2 end
if b('HEXISTS',k,e)==0 then
return r'missing fanout body'end
local f=redis.acl_check_cmd
local h=f('HDEL',c,e)and f('HDEL',k,e)and f('ZREM',m,e)if b('HLEN',k)==1 then
if b('ZCARD',i)==0 then
h=h and f('DEL',c)elseif not a.persist then
h=h and f('ZREVRANGE',i,0,0)and f('PEXPIREAT',c,d)and f('PEXPIREAT',i,d)end end
if not h then
return redis.error_reply'NOPERM fanout settlement permissions required'end
b('ZREM',m,unpack(j))b('HDEL',c,'e:'..e,w(e),unpack(g))b('HDEL',k,e)x=true
return 1 end
local an,x,O
if g=='e:pack'or(g=='e:publish'and#a.items>1)then
local b=redis.acl_check_cmd
if not(ao(b,true)and b('HSET',k,'x','x')and b('PERSIST',c)and b('PERSIST',i)and not(a.restore and a.restore.pages and not b('HSET',f(1),'x','x')))then
return redis.error_reply'NOPERM packed publication permissions required'end
local a=as(true,true)if a then
return a end
local a,b
a,x,O,b=a7()if not(ar(a)and ar(x)and ar(O)and ar(b))then
return r'invalid publication counter'end
an=a elseif g=='e:publish'and a.validateOnly then
local a=as(false,a.ttl)if a then
return a end
if not ar(b('HGET',c,'seq'))then
return r'invalid publication counter'end end
local ae,ai
if g~='e:claim'and g~='e:ack'then
function ae(a,d,g,i)local e,c,h={},{},0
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
function ai()local a=b('HGET',j,'#persist:lease')if not a then
return false,0 end
local a,b=string.match(a,'^(.*)|(%d+)$')return a,tonumber(b)end end
if g=='e:pack'then
local e,l
if a.routes then
if a.separate or(a.grace~=0 and not a.digestVector and not a.validateOnly)or#a.routes<1 or#a.routes>32 or not redis.acl_check_cmd('HSET',j,'x','x')or not redis.acl_check_cmd('HMGET',j,'x')then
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
local f=b('HMGET',j,unpack(e))local d
if redis.acl_check_cmd('HMGET',n,'x')then
for a,b in ipairs(c)do
e[a]='route:'..b[1]end
d=b('HMGET',n,unpack(e))end
local e={}for c,a in ipairs(c)do
if f[c]~=au and not _(a[1])then
return 0 end
local b=e[a[1]]if not b then
b={ah(a[1],d and d[c])}e[a[1]]=b end
a.dest=X(b[1],a[2],a[1])a.remember=b[2]or b[1].update
if a.remember then
l=true end
if#a.dest==0 or#a.dest>16 then
return 0 end end
for a,a in ipairs(a.routes)do
if a[6]and not K((a.head or a).dest,a[6],a[1])then
return 0 end end elseif a.restore then
local c=a.restore
if not _(a.lane)or#c.names<1 or#c.names>16 or not a.frames then
return 0 end
e={}local g={}for c,d in ipairs(c.names)do
e[c]=b('HGET',n,'n:'..a.lane..':'..d)if not e[c]or g[e[c]]then
return 0 end
g[e[c]]=true end
if c.pages then
if ai()~=c.token then
return 0 end
local d,e=0,0
for c,a in ipairs(c.pages)do
local b=b('HGET',f(1),a[1])if b=='+'or not b then
if c==1 then
return 0 end else
a.done=b
d=d+ae(b,a[3])for b=2,#a[3],2 do
e=e+a[3][b]end end end
if d>0 then
return d==e and 3 or 0 end end
local b=a.at or d
for a,d in ipairs(a.frames)do
local a=c.expires[a]if a then
if a<=b then
return 0 end
d[3]=a-b end end elseif a.fair then
if not _(a.lane)or a.separate or(not a.validateOnly and not h.fairAllowed())then
return 0 end
local d,e
d,l=ah(a.lane,h.route)e={}for b,b in ipairs(a.fair)do
local c=e[b[1]]if c then
b.dest,b.groups,b.initial=c.dest,c.groups,c.initial else
e[b[1]]=b
b.dest,b.groups=X(d,b[1],a.lane),{}if#b.dest==0 or#b.dest>16 then
return 0 end
for a,a in ipairs(b.dest)do
b.groups[a]='r'end
b.initial=o(b.groups)end
if(a.requiredGroups and not K(b.dest,a.requiredGroups,a.lane))or(b[5]and not K(b.dest,b[5],a.lane))then
return 0 end end
l=l or d.update else
if not _(a.lane)then
return r'lane closed to publishing'end
local b
b,l=ah(a.lane,h.route)e=X(b,a.kind,a.lane)l=l or b.update
if a.requiredGroups and not K(e,a.requiredGroups,a.lane)then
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
T=ARGV[#ARGV-(a.mins and 1 or 0)]if not T or#T~=32*g or not a.frames then
return r'invalid digest vector'end end
if not a.validateOnly or a.frames then
local c=a.mins and ARGV[#ARGV]if c and(a.times or a.separate or#a.frames~=#a.mins or#a.mins~=#a.maxes or#c~=3*g)then
return r'invalid schedule vector'end
local d=a.fair and#a.fair-#a.frames or 0
local b=a.separate and g or#a.frames+d
if#ARGV~=3+b+(c and 1 or 0)+(T and 1 or 0)or(a.times and#a.times~=g)then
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
local j,p=an,not a.validateOnly and s(true)local function q(a,b)L('ready',a)L('timers',b)if aL then
J(math.min(128,g))end
return 1 end
local function m(b)local a=a.restore
if a and a.pages then
for a,a in ipairs(a.pages)do
if a.done then
ae(a.done,a[3],a[1],a[2])end end end
return b end
if E and not l and not a.validateOnly and not a.separate and not h.known and(not e or#e<=16)and#a.frames<=96 and Y>0 and redis.acl_check_cmd('HSETEX',c,'FNX','FIELDS',1,'x','x')then
if j and#j<=15 and string.match(j,'^[1-9]%d*$')then
local d,e=p(e,z(tonumber(j)+1),f,true)if d then
if d>0 and#j<14 and#(x or'')<14 and(e==0 or#(O or'')<14)then
local a,d=tonumber(j)+1,tonumber(x or 0)+d
if e==0 then
b('HSET',c,'seq',a,'ready',d)else
b('HSET',c,'seq',a,'ready',d,'timers',tonumber(O or 0)+e)end
if aL then
J(math.min(128,g))end
return m(1)end
b('HINCRBY',c,'seq',1)return m(q(d,e))end
if a.routes then
return 0 end end end
local h=t and not E and redis.acl_check_cmd('HMGET',c,'x')local j=not h and b('HMGET',c,unpack(f))for o=1,j and g or 0 do
if j[o]then
if a.fair then
return{}end
if a.restore then
return 0 end
if o==1 and j[g]and t and a.validateOnly and not a.frames and(not a.routes or a.sizes)then
return s().replay(j,f)end
if a.routes or a.separate or not a.frames then
return 0 end
local h=1
for n,p in ipairs(a.frames)do
local e=j[h]if not e then
return 0 end
local m=s().packetKey(e)local e,l=m and u('P:'..m),h+p[2]-1
if not e or e.sparse or e.separate or e.lane~=a.lane or e.n~=p[2]or e.ids~=ba(h,l)then
if o==1 and j[g]and t and not T then
return s().replay(j,f)end
return 0 end
if e.untilMs and(e.untilMs<=d or tonumber(b('ZSCORE',i,m))~=e.untilMs)then
return 0 end
for a=h,l do
local b=t and e.ref or e.ref..string.format('%02d',a-h)if j[a]~=b then
return 0 end end
if string.byte(e.ref)==35 then
if not T then
return 0 end
local a=b('HGET',c,(t and'packet-reference:'or'p:')..e.ref)if a~=m..string.sub(T,32*h-31,32*l)then
return 0 end else
if e.kind~=a.kind or e.fair or U(n)~=b('HGET',k,m)then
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
if a.routes and redis.acl_check_cmd('HSET',n,'x','x')then
local c,d={},{}for a,a in ipairs(a.routes)do
if a.remember and not d[a[1]]then
d[a[1]]=true
c[#c+1]='route:'..a[1]c[#c+1]=o(a.remember)end end
if#c>0 then
b('HSET',n,unpack(c))end elseif not a.routes and l then
aq(a.lane,l)end
if t and not E then
b('HSET',c,'#bin',2)end
local a=z(b('HINCRBY',c,'seq',1))av(k,c,i,nil,Y)return m(q(p(e,a,f)))end
if g=='p:sources'then
local c={}for d,a in ipairs(a.gids)do
c[d]={b('HGET',n,'g:'..a)or false,b('HGET',n,'f:'..a)or false}end
return c end
if g=='p:names'then
return b('HSCAN',n,a.cursor,'MATCH','n:*','COUNT',1e3)end
if g=='p:bodies'then
return b('HMGET',k,unpack(a.keys))end
if g=='p:pages'then
if a.forget then
b('DEL',f(1),f(2))b('ZREM',f(3),a.id)local d,i,c=f(4),f(5),'-'for a=1,100 do
local a=b('ZRANGEBYLEX',d,c,'+','LIMIT',0,1)[1]if not a then
break end
local a=string.match(a,'^%d+')if b('HEXISTS',n,'g:'..a)==1 then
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
local b=b('HMGET',i,unpack(g))for a=1,d do
if b[a]and string.byte(b[a])==112 and b[a]<=e then
c[#c+1]=g[a]end end end end
b('ZREM',d,unpack(e))h.bulk('HDEL',i,c)end end
return{}end
local c=b('HGET',n,'n:'..a.lane..':'..a.name)local c=c and F('g:'..c)if c and c.paused then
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
return b('HGET',j,'#persist')==a.epoch and b('DEL',f(1))or 0 end
local c={}for d,a in ipairs(a.fields)do
c[d]=b('HSETNX',f(1),a,'')==1 and''or b('HGET',f(1),a)end
return c end
if g=='p:lease'or g=='p:scan'then
local e,i=ai()local c=b('HGET',j,'#persist')or false
if g=='p:lease'then
if e~=a.token and(i>d or a.held)then
return{0,c}end
if a.release then
b('HDEL',j,'#persist:lease')return{0,c}end
if a.epoch and c==a.expect then
for a,d in ipairs(a.fields or{})do
local b,a=b('HGET',f(1),d),U(a)if b~=a then
if not b or a=='+'then
return{0,c}end
for d=1,#a do
local a=string.byte(a,d)if bit.band(string.byte(b,d)or 0,a)~=a then
return{0,c}end end end end
for a,a in ipairs(a.fields or{})do
b('HSET',f(1),a,'+')end
c=a.epoch
b('HSET',j,'#persist',c)end
b('HSET',j,'#persist:lease',a.token..'|'..(d+a.ttl))return{1,c}end
if(e~=a.token and i>d)or c~=a.epoch then
return{-1}end
if a.ttl then
b('HSET',j,'#persist:lease',a.token..'|'..(d+a.ttl))end
local j,m,f,c,i,e=z(d-a.age+1),{},{},{},{},0
local function g(a)return a and string.format('%.0f',a)or'false'end
local function p(b)local a=i[b]if not a then
a=o(b)i[b]=a end
return a end
local i,n={},0
local function o(a)if not i[a]then
i[a]=true
n=n+b('HSTRLEN',k,a)end end
local function k(b,a,c,f)if a.frame then
a=s().archiveExpired(a,b)end
if a.ex and a.ex<=d then
return true end
e=e+1
o(a.body)m[#m+1]=f..'|'..a.body..'|["'..b..'",'..p(a.kind)..','..g(a.at)..','..g(a.ex)..','..(c and c.attempt or 0)..',false,false,false,'..tostring(a.enc==true)..','..g(a.pos)..']'return true end
local function i()return e>=a.entries or(a.bytes and n>=a.bytes)end
local function n(c)local b=string.match(c,'^(%d+)|')if string.byte(c,-37)==64 then
local a,h=u('P:'..string.sub(c,-37)),s()if a and h.atHead(a,b,c)then
local j,c,i
if not a.fair then
j,c,i=h.persistPacket(a,b)end
if not c then
h.retirePacket(a,b,function(a,c)return k(a,c,nil,b)end)elseif#c>0 and not(a.ex and a.ex<=d)then
e=e+1+#c/i/64
o(a.body)f[#f+1]=b..'|'..a.body..'|'..j..'|'..i..'|'..g(a.at and a.due)..'|'..g(a.ex)..'|'..tostring(a.enc==true)..'|'..p(a.kind)f[#f+1]=c end end else
local d=string.sub(c,-36)local a,e=N(v(b,d),d)if a and e and a.state=='r'and h.queuedAs(a,e,c)then
k(d,e,a,b)end end end
local d={}local function g(a,b)d[#d+1]=a
d[#d+1]=b and string.sub(b,#a+1,#a+16)or''end
local function h(d,e,f)local h=a.limit-#c
local f,e=b('ZRANGEBYLEX',l,e and(not f or e>=f)and'('..e or'['..(f or d),'('..d..j,'LIMIT',0,h),0
for b,b in ipairs(f)do
if a.read and#c>0 and i()then
break end
if a.read then
n(b)end
c[#c+1]=b
e=e+1 end
if e==#f and e<h then
g(d,b('ZRANGEBYLEX',l,'['..d..j,'('..d..'~','LIMIT',0,1)[1])return true end
return false,f[e]end
local e=false
if a.bases then
e=0
for b,b in ipairs(a.bases)do
if#c>=a.limit or(#c>0 and i())or not h(b[1],b[2])then
break end
e=e+1 end elseif a.members then
for a,a in ipairs(a.members)do
if#c>0 and i()then
break end
n(a)c[#c+1]=a end else
local d,f,k=a.from or'',0,a.cursors or{}while true do
if f>=a.steps or#c>=a.limit or i()then
e=d
break end
f=f+1
local c=b('ZRANGEBYLEX',l,d==''and'-'or'('..d,'+','LIMIT',0,1)[1]if not c then
break end
local b=string.match(c,'^%d+|[013]|')or string.match(c,'^%d+|2|[^\001]*\001')if not b then
d=c elseif a.upto and b>a.upto then
e=d
break elseif c>=b..j then
g(b,c)d=b..'~'else
local c,a=h(b,k[b],c)if c then
d=b..'~'elseif a then
d=a end end end end
return{e,table.concat(c,'\n'),table.concat(m,'\n'),f,d}end
if g=='e:restore'then
local e=redis.acl_check_cmd
if not(e('HSET',c,'x','x')and e('HSET',k,'x','x')and e('ZADD',l,0,'x')and e('ZADD',m,0,'x')and e('ZREM',i,'x')and e('HDEL',c,'x')and(not a.page or e('HSET',f(1),'x','x')))then
return redis.error_reply'NOPERM restore permissions required'end
local e=as(false,true)if e then
return e end
if a.page and a.recover and ai()~=a.recover then
return{}end
local y,e=not _(a.lane),''if a.page then
e=b('HGET',f(1),a.page)if not e or e=='+'then
return{}end end
local q={}for c,d in ipairs(a.names)do
q[c]=b('HGET',n,'n:'..a.lane..':'..d)or false end
local m=a.due
if a.front and not m then
local a=q[1]local b=a and b('ZRANGEBYLEX',l,'['..a..'|0|','('..a..'|0|~','LIMIT',0,1)[1]m=b and math.min(d,tonumber(string.sub(b,#a+4,#a+19))-1)or d end
local l,h,n={},{}for r,f in ipairs(a.items)do
local g,x,A,B,t,C,D,j=unpack(f)local f
local e=j and string.byte(e,math.floor(j/8)+1)if e and bit.band(e,bit.lshift(1,j%8))~=0 then
f=0 elseif t and t<=d then
f=4 elseif y then
f=6 else
local w=w(g)local h=b('HGET',c,w)local e
if h and string.byte(h)~=64 then
local c=s().packetKey(h)or g
if b('ZSCORE',i,c)then
if a.recover then
f=0 else
s().forgetHistory(c)h=nil end end end
if not f and h then
local a=b('HGET',c,'e:'..g)local b=a and string.byte(a)e=(b==35 or b==123)and u('e:'..g,a)if string.byte(h)==64 or not e or e.gid or e.parent or e.frame then
f=2 elseif string.sub(h,1,43)~=x then
f=5 end end
if not f then
local j,l={},0
for a,a in ipairs(D)do
local a=q[a]if not a then
l=l+1 elseif not(e and b('HEXISTS',c,'d:'..v(a,g))==1)then
j[#j+1]=a end end
if#j==0 then
f=l>0 and 3 or 0 else
if not n then
n=z(b('HINCRBY',c,'seq',1))av(k,c,i,nil,Y)end
if not e then
e={lane=p and a.lane or nil,kind=A,at=B,ex=t,refs=0,body=g,pos=false,grace=a.grace,enc=C}b('HSET',k,g,U(r))end
e.refs=e.refs+#j
if h then
b('HSET',c,'e:'..g,o(e))else
b('HSET',c,w,x,'e:'..g,o(e))end
local b=n..string.format('%04d',r)for a,a in ipairs(j)do
al(v(a,g),{gid=a,id=g,attempt=0},e,e.at or m or d,b)end
f=1 end end end
l[r]=f
if j and f~=2 then
h[#h+1]=j
h[#h+1]=1 end end
if a.page then
ae(e,h,a.page,a.size)end
l[#l+1]=m or false
return l end
if g=='e:publish'then
if not _(a.lane)then
return r'lane closed to publishing'end
if not S then
S,aA=ah(a.lane,h.route)end
if a.rows then
local b=(function()local g,e=a.rows,a.items
local s,f,n,o=g.keys,#e,{},X(S,g.type,a.lane)if#o~=1 or a9 or(a.requiredGroups and not K(o,a.requiredGroups,a.lane))then
return end
local j
if t then
j={struct.unpack(string.rep('c16',f),ARGV[3])}j[f+1]=nil else
j={struct.unpack(string.rep('c'..#('s:')+#e[1],#e),'s:'..table.concat(e,'s:'))}j[#e+1]=nil end
local p=h.prior or b('HMGET',c,unpack(j))for a=1,f do
if p[a]then
return end
n[a]=1 end
if a.validateOnly then
return n end
local q=redis.pcall('HINCRBY',c,'seq',1)if type(q)=='table'then
return q end
aq(a.lane,aA or S.update)av(k,c,i,nil,Y)local b,i,d,a,t,o=o[1],a.ttl and string.format('%.0f',d+a.ttl),M(d)..':'..z(q),string.rep('%04d',f),g.costs,g.enc
for a=1,f do
p[a]=a end
local u,v,w,x,y,z,p,q,r={struct.unpack(string.rep('c4',f),string.format(a,unpack(p)))},{struct.unpack(string.rep('c43',f),g.sigs)},'!["'..b..'","'..g.type..'#',b..'|2|','",false,'..(i or'false')..',false,"'..d,'",false,'..(i or'false')..',true,"'..d,{},{},{}for a=1,f do
local h,c,i,e,f,g=e[a],s[a],u[a],g.cost or t[a],2*a-1,2*a
p[f]=h
p[g]=ARGV[3+a]q[f]=j[a]q[g]=v[a]..w..e..'#'..c..((o==true or o and o[a])and z or y)..i..a8
r[f]='0'r[g]=x..c..'\001'..d..i..':'..e..':'..h
A.note(b,c,e)end
h.bulk('HSET',k,p)h.bulk('HSET',c,q)h.bulk('ZADD',l,r)if i then
local a
a={struct.unpack(string.rep('c'..#(b..':')+#e[1],#e),b..':'..table.concat(e,b..':'))}a[#e+1]=nil
for b=f,1,-1 do
a[2*b]=a[b]a[2*b-1]=i end
h.bulk('ZADD',m,a)end
A.join()J(f)return n end)()if b then
return b end
for c,d in ipairs(a.items)do
local b=a.rows
a.items[c]={d,string.sub(b.sigs,43*c-42,43*c),b.type..'#'..(b.cost or b.costs[c])..'#'..b.keys[c],false,c,false,b.enc==true or b.enc and b.enc[c]or false}end end
local y,x,G,C,D,H,E,I,n,B,j={},{},{},{},{},{},{},{},0,h.prior
local e=a.items
if#e>1 then
local a={}for b=1,#e do
a[b]=t and w(e[b][1])or e[b][1]end
if t then
j=a else
j={struct.unpack(string.rep('c'..#('s:')+#a[1],#a),'s:'..table.concat(a,'s:'))}j[#a+1]=nil end
B=B or b('HMGET',c,unpack(j))end
local q,L,t={},{},0
local N,F
local O=a.requiredGroups
for g=1,#e do
local f=e[g]local m,p,l=f[1],f[2],f[3]local o=l
if A then
local b,c,a=h.fairParts(l)E[g],I[g]=b or false,c
if a then
o=string.sub(l,1,a-1)end end
if(O or f[9])and K then
local b=y[o]if not b then
b=X(S,l,a.lane)if a.requiredGroups and not K(b,a.requiredGroups,a.lane)then
return r'required consumer group missing or not subscribed'end
if#b>0 then
y[o]=b end end
if f[9]and not K(b,f[9],a.lane)then
return r'required consumer group missing or not subscribed'end end
if G[m]then
return r'duplicate ID in batch'end
G[m]=true
local j=j and j[g]or w(m)local e
if B then
e=B[g]else
e=b('HGET',c,j)end
if e and string.byte(e)~=64 then
local a=s().packetKey(e)or m
if a~=N then
N=a
F=tonumber(b('ZSCORE',i,a))end
if F and F<=d then
D[a]=true
e=false end end
if e then
if string.byte(e)==64 then
local d=s().packetKey(e)if f[8]~=d then
local c=L[d]if not c then
local a,b=u('P:'..d)or u('e:'..m),b('HGET',k,d)t=t+Q(b,true)if#q>=64 or(#q>0 and t>16777216)then
return{-2,q}end
c={event=a,times=bb(a),slots={}}L[d]=c
q[#q+1]={d,b,c.slots}end
local b,d=c.event,s().packetSlot(c,e,j)if not d or b.lane~=a.lane or(c.times and c.times[d+1]or b.at)~=f[4]or(b.fair and h.memberKind(b,d+1)or b.kind)~=l then
return r'conflicting event ID'end
local a=c.slots
a[#a+1]={g,d}end elseif string.byte(e)==35 then
if s().packetDigest(e,j)~=p then
return r'conflicting event ID'end elseif string.byte(e)==126 then
if bd(string.sub(e,2,33))~=p then
return r'conflicting event ID'end elseif string.sub(e,1,43)~=p then
return r'conflicting event ID'end
x[g]=0 else
local b=y[o]if not b then
b=X(S,l,a.lane)if#b==0 then
return r'no subscriber for event type'end
y[o]=b end
H[g]=b
if f[6]then
C[f[5]]=(C[f[5]]or 0)+1 end
n=n+1
x[g]=1 end end
if#q>0 then
return{-2,q,n}end
if a.validateOnly or n==0 then
return x end
if a.packed and n<#a.items then
return{-1}end
if#a.items==1 and next(D)and not(redis.acl_check_cmd('HDEL',c,'x')and redis.acl_check_cmd('ZREM',i,'x'))then
return redis.error_reply'NOPERM history cleanup permissions required'end
if#a.items==1 then
local a=as(false,a.ttl)if a then
return a end end
local q=redis.pcall('HINCRBY',c,'seq',1)if type(q)=='table'then
return q end
aq(a.lane,aA or S.update)av(k,c,i,nil,Y)q=z(q)for a in pairs(D)do
s().forgetHistory(a)end
local z,s,t,u,r,i,B,L,D,N={},{},{},{},{},0,0,a.ttl,p,a.vector and 3 or 2
local F,G,K,y
for f=1,#e do
if x[f]==1 then
local g=e[f]local e,n,A,x,m,k,h=g[1],g[2],g[3],g[4],g[5],g[6],H[f]local d=x or d
if d~=F then
F,G=d,M(d)..':'..q end
local l=k and(a.batch..':'..m)or e
if not k or not z[l]then
s[i+1]=l
s[i+2]=ARGV[N+m]i=i+2
if k then
b('HSET',c,'f:'..l,C[m])z[l]=true end end
local i=g[10]if i==nil then
i=L end
local i,z=i and d+i or false,D and E[f]local s=#h==1 and not k and(not D or z)local m,a=s and string.format('%s%04d',G,f)or q..string.format('%04d',f),not s and{lane=p and not z and a.lane or nil,kind=A,at=x,ex=i,refs=#h,body=l,pos=k,grace=a.grace,enc=g[7]}if s then
local a=B
B=a+2
if i and i~=K then
K,y=i,string.format('%.0f',i)end
t[a+1]=j and j[f]or w(e)t[a+2],u[a+2]=aX(h[1],g,i and y,m,E[f],I[f])u[a+1]='0'if i then
r[#r+1]=y
r[#r+1]=v(h[1],e)end elseif#h==1 then
a.gid=h[1]a.id=e
a.attempt=0
al(v(a.gid,e),a,a,d,m,n)elseif#h<=64 then
aK(e,n,a,h,d,m)else
b('HSET',c,w(e),n,'e:'..e,o(a))for b,b in ipairs(h)do
al(v(b,e),{gid=b,id=e,attempt=0},a,d,m)end end end end
h.bulk('HSET',k,s)h.bulk('HSET',c,t)h.bulk('ZADD',l,u)h.bulk('ZADD',m,r)if A then
A.join()end
if n>1 then
J(n)end
return x end
local e=R or b('HGET',n,'n:'..a.lane..':'..a.name)local x=ab or h.raw or e and b('HGET',n,'g:'..e)if not x then
return r'unknown consumer group'end
local p,K=g~='e:ack'and(h.policy or q(x)),{}local function R(c,a,b,d)K[b.body]=true
c[#c+1]={o{id=a.id,kind=b.kind,at=b.at,ex=b.ex,body=b.body,pos=b.pos,enc=b.enc,attempt=a.attempt,receipt=a.receipt,due=a.due,reason=a.reason,failed=a.failed,worker=a.worker},d}end
if g=='e:claim'then
local g=redis.acl_check_cmd
if not ab and((p.capacity and not g('HSET',n,'x','x'))or(not(g('HMGET',j,'x')and g('HSET',j,'x','x'))and#ad(a.lane)>0))then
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
local b=string.sub(a,-36)local b,c=N(a,b)if not b or b.gid~=e or b.state~='i'or b.receipt~=d or aD(a,b,c,p)then
return false end
a0(a,b,c,d)end end
local g,i=math.min(256,math.max(16,a.limit))if not W then
i=select(2,J(g))end
local j,S=ay(p,x)if not j or a.limit==0 then
return{}end
local A=a.fair and e..'|3|'or G(e,a.scheduled)local F,G='['..A,'['..A..M(d)..'~'if i then
P(g,{A})end
local x=W
if not x and a.limit==1 and a.layout and not a.fair then
x=b('ZRANGEBYLEX',l,F,G,'LIMIT',0,1)if#x==0 then
return{}end end
local j=ak or V(a.lane,aa(p,a.limit))if j==0 then
if H and(x or b('ZRANGEBYLEX',l,F,G,'LIMIT',0,1)[1]or(a.fair and b('ZRANGEBYLEX',l,'['..e..'|2|','('..A,'LIMIT',0,1)[1]))then
return ap()end
return{}end
local i,g,n={},0,0
if h.partial then
i,g,n=unpack(h.partial)end
local y,J,E,L=a.seed
local function H()if g==0 then
return y end
if not E then
J,E,L=string.sub(y,1,2),tonumber(string.sub(y,3,8),16),string.sub(y,9)end
return string.format('%s%06x%s',J,(E+g*10368889)%16777216,L)end
local E,O
local y,J,L=false,0,1
local function W(f,e,d,c)if e and not a.decode then
O=true
return nil end
local a=y and y[f]if not a then
local e=d and math.min(#d,c+L-1,c+math.floor((C-n)/math.max(1,J))-1)if e and e>c then
local b=b('HMGET',k,unpack(d,c,e))y=y or{}for a=c,e do
y[d[a]]=b[a-c+1]end
a=y[f]else
a=b('HGET',k,f)end
L=math.min(4,2*L)end
J=math.max(J,a and#a or 0)if not a then
E=true
return nil end
if j>1 then
n=n+Q(a,e)if n>C and g>0 then
return nil end end
return a end
local J,M
local function P(c,b)if not J then
J=V(a.lane,aa(p,999999999))end
if b+c<=J then
return true end
local e=true
local function f(a)if not a.capacity then
return true end
local d=I(a)if a.start~=d then
aw(a,d)end
local c=math.min(c,tonumber(a.capacity))if ag(a.credit or a.slice or a.capacity,a.used,b+c)-b>=c then
return true end
if not a.slice or a.exhausted or a.drained then
e=false end end
local d,a,g=f(p),af(a.lane)for a=1,#a do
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
local a=tonumber(string.match(b,'#(%d+)#'))if not P(a,g+k)then
return false end
k=k+a-1
j=math.min(j,math.max(g+1,J-k))return true end
local function ah(k,r)local j,h=v(e,k),w(k)local f=b('HGET',c,h)if r and f and string.byte(f,44)==33 then
local a=q(string.sub(f,45))if a[6]and a[1]==e and(not a[4]or a[4]>d)then
local b=W(k,a[5])if not b or not y(a[2])then
return false end
i[#i+1]=aV(j,k,r,h,f,a,H(),d+p.ackTimeoutMs,b)g=g+1
return end end
local f,h=N(j,k,f)if f and f.state=='r'and not aD(j,f,h,p)then
local n=not K[h.body]and W(h.body,h.enc)if n==nil or not y(h.kind)then
return false end
b('ZREM',l,a.fair and r or f.key)f.key=nil
f.state='i'f.attempt=f.attempt+1
f.worker=a.worker
f.receipt=H()f.due=d+p.ackTimeoutMs
if f~=h and f.attempt==1 and not h.pos and not h.parent and not f.joint then
i[#i+1]=aU(j,k,e,h,f.receipt,f.due,n)else
local a=o(f)b('HSET',c,aM(j,f),a,'t:'..f.receipt,j)if f==h and not h.pos then
i[#i+1]={a,n}else
R(i,f,h,n)end
b('ZADD',m,f.due,j)end
g=g+1 end end
if a.fair then
return(function()local x,V,f,Q,k=f(1),f(2),string.sub,string.find,h.moved or b('ZRANGEBYLEX',l,F,G,'LIMIT',0,math.max(256,2*j))if#k>0 then
local a,m,n,d={},{},{},{}for f=1,#k,256 do
local g,i=math.min(#k,f+255),{}for b=f,g do
local a=k[b]i[b-f+1]=string.byte(a,-37)==64 and'P:'..string.sub(a,-37)or w(string.sub(a,-36))end
local b=b('HMGET',c,unpack(i))for j=f,g do
local g,c=k[j],b[j-f+1]local k,l=string.sub(g,-36),string.sub(g,#A+1,-38)if string.byte(g,-37)==64 then
local b=c and u(i[j-f+1],c)if b and b.fair and s().atHead(b,e,g)then
local c=b.sparse and b.groups[e]local g=h.frameEntry(b,e,c and c.last or 0)if c then
c.key=g
ac(i[j-f+1],b)end
local b=e..'|'..b.fair.k
if not a[b]then
a[b]=e
a[#a+1]=b
m[b]=tonumber(string.match(g,'(%d+)x%d+:@[^@]*$'))end
d[#d+1]='0'd[#d+1]=g end
c=nil end
local b,f=v(e,k),c and string.byte(c,44)==33 and q(string.sub(c,45))local i,j
if not f and string.byte(g,-37)~=64 then
i,j=N(b,k,c)end
local b,g
if f and f[6]and f[1]==e then
b,g=h.fairParts(f[2])elseif i and j and i.state=='r'then
b,g=h.fairParts(j.kind)end
if b then
local c=e..'|'..g
if not a[c]then
a[c]=e
a[#a+1]=c
m[c]=tonumber(b)end
if string.byte(l,18)==114 then
n[c]=(n[c]or 0)+tonumber(b)end
d[#d+1]='0'd[#d+1]=h.fairEntry(e,b,g,l,k)end end end
h.bulk('ZREM',l,k)h.bulk('ZADD',l,d)h.join(a,m,n)h.clock=nil end
h.clock=h.clock or b('HGET',V,e)local B,X,q,t,Y,F,I,Z,y,K,_=tonumber(h.clock)or 1e12,math.min(j,256)+1,{},1,true,nil,nil,nil,0,1,false
local function ai()if t>#q and Y then
q=b('ZRANGEBYLEX',x,#q>0 and'('..q[#q]or'['..e..'|','('..e..'}','LIMIT',0,X)t,Y,y=1,#q==X,0 end
return q[t]end
local G,k,A,N,aa={},{},0,0
if h.partial then
N,A,aa=h.partial[2],h.partial[4],h.partial[5]end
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
local b=b('ZRANGEBYLEX',l,a.last and'('..a.last or'['..d..'\001','('..d..'\002','LIMIT',0,a.want)c=1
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
a=a+h.memberCost(c,b)end
return a end
local an=tostring(d+p.ackTimeoutMs)local at,ao='",'..an..','..o(a.worker or false),'["'..e..'",'while not L and g<j do
local o,z,ad,ap,ae,af,S,ag={},{},{},{},{},{},{},{}local aq,ar,M
local r,au,T,x=A,g
local U=j-g
while#o<128 and U>0 do
local c
while true do
if ab>=1e3 and not R then
local a,d,g,c={},{},'['..e..'|2|',{}for a,a in ipairs(G)do
d[a.key]=true end
while#a<X do
local b=b('ZRANGEBYLEX',l,g,'('..e..'|3|','LIMIT',0,1)[1]if not b then
break end
local b=f(b,#e+4,Q(b,'\001',1,true)-1)if not d[b]then
a[#a+1]=e..'|'..b end
g='('..e..'|2|'..b..'\002'end
for d,b in ipairs(#a>0 and b('HMGET',V,unpack(a))or a)do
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
local g,c=2*(a-t+1),e..'|2|'F=b('ZRANGEBYLEX',l,'['..c..f(q[t],#e+18)..'\001','('..c..f(q[a],#e+18)..'\002','LIMIT',0,g)I,Z,y,_={},{},a,false
local d
for a=1,#F do
local b=f(F[a],#c+1,Q(F[a],'\001',1,true)-1)if b==d then
Z[b]=a else
I[b]=a
d=b end end
if#F==g then
while y>=t and not I[f(q[y],#e+18)]do
y=y-1 end
_=d end
K=y==a and math.min(256,4*K)or 1 end
local b,a=f(d,#e+18)local e=t>y
if e or b==_ then
a={member=d,key=b,tag=g,start=g,list=F,i=0,to=0,entry=false,turn=false,unused=0,kept=false,last=false,want=math.min(256,math.ceil(j/#q)+1)}else
a={member=d,key=b,tag=g,start=g,list=F,i=0,to=0,entry=false}end
if not e and I[b]then
a.i,a.to=I[b]-1,Z[b]or I[b]end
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
local m,t=c.entry,#e+#c.key+5
local q=Q(m,':',t+17,true)local d,k
if string.byte(m,-37)==64 then
d,k=string.match(m,'^(%d+)x(%d+)',q+1)d,k=tonumber(d),tonumber(k)local f=k>U or(a.maxCost and r+d>a.maxCost)if not f and(p.capacity or#D>0)then
P(0,r)f=r+d>J end
if f then
if#o==0 then
L=not(function()local k=c.entry
local d=string.sub(k,-37)local m,d=s(),u('P:'..d)if not d or not m.atHead(d,e,k)then
b('ZREM',l,k)ac(c)return true end
local l,f,b=d.sparse and d.groups[e].last or 0,0,0
while f<j-g and l+f<d.n do
local c=h.memberCost(d,l+f+1)if a.maxCost and A+b+c>a.maxCost and A+b>0 then
break end
if(p.capacity or#D>0)and not P(c,A+b)then
break end
f=f+1
b=b+c end
if f==0 or(g>0 and n+d.bytes>C)then
return false end
if not a.decode then
O=true
return false end
local a=m.claimSparse(d,e,p,string.sub(H(),1,14)..'8'..string.sub(H(),16,34),i,f)if not a then
E=true
return false end
local e=d.groups[e]if a>0 then
b=am(d,e.last-a,a)g=g+a
A=A+b
n=n+d.bytes
B=math.max(B,c.tag)c.tag=c.tag+1e3*b end
if e.key then
c.entry=e.key
return a==0 and e.key~=k end
ac(c)return true end)()end
break end
x=x or a4()else
d=tonumber(f(m,q+1,-38))end
if not k and a.maxCost and r+d>a.maxCost and r>0 then
T=true
break end
if not k and(p.capacity or#D>0)and not P(d,r)then
T=true
break end
r=r+d
U=U-(k or 1)local a=#o+1
S[a]=k or false
o[a]=m
z[a]=c
ad[a]=d
ap[a]=c.tag
ae[a]=f(m,t,q-1)local b=f(m,-36)ag[a]=b
if aq==c.list and ar==c.i-1 then
M=M or{}M[a]=true end
aq,ar=c.list,c.i
af[a]=k and'P:@'..b or w(b)c.tag=c.tag+1e3*d
N=N+1
if c.i<c.to or c.want then
c.turn=N end
ac(c)end
if T and#o==0 then
L=true end
local j,t,D={},{},{}local w,N
local k=#o>0 and b('HMGET',c,unpack(af))for c,q in ipairs(o)do
local F,G,h,I=z[c],ad[c],k[c],ag[c]local P,r,k=g,false,G
local m,J
if h and string.byte(h,44)==33 then
m,J=Q(h,ae[c],45,true)end
local y,K
if m and f(h,m-2,m-1)==',"'and f(h,45,44+#ao)==ao then
if f(h,m-14,m-3)==',false,false'then
y,K='false','false'else
y,K=string.match(f(h,math.max(45,m-26),m-3),',([^,]+),(%a+)$')end end
if S[c]then
if not a.decode then
O=true
k,r=0,true else
local m,o,j=H(),f(q,-37),S[c]local m=f(m,1,14)..'8'..f(m,16,34)local f,v,t
if h then
f,v,t=aC(h,q,o,e,p,#i+1,C-n,j,x,m,ae[c])end
if f then
i[#i+1]=f
g=g+j
n=n+t elseif f==false then
k,r=0,true else
local f,c=s(),h and u('P:'..o,h)if not c or c.lane~=a.lane or not f.atHead(c,e,q)then
b('ZREM',l,q)k=0 elseif g>0 and n+c.bytes>C then
k,r=0,true elseif not c.sparse and c.ex and c.ex<=d then
f.expirePacket(c,e)k=0 else
local a=j
if c.sparse then
a=f.claimSparse(c,e,p,m,i,j)elseif not f.claimPacket(c,e,p,m,i,x)then
a=nil end
if a then
if a<j then
k=am(c,c.groups[e].last-a,a)end
g=g+a
n=n+c.bytes else
E=true
k,r=0,true end end end end elseif y and(y=='false'or tonumber(y)>d)then
local b=W(I,K=='true',ag,c)if b then
local d,e,a=v(e,I),H(),#h-J>2 and f(h,J+20)or']'local h,a,k,l=f(h,1,m-3)..',false,"'..e..at..a,#t,#D,#j+1
if M and M[c]and N==c-1 then
w=w or{}w[l]=true end
j[l]=q
N=c
t[a+1]=af[c]t[a+2]=h
t[a+3]='t:'..e
t[a+4]=d
D[k+1]=an
D[k+2]=d
i[#i+1]={f(h,45),b,I}g=g+1 else
r=true end else
r=ah(I,q)==false end
if r then
L=true
for a=c,#o do
z[a].unused=(z[a].unused or 0)+ad[a]z[a].kept=true end
break end
if g>P then
A=A+k
B=math.max(B,ap[c])if k~=G then
F.unused=(F.unused or 0)+G-k end else
if not S[c]then
j[#j+1]=q end
F.unused=(F.unused or 0)+G end end
if x then
a5(x)end
if w and redis.acl_check_cmd('ZREMRANGEBYLEX',l,'-','+')then
local d,c={},1
for a=2,#j+1 do
if not w[a]then
if a-c>3 then
b('ZREMRANGEBYLEX',l,'['..j[c],'['..j[a-1])else
for a=c,a-1 do
d[#d+1]=j[a]end end
c=a end end
j=d end
h.bulk('ZREM',l,j)h.bulk('HSET',c,t)h.bulk('ZADD',m,D)if T and g>au then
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
local k=V
local o=not j and redis.acl_check_cmd('UNLINK',x,k)and not b('ZRANGEBYLEX',x,'-','('..e..'|','LIMIT',0,1)[1]and not b('ZRANGEBYLEX',x,'['..e..'~','+','LIMIT',0,1)[1]if not o then
for b,b in pairs(l or{})do
for c=1,#b,128 do
local c=table.concat(b,'\001',c,math.min(#b,c+127))a[#a+1]='0'a[#a+1]=e..'}'..b.value..(#b>1 and'\001'or'')..c end end
local i,m,n,l,a=j and 128 or 1e3,'['..e..'}','('..e..(j and'}'..string.format('%016.0f',B+1)or'~'),4
repeat
local c=b('ZRANGEBYLEX',x,m,n,'LIMIT',0,l)a=#c==l
for c,c in ipairs(c)do
if i<=0 then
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
i=i-a
m='('..c
l=string.byte(f)==1 and 4 or 128 end until not a or i<=0
if not j and not a then
d[#d+1]=e elseif g>0 then
c[#c+1]=e
c[#c+1]='0000000000000000000000000000000000000000000000000'..string.format('%016.0f',B)..string.sub(h.clock or'',66)end end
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
return ap(M)elseif O then
return r'compressed events require a decoder'elseif E then
return r'missing event body'end
return i end)()end
local m,f=0,g==0 and a.decode and((t and j>1)or(a.layout and j>=64))and 0 or 1
for o=f,2 do
local k=o==0 and math.ceil(j/64)or(o==2 and g==0)and 64 or j-g
local t=o==1 and g>0 and g>=16*#i and k>=16
if t then
k=math.ceil(k*#i/g)+1 end
local f,h=false,x or b('ZRANGEBYLEX',l,F,G,'LIMIT',0,k)x=nil
if not a.decode then
local c=j-g
for b,h in ipairs(h)do
local i=string.sub(h,-37,-37)=='@'local b
if i then
b=u('P:'..string.sub(h,-37))else
local a=string.sub(h,-36)local a,a=N(v(e,a),a)b=a end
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
local q,l
if a.decode and#h>1 and#h<=32 and string.byte(h[1],-37)==64 then
q=a3(h,true)if q then
l=a4()end end
for k,h in ipairs(h)do
if g>=j then
break end
if string.sub(h,-37,-37)=='@'then
local o=string.sub(h,-37)local c=aj or q and q[k]or b('HGET',c,'P:'..o)aj=nil
local b=H()local q=string.sub(b,1,14)..'8'..string.sub(b,16,34)local b,k,r
if c and a.decode and not B then
b,k,r=aC(c,h,o,e,p,#i+1,C-n,j-g,l,q)end
if b==false then
f=true
break end
if b then
i[#i+1]=b
g=g+k
n=n+r else
local k,b=s(),u('P:'..o,c,false,e,a.lane,j-g)if not b or b.lane~=a.lane or not k.atHead(b,e,h)then
f=true
break end
local o=b.schedule or b.times
if not b.sparse and not o and b.ex and b.ex<=d then
local a,a=k.expirePacket(b,e)m=m+math.max(b.n,a or 0)if m>=256 then
break end else
local c,h=j-g,b.bytes
if not h or h>C then
c,h=k.fitPacket(b,e,c,C-n,g==0)end
if not c then
E=true
f=true
break end
if c==0 or(g>0 and n+h>C)then
f=true
break end
local d=not o or(b.latest and b.latest<=d and(not b.ex or b.ex>d))if not b.sparse and d and b.n<=c then
if not k.claimPacket(b,e,p,q,i,l)then
E=true
f=true
break end
g=g+b.n elseif not b.sparse and not o and a.layout and j==a.limit and j>=64 and g>0 then
f=true
break else
local a=k.claimSparse(b,e,p,q,i,c)if not a then
E=true
f=true
break end
if a==0 then
h=0 end
g=g+a end
n=n+h end end elseif ah(string.sub(h,-36),h)==false then
f=true
break end end
if l then
a5(l)end
if g==j or f or#h<k or m>=256 or(o>0 and g>0 and not t)then
break end end
if g>0 then
az(e,p,S,g+k)elseif M then
return ap(M)elseif E and not a.previous and not a.ids then
return r'missing event body'end
return i end
local n
if g~='e:claim'and g~='e:ack'then
function n(d,a,f)if a==nil then
a=b('HGET',c,'e:'..d)end
if a and string.byte(a)==64 then
return s().expiredDelivery(a,e,d)end
return N(v(e,d),d,nil,a,f)end end
if g=='e:retire'then
local c,g,x,A,t,q,B,p=a.job,{},{},{},{},{},{},0
local w=not a.stamp and not a.previewOnly and c.action=='archive'local function C(e,f,i,h,k,l,j)if#g>=c.limit then
return false end
local m=i==aG
local n=(m and'l:'or'e:')..h
local d=A[n]if not d then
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
if k and l and not j and string.sub(e,1,7)=='~pqz1:z'then
local c,a='ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/',0
for b=21,26 do
local b=string.find(c,string.sub(e,b,b),1,true)if not b or#e<26 then
error'Invalid retention text'end
a=a*64+b-1 end
b=math.max(b,math.floor(a/4)%4294967296)elseif k and not l and not j and string.sub(e,1,8)=='\137PGQ\013\010\026\010'then
local c,d,e,a=string.byte(e,11,14)if not a then
error'Invalid retention payload'end
b=math.max(b,((c*256+d)*256+e)*256+a)end
if p+b>c.budget and#g>0 then
return false end
if a.memory and k and f+b+4194304>a.memory then
error'Decoded record exceeds archive memory budget'end
p=p+b
d=#q+1
q[d]={not j and h or false,f,m}A[n]=d
if c.action=='archive'then
local c=redis.sha1hex(e or'')B[d]={f,c,b}t[#t+1]=c
if w and a.stream and p>4194304 then
w=false
x={}end
if w then
x[d]=e or''end end end
local b=c.kind=='group'and e[4]if b and(not q[d][4]or b<q[d][4])then
q[d][4]=b end
local b=o(e)g[#g+1]={b,d,a.sourceIndex}if c.action=='archive'then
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
b('HSET',j,'#lease:'..c.id,o(c))end
return{e,g,x,p,B}end
if e~=a.stamp then
return 0 end
local e=redis.acl_check_cmd
if not e('HSET',j,'x','x')then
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
b('HSET',j,'#retention:'..c.id,o(a.policy))end
return#g end
local f=redis.acl_check_cmd
if not(ao(f,true)and f('ZREM',y,'x')and f('HGET',k,'x')and f('ZCARD',y))then
return redis.error_reply'NOPERM retention settlement required'end
local f=c.kind=='dlq'local o=f and z(d-c.afterMs)..'~'or'~'b('ZCARD',m)b('ZCARD',i)b('ZCARD',y)b('ZCARD',l)local i={}local function m(e,a,b,g)local c
if a.frame then
a,c=s().archiveExpired(a,e)b.reason=c and'ack_timeout'or'expired'b.attempt=c and 1 or 0
b.worker=c and c.worker end
if not f and a.ex and a.ex<=d then
return false end
return C({e,a.kind,a.at or false,a.ex or false,b and b.attempt or 0,b and b.failed or false,b and b.reason or false,b and b.worker or false,a.enc or false,a.pos or false},g,k,a.body,a.enc)end
local function j(e,j,k)local a=e..'|'local a=b('ZRANGEBYLEX',f and y or l,'['..a,'['..a..o,'LIMIT',0,k)for a,a in ipairs(a)do
if#g>=c.limit then
break end
if not f and string.byte(a,-37)==64 then
local c=string.sub(a,-37)local b,d=u('P:'..c),s()if not b or b.lane~=j or not d.atHead(b,e,a)then
return r'Invalid retention packet'end
local a=d.retirePacket(b,e,function(b,c)return m(b,c,nil,a)end)if a>0 then
i[#i+1]={c,a,e}end
if a==0 or a<b.n-b.groups[e].last then
break end else
local g=string.sub(a,-36)local k=v(e,g)local b,j
if f then
b,j=n(g)else
b,j=N(k,g)end
if not b or not j or b.state~=(f and'x'or'r')or not(b.key==a or(not f and h.queuedAs(b,j,a)))then
return r'Invalid retention delivery'end
if f and b.failed+c.afterMs>d then
break end
if not m(g,j,b,a)then
break end
i[#i+1]={g,nil,e}end end end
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
for a,a in ipairs(i)do
local c,d=a[1],a[3]if a[2]then
s().retirePacket(u('P:'..c),d,nil,a[2])else
local e=v(d,c)local a,d
if f then
a,d=n(c)else
a,d=N(e,c)end
if f then
b('ZREM',y,a.key)else
b('ZREM',l,h.readyKeys(a,d))end
aN(e,a,d)end end
return p()end
if g=='e:dead'then
local s,f,m,p,h={},{},0,0,a.keys
if not h then
J(math.max(64,a.limit))local c=e..'|'local d=a.before and'('..c..z(a.before[1])..':'..a.before[2]or'['..c..'~'h=b('ZREVRANGEBYLEX',y,d,'['..c,'LIMIT',0,a.limit)end
local t=#h>1 and redis.acl_check_cmd('HMGET',c,'x')local j,q
for i,l in ipairs(h)do
local r=string.sub(l,-36)local g,d
if t then
if not j or i>q+64 then
local a={}q=i-1
for b=i,math.min(i+63,#h)do
local b=string.sub(h[b],-36)a[#a+1]='e:'..b
a[#a+1]='d:'..v(e,b)end
j=b('HMGET',c,unpack(a))end
local a=(i-q)*2
g,d=n(r,j[a-1],j[a])else
g,d=n(r)end
if g and g.gid==e and g.state=='x'and g.key==l then
local c,e,h=false,0,d.frame and s or K
if not h[d.body]then
if a.peek and(g.bytes or not d.enc)then
e=g.bytes or b('HSTRLEN',k,d.body)else
c=b('HGET',k,d.body)e=Q(c,d.enc)end end
m=m+e
local b=m>(a.budget or C)and(a.budget or#f>0)if b and a.peek then
f[#f+1]={l,g.failed,e}end
if b then
break end
if a.peek then
h[d.body]=true
f[#f+1]={l,g.failed,e}elseif d.frame then
local a=d.frame
if c then
local b={}h[d.body]=b
f[#f+1]={o{kind=a.kind,fair=a.fair,at=a.at,ex=a.ex,ttl=a.ttl,bin=a.bin,map=a.map,times=a.times,timeout=a.timeout},c,a.ids,a.schedule or false,b}end
local a=h[d.body]a[#a+1]=p*64+d.slot-1 else
R(f,g,d,c)end
p=p+1 end end
if a.peek then
return#f>0 and o(f)or'[]'end
return f end
if g=='e:ack'or g=='e:fail'then
local f=h.done or 0
if g=='e:ack'and(#a.ids>1 or t)and#a.ids<=96 and string.byte(a.ids[1],35)==35 then
local b=a6(e,#a.ids==1)if b then
if#a.ids>1 then
J(math.min(#a.ids,128))end
return f+b end end
if#a.ids>1 then
B,Z={},0 end
local function h(h)local c=b('HGET',c,'t:'..h)if c and string.sub(c,1,1)=='+'then
if g=='e:ack'and not a.turn and string.sub(c,2,#c-37)==e then
local a=b('ZSCORE',i,string.sub(c,-36))if not a or tonumber(a)>d then
f=f+1 end end elseif c then
local b,i=N(c,string.sub(c,-36))if b and b.gid==e and b.state=='i'and b.receipt==h then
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
if am then
if#a.ids>1 then
B,Z={},0 end
local i,f,o=0,{},#a.ids>1 and redis.acl_check_cmd('HMGET',c,'x')local j,k
local function q(k,a)local l,a,h=v(e,k),n(k,a)if not a then
local c=b('HGET',c,w(k))local f=c and s().packetKey(c)if f then
local c=u('P:'..f)local g=c and c.groups[e]local b=g and b('ZSCORE',m,v(c.clock or e,f))if b and tonumber(b)<=d then
s().expirePacket(c,e)a,h=n(k)j=nil end end end
if a then
aD(l,a,h,p)if a.state=='x'and(g=='e:discard'or not h.ex or h.ex>d)then
f[#f+1]=a.key
if g=='e:discard'then
aN(l,a,h)elseif a==h then
a.reason=nil
a.failed=nil
a.worker=nil
a.attempt=0
al(l,a,h,d,'redrive')else
al(l,{id=k,gid=e,attempt=0},h,d,'redrive')end
i=i+1 end end end
local d={}for h,l in ipairs(a.ids)do
if o and(not j or h>k+128)then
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
local b=w()B(k,c,i)if a.leaseClock and type(b)=='table'and#b>0 then
b[#b+1]=d end
return b end)()