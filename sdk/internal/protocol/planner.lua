local c,i,j,d=KEYS[1],cjson.decode,cjson.encode,redis.call
local a=i(ARGV[1])local b,h=a.size,a.layout
assert(b>=1 and b<=256 and b%1==0 and type(h)=='string','Invalid layout')local k=d('HGET',c,'#gate')assert(k and(k==h or tonumber(k)),'Shard topology mismatch')local e={'run',''}local function g(b,c,a)a.layout=h
a.shardIndex=b
e[#e+1]=tostring(b)e[#e+1]=c
e[#e+1]=j(a)end
local function f(b)a.step=b
e[2]=j(a)return e end
local function l(a)if a and string.sub(a,1,1)=='!'then
return redis.error_reply('ERR '..string.sub(a,2))end
return{'done',a or''}end
local function e(a)if#a<=9 then
return 0,tonumber(a)end
return tonumber(string.sub(a,1,-10)),tonumber(string.sub(a,-9))end
local function n(b,a)if a>=1e9 then
b,a=b+1,a-1e9 end
if b==0 then
return tostring(a)end
return string.format('%.0f%09d',b,a)end
local function p(a,c,f)local b,a=e(a)local c,d=e(c)if f then
b,a=b-c,a-d
if a<0 then
b,a=b-1,a+1e9 end
if b<0 then
return'0'end else
b,a=b+c,a+d
if a>=1e9 then
b,a=b+1,a-1e9 end end
return n(b,a)end
local function m(a,d,f)local c,a=e(a)a=a+(c%b)*1e9
local d=(d-f)%b<a%b and 1 or 0
return n(math.floor(c/b),math.floor(a/b)+d)end
local function q(c)if not a.rotate then
return 0 end
local a=c.key and'q'..c.key or'n:'..c.lane..':'..c.name
return tonumber(string.sub(redis.sha1hex(a),1,8),16)%b end
local function r(b,a,d)local b,c=b=='e:create'and a.config.capacity or a.capacity,{}for a,b in pairs(a)do
c[a]=b end
if b and b~=cjson.null then
c.slice=m(b,d,q(a))end
return c end
local function s(c,j,k)local l={}for a=1,b do
l[a]={}end
local a=c.op
if a~='g:rate'and a~='e:rate'and a~='g:batch'and a~='e:batch'then
return l end
local a=j[1].policies
for b,b in ipairs(j)do
assert(#b.policies==#a,'Inconsistent quota count')end
for n,a in ipairs(a)do
local e=a.index and c.params.items[a.index+1].params or c.params
local r,o=e.seconds*1e3,a.seconds~=e.seconds
local f,c,g=k-k%r,0,false
for b,b in ipairs(j)do
local b=b.policies[n]assert(b.key==a.key and b.index==a.index and b.consumer==a.consumer and b.fair==a.fair and b.capacity==a.capacity and b.seconds==a.seconds,'Inconsistent shard policies')if b.start then
g=true
if not o then
f=math.max(f,b.start)end end
c=math.max(c,b.hold or 0)end
local d=e.capacity~=cjson.null and e.capacity or false
local h,i,s=d or'0',{},false
for a,b in ipairs(j)do
local b=b.policies[n]i[a]=not o and b.start==f and b.used or'0'h=p(h,i[a],true)if i[a]~='0'then
s=true end end
if(o and(c>k or g))or(a.fair and d~=a.capacity and s)then
c=math.max(c,f+r)end
local e=d and q(e)for b=1,b do
l[b][n]={key=a.key,consumer=a.consumer,start=g and f or nil,used=i[b],hold=c>k and c or nil,jointMax=g and d and not a.consumer and tonumber(h)<16 and tonumber(h)or nil,slice=d and m(d,b-1,e)or nil,credit=g and d and p(i[b],m(h,b-1,e))or nil}end end
return l end
local m
local function n(e,b)if a.ticket then
d('HDEL',c,'#request','#transfer')if b then
d('HSET',c,'#empty',j(b))end else
if k==a.rev then
d('HDEL',c,'#snapshot','#request')d('HSET',c,'#gate',h,'#done',a.rev)else
d('HDEL',c,'#request')end end
if a.mine then
return l(e)end
return m()end
local function o()if b==1 then
return n(a.result)end
for b=1,b-1 do
g(b,'m:release',{rev=a.rev})end
a.apply=nil
return f'released'end
local function p(f,e)local h,d=f.params,a.apply
local c
if h.items then
c={items={}}for d,a in ipairs(h.items)do
local b=r(a.op,a.params,e)b.op=a.op
c.items[d]=b end else
c=r(f.op,h,e)end
c.rev=a.rev
c.instant=d.instant
c.blocked=d.blocked
c.removal=d.removal
c.fairHold=d.fairHold
c.shards=b
c.adjust=d.adjust[e+1]c.open=d.concurrent and e>0 or nil
g(e,f.op,c)end
local function q(h)local g,k,e,m,l,j={},0,nil,true,0,nil
for b=1,b do
if ARGV[b+1]=='0'then
a.result=d('HGET',c,'#reply')or''return o()end
local a=i(ARGV[b+1])g[b]=a
a.policies=a.policies or{}k=math.max(k,a.now)e=e or a.blocked
m=m and a.ready
if a.removal~=g[1].removal then
e=e or'Inconsistent deletion target'end
if h.op=='g:retention'and a.retention~=g[1].retention then
e=e or'Inconsistent retention subscription'end
if h.op=='g:fair'then
local a=a.policies[1]or{}j=j or a
if a.capacity~=j.capacity or a.seconds~=j.seconds or a.fair~=j.fair then
e=e or'Inconsistent fair quota configuration'end
if a.start and a.used~='0'then
l=math.max(l,a.start+a.seconds*1e3)end end end
local c
for a,a in ipairs(g)do
if a.now<l then
c=l end end
a.apply={instant=k,blocked=e,removal=g[1].removal,fairHold=c,adjust=e and{}or s(h,g,k),concurrent=m and not e}if a.apply.concurrent then
for a=0,b-1 do
p(h,a)end
a.apply=nil
return f'concurrent'end
p(h,0)return f'primary'end
local function r(d)local c,e=d.params,d.op
local a={rev=a.rev,op=e,lane=c.lane,key=c.key,name=c.name,children=c.children~=cjson.null and c.children or nil,policy=e=='g:retention'and c.policy or nil,lanes=e=='g:batch'and c.items[1].params.lane~=nil}if c.items then
a.rates={}end
local e,h={},true
for f,b in ipairs(c.items or{d})do
local d=b.params
if b.op=='g:state'then
e[#e+1]='q'..d.key
if d.state~='ACTIVE'and d.state~='PAUSED'then
h=false end elseif b.op~='g:rate'then
h=false end
if b.op=='g:state'or b.op=='g:delay'or d.resume then
a.timers=true end
if c.items and(b.op=='g:rate'or b.op=='e:rate')then
a.rates[#a.rates+1]={index=f-1,key=d.key,lane=d.lane,name=d.name}end end
if h then
a.parallel=true
if#e>0 then
a.states=e end end
for b=0,b-1 do
g(b,'m:hold',a)end
return f'held'end
local function s(c,d)local c=c.params
c.size,c.epoch,c.ticket,c.empty=b,a.rev,a.ticket,d
g(c.target,'m:quote',c)return f'quote'end
local function t(c)if a.donor==c then
a.donor=(a.donor-1)%b
a.visited=a.visited+1 end
if a.visited<b then
g(a.donor,'m:credit',{epoch=a.rev,ticket=a.ticket,items=a.needs})return f'paid'end
for c,b in ipairs(a.needs)do
if b.units==0 then
a.grant[c].empty=false
if b.more then
a.more=true end end end
g(c,'m:credit',{epoch=a.rev,ticket=a.ticket,items=a.grant,receive=true,donor=a.donor})a.grant,a.needs=nil,nil
return f'received'end
local function u(d,e)assert(ARGV[2]~='-9','Shard transfer revision mismatch')local c=i(ARGV[2])if e=='received'then
return n(a.more and not c.empty and'more'or'1',c.empty)end
if e=='quote'then
if not c.needs then
return n'1'end
a.needs,a.donor,a.visited,a.grant=c.needs,c.donor or(d-1)%b,0,{}for c,b in ipairs(a.needs)do
a.grant[c]={key=b.key,consumer=b.consumer,start=b.start,units=0,empty=true}end else
local d=true
for b,e in ipairs(a.needs)do
if c[b]<0 then
a.grant[b].empty=false else
e.units=e.units-c[b]a.grant[b].units=a.grant[b].units+c[b]end
if e.units>0 then
d=false end end
if not d or c[#a.needs+1]==1 then
a.donor=(a.donor-1)%b end
a.visited=d and b or a.visited+1 end
return t(d)end
m=function()local g=a.request
a={size=b,layout=h,rotate=string.sub(h,1,3)=='v2-',request=g}local h,k,f,m,n=unpack(d('HMGET',c,'#seq','#request','#transfer','#empty','#transferSeq'))local e
if k then
e=i(k)elseif not g then
return l()else
e=g
assert(type(e.id)=='string'and type(e.params)=='table'and type(e.op)=='string','Invalid change')local a=e.op=='m:credit'if a then
local a=e.params
if a.name==cjson.null then
a.name=nil end
if a.groups==cjson.null then
a.groups=nil end
assert(type(a.target)=='number'and a.target>=0 and a.target<b and a.target%1==0,'Invalid credit target')assert(a.chunk and a.chunk>0 and a.required and a.required>=1,'Invalid credit demand')end
local b=tonumber(a and(n or'0')or(h or'0'))+1
assert(b<9007199254740992,'Revision exhausted')assert(redis.acl_check_cmd('HDEL',c,'#request'),'Shard recovery permissions required')d('HDEL',c,'')if a then
f=string.format('%.0f',b)d('HSET',c,'#transferSeq',f,'#transfer',f,'#request',j(e))else
h=string.format('%.0f',b)if m then
d('HDEL',c,'#empty')end
local a=d'TIME'd('HSET',c,'#seq',h,'#request',j(e),'#helpAfter',a[1]*1e3+math.floor(a[2]/1e3)+3)end end
a.rev,a.ticket=h or'0',f or nil
a.mine=g and g.id==e.id
if a.mine and f then
a.request=nil end
if f then
return s(e,m or nil)end
return r(e)end
local e=a.step
if e=='checked'then
return l(ARGV[2])end
if not e then
if k=='0'then
g(0,'m:finish',{})return f'redo'end
return m()end
if e=='redo'then
return m()end
local j,h,k=unpack(d('HMGET',c,'#seq','#request','#transfer'))if not h or(j or'0')~=a.rev or(k or nil)~=a.ticket then
if not a.mine then
return m()end
if a.ticket then
return l'1'end
if d('HGET',c,'#applied')==a.rev then
return l(d('HGET',c,'#reply'))end
g(0,'m:check',{op=a.request.op,params=a.request.params})return f'checked'end
local c=i(h)if a.ticket then
return u(c.params.target,e)end
if e=='held'then
return q(c)end
if e=='released'then
return n(a.result)end
if e=='primary'then
a.result=ARGV[2]if b==1 or string.sub(a.result,1,1)=='!'then
return o()end
for a=1,b-1 do
p(c,a)end
a.apply=nil
return f'replicated'end
if e=='concurrent'then
a.result=ARGV[2]end
assert(e=='concurrent'or e=='replicated','Invalid revision step')for b=2,#ARGV do
assert(ARGV[b]==a.result,'Shard configuration diverged')end
if e=='concurrent'and not string.find(a.result,'!',1,true)then
return n(a.result)end
return o()