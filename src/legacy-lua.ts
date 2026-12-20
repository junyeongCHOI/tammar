import { retireLegacy } from './retention-lua.js';
import { publicationChecks } from './publication-lua.js';

// Sorted prefixes isolate lanes, modes and shards.
export const legacyLua = String.raw`
if string.sub(op,1,2)=='l:' then
  local ready,dead=idx(1),idx(2)
  -- Check the entire transition before unlinking a job. Lua cannot roll writes back.
  local ok=redis.acl_check_cmd
  local function denied() return redis.error_reply('NOPERM legacy queue permissions required') end
  local function canClean()
    return ok('HDEL',L,'x') and ok('ZREM',LR,'x') and ok('ZREM',dead,'x')
      and ok('HLEN',LB) and ok('ZCARD',LR) and ok('DEL',L) and ok('DEL',dead)
      and (p.persist or (ok('ZREVRANGE',LR,0,0) and ok('PEXPIREAT',L,now)
        and ok('PEXPIREAT',LR,now) and ok('PEXPIREAT',dead,now)))
  end
  local function canFinish(block)
    return canClean() and ok('HDEL',LB,'x') and ok('ZREM',LT,'x')
      and ok('HSET',L,'x','x') and ok('ZADD',LR,0,'x')
      and (not block or ok('HINCRBY',L,'x',1))
  end
  local function canExpire(block)
    return canFinish(block) and ok('ZREM',ready,'x') and ok('ZADD',dead,0,'x')
  end
  local function canSettle(block,batch)
    return ok('HGET',L,'x') and ok('ZSCORE',LR,'x') and canFinish(block)
      and (not (batch or (block and not block.index)) or ok('HMGET',L,'x'))
      and (not (p.reason or p.failed) or ok('ZADD',dead,0,'x'))
  end
  -- Pending jobs omit fields already encoded in their key.
  local function get(k,raw)
    local v=raw
    if v==nil then v=call('HGET',L,k) end
    if not v or string.sub(v,1,1)~='{' then return end
    local j=decode(v)
    if j.o then
      j.order=j.o..'|'..k
      j.o=nil
      j.g=0
      if j.h then
        j.id=string.sub(k,3)
        j.d=k
      else
        j.b=string.sub(k,3,38)
        j.i=tonumber(string.sub(k,40))
        if j.id then j.d='u:'..j.id
        else j.fixed=true; j.d='b:'..j.b end
      end
    end
    return j
  end
  local function save(k,v) call('HSET',L,k,encode(v)) end
  local function cleanup(k)
    if string.sub(k,1,2)=='x:' then call('ZREM',dead,string.sub(k,3)) end
    call('HDEL',L,k)
    if call('ZREM',LR,k)>0 then freed=true end
  end
  local function current(k,v)
    if v==nil then v=call('HGET',L,k) end
    if not v then return end
    local untilAt=call('ZSCORE',LR,k)
    if untilAt and tonumber(untilAt)<=now then
      if not p.validateOnly then cleanup(k) end
      return nil
    end
    return v
  end
  local function sortTime(t)
    if t<0 then return '0'..string.format('%016.0f',9000000000000000+t) end
    return '1'..string.format('%016.0f',t)
  end
  local function prefix(lane,m,s) return lane..'|'..m..'|'..s..'|' end
  local function blockKey(m,b,i) return m..':'..b..':'..i end
  local function unlink(j,remove)
    local entry=prefix(j.l,j.m,j.s)..j.order
    if remove then
      remove[#remove+1]=entry
      if j.m~='o' and j.m~='O' then remove[#remove+1]=prefix(j.l,j.m,'*')..j.order end
    elseif j.m=='o' or j.m=='O' then call('ZREM',ready,entry)
    else call('ZREM',ready,entry,prefix(j.l,j.m,'*')..j.order) end
  end
  local function deadKey(k,j) return j.l..'|'..sortTime(j.failed)..'|'..(j.r or '')..'|'..k end
  local function append(list,key,value)
    local pos=#list
    list[pos+1]=key
    list[pos+2]=value
  end
  local function finish(k,j,batch)
    if batch then
      local keys,fields,letters=batch.keys,batch.fields,batch.letters
      keys[#keys+1]=k
      fields[#fields+1]=k
      if j.fixed then batch.block=j.d; batch.grace=j.g
      elseif j.g>0 then
        batch.history=batch.history or {}
        append(batch.history,now+j.g,j.d)
      elseif not j.h then fields[#fields+1]=j.d end
      if j.failed then letters[#letters+1]=deadKey(k,j) end
      return
    end
    call('ZREM',LT,k)
    if j.failed then call('ZREM',dead,deadKey(k,j)) end
    call('HDEL',LB,k)
    freed=true
    if j.g==0 and not j.fixed then
      if j.h then call('HDEL',L,k) else call('HDEL',L,k,j.d) end
      return
    end
    call('HDEL',L,k)
    if j.fixed then
      local counter='n:'..j.d
      if call('HINCRBY',L,counter,-1)>0 then return end
      call('HDEL',L,counter)
    end
    if j.g>0 then call('ZADD',LR,now+j.g,j.d) else call('HDEL',L,j.d) end
  end
  local function expire(k,j)
    unlink(j)
    finish(k,j)
    if j.g>0 then
      j.reason='expired'; j.failed=j.exp
      local x=deadKey(k,j)
      j.order=nil
      save('x:'..x,j)
      call('ZADD',dead,0,x)
      call('ZADD',LR,now+j.g,'x:'..x)
    end
  end
  local function mark(k,j,reason,err)
    if j.failed then call('ZREM',dead,deadKey(k,j)) end
    j.failed=err and now or j.due
    j.reason=reason; j.err=err
    call('ZREM',LT,k)
    save(k,j)
    call('ZADD',dead,0,deadKey(k,j))
  end
  local function tick(n,history)
    local due=dueTimers or call('ZRANGEBYSCORE',LT,'-inf',now,'LIMIT',0,n)
    local old=dueHistory or call('ZRANGEBYSCORE',LR,'-inf',now,'LIMIT',0,history or n)
    if #due>0 then
      if not (ok('HGET',L,'x') and canExpire(true)) then return end
    elseif #old>0 and not canClean() then return end
    if p.validateOnly then return 0 end
    for _,k in ipairs(due) do
      local j=get(k)
      if not j then call('ZREM',LT,k)
      elseif j.r then mark(k,j,'ack_timeout')
      else expire(k,j) end
    end
    -- History scores are unique by member. Delete bounded chunks, including
    -- any expired dead-letter pointers, under the same script lock.
    for first=1,#old,512 do
      local last=math.min(#old,first+511)
      local letters={}
      for i=first,last do
        local k=old[i]
        if string.sub(k,1,2)=='x:' then letters[#letters+1]=string.sub(k,3) end
      end
      if #letters>0 then call('ZREM',dead,unpack(letters)) end
      call('HDEL',L,unpack(old,first,last))
      call('ZREM',LR,unpack(old,first,last))
      freed=true
    end
    return #due+#old
  end
  if op=='l:tick' then return tick(p.limit) or denied() end

  ${publicationChecks}
  if op=='l:put' then
    local n,fixed=#p.rows,p.fixed
    if not (ok('HSET',L,'x','x') and ok('HSET',LB,'x','x') and ok('HINCRBY',L,'order',1)
      and ok('ZADD',ready,0,'x') and (not p.ttl or ok('ZADD',LT,0,'x'))
      and ok('HGET',L,'x') and ok('ZSCORE',LR,'x') and (fixed or n==1 or ok('HMGET',L,'x'))
      and ok('HLEN',LB) and ok('PERSIST',L) and ok('PERSIST',LR) and ok('PERSIST',dead)) then
      return denied()
    end
    local invalid=keyError('HLEN',LB) or keyError('ZCARD',ready) or keyError('ZCARD',dead)
        or keyError('ZCARD',LT) or keyError('ZCARD',LR)
    if invalid then return invalid end
    if not counterValue(call('HGET',L,'order')) then
      return redis.error_reply('ERR invalid legacy publication counter')
    end
    if not canPublish(p.lane) then return redis.error_reply('ERR lane closed to publishing') end
    if not tick(math.min(1024,n),math.min(2048,2*n)) then return denied() end
    local mask,seen,added={},{},false
    local expiring=false
    -- Resolve all conflicts before writing. Lua errors do not undo writes.
    for first=1,(fixed and 1 or n),512 do
      local last=fixed and 1 or math.min(n,first+511)
      local old
      if first<last then
        local keys={}
        for i=first,last do keys[i-first+1]=p.rows[i].d end
        old=call('HMGET',L,unpack(keys))
      end
      for i=first,last do
        local item=fixed or p.rows[i]
        local d=item.d
        local value=seen[d] or current(d,old and old[i-first+1])
        if value then
          local sig=value
          if string.sub(value,1,1)=='{' then sig=decode(value).h
          elseif #value>44 then sig=string.sub(value,1,44) end
          if sig~=item.sig then return redis.error_reply('ERR conflicting message ID') end
          if fixed then return {0} end
          mask[i]=0
        else
          if not expiring and p.ttl and item.at and item.at+p.ttl<=now then
            if not canExpire(fixed) then return denied() end
            expiring=true
          end
          mask[i]=1
          added=true
        end
        seen[d]=item.sig
      end
    end
    if p.validateOnly or not added then return mask end
    wake(LB,L,LR,dead)
    local seq=string.format('%016.0f',call('HINCRBY',L,'order',1))
    if fixed then call('HSET',L,fixed.d,fixed.sig,'n:'..fixed.d,n) end
    local positions={}
    for first=1,n,256 do
      local state,bodies,entries,timers={},{},{},{}
      for i=first,math.min(n,first+255) do
        if fixed or mask[i]==1 then
          local item=fixed or p.rows[i]
          local m,s,b,d=item.m,item.s,item.b,item.d
          local pos
          if b then
            pos=positions[b] or 0
            positions[b]=pos+1
          end
          local exp=p.ttl and (item.at or now)+p.ttl
          local compact=p.grace==0
          local combined=compact and not b
          local k=b and blockKey(m,b,pos) or (combined and d or 'j:'..d)
          local order=sortTime(item.at or exp or 9000000000000000)..seq..string.format('%05d',i)
          local j={l=p.lane,m=m,s=s,at=item.at,exp=exp,enc=p.rows[i].enc}
          if compact and (not exp or exp>now) then
            j.o=order
            if combined then j.h=item.sig else j.id=item.id end
          else
            j.id=item.id; j.d=d; j.b=b; j.i=pos; j.g=p.grace
            if fixed then j.fixed=true end
            j.order=order..'|'..k
          end
          if exp and exp<=now then
            if not fixed and p.grace>0 then call('HSET',L,d,item.sig) end
            expire(k,j)
          else
            if not fixed and not combined then append(state,d,item.sig) end
            append(state,k,encode(j))
            append(bodies,k,body(i))
            local suffix=j.order or order..'|'..k
            append(entries,0,prefix(p.lane,m,s)..suffix)
            if m~='o' and m~='O' then append(entries,0,prefix(p.lane,m,'*')..suffix) end
            if exp then append(timers,exp,k) end
          end
        end
      end
      if #state>0 then
        call('HSET',L,unpack(state))
        call('HSET',LB,unpack(bodies))
        call('ZADD',ready,unpack(entries))
        if #timers>0 then call('ZADD',LT,unpack(timers)) end
      end
    end
    if fixed then return {1} end
    return mask
  end

  -- Each batch covers independent messages or a single fixed block.
  local function flush(batch)
    local keys,fields,letters=batch.keys,batch.fields,batch.letters
    if #keys==0 then return end
    if batch.block then
      local counter='n:'..batch.block
      if call('HINCRBY',L,counter,-#keys)==0 then
        fields[#fields+1]=counter
        if batch.grace>0 then call('ZADD',LR,now+batch.grace,batch.block)
        else fields[#fields+1]=batch.block end
      end
    end
    if batch.receipts then call('HSET',L,unpack(batch.receipts)) end
    if batch.history then call('ZADD',LR,unpack(batch.history)) end
    if #letters>0 then call('ZREM',dead,unpack(letters)) end
    call('ZREM',LT,unpack(keys))
    call('HDEL',LB,unpack(keys))
    call('HDEL',L,unpack(fields))
    freed=true
  end

  -- A matching late ACK resolves a timeout. An explicit failure is final.
  local function single(a,reason,lane,m,old,batch)
    if old==nil then old=call('HGET',L,a.d) end
    if not old then return 0 end
    local k,j
    if string.sub(old,1,1)=='{' then
      k=a.d
      j=get(k,old)
    elseif #old>44 then
      if reason or not current(a.d,old) then return 0 end
      local receipt,l,mode=string.match(old,'|([^|]+)|([^|]+)|([^|]+)$')
      if receipt==a.r and (not lane or (l==lane and mode==m)) then return 2 end
      return 0
    else
      k='j:'..a.d
      j=get(k)
    end
    if not j or j.r~=a.r then return 0 end
    if lane and (j.l~=lane or j.m~=m) then return 0 end
    if j.err then return j.err==reason and 2 or 0 end
    if reason then mark(k,j,'failed',reason)
    else
      if j.g>0 then
        -- One record covers both repeated publishes and repeated ACKs.
        local record=old..'|'..a.r..'|'..j.l..'|'..j.m
        if batch then
          batch.receipts=batch.receipts or {}
          append(batch.receipts,j.d,record)
        else call('HSET',L,j.d,record) end
      end
      finish(k,j,batch)
    end
    return 1
  end

  local function saveRange(key,r)
    if r.left==0 and r.g==0 then call('HDEL',L,key); return end
    save(key,r)
    if r.left==0 then call('ZADD',LR,now+r.g,key) end
  end
  local function settle(a,reason,lane,m)
    local key='r:'..a.r
    local value=current(key)
    if not value then return 0 end
    local r=decode(value)
    if r.b~=a.b or r.i~=a.i or (lane and (r.l~=lane or r.m~=m)) then return 0 end
    if a.index and (a.index<0 or a.index>=r.n) then return 0 end
    if not a.index and r.failed then return 0 end
    local batch,keys,records
    if not a.index and not reason and r.n>1 then
      batch={keys={},fields=r.g==0 and {key} or {},letters={}}
      keys={}
      for i=1,r.n do keys[i]=blockKey(r.m,r.b,r.i+i-1) end
      records=call('HMGET',L,unpack(keys))
    end
    local changed=false
    for i=a.index or 0,a.index or r.n-1 do
      local pos=tostring(i)
      local k=keys and keys[i+1] or blockKey(r.m,r.b,r.i+i)
      if r.done[pos] then
        if reason or r.done[pos]~=1 then return 0 end
      else
        local j=get(k,records and records[i+1])
        if not j or j.r~=a.r then return 0 end
        if j.err then return j.err==reason and 2 or 0 end
        if reason then
          mark(k,j,'failed',reason)
          r.failed=true
        else
          finish(k,j,batch)
          if not batch or r.g>0 then
            r.done[pos]=1
            r.left=r.left-1
          end
        end
        changed=true
      end
    end
    if not changed then return 2 end
    if batch then flush(batch) end
    if not batch or r.g>0 then saveRange(key,r) end
    return 1
  end
  -- Validate the entire receipt before applying mixed handler outcomes.
  local function settleMixed(a,failed)
    local key='r:'..a.r
    local value=current(key)
    if not value then return 0 end
    local r=decode(value)
    if (r.m~='u' and r.m~='U') or r.b~=a.b or r.i~=a.i or r.left~=r.n
      or r.failed or #failed==0 or #failed>r.n then return 0 end
    local reasons,keys={},{}
    for _,failure in ipairs(failed) do
      local i,err=failure[1],failure[2]
      if i<0 or i>=r.n or i%1~=0 or reasons[i] or type(err)~='string' then return 0 end
      reasons[i]=err
    end
    for i=1,r.n do keys[i]=blockKey(r.m,r.b,r.i+i-1) end
    local records=call('HMGET',L,unpack(keys))
    for i=1,r.n do
      local j=get(keys[i],records[i])
      if not j or j.r~=a.r or j.err then return 0 end
      records[i]=j
    end
    local batch={keys={},fields={},letters={}}
    for i=1,r.n do
      local err=reasons[i-1]
      if err then mark(keys[i],records[i],'failed',err)
      else
        finish(keys[i],records[i],batch)
        r.done[tostring(i-1)]=1
      end
    end
    flush(batch)
    r.failed=true; r.left=#failed
    saveRange(key,r)
    return 1
  end
  if op=='l:settle' then
    if p.reason and not p.block then
      if not (ok('HGET',L,'x') and ok('HSET',L,'x','x') and ok('ZREM',LT,'x')
        and ok('ZREM',dead,'x') and ok('ZADD',dead,0,'x')) then return denied() end
    elseif not canSettle(p.block,p.rows and #p.rows>1) then return denied() end
    if p.block and p.failed then return settleMixed(p.block,p.failed) end
    if p.block then return settle(p.block,p.reason)>0 and 1 or 0 end
    if #p.rows==1 then return single(p.rows[1],p.reason)>0 and 1 or 0 end
    local count=0
    for first=1,#p.rows,512 do
      local last=math.min(#p.rows,first+511)
      local keys,batch={},{keys={},fields={},letters={}}
      for i=first,last do keys[i-first+1]=p.rows[i].d end
      local records=call('HMGET',L,unpack(keys))
      for i=first,last do
        if single(p.rows[i],p.reason,nil,nil,records[i-first+1],batch)>0 then count=count+1 end
      end
      flush(batch)
    end
    return count
  end

  ${retireLegacy}
  if op=='l:dead' then
    if not (ok('HGET',L,'x') and ok('HGET',LB,'x') and ok('ZSCORE',LR,'x')
      and ok('ZRANGEBYLEX',dead,'-','+') and tick(p.limit)) then return denied() end
    local base=p.lane..'|'
    local rows=call('ZRANGEBYLEX',dead,'['..base,'['..base..string.char(255),'LIMIT',0,p.limit)
    local out={}
    for _,key in ipairs(rows) do
      local k=string.match(key,'|([^|]+)$')
      local x=current('x:'..key)
      local j=x and decode(x) or get(k)
      if j and j.reason and deadKey(k,j)==key then
        local payload=not x and call('HGET',LB,k) or ''
        out[#out+1]={key,encode(j),payload}
      end
    end
    return out
  end
  if op=='l:discard' then
    if call('ZSCORE',dead,p.key)==false then return 0 end
    if not canFinish(true) then return denied() end
    local k=string.match(p.key,'|([^|]+)$')
    local x=current('x:'..p.key)
    if x then
      if decode(x).l~=p.lane then return 0 end
      cleanup('x:'..p.key)
      return 1
    end
    local j=get(k)
    if not j or j.l~=p.lane or not j.reason or deadKey(k,j)~=p.key then return 0 end
    if j.b then
      local key='r:'..j.r
      local r=get(key)
      if r then
        r.done[tostring(j.i-r.i)]=2
        r.left=r.left-1
        r.failed=true
        saveRange(key,r)
      end
    end
    finish(k,j)
    return 1
  end

  if op=='l:get' or op=='l:wait' then
    local waiting=op=='l:wait'
    local function canReadLimits()
      return ok('HGET',G,'x') and (ok('HMGET',G,'x') or #bindings(p.lane)==0)
    end
    local function canClaim()
      return ok('HGET',LB,'x') and ok('HSET',L,'x','x') and ok('ZREM',ready,'x')
        and ok('ZADD',LT,0,'x') and (ok('HSET',G,'x','x') or #bindings(p.lane)==0)
    end
    local ack=0
    if p.prev then
      local a=p.prev
      if not canSettle(a.b and a) or (p.limit>0 and not (canClaim() and canReadLimits()
        and ok('ZRANGEBYLEX',ready,'-','+'))) then return denied() end
      local state=a.b and settle(a,nil,p.lane,p.m) or single(a,nil,p.lane,p.m)
      -- Signal a repeated ACK so the router never probes another shard for it.
      if state~=1 then return {state==2 and not a.b and (p.shardIndex and 2 or 1) or 0,{}} end
      ack=1
    end
    local base=prefix(p.lane,p.m,p.shard or '*')
    local n=waiting and 1 or allowance(p.lane,p.limit)
    local cap=(waiting or not p.scheduled) and '' or sortTime(now)
    -- Borrow before splitting a block when another due item is available.
    if p.layout and not p.rebalanced and not waiting and n>0 and n<p.limit
      and (p.m=='b' or p.m=='B' or p.m=='u' or p.m=='U')
      and call('ZRANGEBYLEX',ready,'['..base,'['..base..cap..string.char(255),'LIMIT',n,1)[1] then
      return -7
    end
    if n<=0 then
      if needsCredit and call('ZRANGEBYLEX',ready,'['..base,'['..base..cap..string.char(255),'LIMIT',0,1)[1] then
        return -7
      end
      return {ack,{}}
    end
    local entries=call('ZRANGEBYLEX',ready,'['..base,'['..base..cap..string.char(255),'LIMIT',0,n)
    if #entries>0 and not waiting and not p.prev and not canClaim() then return denied() end
    local out={}
    local first,firstExpiry
    local range
    local nextEntry=1
    -- Bound read-ahead to metadata. Only fetch a payload after the block,
    -- deadline and decoder checks pass for that position.
    local multi=#entries>1 and ok('HMGET',L,'x')
    local keys,records,offset
    local skipped,refilled=false,false
    -- Buffer metadata only. Flush before a refill so a lease cannot be read twice.
    local remove,states,timers
    if #entries>1 then remove,states,timers={},{},{} end
    local function commit()
      if not states or #states==0 then return end
      call('ZREM',ready,unpack(remove))
      call('HSET',L,unpack(states))
      call('ZADD',LT,unpack(timers))
      remove,states,timers={},{},{}
    end
    while #out<n do
      local entry=entries[nextEntry]
      if not entry and skipped and not refilled then
        commit()
        entries=call('ZRANGEBYLEX',ready,'['..base,'['..base..cap..string.char(255),'LIMIT',0,n-#out+16)
        nextEntry=1
        records=nil
        entry=entries[1]
        refilled=true
      end
      if not entry then break end
      local k,j
      if multi then
        if not records or nextEntry>offset+#keys then
          offset=nextEntry-1
          keys={}
          for i=nextEntry,math.min(#entries,nextEntry+63) do
            keys[i-offset]=string.match(entries[i],'|([^|]+)$')
          end
          records=call('HMGET',L,unpack(keys))
        end
        k=keys[nextEntry-offset]
        j=get(k,records[nextEntry-offset])
      else
        k=string.match(entry,'|([^|]+)$')
        j=get(k)
      end
      nextEntry=nextEntry+1
      if not j or j.r then call('ZREM',ready,entry)
      elseif j.exp and j.exp<=now then
        if not skipped and (not canExpire(j.fixed) or (waiting and not canReadLimits())) then
          if #out>0 or ack==1 then break end
          return denied()
        end
        expire(k,j)
        skipped=true
      elseif waiting then
        if allowance(p.lane,1)==0 then return p.limit end
        return math.min(p.limit,math.max(0,j.at-now))
      elseif not j.at or j.at<=now then
        if first and (j.b~=first.b or j.i~=first.i+#out) then break end
        if j.enc and not p.decode then
          if #out>0 or ack==1 then break end
          return redis.error_reply('ERR compressed message requires a decoder')
        end
        local value=call('HGET',LB,k)
        if not value then return redis.error_reply('ERR missing legacy payload') end
        if j.b and not first then first=j end
        unlink(j,remove)
        j.order=nil
        j.r=p.tokens[j.b and 1 or #out+1]
        j.due=now+p.timeout
        local record=encode(j)
        if states then
          append(states,k,record)
          append(timers,j.due,k)
          if #states>=512 then commit() end
        else
          call('HSET',L,k,record)
          call('ZADD',LT,j.due,k)
        end
        -- Only the wire reply is abbreviated. Keep the stored lease intact
        -- for retries, dead letters, and clients using the original format.
        if p.brief then
          if #out==0 then firstExpiry=j.exp
          elseif j.b then record=(j.enc and '1' or '0')..(j.id or '')
          elseif j.m=='t' and j.exp==firstExpiry then record=(j.enc and '1' or '0')..j.id..j.r end
        end
        out[#out+1]={record,value}
      end
    end
    if waiting then return p.limit end
    if #out>0 then
      commit()
      charge(p.lane,#out)
      if first then
        range={b=first.b,i=first.i,n=#out,l=p.lane,m=p.m,g=first.g,done={},left=#out}
        save('r:'..first.r,range)
      end
    end
    return {ack,out}
  end
end
`;
