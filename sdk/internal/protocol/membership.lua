
local live,plan=KEYS[1],KEYS[2]
local id,lease,count=ARGV[1],tonumber(ARGV[2]),tonumber(ARGV[3])
local clock=redis.call('TIME')
local now=clock[1]*1000+math.floor(clock[2]/1000)
local changed=redis.call('ZREMRANGEBYSCORE',live,'-inf',now)
if lease==0 then
    changed=changed+redis.call('ZREM',live,id)
else
    changed=changed+redis.call('ZADD',live,now+lease,id)
end
local last=redis.call('ZRANGE',live,-1,-1,'WITHSCORES')[2]
if not last then redis.call('DEL',plan); return '' end
if changed>0 or redis.call('EXISTS',plan)==0 then
    local members=redis.call('ZRANGE',live,0,-1)
    table.sort(members)
    local targets,owners,free={},{},{}
    local previous=redis.call('HMGET',plan,unpack(members,1,math.min(#members,count)))
    for i=1,math.min(#members,count) do
        local key=members[i]
        local keep=math.floor(count/#members)+(i<=count%#members and 1 or 0)
        targets[key]=keep
        local own={}
        for shard in string.gmatch(previous[i] or '', '%d+') do
            if #own>=keep then break end
            own[#own+1]=shard
            owners[tonumber(shard)]=key
        end
        targets[i]=own
    end
    for shard=0,count-1 do
        if not owners[shard] then free[#free+1]=shard end
    end
    local cursor=1
    local changes={}
    for i,own in ipairs(targets) do
        local key=members[i]
        while #own<targets[key] do
            own[#own+1]=free[cursor]
            cursor=cursor+1
        end
        changes[2*i-1]=key
        changes[2*i]=table.concat(own,',')
    end
    redis.call('DEL',plan)
    redis.call('HSET',plan,unpack(changes))
end
redis.call('PEXPIREAT',live,last)
redis.call('PEXPIREAT',plan,last)
return redis.call('HGET',plan,id) or ''
