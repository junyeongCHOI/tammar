// Empty polls can skip budget setup only when no timers or shard edits need service.
export const idleDispatch = String.raw`
local hints,hintWindow
if op=='e:dispatch' then
    hintWindow=math.max(8,p.maxPages)
    if not p.pages and A and not p.blocked and not p.rev and not p.ticket then
        singleRoute=call('HGET',F,'p')
        if not singleRoute then
            local clock=now+(tonumber(stamp[2])%1000)/1000
            hints=call('ZRANGEBYSCORE',A,'-inf',clock,'LIMIT',0,hintWindow)
            if #hints==0 and (not p.layout or call('HGET',G,'#gate')==p.layout)
                and not call('ZRANGEBYSCORE',T,'-inf',now,'LIMIT',0,1)[1]
                and not call('ZRANGEBYSCORE',H,'-inf',now,'LIMIT',0,1)[1] then
                return p.probe and -11 or {}
            end
        end
    end
end
`;

// At most one hint per lane and delivery mode. Claims always check the authoritative indexes.
export const dispatchLua = String.raw`
local function nextHead(lane,scheduled,ids)
    local earliest
    for _,gid in ipairs(ids or config('a:'..lane) or {}) do
        local pre=prefix(gid,scheduled)
        local head=call('ZRANGEBYLEX',R,'['..pre,'['..pre..'~','LIMIT',0,1)[1]
        if head then
            local due=tonumber(string.sub(head,#pre+1,#pre+16))
            if due<=now then return now end
            earliest=math.min(earliest or due,due)
        end
    end
    return earliest
end
local function dispatch(hints)
    local pages,add,remove={},{},{}
    local clock=now+(tonumber(stamp[2])%1000)/1000
    local function update(hint,due,retry)
        if due then
            add[#add+1]=math.max(retry and clock+5 or clock,due)
            add[#add+1]=hint
        else remove[#remove+1]=hint end
    end
    -- Skip fully paused windows before resolving subscriptions. Defer index edits
    -- until the scan ends so offsets stay valid. No credits have been charged yet.
    local blocked,checked=nil,0
    for offset=0,63,hintWindow do
        local count=math.min(hintWindow,64-offset)
        hints=hints or call('ZRANGEBYSCORE',A,'-inf',clock,'LIMIT',offset,count)
        if #hints<2 or (p.maxPages==1 and not redis.acl_check_cmd('HMGET',G,'x')) then break end
        local paused=loadBudgets(hints)
        if not paused then break end
        local live={}
        for i,hint in ipairs(hints) do
            local lane=string.sub(hint,2)
            if not paused[lane] then
                live[#live+1]=hint
            elseif blocked and checked>=8 then
                -- Rotate unverified hints ahead of the 5 ms retry in scan order.
                update(hint,clock+4+(offset+i)/128)
            else
                checked=checked+1
                local scheduled=string.byte(hint)==49
                local due=nextHead(lane,scheduled)
                update(hint,due,due and due<=now)
                if due and due<=now and not blocked then blocked={lane,scheduled and 1 or 0,-4} end
            end
        end
        if #live>0 or #hints<count or offset+count==64 then hints=live; break end
        budgetRows,budgetLanes,budgetWrites=nil,nil,nil
        hints=nil
    end
    local batch=members and #hints>1 and p.maxPages>1 and leases()
    if batch then preload(hints,false) end
    for _,hint in ipairs(hints) do
        p.lane=string.sub(hint,2)
        p.scheduled=string.byte(hint)==49
        local rows,complete,nextDue=joint(batch)
        if rows==false or (rows==-7 and #pages>0) then break end
        if not nextDue or nextDue>now then
            local ids=members and members[p.lane]
            if type(ids)=='string' then
                ids=decode(ids)
                members[p.lane]=ids
            elseif not ids then ids=config('a:'..p.lane) or {} end
            if not complete or #ids~=#p.groups then
                if batch and #batch.ready>0 then
                    saveLeases(batch)
                    batch=leases()
                end
                nextDue=nextHead(p.lane,p.scheduled,ids)
            end
        end
        -- A filtered subscription outside the joint set can still have work.
        if nextDue and nextDue<=now and type(rows)=='table' and #rows==0 then rows=-4 end
        update(hint,nextDue,type(rows)=='number')
        if (type(rows)=='table' and #rows>0) or (type(rows)=='number' and nextDue) then
            pages[#pages+1]={p.lane,p.scheduled and 1 or 0,rows}
            if rows==-7 or #pages==p.maxPages or leased>=p.limit or pageBytes<=0 then break end
        end
    end
    if budgetWrites then saveBudgets() end
    if batch then saveLeases(batch) end
    if #remove>0 then call('ZREM',A,unpack(remove)) end
    if #add>0 then call('ZADD',A,unpack(add)) end
    if #pages==0 and blocked then pages[1]=blocked end
    return pages
end
`;
