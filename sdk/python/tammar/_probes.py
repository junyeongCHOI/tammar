"""Read-only checks that keep idle polls and maintenance cheap."""
from math import inf
from time import monotonic

from ._protocol import source

# A poll that found its first shard empty asks the others here before it claims. The route is
# lane|mode|names, or empty for any ready lane. A claim settles anything unclear.
DUE_KEYS = "groups subscriptions ready timers single fifo dueLanes".split()
DUE = source("""
local call=redis.call
local G,C,R,T,F,J,A=unpack(KEYS)
if call('HGET',G,'#gate')~=ARGV[1] then return 1 end
if ARGV[3] then
    if not call('HGET',C,ARGV[3]) then return 1 end
    if call('EXISTS',R,T,F,J)==0 then return 0 end
end
local stamp=call('TIME')
local now=stamp[1]*1000+math.floor(stamp[2]/1000)
local function due(key) return call('ZRANGEBYSCORE',key,'-inf',now,'LIMIT',0,1)[1] end
if due(T) or call('EXISTS',J)==1 then return 1 end
if call('EXISTS',F)==1 and now>=(tonumber(call('HGET',F,'end')) or 0) then return 1 end
if ARGV[2]=='' then return due(A) and 1 or 0 end
if call('ZCARD',R)==0 then return 0 end
local lane,mode,names=string.match(ARGV[2],'^!?(.-)|(.)|(.*)$')
for name in string.gmatch(names,'[^\\n]+') do
    local gid=call('HGET',C,'n:'..lane..':'..name)
    if not gid then return 1 end
    -- A fair poll reads the customer queues and the events due to enter them.
    if mode=='2' then
        if call('ZRANGEBYLEX',R,'['..gid..'|2|','('..gid..'|3|','LIMIT',0,1)[1] then return 1 end
        mode='3'
    end
    local base='['..gid..'|'..mode..'|'
    if call('ZRANGEBYLEX',R,base,base..string.format('%016.0f',now)..'~','LIMIT',0,1)[1] then return 1 end
end
return 0
""")

# Bits 1, 2 and 4 of the first value select event, group and legacy work. With nothing due,
# the second value is the wait until the next timer. Finished IDs can expire late.
DEADLINE_KEYS = "state history timers groups groupTimers legacyTimers legacyHistory single".split()
DEADLINE = source("""
local call=redis.call
local stamp=call('TIME')
local now=stamp[1]*1000+math.floor(stamp[2]/1000)
local s,h,t,g,gt,lt,lr,f=unpack(KEYS)
if call('HGET',g,'#gate')~=ARGV[1] then return {7} end
local function due(key) return call('ZRANGEBYSCORE',key,'-inf',now,'LIMIT',0,1)[1] end
local layout=call('HGET',s,'#bin')
local single=call('HGET',f,'p') and (tonumber(call('HGET',f,'end')) or 0)
local mask=0
if (layout and layout~='2') or (single and now>=single) or due(t) or due(h) then mask=1 end
if due(gt) then mask=mask+2 end
if due(lt) or due(lr) then mask=mask+4 end
if mask>0 then return {mask} end
local soon=single
for _,key in ipairs({t,gt,lt}) do
    local at=tonumber(call('ZRANGEBYSCORE',key,'('..now,'+inf','WITHSCORES','LIMIT',0,1)[2])
    if at and (not soon or at<soon) then soon=at end
end
return {0,soon and soon-now}
""")


class Backoff:
    """Space out background checks that keep finding nothing to do."""

    __slots__ = "interval", "wait", "until"

    def __init__(self, interval):
        self.interval = interval
        self.reset()

    @property
    def resting(self):
        return monotonic() < self.until

    def rest(self, deadline=inf):
        """Double the wait, but be back for the next known deadline."""
        self.wait = max(self.interval, min(self.wait * 2, 16 * self.interval, 8))
        self.until = monotonic() + min(self.wait, deadline)

    def reset(self):
        self.wait = self.until = 0


def rounds(shards):
    """Split one poll. The first shard goes alone, then each round asks twice as many together."""
    start, width = 0, 1
    while start < len(shards):
        yield shards[start:start + width]
        start += width
        width = start
