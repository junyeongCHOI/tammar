import { createHash } from 'node:crypto';

export const dueKeys = ['groups', 'subscriptions', 'ready', 'timers', 'single', 'fifo', 'dueLanes'];

// A poll that found its first shard empty asks the others here before it claims. The route is
// lane|mode|names, or empty for any ready lane. This never writes. A claim settles anything unclear.
const text = String.raw`
local call=redis.call
local G,C,R,T,F,J,A=unpack(KEYS)
local stamp=call('TIME')
local now=stamp[1]*1000+math.floor(stamp[2]/1000)
local function due(key) return call('ZRANGEBYSCORE',key,'-inf',now,'LIMIT',0,1)[1] end
if call('HGET',G,'#gate')~=ARGV[1] or due(T) or call('EXISTS',J)==1 then return 1 end
if call('EXISTS',F)==1 and now>=(tonumber(call('HGET',F,'end')) or 0) then return 1 end
if ARGV[2]=='' then return due(A) and 1 or 0 end
if call('ZCARD',R)==0 then return 0 end
local lane,mode,names=string.match(ARGV[2],'^!?(.-)|(.)|(.*)$')
for name in string.gmatch(names,'[^\n]+') do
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
`;
export const dueProbe = { text, sha: createHash('sha1').update(text).digest('hex') };
