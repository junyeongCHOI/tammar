package tammar

import (
	"context"
	"iter"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/valkey-io/valkey-go"
)

// A poll that found its first shard empty asks the others here before it claims. The route is
// lane|mode|names, or empty for any ready lane. This never writes. A claim settles anything unclear.
const dueProbe = `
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
`

var dueScript = valkey.NewLuaScript(dueProbe)

// mayClaim reports whether a claim on the route may find work. A failed check leaves
// the answer to the claim.
func (q *Client) mayClaim(ctx context.Context, route string) bool {
	keys := q.keys("groups", "subscriptions", "ready", "timers", "single", "fifo", "dueLanes")
	m, err := q.exec(ctx, dueScript, keys, []string{q.distributed.layout, route}, false)
	if err != nil {
		return true
	}
	n, err := m.AsInt64()
	return err != nil || n != 0
}

// dueShards yields the first shard, then the others that may hold due work. Each round
// checks twice as many together, so an empty poll takes a few round trips instead of one
// per shard.
func (q *DistributedClient) dueShards(ctx context.Context, ids []int, start int, route string) iter.Seq[int] {
	return func(yield func(int) bool) {
		n := len(ids)
		if n == 0 || !yield(ids[start]) {
			return
		}
		for i, width := 1, 1; i < n; i, width = i+width, 2*width {
			due := make([]bool, min(width, n-i))
			if width == 1 {
				due[0] = true
			} else {
				var wait sync.WaitGroup
				for j := range due {
					wait.Add(1)
					go func() {
						defer wait.Done()
						due[j] = q.nodes[ids[(start+i+j)%n]].mayClaim(ctx, route)
					}()
				}
				wait.Wait()
			}
			for j := range due {
				if !due[j] {
					continue
				}
				// The next poll starts where this one already saw work.
				if k := slices.Index(due[j+1:], true); k >= 0 {
					q.cursor.Store(uint32((start + i + j + 1 + k) % n))
				}
				if !yield(ids[(start+i+j)%n]) {
					return
				}
			}
		}
	}
}

// deadlineProbe reports the due work as bits: 1 for deliveries, 2 for groups and 4 for legacy
// messages. With nothing due, it also reports the wait until the next timer.
const deadlineProbe = `local call=redis.call
local expected=ARGV[2]~='' and ARGV[2]

local stamp=call('TIME')
local now=stamp[1]*1000+math.floor(stamp[2]/1000)

local function check()

local s,h,t,g,gt,lt,lr,f=unpack(KEYS)
if expected and call('HGET',g,'#gate')~=expected then return 7 end
local layout=call('HGET',s,'#bin')
local single=call('HGET',f,'p')
local events=(layout and layout~='2') or (single and now>=(tonumber(call('HGET',f,'end')) or 0))
local ok=redis.acl_check_cmd
local function due(key) return call('ZRANGEBYSCORE',key,'-inf',now,'LIMIT',0,1)[1] end
-- Missing indexes must not mask a range-read permission error.
local function allowed(k) return ok('ZRANGEBYSCORE',k,0,1) end
local function idle(...)
    return ok('EXISTS',...) and call('EXISTS',...)==0 and allowed(gt) and allowed(lt) and allowed(lr)
end
-- With event state, check its timers directly (often nonempty with future deadlines).
if not layout and idle(t,h,gt,lt,lr) and allowed(t) and allowed(h) then return events and 1 or 0 end
events=events or due(t) or due(h)
if layout and idle(gt,lt,lr) then return events and 1 or 0 end
return (events and 1 or 0)+(due(gt) and 2 or 0)+((due(lt) or due(lr)) and 4 or 0)

end
local due=check()
if due>0 then return {due} end
local soon=call('HGET',KEYS[8],'p') and tonumber(call('HGET',KEYS[8],'end'))
for _,i in ipairs({3,5,6}) do
    local at=tonumber(call('ZRANGEBYSCORE',KEYS[i],'('..now,'+inf','WITHSCORES','LIMIT',0,1)[2])
    if at and (not soon or at<soon) then soon=at end
end
return {0,soon and soon-now}`

var deadlineScript = valkey.NewLuaScript(deadlineProbe)

const noDeadline = time.Duration(math.MaxInt64)

// deadline returns the due work, or 0 and the wait until the next known timer. A failed
// check selects every sweep, and each reports its own error.
func (q *Client) deadline(ctx context.Context) (int64, time.Duration) {
	keys := q.keys("state", "history", "timers", "groups", "groupTimers", "legacyTimers", "legacyHistory", "single")
	m, err := q.exec(ctx, deadlineScript, keys, []string{"m:due", q.distributed.layout}, false)
	if err != nil {
		return 7, 0
	}
	row, err := m.ToArray()
	if err != nil || len(row) == 0 {
		return 7, 0
	}
	due, err := row[0].AsInt64()
	if err != nil {
		return 7, 0
	}
	if len(row) > 1 {
		if next, err := row[1].AsInt64(); err == nil {
			return due, time.Duration(next) * time.Millisecond
		}
	}
	return due, noDeadline
}

func (q *Client) keys(names ...string) []string {
	for i, name := range names {
		names[i] = q.prefix + name
	}
	return names
}

const maxRest = 8 * time.Second

// backoff spaces out background checks that keep finding nothing to do.
type backoff struct {
	mu    sync.Mutex
	wait  time.Duration
	until time.Time
}

func (b *backoff) resting() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return time.Now().Before(b.until)
}

// rest doubles the wait, but is back for the next known deadline.
func (b *backoff) rest(interval, deadline time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.wait = max(interval, min(2*b.wait, 16*interval, maxRest))
	b.until = time.Now().Add(min(b.wait, deadline))
}

func (b *backoff) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.wait, b.until = 0, time.Time{}
}
