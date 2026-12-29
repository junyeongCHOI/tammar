use super::router::eval;
use super::*;

// A poll that found its first shard empty asks the others here before it claims. The route is
// lane|mode|names, or empty for any ready lane. This never writes. A claim settles anything unclear.
const DUE: &str = r"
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
";
// The maintenance that a shard needs: bits 1, 2 and 4 for consumer, group and legacy work. With
// nothing due, also the wait until its next timer. This never writes.
const DEADLINES: &str = r"
local call=redis.call
local stamp=call('TIME')
local now=stamp[1]*1000+math.floor(stamp[2]/1000)
local function check()
    local s,h,t,g,gt,lt,lr,f=unpack(KEYS)
    if call('HGET',g,'#gate')~=ARGV[1] then return 7 end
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
    if not layout and idle(t,h,gt,lt,lr) and allowed(t) and allowed(h) then return events and 1 or 0 end
    events=events or due(t) or due(h)
    if layout and idle(gt,lt,lr) then return events and 1 or 0 end
    return (events and 1 or 0)+(due(gt) and 2 or 0)+((due(lt) or due(lr)) and 4 or 0)
end
local due=check()
if due>0 then return {due} end
-- Finished IDs can expire late.
local soon=call('HGET',KEYS[8],'p') and tonumber(call('HGET',KEYS[8],'end'))
for _,i in ipairs({3,5,6}) do
    local at=tonumber(call('ZRANGEBYSCORE',KEYS[i],'('..now,'+inf','WITHSCORES','LIMIT',0,1)[2])
    if at and (not soon or at<soon) then soon=at end
end
return {0,soon and soon-now}
";

/// Spaces out background checks that keep finding nothing to do.
#[derive(Clone)]
pub(super) struct Backoff {
    interval: Duration,
    wait: Duration,
    until: Instant,
}
impl Backoff {
    pub fn new(interval_ms: u64) -> Self {
        Self {
            interval: Duration::from_millis(interval_ms),
            wait: Duration::ZERO,
            until: Instant::now(),
        }
    }
    pub fn resting(&self) -> bool {
        Instant::now() < self.until
    }
    /// Double the wait, but be back for the next known deadline.
    pub fn rest(&mut self, deadline: Option<Duration>) {
        let longest = Duration::from_secs(8).min(16 * self.interval);
        self.wait = (2 * self.wait).min(longest).max(self.interval);
        self.until = Instant::now() + deadline.map_or(self.wait, |at| at.min(self.wait));
    }
    pub fn reset(&mut self) {
        self.wait = Duration::ZERO;
        self.until = Instant::now();
    }
}

impl DistributedQueue {
    /// Run the due maintenance of each assigned shard. A shard with nothing due rests.
    pub(super) fn maintain(&self, idle: &mut [Backoff]) -> Result<()> {
        let all = self.0.t.opts.get("workerGroup").is_none();
        let active = if all {
            (0..self.n()).map(|i| i as u8).collect()
        } else {
            self.assigned_shards()?
        };
        for i in active {
            let i = i as usize;
            if idle[i].resting() {
                continue;
            }
            let mut q = self.node(i)?;
            // A failed check runs everything, and each sweep reports its own error.
            let (due, next) = self.deadline(&mut q, i).unwrap_or((7, None));
            if due == 0 {
                idle[i].rest(next);
                continue;
            }
            idle[i].reset();
            if due & 1 != 0 {
                for _ in 0..8 {
                    if q.sweep(256)? < 256 {
                        break;
                    }
                }
            }
            if due & 2 != 0 {
                q.call("g:maintain", json!({"limit":256,"background":true}), &[])?;
            }
            if due & 4 != 0 {
                q.execute(
                    "l:tick",
                    json!({"limit":1000}),
                    &[],
                    &["legacy:ready", "legacy:dead"],
                )?;
            }
        }
        Ok(())
    }
    fn deadline(&self, q: &mut Queue, shard: usize) -> Result<(usize, Option<Duration>)> {
        static HASH: OnceLock<String> = OnceLock::new();
        let keys = [
            "state",
            "history",
            "timers",
            "groups",
            "groupTimers",
            "legacyTimers",
            "legacyHistory",
            "single",
        ]
        .map(|name| self.0.t.key(shard, name));
        let keys = keys.each_ref().map(String::as_str);
        let layout = [self.0.t.layout.clone().into_bytes()];
        let mut reply = rows(eval(q, DEADLINES, &HASH, &keys, &layout, false)?)?.into_iter();
        let due = number(reply.next().ok_or(INVALID)?)?;
        let next = reply.next().filter(|ms| *ms != Reply::Nil);
        let next = next.map(number).transpose()?;
        Ok((due, next.map(|ms| Duration::from_millis(ms as u64))))
    }
    /// Claim from the shards in order until one has work, after the first `empty` had none. Later
    /// shards are asked together in growing rounds, so an empty poll takes a few round trips
    /// instead of one per shard.
    pub(super) fn poll<T>(
        &self,
        order: &[u8],
        empty: usize,
        route: &str,
        mut claim: impl FnMut(usize) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        let mut start = empty;
        while start < order.len() {
            let end = (2 * start).clamp(1, order.len());
            let round = &order[start..end];
            let due = if round.len() > 1 {
                self.due(round, route)
            } else {
                round.to_vec()
            };
            for (i, &shard) in due.iter().enumerate() {
                if let Some(&next) = due.get(i + 1) {
                    self.start_at(next)?;
                }
                let found = claim(shard as usize)?;
                if found.is_some() {
                    return Ok(found);
                }
            }
            start = end;
        }
        Ok(None)
    }
    /// The next poll starts where this one already saw work.
    fn start_at(&self, shard: u8) -> Result<()> {
        let active = self.assigned_shards()?;
        if let Some(i) = active.iter().position(|&s| s == shard) {
            let (width, cursor) = (active.len(), &self.0.cursor);
            let turn = cursor.load(Ordering::Relaxed);
            cursor.fetch_add((i + width - turn % width) % width, Ordering::Relaxed);
        }
        Ok(())
    }
    /// The given shards that may have work. A failed check leaves the answer to the claim.
    fn due(&self, shards: &[u8], route: &str) -> Vec<u8> {
        static HASH: OnceLock<String> = OnceLock::new();
        let hash = HASH.get_or_init(|| format!("{:x}", Sha1::digest(DUE)));
        let t = &self.0.t;
        let keys = |shard: u8| {
            [
                "groups",
                "subscriptions",
                "ready",
                "timers",
                "single",
                "fifo",
                "dueLanes",
            ]
            .map(|name| t.key(shard as usize, name))
        };
        let mut waiting = Vec::new();
        // Take the connections in one order, so that concurrent polls cannot block each other.
        for i in t.endpoints() {
            let asked: Vec<u8> = shards
                .iter()
                .copied()
                .filter(|&s| t.endpoint(s as usize) == i)
                .collect();
            if asked.is_empty() {
                continue;
            }
            let cmds: Vec<_> = asked
                .iter()
                .map(|&s| {
                    let mut cmd = redis::cmd("EVALSHA");
                    cmd.arg(hash).arg(7).arg(&keys(s)).arg(&t.layout).arg(route);
                    cmd
                })
                .collect();
            if let Ok(mut q) = self.node(i) {
                if q.exchange(|conn| conn.send(&cmds)).is_ok() {
                    waiting.push((q, asked, cmds));
                }
            }
        }
        let mut quiet = Vec::new();
        for (mut q, asked, cmds) in waiting {
            let replies = q.exchange(|conn| conn.receive(&cmds));
            let missing = match &replies {
                Ok(replies) => replies.iter().any(|reply| {
                    matches!(reply, Reply::ServerError(error) if error.code() == "NOSCRIPT")
                }),
                Err(error) => error.kind() == redis::ErrorKind::NoScriptError,
            };
            let replies = if missing {
                let ask = |&s: &u8| {
                    let keys = keys(s);
                    let keys = keys.each_ref().map(String::as_str);
                    let args = [t.layout.clone().into_bytes(), route.into()];
                    eval(&mut q, DUE, &HASH, &keys, &args, false).unwrap_or(Reply::Nil)
                };
                asked.iter().map(ask).collect()
            } else {
                replies.unwrap_or_default()
            };
            let idle = asked.into_iter().zip(replies);
            quiet.extend(idle.filter(|row| row.1 == Reply::Int(0)).map(|row| row.0));
        }
        let mut due = shards.to_vec();
        due.retain(|shard| !quiet.contains(shard));
        due
    }
}
