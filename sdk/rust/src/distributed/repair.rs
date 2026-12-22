use super::router::{command, eval, Control, Topology};
use super::*;

// Every script refuses a shard without a gate, so a copy stays invisible until its last call opens the gate.
// A lapsed copy starts again from an empty configuration.
const SCRIPT: &str = r"
local call=redis.call
local G=KEYS[1]
local op,token=ARGV[1],ARGV[2]
local clock=call('TIME')
local now=clock[1]*1000+math.floor(clock[2]/1000)
if op=='read' then
    return {now,call('HGETALL',G),call('HGETALL',KEYS[2]),call('ZRANGE',KEYS[3],0,-1,'WITHSCORES'),
        call('ZRANGE',KEYS[4],0,-1,'WITHSCORES')}
end
if call('HEXISTS',G,'#gate')==1 then return 1 end
local holder,expiry=string.match(call('HGET',G,'#repair') or '','^(.*)|(%d+)$')
if holder~=token then
    if (holder and tonumber(expiry)>now) or op=='put' or op=='open' then return 0 end
    if holder or op=='lock' then call('DEL',unpack(KEYS)) end
end
-- A no-op delete lets a full server take the copy back, as every edit does.
call('HDEL',G,'')
if op=='open' or op=='create' then
    call('HSET',G,unpack(ARGV,3))
    call('HDEL',G,'#repair')
    return 1
end
call('HSET',G,'#repair',token..'|'..now+5000)
if op=='put' then call(ARGV[4],KEYS[tonumber(ARGV[3])],unpack(ARGV,5)) end
return 2
";
// These fields let the copy continue the donor's unfinished revision.
const REVISION: [&[u8]; 5] = [b"#gate", b"#done", b"#applied", b"#reply", b"#snapshot"];
fn shared(field: &[u8]) -> bool {
    field.strip_prefix(b"#").is_none_or(|name| {
        name.starts_with(b"publishEpoch")
            || name.starts_with(b"policy")
            || name.starts_with(b"fair")
            || name.starts_with(b"retention:")
    })
}

/// Whether Valkey refused a call because its shard has no configuration. Nothing was written.
pub(crate) fn lost(error: &(dyn std::error::Error + Send + Sync + 'static)) -> bool {
    error
        .downcast_ref::<redis::RedisError>()
        .and_then(|error| error.detail())
        .is_some_and(|text| {
            // The second one comes from the planner, which found no gate on the primary shard.
            text == "missing shard configuration" || text.contains("Shard topology mismatch")
        })
}

/// The configuration state of one shard.
struct Revision {
    active: bool,
    pending: bool,
    done: Vec<u8>,
    seq: Vec<u8>,
    latest: u64,
    applied: u64,
    ticket: u64,
}

/// Connections for one pass. Opening lends the data connections. A repair runs while its caller
/// holds one of those, so it uses the control connections.
struct Links<'a> {
    t: &'a Topology,
    control: &'a mut Control,
    opening: bool,
}
impl Links<'_> {
    fn with<T>(&mut self, i: usize, f: impl FnOnce(&mut Queue) -> Result<T>) -> Result<T> {
        if self.opening {
            f(&mut self.t.nodes[i].lock().unwrap())
        } else {
            f(self.t.controller(self.control, i)?)
        }
    }
    /// Read the namespace's layout on every server, storing the given value where there is none.
    fn manifests(&mut self, value: Option<&str>) -> Result<Vec<Option<Vec<u8>>>> {
        let t = self.t;
        let key = format!("{{tammar:{}}}:layout", t.name);
        let mut found = Vec::new();
        for i in t.endpoints() {
            found.push(self.with(i, |q| {
                if let Some(value) = value {
                    command(q, redis::cmd("SET").arg(&key).arg(value).arg("NX"))?;
                }
                let layout = match command(q, redis::cmd("GET").arg(&key))? {
                    Reply::Nil => return Ok(None),
                    reply => bytes(reply)?,
                };
                let ready = layout == t.layout.as_bytes();
                if !ready && layout.strip_prefix(b"+") != Some(t.layout.as_bytes()) {
                    return Err("Shard topology mismatch".into());
                }
                if !ready && value == Some(&t.layout) {
                    command(q, redis::cmd("SET").arg(&key).arg(&t.layout))?;
                }
                Ok(Some(layout))
            })?);
        }
        Ok(found)
    }
    fn revision(&mut self, i: usize) -> Result<Option<Revision>> {
        let t = self.t;
        let mut row = rows(self.with(i, |q| {
            command(
                q,
                redis::cmd("HMGET")
                    .arg(t.key(i, "groups"))
                    .arg(&["#gate", "#done", "#seq", "#request", "#ticket", "#applied"]),
            )
        })?)?;
        let Ok(gate) = bytes(take(&mut row, 0)) else {
            return Ok(None);
        };
        let active = gate == t.layout.as_bytes();
        if !active && !gate.iter().all(u8::is_ascii_digit) {
            return Err("Shard topology mismatch".into());
        }
        let mut count = |i| bytes(take(&mut row, i)).unwrap_or_else(|_| b"0".to_vec());
        let (done, seq, ticket, applied) = (count(1), count(2), count(4), count(5));
        let latest = if active { 0 } else { integer(&gate)? };
        Ok(Some(Revision {
            active,
            pending: row[3] != Reply::Nil,
            latest: latest.max(integer(&done)?),
            applied: integer(&applied)?,
            ticket: integer(&ticket)?,
            done,
            seq,
        }))
    }
    fn revisions(&mut self) -> Result<Vec<Option<Revision>>> {
        (0..self.t.nodes.len()).map(|i| self.revision(i)).collect()
    }
    fn configuration(&mut self, i: usize, args: &[Vec<u8>]) -> Result<Reply> {
        static HASH: OnceLock<String> = OnceLock::new();
        let keys = ["groups", "subscriptions", "members", "groupTimers"].map(|s| self.t.key(i, s));
        let keys = keys.each_ref().map(String::as_str);
        self.with(i, |q| eval(q, SCRIPT, &HASH, &keys, args, false))
    }

    /// Give every lost shard the configuration of a surviving shard. A namespace without any starts empty.
    fn repair(&mut self, revisions: &[Option<Revision>]) -> Result<()> {
        let t = self.t;
        let donor = revisions.iter().position(Option::is_some);
        let mut primary = Vec::new();
        if revisions[0].is_none() && donor.is_some() {
            // The primary's request went with it. Its peers can close the edit if all or none of them applied it.
            let alive = || revisions.iter().flatten();
            let rev = alive().map(|row| row.latest).max().unwrap_or(0);
            let applied = alive().filter(|row| row.applied == rev).count();
            if applied != 0 && applied != alive().count() {
                return Err("Shard revisions diverged. Restore a consistent snapshot.".into());
            }
            let text = rev.to_string();
            for (i, row) in revisions.iter().enumerate() {
                let Some(row) = row else { continue };
                if row.active && row.done == text.as_bytes() {
                    continue;
                }
                let args = json!({"rev":text,"layout":t.layout,"shardIndex":i}).to_string();
                for op in ["m:hold", "m:release"] {
                    self.with(i, |q| t.step(q, i, op.into(), args.clone().into_bytes()))?;
                }
            }
            // Skip tickets that a transfer interrupted by the loss may still use.
            let ticket = alive().map(|row| row.ticket).max().unwrap_or(0) + 1000;
            primary = ["#seq", &text, "#transferSeq", &ticket.to_string()]
                .map(|s| s.as_bytes().to_vec())
                .to_vec();
        }
        for (i, row) in revisions.iter().enumerate() {
            if row.is_some() {
                continue;
            }
            let token = Uuid::new_v4().to_string();
            while !match donor {
                Some(from) => self.copy(from, i, &token, if i == 0 { &primary } else { &[] })?,
                None => {
                    let args = ["create", &token, "#gate", &t.layout].map(Vec::from);
                    self.configuration(i, &args)? == Reply::Int(1)
                }
            } {
                thread::sleep(Duration::from_millis(50));
            }
        }
        Ok(())
    }

    /// Returns whether the target has a configuration, from this copy or from another client.
    fn copy(&mut self, from: usize, to: usize, token: &str, extra: &[Vec<u8>]) -> Result<bool> {
        let t = self.t;
        let size = t.nodes.len();
        let args = |op: &str| vec![op.into(), token.into()];
        let reply = self.configuration(to, &args("lock"))?;
        if reply != Reply::Int(2) {
            return Ok(reply == Reply::Int(1));
        }
        let mut source = rows(self.configuration(from, &args("read"))?)?;
        let Reply::Int(now) = source[0] else {
            return Err(INVALID.into());
        };
        let mut table = |i| -> Result<Vec<[Vec<u8>; 2]>> {
            let mut values = rows(take(&mut source, i))?;
            let pairs = values.as_chunks_mut::<2>().0.iter_mut();
            pairs
                .map(|pair| Ok([bytes(take(pair, 0))?, bytes(take(pair, 1))?]))
                .collect()
        };
        let (groups, mut subscriptions) = (table(1)?, table(2)?);
        let (members, timers) = (table(3)?, table(4)?);
        let policy = |raw: &[u8], name: Option<&[u8]>| -> Result<Vec<u8>> {
            let mut value: Value = serde_json::from_slice(raw)?;
            let q = value.as_object_mut().ok_or(INVALID)?;
            // The lost shard may have spent its share of this window. Leave it nothing until it borrows or a new window starts.
            for key in ["exhausted", "growth", "jointMax"] {
                q.remove(key);
            }
            if q.contains_key("used") {
                q.insert("used".into(), json!("0"));
            }
            let capacity = q.get("capacity").and_then(Value::as_str).map(str::to_owned);
            if capacity.is_some() {
                let width = q["seconds"].as_i64().ok_or(INVALID)? * 1000;
                q.insert("start".into(), json!(now - now % width));
                q.insert("credit".into(), json!("0"));
            }
            if q.contains_key("fairBase") {
                let shard = q["fairShard"].as_u64().ok_or(INVALID)? as usize;
                q.insert("fairShard".into(), json!((shard + to + size - from) % size));
            } else if let Some(capacity) = capacity {
                let offset = match name {
                    Some(name) if t.rotated() => {
                        let hash = Sha1::digest(name);
                        u32::from_be_bytes(hash[..4].try_into()?) as usize % size
                    }
                    _ => 0,
                };
                let (total, n) = (capacity.parse::<u128>()?, size as u128);
                let extra = ((to + size - offset) % size) as u128;
                let slice = total / n + u128::from(extra < total % n);
                q.insert("slice".into(), json!(slice.to_string()));
            }
            Ok(serde_json::to_vec(&value)?)
        };
        let mut names = HashMap::new();
        for [name, id] in &subscriptions {
            if name.starts_with(b"n:") {
                names.insert(id.clone(), name.clone());
            }
        }
        let mut state = HashMap::new();
        let mut settings = Vec::new();
        for [field, value] in groups {
            if REVISION.contains(&&field[..]) {
                state.insert(field, value);
            } else if shared(&field) {
                let value = if field.starts_with(b"q") {
                    policy(&value, Some(&field))?
                } else {
                    value
                };
                settings.push([field, value]);
            }
        }
        for [field, value] in &mut subscriptions {
            if let Some(id) = field.strip_prefix(b"g:") {
                *value = policy(value, names.get(id).map(Vec::as_slice))?;
            }
        }
        // The server returns a member before its score. ZADD takes the score first.
        let scored = |rows: Vec<[Vec<u8>; 2]>| rows.into_iter().map(|[a, b]| [b, a]).collect();
        for (key, command, values) in [
            ("1", "HSET", settings),
            ("2", "HSET", subscriptions),
            ("3", "ZADD", scored(members)),
            ("4", "ZADD", scored(timers)),
        ] {
            for page in values.chunks(500) {
                let mut args = args("put");
                args.extend([key.into(), command.into()]);
                args.extend(page.iter().flatten().cloned());
                let reply = self.configuration(to, &args)?;
                if reply != Reply::Int(2) {
                    return Ok(reply == Reply::Int(1));
                }
            }
        }
        // Peers can finish a revision that they all applied without another release here, so open the copy at once.
        // Gate zero only fences a payment, and the copy starts without credit.
        let field = |state: &HashMap<_, _>, name: &[u8]| state.get(name).cloned();
        let gate = field(&state, b"#gate").ok_or(INVALID)?;
        let done = field(&state, b"#done").unwrap_or_else(|| b"0".to_vec());
        let layout = t.layout.as_bytes();
        if gate == b"0" {
            state.insert(b"#gate".to_vec(), layout.to_vec());
        } else if gate != layout && field(&state, b"#applied").as_ref() == Some(&gate) {
            state.insert(b"#gate".to_vec(), layout.to_vec());
            state.insert(b"#done".to_vec(), gate.clone());
        }
        // Start again if the donor moved on during the copy.
        if !self
            .revision(from)?
            .is_some_and(|row| row.done == done && row.active == (gate == layout))
        {
            return Ok(false);
        }
        let mut args = args("open");
        args.extend_from_slice(extra);
        args.extend(state.into_iter().flat_map(|(field, value)| [field, value]));
        Ok(self.configuration(to, &args)? == Reply::Int(1))
    }
}
fn integer(text: &[u8]) -> Result<u64> {
    Ok(std::str::from_utf8(text)?.parse()?)
}

impl Topology {
    /// Data loss can take some shards and leave others. Only a namespace without any configuration starts empty.
    pub(super) fn configure(&self, control: &mut Control, opening: bool) -> Result<()> {
        let mut links = Links {
            t: self,
            control,
            opening,
        };
        let layouts = links.manifests(None)?;
        let mut revisions = links.revisions()?;
        if revisions.iter().any(Option::is_none) {
            // Older clients create missing shards while the layout is marked as unfinished.
            if revisions.iter().all(Option::is_none) {
                links.manifests(Some(&format!("+{}", self.layout)))?;
            }
            links.repair(&revisions)?;
            revisions = links.revisions()?;
        }
        if layouts
            .iter()
            .any(|value| value.as_deref() != Some(self.layout.as_bytes()))
        {
            links.manifests(Some(&self.layout))?;
        }
        for _ in 0..10 {
            let first = revisions[0].as_ref();
            if revisions.iter().all(|row| {
                row.as_ref().is_some_and(|row| {
                    row.active && !row.pending && Some(&row.done) == first.map(|first| &first.seq)
                })
            }) {
                return Ok(());
            }
            self.advance(links.control, None)?;
            revisions = links.revisions()?;
        }
        Err("Shard revisions diverged".into())
    }
    /// Restore the lost shards. The caller sends its refused call again.
    pub(super) fn repair(&self, control: &mut Control) -> Result<()> {
        self.configure(control, false)
            .map_err(|cause| format!("Missing shard configuration: {cause}").into())
    }
}
