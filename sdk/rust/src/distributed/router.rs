use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use sha2::Sha256;
use std::sync::{Mutex, Weak};

const PLANNER: &str = include_str!("../../../internal/protocol/planner.lua");
const MEMBERS: &str = include_str!("../../../internal/protocol/membership.lua");
const PARTITIONED: &str = include_str!("../../../internal/protocol/sharded.lua");

pub(super) fn namespace(name: &str) -> Result<()> {
    if !(1..=96).contains(&name.len())
        || !name
            .bytes()
            .all(|x| x.is_ascii_alphanumeric() || b"._-".contains(&x))
    {
        return Err("Invalid namespace".into());
    }
    Ok(())
}

pub(super) fn slots(width: usize, name: Option<&str>) -> Result<Vec<u16>> {
    if !(1..=256).contains(&width) {
        return Err("Expected 1..256 shards".into());
    }
    let offset = if let Some(name) = name {
        namespace(name)?;
        let h = Sha256::digest(name);
        u16::from_be_bytes([h[0], h[1]]) as usize
    } else {
        0
    };
    Ok((0..width)
        .map(|i| ((8192 * (i * 2 + 1) / width + offset) % 16384) as u16)
        .collect())
}
fn crc(mut v: u16, data: &[u8]) -> u16 {
    for b in data {
        v ^= (*b as u16) << 8;
        for _ in 0..8 {
            v = (v << 1) ^ if v & 0x8000 != 0 { 0x1021 } else { 0 };
        }
    }
    v
}
fn tags(name: &str, slots: &[u16]) -> Vec<String> {
    let mut labels = vec![String::new(); slots.len()];
    let mut targets = [0u16; 16384];
    for (i, s) in slots.iter().enumerate() {
        targets[*s as usize] = (i + 1) as u16;
    }
    let mut remaining = slots.len();
    let prefix = crc(0, format!("tammar:{name}~").as_bytes());
    let mut buf = [0u8; 16];
    for i in 0..u64::MAX {
        let mut v = i;
        let mut n = buf.len();
        loop {
            n -= 1;
            buf[n] = b'0' + (v % 10) as u8;
            v /= 10;
            if v == 0 {
                break;
            }
        }
        let idx = &mut targets[(crc(prefix, &buf[n..]) & 16383) as usize];
        if *idx != 0 {
            labels[*idx as usize - 1] = format!("{name}~{i}");
            *idx = 0;
            remaining -= 1;
            if remaining == 0 {
                break;
            }
        }
    }
    labels
}
pub(super) fn owner(id: Uuid, n: usize) -> usize {
    (id.as_u128() as u32 as usize) % n
}
pub(super) fn new_id(i: usize, n: usize) -> Uuid {
    let mut bytes = *Uuid::new_v4().as_bytes();
    let suffix = u32::from_be_bytes(bytes[12..].try_into().unwrap()) as usize;
    let t = suffix - suffix % n + i;
    bytes[12..]
        .copy_from_slice(&((if t > u32::MAX as usize { t - n } else { t }) as u32).to_be_bytes());
    Uuid::from_bytes(bytes)
}
pub(super) fn connect(url: &str, name: &str, opts: &Value, timeout: Duration) -> Result<Queue> {
    let ms = opts
        .get("connectTimeoutMs")
        .map(index)
        .transpose()?
        .unwrap_or(5000);
    if !(1..=2147483647).contains(&ms) {
        return Err("Invalid connect timeout".into());
    }
    let mut q = Queue::open_timeout(
        url,
        name,
        Options {
            cluster: opts["cluster"] == true,
            compression: !matches!(opts["compression"].as_str(), Some("decode"))
                && opts["compression"] != false,
            completion_grace_ms: opts
                .get("completionGraceMs")
                .map(|x| x.as_u64().ok_or("Invalid grace"))
                .transpose()?
                .unwrap_or(60000),
            persistent_history: opts["persistentHistory"] == true,
            worker: opts["worker"].as_str().map(String::from),
            timeout,
        },
        timeout.min(Duration::from_millis(ms as u64)),
    )?;
    if opts["requireAof"] == true {
        if q.options.cluster {
            return Err("requireAof needs standalone Valkey".into());
        }
        let opts = [
            ("appendonly", "yes"),
            ("appendfsync", "always"),
            ("no-appendfsync-on-rewrite", "no"),
            ("maxmemory-policy", "noeviction"),
        ];
        let mut values = rows(command(
            &mut q,
            redis::cmd("CONFIG")
                .arg("GET")
                .arg(&opts.map(|(name, _)| name)),
        )?)?;
        let mut cfg = HashMap::new();
        for pair in values.as_chunks_mut::<2>().0 {
            cfg.insert(
                String::from_utf8(bytes(take(pair, 0))?)?,
                String::from_utf8(bytes(take(pair, 1))?)?,
            );
        }
        let info = String::from_utf8(bytes(command(
            &mut q,
            redis::cmd("INFO").arg("persistence"),
        )?)?)?;
        if opts
            .iter()
            .any(|(key, expected)| cfg.get(*key).map(String::as_str) != Some(*expected))
            || !info.lines().any(|s| s == "aof_enabled:1")
            || !info.lines().any(|s| s == "aof_last_write_status:ok")
        {
            return Err("Expected healthy AOF with appendfsync always and noeviction".into());
        }
    }
    let c = &opts["compression"];
    q.codec.configure(c)?;
    q.pack =
        c.is_null() || c == "pack" || c.is_object() && (c["mode"].is_null() || c["mode"] == "pack");
    q.fanout = opts.get("fanoutGroups").is_some();
    Ok(q)
}
pub(super) fn command(q: &mut Queue, cmd: &mut redis::Cmd) -> Result<Reply> {
    let conn = q.conn.as_mut().ok_or("Closed connection")?;
    match conn.req_command(cmd) {
        Ok(Reply::ServerError(e)) => Err(redis::RedisError::from(e).into()),
        Ok(v) => Ok(v),
        Err(e) => {
            if e.is_io_error() || e.is_cluster_error() || e.kind() == redis::ErrorKind::ParseError {
                q.conn = None;
            }
            Err(e.into())
        }
    }
}
pub(super) fn eval(
    q: &mut Queue,
    script: &str,
    hash: &OnceLock<String>,
    keys: &[&str],
    argv: &[Vec<u8>],
    poll: bool,
) -> Result<Reply> {
    let sha = hash.get_or_init(|| format!("{:x}", Sha1::digest(script)));
    for (cmd, code) in [("EVALSHA", sha.as_str()), ("EVAL", script)] {
        if poll && q.placement.as_ref().is_some_and(Placement::lost) {
            return Ok(Reply::Int(-4));
        }
        match command(
            q,
            redis::cmd(cmd)
                .arg(code)
                .arg(keys.len())
                .arg(keys)
                .arg(argv),
        ) {
            Err(e)
                if e.downcast_ref::<redis::RedisError>()
                    .is_some_and(|e| e.kind() == redis::ErrorKind::NoScriptError) => {}
            result => return result,
        }
    }
    Err("Valkey script load failed".into())
}

pub(crate) struct Placement {
    pub index: usize,
    pub layout: String,
    pub(super) assignments: Option<Assignments>,
    topology: Weak<Topology>,
}
impl Placement {
    pub(crate) fn lost(&self) -> bool {
        self.assignments.as_ref().is_some_and(|a| {
            let a = a.lock().unwrap();
            a.1.is_some_and(|deadline| Instant::now() >= deadline)
                || !a.0.contains(&(self.index as u8))
        })
    }
    pub(crate) fn recover(&self) -> Result<()> {
        self.topology.upgrade().ok_or("Closed")?.plan(None)?;
        Ok(())
    }
    pub(crate) fn borrow(&self, op: &str, p: &Value) -> Result<bool> {
        let t = self.topology.upgrade().ok_or("Closed")?;
        let mut params = json!({"lane":p["lane"],"target":self.index,"chunk":t.chunk});
        if let Some(v) = p.get("name") {
            params["name"] = v.clone()
        }
        if let Some(v) = p.get("limit") {
            params["required"] = v.clone()
        }
        if op == "e:claim" {
            params["scheduled"] = json!(p["scheduled"] == true);
        }
        if op == "e:joint" {
            params["groups"] = p["groups"].clone();
        }
        if p["rechecked"] == true {
            params["rechecked"] = json!(true);
        }
        for _ in 0..params["groups"].as_array().map_or(1, Vec::len) {
            let res = t.plan(Some(("m:credit", &params)))?;
            if res == "recheck" {
                return Ok(false);
            }
            if res != "more" {
                break;
            }
        }
        Ok(true)
    }
}
pub(super) struct Topology {
    pub nodes: Vec<Arc<Mutex<Queue>>>,
    pool: Vec<usize>,
    pub name: String,
    pub layout: String,
    pub opts: Value,
    urls: Vec<String>,
    labels: Vec<String>,
    control: Mutex<Vec<Option<Queue>>>,
    pub timeout: Duration,
    chunk: u64,
}
impl Topology {
    pub fn open(opts: Value, timeout: Duration) -> Result<Arc<Self>> {
        let name = opts["namespace"].as_str().unwrap_or("default").to_string();
        namespace(&name)?;
        let multi = opts.get("shards").is_some();
        let urls: Vec<String> = if multi {
            if opts.get("url").or(opts.get("connectionString")).is_some() {
                return Err("Use a URL or shards".into());
            }
            serde_json::from_value(opts["shards"].clone())?
        } else {
            vec![opts["url"]
                .as_str()
                .or(opts["connectionString"].as_str())
                .unwrap_or("redis://127.0.0.1:6379")
                .into()]
        };
        let rotate = opts["namespaceSlots"] == true;
        let indices = slots(urls.len(), rotate.then_some(name.as_str()))?;
        let mut labels = vec![name.clone()];
        let mut layout = String::new();
        if multi {
            let mut addresses = Vec::new();
            for url in &urls {
                let u = url::Url::parse(url).map_err(|_| "Invalid shard URL")?;
                addresses.push(format!(
                    "{}:{}",
                    u.host_str().ok_or("Missing host")?.to_lowercase(),
                    u.port().unwrap_or(6379)
                ));
            }
            let topology = if rotate {
                json!([addresses, indices])
            } else {
                json!(addresses)
            };
            layout = format!(
                "v{}-{:.24}",
                if rotate { 2 } else { 1 },
                format!("{:x}", Sha256::digest(topology.to_string()))
            );
            labels = tags(&name, &indices);
        }
        let chunk = opts["quotaBatchSize"].as_u64().unwrap_or(32768);
        if !(1..=65536).contains(&chunk) {
            return Err("Invalid quota batch size".into());
        }
        let mut nodes: Vec<Arc<Mutex<Queue>>> = Vec::new();
        let mut pool = Vec::new();
        let mut owners = HashMap::new();
        for (i, url) in urls.iter().enumerate() {
            let first = *owners.entry(url).or_insert(i);
            pool.push(first);
            let node = if i == first {
                Arc::new(Mutex::new(connect(url, &name, &opts, timeout)?))
            } else {
                nodes[first].clone()
            };
            nodes.push(node);
        }
        let t = Arc::new(Self {
            control: Mutex::new((0..urls.len()).map(|_| None).collect()),
            opts,
            name,
            layout,
            urls,
            labels,
            nodes,
            pool,
            timeout,
            chunk,
        });
        for (i, node) in t.nodes.iter().enumerate() {
            node.lock().unwrap().configure(
                &t.labels[i],
                t.opts["readyFanout"] == true,
                multi.then(|| Placement {
                    index: i,
                    layout: t.layout.clone(),
                    assignments: None,
                    topology: Arc::downgrade(&t),
                }),
            );
        }
        if multi {
            t.initialize()?
        }
        Ok(t)
    }
    // Logical shards with the same endpoint share connection and codec scratch space.
    pub fn select(&self, q: &mut Queue, i: usize) {
        if let Some(p) = &mut q.placement {
            if p.index != i {
                p.index = i;
                let placement = q.placement.take();
                q.partial.clear();
                q.configure(&self.labels[i], q.dispatch, placement);
            }
        }
    }
    fn initialize(&self) -> Result<()> {
        let key = format!("{{tammar:{}}}:layout", self.name);
        let pending = format!("+{}", self.layout);
        let mut seen = HashSet::new();
        let distinct: Vec<_> = self
            .urls
            .iter()
            .enumerate()
            .filter_map(|(i, u)| seen.insert(u).then_some(i))
            .collect();
        let mut active = false;
        let mut finish = false;
        for start in [false, true] {
            let mut missing = false;
            for &i in &distinct {
                let mut q = self.nodes[i].lock().unwrap();
                if start {
                    command(&mut q, redis::cmd("SET").arg(&key).arg(&pending).arg("NX"))?;
                }
                match command(&mut q, redis::cmd("GET").arg(&key))? {
                    Reply::Nil => missing = true,
                    Reply::BulkString(v) if v == self.layout.as_bytes() => active = true,
                    Reply::BulkString(v) if v == pending.as_bytes() => finish = true,
                    _ => return Err("Shard topology mismatch".into()),
                }
            }
            if active || start {
                if missing {
                    return Err("Missing shard configuration".into());
                }
                break;
            }
        }
        for pass in 0..10 {
            let mut ok = true;
            let mut seq = Vec::new();
            for (i, node) in self.nodes.iter().enumerate() {
                let mut q = node.lock().unwrap();
                let key = format!("{{tammar:{}}}:groups", self.labels[i]);
                if !active && pass == 0 {
                    command(
                        &mut q,
                        redis::cmd("HSETNX")
                            .arg(&key)
                            .arg("#gate")
                            .arg(&self.layout),
                    )?;
                }
                let mut data = rows(command(
                    &mut q,
                    redis::cmd("HMGET")
                        .arg(&key)
                        .arg(&["#gate", "#done", "#seq", "#request"]),
                )?)?;
                let gate = bytes(take(&mut data, 0)).map_err(|_| "Missing shard gate")?;
                if gate != self.layout.as_bytes() && !gate.iter().all(u8::is_ascii_digit) {
                    return Err("Shard gate mismatch".into());
                }
                if i == 0 {
                    seq = bytes(take(&mut data, 2)).unwrap_or_else(|_| b"0".to_vec());
                }
                ok &= gate == self.layout.as_bytes()
                    && bytes(take(&mut data, 1)).unwrap_or_else(|_| b"0".to_vec()) == seq
                    && matches!(take(&mut data, 3), Reply::Nil);
            }
            if finish && pass == 0 {
                for &i in &distinct {
                    if matches!(
                        command(
                            &mut self.nodes[i].lock().unwrap(),
                            redis::cmd("SET").arg(&key).arg(&self.layout).arg("XX")
                        )?,
                        Reply::Nil
                    ) {
                        return Err("Missing manifest".into());
                    }
                }
            }
            if ok {
                return Ok(());
            }
            self.plan(None)?;
        }
        Err("Shard revisions diverged".into())
    }
    fn controller<'a>(&self, pool: &'a mut [Option<Queue>], i: usize) -> Result<&'a mut Queue> {
        let slot = pool
            .get_mut(*self.pool.get(i).ok_or(INVALID)?)
            .ok_or(INVALID)?;
        if slot.is_none() {
            let mut q = connect(&self.urls[i], &self.name, &self.opts, self.timeout)?;
            q.configure(&self.labels[i], self.opts["readyFanout"] == true, None);
            *slot = Some(q);
        }
        Ok(slot.as_mut().unwrap())
    }
    pub fn plan(&self, request: Option<(&str, &Value)>) -> Result<String> {
        static HASH: OnceLock<String> = OnceLock::new();
        static STEP: OnceLock<String> = OnceLock::new();
        let mut state = json!({"size":self.nodes.len(),"layout":self.layout,"rotate":self.opts["namespaceSlots"]==true});
        if let Some((op, params)) = request {
            state["request"] = json!({"op":op,"params":params,"id":Uuid::new_v4()});
        }
        let mut pool = self.control.lock().unwrap();
        let mut argv = vec![serde_json::to_vec(&state)?];
        let key = format!("{{tammar:{}}}:groups", self.labels[0]);
        for _ in 0..8192 {
            let mut out = rows(eval(
                self.controller(&mut pool, 0)?,
                PLANNER,
                &HASH,
                &[&key],
                &argv,
                false,
            )?)?;
            let status = bytes(take(&mut out, 0))?;
            let state = bytes(take(&mut out, 1))?;
            if status == b"done" {
                return Ok(String::from_utf8(state)?);
            }
            if status != b"run" || out.len() % 3 != 2 {
                return Err(INVALID.into());
            }
            argv.clear();
            argv.push(state);
            for part in out[2..].as_chunks_mut::<3>().0 {
                let i = std::str::from_utf8(&bytes(take(part, 0))?)?.parse()?;
                let q = self.controller(&mut pool, i)?;
                let op = bytes(take(part, 1))?;
                let args = bytes(take(part, 2))?;
                let names = [
                    "state",
                    "bodies",
                    "history",
                    "timers",
                    "groups",
                    "subscriptions",
                    "ready",
                    "dead",
                    "groupTimers",
                    "legacy",
                    "legacyTimers",
                    "legacyBodies",
                    "legacyHistory",
                    "members",
                    "dueLanes",
                    "single",
                    "fifo",
                ];
                let keys: Vec<_> = names
                    .iter()
                    .filter(|s| **s != "dueLanes" || q.dispatch)
                    .map(|s| format!("{{tammar:{}}}:{s}", self.labels[i]))
                    .collect();
                let keys: Vec<_> = keys.iter().map(String::as_str).collect();
                argv.push(
                    match eval(q, PARTITIONED, &STEP, &keys, &[op, args], false)? {
                        Reply::Int(n) => n.to_string().into_bytes(),
                        Reply::BulkString(s) => s,
                        _ => return Err(INVALID.into()),
                    },
                );
            }
        }
        Err("Shard revision did not converge".into())
    }
    pub fn edit(&self, op: &str, mut p: Value) -> Result<String> {
        if !self.layout.is_empty() {
            return self.plan(Some((op, &p)));
        }
        if matches!(
            op,
            "g:state"
                | "g:rate"
                | "g:detach"
                | "g:groups"
                | "g:quotas"
                | "g:fair"
                | "e:pause"
                | "e:rate"
        ) {
            p["change"] = json!(Uuid::new_v4());
        }
        let mut q = self.nodes[0].lock().unwrap();
        let value = q.call(op, p, &[])?;
        Ok(match value {
            Reply::BulkString(b) => String::from_utf8(b)?,
            Reply::Int(n) => n.to_string(),
            _ => return Err(INVALID.into()),
        })
    }
}

pub(super) struct Member {
    q: Queue,
    key: String,
    id: String,
    pub lease: u64,
}
impl Member {
    pub fn new(t: &Topology, group: &str, lease: u64) -> Result<Self> {
        if t.layout.is_empty()
            || group.trim().is_empty()
            || group.len() > 128
            || !(300..=300000).contains(&lease)
            || t.opts.get("readShard").is_some()
        {
            return Err("Invalid worker assignment options".into());
        }
        let mut q = connect(&t.urls[0], &t.name, &t.opts, t.timeout)?;
        q.configure(&t.labels[0], false, None);
        Ok(Self {
            key: format!("{}workers:{}", q.prefix, URL_SAFE_NO_PAD.encode(group)),
            q,
            id: Uuid::new_v4().to_string(),
            lease,
        })
    }
    pub fn refresh(&mut self, width: usize, leave: bool) -> Result<Vec<u8>> {
        static HASH: OnceLock<String> = OnceLock::new();
        let lease = if leave { 0 } else { self.lease };
        let data = bytes(eval(
            &mut self.q,
            MEMBERS,
            &HASH,
            &[&self.key, &format!("{}:plan", self.key)],
            &[
                self.id.as_bytes().to_vec(),
                lease.to_string().into_bytes(),
                width.to_string().into_bytes(),
            ],
            false,
        )?)?;
        std::str::from_utf8(&data)?
            .split(',')
            .filter(|s| !s.is_empty())
            .map(|s| {
                let i = s.parse::<u8>()?;
                if i as usize >= width {
                    return Err(INVALID.into());
                }
                Ok(i)
            })
            .collect()
    }
}
impl Topology {
    pub fn close(&self) {
        self.control.lock().unwrap().clear();
    }
}
