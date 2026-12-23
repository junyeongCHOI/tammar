//! Binary Valkey queues. Use one long-lived connection per worker.
pub use bytes::Bytes;
use redis::{ConnectionLike, Value as Reply};
use serde_json::{json, Value};
use sha1::{Digest, Sha1};
use std::{
    borrow::Cow,
    collections::HashSet,
    io::Write,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
pub use uuid::Uuid;
mod codec;
mod control;
mod declared;
mod publish;
mod read;
pub use control::{ConsumerOptions, Rate};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const INVALID: &str = "Invalid Tammar response";
const SCRIPT: &str = include_str!("../../internal/protocol/events.lua");
const MAX_MS: u64 = 49_999_999_999_999;
const MAX_BATCH: usize = 64 << 20;
const MAX_FRAME: usize = 16 << 20;

#[derive(Clone, Copy)]
pub struct Event<'a> {
    pub id: Uuid,
    pub kind: &'a str,
    pub payload: &'a [u8],
    pub scheduled_at_ms: Option<i64>,
    /// Customer that this event belongs to, 1..128 bytes. Only fair reads return it.
    pub fair_key: Option<&'a str>,
    /// Size charged to `fair_key` and to rate limits, 1..1000000.
    pub cost: u32,
}
impl<'a> Event<'a> {
    pub fn new(id: Uuid, kind: &'a str, payload: &'a [u8]) -> Self {
        Self {
            id,
            kind,
            payload,
            scheduled_at_ms: None,
            fair_key: None,
            cost: 1,
        }
    }
    /// Charge this event to a customer. Only fair reads return it.
    pub fn fair(self, key: &'a str, cost: u32) -> Self {
        Self {
            fair_key: Some(key),
            cost,
            ..self
        }
    }
    /// Set the size without a customer. Every read returns the event.
    pub fn with_cost(self, cost: u32) -> Self {
        Self { cost, ..self }
    }
    /// Whether the event needs a record of its own.
    fn sized(&self) -> bool {
        self.fair_key.is_some() || self.cost > 1
    }
    /// The stored type carries the key and cost. Event types cannot contain #.
    fn stored_kind(&self) -> Cow<'a, str> {
        if self.sized() {
            let key = self.fair_key.unwrap_or_default();
            format!("{}#{}#{key}", self.kind, self.cost).into()
        } else {
            self.kind.into()
        }
    }
    fn check_fair(&self) -> bool {
        self.cost <= 1_000_000
            && self
                .fair_key
                .is_none_or(|key| check_name(key).is_ok() && self.cost > 0)
    }
}

#[derive(Clone)]
pub struct Message {
    pub id: Uuid,
    pub kind: Arc<str>,
    pub payload: Bytes,
    pub scheduled_at_ms: Option<i64>,
    pub expires_at_ms: Option<i64>,
    pub attempt: u32,
    /// Size given at publication. Zero for an event without a key and size.
    pub cost: u32,
    pub fair_key: Option<Arc<str>>,
}
#[derive(Clone)]
pub struct Delivery {
    pub message: Message,
    pub receipt: Uuid,
    pub ack_due_at_ms: i64,
}
#[derive(Clone)]
pub struct DeadLetter {
    pub message: Message,
    pub failed_at_ms: i64,
    pub reason: String,
    pub worker: Option<String>,
}
impl std::ops::Deref for Delivery {
    type Target = Message;
    fn deref(&self) -> &Message {
        &self.message
    }
}
impl std::ops::Deref for DeadLetter {
    type Target = Message;
    fn deref(&self) -> &Message {
        &self.message
    }
}
pub struct Options {
    pub completion_grace_ms: u64,
    pub timeout: Duration,
    pub persistent_history: bool,
    pub cluster: bool,
    pub compression: bool,
    pub worker: Option<String>,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            completion_grace_ms: 60_000,
            timeout: Duration::from_secs(10),
            persistent_history: false,
            cluster: false,
            compression: true,
            worker: None,
        }
    }
}

pub struct Queue {
    prefix: String,
    placement: Option<distributed::Placement>,
    dispatch: bool,
    pack: bool,
    strict_fair: bool,
    fanout: bool,
    conn: Option<Connection>,
    dial: Dial,
    options: Options,
    codec: codec::Codec,
    partial: Vec<read::Partial>,
    event_keys: Vec<u8>,
    control_keys: Vec<u8>,
    request: Vec<u8>,
    metadata: Vec<u8>,
    declared: declared::Declared,
}

fn decimal(mut n: u64, scratch: &mut [u8; 20]) -> &[u8] {
    let mut pos = scratch.len();
    loop {
        pos -= 1;
        scratch[pos] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            return &scratch[pos..];
        }
    }
}

fn bulk(buf: &mut Vec<u8>, bytes: &[u8]) {
    buf.push(b'$');
    buf.extend_from_slice(decimal(bytes.len() as u64, &mut [0; 20]));
    buf.extend_from_slice(b"\r\n");
    buf.extend_from_slice(bytes);
    buf.extend_from_slice(b"\r\n");
}
fn keys(namespace: &str, control: bool, dispatch: bool, indexes: &[&str]) -> Vec<u8> {
    let mut out = Vec::new();
    bulk(
        &mut out,
        ((if control { 16 } else { 10 }) + usize::from(dispatch) + indexes.len())
            .to_string()
            .as_bytes(),
    );
    for (i, name) in [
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
        "single",
        "fifo",
    ]
    .iter()
    .enumerate()
    {
        if i == 14 {
            for k in indexes
                .iter()
                .copied()
                .chain(dispatch.then_some("dueLanes"))
            {
                bulk(&mut out, format!("{{tammar:{namespace}}}:{k}").as_bytes());
            }
        }
        if control || !(8..14).contains(&i) {
            bulk(
                &mut out,
                format!("{{tammar:{namespace}}}:{name}").as_bytes(),
            );
        }
    }
    out
}
type Connection = Box<dyn Link>;
/// A blocking connection. Read-only questions to several servers wait together: send to each,
/// then receive from each.
trait Link: ConnectionLike + Send {
    fn send(&mut self, _: &[redis::Cmd]) -> redis::RedisResult<()> {
        Ok(())
    }
    fn receive(&mut self, cmds: &[redis::Cmd]) -> redis::RedisResult<Vec<Reply>>;
}
impl Link for redis::Connection {
    fn send(&mut self, cmds: &[redis::Cmd]) -> redis::RedisResult<()> {
        let mut data = Vec::new();
        for cmd in cmds {
            cmd.write_packed_command(&mut data);
        }
        self.send_packed_command(&data)
    }
    fn receive(&mut self, cmds: &[redis::Cmd]) -> redis::RedisResult<Vec<Reply>> {
        cmds.iter().map(|_| self.recv_response()).collect()
    }
}
impl Link for redis::cluster::ClusterConnection {
    // The driver sends and receives a cluster pipeline in one call.
    fn receive(&mut self, cmds: &[redis::Cmd]) -> redis::RedisResult<Vec<Reply>> {
        let mut pipe = redis::cluster::cluster_pipe();
        for cmd in cmds {
            pipe.add_command(cmd.clone());
        }
        pipe.query(self)
    }
}
/// Opens the connection, and opens it again after a transport failure.
struct Dial {
    client: redis::Client,
    cluster: bool,
    timeout: Duration,
    connect_timeout: Duration,
    check: Option<fn(&mut dyn ConnectionLike) -> Result<()>>,
    failed: Option<(Instant, String)>,
}
impl Dial {
    fn open(&self) -> Result<Connection> {
        let mut conn: Connection = if self.cluster {
            // Never replay a claim or settlement after an ambiguous transport failure.
            let info = self.client.get_connection_info().clone();
            let conn = redis::cluster::ClusterClient::builder(vec![info])
                .retries(0)
                .connection_timeout(self.connect_timeout)
                .response_timeout(self.timeout)
                .build()?
                .get_connection()?;
            conn.set_auto_reconnect(false);
            conn.set_read_timeout(Some(self.timeout))?;
            conn.set_write_timeout(Some(self.timeout))?;
            Box::new(conn)
        } else {
            let conn = self
                .client
                .get_connection_with_timeout(self.connect_timeout)?;
            conn.set_read_timeout(Some(self.timeout))?;
            conn.set_write_timeout(Some(self.timeout))?;
            Box::new(conn)
        };
        if let Some(check) = self.check {
            check(&mut *conn)?;
        }
        Ok(conn)
    }
}
/// Whether later commands need a new connection. A demoted primary keeps its connections but
/// refuses every write.
fn broken(error: &redis::RedisError) -> bool {
    error.is_io_error()
        || error.is_cluster_error()
        || matches!(
            error.kind(),
            redis::ErrorKind::ParseError | redis::ErrorKind::ReadOnly
        )
}
impl Queue {
    pub fn connect(url: &str, namespace: &str) -> Result<Self> {
        Self::with_options(url, namespace, Options::default())
    }
    pub fn with_options(url: &str, namespace: &str, options: Options) -> Result<Self> {
        let timeout = options.timeout;
        Self::open_timeout(url, namespace, options, timeout)
    }
    fn open_timeout(
        url: &str,
        namespace: &str,
        options: Options,
        connect_timeout: Duration,
    ) -> Result<Self> {
        if !(1..=96).contains(&namespace.len())
            || !namespace
                .bytes()
                .all(|x| x.is_ascii_alphanumeric() || b"._-".contains(&x))
            || options.timeout.is_zero()
            || options.completion_grace_ms > 31_536_000_000
        {
            return Err("Invalid queue options".into());
        }
        if let Some(s) = &options.worker {
            check_name(s)?;
        }
        if !(url.starts_with("rediss://") || url.starts_with("redis://"))
            || url.contains(['#', '?', '\\'])
            || url.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            return Err("Expected redis:// or rediss:// URL without query or fragment".into());
        }
        let client = redis::Client::open(url).map_err(|_| "Invalid Valkey URL")?;
        if client.get_connection_info().redis.db != 0 {
            return Err("Expected database 0".into());
        }
        let host = match &client.get_connection_info().addr {
            redis::ConnectionAddr::Tcp(host, 1..)
            | redis::ConnectionAddr::TcpTls {
                host,
                port: 1..,
                insecure: false,
                ..
            } => host.trim_end_matches('.').to_ascii_lowercase(),
            _ => return Err("Expected a verified TCP or TLS endpoint".into()),
        };
        let serverless = host.contains(".serverless.")
            && (host.ends_with(".cache.amazonaws.com")
                || host.ends_with(".cache.amazonaws.com.cn"));
        if serverless
            && !(options.cluster
                && matches!(
                    client.get_connection_info().addr,
                    redis::ConnectionAddr::TcpTls { port: 6379, .. }
                ))
        {
            return Err("ElastiCache Serverless requires cluster mode and TLS on port 6379".into());
        }
        let dial = Dial {
            client,
            cluster: options.cluster,
            timeout: options.timeout,
            connect_timeout,
            check: None,
            failed: None,
        };
        let conn = dial.open()?;
        Ok(Self {
            prefix: format!("{{tammar:{namespace}}}:"),
            placement: None,
            dispatch: false,
            pack: true,
            strict_fair: false,
            fanout: false,
            conn: Some(conn),
            dial,
            partial: Vec::new(),
            codec: codec::Codec::new()?,
            options,
            event_keys: keys(namespace, false, false, &[]),
            control_keys: keys(namespace, true, false, &[]),
            request: Vec::new(),
            metadata: Vec::new(),
            declared: Default::default(),
        })
    }

    // Pre-encode namespace keys and append binary arguments directly to the socket buffer.
    fn call(&mut self, op: &str, args: Value, bodies: &[&[u8]]) -> Result<Reply> {
        self.execute(op, args, bodies, &[])
    }

    /// Replace a lost connection before sending anything. The command that lost it has an unknown
    /// outcome and is never sent again. Callers behind a failed attempt share its error.
    fn link(&mut self) -> Result<&mut Connection> {
        if self.conn.is_none() {
            let recent = |at: &Instant| at.elapsed() < Duration::from_millis(100);
            if let Some((_, error)) = self.dial.failed.as_ref().filter(|(at, _)| recent(at)) {
                return Err(error.clone().into());
            }
            match self.dial.open() {
                Ok(conn) => self.conn = Some(conn),
                Err(error) => {
                    let error = format!("Valkey connection failed before dispatch: {error}");
                    self.dial.failed = Some((Instant::now(), error.clone()));
                    return Err(error.into());
                }
            }
        }
        Ok(self.conn.as_mut().unwrap())
    }

    /// Use the open connection, and drop it when the call leaves it unusable.
    fn exchange<T>(
        &mut self,
        call: impl FnOnce(&mut dyn Link) -> redis::RedisResult<T>,
    ) -> redis::RedisResult<T> {
        let closed = (redis::ErrorKind::IoError, "Closed connection");
        let result = call(&mut **self.conn.as_mut().ok_or(closed)?);
        if result.as_ref().is_err_and(broken) {
            self.conn = None;
        }
        result
    }

    fn configure(&mut self, name: &str, dispatch: bool, placement: Option<distributed::Placement>) {
        self.dispatch = dispatch;
        self.prefix = format!("{{tammar:{name}}}:");
        self.event_keys = keys(name, false, dispatch, &[]);
        self.control_keys = keys(name, true, dispatch, &[]);
        self.placement = placement;
    }

    fn execute(
        &mut self,
        op: &str,
        mut args: Value,
        bodies: &[&[u8]],
        indexes: &[&str],
    ) -> Result<Reply> {
        let reply = self.execute_with(op, &mut args, bodies, indexes)?;
        if self.placement.is_none() && declared::edits_group(op) {
            self.with_declared(|declared, run| declared.note(op, &args, run));
        }
        Ok(reply)
    }

    /// A shard set keeps its declared groups in its topology instead.
    fn with_declared<T>(
        &mut self,
        work: impl FnOnce(
            &mut declared::Declared,
            &mut dyn FnMut(&str, Value) -> Result<Option<String>>,
        ) -> T,
    ) -> T {
        // A nested call finds nothing to recover.
        let mut declared = std::mem::take(&mut self.declared);
        let result = work(&mut declared, &mut |op, mut p| {
            Ok(match self.execute_with(op, &mut p, &[], &[])? {
                Reply::Nil => None,
                reply => Some(String::from_utf8(bytes(reply)?)?),
            })
        });
        self.declared = declared;
        result
    }

    /// Whether to send a call again that was refused for a missing consumer group.
    fn recover_groups(&mut self) -> bool {
        let since = Instant::now();
        match &self.placement {
            Some(placement) => placement.recover_groups(since),
            None => self.with_declared(|declared, run| declared.recover(since, run)),
        }
    }

    fn execute_with(
        &mut self,
        op: &str,
        args: &mut Value,
        bodies: &[&[u8]],
        indexes: &[&str],
    ) -> Result<Reply> {
        if let Some(p) = &self.placement {
            args["shardIndex"] = json!(p.index);
            args["layout"] = json!(p.layout);
            if let Some(seed) = args.get("seed").and_then(Value::as_str) {
                let digits = b"0123456789abcdef";
                let prefix = [digits[p.index >> 4], digits[p.index & 15]];
                if seed.as_bytes().get(..2) != Some(&prefix) {
                    let mut seeded = String::with_capacity(seed.len());
                    seeded.push(prefix[0] as char);
                    seeded.push(prefix[1] as char);
                    seeded.push_str(seed.get(2..).ok_or(INVALID)?);
                    args["seed"] = Value::String(seeded);
                }
            }
        }
        if self.dispatch {
            args["dispatch"] = json!(true);
        }
        if matches!(op, "e:publish" | "e:pack" | "l:put" | "e:restore") {
            args["grace"] = json!(self.options.completion_grace_ms);
        }
        if self.options.cluster || self.options.persistent_history {
            args["persist"] = json!(true);
        }
        let (mut transferred, mut resent) = (false, false);
        let previous = args.get("previous").is_some() || args.get("prev").is_some();
        for _ in 0..32 {
            let result = match self.execute_once(op, args, bodies, indexes) {
                Err(error) if !resent && declared::missing(&*error) => {
                    if !self.recover_groups() {
                        return Err(error);
                    }
                    resent = true;
                    continue;
                }
                Err(error) if distributed::lost(&*error) => {
                    self.placement.as_ref().ok_or(error)?.repair()?;
                    continue;
                }
                result => result?,
            };
            let Some(mut result) = result else {
                // The assignment expired before dispatch. Keep any previous
                // ACK on this shard, and never resend one accepted on refill.
                if args.get("prev").is_some() || args.get("previous").is_some() {
                    args["limit"] = json!(0);
                    continue;
                }
                return Ok(if op == "l:get" {
                    Reply::Array(vec![Reply::Int(previous as i64), Reply::Array(vec![])])
                } else {
                    Reply::Array(vec![])
                });
            };
            let Some(placement) = &self.placement else {
                return Ok(result);
            };
            match result {
                Reply::Int(-8) => {
                    placement.recover()?;
                }
                Reply::Int(-7 | -10) => {
                    if transferred {
                        return Ok(match op {
                            "l:get" => Reply::Array(vec![
                                Reply::Int(previous as i64),
                                Reply::Array(vec![]),
                            ]),
                            "e:joint" => Reply::Int(-4),
                            _ => Reply::Array(vec![]),
                        });
                    }
                    for key in ["previous", "prev", "pages", "expected", "ids"] {
                        args.as_object_mut().ok_or(INVALID)?.remove(key);
                    }
                    args["rebalanced"] = json!(true);
                    if matches!(result, Reply::Int(-10)) {
                        std::thread::sleep(Duration::from_millis(1));
                    } else {
                        transferred = placement.borrow(op, args)?;
                        if !transferred {
                            args["rechecked"] = json!(true);
                        }
                    }
                }
                _ => {
                    if previous && op == "l:get" && args.get("prev").is_none() {
                        if let Reply::Array(v) = &mut result {
                            if let Some(n) = v.first_mut() {
                                *n = Reply::Int(1);
                            }
                        }
                    }
                    return Ok(result);
                }
            }
        }
        Err("Shard coordination did not converge".into())
    }
    fn execute_once(
        &mut self,
        op: &str,
        args: &Value,
        bodies: &[&[u8]],
        indexes: &[&str],
    ) -> Result<Option<Reply>> {
        static HASH: [OnceLock<String>; 4] = [const { OnceLock::new() }; 4];
        self.link()?;
        let mode = (self.placement.is_some() as usize) * 2 + op.starts_with("l:") as usize;
        let script = [
            SCRIPT,
            include_str!("../../internal/protocol/legacy.lua"),
            include_str!("../../internal/protocol/sharded.lua"),
            include_str!("../../internal/protocol/sharded-legacy.lua"),
        ][mode];
        let hash = HASH[mode].get_or_init(|| format!("{:x}", Sha1::digest(script.as_bytes())));
        // The customers with work, ordered by the cost served so far, and their positions.
        let indexes = if args["fair"] == true || args["fair"].is_array() {
            &["fair", "fairKeys"]
        } else {
            indexes
        };
        let more;
        let (keys, n) = if !indexes.is_empty() {
            more = keys(
                &self.prefix[8..self.prefix.len() - 2],
                true,
                self.dispatch,
                indexes,
            );
            (&more, 16 + indexes.len())
        } else if !op.starts_with("e:") || op == "e:stats" {
            (&self.control_keys, 16)
        } else {
            (&self.event_keys, 10)
        };
        let n = n + usize::from(self.dispatch);
        self.metadata.clear();
        serde_json::to_writer(&mut self.metadata, args)?;
        let oversized;
        let metadata = if self.metadata.capacity() > 1 << 20 {
            oversized = std::mem::take(&mut self.metadata);
            &oversized
        } else {
            &self.metadata
        };
        let buf = &mut self.request;
        let poll = self.placement.is_some()
            && matches!(
                op,
                "e:claim" | "e:pages" | "e:ready" | "e:dispatch" | "e:joint" | "l:get"
            )
            && args["limit"] != 0;
        let payload_size = bodies.iter().map(|b| b.len() + 24).sum::<usize>();
        for (cmd, script) in [("EVALSHA", hash.as_str()), ("EVAL", script)] {
            buf.clear();
            buf.reserve(
                keys.len()
                    + script.len()
                    + metadata.len()
                    + payload_size
                    + 128,
            );
            buf.push(b'*');
            buf.extend_from_slice(decimal((5 + n + bodies.len()) as u64, &mut [0; 20]));
            buf.extend_from_slice(b"\r\n");
            for arg in [cmd, script] {
                bulk(buf, arg.as_bytes());
            }
            buf.extend_from_slice(keys);
            bulk(buf, op.as_bytes());
            bulk(buf, metadata);
            for b in bodies {
                bulk(buf, b);
            }
            if poll
                && self
                    .placement
                    .as_ref()
                    .is_some_and(distributed::Placement::lost)
            {
                return Ok(None);
            }
            let conn = self.conn.as_mut().ok_or("Closed connection")?;
            let reply = conn.req_packed_command(buf);
            if buf.capacity() > 1 << 20 {
                *buf = Vec::new();
            }
            match reply {
                Ok(Reply::ServerError(error)) => {
                    let error: redis::RedisError = error.into();
                    if error.kind() != redis::ErrorKind::NoScriptError {
                        if broken(&error) {
                            self.conn = None;
                        }
                        return Err(error.into());
                    }
                }
                Ok(v) => return Ok(Some(v)),
                Err(e) if e.kind() == redis::ErrorKind::NoScriptError => {}
                Err(e) => {
                    if broken(&e) {
                        self.conn = None;
                    }
                    return Err(e.into());
                }
            }
        }
        Err("Valkey failed to load the queue script".into())
    }
    pub fn stats(&mut self) -> Result<Value> {
        Ok(serde_json::from_slice(&bytes(self.call(
            "e:stats",
            json!({}),
            &[],
        )?)?)?)
    }
    pub fn sweep(&mut self, limit: usize) -> Result<usize> {
        if !(1..=50000).contains(&limit) {
            return Err("Invalid sweep limit".into());
        }
        number(self.call("e:sweep", json!({"limit":limit}), &[])?)
    }
}
fn check_name(name: &str) -> Result<()> {
    if !(1..=128).contains(&name.len()) || name.trim() != name || name.chars().any(char::is_control)
    {
        return Err("Invalid consumer or worker name".into());
    }
    Ok(())
}
fn check_kind(kind: &str) -> bool {
    kind.len() <= 128
        && kind.split('.').all(|s| {
            !s.is_empty()
                && s.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_-".contains(&c))
        })
}
fn limit(n: usize) -> Result<()> {
    if !(1..=1000).contains(&n) {
        return Err("Expected 1..1000 events".into());
    }
    Ok(())
}
fn rows(v: Reply) -> Result<Vec<Reply>> {
    if let Reply::Array(a) = v {
        Ok(a)
    } else {
        Err(INVALID.into())
    }
}
fn bytes(v: Reply) -> Result<Vec<u8>> {
    if let Reply::BulkString(b) = v {
        Ok(b)
    } else {
        Err(INVALID.into())
    }
}
fn number(v: Reply) -> Result<usize> {
    if let Reply::Int(i) = v {
        Ok(i.try_into()?)
    } else {
        Err(INVALID.into())
    }
}
fn take(r: &mut [Reply], i: usize) -> Reply {
    r.get_mut(i)
        .map(|v| std::mem::replace(v, Reply::Nil))
        .unwrap_or(Reply::Nil)
}

mod distributed;
mod runtime;
pub use distributed::{
    AdaptiveWorkers, ArchiveSink, DeliveryState, DistributedQueue, IdleErrorHandler,
    MemoryPersistenceStore, PersistenceStore, PoolErrorHandler, QueueHooks, ReadOptions, RestoreResult, WorkerPool,
};
pub use runtime::RuntimeReply;
