use super::*;
use std::sync::Condvar;

#[derive(Hash, PartialEq, Eq)]
struct Route {
    lane: i64,
    kind: String,
    scheduled: bool,
    ttl: Option<u64>,
}
struct Item {
    id: Uuid,
    at: Option<i64>,
    body: Vec<u8>,
}
struct Window {
    first: Uuid,
    items: Vec<Item>,
    bytes: usize,
    full: bool,
    completion: Option<CompletionSender>,
}
#[derive(Default)]
struct Bucket {
    items: usize,
    windows: Vec<(usize, Window)>,
}
impl Bucket {
    fn seal(&mut self) {
        // Compatible events can fill the logical batch across several shard windows.
        for (_, window) in &mut self.windows {
            window.full = true;
        }
        self.items = 0;
    }
}
#[derive(Default)]
struct Completion {
    result: Mutex<Option<(Vec<bool>, Option<String>)>>,
    ready: Condvar,
}
impl Completion {
    fn wait(&self, index: usize) -> Result<bool> {
        let result = self
            .ready
            .wait_while(self.result.lock().unwrap(), |r| r.is_none())
            .unwrap();
        let (mask, error) = result.as_ref().unwrap();
        mask.get(index)
            .copied()
            .ok_or_else(|| error.clone().unwrap_or_else(|| INVALID.to_owned()).into())
    }
}
#[derive(Default)]
struct CompletionSender(Arc<Completion>);
impl CompletionSender {
    fn finish(&self, mask: Vec<bool>, error: Option<String>) {
        *self.0.result.lock().unwrap() = Some((mask, error));
        self.0.ready.notify_all();
    }
}
impl Drop for CompletionSender {
    fn drop(&mut self) {
        let mut result = self.0.result.lock().unwrap();
        if result.is_none() && Arc::strong_count(&self.0) > 1 {
            *result = Some((
                Vec::new(),
                Some("Publisher stopped with unknown outcome".into()),
            ));
            self.0.ready.notify_all();
        }
    }
}
#[derive(Default)]
struct State {
    closed: bool,
    items: usize,
    bytes: usize,
    flush: usize,
    buckets: HashMap<Arc<Route>, Bucket>,
}
pub(super) struct Batcher {
    state: Mutex<State>,
    changed: Condvar,
    max_items: usize,
    max_bytes: usize,
    items: usize,
    bytes: usize,
    wait: Duration,
    enabled: bool,
    adaptive: bool,
    pub max_frame: usize,
}
pub(super) struct Guard<'a>(&'a Batcher, usize, usize);
impl Drop for Guard<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap();
        state.items -= self.1;
        state.bytes -= self.2;
        if state.items == 0 && state.flush > 0 {
            self.0.changed.notify_all();
        }
    }
}
fn bounded(v: &Value, k: &str, d: usize, min: usize, max: usize) -> Result<usize> {
    let n = v.get(k).map(index).transpose()?.unwrap_or(d);
    if !(min..=max).contains(&n) {
        return Err(format!("Invalid {k}").into());
    }
    Ok(n)
}
impl Batcher {
    pub fn new(o: &Value) -> Result<Self> {
        let a = &o["autoBatch"];
        let c = &o["compression"];
        if o.get("autoBatch").is_some() && !a.is_boolean() && !a.is_object() {
            return Err("Invalid autoBatch".into());
        }
        for key in [
            "requireAof",
            "readyFanout",
            "fastSingle",
            "cluster",
            "persistentHistory",
            "namespaceSlots",
        ] {
            if o.get(key).is_some() && !o[key].is_boolean() {
                return Err(format!("Invalid {key}").into());
            }
        }
        if o.get("shards").is_none()
            && [
                "readShard",
                "quotaBatchSize",
                "workerGroup",
                "workerLeaseMs",
            ]
            .iter()
            .any(|k| o.get(k).is_some())
        {
            return Err("Expected shards".into());
        }
        if o.get("workerLeaseMs").is_some() && o.get("workerGroup").is_none() {
            return Err("Expected worker group".into());
        }
        if let Some(groups) = o.get("fanoutGroups") {
            let mut seen = HashSet::new();
            let g = list(groups)?;
            if !(2..=16).contains(&g.len()) || c == false || o["fastSingle"] == false && a == false
            {
                return Err("Invalid fanout options".into());
            }
            for name in g {
                check_name(text(name)?)?;
                if !seen.insert(name) {
                    return Err("Repeated consumer".into());
                }
            }
        }
        if !c.is_null() && !c.is_boolean() && !c.is_object() && c != "pack" && c != "decode"
            || c.get("mode").is_some() && c["mode"] != "individual" && c["mode"] != "pack"
        {
            return Err("Invalid compression".into());
        }
        if o["readyFanout"] == true
            && (o["fanoutGroups"].is_null()
                || a == false
                || c.is_boolean()
                || c == "decode"
                || c["mode"] == "individual")
        {
            return Err("Invalid readyFanout".into());
        }
        let cap = |key: &str, default: usize| -> Result<usize> {
            Ok(bounded(a, key, usize::MAX, 1, usize::MAX)?
                .min(bounded(o, key, usize::MAX, 1, usize::MAX)?)
                .min(if o.get(key).is_none() && a.get(key).is_none() {
                    default
                } else {
                    usize::MAX
                }))
        };
        Ok(Self {
            state: Mutex::new(State::default()),
            changed: Condvar::new(),
            max_items: cap("maxPending", 16384)?,
            max_bytes: cap("maxPendingBytes", MAX_BATCH)?,
            items: bounded(a, "maxItems", 64, 1, 1000)?,
            bytes: bounded(a, "maxBytes", 1 << 20, 1, (1 << 30) - 21)?.min(MAX_BATCH),
            wait: Duration::from_millis(bounded(a, "maxWaitMs", 2, 1, 2147483647)? as u64),
            enabled: a != false,
            adaptive: a["adaptive"]
                .as_bool()
                .unwrap_or(a.get("maxItems").is_none()),
            max_frame: bounded(c, "maxBytes", MAX_FRAME, 1, MAX_FRAME)?,
        })
    }
    pub fn reserve(&self, n: usize, bytes: usize) -> Result<Guard<'_>> {
        let mut s = self.state.lock().unwrap();
        if s.closed {
            return Err("Queue closed".into());
        }
        if self.max_items - s.items < n || self.max_bytes - s.bytes < bytes {
            return Err("Publish capacity exceeded".into());
        }
        s.items += n;
        s.bytes += bytes;
        Ok(Guard(self, n, bytes))
    }
    pub fn flush(&self, close: bool) {
        let mut s = self.state.lock().unwrap();
        s.closed |= close;
        s.flush += 1;
        self.changed.notify_all();
        while s.items > 0 {
            s = self.changed.wait(s).unwrap();
        }
        s.flush -= 1;
    }
    pub fn submit(
        &self,
        q: &DistributedQueue,
        l: i64,
        e: Event<'_>,
        ttl: Option<u64>,
    ) -> Result<bool> {
        let _guard = self.reserve(1, e.payload.len())?;
        if !check_kind(e.kind)
            || ttl.is_some_and(|v| v == 0 || v > MAX_MS)
            || e.scheduled_at_ms.is_some_and(|v| v.unsigned_abs() > MAX_MS)
            || e.payload.len() > self.max_frame
        {
            return Err("Invalid event".into());
        }
        if !self.enabled || self.items == 1 || e.payload.len() + 24 > self.bytes {
            return q.direct(l, e, ttl);
        }
        let mut state = self.state.lock().unwrap();
        // A synchronous caller cannot add a second item while waiting for this call.
        if self.adaptive && state.items == 1 && q.0.t.opts["autoBatch"].is_null() {
            drop(state);
            return q.direct(l, e, ttl);
        }
        let shard = owner(e.id, q.n());
        let key = Arc::new(Route {
            lane: l,
            kind: e.kind.to_string(),
            scheduled: e.scheduled_at_ms.is_some(),
            ttl,
        });
        let charge = e.payload.len() + 4;
        let bucket = state.buckets.entry(key.clone()).or_default();
        if let Some((_, w)) = bucket.windows.iter_mut().find(|(i, _)| *i == shard) {
            if w.full
                || w.first == e.id
                || w.bytes + charge > self.bytes
                || w.items.iter().any(|x| x.id == e.id)
            {
                if !w.full {
                    w.full = true;
                    bucket.items -= w.items.len() + 1;
                    self.changed.notify_all();
                }
                drop(state);
                return q.direct(l, e, ttl);
            }
            let index = w.items.len() + 1;
            let completion = w
                .completion
                .get_or_insert_with(CompletionSender::default)
                .0
                .clone();
            w.items.push(Item {
                id: e.id,
                at: e.scheduled_at_ms,
                body: e.payload.to_vec(),
            });
            w.bytes += charge;
            bucket.items += 1;
            if bucket.items >= self.items {
                bucket.seal();
                self.changed.notify_all();
            } else if w.bytes >= self.bytes {
                w.full = true;
                bucket.items -= w.items.len() + 1;
                self.changed.notify_all();
            }
            drop(state);
            return completion.wait(index);
        }
        let until = Instant::now() + self.wait;
        bucket.windows.push((
            shard,
            Window {
                first: e.id,
                items: Vec::new(),
                bytes: charge + 20,
                full: false,
                completion: None,
            },
        ));
        bucket.items += 1;
        if bucket.items >= self.items {
            bucket.seal();
            self.changed.notify_all();
        }
        loop {
            let bucket = &state.buckets[&key];
            let (_, w) = bucket.windows.iter().find(|(i, _)| *i == shard).unwrap();
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() || state.flush > 0 || w.full {
                break;
            }
            state = self.changed.wait_timeout(state, left).unwrap().0;
        }
        let bucket = state.buckets.get_mut(&key).unwrap();
        let index = bucket
            .windows
            .iter()
            .position(|(i, _)| *i == shard)
            .unwrap();
        let (_, window) = bucket.windows.swap_remove(index);
        if !window.full {
            bucket.items -= window.items.len() + 1;
        }
        if bucket.windows.is_empty() {
            state.buckets.remove(&key);
        }
        drop(state);
        if window.items.is_empty() {
            return q.direct(l, e, ttl);
        }
        let mut rows = Vec::with_capacity(window.items.len() + 1);
        rows.push(e);
        for item in &window.items {
            rows.push(Event {
                id: item.id,
                kind: e.kind,
                payload: &item.body,
                scheduled_at_ms: item.at,
            });
        }
        let mut mask = Vec::with_capacity(rows.len());
        let result = q
            .node(shard)
            .and_then(|mut conn| conn.publish_mask(l, &rows, ttl, Some(&mut mask), true));
        let first = mask.first().copied();
        window
            .completion
            .unwrap()
            .finish(mask, result.as_ref().err().map(ToString::to_string));
        result?;
        first.ok_or_else(|| INVALID.into())
    }
}
