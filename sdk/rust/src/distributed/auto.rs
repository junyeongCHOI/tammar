use super::*;
use std::sync::Condvar;

#[derive(Hash, PartialEq, Eq)]
struct Route {
    lane: i64,
    kind: String,
    scheduled: bool,
    ttl: Option<u64>,
    required: Vec<String>,
    fair: Option<(Option<String>, u32)>,
}
struct Item {
    id: Uuid,
    at: Option<i64>,
    end: usize,
}
struct Window {
    first: Uuid,
    copied: Option<(usize, Option<i64>)>,
    items: Vec<Item>,
    data: Vec<u8>,
    bytes: usize,
    full: bool,
    completion: CompletionSender,
}
impl Route {
    fn required(&self) -> Vec<&str> {
        self.required.iter().map(String::as_str).collect()
    }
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
            window.completion.0.wake.notify_one();
        }
        self.items = 0;
    }
}
/// Whether the event is new, or why its call failed.
type Outcome = std::result::Result<bool, String>;
/// A window that found no company. It owns a copy of its only event.
struct Single {
    route: Arc<Route>,
    window: Window,
}
impl Single {
    fn event(&self) -> Event<'_> {
        Event {
            id: self.window.first,
            kind: &self.route.kind,
            payload: &self.window.data,
            scheduled_at_ms: self.window.copied.and_then(|(_, at)| at),
            fair_key: self.route.fair.as_ref().and_then(|(key, _)| key.as_deref()),
            cost: self.route.fair.as_ref().map_or(1, |(_, cost)| *cost),
        }
    }
}
// Results are written once. Readers can inspect them concurrently
// without serializing all woken publishers on a second mutex.
#[derive(Default)]
struct Completion {
    wake: Condvar,
    result: OnceLock<Vec<Outcome>>,
}
impl Completion {
    fn wait(&self, index: usize) -> Result<bool> {
        let lost = || Err("Publisher stopped with unknown outcome".to_owned());
        let outcome = self.result.wait().get(index).cloned();
        Ok(outcome.unwrap_or_else(lost)?)
    }
}
#[derive(Default)]
struct CompletionSender(Arc<Completion>);
impl CompletionSender {
    fn finish(&self, outcomes: Vec<Outcome>) {
        let _ = self.0.result.set(outcomes);
        self.0.wake.notify_one();
    }
}
impl Drop for CompletionSender {
    fn drop(&mut self) {
        if self.0.result.get().is_none() && Arc::strong_count(&self.0) > 1 {
            self.finish(Vec::new());
        }
    }
}
#[derive(Default)]
struct State {
    closed: bool,
    items: usize,
    bytes: usize,
    flush: usize,
    recent: Option<Arc<Route>>,
    buckets: HashMap<Arc<Route>, Bucket>,
    // Events that found no company, waiting for the connection of their shard.
    alone: HashMap<(usize, i64), Vec<Single>>,
}
pub(super) struct Batcher {
    state: Mutex<State>,
    drained: Condvar,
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
            self.0.drained.notify_all();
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
            drained: Condvar::new(),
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
        self.admit(n, bytes).map(|(guard, _)| guard)
    }
    fn admit(&self, n: usize, bytes: usize) -> Result<(Guard<'_>, MutexGuard<'_, State>)> {
        let mut s = self.state.lock().unwrap();
        if s.closed {
            return Err("Queue closed".into());
        }
        if self.max_items - s.items < n || self.max_bytes - s.bytes < bytes {
            return Err("Publish capacity exceeded".into());
        }
        s.items += n;
        s.bytes += bytes;
        Ok((Guard(self, n, bytes), s))
    }
    pub fn flush(&self, close: bool) {
        let mut s = self.state.lock().unwrap();
        s.closed |= close;
        s.flush += 1;
        // Only a flush needs to wake every leader. A full window should
        // leave unrelated lanes asleep until their own batch is ready.
        for bucket in s.buckets.values() {
            for (_, window) in &bucket.windows {
                window.completion.0.wake.notify_one();
            }
        }
        while s.items > 0 {
            s = self.drained.wait(s).unwrap();
        }
        s.flush -= 1;
    }
    #[cfg(test)]
    pub fn wait_alone(&self, n: usize) {
        let start = Instant::now();
        let waiting = || -> usize {
            self.state
                .lock()
                .unwrap()
                .alone
                .values()
                .map(Vec::len)
                .sum()
        };
        while waiting() < n {
            assert!(start.elapsed() < Duration::from_secs(2));
            thread::sleep(Duration::from_millis(1));
        }
    }
    pub fn submit(
        &self,
        q: &DistributedQueue,
        l: i64,
        e: Event<'_>,
        ttl: Option<u64>,
        required: &[&str],
    ) -> Result<bool> {
        for name in required {
            check_name(name)?;
        }
        let (_guard, mut state) = self.admit(1, e.payload.len())?;
        if !check_kind(e.kind)
            || ttl.is_some_and(|v| v == 0 || v > MAX_MS)
            || e.scheduled_at_ms.is_some_and(|v| v.unsigned_abs() > MAX_MS)
            || e.payload.len() > self.max_frame
            || !e.check_fair()
        {
            return Err("Invalid event".into());
        }
        if !self.enabled || self.items == 1 || e.payload.len() + 24 > self.bytes {
            drop(state);
            return q.direct(l, e, ttl, required);
        }
        // A synchronous caller cannot add a second item while waiting for this call.
        if self.adaptive && state.items == 1 && q.0.t.opts["autoBatch"].is_null() {
            drop(state);
            return q.direct(l, e, ttl, required);
        }
        let shard = owner(e.id, q.n());
        let scheduled = e.scheduled_at_ms.is_some();
        if e.sized() {
            // Events with a key or size never share a frame, so they only wait for the connection.
            let ready = Arc::new(Completion::default());
            let route = Arc::new(Route {
                lane: l,
                kind: e.kind.to_string(),
                scheduled,
                ttl,
                required: required.iter().map(|name| name.to_string()).collect(),
                fair: Some((e.fair_key.map(str::to_owned), e.cost)),
            });
            let window = Window {
                first: e.id,
                copied: Some((e.payload.len(), e.scheduled_at_ms)),
                items: Vec::new(),
                data: e.payload.to_vec(),
                bytes: e.payload.len() + 24,
                full: true,
                completion: CompletionSender(ready.clone()),
            };
            let waiting = state.alone.entry((shard, l)).or_default();
            waiting.push(Single { route, window });
            drop(state);
            self.send_alone(q, shard, l, &ready);
            return ready.wait(0);
        }
        let key = match &state.recent {
            Some(k)
                if k.lane == l
                    && k.scheduled == scheduled
                    && k.ttl == ttl
                    && k.kind == e.kind
                    && k.required == required =>
            {
                k.clone()
            }
            _ => {
                let key = Arc::new(Route {
                    lane: l,
                    kind: e.kind.to_string(),
                    scheduled,
                    ttl,
                    required: required.iter().map(|name| name.to_string()).collect(),
                    fair: None,
                });
                state.recent = Some(key.clone());
                key
            }
        };
        let charge = e.payload.len() + 4;
        let bucket = state.buckets.entry(key.clone()).or_default();
        let single = bucket.windows.len() == 1;
        if let Some((_, w)) = bucket.windows.iter_mut().find(|(i, _)| *i == shard) {
            if w.full
                || w.first == e.id
                || w.bytes + charge > self.bytes
                || w.items.iter().any(|x| x.id == e.id)
            {
                if !w.full {
                    w.full = true;
                    bucket.items -= w.items.len() + 1;
                    w.completion.0.wake.notify_one();
                }
                drop(state);
                return q.direct(l, e, ttl, required);
            }
            // The final caller can send a full window immediately, without
            // waking and rescheduling the publisher waiting on its deadline.
            if single && bucket.items + 1 == self.items && w.copied.is_some() {
                let window = state.buckets.remove(&key).unwrap().windows.pop().unwrap().1;
                drop(state);
                return window.publish(q, shard, &key, e, true);
            }
            let index = w.items.len() + 1;
            let completion = w.completion.0.clone();
            if w.items.is_empty() {
                let anticipated = self.items.min(64) - 1;
                w.items.reserve(anticipated);
                w.data.reserve(
                    (anticipated * e.payload.len())
                        .min(self.bytes)
                        .min((16 << 10) - w.data.len()),
                );
            }
            w.data.extend_from_slice(e.payload);
            w.items.push(Item {
                id: e.id,
                at: e.scheduled_at_ms,
                end: w.data.len(),
            });
            w.bytes += charge;
            bucket.items += 1;
            if bucket.items >= self.items {
                bucket.seal();
            } else if w.bytes >= self.bytes {
                w.full = true;
                bucket.items -= w.items.len() + 1;
                w.completion.0.wake.notify_one();
            }
            drop(state);
            return completion.wait(index);
        }
        let until = Instant::now() + self.wait;
        // Borrow a large first payload from its caller. Copy a small one
        // so the last publisher can send it even while the first is asleep.
        let mut data = Vec::new();
        let copied = (e.payload.len() <= 4096).then(|| {
            let predicted = self.items.min(64) * e.payload.len();
            if predicted <= 4096 {
                data.reserve(predicted);
            }
            data.extend_from_slice(e.payload);
            (data.len(), e.scheduled_at_ms)
        });
        let ready = Arc::new(Completion::default());
        bucket.windows.push((
            shard,
            Window {
                first: e.id,
                copied,
                items: Vec::new(),
                data,
                bytes: charge + 20,
                full: false,
                completion: CompletionSender(ready.clone()),
            },
        ));
        bucket.items += 1;
        if bucket.items >= self.items {
            bucket.seal();
        }
        loop {
            // The route may already contain a newer window. Never detach it
            // or consume its completion when the previous timer wakes.
            let window = state.buckets.get(&key).and_then(|bucket| {
                bucket
                    .windows
                    .iter()
                    .find(|(i, w)| *i == shard && Arc::ptr_eq(&w.completion.0, &ready))
            });
            let Some((_, w)) = window else {
                drop(state);
                return ready.wait(0);
            };
            let left = until.saturating_duration_since(Instant::now());
            if left.is_zero() || state.flush > 0 || w.full {
                break;
            }
            state = ready.wake.wait_timeout(state, left).unwrap().0;
        }
        let bucket = state.buckets.get_mut(&key).unwrap();
        let index = bucket
            .windows
            .iter()
            .position(|(i, _)| *i == shard)
            .unwrap();
        let (_, mut window) = bucket.windows.swap_remove(index);
        if !window.full {
            bucket.items -= window.items.len() + 1;
        }
        if bucket.windows.is_empty() {
            state.buckets.remove(&key);
        }
        if !window.items.is_empty() {
            drop(state);
            return window.publish(q, shard, &key, e, false);
        }
        if q.joint_or_compact() {
            drop(state);
            return q.direct(l, e, ttl, required);
        }
        if window.copied.is_none() {
            window.data = e.payload.to_vec();
            window.copied = Some((window.data.len(), e.scheduled_at_ms));
        }
        let waiting = state.alone.entry((shard, l)).or_default();
        waiting.push(Single { route: key, window });
        drop(state);
        self.send_alone(q, shard, l, &ready);
        ready.wait(0)
    }
    /// The next caller to get the connection sends every event that waited for it. They keep
    /// their own records and terms but share the round trip.
    fn send_alone(&self, q: &DistributedQueue, shard: usize, lane: i64, own: &Completion) {
        let mut node = q.node(shard);
        while own.result.get().is_none() {
            let mut batch = Vec::new();
            {
                let mut state = self.state.lock().unwrap();
                let Some(waiting) = state.alone.get_mut(&(shard, lane)) else {
                    return;
                };
                let mut size = 0;
                let mut ids = HashSet::new();
                let count = waiting
                    .iter()
                    .take(self.items)
                    .take_while(|single| {
                        size += single.window.bytes;
                        ids.insert(single.window.first) && (size <= self.bytes || ids.len() == 1)
                    })
                    .count();
                batch.extend(waiting.drain(..count));
                if waiting.is_empty() {
                    state.alone.remove(&(shard, lane));
                }
            }
            let outcomes = match &mut node {
                Ok(conn) => attempt_alone(q, conn, &batch),
                Err(error) => vec![Err(error.to_string()); batch.len()],
            };
            for (single, outcome) in batch.into_iter().zip(outcomes) {
                single.window.completion.finish(vec![outcome]);
            }
        }
    }
}

impl Window {
    fn publish(
        self,
        q: &DistributedQueue,
        shard: usize,
        route: &Route,
        event: Event<'_>,
        last: bool,
    ) -> Result<bool> {
        let mut rows = Vec::with_capacity(self.items.len() + 1 + usize::from(last));
        let mut start = 0;
        if let Some((end, at)) = self.copied {
            rows.push(Event {
                id: self.first,
                kind: event.kind,
                payload: &self.data[..end],
                scheduled_at_ms: at,
                ..event
            });
            start = end;
        } else {
            rows.push(event);
        }
        for item in &self.items {
            rows.push(Event {
                id: item.id,
                kind: event.kind,
                payload: &self.data[start..item.end],
                scheduled_at_ms: item.at,
                ..event
            });
            start = item.end;
        }
        if last {
            rows.push(event);
        }
        let own = if last { rows.len() - 1 } else { 0 };
        let outcomes = attempt(q, shard, route, &rows);
        let added = outcomes[own].clone();
        self.completion.finish(outcomes);
        Ok(added?)
    }
}

/// Send the events of one window. Valkey refuses a conflicting ID before it writes anything, so
/// halve the window until only that call fails. Nothing else is ever sent again.
fn attempt(q: &DistributedQueue, shard: usize, route: &Route, rows: &[Event<'_>]) -> Vec<Outcome> {
    let names = route.required();
    let checks = publish::RequiredGroups::common(&names);
    let sent = q
        .node(shard)
        .and_then(|mut conn| conn.publish_valid(route.lane, rows, route.ttl, checks.as_ref()));
    match sent {
        Ok(mask) => mask.into_iter().map(Ok).collect(),
        Err(error) if rows.len() > 1 && publish::conflicting(&*error) => {
            let (left, right) = rows.split_at(rows.len() / 2);
            let mut outcomes = attempt(q, shard, route, left);
            outcomes.extend(attempt(q, shard, route, right));
            outcomes
        }
        Err(error) => vec![Err(error.to_string()); rows.len()],
    }
}

/// Send single events of one lane together. Any of them can be at fault for a refusal.
fn attempt_alone(q: &DistributedQueue, conn: &mut Queue, batch: &[Single]) -> Vec<Outcome> {
    let lane = batch[0].route.lane;
    let events: Vec<_> = batch.iter().map(Single::event).collect();
    let terms: Vec<_> = batch
        .iter()
        .map(|single| (single.route.ttl, single.route.required()))
        .collect();
    let sent = if let ([event], [(ttl, required)]) = (&events[..], &terms[..]) {
        q.store_single(conn, lane, *event, *ttl, required)
            .map(|added| vec![added])
    } else {
        conn.publish_each(lane, &events, &terms)
    };
    match sent {
        Ok(mask) => mask.into_iter().map(Ok).collect(),
        Err(error) if batch.len() > 1 && publish::refused(&*error) => {
            let (left, right) = batch.split_at(batch.len() / 2);
            let mut outcomes = attempt_alone(q, conn, left);
            outcomes.extend(attempt_alone(q, conn, right));
            outcomes
        }
        Err(error) => vec![Err(error.to_string()); batch.len()],
    }
}

#[test]
fn full_window_preserves_order_results_and_capacity() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url], "namespace":format!("full{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0, "autoBatch":{"maxItems":2,"maxWaitMs":5000,"maxPending":2}
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let wait_for = |n| {
        let start = Instant::now();
        while q.0.auto.state.lock().unwrap().items != n {
            assert!(start.elapsed() < Duration::from_secs(2));
            thread::sleep(Duration::from_millis(1));
        }
    };
    for size in [0, 32, 65536] {
        let payload = vec![42; size];
        let first = Event::new(Uuid::new_v4(), "job", &payload);
        let next = Event::new(Uuid::new_v4(), "job", b"replay");
        assert_eq!(q.publish_events(1, &[next], None)?, 1);
        let locked = q.node(0)?;
        thread::scope(|scope| -> Result<()> {
            let a = scope.spawn(|| q.publish_event(1, first, None));
            wait_for(1);
            let b = scope.spawn(|| q.publish_event(1, next, None));
            wait_for(2);
            assert!(q.publish_event(1, first, None).is_err());
            drop(locked);
            assert!(a.join().unwrap()?);
            assert!(!b.join().unwrap()?);
            Ok(())
        })?;
        q.flush()?;
        let rows = q.consume_events(1, "g", 2, false)?;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].id, next.id);
        assert_eq!(rows[1].id, first.id);
        assert_eq!(rows[1].payload.as_ref(), first.payload);
        assert_eq!(q.ack_events(1, "g", &rows)?, 2);
    }
    q.close()
}

#[test]
fn failed_window_does_not_wake_the_next_batch_on_the_same_route() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url], "namespace":format!("later{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0, "autoBatch":{"maxItems":2,"maxWaitMs":5000}
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let make = || Event::new(Uuid::new_v4(), "job", b"body");
    let mut conflict = make();
    assert_eq!(q.publish_events(1, &[conflict], None)?, 1);
    conflict.payload = b"conflict";
    let wait_for = |items, routes| {
        let start = Instant::now();
        loop {
            let state = q.0.auto.state.lock().unwrap();
            if state.items == items && state.buckets.len() == routes {
                return;
            }
            drop(state);
            assert!(start.elapsed() < Duration::from_secs(2));
            thread::sleep(Duration::from_millis(1));
        }
    };
    let locked = q.node(0)?;
    thread::scope(|scope| -> Result<()> {
        let a = scope.spawn(|| q.publish_event(1, conflict, None));
        wait_for(1, 1);
        let b = scope.spawn(|| q.publish_event(1, make(), None));
        wait_for(2, 0);
        let c = scope.spawn(|| q.publish_event(1, make(), None));
        wait_for(3, 1);
        drop(locked);
        assert!(a.join().unwrap().is_err());
        assert!(b.join().unwrap()?);
        wait_for(1, 1);
        assert!(q.publish_event(1, make(), None)?);
        assert!(c.join().unwrap()?);
        Ok(())
    })?;
    assert_eq!(q.consume_events(1, "g", 8, false)?.len(), 4);
    q.close()
}

#[test]
fn flush_wakes_unrelated_windows() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url], "namespace":format!("flush{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0, "autoBatch":{"maxItems":16,"maxWaitMs":5000}
    }))?;
    for lane in 1..=3 {
        q.create_consumer_group(lane, "g", &ConsumerOptions::default())?;
    }
    thread::scope(|scope| {
        for lane in 1..=3 {
            let q = &q;
            scope.spawn(move || {
                let job = Event::new(Uuid::new_v4(), "job", b"pending");
                assert!(q.publish_event(lane, job, None).unwrap());
            });
        }
        let start = Instant::now();
        while q.0.auto.state.lock().unwrap().buckets.len() != 3 {
            assert!(start.elapsed() < Duration::from_secs(2));
            thread::sleep(Duration::from_millis(1));
        }
        q.flush().unwrap();
        assert!(start.elapsed() < Duration::from_secs(3));
    });
    for lane in 1..=3 {
        assert_eq!(q.consume_events(lane, "g", 1, false)?.len(), 1);
    }
    q.close()
}
