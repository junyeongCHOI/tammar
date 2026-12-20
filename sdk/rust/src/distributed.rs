use super::*;
use crate::runtime::index;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Mutex, MutexGuard,
    },
    thread,
    time::Instant,
};
mod archive;
mod auto;
mod legacy;
mod ops;
mod pages;
mod persist;
mod router;
pub(crate) use router::Placement;
use router::{owner, Member, Topology};

pub use archive::ArchiveSink;
pub use persist::{MemoryPersistenceStore, PersistenceStore, RestoreResult};

pub type IdleErrorHandler = Arc<dyn Fn(&(dyn std::error::Error + Send + Sync)) + Send + Sync>;

#[derive(Default)]
pub struct QueueHooks {
    pub archive: Option<Arc<dyn ArchiveSink>>,
    pub on_idle_error: Option<IdleErrorHandler>,
}

#[derive(Clone)]
pub struct DistributedQueue(Arc<Core>);
type Assignments = Arc<Mutex<(Vec<u8>, Option<Instant>)>>;
#[derive(Clone, Copy)]
enum Settlement<'a> {
    Ack,
    // Plain ACKs accept replays during grace. A turn must only count new ACKs.
    Turn,
    Fail(&'a str),
}
struct Core {
    t: Arc<Topology>,
    member: Mutex<Option<Member>>,
    assignments: Assignments,
    cursor: AtomicUsize,
    recent_write: AtomicUsize,
    write: AtomicUsize,
    closed: AtomicBool,
    tasks: Mutex<Vec<thread::JoinHandle<()>>>,
    handles: Mutex<HashMap<String, Value>>,
    fence: Mutex<Option<Queue>>,
    sink: Option<Arc<dyn ArchiveSink>>,
    on_idle_error: Option<IdleErrorHandler>,
    archives: Mutex<usize>,
    retention_enabled: AtomicBool,
    auto: auto::Batcher,
    persist: Option<persist::Worker>,
}
impl Drop for Core {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        for task in self.tasks.get_mut().unwrap().drain(..) {
            task.thread().unpark();
        }
        if let Some(m) = self.member.get_mut().unwrap() {
            let _ = m.refresh(self.t.nodes.len(), true);
        }
    }
}

#[derive(Default, Clone, Copy)]
pub struct ReadOptions<'a> {
    pub scheduled: bool,
    pub worker: Option<&'a str>,
    pub read_shard: Option<u8>,
}

impl ReadOptions<'_> {
    fn json(self) -> Value {
        let mut options = json!({"scheduled":self.scheduled});
        if let Some(name) = self.worker {
            options["worker"] = json!(name)
        }
        if let Some(shard) = self.read_shard {
            options["readShard"] = json!(shard)
        }
        options
    }
}

impl DistributedQueue {
    pub fn open(options: Value) -> Result<Self> {
        Self::with_timeout(options, Duration::from_secs(60))
    }
    pub fn with_timeout(options: Value, timeout: Duration) -> Result<Self> {
        Self::with_hooks(options, timeout, QueueHooks::default())
    }
    pub fn with_hooks(options: Value, timeout: Duration, hooks: QueueHooks) -> Result<Self> {
        Self::build(options, timeout, hooks, None)
    }
    /// Save old waiting jobs to a custom store. `options.persistence` sets ageMs, intervalMs and sweepMs.
    pub fn with_persistence(
        options: Value,
        timeout: Duration,
        hooks: QueueHooks,
        store: Arc<dyn PersistenceStore>,
    ) -> Result<Self> {
        Self::build(options, timeout, hooks, Some(store))
    }
    fn build(
        options: Value,
        timeout: Duration,
        hooks: QueueHooks,
        store: Option<Arc<dyn PersistenceStore>>,
    ) -> Result<Self> {
        if !options.is_object() || timeout.is_zero() {
            return Err("Invalid queue options".into());
        }
        let timeout = if let Some(v) = options.get("commandTimeoutMs") {
            let ms = index(v)?;
            if !(1..=2147483647).contains(&ms) {
                return Err("Invalid command timeout".into());
            }
            Duration::from_millis(ms as u64)
        } else {
            timeout
        };
        let interval = options["maintenanceIntervalMs"].as_u64().unwrap_or(500);
        if interval > 2147483647 {
            return Err("Invalid maintenance interval".into());
        }
        let lease = options["workerLeaseMs"].as_u64().unwrap_or(6000);
        let auto = auto::Batcher::new(&options)?;
        let retention_enabled = AtomicBool::new(
            hooks.archive.is_some()
                || options
                    .get("retention")
                    .or_else(|| options.get("s3"))
                    .is_some(),
        );
        let sink: Option<Arc<dyn ArchiveSink>> = match (options.get("s3"), hooks.archive) {
            (Some(_), Some(_)) => return Err("Choose one archive sink".into()),
            (Some(s3), None) => Some(Arc::new(s3::Sink::open(s3)?)),
            (_, custom) => custom,
        };
        let namespace = options["namespace"].as_str().unwrap_or("default");
        let persist = persist::worker(options.get("persistence"), store, namespace)?;
        let t = Topology::open(options, timeout)?;
        let opts = &t.opts;
        let member = if let Some(value) = opts.get("workerGroup") {
            Some(Member::new(
                &t,
                value.as_str().ok_or("Invalid worker group")?,
                lease,
            )?)
        } else {
            None
        };
        let assigned = if let Some(v) = opts.get("readShard") {
            let id = index(v)?;
            if id >= t.nodes.len() {
                return Err("Invalid read shard".into());
            }
            vec![id as u8]
        } else {
            (0..t.nodes.len()).map(|i| i as u8).collect()
        };
        let fence = if let Some(f) = opts.get("deliveryFence") {
            Some(Queue::with_options(
                f["url"].as_str().ok_or("Missing delivery fence URL")?,
                f["namespace"].as_str().unwrap_or(&t.name),
                Options {
                    timeout,
                    cluster: f["cluster"] == true,
                    ..Default::default()
                },
            )?)
        } else {
            None
        };
        let refresh = member.is_some();
        let q = Self(Arc::new(Core {
            t,
            sink,
            on_idle_error: hooks.on_idle_error,
            auto,
            persist,
            retention_enabled,
            member: Mutex::new(member),
            assignments: Arc::new(Mutex::new((assigned, None))),
            cursor: AtomicUsize::new(0),
            recent_write: AtomicUsize::new(0),
            write: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            tasks: Mutex::new(vec![]),
            handles: Mutex::new(HashMap::new()),
            fence: Mutex::new(fence),
            archives: Mutex::new(0),
        }));
        if refresh {
            for node in &q.0.t.nodes {
                if let Some(p) = &mut node.lock().unwrap().placement {
                    p.assignments = Some(q.0.assignments.clone());
                }
            }
            q.refresh_assignment()?;
            q.spawn(lease / 3, false, |q| q.refresh_assignment().map(drop))?;
        }
        if interval > 0 {
            q.spawn(interval, false, |q| q.maintain())?;
            q.spawn(interval, false, |q| {
                if q.0.retention_enabled.load(Ordering::Relaxed) {
                    let pages = q.0.t.opts["retention"]["pagesPerTick"]
                        .as_u64()
                        .unwrap_or(8) as usize;
                    let retained = q.retention(pages, true);
                    // Restores continue even when an archive upload fails.
                    if let Err(e) = q.continue_restores() {
                        q.report(&*e);
                    }
                    retained?;
                }
                Ok(())
            })?;
        }
        if let Some(w) = &q.0.persist {
            q.spawn(w.settings.interval, true, |q| q.persist_pass(false))?;
        }
        Ok(q)
    }
    // Paced work runs at once, then every `ms` counted from the start of each run.
    fn spawn(&self, ms: u64, paced: bool, work: fn(&Self) -> Result<()>) -> Result<()> {
        let weak = Arc::downgrade(&self.0);
        let period = Duration::from_millis(ms);
        let handle = thread::Builder::new()
            .name("tammar".into())
            .spawn(move || {
                let mut wait = if paced { Duration::ZERO } else { period };
                loop {
                    thread::park_timeout(wait);
                    let Some(core) = weak.upgrade() else { break };
                    if core.closed.load(Ordering::Acquire) {
                        break;
                    }
                    let started = Instant::now();
                    let queue = DistributedQueue(core);
                    if let Err(error) = work(&queue) {
                        queue.report(&*error);
                    }
                    wait = if paced {
                        period.saturating_sub(started.elapsed())
                    } else {
                        period
                    };
                }
            })?;
        self.0.tasks.lock().unwrap().push(handle);
        Ok(())
    }
    fn report(&self, error: &(dyn std::error::Error + Send + Sync)) {
        if let Some(report) = &self.0.on_idle_error {
            if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| report(error))).is_ok() {
                return;
            }
        }
        eprintln!("Tammar background operation failed");
    }
    fn check(&self) -> Result<()> {
        if self.0.closed.load(Ordering::Acquire) {
            return Err("Queue closed".into());
        }
        Ok(())
    }
    fn node(&self, i: usize) -> Result<MutexGuard<'_, Queue>> {
        let mut q = self
            .0
            .t
            .nodes
            .get(i)
            .ok_or("Invalid shard")?
            .lock()
            .map_err(|_| "Invalid connection")?;
        self.check()?;
        self.0.t.select(&mut q, i);
        Ok(q)
    }
    fn n(&self) -> usize {
        self.0.t.nodes.len()
    }
    pub fn close(self) -> Result<()> {
        self.0.auto.flush(true);
        // One last pass with an empty assignment releases every persistence lease.
        if let Some(w) = &self.0.persist {
            if !w.stopped.swap(true, Ordering::AcqRel) && !self.0.closed.load(Ordering::Acquire) {
                if let Err(e) = self.persist_pass(false) {
                    self.report(&*e);
                }
            }
        }
        if self.0.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let handles = std::mem::take(&mut *self.0.tasks.lock().unwrap());
        for h in &handles {
            h.thread().unpark();
        }
        for h in handles {
            if h.thread().id() != thread::current().id() {
                h.join().map_err(|_| "Background worker stopped")?;
            }
        }
        let mut member = self.0.member.lock().unwrap().take();
        let result = member
            .as_mut()
            .map(|m| m.refresh(self.n(), true))
            .transpose();
        for q in &self.0.t.nodes {
            q.lock().unwrap().conn = None;
        }
        self.0.t.close();
        self.0.handles.lock().unwrap().clear();
        self.0.fence.lock().unwrap().take();
        result?;
        Ok(())
    }
    pub fn flush(&self) -> Result<()> {
        self.check()?;
        self.0.auto.flush(false);
        Ok(())
    }
    pub fn assigned_shards(&self) -> Result<Vec<u8>> {
        self.check()?;
        let a = self.0.assignments.lock().unwrap();
        Ok(if a.1.is_some_and(|deadline| Instant::now() >= deadline) {
            vec![]
        } else {
            a.0.clone()
        })
    }
    pub fn refresh_assignment(&self) -> Result<Vec<u8>> {
        self.check()?;
        let mut worker = self.0.member.lock().unwrap();
        if let Some(member) = worker.as_mut() {
            let deadline = Instant::now() + Duration::from_millis(member.lease);
            let a = member.refresh(self.n(), false)?;
            *self.0.assignments.lock().unwrap() = (a, Some(deadline));
        }
        self.assigned_shards()
    }
    fn polling(&self, read: Option<u8>) -> Result<Vec<u8>> {
        self.poll_order(read, None)
    }
    fn poll_order(&self, read: Option<u8>, preferred_schedule: Option<bool>) -> Result<Vec<u8>> {
        let mut a = self.assigned_shards()?;
        if let Some(id) = read {
            if id as usize >= self.n() {
                return Err("Invalid read shard".into());
            }
            a.retain(|i| *i == id);
        }
        if a.len() > 1 {
            let turn = self.0.cursor.fetch_add(1, Ordering::Relaxed);
            let width = a.len();
            a.rotate_left(turn % width);
            if let Some(scheduled) = preferred_schedule {
                let hint = self.0.recent_write.swap(0, Ordering::Relaxed);
                // Every width + 1 reads keeps each shard in the regular rotation.
                if hint != 0 && (hint & 1 != 0) == scheduled && turn % (width + 1) != 0 {
                    let shard = ((hint >> 1) - 1) as u8;
                    if let Some(i) = a.iter().position(|&s| s == shard) {
                        a[..=i].rotate_right(1);
                    }
                }
            }
        }
        Ok(a)
    }
    pub fn new_event_ids(&self, n: usize) -> Result<Vec<Uuid>> {
        self.check()?;
        limit(n)?;
        let i = self.0.write.fetch_add(1, Ordering::Relaxed) % self.n();
        Ok((0..n).map(|_| router::new_id(i, self.n())).collect())
    }
    pub fn stats(&self) -> Result<Value> {
        let mut data = json!({});
        for i in 0..self.n() {
            let stats = self.node(i)?.stats()?;
            for (k, v) in stats.as_object().ok_or(INVALID)? {
                data[k] = json!(data[k].as_u64().unwrap_or(0) + v.as_u64().ok_or(INVALID)?);
            }
        }
        Ok(data)
    }
    pub fn set_retention(&self, target: Value, policy: Value) -> Result<()> {
        self.set_policy(target, policy)
    }
    pub fn get_retention(&self, target: Value) -> Result<Value> {
        self.policy(target)
    }
    pub fn maintain_retention(&self, max_pages: usize) -> Result<Value> {
        self.retention(max_pages, false)
    }
    pub fn read_archive_page(&self, wire: &[u8]) -> Result<RuntimeReply> {
        archive::read(wire)
    }
    pub fn publish_event(&self, lane: i64, event: Event<'_>, ttl_ms: Option<u64>) -> Result<bool> {
        self.0.auto.submit(self, lane, event, ttl_ms)
    }
    /// Check subscriptions in the write itself, outside automatic batches and cached offers.
    pub fn publish_event_with_required_groups(
        &self,
        lane: i64,
        event: Event<'_>,
        ttl_ms: Option<u64>,
        required_groups: &[&str],
    ) -> Result<bool> {
        if required_groups.is_empty() {
            return self.publish_event(lane, event, ttl_ms);
        }
        Ok(self.publish_events_with_required_groups(lane, &[event], ttl_ms, required_groups)? == 1)
    }
    fn direct(&self, lane: i64, event: Event<'_>, ttl_ms: Option<u64>) -> Result<bool> {
        let shard = owner(event.id, self.n());
        let mut q = self.node(shard)?;
        let added = match self.offer(&mut q, lane, event, ttl_ms)? {
            Some(added) => added,
            // Batcher::submit validated this single event before choosing a route.
            None => q.publish_mask(lane, &[event], ttl_ms, None, true, None)? == 1,
        };
        if added && self.n() > 1 {
            let hint = ((shard + 1) << 1) | usize::from(event.scheduled_at_ms.is_some());
            self.0.recent_write.store(hint, Ordering::Relaxed);
        }
        Ok(added)
    }
    pub fn publish_events(
        &self,
        lane: i64,
        events: &[Event<'_>],
        ttl_ms: Option<u64>,
    ) -> Result<usize> {
        self.publish_batch(lane, events, ttl_ms, None)
    }
    /// Check every required group on each shard during both preflight and publication.
    pub fn publish_events_with_required_groups(
        &self,
        lane: i64,
        events: &[Event<'_>],
        ttl_ms: Option<u64>,
        required_groups: &[&str],
    ) -> Result<usize> {
        if required_groups.is_empty() {
            return self.publish_events(lane, events, ttl_ms);
        }
        let required = publish::RequiredGroups::new(required_groups)?;
        self.publish_batch(lane, events, ttl_ms, Some(&required))
    }
    fn publish_batch(
        &self,
        lane: i64,
        events: &[Event<'_>],
        ttl_ms: Option<u64>,
        required: Option<&publish::RequiredGroups>,
    ) -> Result<usize> {
        limit(events.len())?;
        let _admission = self
            .0
            .auto
            .reserve(events.len(), events.iter().map(|e| e.payload.len()).sum())?;
        if ttl_ms.is_some_and(|n| n == 0 || n > MAX_MS) {
            return Err("Invalid TTL".into());
        }
        let i = if self.n() == 1 {
            0
        } else {
            owner(events[0].id, self.n())
        };
        if self.n() == 1 || events.iter().all(|e| owner(e.id, self.n()) == i) {
            return self
                .node(i)?
                .publish_mask(lane, events, ttl_ms, None, false, required);
        }
        let mut groups = vec![Vec::new(); self.n()];
        let mut size = 0usize;
        let mut seen = HashSet::with_capacity(events.len());
        let kind = events[0].kind;
        if !check_kind(kind) {
            return Err("Invalid batch or duplicate ID".into());
        }
        for &e in events {
            size += e.payload.len();
            if size > MAX_BATCH
                || e.payload.len() > self.0.auto.max_frame
                || e.scheduled_at_ms.is_some_and(|t| t.unsigned_abs() > MAX_MS)
                || (e.kind != kind && !check_kind(e.kind))
                || !seen.insert(e.id)
            {
                return Err("Invalid batch or duplicate ID".into());
            }
            groups[owner(e.id, self.n())].push(e);
        }
        for (i, b) in groups.iter().enumerate() {
            if !b.is_empty() {
                self.node(i)?.preflight(lane, b, ttl_ms, required)?;
            }
        }
        let mut total = 0;
        for (i, b) in groups.iter().enumerate() {
            if !b.is_empty() {
                total += self
                    .node(i)?
                    .publish_mask(lane, b, ttl_ms, None, true, required)?;
            }
        }
        Ok(total)
    }
    pub fn consume_event(
        &self,
        lane: i64,
        group: &str,
        scheduled: bool,
    ) -> Result<Option<Delivery>> {
        Ok(self.consume_events(lane, group, 1, scheduled)?.pop())
    }
    pub fn consume_events(
        &self,
        lane: i64,
        group: &str,
        limit: usize,
        scheduled: bool,
    ) -> Result<Vec<Delivery>> {
        self.consume_with(
            lane,
            group,
            limit,
            ReadOptions {
                scheduled,
                ..Default::default()
            },
        )
    }
    pub fn consume_with(
        &self,
        lane: i64,
        group: &str,
        limit: usize,
        read: ReadOptions<'_>,
    ) -> Result<Vec<Delivery>> {
        Ok(self.claim(lane, group, limit, read, false)?.0)
    }
    fn claim(
        &self,
        lane: i64,
        group: &str,
        n: usize,
        read: ReadOptions<'_>,
        timed: bool,
    ) -> Result<(Vec<Delivery>, i64)> {
        check_name(group)?;
        limit(n)?;
        let order = self.poll_order(
            read.read_shard,
            (n == 1 && !timed).then_some(read.scheduled),
        )?;
        self.claim_ordered(lane, group, n, read, timed, &order)
    }
    fn claim_ordered(
        &self,
        lane: i64,
        group: &str,
        n: usize,
        read: ReadOptions<'_>,
        timed: bool,
        order: &[u8],
    ) -> Result<(Vec<Delivery>, i64)> {
        for &id in order {
            let mut node = self.node(id as usize)?;
            let mut cold = false;
            if !timed && n == 1 && self.fast() {
                let (status, event) = self.compact_claim(&mut node, lane, &[group], read, "")?;
                if let Some((event, _)) = event {
                    return Ok((vec![event], 0));
                }
                if status == 0 {
                    continue;
                }
                // A publisher may open the compact route between this probe
                // and e:claim. Let the next poll read it without expanding it.
                cold = status == -1;
            }
            let (rows, clock) = if !cold && !timed && read.worker.is_none() {
                (node.consume_events(lane, group, n, read.scheduled)?, 0)
            } else {
                let mut p = json!({"lane":lane.to_string(),"name":group,"limit":n,"scheduled":read.scheduled,"seed":Uuid::new_v4(),"decode":true,"leaseClock":timed});
                if cold {
                    p["cold"] = json!(true);
                }
                if let Some(worker) = read.worker.or(node.options.worker.as_deref()) {
                    check_name(worker)?;
                    p["worker"] = json!(worker);
                }
                node.claim_with(p, timed, n)?
            };
            if !rows.is_empty() {
                return Ok((rows, clock));
            }
        }
        Ok((Vec::new(), 0))
    }
    fn settle(
        &self,
        lane: i64,
        group: &str,
        receipts: impl ExactSizeIterator<Item = Uuid>,
        action: Settlement<'_>,
    ) -> Result<usize> {
        limit(receipts.len())?;
        check_name(group)?;
        if matches!(action, Settlement::Fail(s) if s.is_empty() || s.len() > 2048 || s.contains('\0'))
        {
            return Err("Invalid reason".into());
        }
        let mut by = vec![Vec::new(); self.n()];
        for id in receipts {
            let i = id.as_bytes()[0] as usize % self.n();
            by[i].push(id);
        }
        // Validate repeated receipts on every shard before sending the first ACK.
        let mut prepared = Vec::new();
        for (i, ids) in by.into_iter().enumerate() {
            if !ids.is_empty() {
                prepared.push((i, read::tokens(&ids, |id| *id)?));
            }
        }
        let mut count = 0;
        for (i, ids) in prepared {
            let mut p = json!({"lane":lane.to_string(),"name":group,"ids":ids});
            let op = match action {
                Settlement::Ack => "e:ack",
                Settlement::Turn => {
                    p["turn"] = json!(true);
                    "e:ack"
                }
                Settlement::Fail(s) => {
                    p["reason"] = json!(s);
                    "e:fail"
                }
            };
            count += number(self.node(i)?.call(op, p, &[])?)?;
        }
        Ok(count)
    }
    pub fn ack_events(&self, lane: i64, group: &str, rows: &[Delivery]) -> Result<usize> {
        self.ack_deliveries(lane, group, rows, false)
    }
    fn ack_deliveries(
        &self,
        lane: i64,
        group: &str,
        rows: &[Delivery],
        turn: bool,
    ) -> Result<usize> {
        if self.n() == 1 {
            return self.node(0)?.ack_deliveries(lane, group, rows, turn);
        }
        if let Some(first) = rows.first() {
            let i = first.receipt.as_bytes()[0] as usize % self.n();
            if rows
                .iter()
                .all(|r| r.receipt.as_bytes()[0] as usize % self.n() == i)
            {
                return self.node(i)?.ack_deliveries(lane, group, rows, turn);
            }
        }
        let action = if turn {
            Settlement::Turn
        } else {
            Settlement::Ack
        };
        self.settle(lane, group, rows.iter().map(|r| r.receipt), action)
    }
    pub fn fail_events(
        &self,
        lane: i64,
        group: &str,
        rows: &[Delivery],
        reason: &str,
    ) -> Result<usize> {
        self.settle(
            lane,
            group,
            rows.iter().map(|r| r.receipt),
            Settlement::Fail(reason),
        )
    }
    fn dead(&self, lane: i64, group: &str, n: usize) -> Result<Vec<DeadLetter>> {
        limit(n)?;
        let mut all = Vec::new();
        for i in 0..self.n() {
            all.extend(self.node(i)?.dead_letters(lane, group, n)?);
            all.sort_by_key(|v| std::cmp::Reverse(v.failed_at_ms));
            all.truncate(n);
        }
        Ok(all)
    }
    fn call(&self, op: &str, args: Value) -> Result<Value> {
        Ok(self.invoke(op, args, &[])?.value)
    }
    pub fn invoke(&self, op: &str, args: Value, tail: &[u8]) -> Result<RuntimeReply> {
        self.check()?;
        if !args.is_array() || tail.len() > MAX_BATCH {
            return Err("Invalid arguments".into());
        }
        self.dispatch(op, args, tail)
    }
}
mod commands;
mod handlers;
pub use handlers::{AdaptiveWorkers, DeliveryState, WorkerPool};
fn text(v: &Value) -> Result<&str> {
    v.as_str().ok_or_else(|| INVALID.into())
}
fn lane(v: &Value) -> Result<i64> {
    if let Some(n) = v.as_i64() {
        return Ok(n);
    }
    Ok(v.as_str()
        .or(v["$i"].as_str())
        .ok_or("Invalid lane")?
        .parse()?)
}
fn ms(v: &Value) -> Result<i64> {
    v.as_i64()
        .or(v["$d"].as_i64())
        .ok_or_else(|| "Invalid timestamp".into())
}
fn date(v: Option<i64>) -> Value {
    v.map_or(Value::Null, |d| json!({"$d":d}))
}
fn list(v: &Value) -> Result<&[Value]> {
    Ok(v.as_array().ok_or("Expected an array")?)
}
fn json_reply(v: Reply) -> Result<Value> {
    match v {
        Reply::Nil => Ok(Value::Null),
        Reply::Int(n) => Ok(json!(n)),
        Reply::BulkString(b) => Ok(serde_json::from_slice(&b)?),
        _ => Err(INVALID.into()),
    }
}
fn marker(data: &mut Vec<u8>, payload: &[u8]) -> Result<Value> {
    let start = data.len();
    if start + payload.len() > 128 << 20 {
        return Err("Response exceeds 128 MiB".into());
    }
    data.extend_from_slice(payload);
    Ok(json!({"$o":start,"$b":payload.len()}))
}
fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
#[cfg(test)]
mod persist_tests;
mod s3;
mod single;
#[cfg(test)]
mod tests;
