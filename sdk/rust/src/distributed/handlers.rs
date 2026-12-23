use super::*;
use std::{
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{
        atomic::{AtomicBool, Ordering},
        Condvar, Mutex,
    },
    thread,
    time::Instant,
};

/// One live adaptive controller. Samples use Node's WorkerSample fields.
pub struct AdaptiveWorkers {
    queue: DistributedQueue,
    handle: Value,
    concurrency: usize,
}
impl AdaptiveWorkers {
    pub fn concurrency(&self) -> usize {
        self.concurrency
    }
    pub fn update(&mut self, sample: Value) -> Result<usize> {
        let width = self
            .queue
            .call("sampleWorkers", json!([self.handle, sample]))?;
        self.concurrency = index(&width)?;
        Ok(self.concurrency)
    }
}
impl Drop for AdaptiveWorkers {
    fn drop(&mut self) {
        if let Some(token) = self.handle["$handle"].as_str() {
            let _ = self.queue.release(&[token]);
        }
    }
}

impl DistributedQueue {
    pub fn adaptive_workers(&self, options: Value) -> Result<AdaptiveWorkers> {
        let handle = self.call("adaptiveWorkers", json!([options]))?;
        let concurrency = index(&handle["concurrency"])?;
        Ok(AdaptiveWorkers {
            queue: self.clone(),
            handle,
            concurrency,
        })
    }

    /// Run a page locally. Never start a handler after its lease expires.
    pub fn process_events(
        &self,
        lane: i64,
        group: &str,
        limit: usize,
        options: ReadOptions<'_>,
        handler: impl FnMut(&Delivery) -> Result<()>,
    ) -> Result<usize> {
        let started = Instant::now();
        let (rows, clock) = self.claim(lane, group, limit, options, true)?;
        self.process_page(lane, group, &rows, clock, started, handler)?;
        Ok(rows.len())
    }
    fn process_page(
        &self,
        lane: i64,
        group: &str,
        rows: &[Delivery],
        clock: i64,
        started: Instant,
        mut handler: impl FnMut(&Delivery) -> Result<()>,
    ) -> Result<()> {
        let mut ok = Vec::with_capacity(rows.len());
        let mut failed = Vec::new();
        // Most failures share the first reason. Name only the receipts that differ.
        let mut first = String::new();
        let mut reasons = HashMap::new();
        let mut error = None;
        let ack = |ids: &mut Vec<Uuid>| -> Result<()> {
            if !ids.is_empty()
                && self.settle(lane, group, ids.iter().copied(), Settlement::Ack)? != ids.len()
            {
                return Err("One or more ACKs were rejected".into());
            }
            ids.clear();
            Ok(())
        };
        let mut earliest = i64::MAX;
        for row in rows {
            let now = || clock + started.elapsed().as_millis() as i64;
            if earliest.saturating_sub(now()) <= 10 {
                ack(&mut ok)?;
                earliest = i64::MAX;
            }
            if now() >= row.ack_due_at_ms {
                error.get_or_insert_with(|| "ACK deadline passed before handler".into());
                continue;
            }
            match handler(row) {
                Ok(()) => {
                    ok.push(row.receipt);
                    earliest = earliest.min(row.ack_due_at_ms);
                }
                Err(e) => {
                    let reason = failure_reason(&*e);
                    if failed.is_empty() {
                        first = reason;
                    } else if reason != first {
                        reasons.insert(row.receipt, reason);
                    }
                    failed.push(row.receipt);
                    error.get_or_insert(e);
                }
            }
        }
        let acked = ack(&mut ok);
        let n = failed.len();
        if n > 0
            && self.settle(
                lane,
                group,
                failed.into_iter(),
                Settlement::Failures(&first, &reasons),
            )? != n
        {
            return Err("One or more failures were rejected".into());
        }
        acked?;
        if let Some(cause) = error {
            return Err(cause);
        }
        Ok(())
    }

    /// Poll until cancellation and join all active handlers. Errors go to `on_idle_error`.
    pub fn run_event_workers(
        &self,
        lane: i64,
        group: &str,
        limit: usize,
        read: ReadOptions<'_>,
        stop: &AtomicBool,
        handler: impl Fn(&Delivery) -> Result<()> + Sync,
    ) -> Result<()> {
        self.run_pool(
            lane,
            group,
            WorkerPool {
                read,
                limit,
                ..Default::default()
            },
            stop,
            handler,
        )
    }
    /// Errors of handlers, settlements and connections go to `pool.on_error`, and polling goes on.
    pub fn run_pool(
        &self,
        lane: i64,
        group: &str,
        pool: WorkerPool<'_>,
        stop: &AtomicBool,
        handler: impl Fn(&Delivery) -> Result<()> + Sync,
    ) -> Result<()> {
        if !(1..=16).contains(&pool.max) || pool.idle.is_zero() {
            return Err("Invalid pool bounds".into());
        }
        check_name(group)?;
        super::limit(pool.limit)?;
        // Invalid options would fail every poll.
        if let Some(worker) = pool.read.worker {
            check_name(worker)?;
        }
        if pool.max_in_flight == Some(0)
            || pool.read.max_cost == Some(0)
            || pool.read.max_cost.is_some() && !pool.read.fair
            || pool.read.read_shard.is_some_and(|i| i as usize >= self.n())
        {
            return Err("Invalid pool options".into());
        }
        let seats = pool.max_in_flight.map(Seats::new);
        let handler = |row: &Delivery| {
            catch_unwind(AssertUnwindSafe(|| handler(row)))
                .unwrap_or_else(|_| Err("Handler panicked".into()))
        };
        let poll = |seat: &mut Option<Seat>, started| -> Result<(usize, Result<()>)> {
            let limit = seat.as_ref().map_or(pool.limit, |seat| seat.held);
            let (rows, clock) = self.claim(lane, group, limit, pool.read, true)?;
            if let Some(seat) = seat {
                seat.keep(rows.len());
            }
            let result = self.process_page(lane, group, &rows, clock, started, handler);
            Ok((rows.len(), result))
        };
        let fail = |error: Box<dyn std::error::Error + Send + Sync>| match pool.on_error {
            _ if self.0.closed.load(Ordering::Acquire) => Err(error),
            Some(on_error) => on_error(&*error),
            None => {
                self.report(&*error);
                Ok(())
            }
        };
        let mut controller=self.adaptive_workers(json!({"max":pool.max,"min":pool.min,"initial":pool.min,"targetLatencyMs":pool.target_latency_ms}))?;
        let width = std::sync::atomic::AtomicUsize::new(controller.concurrency());
        let halted = AtomicBool::new(false);
        let done = || stop.load(Ordering::Acquire) || halted.load(Ordering::Acquire);
        let stats = std::sync::Mutex::new([0u64; 4]);
        let cap = pool.max_idle.max(pool.idle);
        let worker = |i| {
            let mut wait = pool.idle;
            while !done() {
                if i >= width.load(Ordering::Relaxed) {
                    thread::park_timeout(Duration::from_secs(1));
                    continue;
                }
                let mut seat = None;
                if let Some(seats) = &seats {
                    seat = seats.take(pool.limit);
                    if seat.is_none() {
                        continue;
                    }
                }
                let t = Instant::now();
                let (n, result) = poll(&mut seat, t).unwrap_or_else(|error| (0, Err(error)));
                drop(seat);
                if let Err(error) = result.or_else(&fail) {
                    halted.store(true, Ordering::Release);
                    return Err(error);
                }
                {
                    let mut counters = stats.lock().unwrap();
                    counters[0] += 1;
                    if n != 0 {
                        counters[1] += 1;
                        counters[2] += n as u64;
                        counters[3] += t.elapsed().as_micros() as u64;
                    }
                }
                if n == 0 {
                    thread::park_timeout(wait);
                    wait = (wait * 2).min(cap);
                } else {
                    wait = pool.idle;
                }
            }
            Ok(())
        };
        thread::scope(|scope| -> Result<()> {
            let threads: Vec<_> = (0..pool.max)
                .map(|i| {
                    let work = &worker;
                    scope.spawn(move || work(i))
                })
                .collect();
            let mut t = Instant::now();
            while !done() {
                thread::sleep(Duration::from_millis(20));
                if threads.iter().any(|t| t.is_finished()) {
                    halted.store(true, Ordering::Release);
                    break;
                }
                if t.elapsed() < Duration::from_secs(1) {
                    continue;
                }
                let [polls, hits, total, micros] = std::mem::take(&mut *stats.lock().unwrap());
                let sample = json!({"elapsedMs":t.elapsed().as_secs_f64()*1000.0,"completed":total,"hitRatio":hits as f64/polls.max(1) as f64,"meanLatencyMs":micros as f64/1000.0/hits.max(1) as f64});
                t = Instant::now();
                match controller.update(sample) {
                    Ok(next) => {
                        let old = width.swap(next, Ordering::Relaxed);
                        for handle in threads.iter().take(next).skip(old) {
                            handle.thread().unpark();
                        }
                    }
                    Err(e) => {
                        halted.store(true, Ordering::Release);
                        for handle in &threads {
                            handle.thread().unpark();
                        }
                        return Err(e);
                    }
                }
            }
            for handle in &threads {
                handle.thread().unpark();
            }
            for handle in threads {
                handle.join().map_err(|_| "Worker panicked")??;
            }
            Ok(())
        })
    }
}

pub struct WorkerPool<'a> {
    pub read: ReadOptions<'a>,
    pub min: usize,
    pub max: usize,
    pub limit: usize,
    /// Empty polls wait `idle`, doubling up to `max_idle` until a poll finds work.
    pub idle: Duration,
    pub max_idle: Duration,
    pub target_latency_ms: u32,
    /// Bounds the deliveries that the whole pool holds.
    pub max_in_flight: Option<usize>,
    /// Receives each error. Return one to stop the pool. `None` reports to `on_idle_error`.
    pub on_error: Option<&'a PoolErrorHandler<'a>>,
}
pub type PoolErrorHandler<'a> =
    dyn Fn(&(dyn std::error::Error + Send + Sync + 'static)) -> Result<()> + Sync + 'a;

/// Deliveries that a pool may still claim.
struct Seats {
    free: Mutex<usize>,
    freed: Condvar,
}
/// Seats reserved before a claim. Dropping them gives them back.
struct Seat<'a> {
    seats: &'a Seats,
    held: usize,
}
impl Seats {
    fn new(free: usize) -> Self {
        Self {
            free: Mutex::new(free),
            freed: Condvar::new(),
        }
    }
    /// None after a short wait, so that a worker can notice a stop.
    fn take(&self, limit: usize) -> Option<Seat<'_>> {
        let free = self.free.lock().unwrap();
        let (mut free, _) = self
            .freed
            .wait_timeout_while(free, Duration::from_millis(100), |free| *free == 0)
            .unwrap();
        let held = limit.min(*free);
        *free -= held;
        (held > 0).then_some(Seat { seats: self, held })
    }
}
impl Seat<'_> {
    fn keep(&mut self, count: usize) {
        if count < self.held {
            *self.seats.free.lock().unwrap() += self.held - count;
            self.held = count;
            self.seats.freed.notify_all();
        }
    }
}
impl Drop for Seat<'_> {
    fn drop(&mut self) {
        self.keep(0);
    }
}
impl Default for WorkerPool<'_> {
    fn default() -> Self {
        Self {
            read: ReadOptions::default(),
            min: 1,
            max: 16,
            limit: 64,
            idle: Duration::from_millis(10),
            max_idle: Duration::from_secs(1),
            target_latency_ms: 25,
            max_in_flight: None,
            on_error: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryState {
    Reserved,
    Pending,
    Completed,
}

impl DistributedQueue {
    pub fn delivery_key(
        &self,
        lane: i64,
        group: &str,
        destination: &str,
        id: Uuid,
    ) -> Result<String> {
        Ok(serde_json::from_value(self.call(
            "deliveryKey",
            json!([lane.to_string(), group, destination, id]),
        )?)?)
    }
    pub fn reserve_delivery(&self, key: &str) -> Result<DeliveryState> {
        match self.call("reserveDelivery", json!([key]))?.as_str() {
            Some("reserved") => Ok(DeliveryState::Reserved),
            Some("pending") => Ok(DeliveryState::Pending),
            Some("completed") => Ok(DeliveryState::Completed),
            _ => Err(INVALID.into()),
        }
    }
    pub fn complete_delivery(&self, key: &str) -> Result<()> {
        self.call("completeDelivery", json!([key]))?;
        Ok(())
    }
    /// Use a stable destination. Reconcile a pending delivery before redriving.
    pub fn deliver(
        &self,
        lane: i64,
        group: &str,
        destination: &str,
        event: &Delivery,
        fenced: bool,
        send: impl FnOnce(&Delivery, &str) -> Result<()>,
    ) -> Result<()> {
        let deadline = || -> Result<()> {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis();
            if event.ack_due_at_ms as i128 <= now as i128 {
                return Err("Delivery lease expired".into());
            }
            Ok(())
        };
        deadline()?;
        let key = self.delivery_key(lane, group, destination, event.id)?;
        if fenced {
            match self.reserve_delivery(&key)? {
                DeliveryState::Completed => return Ok(()),
                DeliveryState::Pending => {
                    return Err("Previous send unresolved; reconcile before redrive".into())
                }
                DeliveryState::Reserved => {}
            }
        }
        deadline()?;
        send(event, &key)?;
        if fenced {
            self.complete_delivery(&key)?;
        }
        Ok(())
    }

    pub fn buffered_enqueue(&self, buffer: &Value, id: Uuid, payload: &[u8]) -> Result<bool> {
        let reply =
            self.buffered_call(buffer, "enqueue", json!([id,{"$b":payload.len()}]), payload)?;
        reply.value.as_bool().ok_or_else(|| INVALID.into())
    }
    pub fn process_buffered(
        &self,
        buffer: &Value,
        mut handler: impl FnMut(Uuid, Bytes) -> Result<()>,
    ) -> Result<usize> {
        let started = Instant::now();
        let reply = self.buffered_call(buffer, "claim", json!([]), &[])?;
        if reply.value.is_null() {
            return Ok(0);
        }
        let block = &reply.value["block"];
        let token = block["$handle"].as_str().ok_or(INVALID)?;
        let count = index(&block["count"])?;
        let deadline = block["ackDueAt"]["$d"].as_i64().ok_or(INVALID)?;
        let clock = reply.value["clockMs"].as_i64().ok_or(INVALID)?;
        let mut failures: Vec<(usize, String)> = Vec::new();
        let mut error = None;
        for i in 0..count {
            let id = Uuid::parse_str(block["eventIds"][i].as_str().ok_or(INVALID)?)?;
            let payload = reply.bytes(&block["payloads"][i])?;
            if clock + started.elapsed().as_millis() as i64 >= deadline {
                let mut failures = failures.into_iter().peekable();
                for j in 0..i {
                    if let Some((_, reason)) = failures.next_if(|(item, _)| *item == j) {
                        self.fail_item(block, j, &reason)?;
                    } else {
                        self.ack_item(block, j)?;
                    }
                }
                self.release(&[token])?;
                return Err("Buffered handler deadline passed".into());
            }
            if let Err(e) = handler(id, payload) {
                failures.push((i, failure_reason(&*e)));
                error.get_or_insert(e);
            }
        }
        let result =
            self.buffered_call(buffer, "settle", json!([{"$handle":token},failures]), &[])?;
        if result.value != true {
            return Err("Buffered settlement rejected".into());
        }
        if let Some(e) = error {
            return Err(e);
        }
        Ok(count)
    }
}

fn failure_reason(error: &dyn std::error::Error) -> String {
    let mut reason: String = error
        .to_string()
        .trim()
        .chars()
        .filter(|c| *c != '\0')
        .take(512)
        .collect();
    if reason.trim().is_empty() {
        reason = "Event handler failed".into();
    }
    reason
}
impl DistributedQueue {
    pub(super) fn workers(&self, op: &str, a: &Value) -> Result<Value> {
        if op == "workerShards" {
            let start = index(&a[0])?;
            let n = index(&a[1])?;
            if n > 16 || start >= n {
                return Err("Invalid worker index".into());
            }
            return Ok(json!((start..16).step_by(n).collect::<Vec<_>>()));
        }
        if op == "workersForCapacity" {
            let cap = a[0].as_f64().ok_or(INVALID)?;
            let factor = a[1].as_f64().unwrap_or(1.);
            let min = a[2].as_u64().unwrap_or(1);
            let max = a[3].as_u64().unwrap_or(16);
            if cap < 0. || factor <= 0. || min == 0 || min > max || max > 16 {
                return Err("Invalid capacity".into());
            }
            return Ok(json!(((cap * factor) as u64).clamp(min, max)));
        }
        if op == "adaptiveWorkers" {
            let o = &a[0];
            let min = o["min"].as_u64().unwrap_or(1);
            let max = o["max"].as_u64().unwrap_or(16);
            let width = o["initial"].as_u64().unwrap_or(min);
            let target = o["targetLatencyMs"].as_f64().unwrap_or(25.);
            let factor = o["workersPerUnit"].as_f64().unwrap_or(1.);
            if min == 0 || width < min || max < width || max > 16 || target <= 0. || factor <= 0. {
                return Err("Invalid worker options".into());
            }
            let token=self.handle(json!({"min":min,"max":max,"limit":max,"ceiling":max,"width":width,"target":target,"factor":factor}))?;
            return Ok(json!({"$handle":token,"concurrency":width}));
        }
        let mut handles = self.0.handles.lock().unwrap();
        let state = handles.get_mut(text(&a[0]["$handle"])?).ok_or(INVALID)?;
        let width = index(&state["width"])?;
        let min = index(&state["min"])?;
        let max = index(&state["max"])?;
        let sample = &a[1];
        let t = sample["elapsedMs"].as_f64().ok_or(INVALID)?;
        let n = index(&sample["completed"])?;
        let hit = sample["hitRatio"].as_f64().ok_or(INVALID)?;
        let latency = sample["meanLatencyMs"].as_f64().ok_or(INVALID)?;
        if t <= 0. || !(0.0..=1.0).contains(&hit) || latency < 0. {
            return Err("Invalid worker sample".into());
        }
        let resize = |s: &mut Value, v: usize| {
            for k in ["busy", "idle", "slow"] {
                s[k] = json!(0)
            }
            s["width"] = json!(v);
            s["settle"] = json!(true);
            s["probe"] = Value::Null;
            json!(v)
        };
        if let Some(cap) = sample["capacity"].as_f64() {
            if cap < 0. {
                return Err("Invalid capacity".into());
            }
            let n = ((cap * state["factor"].as_f64().ok_or(INVALID)?) as usize).clamp(min, max);
            if n != index(&state["limit"])? {
                state["limit"] = json!(n);
                state["ceiling"] = json!(n);
                state["probe"] = Value::Null;
                state["busy"] = json!(0);
                if n < width {
                    return Ok(resize(state, n));
                }
            }
        }
        if state["settle"] == true {
            state["settle"] = json!(false);
            return Ok(json!(width));
        }
        let target = state["target"].as_f64().ok_or(INVALID)?;
        let rate = n as f64 * 1000. / t;
        let backlog = sample.get("backlog").map(index).transpose()?;
        let busy = n > 0 && backlog.map_or(hit >= 0.7, |x| x > width);
        let idle = backlog.map_or(hit < 0.1, |x| x == 0 && hit < 0.4);
        for (k, active) in [("idle", idle), ("slow", latency > target * 1.25)] {
            state[k] = json!(if active {
                state[k].as_u64().unwrap_or(0) + 1
            } else {
                0
            });
        }
        if index(&state["idle"])? >= 3 {
            state["ceiling"] = state["limit"].clone();
            return Ok(resize(state, min.max(width / 2)));
        }
        if index(&state["slow"])? >= 2 && width > min {
            state["ceiling"] = json!(width - 1);
            return Ok(resize(state, min.max(width * 3 / 4)));
        }
        if busy && !state["probe"].is_null() {
            let p = &mut state["probe"];
            if let Some(last) = p["rate"].as_f64() {
                let from = index(&p["from"])?;
                let base = p["baseline"].as_f64().ok_or(INVALID)?;
                *p = Value::Null;
                if (last + rate) / 2. < base * 1.05 {
                    state["ceiling"] = json!(from);
                    return Ok(resize(state, from));
                }
            } else {
                p["rate"] = json!(rate);
            }
            return Ok(json!(width));
        }
        if !busy {
            state["probe"] = Value::Null;
        }
        state["busy"] = json!(if busy && latency <= target {
            state["busy"].as_u64().unwrap_or(0) + 1
        } else {
            0
        });
        let ceiling = index(&state["ceiling"])?;
        if index(&state["busy"])? >= 2 && width < ceiling {
            let next = resize(state, ceiling.min(width + width.div_ceil(2)));
            state["probe"] = json!({"from":width,"baseline":rate});
            return Ok(next);
        }
        Ok(json!(width))
    }
}
