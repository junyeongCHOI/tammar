use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use sha2::Sha256;
use std::collections::HashMap;

pub(super) fn sign(lane: &str, e: &Event) -> [u8; 32] {
    sign_body(&sign_header(lane, &e.stored_kind()), e)
}
// Fields are joined by |, so a | in a fair key becomes a control character, which no key can contain.
fn sign_header(lane: &str, kind: &str) -> Sha256 {
    let mut h = Sha256::new();
    h.update(lane);
    h.update(b"|");
    for (i, part) in kind.split('|').enumerate() {
        if i > 0 {
            h.update(b"\x1f");
        }
        h.update(part);
    }
    h.update(b"|");
    h
}
fn sign_body(header: &Sha256, e: &Event) -> [u8; 32] {
    let mut h = header.clone();
    if let Some(t) = e.scheduled_at_ms {
        if t < 0 {
            h.update(b"-");
        }
        h.update(decimal(t.unsigned_abs(), &mut [0; 20]));
    } else {
        h.update(b"false")
    }
    h.update(b"|");
    h.update(e.payload);
    h.finalize().into()
}
fn time(at: Option<i64>) -> Value {
    at.map_or(Value::Bool(false), Value::from)
}

fn lifetime(ms: Option<u64>) -> Value {
    ms.map_or(Value::Bool(false), Value::from)
}

fn ids(events: &[Event]) -> Vec<u8> {
    let mut ids = Vec::with_capacity(events.len() * 16);
    for e in events {
        ids.extend_from_slice(e.id.as_bytes());
    }
    ids
}

/// Whether an ID was refused because it exists with other contents. Nothing was written.
pub(super) fn conflicting(error: &(dyn std::error::Error + Send + Sync + 'static)) -> bool {
    match error.downcast_ref::<redis::RedisError>() {
        Some(error) => error.detail() == Some("conflicting event ID"),
        None => error.to_string() == CONFLICT,
    }
}
/// Whether one event made Valkey refuse a command of several. Nothing was written.
pub(super) fn refused(error: &(dyn std::error::Error + Send + Sync + 'static)) -> bool {
    let detail = error
        .downcast_ref::<redis::RedisError>()
        .and_then(|error| error.detail());
    conflicting(error)
        || matches!(
            detail,
            Some(
                "no subscriber for event type"
                    | "required consumer group missing or not subscribed"
            )
        )
}
const CONFLICT: &str = "Conflicting event ID";

/// Event types in one packed command.
const MAX_ROUTES: usize = 32;

enum Packed {
    Stored,
    Replayed,
    /// No command was sent.
    Unfit,
    /// Valkey stored nothing. Some events may exist, or they need individual handling.
    Refused,
}

enum Bodies {
    Validate,
    Encode,
    Prepared(Option<Vec<u8>>),
}

// Keep publication checks separate from Event, signatures and stored payloads.
// Only JSON callers can supply different requirements for each event.
#[derive(Default)]
pub(super) struct RequiredGroups<'a> {
    common: &'a [&'a str],
    by_id: HashMap<Uuid, Vec<&'a str>>,
}

impl<'a> RequiredGroups<'a> {
    pub(super) fn new(common: &'a [&'a str]) -> Result<Self> {
        for name in common {
            check_name(name)?;
        }
        Ok(Self {
            common,
            by_id: HashMap::new(),
        })
    }

    /// Checked names, if there are any.
    pub(super) fn common(names: &'a [&'a str]) -> Option<Self> {
        (!names.is_empty()).then(|| Self {
            common: names,
            by_id: HashMap::new(),
        })
    }

    pub(super) fn insert(&mut self, id: Uuid, names: Vec<&'a str>) -> Result<()> {
        for name in &names {
            check_name(name)?;
        }
        self.by_id.insert(id, names);
        Ok(())
    }

    /// Everything that a frame of these events needs. They have the same lane and type.
    fn shared(&self, events: &[Event]) -> Vec<&'a str> {
        let mut names = self.common.to_vec();
        if !self.by_id.is_empty() {
            for event in events {
                if let Some(required) = self.by_id.get(&event.id) {
                    names.extend_from_slice(required);
                }
            }
            names.sort_unstable();
            names.dedup();
        }
        names
    }

    fn individual(&self, meta: &mut Value, events: &[Event]) {
        if !self.common.is_empty() {
            meta["requiredGroups"] = json!(self.common);
        }
        if !self.by_id.is_empty() {
            for (i, e) in events.iter().enumerate() {
                if let Some(names) = self.by_id.get(&e.id) {
                    // Slot 8 remains available for immutable frame verification.
                    meta["items"][i].as_array_mut().unwrap().push(json!(names));
                }
            }
        }
    }
}

/// Order the events so that each type is contiguous, with its immediate events first. Schedules
/// that fill several frames follow in due-time order, so that a claim never reads far ahead.
fn arrange<'s, 'e>(events: &'s [Event<'e>]) -> Cow<'s, [Event<'e>]> {
    if events.is_sorted_by(|a, b| a.kind == b.kind && a.scheduled_at_ms <= b.scheduled_at_ms) {
        return events.into();
    }
    let mut kinds = HashMap::new();
    // The number of schedules of each type, the last one, and whether they are in order.
    let mut schedules = Vec::new();
    let mut last = ("", 0);
    let mut keys: Vec<_> = events
        .iter()
        .map(|e| {
            if e.kind != last.0 || schedules.is_empty() {
                last = (e.kind, *kinds.entry(e.kind).or_insert(schedules.len()));
                schedules.resize(kinds.len(), (0, i64::MIN, true));
            }
            if let Some(at) = e.scheduled_at_ms {
                let (count, newest, ordered) = &mut schedules[last.1];
                *count += 1;
                *ordered &= at >= *newest;
                *newest = at;
            }
            (last.1, e.scheduled_at_ms)
        })
        .collect();
    for (kind, at) in &mut keys {
        // A single frame ranks its own schedule.
        let (count, _, ordered) = schedules[*kind];
        if count <= 64 || ordered {
            *at = at.map(|_| 0);
        }
    }
    if keys.is_sorted() {
        return events.into();
    }
    let mut order: Vec<_> = (0..events.len()).collect();
    order.sort_by_key(|&i| keys[i]);
    order.into_iter().map(|i| events[i]).collect()
}

/// Whether some events have a fair key or size. Those keep records of their own.
fn keyed(events: &[Event]) -> bool {
    events.iter().any(Event::sized)
}

type Customer<'a> = (&'a str, Option<&'a str>, Option<i64>);
fn customer<'a>(e: &Event<'a>) -> Customer<'a> {
    (e.kind, e.fair_key, e.scheduled_at_ms)
}

/// Put events of one customer, type and due time next to each other, if any two can share a frame.
fn by_customer<'e>(events: &[Event<'e>]) -> Option<Vec<Event<'e>>> {
    if events.len() < 2 || events.iter().any(|e| e.fair_key.is_none()) {
        return None;
    }
    let mut found = HashMap::new();
    let mut groups: Vec<Vec<Event<'e>>> = Vec::new();
    for e in events {
        let group = *found.entry(customer(e)).or_insert(groups.len());
        if group == groups.len() {
            groups.push(Vec::new());
        }
        groups[group].push(*e);
    }
    (groups.len() < events.len()).then(|| groups.concat())
}

pub(super) fn select<'a>(events: &[Event<'a>], mask: &[bool]) -> Vec<Event<'a>> {
    let rows = events.iter().zip(mask);
    rows.filter_map(|(e, &keep)| keep.then_some(*e)).collect()
}

/// Cut events into frames. A payload too large to share a frame declines all of them.
fn cut<'s, 'e>(mut events: &'s [Event<'e>], frames: &mut Vec<&'s [Event<'e>]>) -> bool {
    while !events.is_empty() {
        let mut count = if events.len() == 65 {
            63
        } else {
            events.len().min(64)
        };
        let mut size = 20;
        for (i, e) in events[..count].iter().enumerate() {
            size += 4 + e.payload.len();
            if size > MAX_FRAME {
                count = i;
                break;
            }
        }
        if count == 0 {
            return false;
        }
        let (frame, rest) = events.split_at(count);
        frames.push(frame);
        events = rest;
    }
    true
}

/// One type of a packed batch: its lane, type, first due time and the frames where its immediate
/// and scheduled events end.
fn route(
    lane: &str,
    events: &[Event],
    ends: (usize, usize),
    required: Option<&RequiredGroups>,
) -> Value {
    let first = events[0];
    let mut route = json!([
        lane,
        first.kind,
        time(first.scheduled_at_ms),
        ends.0,
        ends.1
    ]);
    let names = required.map_or(Vec::new(), |checks| checks.shared(events));
    if !names.is_empty() {
        route.as_array_mut().unwrap().push(json!(names));
    }
    route
}

impl Queue {
    pub fn publish_event(
        &mut self,
        lane: i64,
        event: Event<'_>,
        ttl_ms: Option<u64>,
    ) -> Result<bool> {
        Ok(self.publish_events(lane, &[event], ttl_ms)? == 1)
    }
    /// Returns the number of new events. Conflicting IDs reject the entire batch.
    pub fn publish_events(
        &mut self,
        lane: i64,
        events: &[Event],
        ttl_ms: Option<u64>,
    ) -> Result<usize> {
        self.publish_checked(lane, events, ttl_ms, None)
    }
    /// Require every named group to be subscribed to this event at publication.
    pub fn publish_event_with_required_groups(
        &mut self,
        lane: i64,
        event: Event<'_>,
        ttl_ms: Option<u64>,
        required_groups: &[&str],
    ) -> Result<bool> {
        Ok(self.publish_events_with_required_groups(lane, &[event], ttl_ms, required_groups)? == 1)
    }
    /// Require each named group to match every event. Other subscribers still receive deliveries.
    pub fn publish_events_with_required_groups(
        &mut self,
        lane: i64,
        events: &[Event],
        ttl_ms: Option<u64>,
        required_groups: &[&str],
    ) -> Result<usize> {
        if required_groups.is_empty() {
            return self.publish_events(lane, events, ttl_ms);
        }
        let required = RequiredGroups::new(required_groups)?;
        self.publish_checked(lane, events, ttl_ms, Some(&required))
    }
    pub(super) fn publish_checked(
        &mut self,
        lane: i64,
        events: &[Event],
        ttl_ms: Option<u64>,
        required: Option<&RequiredGroups>,
    ) -> Result<usize> {
        limit(events.len())?;
        if ttl_ms.is_some_and(|t| t == 0 || t > MAX_MS) {
            return Err("Invalid TTL".into());
        }
        let several = events.len() > 1;
        let mut seen = HashSet::with_capacity(if several { events.len() } else { 0 });
        let mut total = 0;
        for (i, e) in events.iter().enumerate() {
            if (i == 0 || e.kind != events[0].kind) && !check_kind(e.kind) {
                return Err("Invalid event type".into());
            }
            if several && !seen.insert(e.id) {
                return Err("Duplicate event ID in batch".into());
            }
            if e.scheduled_at_ms.is_some_and(|t| t.unsigned_abs() > MAX_MS)
                || e.payload.len() > self.codec.max
            {
                return Err("Invalid time or payload size".into());
            }
            if !e.check_fair() {
                return Err("Invalid fair key or cost".into());
            }
            total += e.payload.len();
            if total > MAX_BATCH {
                return Err("Batch exceeds 64 MiB".into());
            }
        }
        let fresh = self.publish_valid(lane, events, ttl_ms, required)?;
        Ok(fresh.into_iter().filter(|&new| new).count())
    }
    /// The caller validated the events. Returns which ones are new.
    pub(super) fn publish_valid(
        &mut self,
        lane: i64,
        events: &[Event],
        ttl_ms: Option<u64>,
        required: Option<&RequiredGroups>,
    ) -> Result<Vec<bool>> {
        self.store(&lane.to_string(), events, &lifetime(ttl_ms), required)
    }
    /// Store the events that do not exist yet and report which ones those were.
    fn store(
        &mut self,
        lane: &str,
        events: &[Event],
        ttl: &Value,
        required: Option<&RequiredGroups>,
    ) -> Result<Vec<bool>> {
        let customers = if self.pack && !self.strict_fair {
            by_customer(events)
        } else {
            None
        };
        if customers.is_some()
            || self.pack && (events.len() > 1 || self.fanout) && !keyed(events)
        {
            let sent = match &customers {
                Some(events) => self.bundled(lane, events, ttl, required, false)?,
                None => self.packed(lane, &arrange(events), ttl, required)?,
            };
            match sent {
                Packed::Stored => return Ok(vec![true; events.len()]),
                Packed::Replayed => return Ok(vec![false; events.len()]),
                Packed::Refused if events.len() > 1 => {
                    let mut fresh =
                        self.individual(lane, events, ttl, Bodies::Validate, required)?;
                    let rows = select(events, &fresh);
                    if rows.is_empty() {
                        return Ok(fresh);
                    }
                    if rows.len() < events.len() {
                        // Next to a replay, each new event would get its own record. Pack only those.
                        let mut added = self.store(lane, &rows, ttl, required)?.into_iter();
                        for new in fresh.iter_mut().filter(|new| **new) {
                            *new = added.next().ok_or(INVALID)?;
                        }
                        return Ok(fresh);
                    }
                }
                _ => {}
            }
        }
        self.individual(lane, events, ttl, Bodies::Encode, required)
    }
    fn packed(
        &mut self,
        lane: &str,
        events: &[Event],
        ttl: &Value,
        required: Option<&RequiredGroups>,
    ) -> Result<Packed> {
        let n = events.len();
        let first = events[0];
        let mut frames = Vec::new();
        let mut routes = Vec::new();
        let mut kinds = Vec::new();
        for events in events.chunk_by(|a, b| a.kind == b.kind) {
            let start = frames.len();
            let split = events.partition_point(|e| e.scheduled_at_ms.is_none());
            let (now, due) = events.split_at(split);
            if !cut(now, &mut frames) {
                return Ok(Packed::Unfit);
            }
            let immediate = if now.is_empty() || due.is_empty() {
                start
            } else {
                frames.len()
            };
            if !cut(due, &mut frames) {
                return Ok(Packed::Unfit);
            }
            kinds.push(events);
            routes.push((immediate, frames.len()));
        }
        // Valkey takes a limited number of types at once. A frame of one event costs more than its
        // own record, unless joint readers need the frame.
        if kinds.len() > 1 && (kinds.len() > MAX_ROUTES || !self.fanout && n < 2 * frames.len()) {
            return Ok(Packed::Unfit);
        }
        let grace = self.options.completion_grace_ms;
        let mut meta = json!({"lane":lane,"kind":first.kind,"vector":n,"unique":true,"at":time(first.scheduled_at_ms),"ttl":ttl,"grace":grace});
        if kinds.len() > 1 {
            // One command stores every type or none.
            meta["routes"] = kinds
                .iter()
                .zip(&routes)
                .map(|(events, &ends)| route(lane, events, ends, required))
                .collect();
        } else {
            if routes[0].0 > 0 {
                meta["immediateFrames"] = json!(routes[0].0);
            }
            if let Some(checks) = required {
                meta["requiredGroups"] = json!(checks.shared(events));
            }
        }
        let mut packets = Vec::with_capacity(frames.len() + 3);
        packets.push(ids(events));
        let timed = events
            .iter()
            .any(|e| e.scheduled_at_ms != first.scheduled_at_ms);
        let mut clock = Vec::with_capacity(if timed { 3 * n } else { 0 });
        let mut mins = Vec::new();
        let mut maxes = Vec::new();
        for frame in &frames {
            packets.push(self.codec.pack(frame, self.options.compression)?);
            if timed {
                // Six low bits retain input order for equal timestamps. The
                // validated millisecond range fits in the remaining bits.
                let count = frame.len();
                let mut order = [0i64; 64];
                for (i, e) in frame.iter().enumerate() {
                    order[i] = (e.scheduled_at_ms.unwrap_or(0) << 6) | i as i64;
                }
                order[..count].sort_unstable();
                let low = order[0] >> 6;
                let high = order[count - 1] >> 6;
                mins.push(low);
                maxes.push(high);
                if high - low <= 0x3ffff {
                    for &word in &order[..count] {
                        let delta = (word - (low << 6)) as u32;
                        clock.extend_from_slice(&delta.to_be_bytes()[1..]);
                    }
                }
            }
        }
        meta["frames"] = frames
            .iter()
            .map(|frame| json!([Uuid::new_v4(), frame.len()]))
            .collect();
        if grace > 0 {
            let mut digests = Vec::with_capacity(n * 32);
            for events in &kinds {
                let header = sign_header(lane, events[0].kind);
                for e in *events {
                    digests.extend_from_slice(&sign_body(&header, e));
                }
            }
            meta["digestVector"] = json!(true);
            packets.push(digests);
        }
        if timed {
            if clock.len() == 3 * n {
                meta["mins"] = json!(mins);
                meta["maxes"] = json!(maxes);
                packets.push(clock)
            } else {
                meta["times"] = Value::Array(
                    events
                        .iter()
                        .map(|e| Value::from(e.scheduled_at_ms.unwrap_or(0)))
                        .collect(),
                );
            }
        }
        let bodies: Vec<_> = packets.iter().map(Vec::as_slice).collect();
        match self.call("e:pack", meta, &bodies)? {
            Reply::Int(1) => Ok(Packed::Stored),
            Reply::Int(2) => Ok(Packed::Replayed),
            Reply::Int(0) | Reply::Array(_) => Ok(Packed::Refused),
            _ => Err(INVALID.into()),
        }
    }
    /// Give each customer's events frames of their own. A frame takes its turn as a whole.
    fn bundled(
        &mut self,
        lane: &str,
        events: &[Event],
        ttl: &Value,
        required: Option<&RequiredGroups>,
        validate: bool,
    ) -> Result<Packed> {
        let entry = |events: &[Event], cost: Value| {
            let names = required.map_or(Vec::new(), |checks| checks.shared(events));
            let names = if names.is_empty() { json!(false) } else { json!(names) };
            let e = events[0];
            vec![json!(e.kind), json!(e.fair_key), cost, time(e.scheduled_at_ms), names]
        };
        let customers = events.chunk_by(|a, b| customer(a) == customer(b));
        let mut meta = json!({"lane":lane,"vector":events.len(),"unique":true});
        if validate {
            meta["validateOnly"] = json!(true);
            meta["fair"] = customers.map(|events| json!(entry(events, json!(1)))).collect();
            return Ok(match self.call("e:pack", meta, &[&ids(events)])? {
                Reply::Int(1) => Packed::Stored,
                _ => Packed::Refused,
            });
        }
        let mut frames = Vec::new();
        for events in customers {
            if !cut(events, &mut frames) {
                return Ok(Packed::Unfit);
            }
        }
        let (mut order, mut lone) = (Vec::with_capacity(events.len()), Vec::new());
        let (mut sizes, mut fair, mut packets) = (Vec::new(), Vec::new(), vec![Vec::new()]);
        for frame in frames {
            if frame.len() > 1 {
                let wire = self.codec.pack(frame, self.options.compression)?;
                // Large raw frames would be read as a whole for a few events.
                if wire[9] != 2 || wire.len() <= 65536 + 18 {
                    let cost = if frame.iter().all(|e| e.cost == frame[0].cost) {
                        json!(frame[0].cost)
                    } else {
                        frame.iter().map(|e| e.cost).collect()
                    };
                    sizes.push(json!([Uuid::new_v4(), frame.len()]));
                    fair.push(json!(entry(frame, cost)));
                    packets.push(wire);
                    order.extend_from_slice(frame);
                    continue;
                }
            }
            lone.extend_from_slice(frame);
        }
        if sizes.is_empty() {
            return Ok(Packed::Unfit);
        }
        for e in &lone {
            let wire = if self.options.compression {
                self.codec.compress(e.payload)?
            } else {
                None
            };
            let mut row = entry(&[*e], json!(e.cost));
            row.push(json!(wire.is_some()));
            row.push(json!(URL_SAFE_NO_PAD.encode(sign(lane, e))));
            fair.push(json!(row));
            packets.push(wire.unwrap_or_else(|| e.payload.to_vec()));
        }
        order.extend(lone);
        packets[0] = ids(&order);
        let grace = self.options.completion_grace_ms;
        if grace > 0 {
            meta["digestVector"] = json!(true);
            packets.push(order.iter().flat_map(|e| sign(lane, e)).collect());
        }
        meta["ttl"] = ttl.clone();
        meta["grace"] = json!(grace);
        meta["frames"] = json!(sizes);
        meta["fair"] = json!(fair);
        let bodies: Vec<_> = packets.iter().map(Vec::as_slice).collect();
        match self.call("e:pack", meta, &bodies)? {
            Reply::Int(1) => Ok(Packed::Stored),
            Reply::Int(0) | Reply::Array(_) => Ok(Packed::Refused),
            _ => Err(INVALID.into()),
        }
    }
    /// Check a batch without writing. Returns which events are new.
    pub(super) fn preflight(
        &mut self,
        lane: i64,
        events: &[Event],
        ttl: Option<u64>,
        required: Option<&RequiredGroups>,
    ) -> Result<Vec<bool>> {
        let lane = lane.to_string();
        let rows = arrange(events);
        let kinds: Vec<_> = rows.chunk_by(|a, b| a.kind == b.kind).collect();
        if kinds.len() <= MAX_ROUTES && !keyed(events) {
            let mut meta = json!({"lane":lane,"kind":rows[0].kind,"vector":rows.len(),"unique":true,"validateOnly":true});
            if kinds.len() > 1 {
                // A check sends no frames, only the number of events of each type.
                meta["sizes"] = kinds.iter().map(|events| json!(events.len())).collect();
                meta["routes"] = kinds
                    .iter()
                    .map(|events| route(&lane, events, (0, 0), required))
                    .collect();
            } else if let Some(checks) = required {
                meta["requiredGroups"] = json!(checks.shared(events));
            }
            if matches!(self.call("e:pack", meta, &[&ids(&rows)])?, Reply::Int(1)) {
                return Ok(vec![true; events.len()]);
            }
        }
        let ttl = lifetime(ttl);
        if self.pack && !self.strict_fair {
            if let Some(rows) = by_customer(events) {
                if let Packed::Stored = self.bundled(&lane, &rows, &ttl, required, true)? {
                    return Ok(vec![true; events.len()]);
                }
            }
        }
        self.individual(&lane, events, &ttl, Bodies::Validate, required)
    }
    /// Store valid events in records of their own, each with its lifetime and required groups.
    pub(super) fn publish_each(
        &mut self,
        lane: i64,
        events: &[Event],
        terms: &[(Option<u64>, Vec<&str>)],
    ) -> Result<Vec<bool>> {
        let alike = terms.iter().all(|other| *other == terms[0]);
        if alike && events.iter().all(|e| e.fair_key.is_some()) {
            let (ttl, names) = &terms[0];
            return self.publish_valid(lane, events, *ttl, RequiredGroups::common(names).as_ref());
        }
        let ttls = terms.iter().map(|(ttl, _)| lifetime(*ttl)).collect();
        let mut required = RequiredGroups::default();
        for (e, (_, names)) in events.iter().zip(terms) {
            if !names.is_empty() {
                required.by_id.insert(e.id, names.clone());
            }
        }
        let mode = Bodies::Encode;
        self.individual(&lane.to_string(), events, &ttls, mode, Some(&required))
    }
    pub(super) fn publish_prepared(
        &mut self,
        lane: i64,
        event: Event<'_>,
        ttl: Option<u64>,
        wire: Option<Vec<u8>>,
    ) -> Result<bool> {
        let ttl = lifetime(ttl);
        let mode = Bodies::Prepared(wire);
        Ok(self.individual(&lane.to_string(), &[event], &ttl, mode, None)?[0])
    }
    /// A list of lifetimes gives each event its own.
    fn individual(
        &mut self,
        lane: &str,
        events: &[Event],
        ttl: &Value,
        mode: Bodies,
        required: Option<&RequiredGroups>,
    ) -> Result<Vec<bool>> {
        let mut items = Vec::with_capacity(events.len());
        let validate = matches!(mode, Bodies::Validate);
        let mut encoded = match mode {
            Bodies::Validate => Vec::new(),
            Bodies::Encode => Vec::with_capacity(events.len()),
            Bodies::Prepared(wire) => vec![wire],
        };
        for (i, e) in events.iter().enumerate() {
            if !validate && i == encoded.len() {
                encoded.push(if self.options.compression {
                    self.codec.compress(e.payload)?
                } else {
                    None
                });
            }
            // Move the encoded signature into the request without an extra string copy.
            items.push(Value::Array(vec![
                Value::String(e.id.to_string()),
                Value::String(URL_SAFE_NO_PAD.encode(sign(lane, e))),
                Value::from(e.stored_kind()),
                time(e.scheduled_at_ms),
                Value::from(i + 1),
                Value::Bool(false),
                Value::Bool(!validate && encoded[i].is_some()),
                Value::Bool(false),
            ]));
        }
        let bodies: Vec<_> = if validate {
            vec![]
        } else {
            events
                .iter()
                .zip(&encoded)
                .map(|(e, b)| b.as_deref().unwrap_or(e.payload))
                .collect()
        };
        // execute_with supplies the same completion grace for every publication.
        let mut meta = json!({"lane":lane,"ttl":ttl});
        meta["items"] = Value::Array(items);
        if keyed(events) {
            meta["fair"] = json!(true);
        }
        if let Some(checks) = required {
            checks.individual(&mut meta, events);
        }
        if let Value::Array(ttls) = ttl {
            // Slot 10 follows the required groups and overrides the common lifetime.
            meta["ttl"] = json!(false);
            for (i, ttl) in ttls.iter().enumerate() {
                let item = meta["items"][i].as_array_mut().unwrap();
                item.resize(9, Value::Bool(false));
                item.push(ttl.clone());
            }
        }
        if validate {
            meta["validateOnly"] = json!(true);
        }
        for _ in 0..=events.len() {
            let mut reply = rows(self.execute_with("e:publish", &mut meta, &bodies, &[])?)?;
            if !matches!(reply.first(), Some(Reply::Int(-2))) {
                if reply.len() != events.len()
                    || reply.iter().any(|v| !matches!(v, Reply::Int(0 | 1)))
                {
                    return Err(INVALID.into());
                }
                return Ok(reply.iter().map(|v| *v == Reply::Int(1)).collect());
            }
            // Immutable frame IDs let Valkey recheck the exact bytes verified here.
            for probe in rows(take(&mut reply, 1))? {
                let mut p = rows(probe)?;
                let key = String::from_utf8(bytes(take(&mut p, 0))?)?;
                let raw = self.codec.unpack(bytes(take(&mut p, 1))?)?;
                for slot in rows(take(&mut p, 2))? {
                    let mut slot = rows(slot)?;
                    let i = number(take(&mut slot, 0))?.checked_sub(1).ok_or(INVALID)?;
                    let pos = number(take(&mut slot, 1))?;
                    if raw.get(pos).ok_or(INVALID)?.as_ref()
                        != events.get(i).ok_or(INVALID)?.payload
                    {
                        return Err(CONFLICT.into());
                    }
                    meta["items"][i][7] = json!(key);
                }
            }
            if matches!(reply.get(2), Some(Reply::Int(0))) {
                return Ok(vec![false; events.len()]);
            }
        }
        Err("Events changed during duplicate verification".into())
    }
}
