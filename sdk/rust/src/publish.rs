use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use sha2::Sha256;
use std::collections::HashMap;

pub(super) fn sign(lane: &str, e: &Event) -> [u8; 32] {
    sign_body(&sign_header(lane, e.kind), e)
}
fn sign_header(lane: &str, kind: &str) -> Sha256 {
    let mut h = Sha256::new();
    h.update(lane);
    h.update(b"|");
    h.update(kind);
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

    pub(super) fn insert(&mut self, id: Uuid, names: Vec<&'a str>) -> Result<()> {
        for name in &names {
            check_name(name)?;
        }
        self.by_id.insert(id, names);
        Ok(())
    }

    fn packed(&self, meta: &mut Value, events: &[Event]) {
        if self.by_id.is_empty() {
            meta["requiredGroups"] = json!(self.common);
            return;
        }
        // All events in a packed operation have the same lane and type.
        let mut names = self.common.to_vec();
        for event in events {
            if let Some(required) = self.by_id.get(&event.id) {
                names.extend_from_slice(required);
            }
        }
        names.sort_unstable();
        names.dedup();
        if !names.is_empty() {
            meta["requiredGroups"] = json!(names);
        }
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
        self.publish_mask(lane, events, ttl_ms, None, false, None)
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
        self.publish_mask(lane, events, ttl_ms, None, false, Some(&required))
    }
    pub(super) fn publish_mask(
        &mut self,
        lane: i64,
        events: &[Event],
        ttl_ms: Option<u64>,
        mask: Option<&mut Vec<bool>>,
        validated: bool,
        required: Option<&RequiredGroups>,
    ) -> Result<usize> {
        limit(events.len())?;
        if ttl_ms.is_some_and(|t| t == 0 || t > MAX_MS) {
            return Err("Invalid TTL".into());
        }
        let first = events[0];
        let mut seen = HashSet::with_capacity(if !validated && events.len() > 1 {
            events.len()
        } else {
            0
        });
        let mut total = 0;
        let mut pack = self.pack && (events.len() > 1 || self.fanout);
        let mut timed = false;
        let mut immediate = 0;
        for (i, e) in events.iter().enumerate() {
            if !validated {
                if (i == 0 || e.kind != first.kind) && !check_kind(e.kind) {
                    return Err("Invalid event type".into());
                }
                if events.len() > 1 && !seen.insert(e.id) {
                    return Err("Duplicate event ID in batch".into());
                }
                if e.scheduled_at_ms.is_some_and(|t| t.unsigned_abs() > MAX_MS)
                    || e.payload.len() > self.codec.max
                {
                    return Err("Invalid time or payload size".into());
                }
                total += e.payload.len();
                if total > MAX_BATCH {
                    return Err("Batch exceeds 64 MiB".into());
                }
            }
            pack &= e.kind == first.kind;
            immediate += usize::from(e.scheduled_at_ms.is_none());
            timed |= e.scheduled_at_ms != first.scheduled_at_ms;
        }
        let lane = lane.to_string();
        let ttl = ttl_ms.map_or(Value::Bool(false), Value::from);
        if pack {
            if let Some(count) = self.packed(&lane, events, &ttl, timed, immediate, required)? {
                if let Some(mask) = mask {
                    mask.resize(events.len(), count > 0)
                }
                return Ok(count);
            }
        }
        self.individual(&lane, events, ttl, Bodies::Encode, mask, required)
    }
    fn packed(
        &mut self,
        lane: &str,
        events: &[Event],
        ttl: &Value,
        timed: bool,
        immediate: usize,
        required: Option<&RequiredGroups>,
    ) -> Result<Option<usize>> {
        let n = events.len();
        // Valkey accepts a prefix of immediate frames followed by scheduled
        // frames. Keep order within each queue and the caller's replay order.
        let mixed = immediate > 0 && immediate < n;
        let mut ordered;
        let events = if mixed
            && events[..immediate]
                .iter()
                .any(|e| e.scheduled_at_ms.is_some())
        {
            ordered = Vec::with_capacity(n);
            ordered.extend(events.iter().filter(|e| e.scheduled_at_ms.is_none()));
            ordered.extend(events.iter().filter(|e| e.scheduled_at_ms.is_some()));
            &ordered[..]
        } else {
            events
        };
        let grace = self.options.completion_grace_ms;
        let mut meta = json!({"lane":lane,"kind":events[0].kind,"vector":n,"unique":true,"at":time(events[0].scheduled_at_ms),"ttl":ttl,"grace":grace});
        if let Some(checks) = required {
            checks.packed(&mut meta, events);
        }
        let frame_count = immediate.div_ceil(64) + (n - immediate).div_ceil(64);
        let mut packets = Vec::with_capacity(frame_count + 3);
        let mut ids = Vec::with_capacity(16 * n);
        for e in events {
            ids.extend_from_slice(e.id.as_bytes());
        }
        packets.push(ids);
        let mut frames = Vec::with_capacity(frame_count);
        let mut clock = Vec::with_capacity(if timed { 3 * n } else { 0 });
        let (mut mins, mut maxes) = if timed {
            (
                Vec::with_capacity(frame_count),
                Vec::with_capacity(frame_count),
            )
        } else {
            (Vec::new(), Vec::new())
        };
        let mut start = 0;
        while start < n {
            let left = if start < immediate { immediate } else { n } - start;
            let mut count = if left == 65 { 63 } else { 64.min(left) };
            let mut size = 20;
            for (i, e) in events[start..start + count].iter().enumerate() {
                size += 4 + e.payload.len();
                if size > MAX_FRAME {
                    count = i;
                    break;
                }
            }
            if count == 0 {
                return Ok(None);
            }
            let chunk = &events[start..start + count];
            start += count;
            frames.push((Uuid::new_v4(), count));
            if mixed && start == immediate {
                meta["immediateFrames"] = json!(frames.len());
            }
            packets.push(self.codec.pack(chunk, self.options.compression)?);
            if timed {
                // Six low bits retain input order for equal timestamps. The
                // validated millisecond range fits in the remaining bits.
                let mut order = [0i64; 64];
                for (i, e) in chunk.iter().enumerate() {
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
        meta["frames"] = json!(frames);
        if grace > 0 {
            let mut digests = Vec::with_capacity(n * 32);
            let header = sign_header(lane, events[0].kind);
            for e in events {
                digests.extend_from_slice(&sign_body(&header, e));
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
            Reply::Int(1) => Ok(Some(n)),
            Reply::Int(2) => Ok(Some(0)),
            Reply::Int(0) | Reply::Array(_) => Ok(None),
            _ => Err(INVALID.into()),
        }
    }
    pub(super) fn preflight(
        &mut self,
        lane: i64,
        events: &[Event],
        ttl: Option<u64>,
        required: Option<&RequiredGroups>,
    ) -> Result<()> {
        let lane = lane.to_string();
        if events.iter().all(|e| e.kind == events[0].kind) {
            let mut ids = Vec::with_capacity(events.len() * 16);
            for e in events {
                ids.extend_from_slice(e.id.as_bytes());
            }
            let mut meta = json!({"lane":lane,"kind":events[0].kind,"vector":events.len(),"unique":true,"validateOnly":true});
            if let Some(checks) = required {
                checks.packed(&mut meta, events);
            }
            if matches!(self.call("e:pack", meta, &[&ids])?, Reply::Int(1)) {
                return Ok(());
            }
        }
        self.individual(
            &lane,
            events,
            ttl.map_or(Value::Bool(false), Value::from),
            Bodies::Validate,
            None,
            required,
        )?;
        Ok(())
    }
    pub(super) fn publish_prepared(
        &mut self,
        lane: i64,
        event: Event<'_>,
        ttl: Option<u64>,
        wire: Option<Vec<u8>>,
    ) -> Result<bool> {
        Ok(self.individual(
            &lane.to_string(),
            &[event],
            ttl.map_or(Value::Bool(false), Value::from),
            Bodies::Prepared(wire),
            None,
            None,
        )? == 1)
    }
    fn individual(
        &mut self,
        lane: &str,
        events: &[Event],
        ttl: Value,
        mode: Bodies,
        mut mask: Option<&mut Vec<bool>>,
        required: Option<&RequiredGroups>,
    ) -> Result<usize> {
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
                Value::from(e.kind),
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
        if let Some(checks) = required {
            checks.individual(&mut meta, events);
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
                if let Some(m) = mask.as_deref_mut() {
                    m.extend(reply.iter().map(|v| matches!(v, Reply::Int(1))))
                }
                return Ok(reply.iter().filter(|v| matches!(v, Reply::Int(1))).count());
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
                        return Err("Conflicting event ID".into());
                    }
                    meta["items"][i][7] = json!(key);
                }
            }
            if matches!(reply.get(2), Some(Reply::Int(0))) {
                if let Some(m) = mask.as_deref_mut() {
                    m.resize(events.len(), false)
                }
                return Ok(0);
            }
        }
        Err("Events changed during duplicate verification".into())
    }
}
