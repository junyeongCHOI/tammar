use super::*;
use std::collections::HashMap;

// Interleaved lanes can share the existing 1 MiB budget. Valkey validates
// each immutable frame identity before omitting its bodies.
pub(super) struct Partial {
    key: String,
    ids: Vec<u8>,
    clock: Option<Vec<u8>>,
    bodies: Vec<Bytes>,
    size: usize,
}

pub(super) fn tokens<T>(messages: &[T], receipt: impl Fn(&T) -> Uuid) -> Result<Vec<String>> {
    limit(messages.len())?;
    if let [message] = messages {
        return Ok(vec![receipt(message).to_string()]);
    }
    let frames = messages.len().div_ceil(64);
    let mut seen = HashSet::with_capacity(frames);
    let mut ids = Vec::with_capacity(frames);
    let mut i = 0;
    while i < messages.len() {
        let id = receipt(&messages[i]);
        if !seen.insert(id) {
            return Err("Repeated receipt".into());
        }
        if id.get_version_num() == 8 && id.as_bytes()[15] == 0 {
            let mut count = 1;
            while count < 64 && i + count < messages.len() {
                let next = receipt(&messages[i + count]);
                if next.as_bytes()[..15] != id.as_bytes()[..15]
                    || next.as_bytes()[15] as usize != count
                {
                    break;
                }
                count += 1;
            }
            if count > 1 {
                use std::fmt::Write as _;
                let mut key = String::with_capacity(37);
                key.push_str(&id.hyphenated().encode_lower(&mut [0; 36])[..34]);
                write!(&mut key, "#{count}")?;
                ids.push(key);
                i += count;
                continue;
            }
        } else if id.get_version_num() == 8 {
            seen.clear();
            if !messages.iter().all(|m| seen.insert(receipt(m))) {
                return Err("Repeated receipt".into());
            }
            return Ok(messages.iter().map(|m| receipt(m).to_string()).collect());
        }
        ids.push(id.to_string());
        i += 1;
    }
    Ok(ids)
}

pub(super) fn fair_params(args: &mut Value, max_cost: Option<u64>) -> Result<()> {
    if max_cost == Some(0) {
        return Err("Expected a positive max_cost".into());
    }
    args["fair"] = json!(true);
    args["scheduled"] = json!(false);
    if let Some(cost) = max_cost {
        args["maxCost"] = json!(cost);
    }
    Ok(())
}
pub(super) fn dead_params(
    lane: i64,
    name: &str,
    count: usize,
    before: Option<(i64, Uuid)>,
) -> Result<Value> {
    check_name(name)?;
    limit(count)?;
    let mut p = json!({"lane":lane.to_string(),"name":name,"limit":count});
    if let Some(last) = before {
        p["before"] = json!(last);
    }
    Ok(p)
}
/// Split a stored type into the type, fair key and cost.
fn split_fair(stored: &str) -> Result<(Arc<str>, Option<Arc<str>>, u32)> {
    let mut parts = stored.splitn(3, '#');
    let kind = parts.next().ok_or(INVALID)?.into();
    Ok(match (parts.next(), parts.next()) {
        (Some(cost), Some(key)) => (
            kind,
            (!key.is_empty()).then(|| key.into()),
            cost.parse()?,
        ),
        _ => (kind, None, 0),
    })
}

pub(super) enum Claim {
    Events(Vec<Delivery>, i64),
    /// The shard holds this subscription in the compact layout.
    Compact,
    /// The previous receipt was no longer valid, so nothing was claimed.
    Rejected,
}

impl Queue {
    fn advertise_cache(&mut self, args: &mut Value, count: usize) {
        if count <= 64 {
            if !self.partial.is_empty() {
                args["cache"] = self.cache_keys();
            }
        } else {
            self.partial.clear();
        }
    }
    fn cache_keys(&self) -> Value {
        Value::Array(
            self.partial
                .iter()
                .map(|f| Value::String(f.key.clone()))
                .collect(),
        )
    }
    fn remember(&mut self, frame: Partial) {
        let mut remaining = (1 << 20) - frame.size;
        self.partial.retain(|f| {
            if f.key == frame.key || f.size > remaining {
                return false;
            }
            remaining -= f.size;
            true
        });
        self.partial.truncate(3);
        self.partial.insert(0, frame);
    }
    pub(super) fn restore_partial(&mut self, offered: Vec<Partial>) {
        if self.partial.is_empty() {
            self.partial = offered;
            return;
        }
        let mut used: usize = self.partial.iter().map(|f| f.size).sum();
        for frame in offered {
            if self.partial.len() == 4 {
                break;
            }
            if frame.size + used <= 1 << 20 && !self.partial.iter().any(|f| f.key == frame.key) {
                used += frame.size;
                self.partial.push(frame);
            }
        }
    }
    pub fn consume_event(
        &mut self,
        lane: i64,
        name: &str,
        scheduled: bool,
    ) -> Result<Option<Delivery>> {
        Ok(self.consume_events(lane, name, 1, scheduled)?.pop())
    }
    pub fn consume_events(
        &mut self,
        lane: i64,
        name: &str,
        count: usize,
        scheduled: bool,
    ) -> Result<Vec<Delivery>> {
        Ok(self.turn_events(lane, name, &[], count, scheduled)?.1)
    }
    /// Read only events with a fair key, the least served key first. `max_cost` bounds their total
    /// cost, but a larger event is still delivered, alone.
    pub fn consume_fair(
        &mut self,
        lane: i64,
        name: &str,
        count: usize,
        max_cost: Option<u64>,
    ) -> Result<Vec<Delivery>> {
        check_name(name)?;
        limit(count)?;
        let mut args = json!({"lane":lane.to_string(),"name":name,"limit":count,"decode":true,"seed":Uuid::new_v4()});
        fair_params(&mut args, max_cost)?;
        if let Some(worker) = &self.options.worker {
            args["worker"] = json!(worker);
        }
        let reply = self.call("e:claim", args, &[])?;
        Ok(self.decode(reply, false)?.live)
    }
    /// A short ACK never advances the subscription.
    pub fn turn_events(
        &mut self,
        lane: i64,
        name: &str,
        previous: &[Delivery],
        count: usize,
        scheduled: bool,
    ) -> Result<(usize, Vec<Delivery>)> {
        check_name(name)?;
        limit(count)?;
        let mut args = json!({"lane":lane.to_string(),"name":name,"limit":count,"scheduled":scheduled,"decode":true,"seed":Uuid::new_v4()});
        if let Some(worker) = &self.options.worker {
            args["worker"] = json!(worker);
        }
        self.advertise_cache(&mut args, count);
        let expected = previous.len();
        if expected > 0 {
            let ids = tokens(previous, |x| x.receipt)?;
            if count > 1 && ids.len() <= 96 && ids.iter().all(|s| s.as_bytes()[34] == b'#') {
                let mut turn = args.clone();
                turn["ids"] = json!(ids);
                turn["expected"] = json!(expected);
                match self.call("e:claim", turn, &[])? {
                    Reply::Int(-4) => {}
                    Reply::Int(acked) if acked >= 0 && (acked as usize) < expected => {
                        return Ok((acked as usize, Vec::new()))
                    }
                    output => return Ok((expected, self.decode(output, false)?.live)),
                }
            }
            let n = number(self.call(
                "e:ack",
                json!({"lane":lane.to_string(),"name":name,"ids":ids,"turn":true}),
                &[],
            )?)?;
            if n != expected {
                return Ok((n, Vec::new()));
            }
        }
        let reply = self.call("e:claim", args, &[])?;
        Ok((expected, self.decode(reply, false)?.live))
    }
    pub fn ack_events(&mut self, lane: i64, name: &str, messages: &[Delivery]) -> Result<usize> {
        self.ack_deliveries(lane, name, messages, false)
    }
    pub(super) fn ack_deliveries(
        &mut self,
        lane: i64,
        name: &str,
        messages: &[Delivery],
        turn: bool,
    ) -> Result<usize> {
        check_name(name)?;
        let mut p =
            json!({"lane":lane.to_string(),"name":name,"ids":tokens(messages, |x| x.receipt)?});
        if turn {
            p["turn"] = json!(true);
        }
        number(self.call("e:ack", p, &[])?)
    }
    pub fn fail_events(
        &mut self,
        lane: i64,
        name: &str,
        messages: &[Delivery],
        reason: &str,
    ) -> Result<usize> {
        check_name(name)?;
        if !(1..=2048).contains(&reason.len()) || reason.contains('\0') {
            return Err("Invalid failure reason".into());
        }
        number(self.call(
            "e:fail",
            json!({"lane":lane.to_string(),"name":name,"ids":tokens(messages, |x| x.receipt)?,"reason":reason}),
            &[],
        )?)
    }
    /// Give back deliveries that were not processed. They become ready at once and use no attempt.
    pub fn release_events(
        &mut self,
        lane: i64,
        name: &str,
        messages: &[Delivery],
    ) -> Result<usize> {
        check_name(name)?;
        let ids = tokens(messages, |x| x.receipt)?;
        let p = json!({"lane":lane.to_string(),"name":name,"ids":ids,"reason":false});
        number(self.call("e:fail", p, &[])?)
    }
    pub fn dead_letters(&mut self, lane: i64, name: &str, count: usize) -> Result<Vec<DeadLetter>> {
        self.dead_page(dead_params(lane, name, count, None)?)
    }
    /// The page after `last`, the final letter of the previous page. An empty page is the end.
    pub fn dead_letters_after(
        &mut self,
        lane: i64,
        name: &str,
        count: usize,
        last: &DeadLetter,
    ) -> Result<Vec<DeadLetter>> {
        let before = Some((last.failed_at_ms, last.id));
        self.dead_page(dead_params(lane, name, count, before)?)
    }
    pub(super) fn dead_page(&mut self, params: Value) -> Result<Vec<DeadLetter>> {
        let reply = self.call("e:dead", params, &[])?;
        let mut page = self.decode(reply, true)?;
        if page.indexed.is_empty() {
            return Ok(page.dead);
        }
        let total = page.dead.len() + page.indexed.len();
        let mut out: Vec<Option<DeadLetter>> = (0..total).map(|_| None).collect();
        for (offset, m) in page.indexed {
            if out.get_mut(offset).ok_or(INVALID)?.replace(m).is_some() {
                return Err(INVALID.into());
            }
        }
        let mut rest = page.dead.drain(..);
        out.into_iter()
            .map(|v| v.or_else(|| rest.next()).ok_or_else(|| INVALID.into()))
            .collect()
    }
    pub fn redrive_events(&mut self, lane: i64, name: &str, ids: &[Uuid]) -> Result<usize> {
        self.resolve("e:redrive", lane, name, ids)
    }
    pub fn discard_events(&mut self, lane: i64, name: &str, ids: &[Uuid]) -> Result<usize> {
        self.resolve("e:discard", lane, name, ids)
    }
    fn resolve(&mut self, op: &str, lane: i64, name: &str, ids: &[Uuid]) -> Result<usize> {
        check_name(name)?;
        limit(ids.len())?;
        if ids.iter().collect::<HashSet<_>>().len() != ids.len() {
            return Err("Repeated event ID".into());
        }
        number(self.call(
            op,
            json!({"lane":lane.to_string(),"name":name,"ids":ids}),
            &[],
        )?)
    }
    pub(super) fn claim_with(
        &mut self,
        mut params: Value,
        timed: bool,
        count: usize,
    ) -> Result<Claim> {
        if params["fair"] != true {
            self.advertise_cache(&mut params, count);
        }
        let mut data = match self.call("e:claim", params, &[])? {
            Reply::Int(-1) => return Ok(Claim::Compact),
            Reply::Nil => return Ok(Claim::Rejected),
            reply => rows(reply)?,
        };
        let clock = if timed && !data.is_empty() {
            number(data.pop().ok_or(INVALID)?)? as i64
        } else {
            0
        };
        let live = self.decode(Reply::Array(data), false)?.live;
        Ok(Claim::Events(live, clock))
    }
    fn decode(&mut self, reply: Reply, dead: bool) -> Result<Page> {
        let mut page = Page::default();
        let mut frames = HashMap::new();
        // A partial row earlier in this reply may replace the cache. Pin the
        // exact frame advertised in the request until all rows are decoded.
        let mut offered = std::mem::take(&mut self.partial);
        let data = rows(reply)?;
        if !dead && data.len() > 1 {
            // Full packets carry a binary vector of 16-byte UUIDs. Size
            // the delivery array once, bounding the hint by the page limit.
            let count = data
                .iter()
                .map(|row| match row {
                    Reply::Array(fields) => match fields.get(3) {
                        Some(Reply::BulkString(ids)) => (ids.len() / 16).clamp(1, 64),
                        _ => 1,
                    },
                    _ => 1,
                })
                .sum::<usize>();
            page.live.reserve_exact(count.min(1000));
        }
        for row in data {
            let mut r = rows(row)?;
            let m: Value = serde_json::from_slice(&bytes(take(&mut r, 0))?)?;
            let data = take(&mut r, 1);
            if m.is_array() && !dead {
                let id = Uuid::try_parse_ascii(&bytes(take(&mut r, 2))?)?;
                let payload = self.codec.decode(bytes(data)?, m[4] == true, false)?;
                let (kind, fair_key, cost) = split_fair(text(&m[1])?)?;
                let message = Message {
                    id,
                    payload,
                    kind,
                    fair_key,
                    cost,
                    attempt: 1,
                    scheduled_at_ms: timestamp(&m[2])?,
                    expires_at_ms: timestamp(&m[3])?,
                };
                page.live.push(Delivery {
                    message,
                    receipt: text(&m[6])?.parse()?,
                    ack_due_at_ms: int(&m[7])?,
                });
                continue;
            }
            if (dead && r.len() > 2) || (!dead && (m["root"].is_string() || m["ids"].is_string())) {
                self.packet(&mut page, dead, &m, data, &mut r, &mut offered)?;
                continue;
            }
            let payload = if m["pos"] == false {
                self.codec.decode(bytes(data)?, m["enc"] == true, false)?
            } else {
                let key = text(&m["body"])?;
                if data != Reply::Nil
                    && frames
                        .insert(key.to_owned(), self.codec.unpack(bytes(data)?)?)
                        .is_some()
                {
                    return Err(INVALID.into());
                }
                let body = frames
                    .get(key)
                    .and_then(|f| f.get(int(&m["pos"]).ok()? as usize))
                    .ok_or(INVALID)?;
                Bytes::copy_from_slice(body)
            };
            let (kind, fair_key, cost) = split_fair(text(&m["kind"])?)?;
            let message = Message {
                id: text(&m["id"])?.parse()?,
                kind,
                fair_key,
                cost,
                attempt: int(&m["attempt"])?.try_into()?,
                scheduled_at_ms: timestamp(&m["at"])?,
                expires_at_ms: timestamp(&m["ex"])?,
                payload,
            };
            if dead {
                page.dead.push(DeadLetter {
                    message,
                    reason: text(&m["reason"])?.into(),
                    failed_at_ms: int(&m["failed"])?,
                    worker: m["worker"].as_str().map(str::to_owned),
                });
            } else {
                page.live.push(Delivery {
                    message,
                    receipt: text(&m["receipt"])?.parse()?,
                    ack_due_at_ms: int(&m["due"])?,
                });
            }
        }
        self.restore_partial(offered);
        Ok(page)
    }
    fn packet(
        &mut self,
        page: &mut Page,
        dead: bool,
        m: &Value,
        data: Reply,
        r: &mut [Reply],
        offered: &mut Vec<Partial>,
    ) -> Result<()> {
        let mut cached = if !dead && data == Reply::Nil {
            let key = text(&m["frame"])?;
            let index = offered.iter().position(|f| f.key == key).ok_or(INVALID)?;
            if m["separate"] == true {
                return Err(INVALID.into());
            }
            Some(offered.remove(index))
        } else {
            None
        };
        let vector = take(r, if dead { 2 } else { 3 });
        let raw = if let Some(f) = &mut cached {
            std::mem::take(&mut f.ids)
        } else if vector == Reply::Nil {
            text(&m["ids"])?.as_bytes().to_vec()
        } else {
            bytes(vector)?
        };
        let stride = if m["bin"] == true { 16 } else { 36 };
        let n = raw.len() / stride;
        if !(1..=64).contains(&n) || raw.len() != n * stride {
            return Err(INVALID.into());
        }
        let clock = if let Some(f) = &mut cached {
            f.clock.take()
        } else {
            match take(r, if dead { 3 } else { 4 }) {
                Reply::Nil => None,
                Reply::BulkString(v) => Some(v),
                _ => return Err(INVALID.into()),
            }
        };
        if clock.as_ref().is_some_and(|c| c.len() != 3 * n) {
            return Err(INVALID.into());
        }
        let mut positions = [0; 64];
        let mut times = [None; 64];
        let mut seen = 0u64;
        let frame_at = timestamp(&m["at"])?;
        let map = m["map"].as_array();
        let vector_times = m["times"].as_array();
        let ordered = clock.is_some() || map.is_some() || vector_times.is_some();
        for rank in 0..if ordered { n } else { 0 } {
            let (pos, at) = if let Some(c) = &clock {
                let i = rank * 3;
                let word = u32::from_be_bytes([0, c[i], c[i + 1], c[i + 2]]);
                (
                    (word & 63) as usize,
                    Some(
                        frame_at.ok_or(INVALID)?
                            .checked_add((word >> 6) as i64)
                            .ok_or(INVALID)?,
                    ),
                )
            } else {
                let pos = if let Some(map) = map {
                    usize::try_from(int(map.get(rank).ok_or(INVALID)?)?)?
                        .checked_sub(1)
                        .ok_or(INVALID)?
                } else {
                    rank
                };
                let at = if let Some(vector_times) = vector_times {
                    Some(int(vector_times.get(pos).ok_or(INVALID)?)?)
                } else {
                    frame_at
                };
                (pos, at)
            };
            if pos >= n || seen & (1 << pos) != 0 {
                return Err(INVALID.into());
            }
            seen |= 1 << pos;
            positions[rank] = pos;
            times[rank] = at;
        }
        let ranks = if dead { rows(take(r, 4))? } else { Vec::new() };
        let start = m["first"]
            .as_u64()
            .unwrap_or(1)
            .checked_sub(1)
            .ok_or(INVALID)? as usize;
        let count = if dead {
            ranks.len()
        } else {
            m["count"].as_u64().unwrap_or(n as u64) as usize
        };
        if count == 0 || count > n || start > n - count {
            return Err(INVALID.into());
        }
        let separate = m["separate"] == true;
        let mut bodies = if let Some(f) = cached {
            if count == n {
                return Err(INVALID.into());
            }
            f.bodies
        } else if separate {
            rows(data)?
                .into_iter()
                .map(|v| self.codec.decode(bytes(v)?, m["enc"] == true, false))
                .collect::<Result<Vec<_>>>()?
        } else {
            self.codec.unpack(bytes(data)?)?
        };
        if bodies.len() != if separate { count } else { n } {
            return Err(INVALID.into());
        }
        let kind: Arc<str> = text(&m["kind"])?.into();
        // A frame of one customer carries its key once, and a list of costs only if they differ.
        let customer: Option<Arc<str>> = match &m["fair"] {
            Value::Object(fair) => Some(text(fair.get("k").ok_or(INVALID)?)?.into()),
            _ => None,
        };
        let costs = &m["fair"]["c"];
        let timeout = m["timeout"].is_object();
        let mut token = if dead {
            [0; 16]
        } else {
            let prefix = text(&m["root"])?;
            if prefix.len() != 34 {
                return Err(INVALID.into());
            }
            let mut bytes = [b'0'; 36];
            bytes[..34].copy_from_slice(prefix.as_bytes());
            Uuid::try_parse_ascii(&bytes)?.into_bytes()
        };
        let ttl = m["ttl"].as_i64();
        let expires = &m["ex"];
        let due = if dead { 0 } else { int(&m["due"])? };
        // A joint reply immediately copies each body into its binary output.
        // Borrow its immutable slices until then, even on partial reads.
        let joint = m.get("roots").is_some();
        if !dead {
            page.live.reserve(count);
        }
        for i in 0..count {
            let code = if dead {
                match ranks[i] {
                    Reply::Int(x) if (0..64000).contains(&x) => x as usize,
                    _ => return Err(INVALID.into()),
                }
            } else {
                start + i
            };
            let rank = code & 63;
            if rank >= n {
                return Err(INVALID.into());
            }
            let (pos, at) = if ordered {
                (positions[rank], times[rank])
            } else {
                (rank, frame_at)
            };
            let id = &raw[pos * stride..(pos + 1) * stride];
            let id = if stride == 16 {
                Uuid::from_slice(id)?
            } else {
                Uuid::try_parse_ascii(id)?
            };
            let body = &mut bodies[if separate { i } else { pos }];
            let payload = if !separate && count < n {
                if joint {
                    body.clone()
                } else {
                    Bytes::copy_from_slice(body)
                }
            } else if !dead {
                // Full live packets visit each source position exactly once.
                std::mem::take(body)
            } else {
                body.clone()
            };
            let expires_at_ms = match (at, ttl) {
                (Some(t), Some(ttl)) => Some(t.checked_add(ttl).ok_or(INVALID)?),
                _ => timestamp(expires)?,
            };
            let message = Message {
                id,
                kind: kind.clone(),
                fair_key: customer.clone(),
                cost: match costs {
                    _ if customer.is_none() => 0,
                    Value::Array(costs) => int(costs.get(pos).ok_or(INVALID)?)?.try_into()?,
                    cost => int(cost)?.try_into()?,
                },
                scheduled_at_ms: at,
                expires_at_ms,
                payload,
                attempt: u32::from(!dead || timeout),
            };
            if dead {
                let failed_at_ms = if timeout {
                    int(&m["timeout"]["due"])?
                } else {
                    expires_at_ms.ok_or(INVALID)?
                };
                page.indexed.push((
                    code >> 6,
                    DeadLetter {
                        message,
                        failed_at_ms,
                        reason: if timeout { "ack_timeout" } else { "expired" }.into(),
                        worker: m["timeout"]["worker"].as_str().map(str::to_owned),
                    },
                ));
            } else {
                token[15] = i as u8;
                page.live.push(Delivery {
                    message,
                    receipt: Uuid::from_bytes(token),
                    ack_due_at_ms: due,
                });
            }
        }
        if !dead && start + count < n && !separate {
            let size = bodies.iter().map(Bytes::len).sum::<usize>();
            if let Some(key) = m["frame"].as_str().filter(|_| size <= 1 << 20) {
                self.remember(Partial {
                    key: key.into(),
                    ids: raw,
                    clock,
                    bodies,
                    size,
                });
            }
        }
        Ok(())
    }
}
#[derive(Default)]
struct Page {
    live: Vec<Delivery>,
    dead: Vec<DeadLetter>,
    indexed: Vec<(usize, DeadLetter)>,
}
fn int(v: &Value) -> Result<i64> {
    v.as_i64().ok_or_else(|| INVALID.into())
}
fn text(v: &Value) -> Result<&str> {
    v.as_str().ok_or_else(|| INVALID.into())
}
fn timestamp(v: &Value) -> Result<Option<i64>> {
    if v == false || v.is_null() {
        Ok(None)
    } else {
        Ok(Some(int(v)?))
    }
}
impl Queue {
    pub(super) fn offer_joint(&mut self, p: &mut Value, limit: usize) -> Vec<Partial> {
        if limit >= 64 {
            return Vec::new();
        }
        // An empty list requests a key for the first partial frame. Hold the
        // exact offered frame across every row in a multi-lane reply.
        p["cache"] = self.cache_keys();
        std::mem::take(&mut self.partial)
    }
    pub(super) fn decode_joint(
        &mut self,
        meta: &Value,
        fields: &mut [Reply],
        offered: &mut Vec<Partial>,
    ) -> Result<Vec<Delivery>> {
        if !matches!(fields.len(), 1 | 4) {
            return Err(INVALID.into());
        }
        let mut row = [
            Reply::Nil,
            Reply::Nil,
            Reply::Nil,
            take(fields, 2),
            take(fields, 3),
        ];
        let mut page = Page::default();
        self.packet(&mut page, false, meta, take(fields, 1), &mut row, offered)?;
        Ok(page.live)
    }
    pub(super) fn decode_page(&mut self, r: Reply) -> Result<Vec<Delivery>> {
        Ok(self.decode(r, false)?.live)
    }
}

#[test]
fn compact_receipts_keep_boundaries_and_duplicate_validation() -> Result<()> {
    let mut id = Uuid::new_v4().into_bytes();
    id[6] = 0x80;
    let ids: Vec<_> = (0..64)
        .map(|i| {
            id[15] = i;
            Uuid::from_bytes(id)
        })
        .collect();
    for n in [2, 9, 10, 63, 64] {
        let expected = format!("{}#{n}", &ids[0].to_string()[..34]);
        assert_eq!(tokens(&ids[..n], |x| *x)?, vec![expected]);
    }
    let raw = tokens(&ids[1..], |x| *x)?;
    assert_eq!(raw[0], ids[1].to_string());
    assert_eq!(raw.len(), 63);
    assert!(tokens(&[ids[0], ids[1], ids[1]], |x| *x).is_err());
    assert!(tokens(&[ids[0], ids[1], ids[0]], |x| *x).is_err());
    Ok(())
}

#[test]
fn partial_turn_uses_cache_and_stops_on_replay() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let mut q = Queue::connect(&url, &format!("turn{}", Uuid::new_v4().simple()))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let events: Vec<_> = (0..10)
        .map(|i| {
            let mut e = Event::new(Uuid::new_v4(), "job", b"payload");
            e.scheduled_at_ms = Some(1_700_000_000_000 - i);
            e
        })
        .collect();
    assert_eq!(q.publish_events(1, &events, None)?, 10);
    let first = q.consume_events(1, "g", 4, true)?;
    let (n, next) = q.turn_events(1, "g", &first, 4, true)?;
    let request: Value = serde_json::from_slice(&q.metadata)?;
    assert_eq!(request["expected"], 4);
    assert!(request["cache"][0].is_string());
    assert_eq!((n, next.len(), next[0].id), (4, 4, events[5].id));
    let (n, stale) = q.turn_events(1, "g", &first, 4, true)?;
    assert_eq!((n, stale.len()), (0, 0));
    let (n, last) = q.turn_events(1, "g", &next, 4, true)?;
    assert_eq!((n, last.len(), last[1].id), (4, 2, events[0].id));
    assert_eq!(q.ack_events(1, "g", &last)?, 2);
    Ok(())
}
