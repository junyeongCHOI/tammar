use super::*;
use std::collections::HashMap;

// Keep one immutable frame for single-message reads. Valkey validates its identity.
pub(super) struct Partial {
    key: String,
    ids: Vec<u8>,
    clock: Option<Vec<u8>>,
    bodies: Vec<Bytes>,
}

pub(super) fn tokens(messages: &[Uuid]) -> Result<Vec<String>> {
    limit(messages.len())?;
    if let [id] = messages {
        return Ok(vec![id.to_string()]);
    }
    let mut seen = HashSet::new();
    let mut ids = Vec::new();
    let mut i = 0;
    while i < messages.len() {
        let id = messages[i];
        if !seen.insert(id) {
            return Err("Repeated receipt".into());
        }
        let mut key = id.to_string();
        if id.get_version_num() == 8 && id.as_bytes()[15] == 0 {
            let mut count = 1;
            while count < 64 && i + count < messages.len() {
                let next = messages[i + count].as_bytes();
                if next[..15] != id.as_bytes()[..15] || next[15] as usize != count {
                    break;
                }
                count += 1;
            }
            if count > 1 {
                key.truncate(34);
                key.push('#');
                key.push_str(&count.to_string());
            }
            i += count;
        } else if id.get_version_num() == 8 {
            seen.clear();
            if !messages.iter().all(|m| seen.insert(*m)) {
                return Err("Repeated receipt".into());
            }
            return Ok(messages.iter().map(|m| m.to_string()).collect());
        } else {
            i += 1
        }
        ids.push(key);
    }
    Ok(ids)
}

impl Queue {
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
        if count == 1 {
            if let Some(f) = &self.partial {
                args["cache"] = json!([f.key]);
            }
        } else {
            self.partial = None;
        }
        let expected = previous.len();
        if expected > 0 {
            let ids = tokens(&previous.iter().map(|x| x.receipt).collect::<Vec<_>>())?;
            if count > 64 && ids.len() <= 96 && ids.iter().all(|s| s.as_bytes()[34] == b'#') {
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
        check_name(name)?;
        number(self.call(
            "e:ack",
            json!({"lane":lane.to_string(),"name":name,"ids":tokens(&messages.iter().map(|x|x.receipt).collect::<Vec<_>>())?}),
            &[],
        )?)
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
            json!({"lane":lane.to_string(),"name":name,"ids":tokens(&messages.iter().map(|x|x.receipt).collect::<Vec<_>>())?,"reason":reason}),
            &[],
        )?)
    }
    pub fn dead_letters(&mut self, lane: i64, name: &str, count: usize) -> Result<Vec<DeadLetter>> {
        check_name(name)?;
        limit(count)?;
        let reply = self.call(
            "e:dead",
            json!({"lane":lane.to_string(),"name":name,"limit":count}),
            &[],
        )?;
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
        params: Value,
        timed: bool,
    ) -> Result<(Vec<Delivery>, i64)> {
        let mut data = rows(self.call("e:claim", params, &[])?)?;
        let clock = if timed && !data.is_empty() {
            number(data.pop().ok_or(INVALID)?)? as i64
        } else {
            0
        };
        Ok((self.decode(Reply::Array(data), false)?.live, clock))
    }
    fn decode(&mut self, reply: Reply, dead: bool) -> Result<Page> {
        let mut page = Page::default();
        let mut frames = HashMap::new();
        for row in rows(reply)? {
            let mut r = rows(row)?;
            let m: Value = serde_json::from_slice(&bytes(take(&mut r, 0))?)?;
            let data = take(&mut r, 1);
            if m.is_array() && !dead {
                let id = Uuid::try_parse_ascii(&bytes(take(&mut r, 2))?)?;
                let payload = self.codec.decode(bytes(data)?, m[4] == true, false)?;
                let message = Message {
                    id,
                    payload,
                    kind: text(&m[1])?.into(),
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
                self.packet(&mut page, dead, &m, data, &mut r)?;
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
            let message = Message {
                id: text(&m["id"])?.parse()?,
                kind: text(&m["kind"])?.into(),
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
        Ok(page)
    }
    fn packet(
        &mut self,
        page: &mut Page,
        dead: bool,
        m: &Value,
        data: Reply,
        r: &mut [Reply],
    ) -> Result<()> {
        let mut cached = if !dead && data == Reply::Nil {
            let f = self.partial.take().ok_or(INVALID)?;
            if m["frame"] != f.key {
                return Err(INVALID.into());
            }
            Some(f)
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
                Reply::BulkString(v) if v.len() == 3 * n => Some(v),
                _ => return Err(INVALID.into()),
            }
        };
        let mut positions = [0; 64];
        let mut times = [None; 64];
        let mut seen = 0u64;
        let frame_at = timestamp(&m["at"])?;
        let map = m["map"].as_array();
        let vector_times = m["times"].as_array();
        for rank in 0..n {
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
        let bodies = if let Some(f) = cached {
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
            let pos = positions[rank];
            let id = &raw[pos * stride..(pos + 1) * stride];
            let id = if stride == 16 {
                Uuid::from_slice(id)?
            } else {
                Uuid::try_parse_ascii(id)?
            };
            let body = &bodies[if separate { i } else { pos }];
            let payload = if !separate && count < n {
                Bytes::copy_from_slice(body)
            } else {
                body.clone()
            };
            let at = times[rank];
            let expires_at_ms = match (at, ttl) {
                (Some(t), Some(ttl)) => Some(t.checked_add(ttl).ok_or(INVALID)?),
                _ => timestamp(expires)?,
            };
            let message = Message {
                id,
                kind: kind.clone(),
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
        if !dead
            && count == 1
            && start + count < n
            && !separate
            && bodies.iter().map(Bytes::len).sum::<usize>() <= 1 << 20
        {
            if let Some(key) = m["frame"].as_str() {
                self.partial = Some(Partial {
                    key: key.into(),
                    ids: raw,
                    clock,
                    bodies,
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
    pub(super) fn decode_page(&mut self, r: Reply) -> Result<Vec<Delivery>> {
        Ok(self.decode(r, false)?.live)
    }
}
