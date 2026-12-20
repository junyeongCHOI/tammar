use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
const OFFER: &str = include_str!("../../../internal/protocol/offer.lua");
const TURN: &str = include_str!("../../../internal/protocol/turn.lua");
const FANOUT: &str = include_str!("../../../internal/protocol/fanout.lua");
fn run(q: &mut Queue, mode: usize, args: &mut [Vec<u8>; 5]) -> Result<Reply> {
    static HASH: [OnceLock<String>; 3] = [const { OnceLock::new() }; 3];
    let names = ["single", "fifo", "groups"].map(|s| format!("{}{s}", q.prefix));
    let keys = names.each_ref().map(String::as_str);
    let extra = usize::from(q.placement.is_some());
    if let Some(p) = &q.placement {
        args[4].clear();
        args[4].extend_from_slice(p.layout.as_bytes());
    }
    router::eval(
        q,
        [OFFER, TURN, FANOUT][mode],
        &HASH[mode],
        &keys[..2 + extra],
        &args[..4 + extra],
        mode != 0,
    )
}
fn unpack(q: &mut Queue, row: Vec<u8>, receipt: Uuid, scheduled: bool) -> Result<Delivery> {
    let n = *row.get(85).ok_or(INVALID)? as usize;
    if !(1..=128).contains(&n) || row.len() < 86 + n || !matches!(row[84], b'0' | b'1') {
        return Err(INVALID.into());
    }
    let decimal =
        |s: usize, e: usize| -> Result<i64> { Ok(std::str::from_utf8(&row[s..e])?.parse()?) };
    let ttl = decimal(13, 26)?;
    let at = decimal(35, 48)?;
    let due = decimal(0, 13)?
        .checked_add(decimal(26, 35)?)
        .ok_or(INVALID)?;
    let id = Uuid::try_parse_ascii(&row[48..84])?;
    let kind = std::str::from_utf8(&row[86..86 + n])?.into();
    let payload = if row[84] == b'1' {
        q.codec.decode(row[86 + n..].to_vec(), true, false)?
    } else {
        Bytes::from(row).slice(86 + n..)
    };
    Ok(Delivery {
        message: Message {
            id,
            kind,
            payload,
            scheduled_at_ms: scheduled.then_some(at),
            expires_at_ms: if ttl > 0 {
                Some(at.checked_add(ttl).ok_or(INVALID)?)
            } else {
                None
            },
            attempt: 1,
        },
        receipt,
        ack_due_at_ms: due,
    })
}
impl DistributedQueue {
    pub(super) fn fast(&self) -> bool {
        self.0.t.opts["fastSingle"]
            .as_bool()
            .unwrap_or(self.0.t.opts.get("fanoutGroups").is_some())
    }
    pub(super) fn offer(
        &self,
        q: &mut Queue,
        lane: i64,
        e: Event<'_>,
        ttl: Option<u64>,
    ) -> Result<Option<bool>> {
        if q.options.completion_grace_ms != 0
            || !self.fast()
            || ttl.is_some_and(|t| t == 0 || t >= 1_000_000_000_000)
            || e.scheduled_at_ms
                .is_some_and(|t| !(1_000_000_000_000..9_000_000_000_000).contains(&t))
            || e.payload.len() > q.codec.max
            || !check_kind(e.kind)
        {
            return Ok(None);
        }
        let wire = if q.options.compression {
            q.codec.compress(e.payload)?
        } else {
            None
        };
        let body = wire.as_deref().unwrap_or(e.payload);
        if body.len() > 4096 {
            // A fanout route may still need packet framing. Otherwise keep
            // the result of the compression attempt, including a raw payload.
            if q.fanout && q.pack {
                return Ok(None);
            }
            return q.publish_prepared(lane, e, ttl, wire).map(Some);
        }
        let l = lane.to_string();
        let scheduled = e.scheduled_at_ms.is_some();
        let mut descriptor = json!([
            l,
            e.kind,
            scheduled,
            ttl.map_or(Value::Bool(false), Value::from)
        ]);
        if let Some(groups) = self.0.t.opts.get("fanoutGroups") {
            descriptor.as_array_mut().unwrap().push(groups.clone());
        }
        let route = format!("{}{descriptor}", if scheduled { "S" } else { "I" });
        let sig = URL_SAFE_NO_PAD.encode(publish::sign(&l, &e));
        let mut data = Vec::with_capacity(51 + e.kind.len() + body.len());
        if let Some(at) = e.scheduled_at_ms {
            data.extend_from_slice(at.to_string().as_bytes())
        }
        data.extend_from_slice(e.id.hyphenated().encode_lower(&mut [0; 36]).as_bytes());
        data.push(if wire.is_some() { b'1' } else { b'0' });
        data.push(e.kind.len() as u8);
        data.extend_from_slice(e.kind.as_bytes());
        data.extend_from_slice(body);
        let mut args = [
            route.into_bytes(),
            Vec::new(),
            sig.into_bytes(),
            data,
            Vec::new(),
        ];
        let mut r = run(q, 0, &mut args)?;
        if r == Reply::Int(-1) {
            let route = std::str::from_utf8(&args[0])?;
            let at = e.scheduled_at_ms.map_or(Value::Bool(false), Value::from);
            if q.call("e:prime", json!({"route":route,"at":at}), &[])? == Reply::Int(1) {
                r = run(q, 0, &mut args)?;
            }
        }
        match r {
            Reply::Int(-1 | -2) => Ok(None),
            Reply::Int(n) if n >= 0 => Ok(Some(n > 0)),
            _ => Err(INVALID.into()),
        }
    }
    pub(super) fn turn_single(
        &self,
        lane: i64,
        group: &str,
        previous: Uuid,
        read: ReadOptions<'_>,
    ) -> Result<(usize, Vec<Delivery>)> {
        check_name(group)?;
        let settle = || self.settle(lane, group, std::iter::once(previous), Settlement::Turn);
        if !self.fast() || previous.get_version_num() != 4 {
            if settle()? != 1 {
                return Ok((0, vec![]));
            }
            return Ok((1, self.consume_with(lane, group, 1, read)?));
        }
        // Preserve polling order. A turn may only claim on the receipt's
        // shard if this worker is eligible and that shard is next.
        let order = self.poll_order(read.read_shard, Some(read.scheduled))?;
        let owner = previous.as_bytes()[0] as usize % self.n();
        if order.first() == Some(&(owner as u8)) {
            let (status, row) = {
                let mut node = self.node(owner)?;
                let mut buf = [0; 36];
                let token = previous.hyphenated().encode_lower(&mut buf);
                self.compact_claim(&mut node, lane, &[group], read, token)?
            };
            match (status, row) {
                (1, Some((event, _))) => return Ok((1, vec![event])),
                (0, None) => {
                    // The ACK succeeded. Only other shards can still have work.
                    let (rows, _) = self.claim_ordered(lane, group, 1, read, false, &order[1..])?;
                    return Ok((1, rows));
                }
                (-2, None) => return Ok((0, vec![])),
                (-1 | -3 | -4, None) => {} // Nothing was settled.
                _ => return Err(INVALID.into()),
            }
        }
        if settle()? != 1 {
            return Ok((0, vec![]));
        }
        Ok((
            1,
            self.claim_ordered(lane, group, 1, read, false, &order)?.0,
        ))
    }
    pub(super) fn compact_claim(
        &self,
        q: &mut Queue,
        lane: i64,
        groups: &[&str],
        read: ReadOptions<'_>,
        previous: &str,
    ) -> Result<SingleReply> {
        let multi = groups.len() > 1;
        let who = format!(
            "{}{lane}|{}|{}",
            if multi { "!" } else { "" },
            read.scheduled as u8,
            groups.join("\n")
        );
        let worker = read.worker.or(q.options.worker.as_deref()).unwrap_or("");
        if !worker.is_empty() {
            check_name(worker)?;
        }
        let mut ids = Vec::with_capacity(groups.len());
        let mut next = Vec::with_capacity(36 * groups.len());
        for _ in groups {
            let mut b = *Uuid::new_v4().as_bytes();
            if let Some(p) = &q.placement {
                b[0] = p.index as u8;
            }
            let id = Uuid::from_bytes(b);
            next.extend_from_slice(id.hyphenated().encode_lower(&mut [0; 36]).as_bytes());
            ids.push(id);
        }
        let mut result = run(
            q,
            if multi { 2 } else { 1 },
            &mut [
                who.as_bytes().to_vec(),
                previous.as_bytes().to_vec(),
                next,
                worker.as_bytes().to_vec(),
                Vec::new(),
            ],
        )?;
        if multi && matches!(result, Reply::Int(-1 | -4)) {
            let mut p = json!({"lane":lane.to_string(),"groups":groups,"scheduled":read.scheduled,"who":who,"force":result==Reply::Int(-4)});
            if !previous.is_empty() {
                p["previous"] = json!(previous)
            }
            result = q.call("e:fanout", p, &[])?;
        }
        match result {
            Reply::Int(n) => Ok((n, None)),
            Reply::BulkString(row) => Ok((1, Some((unpack(q, row, ids[0], read.scheduled)?, ids)))),
            _ => Err(INVALID.into()),
        }
    }
}
type SingleReply = (i64, Option<(Delivery, Vec<Uuid>)>);
