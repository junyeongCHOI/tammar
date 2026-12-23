use super::*;
fn options(o: &Value) -> Result<ReadOptions<'_>> {
    let worker = o["worker"].as_str();
    if let Some(s) = worker {
        check_name(s)?;
    }
    Ok(ReadOptions {
        scheduled: o["scheduled"] == true,
        worker,
        read_shard: o
            .get("readShard")
            .filter(|v| !v.is_null())
            .map(|v| -> Result<u8> { Ok(u8::try_from(index(v)?)?) })
            .transpose()?,
        fair: o["fair"] == true,
        max_cost: o
            .get("maxCost")
            .filter(|v| !v.is_null())
            .map(|v| Ok::<_, Box<dyn std::error::Error + Send + Sync>>(index(v)? as u64))
            .transpose()?,
    })
}
fn message(m: &Message, data: &mut Vec<u8>) -> Result<Value> {
    let mut v = json!({"eventId":m.id,"payload":marker(data,&m.payload)?,"type":m.kind.as_ref(),"attempt":m.attempt,"scheduledAt":date(m.scheduled_at_ms),"expiresAt":date(m.expires_at_ms)});
    if let Some(key) = &m.fair_key {
        v["fairKey"] = json!(key.as_ref());
    }
    if m.cost > 0 {
        v["cost"] = json!(m.cost);
    }
    Ok(v)
}
fn delivery(row: &Delivery, data: &mut Vec<u8>) -> Result<Value> {
    let mut v = message(&row.message, data)?;
    v["ackDueAt"] = date(Some(row.ack_due_at_ms));
    v["receipt"] = json!(row.receipt);
    Ok(v)
}
fn lanes(input: &Value) -> Result<Vec<String>> {
    let mut seen = HashSet::new();
    let entries = list(input)?;
    if entries.is_empty() || entries.len() > 1000 {
        return Err("Invalid scan size".into());
    }
    entries
        .iter()
        .map(|x| {
            let id = lane(x)?;
            if !seen.insert(id) {
                return Err("Duplicate lane".into());
            }
            Ok(id.to_string())
        })
        .collect()
}
fn set_read(p: &mut Value, v: &Value) -> Result<()> {
    if let Some(b) = v["scheduled"].as_bool() {
        p["scheduled"] = json!(b)
    }
    if let Some(w) = options(v)?.worker {
        p["worker"] = json!(w)
    }
    Ok(())
}
fn token_owner(s: &str, n: usize) -> Result<usize> {
    Ok(u8::from_str_radix(s.get(..2).ok_or(INVALID)?, 16)? as usize % n)
}
fn ids(a: &Value) -> Result<Vec<Uuid>> {
    Ok(serde_json::from_value(a.clone())?)
}
fn bigint(l: i64) -> Value {
    json!({"$i":l.to_string()})
}

fn required_groups(v: &Value) -> Result<Vec<&str>> {
    match v.get("requiredGroups") {
        Some(groups) => list(groups)?.iter().map(text).collect(),
        None => Ok(Vec::new()),
    }
}

impl DistributedQueue {
    fn blocks(&self, l: i64, name: &str, rows: &[Delivery], data: &mut Vec<u8>) -> Result<Value> {
        let mut out = Vec::new();
        let mut first = 0;
        while first < rows.len() {
            let head = &rows[first];
            let mut end = first + 1;
            if head.receipt.get_version_num() == 8 {
                while end < rows.len()
                    && rows[end].receipt.as_bytes()[..15] == head.receipt.as_bytes()[..15]
                    && rows[end].scheduled_at_ms == head.scheduled_at_ms
                    && rows[end].expires_at_ms == head.expires_at_ms
                {
                    end += 1;
                }
            }
            let group = &rows[first..end];
            let receipts: Vec<_> = group.iter().map(|r| r.receipt).collect();
            let payloads = group
                .iter()
                .map(|r| marker(data, &r.payload))
                .collect::<Result<Vec<_>>>()?;
            let events: Vec<_> = group.iter().map(|r| r.id).collect();
            let token = self.seal(json!({"lane":l,"group":name,"ids":receipts}));
            out.push(json!({"$handle":token,"count":group.len(),"type":head.kind.as_ref(),"attempt":head.attempt,"scheduledAt":date(head.scheduled_at_ms),"expiresAt":date(head.expires_at_ms),"ackDueAt":date(Some(head.ack_due_at_ms)),"eventIds":events,"receipts":receipts,"payloads":payloads}));
            first = end;
        }
        Ok(Value::Array(out))
    }
    fn ack_blocks(
        &self,
        l: i64,
        name: &str,
        blocks: &Value,
        action: Settlement<'_>,
    ) -> Result<(usize, usize)> {
        let mut all = Vec::new();
        let mut expected = 0;
        for b in list(blocks)? {
            let saved = self.resolve(b)?;
            if saved["lane"] != l || saved["group"] != name {
                return Err("Wrong subscription".into());
            }
            all.extend(ids(&saved["ids"])?);
            expected = all.len();
        }
        let n = if all.is_empty() {
            0
        } else {
            self.settle(l, name, all.into_iter(), action)?
        };
        Ok((n, expected))
    }
    fn ack_pages(
        &self,
        name: &str,
        pages: &Value,
        action: Settlement<'_>,
    ) -> Result<(usize, usize)> {
        let (mut count, mut expected) = (0, 0);
        for p in list(pages)? {
            let (a, b) = self.ack_blocks(lane(&p["lane"])?, name, &p["blocks"], action)?;
            count += a;
            expected += b;
        }
        Ok((count, expected))
    }
    fn discover(&self, group: &str, values: &Value, read: &Value) -> Result<Value> {
        let ids = lanes(values)?;
        let mut p = json!({"lanes":ids,"name":group,"eligibleOnly":read["eligibleOnly"]==true});
        set_read(&mut p, read)?;
        let mut out = Vec::new();
        for i in self.polling(options(read)?.read_shard)? {
            let mut data = rows(self.node(i as usize)?.call("e:ready", p.clone(), &[])?)?;
            if matches!(data.first(), Some(Reply::BulkString(_))) {
                data = rows(take(&mut data, 4))?;
            }
            for hit in data {
                let Reply::Int(k) = hit else {
                    return Err(INVALID.into());
                };
                let id = ids
                    .get((k.unsigned_abs() as usize).checked_sub(1).ok_or(INVALID)?)
                    .ok_or(INVALID)?;
                out.push(json!({"lane":{"$i":id},"scheduled":k<0,"readShard":i}));
            }
        }
        Ok(Value::Array(out))
    }
    fn event_pages(
        &self,
        name: &str,
        input: &Value,
        n: usize,
        read: &Value,
        data: &mut Vec<u8>,
    ) -> Result<Value> {
        limit(n)?;
        check_name(name)?;
        let mut p = json!({"groups":[name],"routes":[],"perRoute":n,"seed":Uuid::new_v4()});
        let mut route = vec![];
        let mut ids = vec![];
        set_read(&mut p, read)?;
        let shard = if input.is_array() {
            let routes = list(input)?;
            if !(1..=16).contains(&routes.len()) {
                return Err("Invalid routes".into());
            }
            let mut hints = Vec::new();
            let shard = options(&routes[0])?.read_shard;
            for r in routes {
                if options(r)?.read_shard != shard {
                    return Err("Routes must share one shard".into());
                }
                let l = lane(&r["lane"])?;
                let scheduled = r["scheduled"].as_bool().ok_or("Missing scheduled flag")?;
                if route.contains(&(l, scheduled)) {
                    return Err("Repeated route".into());
                }
                route.push((l, scheduled));
                hints.push(format!("{}{l}", scheduled as u8));
            }
            limit(n * hints.len())?;
            p["routes"] = json!(hints);
            p["limit"] = json!(n * hints.len());
            shard
        } else {
            ids = lanes(&input["lanes"])?;
            let cap = input["maxPages"].as_u64().unwrap_or(8) as usize;
            if !(1..=16).contains(&cap) {
                return Err("Invalid page count".into());
            }
            p["scan"] = json!(ids);
            p["cursor"] = json!(self.0.cursor.fetch_add(2, Ordering::Relaxed) % (2 * ids.len()));
            p["maxPages"] = json!(cap);
            p["limit"] = json!(1000.min(cap * n));
            set_read(&mut p, input)?;
            options(input)?.read_shard
        };
        let mut pages = Vec::new();
        for i in self.polling(shard)? {
            let mut q = self.node(i as usize)?;
            let mut hits = rows(q.call("e:pages", p.clone(), &[])?)?;
            if matches!(hits.first(), Some(Reply::BulkString(_))) {
                hits = rows(take(&mut hits, 4))?;
            }
            for hit in hits {
                let mut r = rows(hit)?;
                let Reply::Int(k) = take(&mut r, 0) else {
                    return Err(INVALID.into());
                };
                let idx = (k.unsigned_abs() as usize).checked_sub(1).ok_or(INVALID)?;
                let (l, s) = if ids.is_empty() {
                    *route.get(idx).ok_or(INVALID)?
                } else {
                    (ids.get(idx).ok_or(INVALID)?.parse()?, k < 0)
                };
                let frames = take(&mut r, 1);
                let fallback = frames == Reply::Int(-4);
                let blocks = if fallback {
                    json!([])
                } else {
                    self.blocks(l, name, &q.decode_page(frames)?, data)?
                };
                pages.push(json!({"lane":bigint(l),"scheduled":s,"readShard":i,"fallback":fallback,"blocks":blocks}));
            }
            if !pages.is_empty() {
                break;
            }
        }
        Ok(Value::Array(pages))
    }
    fn fanout_groups(&self) -> Result<Vec<&str>> {
        let groups = list(&self.0.t.opts["fanoutGroups"])?;
        if !(2..=16).contains(&groups.len()) {
            return Err("Expected 2..16 fanout groups".into());
        }
        groups.iter().map(text).collect()
    }
    fn joint(
        &self,
        q: &mut Queue,
        l: i64,
        input: Reply,
        data: &mut Vec<u8>,
        offered: &mut Vec<read::Partial>,
    ) -> Result<Value> {
        if input == Reply::Int(-4) {
            return Ok(json!({"blocks":[],"fallback":true}));
        }
        let groups = self.fanout_groups()?;
        let mut blocks = Vec::new();
        for frame in rows(input)? {
            let mut r = rows(frame)?;
            let mut m = json_reply(take(&mut r, 0))?;
            let roots = text(&m["roots"])?.to_owned();
            if !roots.is_ascii() || roots.len() != groups.len() * 34 {
                return Err(INVALID.into());
            }
            m["root"] = json!(&roots[..34]);
            let live = q.decode_joint(&m, &mut r, offered)?;
            let n = live.len();
            let first = live.first().ok_or(INVALID)?;
            let receipts: Vec<Vec<String>> = (0..groups.len())
                .map(|g| {
                    (0..n)
                        .map(|i| format!("{}{:02x}", &roots[34 * g..34 * g + 34], i))
                        .collect()
                })
                .collect();
            let payloads = live
                .iter()
                .map(|e| marker(data, &e.payload))
                .collect::<Result<Vec<_>>>()?;
            let handle = self.seal(json!({"lane":l,"joint":format!("{roots}{n}"),"count":n}));
            blocks.push(json!({"$handle":handle,"count":n,"payloads":payloads,"type":first.kind.as_ref(),"attempt":first.attempt,
                "eventIds":live.iter().map(|e|e.id).collect::<Vec<_>>(),"ackDueAt":date(Some(first.ack_due_at_ms)),"receipts":receipts,
                "scheduledAt":live.iter().map(|e|date(e.scheduled_at_ms)).collect::<Vec<_>>(),
                "expiresAt":live.iter().map(|e|date(e.expires_at_ms)).collect::<Vec<_>>()}));
        }
        Ok(json!({"blocks":blocks,"fallback":false}))
    }
    fn joint_ack(&self, l: i64, blocks: &Value) -> Result<(usize, usize)> {
        let mut by = vec![Vec::new(); self.n()];
        let mut expected = 0;
        for b in list(blocks)? {
            let h = self.resolve(b)?;
            if h["lane"] != l {
                return Err("Wrong fanout lane".into());
            }
            let token = text(&h["joint"])?;
            by[token_owner(token, self.n())?].push(token.to_string());
            expected += index(&h["count"])?;
        }
        let mut count = 0;
        let groups = self.fanout_groups()?;
        for (i, ids) in by.into_iter().enumerate() {
            if !ids.is_empty() {
                count += number(self.node(i)?.call(
                    "e:jointAck",
                    json!({"lane":l.to_string(),"groups":groups,"ids":ids}),
                    &[],
                )?)?;
            }
        }
        Ok((count, expected))
    }
    fn joint_pages_ack(&self, pages: &Value) -> Result<(usize, usize)> {
        let mut count = 0;
        let mut expected = 0;
        for p in list(pages)? {
            let (n, k) = self.joint_ack(lane(&p["lane"])?, &p["blocks"])?;
            count += n;
            expected += k;
        }
        Ok((count, expected))
    }
    fn fanout(
        &self,
        l: Option<i64>,
        n: usize,
        o: &Value,
        one: bool,
        data: &mut Vec<u8>,
    ) -> Result<Value> {
        limit(n)?;
        let groups = self.fanout_groups()?;
        let mut p = json!({"limit":n,"groups":groups,"seed":Uuid::new_v4()});
        set_read(&mut p, o)?;
        if let Some(k) = l {
            p["lane"] = json!(k.to_string());
            p["scheduled"] = json!(o["scheduled"] == true)
        } else {
            if self.0.t.opts["readyFanout"] != true {
                return Err("Enable readyFanout".into());
            }
            let max = if one {
                1
            } else {
                o["maxPages"].as_u64().unwrap_or(8)
            };
            if !(1..=32).contains(&max) {
                return Err("Invalid maxPages".into());
            }
            p["maxPages"] = json!(max);
        }
        let mut fallback = false;
        let read = options(o)?;
        // Without a lane, any ready lane will do.
        let route = l.map_or_else(String::new, |l| single::route(l, read, &groups));
        let found = self.poll(&self.polling(read.read_shard)?, 0, &route, |i| {
            let mut q = self.node(i)?;
            let mut p = p.clone();
            let mut offered = q.offer_joint(&mut p, n);
            if let Some(k) = l {
                let rows = q.call("e:joint", p, &[])?;
                let frame = self.joint(&mut q, k, rows, data, &mut offered)?;
                q.restore_partial(offered);
                fallback |= frame["fallback"] == true;
                Ok((!list(&frame["blocks"])?.is_empty()).then_some(frame))
            } else {
                let mut out = vec![];
                for r in rows(q.call("e:dispatch", p.clone(), &[])?)? {
                    let mut r = rows(r)?;
                    let l: i64 = std::str::from_utf8(&bytes(take(&mut r, 0))?)?.parse()?;
                    let scheduled = take(&mut r, 1) == Reply::Int(1);
                    let mut frames = take(&mut r, 2);
                    if frames == Reply::Int(-7) {
                        let mut req = p.clone();
                        req["lane"] = json!(l.to_string());
                        req["scheduled"] = json!(scheduled);
                        frames = q.call("e:joint", req, &[])?;
                    }
                    let mut page = self.joint(&mut q, l, frames, data, &mut offered)?;
                    page["lane"] = bigint(l);
                    page["scheduled"] = json!(scheduled);
                    if one {
                        q.restore_partial(offered);
                        return Ok(Some(page));
                    }
                    out.push(page);
                }
                q.restore_partial(offered);
                Ok((!out.is_empty()).then_some(Value::Array(out)))
            }
        })?;
        if found.is_none() && l.is_none() {
            self.0.t.check_groups()?;
        }
        Ok(if let Some(found) = found {
            found
        } else if l.is_some() {
            json!({"blocks":[],"fallback":fallback})
        } else if one {
            json!({"lane":null,"scheduled":false,"blocks":[],"fallback":false})
        } else {
            json!([])
        })
    }
    fn turn_joint(&self, l: i64, prev: &Value, o: &Value, data: &mut Vec<u8>) -> Result<Value> {
        let token = prev.as_str().unwrap_or("");
        let groups = self.fanout_groups()?;
        if !token.is_empty() && (!token.is_ascii() || token.len() != 36 * groups.len()) {
            return Err("Invalid fanout receipt".into());
        }
        let mut acknowledged = false;
        if !token.is_empty() && token.as_bytes()[14] == b'8' {
            let mut roots = String::new();
            for k in (0..token.len()).step_by(36) {
                if &token[k + 34..k + 36] != "00" {
                    return Err("Invalid fanout ordinal".into());
                }
                roots.push_str(&token[k..k + 34]);
            }
            let i = token_owner(token, self.n())?;
            let n = number(self.node(i)?.call(
                "e:jointAck",
                json!({"groups":groups,"lane":l.to_string(),"ids":[format!("{roots}1")]}),
                &[],
            )?)?;
            if n != 1 {
                return Ok(json!({"acknowledged":false,"event":null,"fallback":true}));
            }
            acknowledged = true;
        }
        let read = options(o)?;
        if !acknowledged && (!token.is_empty() || self.fast()) {
            let mut order = self.poll_order(read.read_shard, None)?;
            if !token.is_empty() {
                let i = token_owner(token, self.n())? as u8;
                if let Some(k) = order.iter().position(|&x| x == i) {
                    order.rotate_left(k);
                } else {
                    let who = single::route(l, read, &groups);
                    let res = self.node(i as usize)?.call(
                        "e:fanout",
                        json!({"groups":groups,"lane":l.to_string(),"scheduled":read.scheduled,
                            "who":who,"previous":token,"force":true}),
                        &[],
                    )?;
                    return Ok(
                        json!({"acknowledged":res==Reply::Int(1),"event":null,"fallback":true}),
                    );
                }
            }
            // Only the first shard settles the receipt.
            let mut prior = token;
            let route = single::route(l, read, &groups);
            let found = self.poll(&order, 0, &route, |i| {
                let prior = std::mem::take(&mut prior);
                let mut q = self.node(i)?;
                let (status, row) = self.compact_claim(&mut q, l, &groups, read, prior)?;
                if !prior.is_empty() {
                    if status < 0 {
                        return Ok(Some(
                            json!({"acknowledged":false,"event":null,"fallback":true}),
                        ));
                    }
                    acknowledged = true;
                }
                let Some((event, receipts)) = row else {
                    return Ok(None);
                };
                let mut v = delivery(&event, data)?;
                v["receipt"] = json!(receipts.iter().map(Uuid::to_string).collect::<String>());
                v["receipts"] = json!(receipts);
                Ok(Some(
                    json!({"event":v,"acknowledged":acknowledged,"fallback":false}),
                ))
            })?;
            if let Some(found) = found {
                return Ok(found);
            }
        }
        let page = self.fanout(Some(l), 1, o, false, data)?;
        let b = &page["blocks"][0];
        if b.is_null() {
            return Ok(
                json!({"event":null,"acknowledged":acknowledged,"fallback":page["fallback"]}),
            );
        }
        let receipts: Vec<_> = list(&b["receipts"])?
            .iter()
            .map(|r| text(&r[0]))
            .collect::<Result<_>>()?;
        Ok(
            json!({"acknowledged":acknowledged,"fallback":false,"event":{"eventId":b["eventIds"][0],"payload":b["payloads"][0],"attempt":b["attempt"],"type":b["type"],"receipt":receipts.join(""),"receipts":receipts,"ackDueAt":b["ackDueAt"],"scheduledAt":b["scheduledAt"][0],"expiresAt":b["expiresAt"][0]}}),
        )
    }
    pub(super) fn events(&self, op: &str, a: &Value, tail: &[u8]) -> Result<RuntimeReply> {
        let mut data = Vec::new();
        let value = match op {
            "readyEventLanes" => self.discover(text(&a[1])?, &a[0], &a[2])?,
            "deadLetters" => {
                let mut rows = Vec::new();
                let before = match a.get(3).filter(|last| !last.is_null()) {
                    Some(last) => Some((ms(&last["failedAt"])?, text(&last["eventId"])?.parse()?)),
                    None => None,
                };
                for r in self.dead(
                    lane(&a[0])?,
                    text(&a[1])?,
                    a[2].as_u64().unwrap_or(100) as usize,
                    before,
                )? {
                    let mut m = message(&r.message, &mut data)?;
                    m["failedAt"] = date(Some(r.failed_at_ms));
                    m["reason"] = json!(r.reason);
                    m["worker"] = json!(r.worker);
                    rows.push(m);
                }
                Value::Array(rows)
            }
            "publishEvent" | "publishEvents" => {
                let l = lane(&a[0])?;
                let events = if op == "publishEvent" {
                    std::slice::from_ref(&a[1])
                } else {
                    list(&a[1])?
                };
                limit(events.len())?;
                let ttl = if a[2].is_object() {
                    &a[2]["ttlMs"]
                } else {
                    &a[2]
                };
                let ttl = if ttl.is_null() {
                    None
                } else {
                    Some(ttl.as_u64().ok_or("Invalid TTL")?)
                };
                let common = required_groups(&a[2])?;
                let mut checks = (!common.is_empty())
                    .then(|| publish::RequiredGroups::new(&common))
                    .transpose()?;
                let mut batch = Vec::with_capacity(events.len());
                for e in events {
                    let id = text(&e["eventId"])?.parse()?;
                    let groups = required_groups(e)?;
                    if !groups.is_empty() {
                        checks.get_or_insert_default().insert(id, groups)?;
                    }
                    batch.push(Event {
                        id,
                        kind: text(&e["type"])?,
                        payload: RuntimeReply::part(&e["payload"], tail)?,
                        scheduled_at_ms: e
                            .get("scheduledAt")
                            .filter(|x| !x.is_null())
                            .map(ms)
                            .transpose()?,
                        fair_key: (!e["fairKey"].is_null())
                            .then(|| text(&e["fairKey"]))
                            .transpose()?,
                        cost: if e["cost"].is_null() {
                            1
                        } else {
                            u32::try_from(index(&e["cost"])?)?
                        },
                    })
                }
                if op == "publishEvent" {
                    let mut names = common.clone();
                    names.extend(required_groups(&a[1])?);
                    json!(self.publish_event_with_required_groups(l, batch[0], ttl, &names)?)
                } else {
                    json!(self.publish_batch(l, &batch, ttl, checks.as_ref())?)
                }
            }
            "ackEvent" | "failEvent" | "ackEvents" | "failEvents" | "releaseEvents" => {
                let one = !op.ends_with('s');
                let tokens = if one {
                    vec![text(&a[2])?.parse()?]
                } else {
                    ids(&a[2])?
                };
                let n = self.settle(
                    lane(&a[0])?,
                    text(&a[1])?,
                    tokens.into_iter(),
                    if op.starts_with("fail") {
                        Settlement::Fail(text(&a[3])?)
                    } else if op == "releaseEvents" {
                        Settlement::Release
                    } else {
                        Settlement::Ack
                    },
                )?;
                if one {
                    json!(n == 1)
                } else {
                    json!(n)
                }
            }
            "consumeEvent" | "consumeEvents" | "consumeEventBlocks" | "turnEventBlocks"
            | "turnEvent" => {
                let l = lane(&a[0])?;
                let name = text(&a[1])?;
                let i = if op.starts_with("turn") { 3 } else { 2 };
                let one = op.ends_with("Event");
                let n = if one { 1 } else { index(&a[i])? };
                limit(n)?;
                let read = options(&a[if one { i } else { i + 1 }])?;
                if read.fair && !matches!(op, "consumeEvent" | "consumeEvents") {
                    return Err("Blocks and turns cannot be fair".into());
                }
                let (acked, rows) = if op == "turnEvent" && !a[2].is_null() {
                    self.turn_single(l, name, text(&a[2])?.parse()?, read)?
                } else {
                    let (acked, expected) = if op == "turnEventBlocks" {
                        self.ack_blocks(l, name, &a[2], Settlement::Turn)?
                    } else {
                        (0, 0)
                    };
                    let rows = if acked == expected {
                        self.consume_with(l, name, n, read)?
                    } else {
                        vec![]
                    };
                    (acked, rows)
                };
                if one {
                    let event = rows
                        .first()
                        .map(|e| delivery(e, &mut data))
                        .transpose()?
                        .unwrap_or_default();
                    if op == "turnEvent" {
                        json!({"event":event,"acknowledged":acked==1})
                    } else {
                        event
                    }
                } else if op == "consumeEvents" {
                    Value::Array(
                        rows.iter()
                            .map(|e| delivery(e, &mut data))
                            .collect::<Result<_>>()?,
                    )
                } else {
                    let blocks = self.blocks(l, name, &rows, &mut data)?;
                    if op == "turnEventBlocks" {
                        json!({"acknowledged":acked,"blocks":blocks})
                    } else {
                        blocks
                    }
                }
            }
            "ackEventBlocks" => json!(
                self.ack_blocks(lane(&a[0])?, text(&a[1])?, &a[2], Settlement::Ack)?
                    .0
            ),
            "consumeEventPages" => {
                self.event_pages(text(&a[0])?, &a[1], index(&a[2])?, &a[3], &mut data)?
            }
            "turnEventPages" => {
                let group = text(&a[0])?;
                let (n, want) = self.ack_pages(group, &a[1], Settlement::Turn)?;
                let pages = if n == want {
                    self.event_pages(group, &a[2], index(&a[3])?, &a[4], &mut data)?
                } else {
                    json!([])
                };
                json!({"acknowledged":n,"pages":pages})
            }
            "ackEventPages" => json!(self.ack_pages(text(&a[0])?, &a[1], Settlement::Ack)?.0),
            "consumeFanoutBlocks" => {
                self.fanout(Some(lane(&a[0])?), index(&a[1])?, &a[2], false, &mut data)?
            }
            "consumeReadyFanoutBlocks" | "consumeReadyFanoutPages" => self.fanout(
                None,
                index(&a[0])?,
                &a[1],
                op.ends_with("Blocks"),
                &mut data,
            )?,
            "turnReadyFanoutPages" => {
                let (n, want) = self.joint_pages_ack(&a[0])?;
                let pages = if n == want {
                    self.fanout(None, index(&a[1])?, &a[2], false, &mut data)?
                } else {
                    json!([])
                };
                json!({"acknowledged":n,"pages":pages})
            }
            "ackFanoutBlocks" => json!(self.joint_ack(lane(&a[0])?, &a[1])?.0),
            "ackReadyFanoutPages" => json!(self.joint_pages_ack(&a[0])?.0),
            "turnFanout" => self.turn_joint(lane(&a[0])?, &a[1], &a[2], &mut data)?,
            _ => return Err("Unknown event operation".into()),
        };
        Ok(RuntimeReply {
            value,
            data: data.into(),
        })
    }
}
