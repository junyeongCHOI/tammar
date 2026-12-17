use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use sha2::Sha256;
use std::borrow::Cow;

const INDEXES: &[&str] = &["legacy:ready", "legacy:dead"];
const TIMEOUT: u64 = 900000;

pub(super) fn decode(
    codec: &mut codec::Codec,
    wire: Vec<u8>,
    encoded: bool,
    text: bool,
) -> Result<Bytes> {
    if text && encoded {
        if let Some(b) = wire.strip_prefix(b"~pqz1:z") {
            if b.len() > 4 * (MAX_FRAME + 18).div_ceil(3) {
                return Err(INVALID.into());
            }
            let v = codec.decode(STANDARD.decode(b)?, true, false)?;
            if v.contains(&0) {
                return Err(INVALID.into());
            }
            return Ok(v);
        }
        if wire.starts_with(b"~pqz1:r") {
            return Ok(Bytes::from(wire).slice(7..));
        }
        return Err(INVALID.into());
    }
    codec.decode(wire, encoded, false)
}
fn id(v: &Value) -> Result<Uuid> {
    Ok(text(v)?.parse()?)
}
fn slot(x: Uuid) -> u8 {
    Sha256::digest(x.as_bytes())[0] & 15
}
fn timestamp(v: &Value) -> Result<i64> {
    let n = ms(v)?;
    if n.unsigned_abs() > MAX_MS {
        return Err("Invalid time".into());
    }
    Ok(n)
}
fn positive(v: &Value, default: u64, max: u64) -> Result<u64> {
    let n = if v.is_null() {
        default
    } else {
        v.as_u64().ok_or("Expected an integer")?
    };
    if n == 0 || n > max {
        return Err("Invalid limit or time".into());
    }
    Ok(n)
}
fn reason(v: &Value) -> Result<String> {
    let msg = text(v)?;
    if msg.trim().is_empty() || msg.contains('\0') {
        return Err("Invalid failure reason".into());
    }
    let units: Vec<_> = msg.encode_utf16().take(1024).collect();
    Ok(String::from_utf16_lossy(&units))
}
fn ticket(kind: &str, item: Uuid, r: Uuid) -> Value {
    json!({"d":format!("{kind}:{item}"),"r":r})
}
fn block_mode(scheduled: bool, buffered: bool) -> &'static str {
    match (scheduled, buffered) {
        (true, true) => "U",
        (true, false) => "B",
        (false, true) => "u",
        (false, false) => "b",
    }
}
fn encode<'a>(q: &mut Queue, b: &'a [u8], is_text: bool) -> Result<Cow<'a, [u8]>> {
    if b.len() > MAX_FRAME {
        return Err("Payload exceeds 16 MiB".into());
    }
    if q.options.compression {
        if let Some(z) = q.codec.compress(b)? {
            if !is_text {
                return Ok(Cow::Owned(z));
            }
            let n = 7 + 4 * z.len().div_ceil(3);
            if n + 32 <= b.len() {
                let mut out = String::with_capacity(n);
                out.push_str("~pqz1:z");
                STANDARD.encode_string(z, &mut out);
                return Ok(Cow::Owned(out.into_bytes()));
            }
        }
        if is_text && b.starts_with(b"~pqz1:") {
            return Ok(Cow::Owned([b"~pqz1:r".as_slice(), b].concat()));
        }
    }
    Ok(Cow::Borrowed(b))
}
#[derive(Default)]
struct Batch<'a> {
    rows: Vec<Value>,
    bodies: Vec<Cow<'a, [u8]>>,
}
impl DistributedQueue {
    fn legacy_owner(&self, v: &Value) -> Result<usize> {
        if self.0.t.layout.is_empty() {
            return Ok(0);
        }
        let i = id(v)?.as_bytes()[0] as usize;
        if i >= self.n() {
            return Err("Invalid receipt owner".into());
        }
        Ok(i)
    }
    fn put_legacy(&self, op: &str, a: &Value, tail: &[u8]) -> Result<Value> {
        let route = lane(&a[0])?.to_string();
        let kind = match op {
            "enqueue" | "enqueueBatch" => "t",
            "putOne" => "o",
            "enqueueBlock" | "sendAtBlock" => "b",
            _ => "u",
        };
        let one = matches!(op, "enqueue" | "putOne" | "sendAt");
        let fixed = kind == "b";
        let is_text = kind == "t";
        let payloads = if one {
            std::slice::from_ref(&a[2])
        } else {
            list(&a[2])?
        };
        let n = payloads.len();
        if n == 0 || n > if is_text { 10000 } else { 1000 } {
            return Err("Invalid batch size".into());
        }
        let ids = if one || fixed {
            std::slice::from_ref(&a[1])
        } else {
            list(&a[1])?
        };
        let scheduled = op.starts_with("sendAt") || op == "putOne";
        let at = if scheduled { &a[3] } else { &Value::Null };
        if ids.len() != if fixed { 1 } else { n }
            || at
                .as_array()
                .is_some_and(|v| v.len() != n || op != "sendAtBatch")
        {
            return Err("Mismatched arrays".into());
        }
        let ttl = &a[if scheduled { 4 } else { 3 }];
        let mut p = json!({"lane":route});
        if !ttl.is_null() {
            p["ttl"] = json!(positive(ttl, 0, MAX_MS)?);
        }
        let mut batches = HashMap::new();
        let mut groups = HashMap::new();
        let mut digest = Sha256::new();
        let mut size = 0;
        let mut prior = None;
        let upper = kind.to_uppercase();
        let _guard = self.0.auto.reserve(
            n,
            if is_text {
                payloads
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::len)
                    .sum()
            } else {
                tail.len()
            },
        )?;
        let mut encoder = self.node(owner(id(&ids[0])?, self.n()))?;
        let mut base = Sha256::new();
        for (i, v) in payloads.iter().enumerate() {
            let item = id(&ids[if fixed { 0 } else { i }])?;
            let raw = if is_text {
                let s = text(v)?;
                if s.contains('\0') {
                    return Err("NUL in text".into());
                }
                s.as_bytes()
            } else {
                RuntimeReply::part(v, tail)?
            };
            size += raw.len();
            if size > MAX_BATCH {
                return Err("Batch exceeds 64 MiB".into());
            }
            let when = if at.is_array() { &at[i] } else { at };
            let time = if op.starts_with("sendAt") || !when.is_null() {
                Some(timestamp(when)?)
            } else {
                None
            };
            let mode = if time.is_some() { upper.as_str() } else { kind };
            if i == 0 || time != prior {
                base = Sha256::new_with_prefix(serde_json::to_vec(&json!([route, mode, time]))?);
                prior = time;
            }
            let sig = STANDARD.encode(base.clone().chain_update(raw).finalize());
            let shard = owner(item, self.n());
            let batch = batches.entry(shard).or_insert_with(Batch::default);
            let wire = encode(&mut encoder, raw, is_text)?;
            let mut row = json!({});
            if matches!(wire, Cow::Owned(_)) {
                row["enc"] = json!(true)
            }
            batch.bodies.push(wire);
            if fixed {
                digest.update(sig.as_bytes());
            }
            if !fixed || i == 0 {
                let mut meta = json!({"d":format!("{kind}:{item}"),"m":mode,"sig":sig});
                if let Some(t) = time {
                    meta["at"] = json!(t)
                }
                let block = if fixed {
                    item
                } else if kind == "u" {
                    *groups.entry(time).or_insert_with(Uuid::new_v4)
                } else {
                    item
                };
                meta["s"] = json!(slot(block));
                if fixed || kind == "u" {
                    meta["b"] = json!(block);
                }
                if fixed {
                    p["fixed"] = meta;
                } else {
                    meta["id"] = json!(item);
                    if row["enc"] == true {
                        meta["enc"] = json!(true)
                    }
                    row = meta;
                }
            }
            batch.rows.push(row);
        }
        drop(encoder);
        if fixed {
            p["fixed"]["sig"] = json!(STANDARD.encode(digest.finalize()));
        }
        // Validate all shards before the first write. Never replay an uncertain reply.
        if batches.len() > 1 {
            for (&i, b) in &batches {
                let mut plan = p.clone();
                plan["rows"] = Value::Array(b.rows.clone());
                plan["validateOnly"] = json!(true);
                self.node(i)?.execute("l:put", plan, &[], INDEXES)?;
            }
        }
        let mut count = 0;
        for (i, b) in batches {
            let mut plan = p.clone();
            plan["rows"] = Value::Array(b.rows);
            let wires = b.bodies.iter().map(AsRef::as_ref).collect::<Vec<_>>();
            for r in rows(self.node(i)?.execute("l:put", plan, &wires, INDEXES)?)? {
                count += number(r)?;
            }
        }
        Ok(if one || fixed {
            json!(count > 0)
        } else {
            json!(count)
        })
    }
    fn settle_legacy(&self, op: &str, a: &Value) -> Result<Value> {
        if matches!(op, "ackBlock" | "ackItem" | "failItem" | "settle") {
            let state = self.resolve(&a[0])?;
            let mut block = state["block"].clone();
            let count = index(&state["count"])?;
            let owner = self.legacy_owner(&block["r"])?;
            let mut p = json!({});
            let item = op.ends_with("Item");
            if item {
                if index(&a[1])? >= count {
                    return Err("Item outside block".into());
                }
                block["index"] = a[1].clone();
                if op == "failItem" {
                    p["reason"] = json!(reason(&a[2])?);
                }
            }
            if op == "settle" && !a[1].is_null() {
                let mut seen = HashSet::new();
                let mut failed = vec![];
                for pair in list(&a[1])? {
                    let i = index(&pair[0])?;
                    if i >= count || !seen.insert(i) {
                        return Err("Invalid item index".into());
                    }
                    failed.push(json!([i, reason(&pair[1])?]));
                }
                if !failed.is_empty() {
                    p["failed"] = Value::Array(failed);
                }
            }
            p["block"] = block;
            let ok = number(self.node(owner)?.execute("l:settle", p, &[], INDEXES)?)? > 0;
            if !item {
                self.release_handle(&a[0]);
            }
            return Ok(json!(ok));
        }
        let multi = op == "ackBatch";
        let (items, rs) = if multi {
            (list(&a[0])?, list(&a[1])?)
        } else {
            (std::slice::from_ref(&a[0]), std::slice::from_ref(&a[1]))
        };
        if items.len() != rs.len() || items.is_empty() || items.len() > 10000 {
            return Err("Invalid receipt batch".into());
        }
        let mut seen = HashMap::new();
        let mut groups: HashMap<usize, Vec<Value>> = HashMap::new();
        let kind = if op.ends_with("One") { "o" } else { "t" };
        for (item, r) in items.iter().zip(rs) {
            let key = id(item)?;
            let receipt = id(r)?;
            if let Some(last) = seen.insert(key, receipt) {
                if last != receipt {
                    return Err("Conflicting receipts".into());
                }
                continue;
            }
            groups
                .entry(self.legacy_owner(r)?)
                .or_default()
                .push(ticket(kind, key, receipt));
        }
        let mut count = 0;
        for (i, group) in groups {
            let mut p = json!({"rows":group});
            if op.starts_with("fail") {
                p["reason"] = json!(reason(&a[2])?);
            }
            count += number(self.node(i)?.execute("l:settle", p, &[], INDEXES)?)?;
        }
        Ok(if multi {
            json!(count)
        } else {
            json!(count > 0)
        })
    }
    fn legacy_wait(&self, route: i64, buffered: bool, shard: &Value, max: &Value) -> Result<u64> {
        let mut delay = positive(max, 200, 1000)?;
        let mut p = json!({"lane":route.to_string(),"m":block_mode(true,buffered),"scheduled":true,"limit":delay});
        if !shard.is_null() {
            if index(shard)? > 15 {
                return Err("Invalid shard".into());
            }
            p["shard"] = shard.clone();
        }
        for i in self.assigned_shards()? {
            delay = delay.min(number(self.node(i as usize)?.execute(
                "l:wait",
                p.clone(),
                &[],
                INDEXES,
            )?)? as u64);
            if delay == 0 {
                break;
            }
        }
        Ok(delay)
    }
    fn legacy_read(&self, op: &str, a: &Value) -> Result<RuntimeReply> {
        let route = lane(&a[0])?;
        let defaults = if self.0.t.opts["fastSingle"] == true {
            1
        } else {
            1000
        };
        let cfg = match op {
            "turnOne" => {
                json!({"m":if a[2].as_bool().ok_or(INVALID)?{"O"}else{"o"},"shard":a[1],"prev":a[3],"timeoutMs":a[4]})
            }
            "turn" => json!({"m":"t","prev":a[1],"timeoutMs":a[2]}),
            "turnShard" => json!({"m":"t","shard":a[1],"prev":a[2],"timeoutMs":a[3]}),
            "consume" => json!({"m":"t","timeoutMs":a[1]}),
            "consumeBatch" => json!({"m":"t","limit":a[1],"timeoutMs":a[2]}),
            "consumeBlock" => json!({"m":"b","limit":a[1],"timeoutMs":a[2]}),
            "turnBlockShard" => {
                json!({"m":block_mode(a[3]["scheduled"]==true,a[3]["buffered"]!=false),"shard":a[1],"prev":a[2],"limit":a[3]["limit"],"timeoutMs":a[3]["timeoutMs"]})
            }
            "consumeScheduled" | "turnScheduled" => {
                let k = if op == "turnScheduled" { 2 } else { 1 };
                json!({"m":block_mode(true,a[k+2]!=false),"prev":if k==2{&a[1]}else{&Value::Null},"shard":a[k+3],"limit":a[k],"timeoutMs":a[k+1]})
            }
            "claim" => a[1].clone(),
            "waitScheduled" => {
                json!({"m":block_mode(true,a[1]["buffered"]!=false),"shard":a[1]["shard"],"limit":a[1]["limit"],"timeoutMs":a[1]["timeoutMs"]})
            }
            _ => return Err("Unknown claim".into()),
        };
        let m = text(&cfg["m"])?;
        let is_text = m == "t";
        let block = matches!(m, "u" | "U" | "B" | "b");
        let default = match op {
            "consumeBlock" => 1000,
            "turnScheduled" | "consumeScheduled" | "waitScheduled" => defaults,
            _ => 1,
        };
        let count = positive(&cfg["limit"], default, if is_text { 10000 } else { 1000 })? as usize;
        let timeout = positive(&cfg["timeoutMs"], TIMEOUT, MAX_MS)?;
        let mut p = json!({"lane":route.to_string(),"m":m,"limit":count,"scheduled":m.as_bytes()[0].is_ascii_uppercase(),"timeout":timeout,"decode":true});
        if !cfg["shard"].is_null() {
            if index(&cfg["shard"])? > 15 {
                return Err("Invalid shard".into());
            }
            p["shard"] = cfg["shard"].clone();
        }
        if op == "claim" {
            p["leaseClock"] = json!(true);
        }
        let wait = op == "waitScheduled";
        if wait {
            positive(&a[1]["maxPollMs"], 200, 1000)?;
        }
        let mut active = self.polling(None)?;
        let prev = &cfg["prev"];
        let mut settle_only = false;
        if !prev.is_null() {
            p["prev"] = if block {
                let stored = self.resolve(prev)?;
                if !stored["block"].is_object() {
                    return Err(INVALID.into());
                }
                stored["block"].clone()
            } else {
                ticket(
                    if is_text { "t" } else { "o" },
                    id(&prev["eventId"])?,
                    id(&prev["receipt"])?,
                )
            };
            let shard = self.legacy_owner(&p["prev"]["r"])? as u8;
            if let Some(k) = active.iter().position(|x| *x == shard) {
                active.rotate_left(k);
            } else {
                active = vec![shard];
                settle_only = true;
                p["limit"] = json!(0);
            }
        }
        let mut ack = false;
        let mut result = RuntimeReply::new(Value::Null);
        let mut data = Vec::new();
        'read: loop {
            for &i in &active {
                if !settle_only
                    && self.0.t.opts.get("workerGroup").is_some()
                    && !self.assigned_shards()?.contains(&i)
                {
                    break;
                }
                let mut q = self.node(i as usize)?;
                let tokens = (0..if is_text { count } else { 1 })
                    .map(|_| {
                        let mut b = *Uuid::new_v4().as_bytes();
                        if q.placement.is_some() {
                            b[0] = i;
                        }
                        json!(Uuid::from_bytes(b))
                    })
                    .collect();
                p["tokens"] = Value::Array(tokens);
                let mut r = rows(q.execute("l:get", p.clone(), &[], INDEXES)?)?;
                if p.get("prev").is_some() {
                    if block {
                        self.release_handle(prev);
                    }
                    p.as_object_mut().ok_or(INVALID)?.remove("prev");
                    let state = number(take(&mut r, 0))?;
                    ack = state != 0;
                    if state != 1 {
                        break 'read;
                    }
                }
                let group = rows(take(&mut r, 1))?;
                if group.is_empty() {
                    continue;
                }
                let mut items = Vec::with_capacity(group.len());
                let mut payloads = Vec::with_capacity(group.len());
                let mut meta = Value::Null;
                for raw in group {
                    let mut row = rows(raw)?;
                    let j = json_reply(take(&mut row, 0))?;
                    let b = decode(
                        &mut q.codec,
                        bytes(take(&mut row, 1))?,
                        j["enc"] == true,
                        is_text,
                    )?;
                    if block {
                        items.push(j["id"].clone());
                        payloads.push(marker(&mut data, &b)?);
                        if meta.is_null() {
                            meta = j;
                        }
                    } else {
                        let payload = if is_text {
                            json!(std::str::from_utf8(&b)?)
                        } else {
                            marker(&mut data, &b)?
                        };
                        let mut v = json!({"eventId":j["id"],"payload":payload,"receipt":j["r"],"expiresAt":date(j["exp"].as_i64()),"ackDueAt":date(j["due"].as_i64())});
                        if !is_text {
                            v["scheduledAt"] = date(j["at"].as_i64());
                        }
                        items.push(v);
                    }
                }
                result.value = if block {
                    let h=self.handle(json!({"block":{"b":meta["b"],"i":meta["i"],"r":meta["r"]},"count":items.len(),"due":meta["due"],"buffer":cfg["buffer"]}))?;
                    let v = json!({"$handle":h,"count":items.len(),"eventIds":items,"payloads":payloads,"blockId":meta["b"],"first":meta["i"],"receipt":meta["r"],"expiresAt":date(meta["exp"].as_i64()),"ackDueAt":date(meta["due"].as_i64()),"scheduledAt":date(meta["at"].as_i64()),"shard":meta["s"]});
                    if op == "claim" {
                        json!({"block":v,"clockMs":number(take(&mut r,2))?})
                    } else {
                        v
                    }
                } else if op == "consumeBatch" {
                    Value::Array(items)
                } else {
                    items.pop().ok_or(INVALID)?
                };
                break 'read;
            }
            if !wait || self.0.closed.load(Ordering::Acquire) {
                break;
            }
            let delay = self.legacy_wait(route, m == "U", &cfg["shard"], &a[1]["maxPollMs"])?;
            thread::sleep(Duration::from_millis(delay.max(1)));
            if self.0.closed.load(Ordering::Acquire) {
                break;
            }
            active = self.polling(None)?;
        }
        result.data = data.into();
        if op == "consumeBatch" && result.value.is_null() {
            result.value = json!([]);
        }
        if op.starts_with("turn") {
            result.value = if block {
                json!({"acknowledged":ack,"group":result.value})
            } else {
                json!({"acknowledged":ack,"message":result.value})
            };
        }
        Ok(result)
    }

    fn legacy_buffer(&self, a: &Value, tail: &[u8]) -> Result<RuntimeReply> {
        let mut config = self.resolve(&a[0])?;
        let route = lane(&config["lane"])?;
        let args = &a[2];
        match text(&a[1])? {
            "enqueue" => {
                let payload = RuntimeReply::part(&args[1], tail)?;
                let params =
                    json!([route,[args[0]],[{"$b":payload.len()}],config["at"],config["ttlMs"]]);
                let count = if config["at"].is_null() {
                    self.put_legacy(
                        "enqueueBuffered",
                        &json!([route, params[1], params[2], config["ttlMs"]]),
                        payload,
                    )?
                } else {
                    self.put_legacy("sendAtBatch", &params, payload)?
                };
                Ok(RuntimeReply::new(json!(count == 1)))
            }
            "claim" => {
                config["buffer"] = a[0]["$handle"].clone();
                self.legacy_read("claim", &json!([route, config]))
            }
            "settle" => {
                if self.resolve(&args[0])?["buffer"] != a[0]["$handle"] {
                    return Err("Invalid buffered claim".into());
                }
                Ok(RuntimeReply::new(self.settle_legacy("settle", args)?))
            }
            "close" | "flush" => {
                if a[1] == "close" {
                    self.release_handle(&a[0]);
                }
                Ok(RuntimeReply::new(Value::Null))
            }
            _ => Err("Unknown buffered operation".into()),
        }
    }
    fn legacy_dead(&self, a: &Value) -> Result<RuntimeReply> {
        let route = lane(&a[0])?.to_string();
        let n = positive(&a[1], 100, 1000)? as usize;
        let mut newest = std::collections::BTreeMap::new();
        for i in 0..self.n() {
            let mut q = self.node(i)?;
            let page = q.execute("l:dead", json!({"lane":route,"limit":n}), &[], INDEXES)?;
            for r in rows(page)? {
                let mut row = rows(r)?;
                let raw = String::from_utf8(bytes(take(&mut row, 0))?)?;
                newest.insert((raw, i), (take(&mut row, 1), take(&mut row, 2)));
                if newest.len() > n {
                    newest.pop_last();
                }
            }
        }
        let mut values = Vec::with_capacity(newest.len());
        let mut data = vec![];
        for ((key, i), (meta, wire)) in newest {
            let j = json_reply(meta)?;
            let key = if self.0.t.layout.is_empty() {
                key
            } else {
                format!("{i}:{key}")
            };
            let payload = if j["reason"] == "expired" {
                Value::Null
            } else {
                let txt = j["m"] == "t";
                let plain = decode(
                    &mut self.node(i)?.codec,
                    bytes(wire)?,
                    j["enc"] == true,
                    txt,
                )?;
                if txt {
                    json!(std::str::from_utf8(&plain)?)
                } else {
                    marker(&mut data, &plain)?
                }
            };
            values.push(json!({"id":key,"eventId":j["id"],"blockId":j["b"],"index":j["i"],
                "reason":j["reason"],"error":j["err"],"payload":payload,"scheduledAt":date(j["at"].as_i64()),
                "expiresAt":date(j["exp"].as_i64()),"ackDueAt":date(j["due"].as_i64()),"failedAt":date(j["failed"].as_i64())}));
        }
        Ok(RuntimeReply {
            value: Value::Array(values),
            data: data.into(),
        })
    }
    pub(super) fn legacy(&self, op: &str, a: &Value, tail: &[u8]) -> Result<RuntimeReply> {
        let v = match op {
            "shardFor" => json!(slot(id(&a[0])?)),
            "putOne" | "enqueue" | "enqueueBatch" | "enqueueBlock" | "enqueueBuffered"
            | "sendAt" | "sendAtBatch" | "sendAtBlock" => self.put_legacy(op, a, tail)?,
            "consume" | "consumeBatch" | "turn" | "turnOne" | "turnShard" | "consumeBlock"
            | "turnBlockShard" | "turnScheduled" | "consumeScheduled" | "waitScheduled" => {
                return self.legacy_read(op, a)
            }
            "ack" | "ackOne" | "fail" | "failOne" | "ackBatch" | "ackBlock" | "ackItem"
            | "failItem" => self.settle_legacy(op, a)?,
            "scheduleWaitMs" => {
                json!(self.legacy_wait(lane(&a[0])?, a[1] != false, &a[2], &a[3])?)
            }
            "legacyDeadLetters" => return self.legacy_dead(a),
            "discardLegacy" => {
                let raw = text(&a[1])?;
                let (i, key) = if self.0.t.layout.is_empty() {
                    (0, raw)
                } else {
                    let (shard, key) = raw.split_once(':').ok_or("Invalid dead letter id")?;
                    (shard.parse()?, key)
                };
                let p = json!({"lane":lane(&a[0])?.to_string(),"key":key});
                json!(number(self.node(i)?.execute("l:discard", p, &[], INDEXES)?)? == 1)
            }
            "buffered" | "bufferedAt" => {
                let at = if op == "bufferedAt" {
                    Some(timestamp(&a[1])?)
                } else {
                    None
                };
                let opts = &a[if at.is_some() { 2 } else { 1 }];
                if !opts["ttlMs"].is_null() {
                    positive(&opts["ttlMs"], 0, MAX_MS)?;
                }
                let token = self.handle(
                    json!({"lane":lane(&a[0])?,"at":at,"m":block_mode(at.is_some(),true),
                "timeoutMs":positive(&opts["timeoutMs"],TIMEOUT,MAX_MS)?,"ttlMs":opts["ttlMs"],
                "limit":positive(&opts["maxItems"],1000,1000)?}),
                )?;
                json!({"$handle":token})
            }
            "bufferedCall" => return self.legacy_buffer(a, tail),
            _ => return Err(format!("Unknown operation {op}").into()),
        };
        Ok(RuntimeReply::new(v))
    }
}
