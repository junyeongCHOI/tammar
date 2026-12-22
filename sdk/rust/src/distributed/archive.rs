use super::s3::Sink;
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use flate2::{read::GzDecoder, write::GzEncoder, Compression};
use sha2::Sha256;
use std::io::Read;
/// Durable object storage. Verify a previously written page before returning its receipt.
pub trait ArchiveSink: Send + Sync {
    fn bucket(&self) -> &str;
    fn prefix(&self) -> &str;
    /// Create once. Never overwrite an existing object.
    fn put(&self, checkpoint: &Value, gzip: &[u8]) -> Result<()>;
    /// Return None only when the page is absent.
    fn head(&self, checkpoint: &Value) -> Result<Option<Value>>;
    /// Delete only the version identified by this receipt or abandoned checkpoint.
    fn delete(&self, receipt: &Value) -> Result<()>;
    /// Whether read_page works. Enables restore on resume.
    fn readable(&self) -> bool {
        false
    }
    /// Return the gzip page of a receipt from head, or None when the page is gone.
    fn read_page(&self, _receipt: &Value) -> Result<Option<Vec<u8>>> {
        Err("This archive sink cannot read pages".into())
    }
}
impl ArchiveSink for Sink {
    fn bucket(&self) -> &str {
        &self.bucket
    }
    fn prefix(&self) -> &str {
        &self.prefix
    }
    fn put(&self, c: &Value, gzip: &[u8]) -> Result<()> {
        Sink::put(self, c, gzip)
    }
    fn head(&self, c: &Value) -> Result<Option<Value>> {
        Sink::head(self, c)
    }
    fn delete(&self, c: &Value) -> Result<()> {
        Sink::delete(self, c)
    }
    fn readable(&self) -> bool {
        true
    }
    fn read_page(&self, receipt: &Value) -> Result<Option<Vec<u8>>> {
        Sink::read_page(self, receipt)
    }
}
fn verified(sink: &dyn ArchiveSink, checkpoint: &Value) -> Result<Option<Value>> {
    if checkpoint["bucket"] != sink.bucket()
        || !text(&checkpoint["key"])?.starts_with(sink.prefix())
    {
        return Err("Archive destination changed".into());
    }
    let Some(receipt) = sink.head(checkpoint)? else {
        return Ok(None);
    };
    if receipt["bucket"] != checkpoint["bucket"]
        || receipt["key"] != checkpoint["key"]
        || STANDARD.decode(text(&receipt["checksumSHA256"])?)?.len() != 32
        || index(&receipt["length"])? == 0
    {
        return Err("Invalid archive receipt".into());
    }
    Ok(Some(receipt))
}

const KEY: &[&str] = &["legacy:ready", "legacy:dead", "retention:expiry"];
const MAX: usize = (64 << 20) + 131104;
const HOUR: u64 = 3600000;
fn identify(t: &Value) -> Result<Value> {
    let kind = text(&t["kind"])?;
    if kind == "group" {
        let key = text(&t["key"])?;
        if !control::key_valid(key, true) {
            return Err("Invalid group".into());
        }
        return Ok(json!({"id":format!("g:{key}"),"key":key,"kind":kind}));
    }
    let l = lane(&t["lane"])?.to_string();
    if kind == "dlq" && t["group"].is_null() {
        return Ok(json!({"id":format!("l:{l}"),"lane":l,"kind":"dlq"}));
    }
    let name = text(&t["group"])?;
    check_name(name)?;
    let (code, k) = match kind {
        "consumer" => ("p", "group"),
        "dlq" => ("d", "dlq"),
        _ => return Err("Invalid retention target".into()),
    };
    Ok(json!({"id":format!("{code}:{l}:{name}"),"lane":l,"name":name,"kind":k}))
}
fn source(namespace: &str, shard: usize, job: &Value, route: &Value) -> Result<Value> {
    let mut v = json!({"kind":job["kind"],"namespace":namespace,"queue":text(&route["lane"])?,"shard":shard});
    if route["name"].is_string() {
        v["group"] = route["name"].clone();
    }
    Ok(v)
}
fn hex(v: &Value) -> String {
    format!("{:x}", Sha256::digest(v.to_string()))
}
fn header(v: &Value) -> Result<Vec<u8>> {
    let b = serde_json::to_vec(v)?;
    if b.len() > 65536 {
        return Err("Archive header too large".into());
    }
    Ok(b)
}
fn bounded(v: &Value, k: &str, d: usize, min: usize, max: usize) -> Result<usize> {
    let n = v.get(k).map(index).transpose()?.unwrap_or(d);
    if n < min || n > max {
        return Err(format!("Invalid {k}").into());
    }
    Ok(n)
}
impl DistributedQueue {
    pub(super) fn set_policy(&self, target: Value, policy: Value) -> Result<()> {
        let mut data = identify(&target)?;
        let action = text(&policy["action"])?;
        if !matches!(action, "keep" | "archive" | "discard") {
            return Err("Invalid retention action".into());
        }
        data["action"] = json!(action);
        data["revision"] = json!(Uuid::new_v4());
        data["afterMs"] = json!(bounded(
            &policy,
            "afterMs",
            HOUR as usize,
            0,
            3650 * 24 * HOUR as usize
        )?);
        if let Some(hours) = policy.get("retentionHours") {
            let n = hours.as_f64().ok_or("Invalid retention duration")?;
            let ms = (n * HOUR as f64).round() as u64;
            if action != "archive" || ms == 0 || ms > MAX_MS || ms as f64 / HOUR as f64 != n {
                return Err("Invalid archive duration".into());
            }
            data["duration"] = json!(ms);
        }
        self.0.t.edit("g:retention", json!({"policy":data}))?;
        self.0.retention_enabled.store(true, Ordering::Release);
        self.0.retention_idle.lock().unwrap().reset();
        Ok(())
    }
    pub(super) fn policy(&self, target: Value) -> Result<Value> {
        self.check()?;
        let data = json_reply(self.retire_call(
            0,
            "r:policy",
            json!({"shard":0,"id":identify(&target)?["id"]}),
        )?)?;
        if data.is_null() {
            return Ok(json!({"action":"keep","afterMs":HOUR}));
        }
        let mut v = json!({"action":data["action"],"afterMs":data["afterMs"]});
        if let Some(n) = data["duration"].as_u64() {
            v["retentionHours"] = json!(n as f64 / HOUR as f64)
        }
        Ok(v)
    }
    fn retire_call(&self, i: usize, op: &str, p: Value) -> Result<Reply> {
        self.settling(i)?.execute(op, p, &[], KEY)
    }
    pub(super) fn retention(&self, pages: usize, auto: bool) -> Result<Value> {
        self.check()?;
        if !(1..=1024).contains(&pages) {
            return Err("Invalid pages".into());
        }
        let mut cursor = self.0.archives.lock().unwrap();
        let opts = &self.0.t.opts;
        let s = opts.get("s3").unwrap_or(&opts["retention"]);
        let r = &opts["retention"];
        let sink = self.0.sink.as_deref();
        let bundle = bounded(s, "bundleBytes", 8 << 20, 0, 1 << 30)?;
        let wait = bounded(s, "bundleWaitMs", 25, 0, 30000)?;
        let memory = bounded(r, "memoryBudgetBytes", 64 << 20, 24 << 20, 1 << 30)?;
        let limit = bounded(
            r,
            "pageSize",
            if sink.is_some() && bundle > 0 {
                512
            } else {
                128
            },
            1,
            512,
        )?;
        let max = bounded(s, "maxPageBytes", MAX, 1, 1 << 30)?.min(memory);
        let mut budget = bounded(r, "pageBytes", 4 << 20, 1, 32 << 20)?
            .min(memory / 4)
            .min(max);
        if bundle > 0 {
            budget = budget.min(bundle)
        }
        let mut scanned = 0;
        let mut archived = 0;
        let mut discarded = 0;
        let mut deleted = 0;
        // Leave a shard after one full turn of its policies finds nothing.
        let mut left: Vec<_> = if auto && opts.get("workerGroup").is_some() {
            self.assigned_shards()?
        } else {
            (0..self.n()).map(|i| i as u8).collect()
        };
        let mut from = HashMap::new();
        let (mut visits, mut turns) = (0, 0);
        let mut checked = HashSet::new();
        while visits < pages && !left.is_empty() && !self.0.closed.load(Ordering::Acquire) {
            let at = *cursor % left.len();
            let i = left[at] as usize;
            *cursor = cursor.wrapping_add(1);
            if let Some(sink) = sink {
                if !checked.contains(&i) {
                    let due = rows(self.retire_call(i, "r:due", json!({"shard":i,"limit":4}))?)?;
                    if due.len() < 4 {
                        checked.insert(i);
                    }
                    for obj in due {
                        let receipt = String::from_utf8(bytes(obj)?)?;
                        let args = json!({"shard":i,"receipt":receipt});
                        if let Err(e) = sink.delete(&serde_json::from_str(&receipt)?) {
                            self.retire_call(i, "r:defer", args)?;
                            return Err(e);
                        }
                        deleted += number(self.retire_call(i, "r:deleted", args)?)?;
                    }
                }
            }
            let token = Uuid::new_v4();
            let place = from.get(&i).map_or("", String::as_str);
            let job=json_reply(self.retire_call(i,"r:next",json!({"shard":i,"token":token,"archive":sink.is_some(),"bundle":sink.is_some()&&bundle>0,"limit":limit,"budget":budget,"leaseMs":120000,"from":place}))?)?;
            if job["id"].is_null() {
                if let Some(next) = job["from"].as_str().filter(|_| turns < 1024) {
                    turns += 1;
                    from.insert(i, next.to_string());
                } else if sink.is_none() || checked.contains(&i) {
                    left.remove(at);
                }
                continue;
            }
            scanned += 1;
            // Discarding uploads nothing, so it does not use up a timer sweep.
            if !auto || job["action"] == "archive" {
                visits += 1;
            }
            let key = json!({"id":job["id"],"token":token,"shard":i});
            let work = Lease {
                queue: self,
                key: &key,
                job: &job,
                i,
            };
            let result = if job["action"] == "discard" {
                work.request(work.op(), json!({})).and_then(number)
            } else if let Some(sink) = sink {
                work.archive(sink, if auto && bundle > 0 { wait } else { 0 }, memory, max)
            } else {
                Err("Archive sink required".into())
            };
            self.retire_call(i, "r:release", key)?;
            let n = result?;
            if job["action"] == "discard" {
                discarded += n;
            } else {
                archived += n;
            }
            // Past the page limit, finish the current turn of the policies without starting another.
            if n > 0 && scanned <= pages {
                from.remove(&i);
            } else {
                from.entry(i)
                    .or_insert_with(|| format!("\0{}", job["id"].as_str().unwrap_or_default()));
            }
        }
        Ok(
            json!({"scanned":scanned,"archived":archived,"discarded":discarded,"expiredObjects":deleted}),
        )
    }
}
struct Lease<'a> {
    queue: &'a DistributedQueue,
    key: &'a Value,
    job: &'a Value,
    i: usize,
}
impl Lease<'_> {
    fn op(&self) -> &'static str {
        if !self.job["gid"].is_null() && self.job["gid"] != false {
            "e:retire"
        } else {
            "l:retire"
        }
    }
    fn request(&self, op: &str, fields: Value) -> Result<Reply> {
        self.send(op, fields, KEY)
    }
    fn send(&self, op: &str, mut fields: Value, indexes: &[&str]) -> Result<Reply> {
        fields
            .as_object_mut()
            .unwrap()
            .extend(self.key.as_object().unwrap().clone());
        self.queue
            .settling(self.i)?
            .execute(op, fields, &[], indexes)
    }
    fn cancel(&self) -> Result<usize> {
        self.request("r:cancel", json!({}))?;
        Ok(0)
    }
    fn commit(&self, mut receipt: Value, digest: &str, count: usize) -> Result<usize> {
        let mut p = json!({"stamp":digest,"count":count});
        if let Some(duration) = self.job["duration"].as_u64() {
            let t = (now() as u64).checked_add(duration).ok_or(INVALID)?;
            receipt["expiresAt"] = json!(t);
            p["expires"] = json!(t);
            p["receipt"] = json!(receipt.to_string());
        }
        let id = text(&self.job["id"])?;
        // A paused subscription's pages stay listed so that resuming can restore them.
        let n = number(
            if id.starts_with("p:") && self.queue.0.sink.as_ref().is_some_and(|s| s.readable()) {
                p["archived"] = json!(receipt.to_string());
                let archived = format!("archived:{id}");
                self.send(self.op(), p, &[KEY[0], KEY[1], KEY[2], &archived])?
            } else {
                self.request(self.op(), p)?
            },
        )?;
        if n == 0 {
            return self.cancel();
        }
        Ok(n)
    }
    fn archive(
        &self,
        sink: &dyn ArchiveSink,
        wait: usize,
        memory: usize,
        max: usize,
    ) -> Result<usize> {
        let job = self.job;
        let previous = &job["checkpoint"];
        if previous.is_object() {
            if let Some(receipt) = verified(sink, previous)? {
                return self.commit(receipt, text(&job["digest"])?, index(&job["limit"])?);
            }
        }
        let collect = wait > 0 && job["digest"].is_null();
        let mut preview = self.request(
            self.op(),
            json!({"stream":true,"memory":memory,"collect":collect}),
        )?;
        if collect && matches!(preview, Reply::Int(-1)) {
            thread::sleep(Duration::from_millis(wait as u64));
            preview = self.request(self.op(), json!({"stream":true,"memory":memory}))?;
        }
        if matches!(preview, Reply::Int(_)) {
            return if job["digest"].is_null() {
                Ok(0)
            } else {
                self.cancel()
            };
        }
        let mut data = rows(preview)?;
        let digest = String::from_utf8(bytes(take(&mut data, 0))?)?;
        if job["digest"].is_string() && job["digest"] != digest {
            return self.cancel();
        }
        let entries = rows(take(&mut data, 1))?;
        let count = entries.len();
        let mut bodies = rows(take(&mut data, 2))?;
        let mut descriptors = rows(take(&mut data, 4))?;
        let id = hex(&json!([
            job["id"],
            job["revision"],
            job["generation"],
            job["page"],
            digest
        ]));
        let namespace = &self.queue.0.t.name;
        let bundle = job["sources"].is_array();
        let mut routes = Vec::new();
        let mut counts = Vec::new();
        if bundle {
            for v in list(&job["sources"])? {
                routes.push(source(namespace, self.i, job, v)?);
                counts.push(0);
            }
        }
        let mut records = Vec::with_capacity(count);
        for row in entries {
            let mut info = rows(row)?;
            let m = json_reply(take(&mut info, 0))?;
            let slot = number(take(&mut info, 1))?.checked_sub(1).ok_or(INVALID)?;
            let route = if bundle {
                let ix = number(take(&mut info, 2))?.checked_sub(1).ok_or(INVALID)?;
                *counts.get_mut(ix).ok_or(INVALID)? += 1;
                Some(routes.get(ix).ok_or(INVALID)?)
            } else {
                None
            };
            records.push((m, slot, route));
        }
        let first = if bundle {
            records.first().and_then(|r| r.2).ok_or(INVALID)?.clone()
        } else {
            source(namespace, self.i, job, job)?
        };
        let h = json!({"id":id,"source":first});
        let scope = if bundle {
            json!([namespace, self.i])
        } else {
            first
        };
        let path = format!(
            "{}{}/{}/{}.tma.gz",
            sink.prefix(),
            if bundle {
                "bundle"
            } else {
                text(&job["kind"])?
            },
            hex(&scope),
            hex(&h)
        );
        let mut encoder = GzEncoder::new(Vec::new(), Compression::new(3));
        let mut sha = Sha256::new();
        let mut size = 0;
        let mut write = |data: &[u8]| -> Result<()> {
            size += data.len();
            if size > max {
                return Err("Archive page exceeds budget".into());
            }
            sha.update(data);
            encoder.write_all(data)?;
            Ok(())
        };
        write(if bundle {
            b"TAMMAR-ARCHIVE/2\n"
        } else {
            b"TAMMAR-ARCHIVE/1\n"
        })?;
        let pre = header(&h)?;
        write(&(pre.len() as u32).to_be_bytes())?;
        write(&pre)?;
        let mut cache = HashMap::new();
        let mut codec = codec::Codec::new()?;
        let mut variants: HashMap<(Value, Value, [u8; 32]), (usize, Value)> = HashMap::new();
        for (i, (meta, slot, route)) in records.iter().enumerate() {
            if let std::collections::hash_map::Entry::Vacant(entry) = cache.entry(*slot) {
                let mut descriptor = rows(take(&mut descriptors, *slot))?;
                let len = number(take(&mut descriptor, 0))?;
                if len > MAX_FRAME + 18 {
                    return Err("Archive body exceeds frame budget".into());
                }
                let raw = if bodies.is_empty() {
                    let mut wire = Vec::with_capacity(len);
                    while wire.len() < len {
                        let n = (len - wire.len()).min(2 << 20);
                        let part = bytes(self.request(
                            "r:chunk",
                            json!({"stamp":digest,"index":slot+1,"offset":wire.len(),"length":n}),
                        )?)?;
                        if part.len() != n {
                            return Err(INVALID.into());
                        }
                        wire.extend(part)
                    }
                    wire
                } else {
                    bytes(take(&mut bodies, *slot))?
                };
                if raw.len() != len
                    || format!("{:x}", Sha1::digest(&raw)).as_bytes()
                        != bytes(take(&mut descriptor, 1))?
                {
                    return Err("Archive body changed".into());
                }
                let parts = if meta[9].is_number() {
                    codec.unpack(raw)?
                } else {
                    let text = matches!(meta[1].as_str(), Some("t" | "T"))
                        && route.unwrap_or(&h["source"])["group"].is_null();
                    vec![super::legacy::decode(
                        &mut codec,
                        raw,
                        meta[8] == true && meta[13] != true,
                        text,
                    )?]
                };
                entry.insert(parts);
            }
            let mut payload = cache[slot]
                .get(meta[9].as_u64().unwrap_or(0) as usize)
                .ok_or(INVALID)?
                .as_ref();
            let mut fields = json!({});
            for (k, j) in [
                ("type", 1),
                ("scheduledAt", 2),
                ("expiresAt", 3),
                ("attempt", 4),
                ("failedAt", 5),
                ("reason", 6),
                ("worker", 7),
                ("block", 10),
                ("slot", 11),
                ("error", 12),
                ("payloadExpired", 13),
            ] {
                if !meta[j].is_null() && meta[j] != false {
                    fields[k] = meta[j].clone()
                }
            }
            if !job["key"].is_null() {
                fields["groupKey"] = job["key"].clone()
            }
            let mut rec = json!({"id":meta[0],"metadata":fields});
            if let Some(src) = route {
                rec["source"] = (*src).clone();
                if !payload.is_empty() {
                    let key = (
                        src["queue"].clone(),
                        meta[0].clone(),
                        Sha256::digest(payload).into(),
                    );
                    let (idx, group) = variants
                        .entry(key)
                        .or_insert_with(|| (i, src["group"].clone()));
                    if *group != src["group"] {
                        rec["payloadRef"] = json!(*idx);
                        payload = &[];
                    }
                }
            }
            let head = header(&rec)?;
            write(&(head.len() as u32).to_be_bytes())?;
            write(&(payload.len() as u32).to_be_bytes())?;
            write(&head)?;
            write(payload)?;
        }
        let compressed = encoder.finish()?;
        let checkpoint = json!({"bucket":sink.bucket(),"key":path,"length":compressed.len(),"checksumSHA256":STANDARD.encode(Sha256::digest(&compressed)),"sourceChecksumSHA256":STANDARD.encode(sha.finalize()),"sourceLength":size});
        if previous.is_object()
            && ["bucket", "key", "sourceChecksumSHA256"]
                .iter()
                .any(|k| previous[*k] != checkpoint[*k])
        {
            return Err("Archive retry changed identity".into());
        }
        let mut stage = json!({"digest":digest,"count":count,"checkpoint":checkpoint});
        if bundle {
            stage["counts"] = json!(counts);
        }
        if number(self.request("r:stage", stage)?)? != 1 {
            return Err("Archive lease lost".into());
        }
        sink.put(&checkpoint, &compressed)?;
        self.commit(
            verified(sink, &checkpoint)?.ok_or("Missing archive after upload")?,
            &digest,
            count,
        )
    }
}
pub(super) fn read(wire: &[u8]) -> Result<RuntimeReply> {
    let mut data = Vec::new();
    GzDecoder::new(wire)
        .take(MAX as u64 + 1)
        .read_to_end(&mut data)?;
    if data.len() > MAX {
        return Err("Archive exceeds limit".into());
    }
    let version = match data.get(..17) {
        Some(b"TAMMAR-ARCHIVE/1\n") => 1,
        Some(b"TAMMAR-ARCHIVE/2\n") => 2,
        _ => return Err("Invalid archive format".into()),
    };
    let word = |i| -> Result<usize> {
        Ok(u32::from_be_bytes(data.get(i..i + 4).ok_or(INVALID)?.try_into()?) as usize)
    };
    let parse = |i, n| -> Result<Value> {
        if n > 65536 {
            return Err(INVALID.into());
        }
        Ok(serde_json::from_slice(data.get(i..i + n).ok_or(INVALID)?)?)
    };
    let head = word(17)?;
    let mut v = parse(21, head)?;
    if !v["id"].is_string() || !v["source"]["queue"].is_string() {
        return Err(INVALID.into());
    }
    let mut pos = 21 + head;
    let mut records: Vec<Value> = Vec::new();
    while pos < data.len() {
        let n = word(pos)?;
        let len = word(pos + 4)?;
        let mut rec = parse(pos + 8, n)?;
        pos += 8 + n;
        if pos + len > data.len() || !rec["id"].is_string() || records.len() >= 100000 {
            return Err(INVALID.into());
        }
        if version == 2 {
            let s = &rec["source"];
            if ["namespace", "shard", "kind"]
                .iter()
                .any(|k| s[*k] != v["source"][*k])
                || !s["queue"].is_string()
                || records.is_empty() && s != &v["source"]
            {
                return Err("Invalid archive source".into());
            }
        }
        if let Some(r) = rec.get("payloadRef") {
            let i = index(r)?;
            let orig = records.get(i).ok_or(INVALID)?;
            if version != 2
                || len != 0
                || records.len() - i >= 8192
                || orig["id"] != rec["id"]
                || orig["source"]["queue"] != rec["source"]["queue"]
                || orig["source"]["group"] == rec["source"]["group"]
                || orig.get("payloadRef").is_some()
                || orig["payload"]["$b"] == 0
            {
                return Err(INVALID.into());
            }
            rec["payload"] = orig["payload"].clone();
        } else {
            rec["payload"] = json!({"$o":pos,"$b":len})
        }
        records.push(rec);
        pos += len;
    }
    v["version"] = json!(version);
    v["records"] = Value::Array(records);
    Ok(RuntimeReply {
        value: v,
        data: data.into(),
    })
}
