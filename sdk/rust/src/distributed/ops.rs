use super::*;
use sha2::Sha256;
fn ordinal(i: i64) -> String {
    format!("{:020}", (i as u64) ^ (1 << 63))
}
fn checked_key(v: &Value, group: bool) -> Result<&str> {
    let k = text(v)?;
    if !control::key_valid(k, group) {
        return Err("Invalid group or quota key".into());
    }
    Ok(k)
}
fn keys(v: &Value, group: bool) -> Result<Vec<&str>> {
    let mut seen = HashSet::new();
    list(v)?
        .iter()
        .map(|v| {
            let k = checked_key(v, group)?;
            if !seen.insert(k) {
                return Err("Repeated key".into());
            }
            Ok(k)
        })
        .collect()
}
fn rate(c: &Value, s: &Value, unlimited: Value) -> Result<Value> {
    let seconds = s.as_u64().unwrap_or(1);
    if !(1..=2147483647).contains(&seconds) {
        return Err("Invalid window".into());
    }
    let capacity = if c.is_null() {
        unlimited
    } else {
        let n = lane(c)?;
        if n <= 0 || n == i64::MAX {
            return Err("Invalid capacity".into());
        }
        json!(n.to_string())
    };
    Ok(json!({"capacity":capacity,"seconds":seconds}))
}
impl DistributedQueue {
    pub(super) fn maintain(&self) -> Result<()> {
        let all = self.0.t.opts.get("workerGroup").is_none();
        let active = if all {
            (0..self.n()).map(|i| i as u8).collect()
        } else {
            self.assigned_shards()?
        };
        for i in active {
            let mut q = self.node(i as usize)?;
            for _ in 0..8 {
                if q.sweep(256)? < 256 {
                    break;
                }
            }
            q.call("g:maintain", json!({"limit":256,"background":true}), &[])?;
            q.execute(
                "l:tick",
                json!({"limit":1000}),
                &[],
                &["legacy:ready", "legacy:dead"],
            )?;
        }

        Ok(())
    }
    pub(super) fn handle(&self, v: Value) -> Result<String> {
        let mut all = self.0.handles.lock().unwrap();
        if all.len() >= 16384 {
            return Err("Close unused buffered lanes or worker controllers".into());
        }
        let token = Uuid::new_v4().to_string();
        all.insert(token.clone(), v);
        Ok(token)
    }
    // Claim tokens carry their own state, so an unsettled claim keeps nothing in the registry.
    pub(super) fn seal(&self, mut v: Value) -> String {
        v["q"] = json!(self.owner());
        v.to_string()
    }
    pub(super) fn resolve(&self, v: &Value) -> Result<Value> {
        let token = text(&v["$handle"])?;
        if token.starts_with('{') {
            let state: Value = serde_json::from_str(token)?;
            if state["q"] == self.owner() {
                return Ok(state);
            }
        } else if let Some(state) = self.0.handles.lock().unwrap().get(token) {
            return Ok(state.clone());
        }
        Err("Unknown claim".into())
    }
    fn owner(&self) -> usize {
        Arc::as_ptr(&self.0) as usize
    }
    pub(super) fn release_handle(&self, v: &Value) {
        if let Some(h) = v["$handle"].as_str() {
            self.0.handles.lock().unwrap().remove(h);
        }
    }
    fn fence(&self, op: &str, a: &Value) -> Result<Value> {
        let f = &self.0.t.opts["deliveryFence"];
        let key = text(&a[0])?;
        if key.len() != 64
            || !key
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        {
            return Err("Invalid delivery key".into());
        }
        let key = format!(
            "tammar:delivery:{}:{key}",
            f["namespace"].as_str().unwrap_or(&self.0.t.name)
        );
        let mut cmd = redis::cmd("SET");
        cmd.arg(key);
        if op == "reserveDelivery" {
            cmd.arg("pending").arg("NX").arg("GET");
        } else {
            cmd.arg("completed").arg("IFEQ").arg("pending").arg("GET");
            if let Some(v) = f.get("retentionMs") {
                let n = index(v)?;
                if n == 0 {
                    return Err("Invalid retention".into());
                }
                cmd.arg("PX").arg(n);
            }
        }
        let mut fence = self.0.fence.lock().unwrap();
        let result = router::command(fence.as_mut().ok_or("Missing delivery fence")?, &mut cmd)?;
        match result {
            Reply::Nil if op == "reserveDelivery" => Ok(json!("reserved")),
            Reply::BulkString(s) if s == b"completed" || s == b"pending" => {
                Ok(json!(std::str::from_utf8(&s)?))
            }
            _ => Err("Missing or invalid delivery reservation".into()),
        }
    }
    pub(super) fn dispatch(&self, op: &str, a: Value, tail: &[u8]) -> Result<RuntimeReply> {
        let t = &self.0.t;
        let edit = |op, p: Value| -> Result<Value> {
            t.edit(op, p)?;
            Ok(Value::Null)
        };
        let n = |i: usize, default: usize| {
            a.get(i)
                .filter(|v| !v.is_null())
                .map(index)
                .unwrap_or(Ok(default))
        };
        let v = match op {
            "assignedShards" => json!(self.assigned_shards()?),
            "refreshAssignment" => json!(self.refresh_assignment()?),
            "flush" => {
                self.flush()?;
                Value::Null
            }
            "warmup" => {
                for i in 0..self.n() {
                    router::command(&mut *self.node(i)?, &mut redis::cmd("PING"))?;
                }
                Value::Null
            }
            "storageStats" => self.stats()?,
            "newEventIds" => json!(self.new_event_ids(index(&a[0])?)?),
            "shardSlots" => json!(router::slots(index(&a[0])?, a[1].as_str())?),
            "shardIndex" | "generateShardId" => {
                let width = index(&a[1])?;
                if !(1..=256).contains(&width) {
                    return Err("Invalid shard width".into());
                }
                if op == "shardIndex" {
                    json!(owner(text(&a[0])?.parse()?, width))
                } else {
                    let id = index(&a[0])?;
                    if id >= width {
                        return Err("Invalid shard".into());
                    }
                    json!(router::new_id(id, width))
                }
            }
            "deliveryKey" => {
                let g = text(&a[1])?;
                check_name(g)?;
                let d = text(&a[2])?;
                if d.trim() != d || d.is_empty() || d.len() > 512 || d.chars().any(char::is_control)
                {
                    return Err("Invalid destination".into());
                }
                let scope = json!(["tammar-delivery-v1", t.name, lane(&a[0])?.to_string(), g, d]);
                let id: Uuid = text(&a[3])?.parse()?;
                json!(format!("{:x}", Sha256::digest(format!("{scope}{id}"))))
            }
            "reserveDelivery" | "completeDelivery" => self.fence(op, &a)?,
            "release" => {
                let mut handles = self.0.handles.lock().unwrap();
                for token in list(&a[0])? {
                    handles.remove(text(token)?);
                }
                Value::Null
            }
            "createLane" | "setLaneGroups" | "setLaneQuotas" | "attachGroup" | "detachGroup" => {
                let l = lane(&a[0])?;
                let mut p = json!({"lane":l.to_string(),"ordinal":ordinal(l)});
                let name = match op {
                    "createLane" => "g:lane",
                    "setLaneGroups" => "g:groups",
                    "setLaneQuotas" => "g:quotas",
                    "attachGroup" => "g:attach",
                    _ => "g:detach",
                };
                if matches!(op, "attachGroup" | "detachGroup") {
                    p["key"] = json!(checked_key(&a[1], true)?);
                } else if op == "createLane" && a[1].is_null() {
                    p["keys"] = json!([]);
                } else {
                    p["keys"] = json!(keys(&a[1], op == "setLaneGroups")?);
                }
                edit(name, p)?
            }
            "createGroup" | "setGroupRate" | "setQuota" | "resumeGroup"
                if op != "resumeGroup" || !a[1].is_null() =>
            {
                let (name, cap, window) = match op {
                    "createGroup" => ("g:create", &a[1], &a[2]),
                    "setGroupRate" => ("g:rate", &a[1], &a[2]),
                    "setQuota" => ("g:quota", &a[2], &a[1]),
                    _ => ("g:rate", &a[1]["capacity"], &a[1]["windowSeconds"]),
                };
                if op == "setQuota" && cap.is_null() {
                    return Err("Expected quota capacity".into());
                }
                let mut p = rate(cap, window, Value::Null)?;
                p["key"] = json!(checked_key(&a[0], op != "setQuota")?);
                if op == "resumeGroup" {
                    p["resume"] = json!(true)
                }
                edit(name, p)?
            }
            "deleteGroup"
            | "deleteQuota"
            | "configureFairConsume"
            | "setGroupState"
            | "pauseGroup"
            | "resumeGroup"
            | "setGroupHibernation"
            | "configureGroupScale" => {
                let key =
                    checked_key(&a[0], !matches!(op, "deleteQuota" | "configureFairConsume"))?;
                let mut p = json!({"key":key});
                let name = match op {
                    "deleteGroup" => "g:delete",
                    "deleteQuota" => "g:deleteQuota",
                    "configureFairConsume" => {
                        let mut children = if a[1].is_null() {
                            None
                        } else {
                            Some(keys(&a[1], true)?)
                        };
                        if let Some(c) = &mut children {
                            if !(2..=128).contains(&c.len()) || c.contains(&key) {
                                return Err("Invalid fair quota".into());
                            }
                            c.sort_unstable()
                        }
                        p["children"] = json!(children);
                        "g:fair"
                    }
                    "setGroupHibernation" => {
                        if !a[1].is_null() && index(&a[1])? > i32::MAX as usize {
                            return Err("Invalid delay".into());
                        }
                        p["afterSeconds"] = a.get(1).cloned().unwrap_or(json!(3600));
                        "g:delay"
                    }
                    "configureGroupScale" => {
                        if index(&a[1])? > 65536 {
                            return Err("Invalid quantum".into());
                        }
                        p["quantum"] = a[1].clone();
                        "g:scale"
                    }
                    _ => {
                        let state = match op {
                            "pauseGroup" => "PAUSED",
                            "resumeGroup" => "ACTIVE",
                            _ => text(&a[1])?,
                        };
                        if !matches!(
                            state,
                            "PAUSED" | "ACTIVE" | "DRAINING" | "STOPPED" | "CANCELLED"
                        ) {
                            return Err("Invalid state".into());
                        }
                        p["state"] = json!(state);
                        "g:state"
                    }
                };
                edit(name, p)?
            }
            "createConsumerGroup"
            | "deleteConsumerGroup"
            | "setConsumerFilters"
            | "setConsumerRate"
            | "pauseConsumerGroup"
            | "resumeConsumerGroup" => {
                let group = text(&a[1])?;
                check_name(group)?;
                let mut p = json!({"lane":lane(&a[0])?.to_string(),"name":group});
                let name = match op {
                    "createConsumerGroup" => {
                        let o = &a[2];
                        let mut cfg = rate(&o["capacity"], &o["windowSeconds"], json!(false))?;
                        let filters: Vec<String> = if o["filters"].is_null() {
                            vec!["*".into()]
                        } else {
                            serde_json::from_value(o["filters"].clone())?
                        };
                        cfg["filters"] = control::filters(&filters)?;
                        for (k, d, max) in [
                            ("ackTimeoutMs", 900000, 604800000),
                            ("maxRetries", 0, 100),
                            ("retryDelayMs", 1000, 604800000),
                            ("retryMaxMs", 300000, 604800000),
                        ] {
                            let v = o.get(k).map(index).transpose()?.unwrap_or(d);
                            if v > max || (k == "ackTimeoutMs" && v == 0) {
                                return Err("Invalid consumer policy".into());
                            }
                            cfg[k] = json!(v);
                        }
                        if index(&cfg["retryDelayMs"])? > index(&cfg["retryMaxMs"])? {
                            return Err("Invalid retry interval".into());
                        }
                        cfg["required"] = json!(o["required"] == true);
                        cfg["paused"] = json!(false);
                        cfg["used"] = json!("0");
                        p["config"] = cfg;
                        let v = t.edit("e:create", p)?;
                        return Ok(RuntimeReply::new(json!({"$i":v.trim_matches('"')})));
                    }
                    "deleteConsumerGroup" => {
                        t.edit("g:deleteConsumer", p)?;
                        // A deleted subscription cannot restore its archived pages.
                        self.forget_pages(lane(&a[0])?, group)?;
                        return Ok(RuntimeReply::new(Value::Null));
                    }
                    "setConsumerFilters" => {
                        p["filters"] = control::filters(&serde_json::from_value::<Vec<String>>(
                            a[2].clone(),
                        )?)?;
                        "e:filters"
                    }
                    "setConsumerRate" => {
                        p.as_object_mut().unwrap().extend(
                            rate(&a[2], &a[3], json!(false))?
                                .as_object()
                                .unwrap()
                                .clone(),
                        );
                        "e:rate"
                    }
                    _ => {
                        p["paused"] = json!(op == "pauseConsumerGroup");
                        if op == "resumeConsumerGroup" {
                            t.edit("e:pause", p)?;
                            self.resumed(lane(&a[0])?, group, a[2]["restore"] == true)?;
                            return Ok(RuntimeReply::new(Value::Null));
                        }
                        "e:pause"
                    }
                };
                edit(name, p)?
            }
            "groupInfo" | "groupHibernation" => {
                self.status(checked_key(&a[0], true)?, op == "groupInfo")?
            }
            "laneGroups" => {
                let data = json_reply(self.node(0)?.call(
                    "g:list",
                    json!({"lane":lane(&a[0])?.to_string()}),
                    &[],
                )?)?;
                if data.is_array() {
                    data
                } else {
                    json!([])
                }
            }
            "groupLanes" => {
                let key = checked_key(&a[0], true)?;
                let limit = a[1].get("limit").map(index).transpose()?.unwrap_or(10000);
                if !(1..=10000).contains(&limit) {
                    return Err("Invalid page size".into());
                }
                let mut after = a[1].get("after").map(lane).transpose()?.map(ordinal);
                let mut lanes = Vec::new();
                loop {
                    let page = json_reply(self.node(0)?.call(
                        "g:members",
                        json!({"key":key,"limit":limit,"after":after}),
                        &[],
                    )?)?;
                    let Some(arr) = page.as_array() else { break };
                    for k in arr {
                        let i = lane(k)?;
                        lanes.push(json!({"$i":i.to_string()}));
                        after = Some(ordinal(i));
                    }
                    if !a[1].is_null() || arr.len() < limit {
                        break;
                    }
                }
                Value::Array(lanes)
            }
            "maintainGroups" => {
                let mut data = Value::Null;
                for i in 0..self.n() {
                    let v = json_reply(self.node(i)?.call(
                        "g:maintain",
                        json!({"limit":n(0,1000)?}),
                        &[],
                    )?)?;
                    if data.is_null() {
                        data = v;
                    }
                }
                data
            }
            "maintainPersistence" => {
                self.maintain_persistence(a[0]["sweep"] == true)?;
                Value::Null
            }
            "restoreConsumerGroup" => {
                let r = self.restore_consumer_group(lane(&a[0])?, text(&a[1])?)?;
                json!({"restored":r.restored,"pending":r.pending})
            }
            "maintainConsumerEvents" | "maintainLegacy" => {
                let mut count = 0;
                for i in 0..self.n() {
                    let mut q = self.node(i)?;
                    count += if op == "maintainLegacy" {
                        number(q.execute(
                            "l:tick",
                            json!({"limit":n(0,1000)?}),
                            &[],
                            &["legacy:ready", "legacy:dead"],
                        )?)?
                    } else {
                        q.sweep(n(0, 1000)?)?
                    };
                }
                json!(count)
            }
            "redriveEvents" | "redriveEvent" | "discardEvents" | "discardEvent" => {
                let mut groups = vec![vec![]; self.n()];
                let one = !op.ends_with('s');
                let ids = if one {
                    std::slice::from_ref(&a[2])
                } else {
                    list(&a[2])?
                };
                limit(ids.len())?;
                for v in ids {
                    let id = text(v)?.parse()?;
                    groups[owner(id, self.n())].push(id)
                }
                let mut count = 0;
                for (i, ids) in groups.iter().enumerate() {
                    if !ids.is_empty() {
                        let mut q = self.node(i)?;
                        count += if op.starts_with("redrive") {
                            q.redrive_events(lane(&a[0])?, text(&a[1])?, ids)?
                        } else {
                            q.discard_events(lane(&a[0])?, text(&a[1])?, ids)?
                        };
                    }
                }
                if one {
                    json!(count == 1)
                } else {
                    json!(count)
                }
            }
            "setRetention" => {
                self.set_policy(a[0].clone(), a[1].clone())?;
                Value::Null
            }
            "getRetention" => self.policy(a[0].clone())?,
            "maintainRetention" => self.retention(n(0, 8)?, false)?,
            "readArchivePage" => return self.read_archive_page(RuntimeReply::part(&a[0], tail)?),
            "adaptiveWorkers" | "sampleWorkers" | "workersForCapacity" | "workerShards" => {
                self.workers(op, &a)?
            }
            _ if op.contains("Event") || op.contains("Fanout") || op == "deadLetters" => {
                return self.events(op, &a, tail)
            }
            _ => return self.legacy(op, &a, tail),
        };
        Ok(RuntimeReply::new(v))
    }
    fn status(&self, key: &str, info: bool) -> Result<Value> {
        let mut row = Value::Null;
        let mut used = 0i128;
        let mut revision = Reply::Nil;
        for i in 0..self.n() {
            let mut q = self.node(i)?;
            if info {
                let mut r = rows(q.call("g:info", json!({"keys":[key],"totals":i>0}), &[])?)?;
                let rev = take(&mut r, 1);
                if i == 0 {
                    revision = rev;
                } else if revision != rev {
                    return Err("Configuration changed during read".into());
                }
                let current = take(&mut r, 0);
                if i == 0 {
                    row = json_reply(current)?;
                    if !row.is_null() {
                        used = lane(&row["used"])? as i128;
                    }
                } else if matches!(current, Reply::Nil) != row.is_null() {
                    return Err("Inconsistent shard group".into());
                } else if !row.is_null() {
                    used += std::str::from_utf8(&bytes(current)?)?.parse::<i128>()?;
                }
            } else {
                let r = json_reply(q.call("g:sleep", json!({"key":key}), &[])?)?;
                if i > 0
                    && (r["state"] != row["state"]
                        || r["lanes"] != row["lanes"]
                        || r["afterSeconds"] != row["afterSeconds"])
                {
                    return Err("Inconsistent shard group".into());
                }
                if i == 0
                    || lane(&r["pending"]).unwrap_or(0) > lane(&row["pending"]).unwrap_or(0)
                    || (r["phase"] == "PAUSED" && row["phase"] == "HIBERNATED")
                {
                    row = r;
                }
            }
        }
        if row.is_null() {
            return Ok(row);
        }
        row["groupKey"] = json!(key);
        if info {
            row["used"] = json!({"$i":used.to_string()});
            row["windowSeconds"] = row["seconds"].clone();
            if !row["capacity"].is_null() {
                row["capacity"] = json!({"$i":lane(&row["capacity"])?.to_string()});
            }
            row["holdUntil"] = date(row["hold"].as_i64());
        } else {
            for k in ["lanes", "sleeping", "pending"] {
                row[k] = json!({"$i":lane(&row[k])?.to_string()});
            }
            for k in ["pausedAt", "dueAt"] {
                row[k] = date(row[k].as_i64());
            }
        }
        Ok(row)
    }
}
