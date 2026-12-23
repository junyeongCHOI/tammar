use super::*;

fn capacity(rate: Option<Rate>) -> Value {
    rate.map_or(Value::Null, |r| json!({"$i":r.capacity.to_string()}))
}
fn seconds(rate: Option<Rate>) -> u32 {
    rate.map_or(1, |r| r.window_seconds)
}
fn integer(v: &Value) -> Result<i64> {
    if let Some(n) = v.as_i64() {
        return Ok(n);
    }
    Ok(v["$i"].as_str().ok_or(INVALID)?.parse()?)
}
// Only transmit the opaque references when settling blocks.
fn refs(v: &Value) -> Value {
    match v {
        Value::Object(o) if o.contains_key("$handle") => json!({"$handle":v["$handle"]}),
        Value::Object(o) => Value::Object(o.iter().map(|(k, v)| (k.clone(), refs(v))).collect()),
        Value::Array(a) => Value::Array(a.iter().map(refs).collect()),
        _ => v.clone(),
    }
}

macro_rules! calls{
    ($($name:ident($($param:ident:$ty:ty),*) => $op:literal [$($arg:expr),*];)*)=>{
        $(pub fn $name(&self,$($param:$ty),*)->Result<RuntimeReply>{
            self.invoke($op,json!([$($arg),*]),&[])
        })*
    };
}
macro_rules! controls{
    ($($name:ident($($param:ident:$ty:ty),*) => $op:literal [$($arg:expr),*];)*)=>{
        $(pub fn $name(&self,$($param:$ty),*)->Result<()>{
            self.call($op,json!([$($arg),*]))?;
            Ok(())
        })*
    };
}

impl DistributedQueue {
    pub fn create_consumer_group(
        &self,
        lane: i64,
        name: &str,
        policy: &ConsumerOptions,
    ) -> Result<i64> {
        let opts = json!({"filters":policy.filters,"ackTimeoutMs":policy.ack_timeout_ms,
            "maxRetries":policy.max_retries,"retryDelayMs":policy.retry_delay_ms,
            "retryMaxMs":policy.retry_max_ms,"required":policy.required,
            "capacity":capacity(policy.rate),"windowSeconds":seconds(policy.rate)});
        integer(&self.call("createConsumerGroup", json!([lane.to_string(), name, opts]))?)
    }
    pub fn set_consumer_paused(&self, lane: i64, name: &str, paused: bool) -> Result<()> {
        let op = if paused {
            "pauseConsumerGroup"
        } else {
            "resumeConsumerGroup"
        };
        self.call(op, json!([lane.to_string(), name]))?;
        Ok(())
    }
    pub fn set_group_paused(&self, key: &str, paused: bool) -> Result<()> {
        self.call(
            if paused { "pauseGroup" } else { "resumeGroup" },
            json!([key]),
        )?;
        Ok(())
    }
    pub fn turn_events(
        &self,
        lane: i64,
        name: &str,
        previous: &[Delivery],
        limit: usize,
        scheduled: bool,
    ) -> Result<(usize, Vec<Delivery>)> {
        if !(1..=1000).contains(&limit) {
            return Err("Expected 1..1000 events".into());
        }
        let ack = if previous.is_empty() {
            0
        } else {
            self.ack_deliveries(lane, name, previous, true)?
        };
        if ack != previous.len() {
            return Ok((ack, Vec::new()));
        }
        Ok((ack, self.consume_events(lane, name, limit, scheduled)?))
    }
    pub fn dead_letters(&self, lane: i64, name: &str, limit: usize) -> Result<Vec<DeadLetter>> {
        self.dead(lane, name, limit, None)
    }
    /// The page after `last`, the final letter of the previous page. An empty page is the end.
    pub fn dead_letters_after(
        &self,
        lane: i64,
        name: &str,
        limit: usize,
        last: &DeadLetter,
    ) -> Result<Vec<DeadLetter>> {
        self.dead(lane, name, limit, Some((last.failed_at_ms, last.id)))
    }
    pub fn redrive_events(&self, lane: i64, name: &str, ids: &[Uuid]) -> Result<usize> {
        index(&self.call("redriveEvents", json!([lane.to_string(), name, ids]))?)
    }
    pub fn discard_events(&self, lane: i64, name: &str, ids: &[Uuid]) -> Result<usize> {
        index(&self.call("discardEvents", json!([lane.to_string(), name, ids]))?)
    }
    pub fn sweep(&self, limit: usize) -> Result<usize> {
        index(&self.call("maintainConsumerEvents", json!([limit]))?)
    }
    pub fn ack_event_blocks(&self, lane: i64, name: &str, blocks: &Value) -> Result<usize> {
        index(&self.call(
            "ackEventBlocks",
            json!([lane.to_string(), name, refs(blocks)]),
        )?)
    }
    pub fn ack_fanout_blocks(&self, lane: i64, blocks: &Value) -> Result<usize> {
        index(&self.call("ackFanoutBlocks", json!([lane.to_string(), refs(blocks)]))?)
    }
    pub fn ack_event_pages(&self, name: &str, pages: &Value) -> Result<usize> {
        index(&self.call("ackEventPages", json!([name, refs(pages)]))?)
    }
    pub fn ack_ready_fanout_pages(&self, pages: &Value) -> Result<usize> {
        index(&self.call("ackReadyFanoutPages", json!([refs(pages)]))?)
    }

    controls! {
        warmup() => "warmup" [];
        create_lane(lane:i64,keys:&[&str]) => "createLane" [lane.to_string(),keys];
        create_group(key:&str,rate:Option<Rate>) => "createGroup" [key,capacity(rate),seconds(rate)];
        set_group_rate(key:&str,rate:Option<Rate>) => "setGroupRate" [key,capacity(rate),seconds(rate)];
        set_group_state(key:&str,state:&str) => "setGroupState" [key,state];
        set_group_hibernation(key:&str,after_seconds:Option<u32>) => "setGroupHibernation" [key,after_seconds];
        configure_group_scale(key:&str,quantum:usize) => "configureGroupScale" [key,quantum];
        set_consumer_filters(lane:i64,name:&str,filters:&[String]) => "setConsumerFilters" [lane.to_string(),name,filters];
        set_consumer_rate(lane:i64,name:&str,rate:Option<Rate>) => "setConsumerRate" [lane.to_string(),name,capacity(rate),seconds(rate)];
        delete_group(key:&str) => "deleteGroup" [key];
        delete_consumer_group(lane:i64,name:&str) => "deleteConsumerGroup" [lane.to_string(),name];
        attach_group(lane:i64,key:&str) => "attachGroup" [lane.to_string(),key];
        detach_group(lane:i64,key:&str) => "detachGroup" [lane.to_string(),key];
        set_lane_groups(lane:i64,keys:&[&str]) => "setLaneGroups" [lane.to_string(),keys];
        set_lane_quotas(lane:i64,keys:&[&str]) => "setLaneQuotas" [lane.to_string(),keys];
        set_quota(key:&str,rate:Rate) => "setQuota" [key,rate.window_seconds,capacity(Some(rate))];
        delete_quota(key:&str) => "deleteQuota" [key];
        release(tokens:&[&str]) => "release" [tokens];
    }

    calls! {
        group_info(key:&str) => "groupInfo" [key];
        group_hibernation(key:&str) => "groupHibernation" [key];
        group_lanes(key:&str,page:Value) => "groupLanes" [key,page];
        lane_groups(lane:i64) => "laneGroups" [lane.to_string()];
        maintain_groups(limit:usize) => "maintainGroups" [limit];
        ready_event_lanes(lanes:&[i64],group:&str,options:Value) => "readyEventLanes" [lanes.iter().map(i64::to_string).collect::<Vec<_>>(),group,options];
        consume_event_blocks(lane:i64,group:&str,limit:usize,read:ReadOptions<'_>) => "consumeEventBlocks" [lane.to_string(),group,limit,read.json()];
        turn_event_blocks(lane:i64,group:&str,prev:&Value,limit:usize,read:ReadOptions<'_>) => "turnEventBlocks" [lane.to_string(),group,refs(prev),limit,read.json()];
        consume_event_pages(group:&str,routes:Value,limit:usize,options:Value) => "consumeEventPages" [group,routes,limit,options];
        turn_event_pages(group:&str,prev:&Value,routes:Value,limit:usize,options:Value) => "turnEventPages" [group,refs(prev),routes,limit,options];
        consume_fanout_blocks(lane:i64,limit:usize,options:Value) => "consumeFanoutBlocks" [lane.to_string(),limit,options];
        consume_ready_fanout_blocks(limit:usize,options:Value) => "consumeReadyFanoutBlocks" [limit,options];
        consume_ready_fanout_pages(limit:usize,options:Value) => "consumeReadyFanoutPages" [limit,options];
        turn_ready_fanout_pages(prev:&Value,limit:usize,options:Value) => "turnReadyFanoutPages" [refs(prev),limit,options];
        turn_event(lane:i64,group:&str,previous:Option<Uuid>,options:Value) => "turnEvent" [lane.to_string(),group,previous,options];
        turn_fanout(lane:i64,previous:Option<&str>,options:Value) => "turnFanout" [lane.to_string(),previous,options];

        enqueue(lane:i64,id:Uuid,payload:&str) => "enqueue" [lane.to_string(),id,payload];
        enqueue_batch(lane:i64,ids:&[Uuid],payloads:&[&str]) => "enqueueBatch" [lane.to_string(),ids,payloads];
        consume(lane:i64) => "consume" [lane.to_string()];
        consume_batch(lane:i64,limit:usize) => "consumeBatch" [lane.to_string(),limit];
        consume_block(lane:i64,limit:usize) => "consumeBlock" [lane.to_string(),limit];
        consume_scheduled(lane:i64,limit:usize) => "consumeScheduled" [lane.to_string(),limit];
        wait_scheduled(lane:i64,options:Value) => "waitScheduled" [lane.to_string(),options];
        turn(lane:i64,previous:Value) => "turn" [lane.to_string(),previous];
        turn_one(lane:i64,shard:u8,scheduled:bool,previous:Value) => "turnOne" [lane.to_string(),shard,scheduled,previous];
        turn_shard(lane:i64,shard:u8,previous:Value) => "turnShard" [lane.to_string(),shard,previous];
        turn_block_shard(lane:i64,shard:u8,prev:&Value,options:Value) => "turnBlockShard" [lane.to_string(),shard,refs(prev),options];
        turn_scheduled(lane:i64,prev:&Value,limit:usize) => "turnScheduled" [lane.to_string(),refs(prev),limit];
        schedule_wait_ms(lane:i64,buffered:bool) => "scheduleWaitMs" [lane.to_string(),buffered];
        buffered(lane:i64,options:Value) => "buffered" [lane.to_string(),options];
        buffered_at(lane:i64,ms:i64,options:Value) => "bufferedAt" [lane.to_string(),json!({"$d":ms}),options];
        ack(id:Uuid,receipt:Uuid) => "ack" [id,receipt];
        fail(id:Uuid,receipt:Uuid,reason:&str) => "fail" [id,receipt,reason];
        ack_one(id:Uuid,receipt:Uuid) => "ackOne" [id,receipt];
        fail_one(id:Uuid,receipt:Uuid,reason:&str) => "failOne" [id,receipt,reason];
        ack_batch(ids:&[Uuid],receipts:&[Uuid]) => "ackBatch" [ids,receipts];
        ack_block(block:&Value) => "ackBlock" [refs(block)];
        ack_item(block:&Value,item:usize) => "ackItem" [refs(block),item];
        fail_item(block:&Value,item:usize,reason:&str) => "failItem" [refs(block),item,reason];
        maintain_legacy(limit:usize) => "maintainLegacy" [limit];
        legacy_dead_letters(lane:i64,limit:usize) => "legacyDeadLetters" [lane.to_string(),limit];
        discard_legacy(lane:i64,id:impl ToString) => "discardLegacy" [lane.to_string(),id.to_string()];
    }
    pub fn enqueue_buffered(&self, lane: i64, ids: &[Uuid], payloads: &[&[u8]]) -> Result<usize> {
        index(
            &self
                .binary_batch("enqueueBuffered", lane, json!(ids), payloads, None)?
                .value,
        )
    }
    pub fn enqueue_block(&self, lane: i64, id: Uuid, payloads: &[&[u8]]) -> Result<bool> {
        self.binary_batch("enqueueBlock", lane, json!(id), payloads, None)?
            .value
            .as_bool()
            .ok_or_else(|| INVALID.into())
    }
    pub fn send_at_batch(
        &self,
        lane: i64,
        ids: &[Uuid],
        payloads: &[&[u8]],
        times: &[i64],
    ) -> Result<usize> {
        let dates: Vec<_> = times.iter().map(|t| json!({"$d":t})).collect();
        index(
            &self
                .binary_batch(
                    "sendAtBatch",
                    lane,
                    json!(ids),
                    payloads,
                    Some(Value::Array(dates)),
                )?
                .value,
        )
    }
    pub fn send_at_block(&self, lane: i64, id: Uuid, payloads: &[&[u8]], ms: i64) -> Result<bool> {
        self.binary_batch(
            "sendAtBlock",
            lane,
            json!(id),
            payloads,
            Some(json!({"$d":ms})),
        )?
        .value
        .as_bool()
        .ok_or_else(|| INVALID.into())
    }
    fn binary_batch(
        &self,
        op: &str,
        lane: i64,
        ids: Value,
        payloads: &[&[u8]],
        times: Option<Value>,
    ) -> Result<RuntimeReply> {
        if !(1..=1000).contains(&payloads.len()) {
            return Err("Expected 1..1000 payloads".into());
        }
        let mut markers = Vec::with_capacity(payloads.len());
        let mut size = 0;
        for body in payloads {
            if body.len() > MAX_FRAME || size + body.len() > MAX_BATCH {
                return Err("Payload budget exceeded".into());
            }
            markers.push(json!({"$b":body.len(),"$o":size}));
            size += body.len();
        }
        let mut args = vec![json!(lane.to_string()), ids, Value::Array(markers)];
        args.extend(times);
        let mut buf = Vec::with_capacity(size);
        for body in payloads {
            buf.extend_from_slice(body)
        }
        self.invoke(op, Value::Array(args), &buf)
    }
    pub fn buffered_call(
        &self,
        buffer: &Value,
        op: &str,
        args: Value,
        bytes: &[u8],
    ) -> Result<RuntimeReply> {
        self.invoke("bufferedCall", json!([refs(buffer), op, args]), bytes)
    }
    pub fn put_one(
        &self,
        lane: i64,
        id: Uuid,
        body: &[u8],
        at: Option<i64>,
    ) -> Result<RuntimeReply> {
        self.invoke(
            "putOne",
            json!([lane.to_string(),id,{"$b":body.len()},at.map(|t|json!({"$d":t}))]),
            body,
        )
    }
    pub fn send_at(&self, lane: i64, id: Uuid, body: &[u8], ms: i64) -> Result<RuntimeReply> {
        self.invoke(
            "sendAt",
            json!([lane.to_string(),id,{"$b":body.len()},{"$d":ms}]),
            body,
        )
    }
}
