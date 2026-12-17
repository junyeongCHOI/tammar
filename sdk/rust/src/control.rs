use super::*;

#[derive(Clone, Copy)]
pub struct Rate {
    pub capacity: u64,
    pub window_seconds: u32,
}

#[derive(Clone)]
pub struct ConsumerOptions {
    pub filters: Vec<String>,
    pub ack_timeout_ms: u32,
    pub max_retries: u8,
    pub retry_delay_ms: u32,
    pub retry_max_ms: u32,
    pub required: bool,
    pub rate: Option<Rate>,
}
impl Default for ConsumerOptions {
    fn default() -> Self {
        Self {
            filters: vec!["*".into()],
            ack_timeout_ms: 900_000,
            max_retries: 0,
            retry_delay_ms: 1000,
            retry_max_ms: 300_000,
            required: false,
            rate: None,
        }
    }
}
pub(super) fn filters(list: &[String]) -> Result<Value> {
    if list.len() > 256
        || list
            .iter()
            .any(|f| f.len() > 128 || f != "*" && !check_kind(f.strip_suffix(".*").unwrap_or(f)))
    {
        return Err("Invalid event filter".into());
    }
    let mut sorted: Vec<_> = list.iter().collect();
    sorted.sort_unstable();
    sorted.dedup();
    Ok(json!(sorted))
}
fn rate_args(rate: Option<Rate>, unlimited: Value) -> Result<(Value, u32)> {
    match rate {
        None => Ok((unlimited, 1)),
        Some(r)
            if (1..i64::MAX as u64).contains(&r.capacity)
                && (1..=i32::MAX as u32).contains(&r.window_seconds) =>
        {
            Ok((json!(r.capacity.to_string()), r.window_seconds))
        }
        _ => Err("Invalid rate or window".into()),
    }
}
pub(super) fn key_valid(key: &str, group: bool) -> bool {
    key.len() <= 256
        && !key.trim().is_empty()
        && !key.contains('\0')
        && (!group
            || matches!(key.split_once(':'),Some(("customer"|"channel"|"campaign",id)) if !id.trim().is_empty()))
}
impl Queue {
    pub fn create_consumer_group(
        &mut self,
        lane: i64,
        name: &str,
        opts: &ConsumerOptions,
    ) -> Result<i64> {
        check_name(name)?;
        if !(1..=604_800_000).contains(&opts.ack_timeout_ms)
            || opts.max_retries > 100
            || opts.retry_delay_ms > opts.retry_max_ms
            || opts.retry_max_ms > 604_800_000
        {
            return Err("Invalid consumer policy".into());
        }
        let (capacity, seconds) = rate_args(opts.rate, json!(false))?;
        let args = json!({"lane":lane.to_string(),"name":name,"config":{
            "filters":filters(&opts.filters)?,"ackTimeoutMs":opts.ack_timeout_ms,"maxRetries":opts.max_retries,
            "retryDelayMs":opts.retry_delay_ms,"retryMaxMs":opts.retry_max_ms,"required":opts.required,
            "capacity":capacity,"seconds":seconds,"paused":false,"used":"0"
        }});
        Ok(std::str::from_utf8(&bytes(self.call("e:create", args, &[])?)?)?.parse()?)
    }
    pub fn set_consumer_filters(&mut self, lane: i64, name: &str, list: &[String]) -> Result<()> {
        check_name(name)?;
        self.call(
            "e:filters",
            json!({"lane":lane.to_string(),"name":name,"filters":filters(list)?}),
            &[],
        )?;
        Ok(())
    }
    pub fn set_consumer_paused(&mut self, lane: i64, name: &str, paused: bool) -> Result<()> {
        check_name(name)?;
        self.call(
            "e:pause",
            json!({"lane":lane.to_string(),"name":name,"paused":paused,"change":Uuid::new_v4()}),
            &[],
        )?;
        Ok(())
    }
    pub fn set_consumer_rate(&mut self, lane: i64, name: &str, rate: Option<Rate>) -> Result<()> {
        check_name(name)?;
        let (capacity, seconds) = rate_args(rate, json!(false))?;
        self.call("e:rate",json!({"lane":lane.to_string(),"name":name,"capacity":capacity,"seconds":seconds,"change":Uuid::new_v4()}),&[])?;
        Ok(())
    }
    pub fn create_group(&mut self, key: &str, rate: Option<Rate>) -> Result<()> {
        self.policy("g:create", key, rate)
    }
    pub fn set_group_rate(&mut self, key: &str, rate: Option<Rate>) -> Result<()> {
        self.policy("g:rate", key, rate)
    }
    pub fn set_quota(&mut self, key: &str, rate: Rate) -> Result<()> {
        self.policy("g:quota", key, Some(rate))
    }
    fn policy(&mut self, op: &str, key: &str, rate: Option<Rate>) -> Result<()> {
        if !key_valid(key, op != "g:quota") {
            return Err("Invalid group or quota key".into());
        }
        let (capacity, seconds) = rate_args(rate, Value::Null)?;
        self.call(
            op,
            json!({"key":key,"capacity":capacity,"seconds":seconds,"change":Uuid::new_v4()}),
            &[],
        )?;
        Ok(())
    }
    pub fn set_group_paused(&mut self, key: &str, paused: bool) -> Result<()> {
        if !key_valid(key, true) {
            return Err("Invalid group key".into());
        }
        self.call(
            "g:state",
            json!({"key":key,"state":if paused{"PAUSED"}else{"ACTIVE"},"change":Uuid::new_v4()}),
            &[],
        )?;
        Ok(())
    }
    pub fn set_lane_groups(&mut self, lane: i64, keys: &[&str]) -> Result<()> {
        self.bind("g:groups", lane, keys)
    }
    pub fn set_lane_quotas(&mut self, lane: i64, keys: &[&str]) -> Result<()> {
        self.bind("g:quotas", lane, keys)
    }
    fn bind(&mut self, op: &str, lane: i64, keys: &[&str]) -> Result<()> {
        let mut seen = HashSet::new();
        if keys
            .iter()
            .any(|key| !key_valid(key, op == "g:groups") || !seen.insert(*key))
        {
            return Err("Invalid or repeated key".into());
        }
        let ordinal = format!("{:020}", lane as i128 + (1i128 << 63));
        self.call(
            op,
            json!({"lane":lane.to_string(),"ordinal":ordinal,"keys":keys,"change":Uuid::new_v4()}),
            &[],
        )?;
        Ok(())
    }
}
