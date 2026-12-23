use super::*;

const SIZE: usize = 4;

struct Shards {
    options: Value,
    q: DistributedQueue,
    client: redis::Connection,
}
/// Four logical shards on TAMMAR_TEST_URL.
fn setup(extra: Value) -> Result<Option<Shards>> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(None);
    };
    let mut options = json!({
        "shards":vec![&url; SIZE], "namespace":format!("loss{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0
    });
    for (key, value) in extra.as_object().unwrap() {
        options[key] = value.clone();
    }
    Ok(Some(Shards {
        q: DistributedQueue::open(options.clone())?,
        client: redis::Client::open(url)?.get_connection()?,
        options,
    }))
}
impl Shards {
    fn open(&self) -> Result<DistributedQueue> {
        DistributedQueue::open(self.options.clone())
    }
    /// Lose every key of the given shards, as failed cache nodes would.
    fn lose(&mut self, shards: &[usize]) -> Result<()> {
        for &i in shards {
            let keys: Vec<String> = redis::cmd("KEYS")
                .arg(self.q.0.t.key(i, "*"))
                .query(&mut self.client)?;
            if !keys.is_empty() {
                redis::cmd("DEL").arg(keys).exec(&mut self.client)?;
            }
        }
        Ok(())
    }
    /// Policies, subscriptions, members and policy timers of every shard.
    fn configuration(&mut self) -> Result<Vec<Configuration>> {
        (0..SIZE)
            .map(|i| {
                let read = |command: &str, name: &str| {
                    let mut cmd = redis::cmd(command);
                    cmd.arg(self.q.0.t.key(i, name));
                    cmd
                };
                let mut groups: HashMap<String, String> =
                    read("HGETALL", "groups").query(&mut self.client)?;
                groups.retain(|field, _| field.starts_with('q'));
                let mut subscriptions: Vec<String> =
                    read("HKEYS", "subscriptions").query(&mut self.client)?;
                subscriptions.sort();
                let mut list = |name| {
                    read("ZRANGE", name)
                        .arg(0)
                        .arg(-1)
                        .query::<Vec<String>>(&mut self.client)
                };
                Ok(Configuration {
                    members: list("members")?,
                    timers: list("groupTimers")?,
                    groups,
                    subscriptions,
                })
            })
            .collect()
    }
}
struct Configuration {
    groups: HashMap<String, String>,
    subscriptions: Vec<String>,
    members: Vec<String>,
    timers: Vec<String>,
}
fn jobs(count: usize) -> Vec<Event<'static>> {
    (0..count)
        .map(|_| Event::new(Uuid::new_v4(), "job", b"body"))
        .collect()
}
fn drain(q: &DistributedQueue, lane: i64, group: &str) -> Result<HashSet<Uuid>> {
    let mut seen = HashSet::new();
    loop {
        let rows = q.consume_events(lane, group, 64, false)?;
        if rows.is_empty() {
            return Ok(seen);
        }
        assert_eq!(q.ack_events(lane, group, &rows)?, rows.len());
        seen.extend(rows.iter().map(|row| row.id));
    }
}
fn group(q: &DistributedQueue, lane: i64, name: &str) -> Result<()> {
    q.create_consumer_group(lane, name, &ConsumerOptions::default())?;
    Ok(())
}

#[test]
fn a_lost_shard_returns_from_its_peers() -> Result<()> {
    for (lost, restarted) in [(1, false), (1, true), (0, false), (0, true)] {
        let Some(mut s) = setup(json!({}))? else {
            return Ok(());
        };
        group(&s.q, 1, "a")?;
        group(&s.q, 2, "b")?;
        s.q.publish_events(1, &jobs(64), None)?;
        s.lose(&[lost])?;
        let client = if restarted { s.open()? } else { s.q.clone() };
        let added = jobs(64);
        assert_eq!(client.publish_events(2, &added, None)?, 64);
        assert_eq!(
            drain(&client, 2, "b")?,
            added.iter().map(|e| e.id).collect()
        );
        assert!((1..64).contains(&drain(&client, 1, "a")?.len()));
        group(&client, 3, "c")?;
        assert_eq!(client.publish_events(3, &jobs(8), None)?, 8);
        client.close()?;
    }
    Ok(())
}

#[test]
fn every_ordinary_call_restores_the_shard_that_it_needs() -> Result<()> {
    for fanout in [false, true] {
        let extra = if fanout {
            json!({"fanoutGroups":["a","b"]})
        } else {
            json!({"fastSingle":true,"completionGraceMs":0,"autoBatch":false})
        };
        let Some(mut s) = setup(extra)? else {
            return Ok(());
        };
        s.q.call("createGroup", json!(["customer:a", 100]))?;
        group(&s.q, 1, "a")?;
        group(&s.q, 1, "b")?;
        let mut calls = vec![
            ("readyEventLanes", json!([["1"], "a"])),
            ("storageStats", json!([])),
            ("groupInfo", json!(["customer:a"])),
            ("setGroupRate", json!(["customer:a", 10])),
            ("maintainConsumerEvents", json!([])),
            ("consumeEvent", json!(["1", "a"])),
            ("consumeEvents", json!(["1", "a", 8])),
            ("turnEventBlocks", json!(["1", "a", [], 64])),
        ];
        if fanout {
            calls.push(("consumeFanoutBlocks", json!(["1", 8])));
            calls.push(("turnFanout", json!(["1", null])));
        }
        for (name, args) in calls {
            s.lose(&[0, 1])?;
            for _ in 0..SIZE {
                s.q.call(name, args.clone())
                    .map_err(|error| format!("{name}: {error}"))?;
            }
        }
        s.lose(&[0, 1])?;
        for event in jobs(16) {
            assert!(s.q.publish_event(1, event, None)?);
        }
        s.lose(&[0, 1])?;
        assert_eq!(s.q.publish_events(1, &jobs(32), None)?, 32);
        s.lose(&[0, 1])?;
        s.q.maintain(&mut vec![Backoff::new(0); s.q.n()])?;
        s.q.close()?;
    }
    Ok(())
}

#[test]
fn losing_every_shard_starts_again_without_a_restart() -> Result<()> {
    let Some(mut s) = setup(json!({}))? else {
        return Ok(());
    };
    let peer = s.open()?;
    group(&s.q, 1, "a")?;
    s.lose(&[0, 1, 2, 3])?;
    // Only the client that created the group can create it again.
    let error = peer.publish_events(1, &jobs(1), None).unwrap_err();
    assert!(error.to_string().contains("no subscriber"), "{error}");
    thread::scope(|scope| {
        let other = scope.spawn(|| group(&peer, 2, "b"));
        assert!(s.q.consume_events(1, "a", 1, false)?.is_empty());
        other.join().unwrap()
    })?;
    let added = jobs(64);
    assert_eq!(peer.publish_events(1, &added, None)?, 64);
    assert_eq!(drain(&s.q, 1, "a")?, added.iter().map(|e| e.id).collect());
    peer.close()?;
    s.q.close()
}

#[test]
fn a_restored_shard_keeps_its_settings_without_granting_quota_twice() -> Result<()> {
    for rotate in [false, true] {
        let Some(mut s) = setup(json!({"namespaceSlots":rotate}))? else {
            return Ok(());
        };
        let peer = s.open()?;
        s.q.call("createGroup", json!(["customer:a", 42, 3600]))?;
        s.q.call("createGroup", json!(["customer:b", 40, 3600]))?;
        s.q.call("createGroup", json!(["customer:c"]))?;
        let limited = json!({"capacity":41,"windowSeconds":3600});
        s.q.call("createConsumerGroup", json!(["1", "a", limited]))?;
        group(&s.q, 2, "b")?;
        s.q.call("setLaneGroups", json!(["1", ["customer:a"]]))?;
        s.q.call("setLaneGroups", json!(["2", ["customer:b"]]))?;
        s.q.call("pauseGroup", json!(["customer:c"]))?;
        s.q.publish_events(1, &jobs(256), None)?;
        let seen = s.q.consume_events(1, "a", 64, false)?.len();
        let before = s.configuration()?;
        s.lose(&[0, 2])?;
        // Concurrent clients agree on one copy.
        thread::scope(|scope| -> Result<()> {
            let calls = [
                scope.spawn(|| s.q.publish_events(1, &jobs(256), None).map(drop)),
                scope.spawn(|| peer.publish_events(1, &jobs(256), None).map(drop)),
                scope.spawn(|| {
                    let args = json!(["customer:b", 30, 3600]);
                    peer.call("setGroupRate", args).map(drop)
                }),
            ];
            calls.into_iter().try_for_each(|call| call.join().unwrap())
        })?;
        assert_eq!(s.q.publish_events(2, &jobs(64), None)?, 64);
        let mut admitted = seen;
        loop {
            let rows = s.q.consume_events(1, "a", 64, false)?;
            if rows.is_empty() {
                break;
            }
            admitted += rows.len();
        }
        assert!(admitted <= 41, "{seen} of {admitted}");
        for (old, new) in before.iter().zip(s.configuration()?) {
            assert_eq!(new.members, before[1].members);
            assert_eq!(new.timers, before[1].timers);
            assert_eq!(new.subscriptions, before[1].subscriptions);
            for (field, value) in &old.groups {
                let old: Value = serde_json::from_str(value)?;
                let new: Value = serde_json::from_str(&new.groups[field])?;
                let compared: &[&str] = if field == "qcustomer:b" {
                    &["state", "seconds"]
                } else {
                    &["state", "seconds", "capacity", "slice"]
                };
                for name in compared {
                    assert_eq!(new[*name], old[*name], "{field} {name}");
                }
            }
        }
        let policy = s.q.call("groupInfo", json!(["customer:b"]))?;
        assert_eq!(policy["capacity"]["$i"], "30");
        peer.close()?;
        s.q.close()?;
    }
    Ok(())
}

/// Loses the primary when a command holds the given text.
struct Failing {
    conn: Connection,
    shards: Option<Shards>,
    at: &'static str,
    lost: Arc<AtomicBool>,
}
impl redis::ConnectionLike for Failing {
    fn req_packed_command(&mut self, cmd: &[u8]) -> redis::RedisResult<Reply> {
        let found = |text: &str| cmd.windows(text.len()).any(|part| part == text.as_bytes());
        // An operation name is a bulk string of its own.
        if found(&format!("\r\n{}\r\n", self.at)) {
            if let Some(mut shards) = self.shards.take() {
                shards.lose(&[0]).unwrap();
                self.lost.store(true, Ordering::Relaxed);
            }
        }
        self.conn.req_packed_command(cmd)
    }
    fn req_packed_commands(
        &mut self,
        cmd: &[u8],
        offset: usize,
        count: usize,
    ) -> redis::RedisResult<Vec<Reply>> {
        self.conn.req_packed_commands(cmd, offset, count)
    }
    fn get_db(&self) -> i64 {
        self.conn.get_db()
    }
    fn check_connection(&mut self) -> bool {
        self.conn.check_connection()
    }
    fn is_open(&self) -> bool {
        self.conn.is_open()
    }
}
impl Link for Failing {
    fn receive(&mut self, cmds: &[redis::Cmd]) -> redis::RedisResult<Vec<Reply>> {
        self.conn.receive(cmds)
    }
}

#[test]
fn losing_the_primary_shard_during_an_edit_keeps_the_queue_usable() -> Result<()> {
    for at in ["m:hold", "g:rate"] {
        let Some(s) = setup(json!({}))? else {
            return Ok(());
        };
        let q = s.q.clone();
        q.call("createGroup", json!(["customer:a", 40]))?;
        group(&q, 1, "a")?;
        let lost = Arc::new(AtomicBool::new(false));
        q.0.t.with_control(|q| {
            q.conn = Some(Box::new(Failing {
                conn: q.conn.take().unwrap(),
                shards: Some(s),
                at,
                lost: lost.clone(),
            }))
        });
        q.call("setGroupRate", json!(["customer:a", 20]))?;
        assert!(lost.load(Ordering::Relaxed), "{at}");
        assert_eq!(q.publish_events(1, &jobs(64), None)?, 64);
        assert_eq!(drain(&q, 1, "a")?.len(), 64);
        q.call("setGroupRate", json!(["customer:a", 12]))?;
        let policy = q.call("groupInfo", json!(["customer:a"]))?;
        assert_eq!(policy["capacity"]["$i"], "12");
        q.close()?;
    }
    Ok(())
}
