use super::*;

// Runs against TAMMAR_TEST_URL, for example redis://127.0.0.1:6379.
fn open(namespace: &str) -> Option<DistributedQueue> {
    let url = std::env::var("TAMMAR_TEST_URL").ok()?;
    let options = json!({"shards":[url],"namespace":namespace,
        "maintenanceIntervalMs":0,"fanoutGroups":["a","b"]});
    Some(DistributedQueue::open(options).unwrap())
}

fn count(blocks: &Value) -> u64 {
    blocks.as_array().unwrap().iter().map(|b| b["count"].as_u64().unwrap()).sum()
}

#[test]
fn claims_keep_nothing_in_the_registry() -> Result<()> {
    let namespace = format!("handles{}", Uuid::new_v4().simple());
    let (Some(q), Some(other)) = (open(&namespace), open(&namespace)) else {
        return Ok(());
    };
    for (lane, group) in [(1, "g"), (3, "a"), (3, "b")] {
        q.create_consumer_group(lane, group, &ConsumerOptions::default())?;
    }
    let ids: Vec<Uuid> = (0..401).map(|_| Uuid::new_v4()).collect();
    let events: Vec<_> = ids[..400].iter().map(|id| Event::new(*id, "job", b"x")).collect();
    assert_eq!(q.publish_events(1, &events[..300], None)?, 300);
    assert_eq!(q.publish_events(3, &events[300..], None)?, 100);
    let read = ReadOptions::default();
    let dropped = q.consume_event_blocks(1, "g", 100, read)?.value;
    let kept = q.consume_event_blocks(1, "g", 200, read)?.value;
    let fanout = q.consume_fanout_blocks(3, 100, json!({}))?.value["blocks"].clone();
    assert!(q.enqueue_block(2, ids[400], &[b"x".as_slice(); 10])?);
    let block = q.consume_block(2, 10)?.value;
    assert!(q.0.handles.lock().unwrap().is_empty());

    assert!(other.ack_event_blocks(1, "g", &kept).is_err());
    assert_eq!(q.ack_event_blocks(1, "g", &kept)? as u64, count(&kept));
    assert_eq!(q.ack_event_blocks(1, "g", &dropped)? as u64, count(&dropped));
    assert_eq!(q.ack_fanout_blocks(3, &fanout)? as u64, count(&fanout));
    assert_eq!(q.ack_block(&block)?.value, json!(true));
    q.close()?;
    other.close()
}

#[test]
fn mixed_frames_keep_payloads_and_schedule_across_partial_reads() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let name = format!("packed{}", Uuid::new_v4().simple());
    let q = DistributedQueue::open(json!({
        "shards":[url], "namespace":name, "maintenanceIntervalMs":0,
    }))?;
    // Both compact deltas and the full timestamp vector must cross the
    // immediate/scheduled boundary correctly. Each mode spans two frames.
    for (lane, base, spacing) in [(1, 1_700_000_000_000, 1), (2, 0, 300_000)] {
        q.create_consumer_group(lane, "g", &ConsumerOptions::default())?;
        let payloads: Vec<_> = (0..130u8).map(|i| [i; 80]).collect();
        let events: Vec<_> = payloads
            .iter()
            .enumerate()
            .map(|(i, payload)| {
                let mut event = Event::new(Uuid::new_v4(), "job", payload);
                if i % 2 == 0 {
                    event.scheduled_at_ms = Some(base - (i as i64 % 7) * spacing);
                }
                event
            })
            .collect();
        assert_eq!(q.publish_events(lane, &events, None)?, events.len());
        assert_eq!(q.publish_events(lane, &events, None)?, 0);
        let mut seen = HashSet::new();
        for scheduled in [false, true] {
            let read = ReadOptions {
                scheduled,
                worker: Some("worker"),
                ..Default::default()
            };
            let mut verify = |row: &Delivery| {
                let event = events[row.payload[0] as usize];
                assert_eq!(event.id, row.id);
                assert_eq!(event.payload, row.payload.as_ref());
                assert_eq!(event.scheduled_at_ms, row.scheduled_at_ms);
                assert_eq!(event.scheduled_at_ms.is_some(), scheduled);
                assert!(seen.insert(row.id));
                Ok(())
            };
            let first = q.consume_events(lane, "g", 7, scheduled)?;
            assert_eq!(first.len(), 7);
            assert!(!q.node(0)?.partial.is_empty());
            for row in &first {
                verify(row)?;
            }
            assert_eq!(q.ack_events(lane, "g", &first)?, first.len());
            while q.process_events(lane, "g", 7, read, &mut verify)? != 0 {}
        }
        assert_eq!(seen.len(), events.len());
        assert_eq!(q.publish_events(lane, &events, None)?, 0);
        let mut conflict = events[0];
        conflict.payload = b"different";
        assert!(q.publish_event(lane, conflict, None).is_err());
    }
    q.close()
}

#[test]
fn distributed_turns_do_not_advance_on_replay() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let name = format!("turn{}", Uuid::new_v4().simple());
    let q = DistributedQueue::open(json!({
        "shards":[url, url], "namespace":name, "maintenanceIntervalMs":0,
    }))?;
    for group in ["typed", "blocks", "single"] {
        q.create_consumer_group(1, group, &ConsumerOptions::default())?;
    }
    let events: Vec<_> = q
        .new_event_ids(6)?
        .into_iter()
        .map(|id| Event::new(id, "job", b"payload"))
        .collect();
    assert_eq!(q.publish_events(1, &events, None)?, 6);
    let first = q.consume_events(1, "typed", 2, false)?;
    let (acked, next) = q.turn_events(1, "typed", &first, 2, false)?;
    assert_eq!((acked, next.len()), (2, 2));
    assert_eq!(q.ack_events(1, "typed", &first)?, 2);
    let (acked, stale) = q.turn_events(1, "typed", &first, 2, false)?;
    assert_eq!((acked, stale.len()), (0, 0));

    let read = ReadOptions::default();
    let blocks = q.consume_event_blocks(1, "blocks", 2, read)?.value;
    let turn = q.turn_event_blocks(1, "blocks", &blocks, 2, read)?.value;
    assert_eq!(turn["acknowledged"], 2);
    assert_eq!(q.ack_event_blocks(1, "blocks", &blocks)?, 2);
    let stale = q.turn_event_blocks(1, "blocks", &blocks, 2, read)?.value;
    assert_eq!(stale, json!({"acknowledged":0,"blocks":[]}));
    let pages = json!([{"lane":"1","blocks":turn["blocks"]}]);
    let routes = json!([{"lane":"1","scheduled":false}]);
    for (acknowledged, n) in [(2, 1), (0, 0)] {
        let turn = q
            .turn_event_pages("blocks", &pages, routes.clone(), 1, json!({}))?
            .value;
        assert_eq!(turn["acknowledged"], acknowledged);
        assert_eq!(turn["pages"].as_array().unwrap().len(), n);
    }
    let single = q.consume_event(1, "single", false)?.unwrap();
    for advanced in [true, false] {
        let turn = q
            .turn_event(1, "single", Some(single.receipt), json!({}))?
            .value;
        assert_eq!(turn["acknowledged"], advanced);
        assert_eq!(turn["event"].is_object(), advanced);
    }
    q.close()
}

#[test]
fn required_groups_guard_packed_and_individual_publications() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let mut q = Queue::connect(&url, &format!("guard{}", Uuid::new_v4().simple()))?;
    q.create_consumer_group(1, "other", &ConsumerOptions::default())?;
    let groups = ["billing", "other", "billing"];
    let event = Event::new(Uuid::new_v4(), "order.created", b"a");
    let mut later = Event::new(Uuid::new_v4(), "order.created", b"b");
    later.scheduled_at_ms = Some(1_700_000_000_000);
    let batch = [later, event];
    assert!(q
        .publish_event_with_required_groups(1, event, None, &[" bad"])
        .is_err());
    for error in [
        q.publish_event_with_required_groups(1, event, None, &groups)
            .unwrap_err(),
        q.publish_events_with_required_groups(1, &batch, None, &groups)
            .unwrap_err(),
    ] {
        assert!(
            error.to_string().contains("required consumer group"),
            "{error}"
        );
    }
    q.create_consumer_group(
        1,
        "billing",
        &ConsumerOptions {
            filters: vec!["order.*".into()],
            ..Default::default()
        },
    )?;
    let mismatch = Event::new(Uuid::new_v4(), "file.created", b"c");
    assert!(q
        .publish_events_with_required_groups(1, &[event, mismatch], None, &groups)
        .is_err());
    assert!(q.consume_events(1, "other", 10, false)?.is_empty());
    assert_eq!(
        q.publish_events_with_required_groups(1, &batch, None, &["billing"])?,
        2
    );
    assert!(!q.publish_event_with_required_groups(1, event, None, &groups)?);
    q.set_consumer_filters(1, "billing", &[])?;
    assert!(q
        .publish_events_with_required_groups(1, &batch, None, &groups)
        .is_err());
    // The check doesn't restrict other subscribers or change earlier deliveries.
    for group in ["billing", "other"] {
        for (scheduled, id) in [(false, event.id), (true, later.id)] {
            let rows = q.consume_events(1, group, 2, scheduled)?;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].id, id);
            assert_eq!(q.ack_events(1, group, &rows)?, 1);
        }
    }
    assert!(q.publish_event_with_required_groups(1, mismatch, None, &[])?);
    let request: Value = serde_json::from_slice(&q.metadata)?;
    assert!(request.get("requiredGroups").is_none());
    assert_eq!(list(&request["items"][0])?.len(), 8);
    Ok(())
}

#[test]
fn direct_single_validates_before_writing_and_keeps_the_id_reusable() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url], "namespace":format!("direct{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0, "autoBatch":false, "completionGraceMs":60000,
        "compression":{"maxBytes":32}
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let id = Uuid::new_v4();
    let event = Event::new(id, "job", &[0; 32]);
    let mut bad_time = event;
    bad_time.scheduled_at_ms = Some(i64::MIN);
    for invalid in [Event::new(id, "job.", b""), Event::new(id, "job", &[0; 33]), bad_time] {
        assert!(q.publish_event(1, invalid, None).is_err());
    }
    assert!(q.publish_event(1, event, Some(0)).is_err());
    assert!(q.publish_event(1, event, None)?);
    assert!(!q.publish_event(1, event, None)?);
    assert_eq!(q.consume_event(1, "g", false)?.unwrap().id, id);
    q.close()
}

#[test]
fn required_groups_preflight_every_shard_and_isolate_fast_singles() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url, url], "namespace":format!("guard{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0, "fastSingle":true, "completionGraceMs":0
    }))?;
    q.create_consumer_group(1, "all", &ConsumerOptions::default())?;
    let a = Event::new(router::new_id(0, 2), "a", b"a");
    let b = Event::new(router::new_id(1, 2), "b", b"b");
    let groups = ["all", "audit"];
    assert!(q
        .publish_event_with_required_groups(1, a, None, &groups)
        .is_err());
    q.create_consumer_group(
        1,
        "audit",
        &ConsumerOptions {
            filters: vec!["a".into()],
            ..Default::default()
        },
    )?;
    assert!(q
        .publish_events_with_required_groups(1, &[a, b], None, &groups)
        .is_err());
    assert!(q.consume_events(1, "all", 2, false)?.is_empty());
    assert!(q.publish_event_with_required_groups(1, a, None, &groups)?);
    assert!(q.publish_event(1, b, None)?);
    let rows = q.consume_events(1, "audit", 2, false)?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, a.id);
    q.close()
}

#[test]
fn required_groups_invoke_combines_batch_and_item_requirements() -> Result<()> {
    let Some(q) = open(&format!("invoke{}", Uuid::new_v4().simple())) else {
        return Ok(());
    };
    for group in ["a", "b"] {
        q.create_consumer_group(
            1,
            group,
            &ConsumerOptions {
                filters: vec![group.into()],
                ..Default::default()
            },
        )?;
    }
    let row = |kind: &str| {
        json!({
            "eventId":Uuid::new_v4(), "type":kind, "payload":{"$o":0,"$b":1}, "requiredGroups":[kind]
        })
    };
    let (a, b) = (row("a"), row("b"));
    let both = json!({"requiredGroups":["all"],"ttlMs":60000});
    assert!(q.invoke("publishEvent", json!([1, a, both]), b"x").is_err());
    q.create_consumer_group(1, "all", &ConsumerOptions::default())?;
    let mut wrong = b.clone();
    for bad in [json!(["a"]), json!([" b"]), json!("b"), json!([1])] {
        wrong["requiredGroups"] = bad;
        for first in [&a, &row("b")] {
            assert!(q
                .invoke("publishEvents", json!([1, [first, wrong], both]), b"x")
                .is_err());
        }
    }
    assert!(q.consume_events(1, "all", 2, false)?.is_empty());
    let reply = q.invoke("publishEvents", json!([1, [a, b], both]), b"x")?;
    assert_eq!(reply.value, 2);
    for group in ["a", "b"] {
        let row = q.consume_event(1, group, false)?.unwrap();
        assert_eq!(row.kind.as_ref(), group);
        assert!(row.expires_at_ms.is_some());
    }
    q.close()
}

#[test]
fn distributed_duplicates_are_rejected_before_writing_any_shard() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url, url], "namespace":format!("dups{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0,
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let a = Event::new(router::new_id(0, 2), "job", b"a");
    let b = Event::new(router::new_id(1, 2), "job", b"b");
    assert!(q.publish_events(1, &[a, b, b], None).is_err());
    assert_eq!(q.publish_events(1, &[a, b], None)?, 2);
    let mut rows = Vec::new();
    for shard in 0..2 {
        let read = ReadOptions {
            read_shard: Some(shard),
            ..Default::default()
        };
        rows.extend(q.consume_with(1, "g", 1, read)?);
    }
    assert_eq!(rows.len(), 2);
    rows.push(rows[1].clone());
    assert!(q.turn_events(1, "g", &rows, 1, false).is_err());
    rows.pop();
    assert_eq!(q.turn_events(1, "g", &rows, 1, false)?.0, 2);
    q.close()
}

#[test]
fn assignment_expires_before_dispatch() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url, url], "namespace":format!("expiry{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0, "workerGroup":"workers", "workerLeaseMs":300000,
        "fastSingle":true,
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let ids = q.new_event_ids(4)?;
    let events: Vec<_> = ids.iter().map(|id| Event::new(*id, "job", b"x")).collect();
    assert_eq!(q.publish_events(1, &events, None)?, 4);
    q.enqueue_batch(2, &ids[..2], &["first", "second"])?;
    let previous = q.consume(2)?.value;
    assert!(previous["receipt"].is_string());
    assert_eq!(q.assigned_shards()?.len(), 2);
    // Both logical shards use this connection. Wait until polling has
    // selected the shards, then expire ownership while the node is locked.
    let blocked = |op: Box<dyn FnOnce(DistributedQueue) -> Result<Value> + Send>| {
        let lock = q.node(0)?;
        let cursor = q.0.cursor.load(Ordering::Relaxed);
        let reader = q.clone();
        let task = thread::spawn(move || op(reader));
        let deadline = Instant::now() + Duration::from_secs(2);
        while cursor == q.0.cursor.load(Ordering::Relaxed) {
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
        q.0.assignments.lock().unwrap().1 = Some(Instant::now());
        drop(lock);
        let result = task.join().unwrap();
        q.refresh_assignment()?;
        result
    };
    let turn = blocked(Box::new(move |q| Ok(q.turn(2, previous)?.value)))?;
    assert_eq!(turn, json!({"acknowledged":true, "message":null}));
    let claimed = blocked(Box::new(|q| {
        Ok(json!(q.consume_events(1, "g", 2, false)?.len()))
    }))?;
    assert_eq!(claimed, 0);
    let single = blocked(Box::new(|q| {
        Ok(json!(q.consume_event(1, "g", false)?.is_some()))
    }))?;
    assert_eq!(single, false);
    let pages = blocked(Box::new(|q| {
        let routes = json!([{"lane":"1","scheduled":false}]);
        Ok(q.consume_event_pages("g", routes, 2, json!({}))?.value)
    }))?;
    assert_eq!(pages, json!([]));
    assert_eq!(q.consume_events(1, "g", 4, false)?.len(), 4);
    q.close()
}

#[test]
fn compact_turn_acknowledges_once_even_when_empty() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    for scheduled in [false, true] {
        let q = DistributedQueue::open(json!({
            "shards":[url], "namespace":format!("compact{}", Uuid::new_v4().simple()),
            "maintenanceIntervalMs":0, "fastSingle":true, "autoBatch":false, "completionGraceMs":0,
        }))?;
        q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
        let ids = q.new_event_ids(3)?;
        for &id in &ids {
            let mut event = Event::new(id, "job", b"body");
            event.scheduled_at_ms = scheduled.then_some(1_700_000_000_000);
            assert!(q.publish_event(1, event, None)?);
        }
        let turn = |previous| q.turn_event(1, "g", previous, json!({"scheduled":scheduled}));
        let first = turn(None)?.value;
        assert_eq!(first["acknowledged"], false);
        assert_eq!(first["event"]["eventId"], json!(ids[0]));
        let ticket: Uuid = text(&first["event"]["receipt"])?.parse()?;
        // Only the general script serializes its arguments in metadata.
        q.node(0)?.metadata.clear();
        let next = turn(Some(ticket))?.value;
        assert_eq!(next["acknowledged"], true);
        assert_eq!(next["event"]["eventId"], json!(ids[1]));
        assert!(q.node(0)?.metadata.is_empty());
        let replay = turn(Some(ticket))?.value;
        assert_eq!(replay, json!({"acknowledged":false,"event":null}));
        let last = turn(Some(text(&next["event"]["receipt"])?.parse()?))?.value;
        assert_eq!(last["event"]["eventId"], json!(ids[2]));
        let end = turn(Some(text(&last["event"]["receipt"])?.parse()?))?.value;
        assert_eq!(end, json!({"acknowledged":true,"event":null}));
        assert!(q.node(0)?.metadata.is_empty());
        q.close()?;
    }
    Ok(())
}

#[test]
fn compact_turn_falls_back_after_a_route_or_window_change() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    for switch_route in [true, false] {
        let q = DistributedQueue::open(json!({
            "shards":[url], "namespace":format!("refused{}", Uuid::new_v4().simple()),
            "maintenanceIntervalMs":0, "fastSingle":true, "autoBatch":false, "completionGraceMs":0,
        }))?;
        q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
        let ids = q.new_event_ids(2)?;
        for &id in &ids {
            assert!(q.publish_event(1, Event::new(id, "job", b"x"), None)?);
        }
        let ticket = q.consume_event(1, "g", false)?.unwrap().receipt;
        if !switch_route {
            // Expire only the compact window, leaving the receipt valid.
            let mut node = q.node(0)?;
            let key = format!("{}single", node.prefix);
            router::command(&mut node, redis::cmd("HSET").arg(key).arg("end").arg("0"))?;
        }
        let next = q
            .turn_event(1, "g", Some(ticket), json!({"scheduled":switch_route}))?
            .value;
        assert_eq!(next["acknowledged"], true);
        if switch_route {
            assert!(next["event"].is_null());
            assert_eq!(q.consume_event(1, "g", false)?.unwrap().id, ids[1]);
        } else {
            assert_eq!(next["event"]["eventId"], json!(ids[1]));
        }
        q.close()?;
    }
    Ok(())
}

#[test]
fn compact_turn_leaves_a_new_route_intact_after_a_cold_probe() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url], "namespace":format!("cold{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0, "fastSingle":true, "autoBatch":false, "completionGraceMs":0,
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    assert!(q.consume_event(1, "g", false)?.is_none());
    let probe: Value = serde_json::from_slice(&q.node(0)?.metadata)?;
    assert_eq!(probe["cold"], true);
    assert!(probe.get("previous").is_none());
    // Replay that fallback after a publisher wins the race to open the route.
    let event = Event::new(Uuid::new_v4(), "job", b"cold");
    assert!(q.publish_event(1, event, None)?);
    assert!(rows(q.node(0)?.call("e:claim", probe, &[])?)?.is_empty());
    q.node(0)?.metadata.clear();
    assert_eq!(q.consume_event(1, "g", false)?.unwrap().id, event.id);
    assert!(q.node(0)?.metadata.is_empty());
    q.close()
}

#[test]
fn compact_turn_polls_remaining_shards_without_repeating_the_ack() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url,url], "namespace":format!("next{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0, "fastSingle":true, "autoBatch":false, "completionGraceMs":0,
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let a = q.new_event_ids(1)?[0];
    let b = q.new_event_ids(1)?[0];
    for id in [a, b] {
        assert!(q.publish_event(1, Event::new(id, "job", b"data"), None)?);
    }
    let first = q.turn_event(1, "g", None, json!({"readShard":0}))?.value;
    assert_eq!(first["event"]["eventId"], json!(a));
    let ticket = text(&first["event"]["receipt"])?.parse()?;
    // Both logical shards share one connection. Shard zero has no second item.
    q.node(0)?.metadata.clear();
    let next = q.turn_event(1, "g", Some(ticket), json!({}))?.value;
    assert_eq!(next["acknowledged"], true);
    assert_eq!(next["event"]["eventId"], json!(b));
    assert!(q.node(1)?.metadata.is_empty());
    let ticket = text(&next["event"]["receipt"])?.parse()?;
    let end = q
        .turn_event(1, "g", Some(ticket), json!({"readShard":0}))?
        .value;
    assert_eq!(end, json!({"acknowledged":true,"event":null}));
    q.close()
}

#[test]
fn compact_turn_with_expired_assignment_only_settles() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url,url], "namespace":format!("lease{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0, "fastSingle":true, "autoBatch":false, "completionGraceMs":0,
        "workerGroup":"workers", "workerLeaseMs":300000,
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let ids = q.new_event_ids(2)?;
    for &id in &ids {
        assert!(q.publish_event(1, Event::new(id, "job", b"pending"), None)?);
    }
    let first = q.turn_event(1, "g", None, json!({"readShard":0}))?.value;
    let ticket = text(&first["event"]["receipt"])?.parse()?;
    let lock = q.node(0)?;
    let cursor = q.0.cursor.load(Ordering::Relaxed);
    let reader = q.clone();
    let turn = thread::spawn(move || reader.turn_event(1, "g", Some(ticket), json!({})));
    let deadline = Instant::now() + Duration::from_secs(2);
    while q.0.cursor.load(Ordering::Relaxed) == cursor {
        assert!(Instant::now() < deadline);
        thread::yield_now();
    }
    q.0.assignments.lock().unwrap().1 = Some(Instant::now());
    drop(lock);
    assert_eq!(
        turn.join().unwrap()?.value,
        json!({"acknowledged":true,"event":null})
    );
    q.refresh_assignment()?;
    assert_eq!(q.consume_event(1, "g", false)?.unwrap().id, ids[1]);
    q.close()
}

#[test]
fn oversized_single_reuses_encoding_and_preserves_replay_checks() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url], "namespace":format!("large{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0,"autoBatch":false,"completionGraceMs":0,"fastSingle":true,
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let mut payload = Vec::new();
    for _ in 0..512 {
        payload.extend_from_slice(Uuid::new_v4().as_bytes());
    }
    for _ in 0..2 {
        let event = Event::new(Uuid::new_v4(), "job", &payload);
        let mut node = q.node(0)?;
        assert_eq!(q.offer(&mut node, 1, event, None)?, Some(true));
        assert_eq!(q.offer(&mut node, 1, event, None)?, Some(false));
        let mut conflict = event;
        conflict.payload = &payload[1..];
        assert!(q.offer(&mut node, 1, conflict, None).is_err());
        drop(node);
        let row = q.consume_event(1, "g", false)?.unwrap();
        assert_eq!(row.payload.as_ref(), payload);
        assert_eq!(q.ack_events(1, "g", &[row])?, 1);
        payload.extend_from_within(..);
    }
    q.close()
}

#[test]
fn single_offer_reads_id_from_row() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    for at in [None, Some(1_700_000_000_000)] {
        let q = DistributedQueue::open(json!({
            "shards":[url], "namespace":format!("offer{}", Uuid::new_v4().simple()),
            "maintenanceIntervalMs":0, "autoBatch":false, "completionGraceMs":0, "fastSingle":true,
        }))?;
        q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
        let mut node = q.node(0)?;
        let mut event = Event::new(Uuid::new_v4(), "job", b"first");
        event.scheduled_at_ms = at;
        for _ in 0..2 {
            event.id = Uuid::new_v4();
            assert_eq!(q.offer(&mut node, 1, event, None)?, Some(true));
            assert_eq!(q.offer(&mut node, 1, event, None)?, Some(false));
        }
        event.payload = b"conflict";
        assert!(q.offer(&mut node, 1, event, None).is_err());
        drop(node);
        q.close()?;
    }
    Ok(())
}

#[test]
fn expired_fanout_turn_still_settles_the_compact_receipt() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url], "namespace":format!("joint{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0, "workerGroup":"workers", "workerLeaseMs":300000,
        "autoBatch":false, "completionGraceMs":0, "fanoutGroups":["a","b"],
    }))?;
    for name in ["a", "b"] {
        q.create_consumer_group(1, name, &ConsumerOptions::default())?;
    }
    for id in q.new_event_ids(2)? {
        assert!(q.publish_event(1, Event::new(id, "job", b"x"), None)?);
    }
    let first = q.turn_fanout(1, None, json!({}))?.value;
    let receipt = first["event"]["receipt"].as_str().unwrap();
    assert_eq!(receipt.as_bytes()[14], b'4');
    q.0.assignments.lock().unwrap().1 = Some(Instant::now());
    let next = q.turn_fanout(1, Some(receipt), json!({}))?.value;
    assert_eq!(next["acknowledged"], true);
    assert!(next["event"].is_null());
    q.close()
}

#[test]
fn partial_fanout_reuses_frame_across_reads() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url], "namespace":format!("partial{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0,"readyFanout":true,"fanoutGroups":["a","b"],
    }))?;
    for name in ["a", "b"] {
        q.create_consumer_group(1, name, &ConsumerOptions::default())?;
    }
    let bodies: Vec<_> = (0..12u8).map(|v| [v; 1024]).collect();
    let batch: Vec<_> = bodies
        .iter()
        .map(|body| Event::new(Uuid::new_v4(), "job", body))
        .collect();
    assert_eq!(q.publish_events(1, &batch, None)?, 12);
    for i in 0..3 {
        let page = if i == 1 {
            q.consume_ready_fanout_blocks(4, json!({}))?
        } else {
            q.consume_fanout_blocks(1, 4, json!({}))?
        };
        let meta: Value = serde_json::from_slice(&q.node(0)?.metadata)?;
        assert_eq!(meta["cache"].as_array().unwrap().len(), usize::from(i != 0));
        assert_eq!(q.node(0)?.partial.is_empty(), i == 2);
        let blocks = &page.value["blocks"];
        assert_eq!(blocks[0]["eventIds"][0], json!(batch[i * 4].id));
        assert_eq!(page.data.as_ref(), bodies[4 * i..4 * i + 4].concat());
        assert_eq!(q.ack_fanout_blocks(1, blocks)?, 4);
    }
    q.close()
}

#[test]
fn interleaved_partial_reads_keep_each_lane() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url], "namespace":format!("partial{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0,
    }))?;
    let bodies: Vec<_> = (0..24u8).map(|v| [v; 1024]).collect();
    let events: Vec<_> = bodies
        .iter()
        .map(|body| Event::new(Uuid::new_v4(), "job", body))
        .collect();
    for (i, batch) in events.chunks(12).enumerate() {
        let lane = i as i64 + 1;
        q.create_consumer_group(lane, "g", &ConsumerOptions::default())?;
        assert_eq!(q.publish_events(lane, batch, None)?, 12);
    }
    for step in 0..3 {
        for (i, batch) in events.chunks(12).enumerate() {
            let page = q.consume_events(i as i64 + 1, "g", 4, false)?;
            assert_eq!(page.len(), 4);
            for (j, item) in page.iter().enumerate() {
                let want = batch[step * 4 + j];
                assert_eq!(item.id, want.id);
                assert_eq!(item.payload.as_ref(), want.payload);
            }
            if step == 1 && i == 0 {
                let meta: Value = serde_json::from_slice(&q.node(0)?.metadata)?;
                let keys = meta["cache"].as_array().unwrap();
                assert_eq!(keys.len(), 2);
                assert_ne!(keys[0], keys[1]);
            }
        }
    }
    assert!(q.node(0)?.partial.is_empty());
    q.close()
}

#[test]
fn auto_publisher_keeps_replay_mask_and_payloads() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url], "namespace":format!("auto{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0,"autoBatch":{"maxItems":16,"maxWaitMs":100},
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let payloads: Vec<_> = (0..16).map(|i| vec![i as u8; 19 * i]).collect();
    let events: Vec<_> = payloads
        .iter()
        .map(|data| Event::new(Uuid::new_v4(), "job", data))
        .collect();
    assert_eq!(q.publish_events(1, &events[..1], None)?, 1);
    thread::scope(|scope| {
        for (i, &event) in events.iter().enumerate() {
            let q = &q;
            scope.spawn(move || assert_eq!(q.publish_event(1, event, None).unwrap(), i != 0));
        }
    });
    assert!(q
        .publish_event(1, Event::new(Uuid::new_v4(), "", b""), None)
        .is_err());
    q.flush()?;
    let mut want: HashMap<_, _> = events.iter().map(|e| (e.id, e.payload)).collect();
    while let Some(row) = q.consume_event(1, "g", false)? {
        assert_eq!(want.remove(&row.id).unwrap(), row.payload.as_ref());
        assert_eq!(q.ack_events(1, "g", &[row])?, 1);
    }
    assert!(want.is_empty());
    q.close()
}
