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
    // The last read found the ordinary layout, so the next one asks before switching.
    assert_eq!(q.consume_event(1, "g", false)?.unwrap().id, event.id);
    let probe: Value = serde_json::from_slice(&q.node(0)?.metadata)?;
    assert_eq!(probe["cold"], "probe");
    q.node(0)?.metadata.clear();
    assert!(q.consume_event(1, "g", false)?.is_none());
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

#[test]
fn worker_lease_reconnects_and_reports_failed_renewals() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let errors = Arc::new(Mutex::new(Vec::new()));
    let seen = errors.clone();
    let q = DistributedQueue::with_hooks(
        json!({
            "shards":[url,url], "namespace":format!("renew{}", Uuid::new_v4().simple()),
            "maintenanceIntervalMs":0, "workerGroup":"workers", "workerLeaseMs":600,
        }),
        Duration::from_secs(5),
        QueueHooks {
            on_idle_error: Some(Arc::new(move |e| seen.lock().unwrap().push(e.to_string()))),
            ..Default::default()
        },
    )?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let ids = q.new_event_ids(4)?;
    let events: Vec<_> = ids.iter().map(|&id| Event::new(id, "job", b"x")).collect();
    assert_eq!(q.publish_events(1, &events, None)?, 4);
    let wait = |done: &dyn Fn() -> bool| {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !done() {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(10));
        }
    };
    let expired = || q.assigned_shards().unwrap().is_empty();

    let on_member = |cmd: &mut redis::Cmd| {
        let mut member = q.0.member.lock().unwrap();
        router::command(&mut member.as_mut().unwrap().q, cmd)
    };
    let Reply::Int(id) = on_member(redis::cmd("CLIENT").arg("ID"))? else {
        return Err(INVALID.into());
    };
    router::command(
        &mut *q.node(0)?,
        redis::cmd("CLIENT").arg("KILL").arg("ID").arg(id),
    )?;
    wait(&|| !errors.lock().unwrap().is_empty());
    thread::sleep(Duration::from_millis(1200));
    let first = q.consume_event(1, "g", false)?.unwrap();
    assert_eq!(errors.lock().unwrap().len(), 1);

    // A key of the wrong type rejects every renewal.
    let key = q.0.member.lock().unwrap().as_ref().unwrap().key.clone();
    let mut swap = redis::cmd("SET");
    router::command(&mut *q.node(0)?, swap.arg(&key).arg("x"))?;
    wait(&expired);
    for error in [
        q.consume_events(1, "g", 2, false).err(),
        q.consume_event_pages("g", json!([{"lane":"1","scheduled":false}]), 2, json!({}))
            .err(),
        q.consume(1).err(),
        q.process_events(1, "g", 2, ReadOptions::default(), |_| Ok(()))
            .err(),
    ] {
        let error = error.unwrap().to_string();
        assert!(
            error.contains("lease expired: ") && error.contains("WRONGTYPE"),
            "{error}"
        );
    }
    assert_eq!(q.ack_events(1, "g", &[first])?, 1);
    router::command(&mut *q.node(0)?, redis::cmd("DEL").arg(&key))?;
    wait(&|| !expired());
    assert_eq!(q.consume_events(1, "g", 4, false)?.len(), 3);
    q.close()
}

#[test]
fn background_failures_print_their_cause() -> Result<()> {
    let Some(q) = open(&format!("report{}", Uuid::new_v4().simple())) else {
        return Ok(());
    };
    if std::env::var_os("TAMMAR_TEST_REPORT").is_some() {
        q.report(&*Box::<dyn std::error::Error + Send + Sync>::from(
            "lease refused",
        ));
        return q.close();
    }
    let output = std::process::Command::new(std::env::current_exe()?)
        .args(["--exact", "--nocapture"])
        .arg("distributed::tests::background_failures_print_their_cause")
        .env("TAMMAR_TEST_REPORT", "1")
        .output()?;
    let text = String::from_utf8(output.stderr)?;
    assert!(
        text.contains("Tammar background operation failed: lease refused"),
        "{text}"
    );
    q.close()
}

type Replies = Arc<Mutex<Vec<Reply>>>;
/// Records one reply for each round trip.
struct Recorder(Connection, Replies);
impl redis::ConnectionLike for Recorder {
    fn req_packed_command(&mut self, cmd: &[u8]) -> redis::RedisResult<Reply> {
        let reply = self.0.req_packed_command(cmd)?;
        self.1.lock().unwrap().push(reply.clone());
        Ok(reply)
    }
    fn req_packed_commands(
        &mut self,
        cmd: &[u8],
        offset: usize,
        count: usize,
    ) -> redis::RedisResult<Vec<Reply>> {
        self.0.req_packed_commands(cmd, offset, count)
    }
    fn get_db(&self) -> i64 {
        self.0.get_db()
    }
    fn check_connection(&mut self) -> bool {
        self.0.check_connection()
    }
    fn is_open(&self) -> bool {
        self.0.is_open()
    }
}
impl Link for Recorder {
    fn receive(&mut self, cmds: &[redis::Cmd]) -> redis::RedisResult<Vec<Reply>> {
        self.0.send(cmds)?;
        let replies = self.0.receive(cmds)?;
        self.1.lock().unwrap().push(Reply::Array(replies.clone()));
        Ok(replies)
    }
}
/// Runs every command and loses the reply.
struct Lossy(Connection);
impl redis::ConnectionLike for Lossy {
    fn req_packed_command(&mut self, cmd: &[u8]) -> redis::RedisResult<Reply> {
        self.0.req_packed_command(cmd)?;
        Err(std::io::Error::from(std::io::ErrorKind::ConnectionReset).into())
    }
    fn req_packed_commands(
        &mut self,
        cmd: &[u8],
        offset: usize,
        count: usize,
    ) -> redis::RedisResult<Vec<Reply>> {
        self.0.req_packed_commands(cmd, offset, count)
    }
    fn get_db(&self) -> i64 {
        self.0.get_db()
    }
    fn check_connection(&mut self) -> bool {
        self.0.check_connection()
    }
    fn is_open(&self) -> bool {
        self.0.is_open()
    }
}
impl Link for Lossy {
    fn receive(&mut self, cmds: &[redis::Cmd]) -> redis::RedisResult<Vec<Reply>> {
        self.0.receive(cmds)
    }
}
fn record(q: &DistributedQueue) -> Result<Replies> {
    let replies = Replies::default();
    let mut node = q.node(0)?;
    let conn = node.conn.take().unwrap();
    node.conn = Some(Box::new(Recorder(conn, replies.clone())));
    Ok(replies)
}
fn id_on(shard: u8, width: usize) -> Uuid {
    std::iter::repeat_with(Uuid::new_v4)
        .find(|&id| owner(id, width) == shard as usize)
        .unwrap()
}

#[test]
fn mixed_routes_pause_compact_offers() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    // Both logical shards share one connection but not their routes.
    let q = DistributedQueue::open(json!({
        "shards":[url,url], "namespace":format!("mixed{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0, "fastSingle":true, "autoBatch":false, "completionGraceMs":0,
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let publish = |shard: u8, kind| -> Result<()> {
        assert!(q.publish_event(1, Event::new(id_on(shard, 2), kind, b"x"), None)?);
        Ok(())
    };
    publish(0, "job")?;
    publish(1, "job")?;
    let hold = |shard: usize| q.0.compact[shard].lock().unwrap().offer_after;
    assert!(hold(0).is_none());
    publish(0, "mail")?;
    let until = hold(0).unwrap();
    assert!(until <= Instant::now() + Duration::from_millis(100));
    q.0.compact[0].lock().unwrap().offer_after = Some(until + Duration::from_secs(60));

    let calls = record(&q)?;
    for kind in ["job", "mail", "job", "mail"] {
        publish(0, kind)?;
    }
    assert_eq!(calls.lock().unwrap().len(), 4);
    let offers = |shard| -> Result<bool> {
        calls.lock().unwrap().clear();
        q.node(0)?.metadata.clear();
        publish(shard, "job")?;
        assert_eq!(calls.lock().unwrap().len(), 1);
        Ok(q.node(0)?.metadata.is_empty())
    };
    assert!(!offers(0)?);
    assert!(offers(1)?);
    let read = ReadOptions {
        read_shard: Some(0),
        ..Default::default()
    };
    let rows = q.consume_with(1, "g", 20, read)?;
    assert_eq!(rows.len(), 7);
    assert_eq!(q.ack_events(1, "g", &rows)?, 7);

    // One route is worth another attempt once the hold ends.
    q.0.compact[0].lock().unwrap().offer_after = Some(Instant::now());
    publish(0, "job")?;
    assert!(offers(0)?);
    q.close()
}

#[test]
fn ordinary_single_reads_take_one_round_trip() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url], "namespace":format!("layout{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0, "fastSingle":true, "autoBatch":false, "completionGraceMs":0,
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let turn = |token: Option<Uuid>| -> Result<(Value, bool)> {
        let result = q.turn_event(1, "g", token, json!({}))?.value;
        Ok((result["event"].clone(), result["acknowledged"] == true))
    };
    let token =
        |event: &Value| -> Result<Option<Uuid>> { Ok(Some(text(&event["receipt"])?.parse()?)) };
    assert!(q.consume_event(1, "g", false)?.is_none());
    let calls = record(&q)?;
    // A type for each event stores separate records. One type stores a packet.
    for kinds in [&["a", "b", "c", "d", "e", "f"][..], &["job"]] {
        let ids = q.new_event_ids(6)?;
        let events: Vec<_> = ids
            .iter()
            .enumerate()
            .map(|(i, &id)| Event::new(id, kinds[i % kinds.len()], b"x"))
            .collect();
        assert_eq!(q.publish_events(1, &events, None)?, 6);
        calls.lock().unwrap().clear();
        let first = q.consume_event(1, "g", false)?.unwrap();
        assert_eq!(first.id, ids[0]);
        let mut last = Some(first.receipt);
        for &id in &ids[1..] {
            let (event, acknowledged) = turn(last)?;
            assert_eq!((&event["eventId"], acknowledged), (&json!(id), true));
            last = token(&event)?;
        }
        assert_eq!(turn(last)?, (Value::Null, true));
        assert_eq!(turn(last)?, (Value::Null, false));
        assert!(q.consume_event(1, "g", false)?.is_none());
        assert_eq!(calls.lock().unwrap().len(), 9);
    }

    // The next single publications open a compact route, and reads follow it.
    let ids = q.new_event_ids(3)?;
    for &id in &ids {
        assert!(q.publish_event(1, Event::new(id, "job", b"x"), None)?);
    }
    let (event, acknowledged) = turn(None)?;
    assert_eq!((&event["eventId"], acknowledged), (&json!(ids[0]), false));
    calls.lock().unwrap().clear();
    q.node(0)?.metadata.clear();
    let (event, acknowledged) = turn(token(&event)?)?;
    assert_eq!((&event["eventId"], acknowledged), (&json!(ids[1]), true));
    assert_eq!(calls.lock().unwrap().len(), 1);
    assert!(q.node(0)?.metadata.is_empty());

    // A turn that expects the ordinary layout settles its receipt only once.
    q.0.compact[0].lock().unwrap().regular_reads = true;
    let last = token(&event)?;
    let (event, acknowledged) = turn(last)?;
    assert_eq!((&event["eventId"], acknowledged), (&json!(ids[2]), true));
    assert!(!q.0.compact[0].lock().unwrap().regular_reads);
    assert_eq!(turn(last)?, (Value::Null, false));
    assert_eq!(turn(token(&event)?)?, (Value::Null, true));
    q.close()
}

#[test]
fn dead_letters_fetch_only_the_newest_bodies() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url,url,url], "namespace":format!("dead{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0,
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    assert!(q.dead_letters(1, "g", 5)?.is_empty());
    let mut failed = Vec::new();
    // Failures alternate between shards 0 and 1, then finish on shard 2.
    for shard in [0u8, 1, 0, 1, 2, 2] {
        let id = id_on(shard, 3);
        assert!(q.publish_event(1, Event::new(id, "job", id.as_bytes()), None)?);
        let rows = q.consume_with(
            1,
            "g",
            1,
            ReadOptions {
                read_shard: Some(shard),
                ..Default::default()
            },
        )?;
        assert_eq!(rows[0].id, id);
        assert_eq!(q.fail_events(1, "g", &rows, "bad")?, 1);
        thread::sleep(Duration::from_millis(2));
        failed.insert(0, id);
    }
    let replies = record(&q)?;
    for limit in [1, 3, 10] {
        replies.lock().unwrap().clear();
        let rows = q.dead_letters(1, "g", limit)?;
        let ids: Vec<_> = rows.iter().map(|row| row.id).collect();
        assert_eq!(ids, failed[..limit.min(6)]);
        assert!(rows.iter().all(|row| &row.payload[..] == row.id.as_bytes()));
        // Header replies are one string. Only the pages carry bodies.
        let bodies: usize = replies
            .lock()
            .unwrap()
            .iter()
            .map(|reply| {
                if let Reply::Array(page) = reply {
                    page.len()
                } else {
                    0
                }
            })
            .sum();
        assert_eq!(bodies, ids.len());
    }
    q.close()
}

/// Reads and acknowledges everything the group can claim.
fn drain(q: &DistributedQueue, lane: i64, group: &str) -> Result<Vec<Message>> {
    let mut seen = Vec::new();
    for scheduled in [false, true] {
        loop {
            let page = q.consume_events(lane, group, 50, scheduled)?;
            if page.is_empty() {
                break;
            }
            assert_eq!(q.ack_events(lane, group, &page)?, page.len());
            seen.extend(page.into_iter().map(|row| row.message));
        }
    }
    Ok(seen)
}
fn assert_rows(seen: &[Message], events: &[Event]) {
    let mut pending: HashMap<_, _> = events.iter().map(|e| (e.id, e)).collect();
    assert_eq!(pending.len(), events.len());
    for row in seen {
        let event = pending.remove(&row.id).unwrap();
        assert_eq!(row.kind.as_ref(), event.kind);
        assert_eq!(row.payload.as_ref(), event.payload);
        assert_eq!(row.scheduled_at_ms, event.scheduled_at_ms);
    }
    assert!(pending.is_empty());
}

#[test]
fn mixed_types_share_frames_all_or_nothing_on_each_shard() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let kinds = ["file.created", "file.removed", "user.joined"];
    let start = now() - 86_400_000;
    let payloads: Vec<_> = (0..384u32).map(|i| i.to_be_bytes().repeat(8)).collect();
    for (shards, grace) in [(1, 60_000), (1, 0), (2, 60_000)] {
        for spread in [None, Some(1), Some(600_000)] {
            let q = DistributedQueue::open(json!({
                "shards":vec![&url; shards], "namespace":format!("types{}", Uuid::new_v4().simple()),
                "maintenanceIntervalMs":0, "completionGraceMs":grace
            }))?;
            q.create_consumer_group(1, "all", &ConsumerOptions::default())?;
            let files = ConsumerOptions {
                filters: vec!["file.*".into()],
                ..Default::default()
            };
            q.create_consumer_group(1, "files", &files)?;
            let event = |i: usize| Event {
                id: id_on((i >> 1 & 1) as u8 % shards as u8, shards),
                kind: if i == 77 { "user.left" } else { kinds[i % 3] },
                payload: &payloads[i],
                scheduled_at_ms: spread
                    .filter(|_| !i.is_multiple_of(5))
                    .map(|ms| start + (i as i64 * 7 % 97) * ms),
                fair_key: None,
                cost: 1,
            };
            let page: Vec<_> = (0..384).map(event).collect();
            let publish = |events: &[Event], extra: Option<usize>| -> Result<usize> {
                let mut checks = publish::RequiredGroups::new(&["all"])?;
                for (i, e) in events.iter().enumerate() {
                    if extra == Some(i) {
                        checks.insert(e.id, vec!["files", "later"])?;
                    } else if e.kind == "file.removed" {
                        checks.insert(e.id, vec!["files"])?;
                    }
                }
                q.publish_batch(1, events, None, Some(&checks))
            };
            assert!(publish(&page, Some(100)).is_err());
            assert_eq!(q.stats()?["ready"], 0);
            let calls = record(&q)?;
            assert_eq!(publish(&page, None)?, 384);
            // One check for each of several shards and one write.
            assert_eq!(calls.lock().unwrap().len(), if shards == 1 { 1 } else { 4 });
            let stats = q.stats()?;
            // Every type and delivery mode starts its own frame. A record per event leaves 384 bodies.
            let bodies = stats["bodies"].as_u64().unwrap();
            assert!(bodies <= if shards == 1 { 12 } else { 18 }, "{bodies}");
            assert_eq!(stats["ready"], 384 + 256);

            // Bytes, times and types decide a retry, not the batch that carried it.
            assert_eq!(publish(&page, None)?, 0);
            let mut part: Vec<_> = page[180..380].to_vec();
            part.reverse();
            assert_eq!(publish(&part, None)?, 0);
            part.retain(|e| e.kind == "file.removed");
            assert_eq!(q.publish_events(1, &part, None)?, 0);
            for row in &page[70..90] {
                assert!(!q.publish_event(1, *row, None)?);
            }
            let changes: [fn(&mut Event); 3] = [
                |e| e.kind = "user.joined",
                |e| e.payload = b"other",
                |e| e.scheduled_at_ms = Some(1),
            ];
            for change in changes {
                let mut changed = page.clone();
                change(&mut changed[3]);
                assert!(publish(&changed, None).is_err());
            }
            assert_eq!(q.stats()?["ready"], stats["ready"]);

            assert_rows(&drain(&q, 1, "all")?, &page);
            let files: Vec<_> = page
                .iter()
                .filter(|e| e.kind.starts_with("file."))
                .copied()
                .collect();
            assert_rows(&drain(&q, 1, "files")?, &files);
            let left = q.stats()?;
            assert_eq!([&left["ready"], &left["timers"], &left["bodies"]], [0, 0, 0]);
            assert_eq!(publish(&page, None)?, if grace == 0 { 384 } else { 0 });
            q.close()?;
        }
    }
    Ok(())
}

#[test]
fn many_types_and_joint_subscribers_keep_every_event() -> Result<()> {
    for types in [4, 40] {
        let Some(q) = open(&format!("many{}", Uuid::new_v4().simple())) else {
            return Ok(());
        };
        for group in ["a", "b"] {
            q.create_consumer_group(1, group, &ConsumerOptions::default())?;
        }
        let kinds: Vec<_> = (0..types).map(|i| format!("job.{i}")).collect();
        let payloads: Vec<_> = (0..200u8).map(|i| [i; 40]).collect();
        let events: Vec<_> = payloads
            .iter()
            .enumerate()
            .map(|(i, payload)| Event::new(Uuid::new_v4(), &kinds[i % types], payload))
            .collect();
        assert_eq!(q.publish_events(1, &events, None)?, 200);
        assert_eq!(q.publish_events(1, &events, None)?, 0);
        let bodies = q.stats()?["bodies"].as_u64().unwrap();
        assert_eq!(bodies, if types == 4 { 4 } else { 200 });
        if types == 4 {
            let mut seen = 0;
            loop {
                let blocks = q.consume_fanout_blocks(1, 100, json!({}))?.value["blocks"].clone();
                if blocks == json!([]) {
                    break;
                }
                seen += count(&blocks);
                assert_eq!(q.ack_fanout_blocks(1, &blocks)? as u64, count(&blocks));
            }
            assert_eq!(seen, 200);
        } else {
            assert_rows(&drain(&q, 1, "a")?, &events);
        }
        q.close()?;
    }
    Ok(())
}

#[test]
fn a_replay_mixed_with_new_events_stores_the_new_ones_in_frames() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    for shards in [1usize, 2] {
        let size = 64 * shards;
        let q = DistributedQueue::open(json!({
            "shards":vec![&url; shards], "namespace":format!("fresh{}", Uuid::new_v4().simple()),
            "maintenanceIntervalMs":0, "autoBatch":{"maxItems":40,"maxWaitMs":5000}
        }))?;
        q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
        let payloads: Vec<_> = (0..size as u64).map(|i| i.to_be_bytes()).collect();
        let page = |scheduled: bool| -> Vec<Event> {
            let ids = (0..size).map(|i| id_on((i % shards) as u8, shards));
            ids.zip(&payloads)
                .enumerate()
                .map(|(i, (id, payload))| Event {
                    scheduled_at_ms: scheduled.then_some(1_700_000_000_000 + i as i64),
                    ..Event::new(id, "job", payload)
                })
                .collect()
        };
        let (old, now, later) = (page(false), page(false), page(true));
        assert_eq!(q.publish_events(1, &old, None)?, size);
        let bodies = || -> Result<u64> { Ok(q.stats()?["bodies"].as_u64().unwrap()) };
        let before = bodies()?;
        // Replayed rows lead, trail and split the new ones.
        let last = [old[size - 1]];
        let mixed = [&old[..5], &now[..40], &later, &old[5..9], &now[40..], &last].concat();
        let mut changed = mixed.clone();
        changed[3].payload = b"other";
        assert!(q.publish_events(1, &changed, None).is_err());
        assert_eq!(bodies()?, before);
        let calls = record(&q)?;
        assert_eq!(q.publish_events(1, &mixed, None)?, 2 * size);
        assert!(calls.lock().unwrap().len() <= 3 * shards);
        assert_eq!(bodies()? - before, 2 * shards as u64);
        assert_eq!(q.stats()?["ready"], 3 * size);
        assert_eq!(q.publish_events(1, &mixed, None)?, 0);

        // Single calls that share a batch with replays keep their own results and one frame.
        let singles: Vec<_> = (0..40)
            .map(|i| match i % 4 {
                0 => old[i * shards],
                _ => Event::new(id_on(0, shards), "job", b"single"),
            })
            .collect();
        let before = bodies()?;
        thread::scope(|scope| {
            let calls: Vec<_> = singles
                .iter()
                .map(|e| scope.spawn(|| q.publish_event(1, *e, None).unwrap()))
                .collect();
            for (i, call) in calls.into_iter().enumerate() {
                assert_eq!(call.join().unwrap(), i % 4 > 0);
            }
        });
        assert_eq!(bodies()?, before + 1);
        let added: Vec<_> = singles
            .into_iter()
            .filter(|e| e.payload == b"single")
            .collect();
        assert_rows(&drain(&q, 1, "g")?, &[old, now, later, added].concat());
        q.close()?;
    }
    Ok(())
}

#[test]
fn scheduled_events_published_out_of_order_free_every_due_frame() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let start = now();
    let payloads: Vec<_> = (0..512u64).map(|i| i.to_be_bytes()).collect();
    for shards in [1usize, 2] {
        let q = DistributedQueue::open(json!({
            "shards":vec![&url; shards], "namespace":format!("due{}", Uuid::new_v4().simple()),
            "maintenanceIntervalMs":0
        }))?;
        q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
        // Every other event is an hour away. Each type fills whole frames of its own.
        let mut events: Vec<_> = (0..512i64)
            .map(|i| Event {
                scheduled_at_ms: Some(match i % 2 {
                    0 => start - 1000 - (i * 37) % 512,
                    _ => start + 3_600_000 + i,
                }),
                ..Event::new(
                    id_on((i >> 1 & 1) as u8 % shards as u8, shards),
                    if i & 4 == 0 { "job" } else { "mail" },
                    &payloads[i as usize],
                )
            })
            .collect();
        assert_eq!(q.publish_events(1, &events, None)?, events.len());
        assert_eq!(q.stats()?["bodies"], 8);
        let due: Vec<_> = events
            .iter()
            .filter(|e| e.scheduled_at_ms < Some(start))
            .copied()
            .collect();
        assert_rows(&drain(&q, 1, "g")?, &due);
        assert_eq!(q.stats()?["bodies"], 4);
        events.reverse();
        assert_eq!(q.publish_events(1, &events, None)?, 0);
        q.close()?;
    }
    Ok(())
}

#[test]
fn a_conflicting_single_leaves_the_rest_of_its_batch_intact() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    for (shards, grace, joint) in [(1, 60_000, false), (1, 0, false), (2, 60_000, true)] {
        let mut options = json!({
            "shards":vec![&url; shards], "namespace":format!("clash{}", Uuid::new_v4().simple()),
            "maintenanceIntervalMs":0, "completionGraceMs":grace,
            "autoBatch":{"maxItems":26,"maxWaitMs":5000}
        });
        if joint {
            options["fanoutGroups"] = json!(["g", "h"]);
        }
        let q = DistributedQueue::open(options)?;
        for group in ["g", "h"] {
            q.create_consumer_group(1, group, &ConsumerOptions::default())?;
        }
        let original = Event::new(id_on(0, shards), "job", b"body");
        assert_eq!(q.publish_events(1, &[original], None)?, 1);
        let mut events: Vec<_> = (0..50)
            .map(|i| Event {
                scheduled_at_ms: (i % 2 > 0).then(|| now() - 1000),
                ..Event::new(id_on(0, shards), "job", b"body")
            })
            .collect();
        // One ID clashes in the immediate window. Another payload clashes in the scheduled one.
        let mut calls = events.clone();
        let clash = Event::new(original.id, "job", b"other");
        calls.insert(20, clash);
        calls.push(Event {
            scheduled_at_ms: Some(1),
            ..original
        });
        thread::scope(|scope| {
            let calls: Vec<_> = calls
                .iter()
                .map(|e| scope.spawn(|| q.publish_event(1, *e, None)))
                .collect();
            for (i, call) in calls.into_iter().enumerate() {
                match (i, call.join().unwrap()) {
                    (20 | 51, result) => {
                        let error = result.unwrap_err().to_string();
                        assert!(error.to_lowercase().contains("conflicting event id"), "{error}");
                    }
                    (_, result) => assert!(result.unwrap()),
                }
            }
        });
        assert_eq!(q.publish_events(1, &events, None)?, 0);
        events.push(original);
        assert_rows(&drain(&q, 1, "g")?, &events);
        q.close()?;
    }
    Ok(())
}

#[test]
fn an_unconfirmed_window_is_never_sent_again() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":[url], "namespace":format!("lost{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0, "autoBatch":{"maxItems":4,"maxWaitMs":5000}
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let calls = record(&q)?;
    let mut node = q.node(0)?;
    let conn = node.conn.take().unwrap();
    node.conn = Some(Box::new(Lossy(conn)));
    drop(node);
    let events: Vec<_> = (0..4)
        .map(|_| Event::new(Uuid::new_v4(), "job", b"body"))
        .collect();
    thread::scope(|scope| {
        let calls: Vec<_> = events
            .iter()
            .map(|e| scope.spawn(|| q.publish_event(1, *e, None)))
            .collect();
        for call in calls {
            assert!(call.join().unwrap().is_err());
        }
    });
    assert_eq!(calls.lock().unwrap().len(), 1);
    q.close()
}

#[test]
fn single_events_with_different_terms_share_a_request() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    for (shards, grace) in [(1, 60_000), (1, 0), (2, 60_000)] {
        let q = DistributedQueue::open(json!({
            "shards":vec![&url; shards], "namespace":format!("terms{}", Uuid::new_v4().simple()),
            "maintenanceIntervalMs":0, "completionGraceMs":grace, "autoBatch":{"maxWaitMs":1}
        }))?;
        for (group, filter) in [("all", "*"), ("audit", "job.*")] {
            let options = ConsumerOptions {
                filters: vec![filter.into()],
                ..Default::default()
            };
            q.create_consumer_group(1, group, &options)?;
        }
        let kinds: Vec<_> = (0..4).map(|i| format!("job.{i}")).collect();
        let payloads: Vec<_> = (0..32u8).map(|i| vec![i; if i == 9 { 9000 } else { 40 }]).collect();
        // No two events share a type, lifetime, delivery mode and list of required groups.
        let event = |i: usize| Event {
            scheduled_at_ms: (!i.is_multiple_of(2)).then(|| now() - 1000),
            ..Event::new(id_on(0, shards), &kinds[i % 4], &payloads[i])
        };
        let ttl = |i: usize| (i > 0).then(|| 600_000 + i as u64);
        let guard = |i: usize| match i % 3 {
            0 => vec![],
            1 => vec!["all"],
            _ => vec!["audit", "all"],
        };
        let calls = record(&q)?;
        let publish = |events: &[Event], ttls: &[Option<u64>], guards: &[Vec<&str>]| {
            calls.lock().unwrap().clear();
            let locked = q.node(0).unwrap();
            thread::scope(|scope| -> Vec<Result<bool>> {
                let sent: Vec<_> = events
                    .iter()
                    .zip(ttls)
                    .zip(guards)
                    .map(|((e, ttl), names)| {
                        let q = &q;
                        scope.spawn(move || {
                            q.publish_event_with_required_groups(1, *e, *ttl, names)
                        })
                    })
                    .collect();
                // Everyone waits for the connection. A second window can open on a slow machine.
                q.0.auto.wait_alone(events.len());
                drop(locked);
                sent.into_iter().map(|call| call.join().unwrap()).collect()
            })
        };
        let events: Vec<_> = (0..32).map(event).collect();
        let ttls: Vec<_> = (0..32).map(ttl).collect();
        let guards: Vec<_> = (0..32).map(guard).collect();
        for result in publish(&events, &ttls, &guards) {
            assert!(result?);
        }
        assert_eq!(calls.lock().unwrap().len(), 1);
        for result in publish(&events, &ttls, &guards) {
            assert!(!result?);
        }
        assert_eq!(calls.lock().unwrap().len(), 1);

        // A refused request is divided, and every call receives its own answer.
        let more: Vec<_> = (0..32).map(event).collect();
        let mut mixed = more.clone();
        let mut strict = guards.clone();
        mixed[3].id = events[3].id;
        mixed[3].payload = b"other";
        mixed[8].kind = "mail";
        strict[8] = vec!["audit"];
        strict[20] = vec!["all", "missing"];
        let results = publish(&mixed, &ttls, &strict);
        for (i, result) in results.into_iter().enumerate() {
            match i {
                3 => assert!(format!("{}", result.unwrap_err()).contains("conflicting event ID")),
                8 | 20 => {
                    assert!(format!("{}", result.unwrap_err()).contains("required consumer group"))
                }
                _ => assert!(result?),
            }
        }
        let added: Vec<_> = (0..32)
            .filter(|i| ![3, 8, 20].contains(i))
            .map(|i| more[i])
            .collect();
        let expected = [events.clone(), added].concat();
        let seen = drain(&q, 1, "all")?;
        assert_rows(&seen, &expected);
        for row in &seen {
            let i = row.payload[0] as usize;
            assert_eq!(row.expires_at_ms.is_some(), ttls[i].is_some());
            if let (Some(at), Some(end)) = (row.scheduled_at_ms, row.expires_at_ms) {
                assert_eq!((end - at) as u64, ttls[i].unwrap());
            }
        }
        assert_rows(&drain(&q, 1, "audit")?, &expected);
        assert_eq!(q.stats()?["bodies"], 0);
        q.close()?;
    }
    Ok(())
}

#[test]
fn process_events_reports_different_reasons_in_one_request() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    for shards in [1, 2] {
        let q = DistributedQueue::open(json!({
            "shards":vec![&url; shards], "namespace":format!("why{}", Uuid::new_v4().simple()),
            "maintenanceIntervalMs":0
        }))?;
        q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
        // A packed frame and single events of one shard.
        let events: Vec<_> = (0..24)
            .map(|_| Event::new(id_on(0, shards), "job", b"body"))
            .collect();
        q.publish_events(1, &events[..20], None)?;
        for event in &events[20..] {
            q.publish_event(1, *event, None)?;
        }
        let calls = record(&q)?;
        let mut seen: HashMap<Uuid, Option<String>> = HashMap::new();
        while seen.len() < 24 {
            let mut read = 0;
            let result = q.process_events(1, "g", 64, ReadOptions::default(), |event| {
                read = calls.lock().unwrap().len();
                // Two failures share a reason.
                let i = seen.len();
                let reason = (i % 4 < 3).then(|| format!("reason {}", i / 2));
                seen.insert(event.id, reason.clone());
                reason.map_or(Ok(()), |reason| Err(reason.into()))
            });
            assert!(result.is_err());
            // One request for the successes and one for the failures.
            assert_eq!(calls.lock().unwrap().len() - read, 2);
        }
        let letters = q.dead_letters(1, "g", 100)?;
        assert_eq!(letters.len(), 18);
        for letter in letters {
            assert_eq!(Some(&letter.reason), seen[&letter.id].as_ref());
        }
        q.close()?;
    }
    Ok(())
}

fn cut(q: &mut Queue) -> Result<()> {
    let id: i64 = redis::cmd("CLIENT")
        .arg("ID")
        .query(&mut **q.conn.as_mut().unwrap())?;
    let url = std::env::var("TAMMAR_TEST_URL")?;
    let killed: i64 = redis::cmd("CLIENT")
        .arg(&["KILL", "ID", &id.to_string()])
        .query(&mut redis::Client::open(url)?.get_connection()?)?;
    assert_eq!(killed, 1);
    Ok(())
}

#[test]
fn a_lost_connection_returns_without_sending_the_unconfirmed_call_again() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let namespace = format!("cut{}", Uuid::new_v4().simple());
    let mut plain = Queue::connect(&url, &namespace)?;
    plain.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let event = Event::new(Uuid::new_v4(), "job", b"body");
    cut(&mut plain)?;
    assert!(plain.publish_events(1, &[event], None).is_err());
    assert_eq!(plain.publish_events(1, &[event], None)?, 1);

    let q = DistributedQueue::open(json!({
        "shards":[url,url], "namespace":format!("{namespace}s"), "maintenanceIntervalMs":0,
        "deliveryFence":{"url":url}
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    // The data connection.
    let event = Event::new(id_on(1, 2), "job", b"body");
    cut(&mut *q.node(0)?)?;
    assert!(q.publish_event(1, event, None).is_err());
    assert!(q.publish_event(1, event, None)?);
    assert!(!q.publish_event(1, event, None)?);
    // The reply to a claim is lost. The delivery stays leased instead of being claimed again.
    let mut node = q.node(0)?;
    let conn = node.conn.take().unwrap();
    node.conn = Some(Box::new(Lossy(conn)));
    drop(node);
    let read = ReadOptions {
        read_shard: Some(1),
        ..Default::default()
    };
    assert!(q.consume_with(1, "g", 8, read).is_err());
    assert!(q.consume_with(1, "g", 8, read)?.is_empty());
    // The control connection.
    q.0.t.with_control(|q| cut(q).unwrap());
    assert!(q.create_consumer_group(1, "h", &ConsumerOptions::default()).is_err());
    q.create_consumer_group(1, "h", &ConsumerOptions::default())?;
    // The delivery fence.
    let key = q.delivery_key(1, "g", "mail", event.id)?;
    cut(q.0.fence.lock().unwrap().as_mut().unwrap())?;
    assert!(q.reserve_delivery(&key).is_err());
    assert_eq!(q.reserve_delivery(&key)?, DeliveryState::Reserved);
    q.close()
}

#[test]
fn callers_behind_a_failed_reconnection_do_not_each_wait_for_one() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let down = format!("redis://{}", listener.local_addr()?);
    let attempts = Arc::new(AtomicUsize::new(0));
    let seen = attempts.clone();
    // This server accepts connections and closes them at once.
    thread::spawn(move || {
        for conn in listener.incoming() {
            seen.fetch_add(1, Ordering::Relaxed);
            drop(conn);
        }
    });
    let mut q = Queue::connect(&url, &format!("down{}", Uuid::new_v4().simple()))?;
    let up = std::mem::replace(&mut q.dial.client, redis::Client::open(down)?);
    q.conn = None;
    let started = Instant::now();
    for _ in 0..1000 {
        let error = q.stats().unwrap_err().to_string();
        assert!(error.contains("before dispatch"), "{error}");
    }
    let expected = 1 + started.elapsed().as_millis() as usize / 100;
    assert!((1..=expected).contains(&attempts.load(Ordering::Relaxed)));
    q.dial.client = up;
    thread::sleep(Duration::from_millis(110));
    q.stats()?;
    Ok(())
}

#[test]
fn an_empty_poll_asks_the_later_shards_together() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":vec![&url; 32], "namespace":format!("quiet{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    q.consume_events(1, "g", 64, false)?;
    let calls = record(&q)?;
    for (n, trips) in [(64, 6), (1, 6)] {
        calls.lock().unwrap().clear();
        assert!(q.consume_events(1, "g", n, false)?.is_empty());
        assert_eq!(calls.lock().unwrap().len(), trips);
    }
    // Two later shards have work. The next poll starts at the one that this poll left.
    for shard in [20, 25] {
        assert!(q.publish_event(1, Event::new(id_on(shard, 32), "job", b"body"), None)?);
    }
    assert_eq!(q.consume_events(1, "g", 64, false)?.len(), 1);
    calls.lock().unwrap().clear();
    assert_eq!(q.consume_events(1, "g", 64, false)?.len(), 1);
    assert_eq!(calls.lock().unwrap().len(), 1);
    q.close()
}

#[test]
fn one_poll_finds_due_work_on_any_shard() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    const SIZE: usize = 8;
    type Poll = fn(&DistributedQueue) -> Result<Value>;
    let polls: [(&str, Poll); 7] = [
        ("single", |q| q.call("consumeEvent", json!(["1", "a"])).map(|e| e["eventId"].clone())),
        ("page", |q| q.call("consumeEvents", json!(["1", "a", 64])).map(|e| e[0]["eventId"].clone())),
        ("scheduled", |q| {
            q.call("consumeEvents", json!(["1", "a", 64, {"scheduled":true}]))
                .map(|e| e[0]["eventId"].clone())
        }),
        ("timed", |q| {
            let mut found = Value::Null;
            q.process_events(1, "a", 64, ReadOptions::default(), |e| {
                found = json!(e.id);
                Ok(())
            })?;
            Ok(found)
        }),
        ("joint", |q| {
            q.call("consumeFanoutBlocks", json!(["1", 64]))
                .map(|e| e["blocks"][0]["eventIds"][0].clone())
        }),
        ("fanout", |q| q.call("turnFanout", json!(["1", null])).map(|e| e["event"]["eventId"].clone())),
        ("ready", |q| {
            q.call("consumeReadyFanoutPages", json!([64]))
                .map(|e| e[0]["blocks"][0]["eventIds"][0].clone())
        }),
    ];
    for (name, poll) in polls {
        for fast in [false, true] {
            let joint = matches!(name, "joint" | "fanout" | "ready");
            if fast && matches!(name, "joint" | "ready") {
                continue;
            }
            let mut options = json!({
                "shards":vec![&url; SIZE], "namespace":format!("due{}", Uuid::new_v4().simple()),
                "maintenanceIntervalMs":0, "autoBatch":!fast, "fastSingle":fast
            });
            if fast {
                options["completionGraceMs"] = json!(0);
            }
            if joint {
                options["fanoutGroups"] = json!(["a", "b"]);
                options["readyFanout"] = json!(name == "ready");
            }
            let q = DistributedQueue::open(options)?;
            q.create_consumer_group(1, "a", &ConsumerOptions::default())?;
            if joint {
                q.create_consumer_group(1, "b", &ConsumerOptions::default())?;
            }
            for shard in 0..SIZE {
                let event = Event {
                    scheduled_at_ms: (name == "scheduled").then(|| now() - 1000),
                    ..Event::new(id_on(shard as u8, SIZE), "job", b"body")
                };
                if fast {
                    assert!(q.publish_event(1, event, None)?);
                } else {
                    assert_eq!(q.publish_events(1, &[event], None)?, 1);
                }
                assert_eq!(poll(&q)?, json!(event.id), "{name} on shard {shard}");
                assert_eq!(poll(&q)?, Value::Null);
            }
            q.close()?;
        }
    }
    // An expired lease is due again without a separate sweep.
    let q = DistributedQueue::open(json!({
        "shards":vec![&url; SIZE], "namespace":format!("due{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":0
    }))?;
    let options = ConsumerOptions {
        ack_timeout_ms: 200,
        retry_delay_ms: 0,
        max_retries: 9,
        ..Default::default()
    };
    q.create_consumer_group(1, "a", &options)?;
    for shard in 0..SIZE {
        let event = Event::new(id_on(shard as u8, SIZE), "job", b"body");
        assert!(q.publish_event(1, event, None)?);
        assert_eq!(q.consume_events(1, "a", 64, false)?.len(), 1);
        thread::sleep(Duration::from_millis(210));
        let again = q.consume_events(1, "a", 64, false)?;
        assert_eq!(again.len(), 1, "lease on shard {shard}");
        assert_eq!(q.ack_events(1, "a", &again)?, 1);
    }
    q.close()
}

#[test]
fn quiet_shards_are_checked_less_often_but_on_time_for_the_next_deadline() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "shards":vec![&url; 4], "namespace":format!("rest{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":20, "retention":{}
    }))?;
    let options = ConsumerOptions {
        ack_timeout_ms: 500,
        max_retries: 1,
        retry_delay_ms: 0,
        ..Default::default()
    };
    q.create_consumer_group(1, "g", &options)?;
    let calls = record(&q)?;
    thread::sleep(Duration::from_millis(600));
    let seen = calls.lock().unwrap().len();
    // Shards and policies are checked after 20, 40, 80, 160, 320 and 320 ms.
    assert!((8..=8 * 7).contains(&seen), "{seen} commands");
    assert!(q.publish_event(1, Event::new(id_on(2, 4), "job", b"body"), None)?);
    let claimed = q.consume_event(1, "g", false)?.unwrap();
    // Nobody polls. The check that saw the lease returns when it expires.
    let due = claimed.ack_due_at_ms + 100 - now();
    thread::sleep(Duration::from_millis(due as u64));
    assert_eq!(q.stats()?["ready"], 1);
    q.close()
}

#[test]
fn a_new_policy_ends_the_wait_of_an_idle_retention_timer() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let q = DistributedQueue::open(json!({
        "url":url, "namespace":format!("rest{}", Uuid::new_v4().simple()),
        "maintenanceIntervalMs":60000, "retention":{}
    }))?;
    q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
    let resting = || q.0.retention_idle.lock().unwrap().resting();
    q.maintain_policies()?;
    assert!(resting());
    q.set_retention(
        json!({"kind":"dlq","lane":"1","group":"g"}),
        json!({"action":"discard","afterMs":0}),
    )?;
    assert!(!resting());
    q.close()
}

#[test]
fn one_timer_sweep_clears_every_due_policy_however_many_others_are_idle() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    for (policies, due) in [(24, 24), (150, 1)] {
        let q = DistributedQueue::open(json!({
            "shards":[url,url], "namespace":format!("due{}", Uuid::new_v4().simple()),
            "maintenanceIntervalMs":0, "completionGraceMs":0
        }))?;
        let options = ConsumerOptions {
            required: true,
            ack_timeout_ms: 1,
            ..Default::default()
        };
        for lane in 1..=policies {
            q.create_consumer_group(lane, "g", &options)?;
            q.set_retention(
                json!({"kind":"dlq","lane":lane.to_string(),"group":"g"}),
                json!({"action":"discard","afterMs":0}),
            )?;
        }
        for lane in policies - due + 1..=policies {
            let events = [0, 1].map(|shard| Event::new(id_on(shard, 2), "job", b"body"));
            assert_eq!(q.publish_events(lane, &events, None)?, 2);
            let mut count = 0;
            while count < 2 {
                count += q.consume_events(lane, "g", 8, false)?.len();
            }
        }
        thread::sleep(Duration::from_millis(10));
        q.sweep(1000)?;
        assert_eq!(q.stats()?["dead"], 2 * due);
        // A manual sweep keeps its page limit.
        assert_eq!(q.maintain_retention(1)?["discarded"], 1);
        q.maintain_policies()?;
        assert_eq!(q.stats()?["dead"], 0);
        q.close()?;
    }
    Ok(())
}

#[test]
fn clients_that_make_the_same_edits_together_all_succeed() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let name = format!("edits{}", Uuid::new_v4().simple());
    let options = json!({"shards":[url,url],"namespace":name,"maintenanceIntervalMs":0});
    let clients: Vec<_> = (0..3)
        .map(|_| DistributedQueue::open(options.clone()))
        .collect::<Result<_>>()?;
    let edit = |q: &DistributedQueue| -> Result<()> {
        for lane in 1..=100 {
            q.create_consumer_group(lane, "g", &ConsumerOptions::default())?;
        }
        Ok(())
    };
    thread::scope(|s| {
        let edits: Vec<_> = clients.iter().map(|q| s.spawn(move || edit(q))).collect();
        edits
            .into_iter()
            .try_for_each(|edits| edits.join().unwrap())
    })?;
    clients.into_iter().try_for_each(DistributedQueue::close)
}

#[test]
fn fair_reads_share_by_cost_and_return_unused_work() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    for shards in [1, 3] {
        let q = DistributedQueue::open(json!({
            "shards":vec![url.as_str(); shards], "maintenanceIntervalMs":0,
            "namespace":format!("fair{}", Uuid::new_v4().simple()),
        }))?;
        q.create_consumer_group(1, "g", &ConsumerOptions::default())?;
        let make = |n: usize, key, cost| -> Vec<Event> {
            (0..n).map(|_| Event::new(Uuid::new_v4(), "job.run", b"body").fair(key, cost)).collect()
        };
        let mut big = make(300, "큰|2|고객", 2);
        big.push(Event::new(Uuid::new_v4(), "job.run", b"plain"));
        assert_eq!(q.publish_events(1, &big, None)?, 301);
        let small = make(120, "b", 1);
        thread::scope(|scope| {
            let q = &q;
            for part in small.chunks(15) {
                scope.spawn(move || {
                    for e in part {
                        assert!(q.publish_event(1, *e, None).unwrap());
                    }
                });
            }
        });
        let fair = ReadOptions {
            fair: true,
            ..Default::default()
        };
        let read = ReadOptions {
            max_cost: Some(20),
            ..fair
        };
        let (mut rows, mut costs) = (Vec::new(), HashMap::new());
        for _ in 0..9 {
            let page = q.consume_with(1, "g", 100, read)?;
            assert!(page.iter().map(|d| d.cost).sum::<u32>() <= 20);
            for d in &page {
                assert_eq!(d.kind.as_ref(), "job.run");
                *costs.entry(d.fair_key.clone().unwrap()).or_insert(0) += d.cost as i64;
            }
            rows.extend(page);
        }
        // A read of 20 can take one customer's turn on each shard.
        let gap = (costs["b"] - costs["큰|2|고객"]).unsigned_abs() as usize;
        assert!(gap <= 4 + 20 * shards, "{costs:?}");
        assert_eq!(q.release_events(1, "g", &rows)?, rows.len());
        let mut total = 0;
        loop {
            let page = q.consume_with(1, "g", 100, fair)?;
            if page.is_empty() {
                break;
            }
            assert!(page.iter().all(|d| d.attempt == 1));
            total += page.len();
        }
        assert_eq!(total, 420);
        let mut plain = Vec::new();
        for _ in 0..shards {
            plain.extend(q.consume_events(1, "g", 9, false)?);
        }
        assert_eq!(plain.len(), 1);
        assert!(plain[0].fair_key.is_none());
        for bad in [make(1, "a", 0), make(1, " a", 1), make(1, "", 1), make(1, "a", 1_000_001)] {
            assert!(q.publish_event(1, bad[0], None).is_err());
            assert!(q.publish_events(1, &bad, None).is_err());
        }
        let limited = ReadOptions {
            fair: false,
            ..read
        };
        assert!(q.consume_with(1, "g", 1, limited).is_err());
        q.close()?;
    }
    Ok(())
}

#[test]
fn frames_of_one_customer() -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let open = |extra: Value| {
        let mut opts = json!({"maintenanceIntervalMs":0, "namespace":format!("fair{}", Uuid::new_v4().simple())});
        opts.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        DistributedQueue::open(opts)
    };
    assert!(open(json!({"url":url, "strictFair":1})).is_err());
    let fair = ReadOptions {
        fair: true,
        max_cost: Some(90),
        ..Default::default()
    };
    for (shards, grace, strict) in [(1, 0, false), (1, 60000, false), (3, 60000, false), (1, 60000, true)] {
        let q = open(json!({"shards":vec![url.as_str(); shards], "completionGraceMs":grace, "strictFair":strict}))?;
        let options = ConsumerOptions {
            max_retries: 1,
            retry_delay_ms: 0,
            required: true,
            ..Default::default()
        };
        q.create_consumer_group(1, "g", &options)?;
        let ids: Vec<_> = (0..251).map(|_| Uuid::new_v4()).collect();
        let events: Vec<_> = ids
            .iter()
            .enumerate()
            .map(|(i, id)| {
                let (key, cost) = if i < 150 { ("a", 1) } else if i < 250 { ("나", 3) } else { ("c", 1) };
                let mut e = Event::new(*id, "job.run", id.as_bytes()).fair(key, cost + i as u32 % 3);
                if (150..180).contains(&i) {
                    e.scheduled_at_ms = Some(1_700_000_000_000);
                }
                e
            })
            .collect();
        assert_eq!(q.publish_events(1, &events[..200], None)?, 200);
        assert_eq!(q.publish_events(1, &events[..200], None)?, 0);
        assert_eq!(q.publish_events(1, &events, None)?, 51);
        let mut changed = events[..9].to_vec();
        changed[3].cost = 99;
        assert!(q.publish_events(1, &changed, None).is_err());
        let fresh = Uuid::new_v4();
        let one = [Event::new(fresh, "job.run", b"").fair("a", 1), Event::new(Uuid::new_v4(), "job.run", b"").fair("a", 1)];
        assert!(q.publish_events_with_required_groups(1, &one, None, &["missing"]).is_err());
        assert_eq!(q.call("storageStats", json!([]))?["bodies"].as_i64().unwrap() > 90, strict);
        let (mut left, mut failed, mut idle) = (HashMap::new(), 0, 0);
        for e in &events {
            left.insert(e.id, *e);
        }
        while idle < 3 {
            let rows = q.consume_with(1, "g", 50, fair)?;
            assert!(rows.iter().map(|d| d.cost).sum::<u32>() <= 90);
            idle = if rows.is_empty() { idle + 1 } else { 0 };
            for d in &rows {
                if failed < 5 {
                    failed += 1;
                    q.fail_events(1, "g", std::slice::from_ref(d), "no")?;
                    continue;
                }
                let e = left.remove(&d.id).unwrap();
                assert_eq!(
                    (d.kind.as_ref(), d.payload.as_ref(), d.fair_key.as_deref(), d.cost, d.scheduled_at_ms),
                    (e.kind, e.payload, e.fair_key, e.cost, e.scheduled_at_ms)
                );
                assert_eq!(q.ack_events(1, "g", std::slice::from_ref(d))?, 1);
            }
        }
        assert!(left.is_empty());
        // Expired members keep their key and cost.
        let ids: Vec<_> = (0..20).map(|_| Uuid::new_v4()).collect();
        let late: Vec<_> = ids
            .iter()
            .zip(1..)
            .map(|(id, cost)| Event::new(*id, "job.run", b"late").fair("a", cost))
            .collect();
        assert_eq!(q.publish_events(1, &late, Some(20))?, 20);
        thread::sleep(Duration::from_millis(50));
        for _ in 0..3 {
            assert!(q.consume_with(1, "g", 100, fair)?.is_empty());
        }
        let dead = q.dead_letters(1, "g", 100)?;
        assert_eq!(dead.len(), 20);
        for d in dead {
            let e = late.iter().find(|e| e.id == d.id).unwrap();
            assert_eq!((d.kind.as_ref(), d.fair_key.as_deref(), d.cost), (e.kind, e.fair_key, e.cost));
        }
        q.close()?;
    }
    Ok(())
}
