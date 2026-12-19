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
