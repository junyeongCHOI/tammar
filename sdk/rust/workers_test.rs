//! Idle backoff of the worker pool. A separate binary, so no other test adds script calls.
use std::sync::atomic::{AtomicBool, Ordering};
use std::{thread, time::Duration};
use tammar::{ConsumerOptions, DistributedQueue, WorkerPool};

fn evalsha_calls(c: &mut redis::Connection) -> u64 {
    let info: String = redis::cmd("INFO").arg("commandstats").query(c).unwrap();
    let calls = info.split("cmdstat_evalsha:calls=").nth(1).unwrap();
    calls.split(',').next().unwrap().parse().unwrap()
}

// Script calls of an idle one-worker pool over 500ms.
fn idle_calls(url: &str, idle: u64, max_idle: u64) -> u64 {
    let namespace = format!("idle{}", uuid::Uuid::new_v4().simple());
    let q = DistributedQueue::open(serde_json::json!({
        "shards": [url], "namespace": namespace, "maintenanceIntervalMs": 0
    }))
    .unwrap();
    let mut c = redis::Client::open(url).unwrap().get_connection().unwrap();
    q.create_consumer_group(1, "a", &ConsumerOptions::default())
        .unwrap();
    let pool = WorkerPool {
        max: 1,
        idle: Duration::from_millis(idle),
        max_idle: Duration::from_millis(max_idle),
        ..Default::default()
    };
    let stop = AtomicBool::new(false);
    let before = evalsha_calls(&mut c);
    thread::scope(|s| {
        s.spawn(|| {
            thread::sleep(Duration::from_millis(500));
            stop.store(true, Ordering::Release)
        });
        q.run_pool(1, "a", pool, &stop, |_| Ok(())).unwrap();
    });
    let calls = evalsha_calls(&mut c) - before;
    let keys: Vec<String> = redis::cmd("KEYS")
        .arg(format!("{{tammar:{namespace}*"))
        .query(&mut c)
        .unwrap();
    redis::cmd("DEL").arg(keys).query::<()>(&mut c).unwrap();
    q.close().unwrap();
    calls
}

#[test]
fn idle_workers_back_off() {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return;
    };
    let fixed = idle_calls(&url, 5, 5);
    let backoff = idle_calls(&url, 5, 80);
    assert!(
        fixed >= 3 * backoff,
        "fixed {fixed} calls, backoff {backoff}"
    );
}
