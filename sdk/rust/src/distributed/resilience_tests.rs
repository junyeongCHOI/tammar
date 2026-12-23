use super::*;
use std::sync::atomic::AtomicUsize;

/// Runs once with one shard and once with three. The last argument loses all their data.
fn each(test: impl Fn(&dyn Fn() -> Result<DistributedQueue>, &dyn Fn()) -> Result<()>) -> Result<()> {
    let Ok(url) = std::env::var("TAMMAR_TEST_URL") else {
        return Ok(());
    };
    let client = redis::Client::open(url.as_str())?;
    // 0 stands for a queue without shards.
    for shards in [0, 1, 3] {
        let namespace = format!("resilience{}", Uuid::new_v4().simple());
        let mut options = json!({"namespace":namespace,"maintenanceIntervalMs":0});
        if shards == 0 {
            options["url"] = json!(url);
        } else {
            options["shards"] = json!(vec![url.as_str(); shards]);
        }
        let lose = || {
            let mut c = client.get_connection().unwrap();
            let keys: Vec<String> =
                redis::cmd("KEYS").arg(format!("*{namespace}*")).query(&mut c).unwrap();
            if !keys.is_empty() {
                redis::cmd("DEL").arg(keys).exec(&mut c).unwrap();
            }
        };
        test(&|| DistributedQueue::open(options.clone()), &lose)?;
        lose();
    }
    Ok(())
}
fn jobs(count: usize, cost: u32) -> Vec<Event<'static>> {
    let job = |_| Event::new(Uuid::new_v4(), "job", b"body").with_cost(cost);
    (0..count).map(job).collect()
}
fn group(q: &DistributedQueue, lane: i64, name: &str) -> Result<()> {
    q.create_consumer_group(lane, name, &ConsumerOptions::default()).map(drop)
}

#[test]
fn groups_come_back_after_a_total_loss() -> Result<()> {
    each(|open, lose| {
        let q = open()?;
        group(&q, 1, "a")?;
        group(&q, 2, "b")?;
        q.set_consumer_paused(2, "b", true)?;
        let calls: [&dyn Fn() -> Result<()>; 5] = [
            &|| q.publish_events(1, &jobs(9, 1), None).map(drop),
            &|| q.publish_event(1, jobs(1, 1)[0], None).map(drop),
            &|| q.consume_events(1, "a", 9, false).map(drop),
            &|| q.set_consumer_filters(1, "a", &["job".into()]),
            &|| {
                thread::scope(|scope| {
                    let work = || q.publish_events(1, &jobs(2, 1), None).map(drop);
                    let threads: Vec<_> = (0..16).map(|_| scope.spawn(work)).collect();
                    threads.into_iter().try_for_each(|thread| thread.join().unwrap())
                })
            },
        ];
        for call in calls {
            lose();
            call()?;
            assert_eq!(q.publish_events(2, &jobs(3, 1), None)?, 3);
            assert!(q.consume_events(2, "b", 9, false)?.is_empty(), "still paused");
        }
        // Only a loss brings a group back, not a deletion.
        group(&q, 3, "c")?;
        open()?.delete_consumer_group(3, "c")?;
        let error = q.publish_events(3, &jobs(1, 1), None).unwrap_err();
        assert!(error.to_string().contains("no subscriber"), "{error}");
        Ok(())
    })
}

#[test]
fn dead_letters_continue_past_one_page() -> Result<()> {
    each(|open, _| {
        let q = open()?;
        group(&q, 1, "a")?;
        let events = jobs(1300, 1);
        for page in events.chunks(650) {
            q.publish_events(1, page, None)?;
        }
        let mut failed = 0;
        while failed < events.len() {
            let rows = q.consume_events(1, "a", 1000, false)?;
            failed += rows.len();
            q.fail_events(1, "a", &rows, "no")?;
        }
        for limit in [1000, 77] {
            let mut seen = Vec::new();
            let mut page = q.dead_letters(1, "a", limit)?;
            while let Some(last) = page.last() {
                seen.extend(page.iter().map(|row| row.id));
                page = q.dead_letters_after(1, "a", limit, last)?;
            }
            assert_eq!(seen.len(), events.len());
            let seen: HashSet<_> = seen.into_iter().collect();
            assert!(events.iter().all(|e| seen.contains(&e.id)));
        }
        Ok(())
    })
}

#[test]
fn a_pool_survives_failures_and_lost_data() -> Result<()> {
    each(|open, lose| {
        let (q, publisher) = (open()?, open()?);
        group(&q, 1, "a")?;
        let (stop, calls) = (AtomicBool::new(false), AtomicUsize::new(0));
        let (handled, reported) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let on_error = |error: &(dyn std::error::Error + Send + Sync + 'static)| {
            // Losing the data also rejects the settlement of the deliveries in hand.
            let text = error.to_string();
            if !["broken", "Handler panicked"].contains(&&*text) && !text.contains("rejected") {
                return Err(error.to_string().into());
            }
            reported.fetch_add(1, Ordering::Relaxed);
            Ok(())
        };
        let pool = WorkerPool {
            max: 2,
            limit: 8,
            idle: Duration::from_millis(1),
            max_idle: Duration::from_millis(5),
            on_error: Some(&on_error),
            ..Default::default()
        };
        let handler = |_: &Delivery| match calls.fetch_add(1, Ordering::Relaxed) % 6 {
            2 => Err("broken".into()),
            5 => std::panic::resume_unwind(Box::new(())),
            _ => {
                handled.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        };
        thread::scope(|scope| {
            let pool = scope.spawn(|| q.run_pool(1, "a", pool, &stop, handler));
            let end = Instant::now() + Duration::from_secs(20);
            let pause = || {
                assert!(Instant::now() < end && !pool.is_finished());
                thread::sleep(Duration::from_millis(1));
            };
            for _ in 0..2 {
                let before = handled.load(Ordering::Relaxed);
                // The pool alone brings the group back for a publisher that never declared it.
                while publisher.publish_events(1, &jobs(60, 1), None).is_err() {
                    pause();
                }
                while handled.load(Ordering::Relaxed) < before + 40 {
                    pause();
                }
                lose();
            }
            stop.store(true, Ordering::Release);
            pool.join().unwrap()
        })?;
        assert!(reported.load(Ordering::Relaxed) > 0);
        Ok(())
    })
}

#[test]
fn a_pool_stops_on_request_and_bounds_its_deliveries() -> Result<()> {
    each(|open, _| {
        let q = open()?;
        group(&q, 1, "a")?;
        q.publish_events(1, &jobs(1, 1), None)?;
        let stop = AtomicBool::new(false);
        let on_error = |_: &(dyn std::error::Error + Send + Sync + 'static)| Err("stop".into());
        let failing = WorkerPool {
            on_error: Some(&on_error),
            ..Default::default()
        };
        let error = q.run_pool(1, "a", failing, &stop, |_| Err("no".into())).unwrap_err();
        assert_eq!(error.to_string(), "stop");
        for pool in [
            WorkerPool { limit: 0, ..Default::default() },
            WorkerPool { max_in_flight: Some(0), ..Default::default() },
        ] {
            assert!(q.run_pool(1, "a", pool, &stop, |_| Ok(())).is_err());
        }
        q.publish_events(1, &jobs(200, 1), None)?;
        let watcher = open()?;
        let (done, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let pool = WorkerPool {
            min: 4,
            max: 4,
            limit: 16,
            max_in_flight: Some(40),
            ..Default::default()
        };
        q.run_pool(1, "a", pool, &stop, |_| {
            let stats = watcher.call("storageStats", json!([]))?;
            most.fetch_max(index(&stats["timers"])?, Ordering::Relaxed);
            if done.fetch_add(1, Ordering::Relaxed) == 199 {
                stop.store(true, Ordering::Release);
            }
            Ok(())
        })?;
        let most = most.into_inner();
        // The statistics of several shards are not one snapshot.
        assert!(most > 16 && (most <= 40 || q.n() > 1), "{most}");
        Ok(())
    })
}

#[test]
fn limits_count_the_cost() -> Result<()> {
    each(|open, _| {
        let q = open()?;
        let rate = Some(Rate {
            capacity: 100,
            window_seconds: 86400,
        });
        let options = ConsumerOptions { rate, ..Default::default() };
        q.create_consumer_group(1, "a", &options)?;
        let mut events = jobs(20, 7);
        events.extend(jobs(1, 1));
        q.publish_events(1, &events, None)?;
        thread::scope(|scope| {
            for e in jobs(5, 7) {
                let q = &q;
                scope.spawn(move || assert!(q.publish_event(1, e, None).unwrap()));
            }
        });
        let mut total = 0;
        for _ in 0..20 {
            for row in q.consume_events(1, "a", 100, false)? {
                assert!(row.kind.as_ref() == "job" && row.fair_key.is_none());
                total += row.cost.max(1);
            }
        }
        assert!(total > 93 && total <= 100, "{total}");
        Ok(())
    })
}
