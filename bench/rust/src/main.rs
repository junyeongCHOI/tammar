use serde_json::json;
use std::{
    collections::HashMap,
    env,
    fs::File,
    io::{self, BufRead, Read, Write},
    ops::Range,
    sync::mpsc::sync_channel,
    thread,
};
use tammar::{ConsumerOptions, DistributedQueue, Event, Result, Uuid};

const LANE: i64 = 1;
const GROUP: &str = "bench";

fn number(name: &str) -> Result<usize> {
    Ok(env::var(name)?.parse()?)
}

fn run(
    width: usize,
    n: usize,
    rounds: usize,
    mut step: impl FnMut(Range<usize>) -> Result<()>,
) -> Result<()> {
    let mut lines = io::stdin().lock().lines();
    let mut out = io::stdout().lock();
    writeln!(out, "READY")?;
    out.flush()?;
    let mut first = 0;
    for round in 0..=rounds {
        if lines.next().transpose()?.as_deref() != Some("GO") {
            return Err("expected GO".into());
        }
        let end = first + if round == 0 { width } else { n };
        step(first..end)?;
        writeln!(out, "DONE")?;
        out.flush()?;
        first = end;
    }
    Ok(())
}

// Keep one blocking publisher per concurrent call across all rounds.
fn auto(
    queue: &DistributedQueue,
    events: &[Event<'_>],
    width: usize,
    n: usize,
    rounds: usize,
) -> Result<()> {
    thread::scope(|scope| {
        let mut workers = Vec::with_capacity(width);
        for offset in 0..width {
            let (start, input) = sync_channel::<usize>(1);
            let (reply, done) = sync_channel(1);
            scope.spawn(move || {
                for first in input {
                    let result = queue.publish_event(LANE, events[first + offset], None);
                    if reply.send(result).is_err() {
                        break;
                    }
                }
            });
            workers.push((start, done));
        }
        run(width, n, rounds, |range| {
            let end = range.end;
            for first in range.step_by(width) {
                let active = &workers[..width.min(end - first)];
                for (start, _) in active {
                    start.send(first)?;
                }
                for (_, done) in active {
                    assert!(done.recv()??, "duplicate publication");
                }
            }
            Ok(())
        })
    })
}

// Scale fixtures encode the ordinal outside the UUID version and variant fields.
fn ordinal(id: Uuid) -> usize {
    let b = id.as_bytes();
    u64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[9], b[10]]) as usize
}

fn main() -> Result<()> {
    let width = number("WIDTH")?;
    let n = number("N")?;
    let rounds = number("ROUNDS")?;
    let size = number("SIZE")?;
    let shard = number("INDEX")?;
    let scheduled = number("SCHED")? == 1;
    let mode = env::var("MODE")?;
    let role = env::var("ROLE")?;
    let urls = env::var("SHARDS")?;
    let shards: Vec<_> = urls.split(',').collect();
    assert!(shard < shards.len() && (1..=1000).contains(&width) && n > 0);
    assert!(matches!(role.as_str(), "pub" | "sub"));

    let mut raw = vec![0; (width + n * rounds) * (16 + size)];
    File::open(format!("/input/jobs{shard}.bin"))?.read_exact(&mut raw)?;
    let mut events = Vec::with_capacity(width + n * rounds);
    for (i, record) in raw.chunks_exact(16 + size).enumerate() {
        let mut job = Event::new(Uuid::from_slice(&record[..16])?, "job", &record[16..]);
        job.scheduled_at_ms = scheduled.then_some(1_700_000_000_000 + (i % 67) as i64);
        events.push(job);
    }
    let mut options = json!({
        "shards": shards, "namespace": env::var("NS")?,
        "maintenanceIntervalMs": 0, "completionGraceMs": 60_000
    });
    match mode.as_str() {
        "single" if width == 1 => options["autoBatch"] = json!(false),
        "auto" => options["autoBatch"] = json!({"maxItems": width, "maxWaitMs": 2}),
        "bulk" => (),
        _ => return Err("invalid benchmark mode or width".into()),
    }
    if role == "sub" && shards.len() > 1 {
        options["readShard"] = json!(shard);
    }
    let queue = DistributedQueue::open(options)?;
    if role == "sub" && shard == 0 {
        queue.create_consumer_group(LANE, GROUP, &ConsumerOptions::default())?;
    }
    queue.warmup()?;
    if role == "sub" {
        let mut ids = HashMap::new();
        if shards.len() == 1 {
            ids.reserve(events.len());
            ids.extend(events.iter().enumerate().map(|(i, e)| (e.id, i)));
            assert_eq!(ids.len(), events.len());
        }
        let mut seen = vec![false; events.len()];
        run(width, n, rounds, |range| {
            let mut left = range.len();
            while left > 0 {
                let page = queue.consume_events(LANE, GROUP, width.min(left), scheduled)?;
                if page.is_empty() {
                    continue;
                }
                for job in &page {
                    let i = if shards.len() > 1 {
                        ordinal(job.id)
                    } else {
                        ids[&job.id]
                    };
                    assert!(range.contains(&i) && !seen[i], "unexpected or duplicate job");
                    seen[i] = true;
                    let expected = events[i];
                    assert_eq!(job.id, expected.id);
                    assert_eq!(job.kind.as_ref(), expected.kind);
                    assert_eq!(job.payload.as_ref(), expected.payload);
                    assert_eq!(job.scheduled_at_ms, expected.scheduled_at_ms);
                }
                assert_eq!(queue.ack_events(LANE, GROUP, &page)?, page.len());
                left -= page.len();
            }
            Ok(())
        })?;
    } else if mode == "auto" {
        auto(&queue, &events, width, n, rounds)?;
    } else {
        run(width, n, rounds, |range| {
            for batch in events[range].chunks(width) {
                if mode == "single" {
                    assert!(queue.publish_event(LANE, batch[0], None)?);
                } else {
                    assert_eq!(queue.publish_events(LANE, batch, None)?, batch.len());
                }
            }
            Ok(())
        })?;
    }
    queue.close()
}
