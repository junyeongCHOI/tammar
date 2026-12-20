use serde_json::json;
use std::{
    collections::HashMap,
    env,
    fs::File,
    io::{self, BufRead, Read, Write},
    ops::Range,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::sync_channel,
    },
    thread,
};
use tammar::{ConsumerOptions, DistributedQueue, Event, Result, Uuid};

const LANE: i64 = 1;
const GROUP: &str = "bench";

fn number(name: &str) -> Result<usize> {
    Ok(env::var(name)?.parse()?)
}

// A synchronous Redis connection serializes writes. Keep each independent
// stream and its connection alive across the warmup and measured rounds.
fn parallel(
    queues: &[DistributedQueue],
    width: usize,
    n: usize,
    rounds: usize,
    step: impl Fn(&DistributedQueue, Range<usize>, Range<usize>) -> Result<()> + Sync,
) -> Result<()> {
    if queues.len() == 1 {
        return run(width, n, rounds, |r| step(&queues[0], r.clone(), r));
    }
    thread::scope(|scope| {
        let mut workers = Vec::with_capacity(queues.len());
        let step = &step;
        for queue in queues {
            let (start, input) = sync_channel(1);
            let (reply, done) = sync_channel(1);
            scope.spawn(move || {
                for (round, part) in input {
                    if reply.send(step(queue, round, part)).is_err() {
                        break;
                    }
                }
            });
            workers.push((start, done));
        }
        run(width, n, rounds, |range| {
            let batches = range.len().div_ceil(width);
            let active = &workers[..workers.len().min(batches)];
            for (i, (start, _)) in active.iter().enumerate() {
                let lo = range.start + (batches * i / active.len()) * width;
                let hi = range.start + (batches * (i + 1) / active.len()) * width;
                start.send((range.clone(), lo..hi.min(range.end)))?;
            }
            for (_, done) in active {
                done.recv()??;
            }
            Ok(())
        })
    })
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
    queues: &[DistributedQueue],
    events: &[Event<'_>],
    width: usize,
    n: usize,
    rounds: usize,
) -> Result<()> {
    thread::scope(|scope| {
        let mut workers = Vec::with_capacity(width * queues.len());
        for offset in 0..width * queues.len() {
            let queue = &queues[offset / width];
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
            for first in range.step_by(workers.len()) {
                let active = &workers[..workers.len().min(end - first)];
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
    let concurrency = env::var("CONCURRENCY").map_or(Ok(1), |s| s.parse::<usize>())?;
    if concurrency == 0
        || concurrency > 256
        || (mode == "auto" && role == "pub" && concurrency > 1 && width > 256 / concurrency)
    {
        return Err("expected 1..=256 streams and at most 256 concurrent auto calls".into());
    }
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
        "fast" | "split" if width == 1 => {
            options["autoBatch"] = json!(false);
            options["fastSingle"] = json!(true);
            options["completionGraceMs"] = json!(0);
        }
        "single" if width == 1 => options["autoBatch"] = json!(false),
        "auto" => options["autoBatch"] = json!({"maxItems": width, "maxWaitMs": 2}),
        "bulk" => (),
        _ => return Err("invalid benchmark mode or width".into()),
    }
    if role == "sub" && shards.len() > 1 {
        options["readShard"] = json!(shard);
    }
    let queues = (0..concurrency)
        .map(|_| DistributedQueue::open(options.clone()))
        .collect::<Result<Vec<_>>>()?;
    if role == "sub" && shard == 0 {
        queues[0].create_consumer_group(LANE, GROUP, &ConsumerOptions::default())?;
    }
    for queue in &queues {
        queue.warmup()?;
    }
    if role == "sub" {
        let mut ids = HashMap::new();
        if shards.len() == 1 {
            ids.reserve(events.len());
            ids.extend(events.iter().enumerate().map(|(i, e)| (e.id, i)));
            assert_eq!(ids.len(), events.len());
        }
        let seen: Vec<_> = events.iter().map(|_| AtomicBool::new(false)).collect();
        let delivered = AtomicUsize::new(0);
        parallel(&queues, width, n, rounds, |queue, range, part| {
            let verify_id = |id| {
                let i = if shards.len() > 1 { ordinal(id) } else { ids[&id] };
                assert!(range.contains(&i), "unexpected job");
                let duplicate = if concurrency == 1 {
                    let previous = seen[i].load(Ordering::Relaxed);
                    seen[i].store(true, Ordering::Relaxed);
                    previous
                } else {
                    seen[i].swap(true, Ordering::Relaxed)
                };
                assert!(!duplicate, "duplicate job");
                let expected = events[i];
                assert_eq!(id, expected.id);
                expected
            };
            // An ACK can claim the next item, so count all streams together.
            if mode == "fast" {
                let mut previous = None;
                while previous.is_some() || delivered.load(Ordering::Relaxed) < range.end {
                    let turn = queue.turn_event(LANE, GROUP, previous, json!({"scheduled":scheduled}))?;
                    assert_eq!(turn.value["acknowledged"], previous.is_some());
                    previous = None;
                    let row = &turn.value["event"];
                    if !row.is_null() {
                        let id: Uuid = row["eventId"].as_str().ok_or("invalid ID")?.parse()?;
                        let expected = verify_id(id);
                        assert_eq!(row["type"], expected.kind);
                        assert_eq!(turn.bytes(&row["payload"])?.as_ref(), expected.payload);
                        assert_eq!(row["scheduledAt"]["$d"].as_i64(), expected.scheduled_at_ms);
                        previous = Some(row["receipt"].as_str().ok_or("invalid receipt")?.parse()?);
                        delivered.fetch_add(1, Ordering::Relaxed);
                    }
                }
                return Ok(());
            }
            let mut left = part.len();
            while left > 0 {
                let page = queue.consume_events(LANE, GROUP, width.min(left), scheduled)?;
                if page.is_empty() {
                    continue;
                }
                for job in &page {
                    let expected = verify_id(job.id);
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
        auto(&queues, &events, width, n, rounds)?;
    } else {
        parallel(&queues, width, n, rounds, |queue, _, range| {
            for batch in events[range].chunks(width) {
                if matches!(mode.as_str(), "single" | "fast" | "split") {
                    assert!(queue.publish_event(LANE, batch[0], None)?);
                } else {
                    assert_eq!(queue.publish_events(LANE, batch, None)?, batch.len());
                }
            }
            Ok(())
        })?;
    }
    for queue in queues {
        queue.close()?;
    }
    Ok(())
}
