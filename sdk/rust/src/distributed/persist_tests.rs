use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use sha2::Sha256;
use std::sync::mpsc;

// Runs with TAMMAR_TEST_CONTAINER=1 against TAMMAR_TEST_URL or a local Valkey.
// TAMMAR_TEST_S3 names an S3-compatible endpoint for the S3 store and archive tests.
fn enabled() -> bool {
    std::env::var("TAMMAR_TEST_CONTAINER").as_deref() == Ok("1")
}
fn url() -> String {
    std::env::var("TAMMAR_TEST_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".into())
}
fn namespace() -> String {
    format!("rspersist{}", &Uuid::new_v4().simple().to_string()[..16])
}
fn sleep(ms: u64) {
    thread::sleep(Duration::from_millis(ms))
}
fn options(name: &str, extra: Value) -> Value {
    let mut o = json!({"url":url(),"namespace":name,"maintenanceIntervalMs":0,
        "persistence":{"ageMs":20,"intervalMs":3600000,"sweepMs":3600000}});
    for (k, v) in extra.as_object().unwrap() {
        o[k] = v.clone();
    }
    o
}
fn open(name: &str, store: &Arc<MemoryPersistenceStore>) -> DistributedQueue {
    open_with(name, store.clone(), json!({}))
}
fn open_with(name: &str, store: Arc<dyn PersistenceStore>, extra: Value) -> DistributedQueue {
    open_with_options(options(name, extra), store)
}
fn open_with_options(o: Value, store: Arc<dyn PersistenceStore>) -> DistributedQueue {
    let q =
        DistributedQueue::with_persistence(o, Duration::from_secs(10), Default::default(), store);
    opened(q.unwrap())
}
// Wait for the pass that runs when a queue opens, so each test controls the passes after it.
fn opened(q: DistributedQueue) -> DistributedQueue {
    q.0.persist.as_ref().unwrap().opened();
    q
}
fn count(store: &MemoryPersistenceStore) -> usize {
    store.objects.lock().unwrap().len()
}
fn connection() -> redis::Connection {
    redis::Client::open(url())
        .unwrap()
        .get_connection()
        .unwrap()
}
// Lose every key of the namespace, as a failed cache node would.
fn wipe(name: &str) {
    let mut c = connection();
    let keys: Vec<String> = redis::cmd("KEYS")
        .arg(format!("{{tammar:{name}*"))
        .query(&mut c)
        .unwrap();
    if !keys.is_empty() {
        redis::cmd("DEL").arg(keys).query::<()>(&mut c).unwrap();
    }
}
fn marker(name: &str) -> Option<String> {
    redis::cmd("HGET")
        .arg(format!("{{tammar:{name}}}:groups"))
        .arg("#persist")
        .query(&mut connection())
        .unwrap()
}

struct Job {
    id: Uuid,
    payload: Vec<u8>,
    at: Option<i64>,
}
fn job(at: Option<i64>) -> Job {
    Job {
        id: Uuid::new_v4(),
        payload: Uuid::new_v4().as_bytes().repeat(3),
        at,
    }
}
fn publish(q: &DistributedQueue, lane: i64, jobs: &[Job]) {
    let events: Vec<Event> = jobs
        .iter()
        .map(|j| Event {
            scheduled_at_ms: j.at,
            ..Event::new(j.id, "job", &j.payload)
        })
        .collect();
    assert_eq!(q.publish_events(lane, &events, None).unwrap(), jobs.len());
}
fn ack(q: &DistributedQueue, lane: i64, group: &str, d: &Delivery) {
    assert_eq!(
        q.ack_events(lane, group, std::slice::from_ref(d)).unwrap(),
        1
    );
}
fn drain(q: &DistributedQueue, lane: i64, group: &str) -> Vec<Delivery> {
    drain_with_limit(q, lane, group, 1)
}
// Drain large recovery fixtures in batches while checking every ACK.
fn drain_packed(q: &DistributedQueue, group: &str) -> Vec<Delivery> {
    drain_with_limit(q, 1, group, 64)
}
fn drain_with_limit(q: &DistributedQueue, lane: i64, group: &str, limit: usize) -> Vec<Delivery> {
    let mut seen = Vec::new();
    for scheduled in [false, true] {
        loop {
            let rows = q.consume_events(lane, group, limit, scheduled).unwrap();
            if rows.is_empty() {
                break;
            }
            assert_eq!(q.ack_events(lane, group, &rows).unwrap(), rows.len());
            seen.extend(rows);
        }
    }
    seen
}
fn ids(rows: &[Delivery]) -> Vec<Uuid> {
    let mut v: Vec<_> = rows.iter().map(|d| d.id).collect();
    v.sort();
    v
}
fn want<'a>(jobs: impl IntoIterator<Item = &'a Job>) -> Vec<Uuid> {
    let mut v: Vec<_> = jobs.into_iter().map(|j| j.id).collect();
    v.sort();
    v
}
fn group(q: &DistributedQueue, lane: i64, name: &str, o: ConsumerOptions) {
    q.create_consumer_group(lane, name, &o).unwrap();
}
fn now() -> i64 {
    super::now()
}

#[test]
fn off_by_default_and_leaves_no_marker() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let q = DistributedQueue::open(json!({"url":url(),"namespace":name,"maintenanceIntervalMs":0}))
        .unwrap();
    group(&q, 1, "a", Default::default());
    publish(&q, 1, &[job(None)]);
    assert_eq!(marker(&name), None);
    let e = q.maintain_persistence(false).unwrap_err();
    assert!(e.to_string().contains("not configured"));
    q.close().unwrap();
}

// Shared with the S3 variant: old jobs survive a lost namespace with IDs, payloads and subscriptions.
fn survive(name: &str, open: &dyn Fn() -> DistributedQueue, objects: &dyn Fn() -> usize) {
    let q = open();
    let policy = ConsumerOptions {
        max_retries: 3,
        ack_timeout_ms: 60_000,
        ..Default::default()
    };
    group(&q, 1, "a", policy);
    group(&q, 1, "b", Default::default());
    group(&q, 2, "solo", Default::default());
    let shared = [job(None), job(None), job(None)];
    let solo = [job(None), job(Some(now() - 60_000))];
    for j in &shared {
        publish(&q, 1, std::slice::from_ref(j));
    }
    publish(&q, 2, &solo[..1]);
    q.maintain_persistence(false).unwrap();
    assert_eq!(objects(), 0, "young jobs are not saved");
    publish(&q, 2, &solo[1..]);
    sleep(40);
    q.maintain_persistence(false).unwrap();
    assert_eq!(objects(), 1);
    // A job finished before the loss can return, but none of the waiting ones may be lost.
    let first = q.consume_event(1, "b", false).unwrap().unwrap();
    ack(&q, 1, "b", &first);
    q.maintain_persistence(false).unwrap();
    assert_eq!(objects(), 1, "a scan saves only new members");

    wipe(name);
    let peer = open();
    peer.maintain_persistence(false).unwrap();
    let a = drain(&peer, 1, "a");
    assert_eq!(ids(&a), want(&shared));
    for row in &a {
        let j = shared.iter().find(|j| j.id == row.id).unwrap();
        assert_eq!(&row.payload[..], &j.payload[..]);
    }
    assert_eq!(ids(&drain(&peer, 1, "b")), want(&shared));
    assert_eq!(ids(&drain(&peer, 2, "solo")), want(&solo));
    assert!(marker(name).is_some());
    sleep(40);
    peer.maintain_persistence(true).unwrap();
    assert_eq!(
        objects(),
        0,
        "the old epoch is deleted once everything is saved again"
    );
    q.close().unwrap();
    peer.close().unwrap();
}

#[test]
fn old_jobs_survive_a_lost_namespace() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    survive(&name, &|| open(&name, &store), &|| count(&store));
}

#[test]
fn s3_store_survives_a_lost_namespace() {
    let Ok(endpoint) = std::env::var("TAMMAR_TEST_S3") else {
        return;
    };
    if !enabled() {
        return;
    }
    let name = namespace();
    let s3 = json!({"bucket":"persist","endpoint":endpoint,"forcePathStyle":true,"prefix":format!("{name}-store/")});
    let o = options(&name, json!({}));
    let open = || {
        let mut o = o.clone();
        o["persistence"]["s3"] = s3.clone();
        opened(DistributedQueue::open(o).unwrap())
    };
    let store = s3::Store::open(&s3).unwrap();
    // Extra keys make listing span several pages. XML escapes the ampersand.
    let other: Vec<String> = ["a", "b&c", "d"]
        .map(|k| format!("{name}-other/{k}"))
        .into();
    for k in &other {
        store.put(k, b"x").unwrap();
    }
    let objects = || store.list(&format!("{name}/")).unwrap().len();
    survive(&name, &open, &objects);
    // A continuation token after "b&c" arrives escaped.
    let listed = store.list(&format!("{name}-other/")).unwrap();
    assert_eq!(listed, other, "listing follows continuation tokens");
    assert_eq!(store.get("other/missing").unwrap(), None);
    let mut keys = other.clone();
    keys.extend((0..998).map(|i| format!("{name}-other/missing-{i}")));
    store.delete_many(&keys).unwrap();
    assert!(store.list(&format!("{name}-other/")).unwrap().is_empty());
    store.delete("other/missing").unwrap();
}

#[test]
fn sharded_namespace_recovers_every_shard() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let open = || {
        let mut o = options(&name, json!({"shards":[url(), url()]}));
        o.as_object_mut().unwrap().remove("url");
        open_with_options(o, store.clone())
    };
    let q = open();
    group(&q, 1, "a", Default::default());
    group(&q, 1, "b", Default::default());
    let jobs: Vec<Job> = (0..40).map(|_| job(None)).collect();
    for j in &jobs {
        publish(&q, 1, std::slice::from_ref(j));
    }
    let batch: Vec<Job> = (0..20).map(|_| job(None)).collect();
    publish(&q, 1, &batch);
    sleep(40);
    q.maintain_persistence(false).unwrap();
    assert!(count(&store) >= 2, "each shard saves its own object");
    wipe(&name);
    let peer = open();
    peer.maintain_persistence(false).unwrap();
    let all = want(jobs.iter().chain(&batch));
    assert_eq!(ids(&drain(&peer, 1, "a")), all);
    assert_eq!(ids(&drain(&peer, 1, "b")), all);
    q.close().unwrap();
    peer.close().unwrap();
}

#[test]
fn a_sweep_saves_stragglers_then_deletes_finished_objects() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let q = open(&name, &store);
    let policy = ConsumerOptions {
        ack_timeout_ms: 10,
        max_retries: 5,
        retry_delay_ms: 0,
        ..Default::default()
    };
    group(&q, 1, "a", policy);
    let early = job(None);
    publish(&q, 1, std::slice::from_ref(&early));
    assert_eq!(
        q.consume_event(1, "a", false).unwrap().unwrap().id,
        early.id
    );
    sleep(30);
    let late = job(None);
    publish(&q, 1, std::slice::from_ref(&late));
    sleep(40);
    q.maintain_persistence(false).unwrap();
    assert_eq!(count(&store), 1);
    // The expired lease requeues the early job at its old deadline, behind the scan cursor.
    q.sweep(1000).unwrap();
    q.maintain_persistence(false).unwrap();
    assert_eq!(count(&store), 1, "a scan never looks behind its cursor");
    q.maintain_persistence(true).unwrap();
    assert_eq!(count(&store), 2);

    wipe(&name);
    let peer = open(&name, &store);
    peer.maintain_persistence(false).unwrap();
    assert_eq!(ids(&drain(&peer, 1, "a")), want([&early, &late]));
    sleep(40);
    peer.maintain_persistence(true).unwrap();
    assert_eq!(
        count(&store),
        0,
        "finished objects and the old epoch are deleted"
    );
    q.close().unwrap();
    peer.close().unwrap();
}

#[test]
fn packed_batches_and_future_schedules() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let q = open(&name, &store);
    group(&q, 3, "a", Default::default());
    group(&q, 3, "b", Default::default());
    let batch: Vec<Job> = (0..50).map(|_| job(None)).collect();
    publish(&q, 3, &batch);
    // Items scheduled apart are saved one by one.
    let spread: Vec<Job> = (0..5).map(|i| job(Some(now() - 1000 * (i + 1)))).collect();
    publish(&q, 3, &spread);
    publish(&q, 3, &[job(Some(now() + 3_600_000))]);
    // Part of a frame is already claimed. Only the rest is saved.
    let claimed = q.consume_events(3, "b", 1, false).unwrap().pop().unwrap();
    ack(&q, 3, "b", &claimed);
    sleep(40);
    q.maintain_persistence(false).unwrap();
    wipe(&name);
    let peer = open(&name, &store);
    peer.maintain_persistence(false).unwrap();
    let all = || batch.iter().chain(&spread);
    assert_eq!(ids(&drain(&peer, 3, "a")), want(all()));
    assert_eq!(
        ids(&drain(&peer, 3, "b")),
        want(all().filter(|j| j.id != claimed.id))
    );
    q.close().unwrap();
    peer.close().unwrap();
}

#[test]
fn one_holder_per_shard_and_a_new_holder_removes_the_previous_epoch() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let a = open(&name, &store);
    a.maintain_persistence(false).unwrap();
    let b = open(&name, &store);
    group(&a, 1, "a", Default::default());
    for _ in 0..3 {
        publish(&a, 1, &[job(None)]);
    }
    sleep(40);
    a.maintain_persistence(false).unwrap();
    b.maintain_persistence(false).unwrap();
    assert_eq!(count(&store), 1);
    let old = store.objects.lock().unwrap().keys().next().unwrap().clone();
    a.close().unwrap();
    b.maintain_persistence(false).unwrap();
    assert_eq!(count(&store), 2);
    sleep(40);
    b.maintain_persistence(true).unwrap();
    assert_eq!(count(&store), 1);
    assert!(!store.objects.lock().unwrap().contains_key(&old));
    b.close().unwrap();
}

#[test]
fn a_damaged_object_is_skipped() {
    skips_damage(|_| b"not an object".to_vec());
}

#[test]
fn a_damaged_payload_is_skipped() {
    skips_damage(damage_payload);
}

// Mark the first payload as a packed frame, so that only its decoding fails.
fn damage_payload(raw: &[u8]) -> Vec<u8> {
    let end = 21 + u32::from_be_bytes(raw[17..21].try_into().unwrap()) as usize;
    let mut header: Value = serde_json::from_slice(&raw[21..end]).unwrap();
    header["entries"][0][0][9] = json!(0);
    let body = serde_json::to_vec(&header).unwrap();
    [
        &raw[..17],
        &(body.len() as u32).to_be_bytes()[..],
        &body,
        &raw[end..],
    ]
    .concat()
}

fn skips_damage(damage: fn(&[u8]) -> Vec<u8>) {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let q = open(&name, &store);
    group(&q, 1, "a", Default::default());
    publish(&q, 1, &[job(None)]);
    sleep(40);
    q.maintain_persistence(false).unwrap();
    let second = job(None);
    publish(&q, 1, std::slice::from_ref(&second));
    sleep(40);
    q.maintain_persistence(false).unwrap();
    assert_eq!(count(&store), 2);
    if let Some(v) = store.objects.lock().unwrap().values_mut().next() {
        *v = damage(v);
    }
    wipe(&name);
    let errors = Arc::new(Mutex::new(Vec::new()));
    let sink = errors.clone();
    let hooks = QueueHooks {
        on_idle_error: Some(Arc::new(
            move |e: &(dyn std::error::Error + Send + Sync)| {
                sink.lock().unwrap().push(e.to_string())
            },
        )),
        ..Default::default()
    };
    let peer = DistributedQueue::with_persistence(
        options(&name, json!({})),
        Duration::from_secs(10),
        hooks,
        store.clone(),
    );
    let peer = opened(peer.unwrap());
    peer.maintain_persistence(false).unwrap();
    assert_eq!(ids(&drain(&peer, 1, "a")), want([&second]));
    assert!(errors.lock().unwrap()[0].contains("damaged"));
    q.close().unwrap();
    peer.close().unwrap();
}

#[test]
fn only_objects_signed_for_their_key_are_restored() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let mut signed = options(&name, json!({}));
    signed["persistence"]["secret"] = json!("s".repeat(32));
    let q = open_with_options(signed.clone(), store.clone());
    group(&q, 1, "a", Default::default());
    let jobs: Vec<_> = (0..4).map(|_| job(None)).collect();
    for event in &jobs {
        publish(&q, 1, std::slice::from_ref(event));
        sleep(40);
        q.maintain_persistence(false).unwrap();
    }
    {
        let mut objects = store.objects.lock().unwrap();
        let keys: Vec<_> = objects.keys().cloned().collect();
        assert_eq!(keys.len(), 4);
        *objects.get_mut(&keys[0]).unwrap().last_mut().unwrap() ^= 1;
        objects.get_mut(&keys[1]).unwrap().drain(..17 + 32);
        let other = objects[&keys[3]].clone();
        objects.insert(keys[2].clone(), other);
    }
    wipe(&name);
    let peer = open_with_options(signed.clone(), store.clone());
    peer.maintain_persistence(false).unwrap();
    assert_eq!(ids(&drain(&peer, 1, "a")), want([&jobs[3]]));
    signed["persistence"]["secret"] = json!("short");
    let short = DistributedQueue::with_persistence(
        signed,
        Duration::from_secs(10),
        Default::default(),
        store.clone(),
    );
    assert!(short.is_err());
    q.close().unwrap();
    peer.close().unwrap();
}

#[derive(Default)]
struct MemorySink {
    pages: Mutex<HashMap<String, Vec<u8>>>,
}
impl ArchiveSink for MemorySink {
    fn bucket(&self) -> &str {
        "memory"
    }
    fn prefix(&self) -> &str {
        ""
    }
    fn put(&self, c: &Value, gzip: &[u8]) -> Result<()> {
        let key = text(&c["key"])?.to_string();
        self.pages
            .lock()
            .unwrap()
            .entry(key)
            .or_insert_with(|| gzip.to_vec());
        Ok(())
    }
    fn head(&self, c: &Value) -> Result<Option<Value>> {
        let pages = self.pages.lock().unwrap();
        Ok(pages.get(text(&c["key"])?).map(|data| {
            json!({"bucket":"memory","key":c["key"],"checksumSHA256":STANDARD.encode(Sha256::digest(data)),
                "length":data.len(),"etag":"\"x\"","lastModified":0})
        }))
    }
    fn delete(&self, r: &Value) -> Result<()> {
        self.pages.lock().unwrap().remove(text(&r["key"])?);
        Ok(())
    }
    fn readable(&self) -> bool {
        true
    }
    fn read_page(&self, r: &Value) -> Result<Option<Vec<u8>>> {
        Ok(self.pages.lock().unwrap().get(text(&r["key"])?).cloned())
    }
}
/// Holds its first upload until the test lets it finish.
struct SlowSink {
    pages: MemorySink,
    writes: AtomicUsize,
    started: Mutex<mpsc::Sender<()>>,
    release: Mutex<mpsc::Receiver<()>>,
}
impl ArchiveSink for SlowSink {
    fn bucket(&self) -> &str {
        self.pages.bucket()
    }
    fn prefix(&self) -> &str {
        self.pages.prefix()
    }
    fn put(&self, c: &Value, gzip: &[u8]) -> Result<()> {
        if self.writes.fetch_add(1, Ordering::Relaxed) == 0 {
            self.started.lock().unwrap().send(())?;
            self.release.lock().unwrap().recv()?;
        }
        self.pages.put(c, gzip)
    }
    fn head(&self, c: &Value) -> Result<Option<Value>> {
        self.pages.head(c)
    }
    fn delete(&self, r: &Value) -> Result<()> {
        self.pages.delete(r)
    }
}
#[test]
fn closing_stops_an_archive_sweep_after_its_page_and_leaves_the_rest_queued() -> Result<()> {
    if !enabled() {
        return Ok(());
    }
    let (started, writing) = mpsc::channel();
    let (finish, release) = mpsc::channel();
    let sink = Arc::new(SlowSink {
        pages: MemorySink::default(),
        writes: AtomicUsize::new(0),
        started: Mutex::new(started),
        release: Mutex::new(release),
    });
    let errors = Arc::new(Mutex::new(Vec::new()));
    let seen = errors.clone();
    let open = |interval: u64, name: &str| {
        let seen = seen.clone();
        let hooks = QueueHooks {
            archive: Some(sink.clone()),
            on_idle_error: Some(Arc::new(move |e| seen.lock().unwrap().push(e.to_string()))),
        };
        let o = json!({"url":url(),"namespace":name,"maintenanceIntervalMs":interval,
            "retention":{"pageSize":16}});
        DistributedQueue::with_hooks(o, Duration::from_secs(10), hooks)
    };
    let name = namespace();
    let q = open(10, &name)?;
    let options = ConsumerOptions {
        required: true,
        ack_timeout_ms: 1,
        ..Default::default()
    };
    q.create_consumer_group(1, "g", &options)?;
    let events: Vec<_> = (0..64)
        .map(|_| Event::new(Uuid::new_v4(), "job", b"body"))
        .collect();
    q.publish_events(1, &events, None)?;
    assert_eq!(q.consume_events(1, "g", 64, false)?.len(), 64);
    q.set_retention(
        json!({"kind":"dlq","lane":"1","group":"g"}),
        json!({"action":"archive","afterMs":0}),
    )?;
    writing.recv_timeout(Duration::from_secs(10))?;
    thread::scope(|s| -> Result<()> {
        let core = q.0.clone();
        let closing = s.spawn(|| q.close());
        while !core.closed.load(Ordering::Acquire) {
            thread::yield_now();
        }
        finish.send(())?;
        closing.join().unwrap()
    })?;
    assert_eq!(sink.writes.load(Ordering::Relaxed), 1);
    assert_eq!(*errors.lock().unwrap(), Vec::<String>::new());
    let peer = open(0, &name)?;
    // The finished page is settled, and its policy is free for the next worker.
    assert_eq!(peer.stats()?["dead"], 48);
    assert_eq!(peer.maintain_retention(8)?["archived"], 48);
    assert_eq!(peer.stats()?["dead"], 0);
    peer.close()
}
fn archived(sink: Arc<MemorySink>) -> (DistributedQueue, String) {
    let name = namespace();
    let hooks = QueueHooks {
        archive: Some(sink),
        ..Default::default()
    };
    let o = json!({"url":url(),"namespace":name,"maintenanceIntervalMs":0});
    (
        DistributedQueue::with_hooks(o, Duration::from_secs(10), hooks).unwrap(),
        name,
    )
}
fn archive_consumer(q: &DistributedQueue) {
    q.set_retention(
        json!({"kind":"consumer","lane":1,"group":"a"}),
        json!({"action":"archive","afterMs":0}),
    )
    .unwrap();
}

// Shared with the S3 variant: archived jobs return ahead of newer ones; shared events finish later.
fn resume_restores(q: &DistributedQueue) {
    group(q, 1, "a", Default::default());
    group(q, 1, "b", Default::default());
    archive_consumer(q);
    let archived = [job(None), job(None), job(None)];
    for j in &archived {
        publish(q, 1, std::slice::from_ref(j));
    }
    let packed: Vec<Job> = (0..4).map(|_| job(None)).collect();
    publish(q, 1, &packed);
    q.set_consumer_paused(1, "a", true).unwrap();
    assert_eq!(q.maintain_retention(8).unwrap()["archived"], 7);
    let newer = job(None);
    publish(q, 1, std::slice::from_ref(&newer));
    q.resume_consumer_group(1, "a", true).unwrap();
    // Packed events stay live for b, so they wait until b finishes them.
    let mut first = Vec::new();
    while let Some(d) = q.consume_event(1, "a", false).unwrap() {
        first.push(d.id);
        ack(q, 1, "a", &d);
    }
    assert_eq!(
        first[..3],
        archived.iter().map(|j| j.id).collect::<Vec<_>>()[..]
    );
    assert_eq!(first.last(), Some(&newer.id));
    assert_eq!(first.len(), 4);
    assert_eq!(ids(&drain(q, 1, "b")).len(), 8);
    let r = q.restore_consumer_group(1, "a").unwrap();
    assert_eq!(
        r,
        RestoreResult {
            restored: 4,
            pending: 0
        }
    );
    assert_eq!(ids(&drain(q, 1, "a")), want(&packed));
    // Every page finished, so a later call restores nothing twice.
    assert_eq!(
        q.restore_consumer_group(1, "a").unwrap(),
        RestoreResult::default()
    );
}

#[test]
fn resume_restores_archived_jobs_first_and_shared_events_later() {
    if !enabled() {
        return;
    }
    let (q, _) = archived(Arc::default());
    resume_restores(&q);
    q.close().unwrap();
}

#[test]
fn s3_archive_restores_on_resume() {
    let Ok(endpoint) = std::env::var("TAMMAR_TEST_S3") else {
        return;
    };
    if !enabled() {
        return;
    }
    let name = namespace();
    let s3 = json!({"bucket":"persist","endpoint":endpoint,"forcePathStyle":true,"prefix":format!("{name}-archive/")});
    let o = json!({"url":url(),"namespace":name,"maintenanceIntervalMs":0,"s3":s3});
    let q = DistributedQueue::open(o).unwrap();
    resume_restores(&q);
    // A page that is gone is skipped.
    let gone = json!({"bucket":"persist","etag":"\"x\"","length":1,"checksumSHA256":"x",
        "key":format!("{name}-archive/group/{}/{}.tma.gz", "0".repeat(64), "1".repeat(64))});
    assert!(q
        .0
        .sink
        .as_ref()
        .unwrap()
        .read_page(&gone)
        .unwrap()
        .is_none());
    q.close().unwrap();
}

#[test]
fn a_page_restored_once_is_not_restored_again() {
    if !enabled() {
        return;
    }
    let (q, _) = archived(Arc::default());
    group(&q, 1, "a", Default::default());
    archive_consumer(&q);
    let e = job(None);
    publish(&q, 1, std::slice::from_ref(&e));
    q.set_consumer_paused(1, "a", true).unwrap();
    assert_eq!(q.maintain_retention(8).unwrap()["archived"], 1);
    q.resume_consumer_group(1, "a", true).unwrap();
    assert_eq!(ids(&drain(&q, 1, "a")), want([&e]));
    assert_eq!(
        q.restore_consumer_group(1, "a").unwrap(),
        RestoreResult::default()
    );
    assert!(q.consume_event(1, "a", false).unwrap().is_none());
    // A second pause archives into a new list that only the next resume restores.
    q.set_consumer_paused(1, "a", true).unwrap();
    let next = job(None);
    publish(&q, 1, std::slice::from_ref(&next));
    assert_eq!(q.maintain_retention(8).unwrap()["archived"], 1);
    q.resume_consumer_group(1, "a", true).unwrap();
    assert_eq!(ids(&drain(&q, 1, "a")), want([&next]));
    q.close().unwrap();
}

#[test]
fn restoring_waits_for_resume_and_a_plain_resume_drops_receipts() {
    if !enabled() {
        return;
    }
    let sink = Arc::new(MemorySink::default());
    let (q, _) = archived(sink.clone());
    group(&q, 1, "a", Default::default());
    archive_consumer(&q);
    publish(&q, 1, &[job(None)]);
    q.set_consumer_paused(1, "a", true).unwrap();
    assert_eq!(q.maintain_retention(8).unwrap()["archived"], 1);
    let e = q.restore_consumer_group(1, "a").unwrap_err();
    assert!(e.to_string().contains("resume the subscription"), "{e}");
    q.set_consumer_paused(1, "a", false).unwrap();
    assert_eq!(
        q.restore_consumer_group(1, "a").unwrap(),
        RestoreResult::default()
    );
    assert!(q.consume_event(1, "a", false).unwrap().is_none());
    assert_eq!(
        sink.pages.lock().unwrap().len(),
        1,
        "the archive keeps the page"
    );
    q.close().unwrap();
}

#[test]
fn deleting_a_subscription_drops_its_page_receipts() {
    if !enabled() {
        return;
    }
    let (q, name) = archived(Arc::new(MemorySink::default()));
    group(&q, 1, "a", Default::default());
    archive_consumer(&q);
    publish(&q, 1, &[job(None)]);
    q.set_consumer_paused(1, "a", true).unwrap();
    assert_eq!(q.maintain_retention(8).unwrap()["archived"], 1);
    let receipts = || -> usize {
        redis::cmd("KEYS")
            .arg(format!("{{tammar:{name}*archived:*"))
            .query::<Vec<String>>(&mut connection())
            .unwrap()
            .len()
    };
    assert_eq!(receipts(), 1);
    q.delete_consumer_group(1, "a").unwrap();
    assert_eq!(receipts(), 0);
    q.close().unwrap();
}

// TAMMAR_INTEROP=save|check with INTEROP_NS, INTEROP_PREFIX and, for check, WANT={a,b,solo}.
#[test]
fn interop() {
    let Ok(mode) = std::env::var("TAMMAR_INTEROP") else {
        return;
    };
    let name = std::env::var("INTEROP_NS").unwrap();
    let s3 = json!({"bucket":"persist","endpoint":std::env::var("TAMMAR_TEST_S3").unwrap(),
        "forcePathStyle":true,"prefix":std::env::var("INTEROP_PREFIX").unwrap()});
    let mut o = options(&name, json!({}));
    o["persistence"]["s3"] = s3;
    let q = opened(DistributedQueue::open(o).unwrap());
    let lanes = [(1, "a"), (1, "b"), (2, "solo")];
    if mode == "save" {
        group(
            &q,
            1,
            "a",
            ConsumerOptions {
                max_retries: 4,
                ..Default::default()
            },
        );
        group(&q, 1, "b", Default::default());
        group(&q, 2, "solo", Default::default());
        let one = [job(None), job(None), job(None)];
        let batch: Vec<Job> = (0..5).map(|_| job(None)).collect();
        let two = [job(None), job(Some(now() - 5000))];
        for j in &one {
            publish(&q, 1, std::slice::from_ref(j));
        }
        publish(&q, 1, &batch);
        for j in &two {
            publish(&q, 2, std::slice::from_ref(j));
        }
        sleep(40);
        q.maintain_persistence(false).unwrap();
        let lane1 = want(one.iter().chain(&batch));
        println!("INTEROP {}", json!({"a":lane1,"b":lane1,"solo":want(&two)}));
    } else {
        q.maintain_persistence(false).unwrap();
        let expected: Value = serde_json::from_str(&std::env::var("WANT").unwrap()).unwrap();
        let mut got = json!({});
        for (lane, g) in lanes {
            got[g] = json!(ids(&drain(&q, lane, g)));
        }
        assert_eq!(got, expected);
        println!("INTEROP ok");
    }
    q.close().unwrap();
}

#[test]
fn a_scan_moves_past_a_full_window_of_drained_subscriptions() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let q = open(&name, &store);
    let groups: Vec<_> = (0..600)
        .map(|i| {
            let g = format!("g{i}");
            let id = q.create_consumer_group(1, &g, &Default::default()).unwrap();
            (format!("{id}|"), g)
        })
        .collect();
    let first = job(None);
    publish(&q, 1, std::slice::from_ref(&first));
    sleep(40);
    q.maintain_persistence(false).unwrap();
    assert_eq!(count(&store), 1);
    // Only the subscription whose base sorts last keeps a waiting job.
    let last = &groups.iter().max().unwrap().1;
    let kept = job(None);
    publish(&q, 1, std::slice::from_ref(&kept));
    let expected = want([&first, &kept]);
    for (_, g) in &groups {
        if g != last {
            let rows = q.consume_events(1, g, 3, false).unwrap();
            assert_eq!(ids(&rows), expected, "subscription {g}");
            assert_eq!(q.ack_events(1, g, &rows).unwrap(), 2);
        }
    }
    sleep(40);
    q.maintain_persistence(false).unwrap();
    assert_eq!(count(&store), 2);
    q.close().unwrap();
}

fn noise(bytes: usize) -> Vec<u8> {
    (0..bytes / 16)
        .flat_map(|_| *Uuid::new_v4().as_bytes())
        .collect()
}
// Runs `hook` before each e:restore of the namespace until the guard drops.
struct Hook(String);
impl Hook {
    fn new(name: &str, mut hook: impl FnMut() -> Result<()> + Send + 'static) -> Self {
        Self::on(
            name,
            move |op, _| if op == "e:restore" { hook() } else { Ok(()) },
        )
    }
    // Also sees e:pack, p:progress and p:lease, with their parameters.
    fn on(name: &str, hook: impl FnMut(&str, &Value) -> Result<()> + Send + 'static) -> Self {
        persist::RESTORE_HOOKS
            .lock()
            .unwrap()
            .push((name.into(), Box::new(hook)));
        Self(name.into())
    }
}
impl Drop for Hook {
    fn drop(&mut self) {
        let mut hooks = persist::RESTORE_HOOKS
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        hooks.retain(|h| h.0 != self.0);
    }
}
fn take(flag: &AtomicBool) -> bool {
    flag.swap(false, Ordering::SeqCst)
}
// A memory store whose next call of a kind fails or panics on request.
#[derive(Default)]
struct Faulty {
    inner: MemoryPersistenceStore,
    fail_puts: AtomicBool,
    panic_puts: AtomicBool,
    fail_deletes: AtomicBool,
}
impl PersistenceStore for Faulty {
    fn put(&self, key: &str, body: &[u8]) -> Result<()> {
        if take(&self.panic_puts) {
            panic!("store panicked");
        }
        if take(&self.fail_puts) {
            return Err("put failed".into());
        }
        self.inner.put(key, body)
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.inner.get(key)
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.inner.list(prefix)
    }
    fn delete(&self, key: &str) -> Result<()> {
        if take(&self.fail_deletes) {
            return Err("delete failed".into());
        }
        self.inner.delete(key)
    }
}

#[test]
fn a_lapsed_lease_keeps_its_epoch_while_no_other_worker_took_the_shard() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let q = open(&name, &store);
    group(&q, 1, "a", Default::default());
    publish(&q, 1, &[job(None)]);
    sleep(40);
    q.maintain_persistence(false).unwrap();
    let groups = format!("{{tammar:{name}}}:groups");
    let mut c = connection();
    let (epoch, lease): (String, String) = redis::cmd("HMGET")
        .arg(&groups)
        .arg("#persist")
        .arg("#persist:lease")
        .query(&mut c)
        .unwrap();
    // Expire the lease as a long pause between ticks would.
    let token = lease.rsplit_once('|').unwrap().0;
    redis::cmd("HSET")
        .arg(&groups)
        .arg("#persist:lease")
        .arg(format!("{token}|1"))
        .query::<()>(&mut c)
        .unwrap();
    publish(&q, 1, &[job(None)]);
    sleep(40);
    q.maintain_persistence(false).unwrap();
    assert_eq!(marker(&name), Some(epoch.clone()));
    let keys: Vec<String> = store.objects.lock().unwrap().keys().cloned().collect();
    assert_eq!(keys.len(), 2, "only the new job is written");
    assert!(keys.iter().all(|k| k.contains(&format!("/{epoch}/"))));
    q.close().unwrap();
}

#[test]
fn an_interrupted_recovery_continues_without_restoring_an_item_twice() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let q = open(&name, &store);
    group(&q, 1, "a", Default::default());
    let jobs: Vec<Job> = (0..600).map(|_| job(None)).collect();
    for j in &jobs {
        publish(&q, 1, std::slice::from_ref(j));
    }
    sleep(40);
    q.maintain_persistence(false).unwrap();
    assert_eq!(count(&store), 1);
    wipe(&name);
    // Fail every batch after the first 256 items until the hook goes.
    let mut calls = 0;
    let hook = Hook::new(&name, move || {
        calls += 1;
        if calls > 1 {
            return Err("lost connection".into());
        }
        Ok(())
    });
    let peer = open(&name, &store);
    // The pass at open or this one meets the failure. Either way the next pass continues.
    let _ = peer.maintain_persistence(false);
    let first = drain(&peer, 1, "a");
    assert_eq!(first.len(), 256);
    drop(hook);
    peer.maintain_persistence(false).unwrap();
    let mut all = ids(&first);
    all.extend(ids(&drain(&peer, 1, "a")));
    all.sort();
    assert_eq!(all, want(&jobs));
    q.close().unwrap();
    peer.close().unwrap();
}

#[test]
fn large_payloads_end_a_page_before_the_object_limit() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let q = open(&name, &store);
    group(&q, 1, "a", Default::default());
    for _ in 0..20 {
        let j = Job {
            payload: noise(1 << 20),
            ..job(None)
        };
        publish(&q, 1, std::slice::from_ref(&j));
    }
    sleep(40);
    q.maintain_persistence(false).unwrap();
    let sizes: Vec<usize> = store
        .objects
        .lock()
        .unwrap()
        .values()
        .map(Vec::len)
        .collect();
    assert_eq!(sizes.len(), 3, "{sizes:?}");
    assert!(sizes.iter().all(|&n| n <= 9 << 20), "{sizes:?}");
    q.close().unwrap();
}

#[test]
fn a_job_saved_by_two_epochs_runs_once_after_a_loss() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let a = open(&name, &store);
    group(&a, 1, "a", Default::default());
    let x = job(None);
    publish(&a, 1, std::slice::from_ref(&x));
    sleep(40);
    a.maintain_persistence(false).unwrap();
    a.close().unwrap();
    let b = open(&name, &store);
    b.maintain_persistence(false).unwrap();
    assert_eq!(count(&store), 2);
    b.close().unwrap();
    wipe(&name);
    // The job finishes between the two objects.
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (helper, sink) = (
        DistributedQueue::open(json!({"url":url(),"namespace":name,"maintenanceIntervalMs":0}))
            .unwrap(),
        seen.clone(),
    );
    let mut calls = 0;
    let hook = Hook::new(&name, move || {
        calls += 1;
        if calls == 2 {
            sink.lock().unwrap().extend(ids(&drain(&helper, 1, "a")));
        }
        Ok(())
    });
    let peer = open(&name, &store);
    peer.maintain_persistence(false).unwrap();
    drop(hook);
    seen.lock().unwrap().extend(ids(&drain(&peer, 1, "a")));
    assert_eq!(*seen.lock().unwrap(), want([&x]));
    peer.close().unwrap();
}

#[test]
fn a_failed_write_after_recovery_keeps_the_recovered_objects() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(Faulty::default());
    let q = open_with(&name, store.clone(), json!({}));
    group(&q, 1, "a", Default::default());
    publish(&q, 1, &[job(None)]);
    sleep(40);
    q.maintain_persistence(false).unwrap();
    let saved: Vec<String> = store
        .inner
        .objects
        .lock()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    q.close().unwrap();
    wipe(&name);
    // Restored jobs stay young for a minute, so only the recovered object holds them.
    let peer = open_with(
        &name,
        store.clone(),
        json!({"persistence":{"ageMs":60000,"intervalMs":3600000,"sweepMs":3600000}}),
    );
    peer.maintain_persistence(false).unwrap();
    publish(&peer, 1, &[job(Some(now() - 120_000))]);
    store.fail_puts.store(true, Ordering::SeqCst);
    let e = peer.maintain_persistence(true).unwrap_err();
    assert!(e.to_string().contains("put failed"), "{e}");
    peer.maintain_persistence(true).unwrap();
    let objects = store.inner.objects.lock().unwrap();
    assert!(saved.iter().all(|k| objects.contains_key(k)));
    drop(objects);
    peer.close().unwrap();
}

#[test]
fn strays_found_by_a_sweep_share_objects() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let q = open(&name, &store);
    group(&q, 1, "a", Default::default());
    // One at a time, so each job is its own member.
    for _ in 0..3000 {
        publish(&q, 1, &[job(None)]);
    }
    sleep(40);
    q.maintain_persistence(true).unwrap();
    assert_eq!(count(&store), 1);
    q.close().unwrap();
}

#[test]
fn a_failed_delete_is_retried_by_the_next_sweep() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(Faulty::default());
    let q = open_with(&name, store.clone(), json!({}));
    group(&q, 1, "a", Default::default());
    publish(&q, 1, &[job(None)]);
    sleep(40);
    q.maintain_persistence(false).unwrap();
    assert_eq!(store.inner.objects.lock().unwrap().len(), 1);
    drain(&q, 1, "a");
    store.fail_deletes.store(true, Ordering::SeqCst);
    assert!(q.maintain_persistence(true).is_err());
    assert_eq!(store.inner.objects.lock().unwrap().len(), 1);
    q.maintain_persistence(true).unwrap();
    assert_eq!(store.inner.objects.lock().unwrap().len(), 0);
    q.close().unwrap();
}

#[test]
fn a_panicking_store_resets_its_shard_and_the_queue_still_closes() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(Faulty::default());
    let q = open_with(&name, store.clone(), json!({}));
    group(&q, 1, "a", Default::default());
    let jobs = [job(None), job(None)];
    publish(&q, 1, &jobs[..1]);
    sleep(40);
    store.panic_puts.store(true, Ordering::SeqCst);
    let e = q.maintain_persistence(false).unwrap_err();
    assert!(e.to_string().contains("panicked"), "{e}");
    publish(&q, 1, &jobs[1..]);
    sleep(40);
    q.maintain_persistence(false).unwrap();
    q.close().unwrap();
    let lease: Option<String> = redis::cmd("HGET")
        .arg(format!("{{tammar:{name}}}:groups"))
        .arg("#persist:lease")
        .query(&mut connection())
        .unwrap();
    assert_eq!(lease, None, "close releases the lease");
    wipe(&name);
    let peer = open_with(&name, store.clone(), json!({}));
    peer.maintain_persistence(false).unwrap();
    assert_eq!(ids(&drain(&peer, 1, "a")), want(&jobs));
    peer.close().unwrap();
}

#[test]
fn s3_persistence_rejects_dot_namespaces() {
    for name in [".", ".."] {
        let o = json!({"url":url(),"namespace":name,"persistence":{"s3":{"bucket":"b"}}});
        let Err(e) = DistributedQueue::open(o) else {
            panic!("opened")
        };
        assert!(e.to_string().contains("another namespace"), "{e}");
    }
}

#[test]
fn a_second_pause_before_a_restore_finishes_is_restored_by_the_next_resume() {
    if !enabled() {
        return;
    }
    let (q, name) = archived(Arc::default());
    group(&q, 1, "a", Default::default());
    group(&q, 1, "b", Default::default());
    archive_consumer(&q);
    let packed: Vec<Job> = (0..4).map(|_| job(None)).collect();
    publish(&q, 1, &packed);
    q.set_consumer_paused(1, "a", true).unwrap();
    q.maintain_retention(8).unwrap();
    // b still holds the packed events, so the restore waits.
    q.resume_consumer_group(1, "a", true).unwrap();
    q.set_consumer_paused(1, "a", true).unwrap();
    let second = [job(None), job(None), job(None)];
    for j in &second {
        publish(&q, 1, std::slice::from_ref(j));
    }
    q.maintain_retention(8).unwrap();
    q.resume_consumer_group(1, "a", true).unwrap();
    let mut seen = ids(&drain(&q, 1, "a"));
    assert_eq!(seen, want(&second));
    drain(&q, 1, "b");
    q.restore_consumer_group(1, "a").unwrap();
    seen.extend(ids(&drain(&q, 1, "a")));
    seen.sort();
    assert_eq!(seen, want(packed.iter().chain(&second)));
    let exists: usize = redis::cmd("EXISTS")
        .arg(format!("{{tammar:{name}}}:archived:p:1:a"))
        .arg(format!("{{tammar:{name}}}:restores"))
        .query(&mut connection())
        .unwrap();
    assert_eq!(exists, 0);
    q.close().unwrap();
}

#[test]
fn restoring_onto_a_live_event_keeps_the_receipts_of_finished_deliveries() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let hooks = QueueHooks {
        archive: Some(Arc::new(MemorySink::default())),
        ..Default::default()
    };
    let o = json!({"url":url(),"namespace":name,"maintenanceIntervalMs":0,"completionGraceMs":0});
    let q = DistributedQueue::with_hooks(o, Duration::from_secs(10), hooks).unwrap();
    for g in ["a", "b", "c"] {
        group(&q, 1, g, Default::default());
    }
    // A waiting job on another lane keeps the state hash.
    group(&q, 2, "z", Default::default());
    publish(&q, 2, &[job(None)]);
    archive_consumer(&q);
    publish(&q, 1, &[job(None)]);
    q.set_consumer_paused(1, "a", true).unwrap();
    q.maintain_retention(8).unwrap();
    let b = q.consume_event(1, "b", false).unwrap().unwrap();
    ack(&q, 1, "b", &b);
    q.resume_consumer_group(1, "a", true).unwrap();
    drain(&q, 1, "a");
    drain(&q, 1, "c");
    let state: HashMap<Vec<u8>, Vec<u8>> = redis::cmd("HGETALL")
        .arg(format!("{{tammar:{name}}}:state"))
        .query(&mut connection())
        .unwrap();
    assert!(!state.is_empty());
    assert!(!state.keys().any(|f| f.starts_with(b"t:")));
    q.close().unwrap();
}

fn lease_state(c: &mut redis::Connection, groups: &str) -> (i64, i64) {
    let ((seconds, micros), lease): ((i64, i64), String) = redis::pipe()
        .atomic()
        .cmd("TIME")
        .cmd("HGET")
        .arg(groups)
        .arg("#persist:lease")
        .query(c)
        .unwrap();
    let expiry = lease.rsplit_once('|').unwrap().1.parse().unwrap();
    (seconds * 1000 + micros / 1000, expiry)
}

#[test]
fn a_quiet_shard_renews_its_lease() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    // Nothing turns old for a minute, so no pass sends a scan.
    let o = json!({"persistence":{"ageMs":60000,"intervalMs":100,"sweepMs":3600000}});
    let q = open_with(&name, store, o);
    let worker = q.0.persist.as_ref().unwrap();
    let (opened_at, first_due) = worker.renewal_schedule(0);
    let ttl = 30_000;
    let renewal_interval = ttl / 3;
    let first_schedule = opened_at + renewal_interval..=now() + renewal_interval;
    assert!(
        first_schedule.contains(&first_due),
        "first renewal scheduled at {first_due} outside {first_schedule:?}"
    );

    let mut c = connection();
    let groups = format!("{{tammar:{name}}}:groups");
    let mut last_worker_time = now();
    let (mut last_server_time, first_expiry) = lease_state(&mut c, &groups);
    worker.make_renewal_due(0);
    let deadline = Instant::now() + Duration::from_secs(3);
    let (server_time, expiry) = loop {
        let worker_time = now();
        let (server_time, expiry) = lease_state(&mut c, &groups);
        if expiry > first_expiry {
            break (server_time, expiry);
        }
        (last_worker_time, last_server_time) = (worker_time, server_time);
        assert!(
            Instant::now() < deadline,
            "background pass did not renew the lease"
        );
        sleep(10);
    };

    // Check both clocks against the polls that bracketed the renewal.
    let (_, next_due) = worker.renewal_schedule(0);
    let expected_due = last_worker_time + renewal_interval..=now() + renewal_interval;
    assert!(
        expected_due.contains(&next_due),
        "scheduled {next_due} outside {expected_due:?}"
    );
    let expected_expiry = last_server_time + ttl..=server_time + ttl;
    assert!(
        expected_expiry.contains(&expiry),
        "lease expires at {expiry} outside {expected_expiry:?}"
    );
    q.close().unwrap();
    wipe(&name);
}

#[test]
fn a_damaged_archive_page_is_skipped() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let sink = Arc::new(MemorySink::default());
    let errors = Arc::new(Mutex::new(Vec::new()));
    let report = errors.clone();
    let hooks = QueueHooks {
        archive: Some(sink.clone()),
        on_idle_error: Some(Arc::new(
            move |e: &(dyn std::error::Error + Send + Sync)| {
                report.lock().unwrap().push(e.to_string())
            },
        )),
        ..Default::default()
    };
    let o = json!({"url":url(),"namespace":name,"maintenanceIntervalMs":0});
    let q = DistributedQueue::with_hooks(o, Duration::from_secs(10), hooks).unwrap();
    group(&q, 1, "a", Default::default());
    archive_consumer(&q);
    publish(&q, 1, &[job(None)]);
    q.set_consumer_paused(1, "a", true).unwrap();
    assert_eq!(q.maintain_retention(8).unwrap()["archived"], 1);
    for page in sink.pages.lock().unwrap().values_mut() {
        *page = b"not a page".to_vec();
    }
    q.resume_consumer_group(1, "a", true).unwrap();
    assert!(errors.lock().unwrap()[0].contains("Skipped damaged archive page"));
    assert!(q.consume_event(1, "a", false).unwrap().is_none());
    // The damaged page counts as done.
    let r = q.restore_consumer_group(1, "a").unwrap();
    assert_eq!(r, RestoreResult::default());
    assert_eq!(errors.lock().unwrap().len(), 1);
    q.close().unwrap();
}

#[test]
fn a_failed_restore_does_not_hold_up_the_others() {
    if !enabled() {
        return;
    }
    let (q, name) = archived(Arc::default());
    for g in ["a", "b", "c"] {
        group(&q, 1, g, Default::default());
    }
    for g in ["a", "c"] {
        q.set_retention(
            json!({"kind":"consumer","lane":1,"group":g}),
            json!({"action":"archive","afterMs":0}),
        )
        .unwrap();
    }
    let packed: Vec<Job> = (0..4).map(|_| job(None)).collect();
    publish(&q, 1, &packed);
    for g in ["a", "c"] {
        q.set_consumer_paused(1, g, true).unwrap();
    }
    q.maintain_retention(8).unwrap();
    // b holds the packed events, so both restores wait.
    for g in ["a", "c"] {
        q.resume_consumer_group(1, g, true).unwrap();
    }
    drain(&q, 1, "b");
    let restores = format!("{{tammar:{name}}}:restores");
    let mut c = connection();
    for id in ["p:1:a", "p:1:c"] {
        redis::cmd("ZADD")
            .arg(&restores)
            .arg(0)
            .arg(id)
            .query::<()>(&mut c)
            .unwrap();
    }
    let mut calls = 0;
    let hook = Hook::new(&name, move || {
        calls += 1;
        if calls == 1 {
            return Err("lost connection".into());
        }
        Ok(())
    });
    q.continue_restores().unwrap();
    drop(hook);
    let (a, c) = (drain(&q, 1, "a").len(), drain(&q, 1, "c").len());
    assert_eq!((a.min(c), a.max(c)), (0, 4));
    q.close().unwrap();
}

// Valkey memory held by a namespace and its shards.
fn usage(name: &str) -> i64 {
    let script = "local n=0 for _,k in ipairs(redis.call('KEYS',ARGV[1])) do \
        n=n+redis.call('MEMORY','USAGE',k,'SAMPLES',0) end return n";
    redis::cmd("EVAL")
        .arg(script)
        .arg(0)
        .arg(format!("{{tammar:{name}*}}:*"))
        .query(&mut connection())
        .unwrap()
}
fn publish_all(q: &DistributedQueue, lane: i64, jobs: &[Job]) {
    for chunk in jobs.chunks(1000) {
        publish(q, lane, chunk);
    }
}
fn read(q: &DistributedQueue, lane: i64, group: &str, n: usize) -> HashSet<Uuid> {
    let rows = q.consume_events(lane, group, n, false).unwrap();
    assert_eq!(q.ack_events(lane, group, &rows).unwrap(), rows.len());
    rows.iter().map(|d| d.id).collect()
}
fn large(n: usize) -> Vec<Job> {
    (0..n)
        .map(|_| Job {
            id: Uuid::new_v4(),
            payload: noise(1000),
            at: None,
        })
        .collect()
}

#[test]
fn recovery_restores_frames_as_packets_with_their_payloads() {
    if !enabled() {
        return;
    }
    for grace in [0, 60_000] {
        let name = namespace();
        let store = Arc::new(MemoryPersistenceStore::default());
        let open = || open_with(&name, store.clone(), json!({"completionGraceMs":grace}));
        let q = open();
        group(&q, 1, "a", Default::default());
        group(&q, 1, "b", Default::default());
        let batch: Vec<Job> = (0..200).map(|_| job(None)).collect();
        publish(&q, 1, &batch);
        // b read part of the first frame, so the packets split at its offset.
        read(&q, 1, "b", 10);
        sleep(40);
        q.maintain_persistence(false).unwrap();
        let before = usage(&name);
        wipe(&name);
        let peer = open();
        peer.maintain_persistence(false).unwrap();
        let after = usage(&name);
        assert!(
            after < before * 3 / 2,
            "frames stay packed: {after} of {before}"
        );
        let (a, b) = (drain(&peer, 1, "a"), drain(&peer, 1, "b"));
        assert_eq!((a.len(), b.len()), (200, 190));
        let payloads: HashMap<_, _> = batch.iter().map(|j| (j.id, j.payload.as_slice())).collect();
        for d in a.iter().chain(&b) {
            assert_eq!(&d.payload[..], payloads[&d.id]);
        }
        q.close().unwrap();
        peer.close().unwrap();
        wipe(&name);
    }
}

#[test]
fn an_interrupted_packed_recovery_continues_without_restoring_a_job_twice() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    // Without completion history, only the progress map stops a second restore.
    let open = || open_with(&name, store.clone(), json!({"completionGraceMs":0}));
    let q = open();
    group(&q, 1, "a", Default::default());
    let batch: Vec<Job> = (0..3000).map(|_| job(None)).collect();
    publish_all(&q, 1, &batch);
    sleep(40);
    q.maintain_persistence(false).unwrap();
    wipe(&name);
    let mut packs = 0;
    let hook = Hook::on(&name, move |op, _| {
        packs += (op == "e:pack") as usize;
        if packs > 1 {
            return Err("lost connection".into());
        }
        Ok(())
    });
    let peer = open();
    assert!(peer.maintain_persistence(false).is_err());
    let mut seen = drain_packed(&peer, "a");
    assert_eq!(seen.len(), 1000);
    drop(hook);
    peer.maintain_persistence(false).unwrap();
    seen.extend(drain_packed(&peer, "a"));
    assert_eq!(ids(&seen), want(&batch));
    q.close().unwrap();
    peer.close().unwrap();
    wipe(&name);
}

#[test]
fn a_frame_saved_by_two_epochs_runs_once_after_a_loss() {
    if !enabled() {
        return;
    }
    // Without completion history, only the plan stops the second copy.
    for grace in [60_000, 0] {
        let name = namespace();
        let store = Arc::new(MemoryPersistenceStore::default());
        let open = || open_with(&name, store.clone(), json!({"completionGraceMs":grace}));
        let a = open();
        group(&a, 1, "a", Default::default());
        let batch: Vec<Job> = (0..100).map(|_| job(None)).collect();
        publish(&a, 1, &batch);
        sleep(40);
        a.maintain_persistence(false).unwrap();
        a.close().unwrap();
        let b = open();
        b.maintain_persistence(false).unwrap();
        assert_eq!(count(&store), 2);
        b.close().unwrap();
        wipe(&name);
        // The jobs finish right after the first packed restore.
        let seen = Arc::new(Mutex::new(Vec::new()));
        let o = json!({"url":url(),"namespace":name,"maintenanceIntervalMs":0,"completionGraceMs":grace});
        let (helper, sink) = (DistributedQueue::open(o).unwrap(), seen.clone());
        let mut packs = 0;
        let hook = Hook::on(&name, move |op, _| {
            if op == "e:pack" {
                packs += 1;
            } else if packs == 1 {
                packs += 1;
                sink.lock().unwrap().extend(ids(&drain(&helper, 1, "a")));
            }
            Ok(())
        });
        let peer = open();
        peer.maintain_persistence(false).unwrap();
        drop(hook);
        let mut seen = seen.lock().unwrap();
        seen.extend(ids(&drain(&peer, 1, "a")));
        seen.sort();
        assert_eq!(*seen, want(&batch));
        peer.close().unwrap();
        wipe(&name);
    }
}

#[test]
fn a_packet_whose_subscriptions_were_saved_in_different_objects_reaches_all_of_them() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let q = open(&name, &store);
    group(&q, 1, "a", Default::default());
    group(&q, 1, "b", Default::default());
    // 10 MB of 64 KB frames fill more than one object, so a's and b's frames land apart.
    let batch = large(10_000);
    publish_all(&q, 1, &batch);
    sleep(40);
    q.maintain_persistence(false).unwrap();
    assert!(count(&store) >= 2);
    wipe(&name);
    let peer = open(&name, &store);
    peer.maintain_persistence(false).unwrap();
    let expected = want(&batch);
    assert_eq!(ids(&drain_packed(&peer, "a")), expected);
    assert_eq!(ids(&drain_packed(&peer, "b")), expected);
    q.close().unwrap();
    peer.close().unwrap();
    wipe(&name);
}

#[test]
fn a_recovery_interrupted_between_objects_restores_a_split_packet_once_per_subscription() {
    if !enabled() {
        return;
    }
    // a's frames fill the first object. When a reads ahead, b's longer copy of the first packet is in a
    // later object, so the first waits for it. Otherwise the first finishes and its marks cover b's copies.
    for ahead in [false, true] {
        let name = namespace();
        let store = Arc::new(MemoryPersistenceStore::default());
        // Without completion history, only the progress marks stop a second restore.
        let open = || open_with(&name, store.clone(), json!({"completionGraceMs":0}));
        let q = open();
        group(&q, 1, "a", Default::default());
        group(&q, 1, "b", Default::default());
        let batch = large(10_000);
        publish_all(&q, 1, &batch);
        let taken = if ahead {
            read(&q, 1, "a", 10)
        } else {
            HashSet::new()
        };
        sleep(40);
        q.maintain_persistence(false).unwrap();
        let keys: Vec<String> = store.objects.lock().unwrap().keys().cloned().collect();
        assert!(keys.len() >= 2);
        wipe(&name);
        // Stop when the second object starts. The first restored its packets for both subscriptions.
        let second = keys[1].clone();
        let hook = Hook::on(&name, move |op, p| {
            if op == "e:pack" && p["restore"]["pages"][0][0] == second.as_str() {
                return Err("lost connection".into());
            }
            Ok(())
        });
        let peer = open();
        assert!(peer.maintain_persistence(false).is_err());
        let (mut a, mut b) = (drain_packed(&peer, "a"), drain_packed(&peer, "b"));
        assert!(!b.is_empty());
        drop(hook);
        peer.maintain_persistence(false).unwrap();
        a.extend(drain_packed(&peer, "a"));
        b.extend(drain_packed(&peer, "b"));
        assert_eq!(
            ids(&a),
            want(batch.iter().filter(|j| !taken.contains(&j.id)))
        );
        assert_eq!(ids(&b), want(&batch));
        q.close().unwrap();
        peer.close().unwrap();
        wipe(&name);
    }
}

#[test]
fn sharded_recovery_restores_each_shards_packets() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let open = || {
        let mut o = options(&name, json!({"shards":[url(), url(), url()]}));
        o.as_object_mut().unwrap().remove("url");
        open_with_options(o, store.clone())
    };
    let q = open();
    group(&q, 1, "a", Default::default());
    group(&q, 1, "b", Default::default());
    let batch: Vec<Job> = (0..2000).map(|_| job(None)).collect();
    publish_all(&q, 1, &batch);
    let taken = read(&q, 1, "b", 10);
    sleep(40);
    q.maintain_persistence(false).unwrap();
    let before = usage(&name);
    wipe(&name);
    let peer = open();
    peer.maintain_persistence(false).unwrap();
    let after = usage(&name);
    assert!(
        after < before * 3 / 2,
        "frames stay packed: {after} of {before}"
    );
    assert_eq!(ids(&drain_packed(&peer, "a")), want(&batch));
    assert_eq!(
        ids(&drain_packed(&peer, "b")),
        want(batch.iter().filter(|j| !taken.contains(&j.id)))
    );
    q.close().unwrap();
    peer.close().unwrap();
    wipe(&name);
}

type Seen = Arc<Mutex<Vec<(&'static str, Uuid)>>>;
// A worker that finishes whatever is back after the first restore call, before recovery continues.
fn finish_early(name: &str) -> (Hook, Seen) {
    let reader = DistributedQueue::open(json!({
        "url":url(), "namespace":name, "maintenanceIntervalMs":0
    }))
    .unwrap();
    let seen = Seen::default();
    let (mut restores, taken) = (0, seen.clone());
    let hook = Hook::on(name, move |op, _| {
        if restores == 1 {
            for group in ["a", "b"] {
                let rows = drain_packed(&reader, group);
                let mut taken = taken.lock().unwrap();
                taken.extend(rows.iter().map(|row| (group, row.id)));
            }
        }
        restores += usize::from(restores == 1 || op.starts_with("e:"));
        Ok(())
    });
    (hook, seen)
}

// One subscription's retry is a separate job while another still has the packet that holds it.
#[test]
fn recovery_restores_retries_and_packets_of_the_same_jobs() {
    if !enabled() {
        return;
    }
    for (packed, separate) in [("a", "b"), ("b", "a")] {
        let name = namespace();
        let store = Arc::new(MemoryPersistenceStore::default());
        let q = open(&name, &store);
        for name in ["a", "b"] {
            let o = ConsumerOptions {
                max_retries: 3,
                retry_delay_ms: 1,
                ..Default::default()
            };
            group(&q, 1, name, o);
        }
        let batch: Vec<Job> = (0..256).map(|_| job(None)).collect();
        publish(&q, 1, &batch);
        let rows = q.consume_events(1, separate, 100, false).unwrap();
        let (failed, done): (Vec<_>, Vec<_>) = rows
            .iter()
            .cloned()
            .enumerate()
            .partition(|(i, _)| i % 10 == 0);
        let part = |rows: Vec<(usize, Delivery)>| rows.into_iter().map(|r| r.1).collect::<Vec<_>>();
        let (failed, done) = (part(failed), part(done));
        assert_eq!(q.ack_events(1, separate, &done).unwrap(), done.len());
        sleep(40);
        q.maintain_persistence(false).unwrap();
        let n = q.fail_events(1, separate, &failed, "retry").unwrap();
        assert_eq!(n, failed.len());
        sleep(40);
        q.maintain(&mut vec![Backoff::new(0); q.n()]).unwrap();
        sleep(40);
        q.maintain_persistence(true).unwrap();
        wipe(&name);
        let (hook, seen) = finish_early(&name);
        let peer = open(&name, &store);
        peer.maintain_persistence(false).unwrap();
        drop(hook);
        for name in ["a", "b"] {
            let mut found: HashSet<Uuid> = ids(&drain_packed(&peer, name)).into_iter().collect();
            let early = seen.lock().unwrap();
            found.extend(early.iter().filter(|row| row.0 == name).map(|row| row.1));
            let left = |job: &&Job| name == packed || !done.iter().any(|row| row.id == job.id);
            let expected: HashSet<Uuid> = batch.iter().filter(left).map(|job| job.id).collect();
            assert_eq!(found.len(), expected.len(), "{name}, {packed} packed");
            assert_eq!(found, expected);
        }
        q.close().unwrap();
        peer.close().unwrap();
        wipe(&name);
    }
}

#[test]
fn recovery_merges_subscriptions_saved_separately_for_one_job() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let q = open_with(&name, store.clone(), json!({"autoBatch":false}));
    for name in ["a", "b"] {
        let o = ConsumerOptions {
            max_retries: 3,
            retry_delay_ms: 1,
            ..Default::default()
        };
        group(&q, 1, name, o);
    }
    let only = job(None);
    let event = Event::new(only.id, "job", &only.payload);
    assert!(q.publish_event(1, event, None).unwrap());
    let rows = q.consume_events(1, "b", 1, false).unwrap();
    sleep(40);
    q.maintain_persistence(false).unwrap();
    assert_eq!(q.fail_events(1, "b", &rows, "retry").unwrap(), 1);
    sleep(40);
    q.maintain(&mut vec![Backoff::new(0); q.n()]).unwrap();
    sleep(40);
    q.maintain_persistence(false).unwrap();
    assert_eq!(count(&store), 2);
    wipe(&name);
    let (hook, seen) = finish_early(&name);
    let peer = open(&name, &store);
    peer.maintain_persistence(false).unwrap();
    drop(hook);
    assert_eq!(*seen.lock().unwrap(), [("a", only.id), ("b", only.id)]);
    q.close().unwrap();
    peer.close().unwrap();
    wipe(&name);
}

#[test]
fn a_recovery_cut_at_any_point_neither_loses_nor_repeats_a_job() {
    if !enabled() {
        return;
    }
    for groups in [&["a"][..], &["a", "b"]] {
        for grace in [0, 3_600_000] {
            cut_anywhere(groups, grace);
        }
    }
}
fn cut_anywhere(groups: &[&'static str], grace: i64) {
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let extra = json!({"autoBatch":false,"completionGraceMs":grace});
    let q = open_with(&name, store.clone(), extra.clone());
    let last = groups[groups.len() - 1];
    for name in groups {
        let o = ConsumerOptions {
            max_retries: 3,
            retry_delay_ms: 1,
            ..Default::default()
        };
        group(&q, 1, name, o);
    }
    let batch: Vec<Job> = (0..46).map(|_| job(None)).collect();
    let single = |j: &Job| {
        let event = Event::new(j.id, "job", &j.payload);
        assert!(q.publish_event(1, event, None).unwrap());
    };
    batch[..2].iter().for_each(single);
    publish(&q, 1, &batch[2..42]);
    batch[42..].iter().for_each(single);
    let done = q.consume_events(1, "a", 9, false).unwrap();
    assert_eq!(q.ack_events(1, "a", &done).unwrap(), done.len());
    // These jobs return on their own, so a later object holds copies that the first one lacks.
    let held = q.consume_events(1, last, 7, false).unwrap();
    sleep(40);
    q.maintain_persistence(false).unwrap();
    assert_eq!(q.fail_events(1, last, &held, "retry").unwrap(), held.len());
    sleep(40);
    q.maintain(&mut vec![Backoff::new(0); q.n()]).unwrap();
    sleep(40);
    q.maintain_persistence(false).unwrap();
    q.close().unwrap();
    // A new epoch saves every waiting job again.
    open_with(&name, store.clone(), extra.clone())
        .close()
        .unwrap();
    assert_eq!(count(&store), 3);
    let mut want: Vec<(&str, Uuid)> = Vec::new();
    for &group in groups {
        let left = batch
            .iter()
            .filter(|j| group != "a" || !done.iter().any(|d| d.id == j.id));
        want.extend(left.map(|j| (group, j.id)));
    }
    want.sort();

    for other in [false, true] {
        for early in 1..=groups.len() {
            for cut in 1.. {
                wipe(&name);
                let saved = Arc::new(MemoryPersistenceStore::default());
                *saved.objects.lock().unwrap() = store.objects.lock().unwrap().clone();
                let (calls, seen) = (Arc::new(AtomicUsize::new(0)), Seen::default());
                let sent = calls.clone();
                let hook = Hook::on(&name, move |_, _| {
                    if sent.fetch_add(1, Ordering::SeqCst) + 1 >= cut {
                        return Err("lost connection".into());
                    }
                    Ok(())
                });
                let read = |q: &DistributedQueue, groups: &[&'static str]| {
                    for &group in groups {
                        loop {
                            let rows = match q.consume_events(1, group, 64, false) {
                                Ok(rows) => rows,
                                Err(e) if e.to_string().contains("unknown consumer group") => break,
                                Err(e) => panic!("{e}"),
                            };
                            if rows.is_empty() {
                                break;
                            }
                            assert_eq!(q.ack_events(1, group, &rows).unwrap(), rows.len());
                            let mut seen = seen.lock().unwrap();
                            seen.extend(rows.iter().map(|row| (group, row.id)));
                        }
                    }
                };
                // The pass at open meets the cut.
                let peer = open_with(&name, saved.clone(), extra.clone());
                drop(hook);
                read(&peer, &groups[..early]);
                let next = other.then(|| {
                    // The stopped worker's lease runs out.
                    redis::cmd("HDEL")
                        .arg(format!("{{tammar:{name}}}:groups"))
                        .arg("#persist:lease")
                        .query::<()>(&mut connection())
                        .unwrap();
                    open_with(&name, saved.clone(), extra.clone())
                });
                let q = next.as_ref().unwrap_or(&peer);
                q.maintain_persistence(false).unwrap();
                q.maintain_persistence(false).unwrap();
                read(q, groups);
                let mut seen = seen.lock().unwrap().clone();
                seen.sort();
                assert_eq!(
                    seen, want,
                    "groups {groups:?}, grace {grace}, other {other}, {early} read, call {cut}"
                );
                if let Some(next) = next {
                    next.close().unwrap();
                }
                peer.close().unwrap();
                if calls.load(Ordering::SeqCst) < cut {
                    break;
                }
            }
        }
    }
    wipe(&name);
}

#[test]
fn a_recovery_that_an_earlier_version_interrupted_keeps_what_it_finished() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let extra = json!({"autoBatch":false,"completionGraceMs":0});
    let q = open_with(&name, store.clone(), extra.clone());
    for name in ["a", "b"] {
        let o = ConsumerOptions {
            max_retries: 3,
            retry_delay_ms: 1,
            ..Default::default()
        };
        group(&q, 1, name, o);
    }
    let batch: Vec<Job> = (0..12).map(|_| job(None)).collect();
    let single = |q: &DistributedQueue, j: &Job| {
        let event = Event::new(j.id, "job", &j.payload);
        assert!(q.publish_event(1, event, None).unwrap());
    };
    single(&q, &batch[0]);
    publish(&q, 1, &batch[1..6]);
    let held = q.consume_events(1, "b", 1, false).unwrap();
    sleep(40);
    q.maintain_persistence(false).unwrap();
    assert_eq!(q.fail_events(1, "b", &held, "retry").unwrap(), 1);
    q.close().unwrap();
    // The next epoch saves these jobs again, with newer ones and the copy that b was holding.
    let next = open_with(&name, store.clone(), extra.clone());
    single(&next, &batch[6]);
    publish(&next, 1, &batch[7..]);
    sleep(40);
    next.maintain(&mut vec![Backoff::new(0); next.n()]).unwrap();
    sleep(40);
    next.maintain_persistence(false).unwrap();
    next.close().unwrap();
    let keys: Vec<String> = store.objects.lock().unwrap().keys().cloned().collect();
    assert!(keys.len() > 1);
    wipe(&name);
    // Earlier versions finished an object once its own jobs were back.
    redis::cmd("HSET")
        .arg(format!("{{tammar:{name}}}:persist:restoring"))
        .arg(&keys[0])
        .arg("+")
        .query::<()>(&mut connection())
        .unwrap();
    let peer = open_with(&name, store, extra);
    peer.maintain_persistence(false).unwrap();
    assert_eq!(ids(&drain(&peer, 1, "a")), want(&batch[6..]));
    let left = std::iter::once(&batch[0]).chain(&batch[6..]);
    assert_eq!(ids(&drain(&peer, 1, "b")), want(left));
    peer.close().unwrap();
    wipe(&name);
}

// Each run empties shards before a different call of the recovery, once or again and again.
#[test]
fn a_recovery_that_loses_its_shard_again_starts_over() {
    if !enabled() {
        return;
    }
    lose_anywhere(1, &[0], 1);
    lose_anywhere(2, &[0], 1);
    lose_anywhere(2, &[0, 1], 3);
}
fn lose_anywhere(shards: usize, lost: &[usize], times: usize) {
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let open = |store: &Arc<MemoryPersistenceStore>, age: i64| {
        let mut o = options(
            &name,
            json!({"shards":vec![url(); shards],"autoBatch":false,"completionGraceMs":0}),
        );
        o.as_object_mut().unwrap().remove("url");
        o["persistence"]["ageMs"] = json!(age);
        open_with_options(o, store.clone())
    };
    let copy = |store: &Arc<MemoryPersistenceStore>| {
        let copy = Arc::new(MemoryPersistenceStore::default());
        *copy.objects.lock().unwrap() = store.objects.lock().unwrap().clone();
        copy
    };
    let q = open(&store, 20);
    for name in ["a", "b"] {
        group(&q, 1, name, Default::default());
    }
    let batch: Vec<Job> = (0..46).map(|_| job(None)).collect();
    publish(&q, 1, &batch[..40]);
    for j in &batch[40..] {
        let event = Event::new(j.id, "job", &j.payload);
        assert!(q.publish_event(1, event, None).unwrap());
    }
    sleep(25);
    q.maintain_persistence(false).unwrap();
    let node = |&shard: &usize| q.node(shard).unwrap().prefix.clone();
    let lost: Vec<String> = lost.iter().map(node).collect();
    q.close().unwrap();
    for at in 1.. {
        wipe(&name);
        let saved = copy(&store);
        let calls = Arc::new(AtomicUsize::new(0));
        let (sent, lost, mut left) = (calls.clone(), lost.clone(), times);
        let hook = Hook::on(&name, move |_, _| {
            let n = sent.fetch_add(1, Ordering::SeqCst) + 1;
            if left > 0 && n >= at && (n - at) % 5 == 0 {
                left -= 1;
                lost.iter().for_each(|prefix| wipe(&prefix[8..]));
            }
            Ok(())
        });
        let peer = open(&saved, 1);
        for _ in 0..=times {
            peer.maintain_persistence(false).unwrap();
        }
        let done = calls.load(Ordering::SeqCst) < at;
        drop(hook);
        // The new epoch replaces the saved objects. A loss after that shows whether it holds every job.
        for _ in 0..3 {
            sleep(3);
            peer.maintain_persistence(true).unwrap();
        }
        peer.close().unwrap();
        let old = store.objects.lock().unwrap();
        let left = saved.objects.lock().unwrap();
        assert!(!left.keys().any(|key| old.contains_key(key)));
        drop((old, left));
        wipe(&name);
        let last = open(&saved, 20);
        for group in ["a", "b"] {
            assert_eq!(
                ids(&drain_with_limit(&last, 1, group, 64)),
                want(&batch),
                "{shards} shards, {times} times, group {group}, call {at}"
            );
        }
        last.close().unwrap();
        if done {
            break;
        }
    }
    wipe(&name);
}

// A replica that takes over can miss the last writes that were confirmed.
#[test]
fn a_recovery_sends_again_what_a_failover_dropped() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let extra = json!({"autoBatch":false,"completionGraceMs":0});
    let q = open_with(&name, store.clone(), extra.clone());
    group(&q, 1, "a", Default::default());
    let batch: Vec<Job> = (0..1300).map(|_| job(None)).collect();
    publish(&q, 1, &batch[..1000]);
    for j in &batch[1000..] {
        let event = Event::new(j.id, "job", &j.payload);
        assert!(q.publish_event(1, event, None).unwrap());
    }
    sleep(40);
    q.maintain_persistence(false).unwrap();
    q.close().unwrap();
    for dropped in ["e:pack", "e:restore"] {
        wipe(&name);
        let (space, mut c) = (name.clone(), connection());
        let mut saved: Option<Vec<(String, Vec<u8>)>> = None;
        let mut restored = false;
        let hook = Hook::on(&name, move |op, _| {
            if restored {
                return Ok(());
            }
            if let Some(saved) = &saved {
                wipe(&space);
                for (key, value) in saved {
                    redis::cmd("RESTORE")
                        .arg(key)
                        .arg(0)
                        .arg(value)
                        .query::<()>(&mut c)?;
                }
                restored = true;
            } else if op == dropped {
                let keys: Vec<String> = redis::cmd("KEYS")
                    .arg(format!("{{tammar:{space}}}:*"))
                    .query(&mut c)?;
                let mut rows = Vec::new();
                for key in keys {
                    let value = redis::cmd("DUMP").arg(&key).query(&mut c)?;
                    rows.push((key, value));
                }
                saved = Some(rows);
            }
            Ok(())
        });
        let peer = open_with(&name, store.clone(), extra.clone());
        peer.maintain_persistence(false).unwrap();
        drop(hook);
        let seen = ids(&drain_with_limit(&peer, 1, "a", 64));
        assert_eq!(seen, want(&batch), "{dropped}");
        peer.close().unwrap();
    }
    wipe(&name);
}

// A memory store that reports each call before it runs and after its reply.
struct Watched {
    inner: Arc<MemoryPersistenceStore>,
    seen: Box<dyn Fn(&str) + Send + Sync>,
}
impl Watched {
    fn run<T>(&self, op: &str, call: impl FnOnce(&MemoryPersistenceStore) -> T) -> T {
        (self.seen)(op);
        let reply = call(&self.inner);
        (self.seen)(op);
        reply
    }
}
impl PersistenceStore for Watched {
    fn put(&self, key: &str, body: &[u8]) -> Result<()> {
        self.run("put", |s| s.put(key, body))
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.run("get", |s| s.get(key))
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        self.run("list", |s| s.list(prefix))
    }
    fn delete(&self, key: &str) -> Result<()> {
        self.run("delete", |s| s.delete(key))
    }
}

// Another worker lists the objects right after the loss, and reads them once the old holder is done.
#[test]
fn a_late_delete_keeps_what_the_next_recovery_needs() {
    if !enabled() {
        return;
    }
    for at in 1.. {
        let name = namespace();
        let store = Arc::new(MemoryPersistenceStore::default());
        let (left, sweeping) = (Arc::new(AtomicUsize::new(0)), Arc::new(Mutex::new(())));
        let recovery = Arc::new(Mutex::new(None));
        let lose = {
            let (name, store) = (name.clone(), store.clone());
            let (sweeping, recovery) = (sweeping.clone(), recovery.clone());
            move || {
                wipe(&name);
                let (listed, wait) = mpsc::channel();
                let (opened, sweeping) = (listed.clone(), sweeping.clone());
                let late = Watched {
                    inner: store.clone(),
                    seen: Box::new(move |op| {
                        if op == "get" {
                            let _ = listed.send(());
                            drop(sweeping.lock());
                        }
                    }),
                };
                let name = name.clone();
                *recovery.lock().unwrap() = Some(thread::spawn(move || {
                    let q = open_with(&name, Arc::new(late), json!({}));
                    let _ = opened.send(());
                    q
                }));
                wait.recv().unwrap();
            }
        };
        let calls = left.clone();
        let watched = Watched {
            inner: store.clone(),
            seen: Box::new(move |_| {
                if calls.load(Ordering::SeqCst) > 0 && calls.fetch_sub(1, Ordering::SeqCst) == 1 {
                    lose();
                }
            }),
        };
        let q = open_with(&name, Arc::new(watched), json!({}));
        let o = ConsumerOptions {
            max_retries: 3,
            retry_delay_ms: 1,
            ..Default::default()
        };
        group(&q, 1, "a", o);
        let batch: Vec<Job> = (0..3).map(|_| job(None)).collect();
        for j in &batch {
            let event = Event::new(j.id, "job", &j.payload);
            assert!(q.publish_event(1, event, None).unwrap());
        }
        sleep(25);
        q.maintain_persistence(false).unwrap();
        // The retries move to a new object, which leaves the first one without a job.
        let held = q.consume_events(1, "a", 3, false).unwrap();
        assert_eq!(q.fail_events(1, "a", &held, "retry").unwrap(), 3);
        sleep(25);
        q.maintain(&mut vec![Backoff::new(0); q.n()]).unwrap();
        sleep(25);
        let sweep = sweeping.lock().unwrap();
        left.store(at, Ordering::SeqCst);
        q.maintain_persistence(true).unwrap();
        left.store(0, Ordering::SeqCst);
        drop(sweep);
        let next = recovery.lock().unwrap().take();
        let done = next.is_none();
        if let Some(next) = next {
            let next: DistributedQueue = next.join().unwrap();
            next.maintain_persistence(false).unwrap();
            assert_eq!(ids(&drain(&next, 1, "a")), want(&batch), "call {at}");
            next.close().unwrap();
        }
        q.close().unwrap();
        wipe(&name);
        if done {
            break;
        }
    }
}

#[test]
fn a_recovery_plans_again_without_a_gone_object() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let q = open(&name, &store);
    group(&q, 1, "a", Default::default());
    // Too much to keep between the plan and the restore, so each object is read again.
    let batch: Vec<Job> = (0..18_000)
        .map(|_| Job {
            id: Uuid::new_v4(),
            payload: noise(512),
            at: None,
        })
        .collect();
    publish_all(&q, 1, &batch);
    sleep(25);
    q.maintain_persistence(false).unwrap();
    q.close().unwrap();
    let old: Vec<String> = store.objects.lock().unwrap().keys().cloned().collect();
    open(&name, &store).close().unwrap();
    let planned = count(&store);
    wipe(&name);
    let (reads, objects) = (Arc::new(AtomicUsize::new(0)), store.clone());
    let read = reads.clone();
    let watched = Watched {
        inner: store,
        seen: Box::new(move |op| {
            // Two calls for each read.
            if op == "get" && read.fetch_add(1, Ordering::SeqCst) >= 2 * planned {
                let mut objects = objects.objects.lock().unwrap();
                old.iter().for_each(|key| drop(objects.remove(key)));
            }
        }),
    };
    let peer = open_with(&name, Arc::new(watched), json!({}));
    peer.maintain_persistence(false).unwrap();
    assert!(reads.load(Ordering::SeqCst) > 2 * planned);
    assert_eq!(ids(&drain_with_limit(&peer, 1, "a", 512)), want(&batch));
    peer.close().unwrap();
    wipe(&name);
}

#[test]
fn fair_queues_survive_a_lost_namespace() {
    if !enabled() {
        return;
    }
    let name = namespace();
    let store = Arc::new(MemoryPersistenceStore::default());
    let q = open(&name, &store);
    group(&q, 1, "g", Default::default());
    q.maintain_persistence(false).unwrap();
    for sweep in [false, true] {
        for (key, n) in [("고객-가", 20), ("고객-나", 3)] {
            let events: Vec<_> = (0..n)
                .map(|_| Event::new(Uuid::new_v4(), "job", b"x").fair(key, 2))
                .collect();
            assert_eq!(q.publish_events(1, &events, None).unwrap(), n);
        }
        sleep(60);
        q.maintain_persistence(sweep).unwrap();
    }
    wipe(&name);
    let next = open(&name, &store);
    group(&next, 1, "g", Default::default());
    next.maintain_persistence(false).unwrap();
    let read = ReadOptions {
        fair: true,
        ..Default::default()
    };
    let rows = next.consume_with(1, "g", 100, read).unwrap();
    let count = |key| {
        let mine = rows.iter().filter(|d| d.fair_key.as_deref() == Some(key));
        mine.count()
    };
    assert_eq!((rows.len(), count("고객-가"), count("고객-나")), (46, 40, 6));
    next.close().unwrap();
    q.close().unwrap();
}
