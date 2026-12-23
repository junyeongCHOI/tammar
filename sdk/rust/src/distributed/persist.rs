use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::cell::RefCell;
use std::collections::{hash_map::Entry, BTreeMap};
use std::hash::{BuildHasherDefault, Hasher};
use std::rc::Rc;

/// Object storage for saved jobs.
pub trait PersistenceStore: Send + Sync {
    /// Write a new object. The worker never reuses a key.
    fn put(&self, key: &str, body: &[u8]) -> Result<()>;
    /// Return None when the object is absent.
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>>;
    /// Every key under the prefix, sorted.
    fn list(&self, prefix: &str) -> Result<Vec<String>>;
    /// Succeed when the object is already gone.
    fn delete(&self, key: &str) -> Result<()>;
    /// Return an error if any key failed. A later sweep can retry the whole set.
    fn delete_many(&self, keys: &[String]) -> Result<()> {
        delete_individually(self, keys)
    }
}

#[derive(Default)]
pub struct MemoryPersistenceStore {
    pub objects: Mutex<BTreeMap<String, Vec<u8>>>,
}
impl PersistenceStore for MemoryPersistenceStore {
    fn put(&self, key: &str, body: &[u8]) -> Result<()> {
        self.objects
            .lock()
            .unwrap()
            .insert(key.into(), body.to_vec());
        Ok(())
    }
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.objects.lock().unwrap().get(key).cloned())
    }
    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let objects = self.objects.lock().unwrap();
        let keys = objects.range(prefix.to_string()..).map(|(k, _)| k);
        Ok(keys
            .take_while(|k| k.starts_with(prefix))
            .cloned()
            .collect())
    }
    fn delete(&self, key: &str) -> Result<()> {
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }
    fn delete_many(&self, keys: &[String]) -> Result<()> {
        let mut objects = self.objects.lock().unwrap();
        for key in keys {
            objects.remove(key);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RestoreResult {
    pub restored: usize,
    /// Jobs waiting for another subscription to finish the same event. Maintenance retries them.
    pub pending: usize,
}

const MIB: usize = 1 << 20;
const OBJECT_BYTES: usize = 8 * MIB;
const CACHE_BYTES: usize = 16 * MIB;
const MAGIC: &[u8] = b"TAMMAR-PERSIST/1\n";
// A signed object is this prefix, an HMAC-SHA256 of its key and content, and then the content.
const SIGNED: &[u8] = b"TAMMAR-PERSIST/2\n";
const PROGRESS: &str = "persist:restoring";
const NONE: u32 = u32::MAX;
const DAY: i64 = 86_400_000;
// Tests run a namespace's hook before each e:restore, e:pack, p:progress and p:lease. An error stands in for a failed call.
#[cfg(test)]
pub(super) type RestoreHook = Box<dyn FnMut(&str, &Value) -> Result<()> + Send>;
#[cfg(test)]
pub(super) static RESTORE_HOOKS: Mutex<Vec<(String, RestoreHook)>> = Mutex::new(Vec::new());
#[cfg(test)]
fn hook(name: &str, op: &str, p: &Value) -> Result<()> {
    let mut hooks = RESTORE_HOOKS.lock().unwrap();
    hooks
        .iter_mut()
        .find(|h| h.0 == name)
        .map_or(Ok(()), |h| (h.1)(op, p))
}

pub(super) struct Settings {
    store: Arc<dyn PersistenceStore>,
    age: i64,
    pub(super) interval: u64,
    sweep: i64,
    ttl: i64,
    secret: Option<Vec<u8>>,
}
impl Settings {
    fn mac(secret: &[u8], key: &str, content: &[u8]) -> Hmac<Sha256> {
        let mut h = Hmac::<Sha256>::new_from_slice(secret).unwrap();
        h.update(key.as_bytes());
        h.update(b"\0");
        h.update(content);
        h
    }
    fn seal(&self, key: &str, content: Vec<u8>) -> Vec<u8> {
        let Some(secret) = &self.secret else {
            return content;
        };
        let mac = Self::mac(secret, key, &content).finalize().into_bytes();
        [SIGNED, &mac[..], &content].concat()
    }
    // Without a secret, signed objects are read unverified, so workers can receive the secret one by one.
    fn open<'a>(&self, key: &str, data: &'a [u8]) -> Result<Object<'a>> {
        let signed = data
            .strip_prefix(SIGNED)
            .and_then(|rest| rest.split_at_checked(32));
        let content = signed.map_or(data, |(_, content)| content);
        if let Some(secret) = &self.secret {
            let valid = signed
                .is_some_and(|(mac, _)| Self::mac(secret, key, content).verify_slice(mac).is_ok());
            if !valid {
                return Err("Persistence object has no valid signature".into());
            }
        }
        decode(content)
    }
}
pub(super) struct Worker {
    pub(super) settings: Settings,
    shards: Mutex<BTreeMap<usize, Shard>>,
    pub(super) stopped: AtomicBool,
}
#[cfg(test)]
impl Worker {
    // Tests wait for the pass that runs when the queue opens.
    pub(super) fn opened(&self) {
        let start = Instant::now();
        while self.shards.lock().unwrap().is_empty() {
            assert!(start.elapsed().as_secs() < 10, "no pass ran at open");
            thread::sleep(Duration::from_millis(1));
        }
    }

    pub(super) fn make_renewal_due(&self, shard: usize) {
        let mut shards = self.shards.lock().unwrap();
        shards.get_mut(&shard).unwrap().renew_at = now();
    }

    pub(super) fn renewal_schedule(&self, shard: usize) -> (i64, i64) {
        let shards = self.shards.lock().unwrap();
        let shard = &shards[&shard];
        (shard.started, shard.renew_at)
    }
}
pub(super) fn worker(
    v: Option<&Value>,
    store: Option<Arc<dyn PersistenceStore>>,
    namespace: &str,
) -> Result<Option<Worker>> {
    if v.is_none() && store.is_none() {
        return Ok(None);
    }
    let empty = json!({});
    let v = v.unwrap_or(&empty);
    if !v.is_object() {
        return Err("Invalid persistence options".into());
    }
    let store: Arc<dyn PersistenceStore> = match (v.get("s3"), store) {
        (Some(_), Some(_)) => return Err("Choose one persistence store".into()),
        // URL parsing would fold a "." or ".." key segment.
        (Some(_), None) if matches!(namespace, "." | "..") => {
            return Err("S3 persistence needs another namespace".into())
        }
        (Some(s3), None) => Arc::new(s3::Store::open(s3)?),
        (None, Some(store)) => store,
        (None, None) => return Err("Expected a persistence store".into()),
    };
    let num = |k: &str, d: i64, min: i64, max: i64| -> Result<i64> {
        match v.get(k).map_or(Some(d), Value::as_i64) {
            Some(n) if (min..=max).contains(&n) => Ok(n),
            _ => Err(format!("Invalid persistence {k}").into()),
        }
    };
    let interval = num("intervalMs", 5000, 100, 3_600_000)?;
    let settings = Settings {
        store,
        age: num("ageMs", 60_000, 1, 7 * DAY)?,
        interval: interval as u64,
        sweep: num("sweepMs", 30_000, interval, DAY)?,
        ttl: 30_000.max(5 * interval),
        secret: match v.get("secret") {
            None => None,
            Some(Value::String(secret)) if secret.len() >= 32 => Some(secret.clone().into_bytes()),
            Some(_) => return Err("Expected a persistence secret of at least 32 bytes".into()),
        },
    };
    Ok(Some(Worker {
        settings,
        shards: Mutex::default(),
        stopped: AtomicBool::new(false),
    }))
}

// 64-bit fingerprints of ready-index members, mapped to the object that saved each one.
#[derive(Default)]
struct Fingerprint(u64);
impl Hasher for Fingerprint {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, _: &[u8]) {
        unreachable!()
    }
    fn write_u64(&mut self, n: u64) {
        self.0 = n
    }
}
type Table = HashMap<u64, u32, BuildHasherDefault<Fingerprint>>;
fn fingerprint(b: &[u8]) -> u64 {
    let mut h = 0xcbf29ce484222325u64;
    for &c in b {
        h = (h ^ c as u64).wrapping_mul(0x100000001b3);
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^ (h >> 33)
}
fn latin(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}
// Visit each member and keep the last member of each subscription prefix as its cursor.
fn walk<'a>(
    members: &'a [u8],
    cursors: &mut HashMap<String, String>,
    mut visit: impl FnMut(&'a [u8]),
) {
    let mut last: Option<(&[u8], &[u8])> = None;
    for m in members.split(|&c| c == b'\n').filter(|m| !m.is_empty()) {
        visit(m);
        let mut bars = m.iter().enumerate().filter(|p| *p.1 == b'|').map(|p| p.0);
        let base = match (bars.next(), bars.next()) {
            // Each fair key orders its own members, so it is part of their base.
            (Some(first), Some(_)) if m[first + 1] == b'2' => {
                let key = m.iter().position(|&c| c == 1);
                &m[..key.map_or(m.len(), |i| i + 1)]
            }
            (_, Some(second)) => &m[..=second],
            _ => m,
        };
        if let Some((b, prev)) = last.filter(|l| l.0 != base) {
            cursors.insert(latin(b), latin(prev));
        }
        last = Some((base, m));
    }
    if let Some((b, m)) = last {
        cursors.insert(latin(b), latin(m));
    }
}

struct Scan {
    after: Reply,
    members: Vec<u8>,
    lines: Vec<u8>,
    packs: Vec<Vec<u8>>,
    dues: Vec<(String, Option<i64>)>,
}
fn scan_reply(mut r: Vec<Reply>) -> Result<Scan> {
    let packs = rows(take(&mut r, 3))?
        .into_iter()
        .map(bytes)
        .collect::<Result<_>>()?;
    let flat = rows(take(&mut r, 4))?
        .into_iter()
        .map(bytes)
        .collect::<Result<Vec<_>>>()?;
    let mut dues = Vec::with_capacity(flat.len() / 2);
    for pair in flat.chunks(2) {
        let ts = pair.get(1).ok_or(INVALID)?;
        let at = if ts.is_empty() {
            None
        } else {
            Some(std::str::from_utf8(ts)?.parse()?)
        };
        dues.push((latin(&pair[0]), at));
    }
    Ok(Scan {
        after: take(&mut r, 0),
        members: bytes(take(&mut r, 1))?,
        lines: bytes(take(&mut r, 2))?,
        packs,
        dues,
    })
}

type Source = (String, String, String, Option<String>);

// One object under construction. Each body is fetched once, and a finished job's body is gone.
#[derive(Default)]
struct Draft {
    entries: Vec<String>,
    frames: Vec<String>,
    dues: Vec<(String, Option<i64>)>,
    bodies: Vec<Vec<u8>>,
    gids: Vec<String>,
    marks: Vec<u64>,
    cursors: HashMap<String, String>,
    sources: HashMap<String, usize>,
    index: HashMap<String, usize>,
    bytes: usize,
}
impl Draft {
    fn source(&mut self, gid: &str) -> usize {
        if let Some(&n) = self.sources.get(gid) {
            return n;
        }
        self.gids.push(gid.into());
        self.sources.insert(gid.into(), self.gids.len());
        self.gids.len()
    }
    fn add(
        &mut self,
        scan: &Scan,
        mut fetch: impl FnMut(&[String]) -> Result<Vec<Option<Vec<u8>>>>,
    ) -> Result<()> {
        self.dues.extend(scan.dues.iter().cloned());
        let text = std::str::from_utf8(&scan.lines)?;
        let mut wanted = Vec::new();
        let mut seen = HashSet::new();
        let mut lines = Vec::new();
        for row in text.split('\n').filter(|r| !r.is_empty()) {
            let (gid, rest) = row.split_once('|').ok_or(INVALID)?;
            let (key, head) = rest.split_once('|').ok_or(INVALID)?;
            if !self.index.contains_key(key) && seen.insert(key) {
                wanted.push(key.to_string());
            }
            lines.push((gid, key, head));
        }
        let mut frames = Vec::new();
        for pair in scan.packs.chunks(2) {
            let desc: Vec<&str> = std::str::from_utf8(&pair[0])?.splitn(8, '|').collect();
            if desc.len() != 8 || pair.len() != 2 {
                return Err(INVALID.into());
            }
            if !self.index.contains_key(desc[1]) && seen.insert(desc[1]) {
                wanted.push(desc[1].to_string());
            }
            frames.push((desc, &pair[1]));
        }
        for keys in wanted.chunks(1000) {
            let found = fetch(keys)?;
            if found.len() != keys.len() {
                return Err(INVALID.into());
            }
            for (key, body) in keys.iter().zip(found) {
                let n = body.map_or(0, |b| {
                    self.bytes += b.len();
                    self.bodies.push(b);
                    self.bodies.len()
                });
                self.index.insert(key.clone(), n);
            }
        }
        for (gid, key, head) in lines {
            let n = self.index[key];
            if n > 0 {
                let entry = format!("[{head},{n},{}]", self.source(gid));
                self.bytes += entry.len();
                self.entries.push(entry);
            }
        }
        // A frame keeps its raw IDs as one more body. Restore expands it.
        for (d, ids) in frames {
            let n = self.index[d[1]];
            if n > 0 {
                let s = self.source(d[0]);
                self.bodies.push(ids.clone());
                let frame = format!(
                    "[{n},{s},{},{},{},{},{},{},{}]",
                    self.bodies.len(),
                    d[3],
                    d[2],
                    d[4],
                    d[5],
                    d[6],
                    d[7]
                );
                self.bytes += ids.len() + frame.len();
                self.frames.push(frame);
            }
        }
        walk(&scan.members, &mut self.cursors, |m| {
            self.marks.push(fingerprint(m))
        });
        Ok(())
    }
}

fn encode(shard: usize, sources: &[Option<Source>], draft: &Draft) -> Vec<u8> {
    let sources: Vec<Value> = sources
        .iter()
        .map(|s| match s {
            Some((lane, name, row, f)) => json!([
                lane,
                name,
                row,
                f.as_deref().map_or(json!(false), |f| json!(f))
            ]),
            None => Value::Null,
        })
        .collect();
    let sizes: Vec<usize> = draft.bodies.iter().map(Vec::len).collect();
    let header = format!(
        "{{\"shard\":{shard},\"sources\":{},\"sizes\":{},\"entries\":[{}],\"frames\":[{}]}}",
        Value::Array(sources),
        json!(sizes),
        draft.entries.join(","),
        draft.frames.join(",")
    );
    let total: usize = sizes.iter().sum();
    let mut out = Vec::with_capacity(MAGIC.len() + 4 + header.len() + total);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&(header.len() as u32).to_be_bytes());
    out.extend_from_slice(header.as_bytes());
    for b in &draft.bodies {
        out.extend_from_slice(b);
    }
    out
}

struct Object<'a> {
    sources: Vec<Value>,
    entries: Vec<(Value, usize, usize)>,
    frames: Vec<Value>,
    bodies: Vec<&'a [u8]>,
}
fn decode(data: &[u8]) -> Result<Object<'_>> {
    let bad = || "Invalid persistence object";
    let rest = data.strip_prefix(MAGIC).ok_or_else(bad)?;
    let n = u32::from_be_bytes(rest.get(..4).ok_or_else(bad)?.try_into()?) as usize;
    let header: Value = serde_json::from_slice(rest.get(4..4 + n).ok_or_else(bad)?)?;
    let mut at = 4 + n;
    let mut bodies = Vec::new();
    for size in list(&header["sizes"])? {
        let end = at.checked_add(index(size)?).ok_or_else(bad)?;
        bodies.push(rest.get(at..end).ok_or_else(bad)?);
        at = end;
    }
    if at != rest.len() || !header["sources"].is_array() {
        return Err(bad().into());
    }
    let mut entries = Vec::new();
    for e in list(&header["entries"])? {
        entries.push((e[0].clone(), index(&e[1])?, index(&e[2])?));
    }
    Ok(Object {
        sources: list(&header["sources"])?.to_vec(),
        entries,
        frames: list(&header["frames"])?.to_vec(),
        bodies,
    })
}

struct Item {
    id: Uuid,
    kind: String,
    at: Option<i64>,
    ex: Option<i64>,
    payload: Bytes,
    targets: Vec<usize>,
    slot: Option<usize>,
}
type Lane = (String, Vec<String>, Vec<Item>);
// An object whose restored items are marked in the hash `index`.
#[derive(Clone, Copy)]
struct Page<'a> {
    index: &'a str,
    key: &'a str,
    size: usize,
    recovery: Option<&'a Recovery<'a>>,
}
struct Recovery<'a> {
    token: &'a str,
    // A bit for each restored slot of every object, or `+` for one that an earlier version finished.
    marks: RefCell<HashMap<&'a str, Vec<u8>>>,
}
impl Page<'_> {
    fn marked(&self, slot: usize, count: usize) -> bool {
        self.recovery.is_some_and(|r| {
            let marks = &r.marks.borrow()[self.key];
            (slot..slot + count).all(|i| marks.get(i / 8).is_some_and(|b| b >> (i % 8) & 1 == 1))
        })
    }
    fn mark(&self, key: &str, slot: usize, count: usize) {
        let Some(r) = self.recovery else { return };
        if let Some(marks) = r.marks.borrow_mut().get_mut(key).filter(|m| *m != b"+") {
            for i in slot..slot + count {
                marks[i / 8] |= 1 << (i % 8);
            }
        }
    }
}
// A lane's items and the one-based index of the subscription in its names.
fn target<'l>(lanes: &'l mut Vec<Lane>, lane: &str, name: &str) -> (&'l mut Vec<Item>, usize) {
    let i = lanes.iter().position(|l| l.0 == lane).unwrap_or_else(|| {
        lanes.push((lane.into(), Vec::new(), Vec::new()));
        lanes.len() - 1
    });
    let l = &mut lanes[i];
    (&mut l.2, position(&mut l.1, name))
}
fn position(names: &mut Vec<String>, name: &str) -> usize {
    let found = names.iter().position(|n| n == name);
    1 + found.unwrap_or_else(|| {
        names.push(name.into());
        names.len() - 1
    })
}
// The unread suffix of one subscription's packet, still packed.
struct Pack<'a> {
    lane: String,
    name: String,
    body: usize,
    raw: &'a [u8],
    parts: Rc<Vec<Bytes>>,
    first: usize,
    ids: Vec<Uuid>,
    at: Option<i64>,
    ex: Option<i64>,
    kind: String,
    slot: usize,
}
struct Items<'a> {
    lanes: Vec<Lane>,
    packs: Vec<Pack<'a>>,
    size: usize,
}
// Decode a saved object into items per lane and packed frames. Fails when any part is damaged.
fn object_items<'a>(o: &Object<'a>) -> Result<Items<'a>> {
    let mut codec = codec::Codec::new()?;
    let mut frames = HashMap::new();
    // Each frame body is decoded once.
    let mut unpack =
        |codec: &mut codec::Codec, body: usize, raw: &[u8]| -> Result<Rc<Vec<Bytes>>> {
            Ok(match frames.entry(body) {
                Entry::Occupied(e) => Rc::clone(e.get()),
                Entry::Vacant(e) => Rc::clone(e.insert(Rc::new(codec.unpack(raw.to_vec())?))),
            })
        };
    let mut lanes: Vec<Lane> = Vec::new();
    for (slot, (h, body, source)) in o.entries.iter().enumerate() {
        let id: Uuid = text(&h[0])?.parse()?;
        let src = o.sources.get(source.wrapping_sub(1)).ok_or(INVALID)?;
        let (Some(lane), Some(name), Some(kind)) =
            (src[0].as_str(), src[1].as_str(), h[1].as_str())
        else {
            continue;
        };
        let raw = *o.bodies.get(body.wrapping_sub(1)).ok_or(INVALID)?;
        let payload = if let Some(pos) = h[9].as_u64() {
            unpack(&mut codec, *body, raw)?
                .get(pos as usize)
                .ok_or(INVALID)?
                .clone()
        } else if h[8] == true {
            codec.decode(raw.to_vec(), true, false)?
        } else {
            Bytes::copy_from_slice(raw)
        };
        let (items, target) = target(&mut lanes, lane, name);
        items.push(Item {
            id,
            kind: kind.into(),
            at: h[2].as_i64(),
            ex: h[3].as_i64(),
            payload,
            targets: vec![target],
            slot: Some(slot),
        });
    }
    // Frames are [body, source, ids, width, first, at, ex, enc, kind]. Slots follow the entries.
    let bad = || "Invalid persistence object";
    let (mut packs, mut slot) = (Vec::new(), o.entries.len());
    for f in &o.frames {
        let body = index(&f[0])?;
        let raw = *o.bodies.get(body.wrapping_sub(1)).ok_or_else(bad)?;
        let ids = *o
            .bodies
            .get(index(&f[2])?.wrapping_sub(1))
            .ok_or_else(bad)?;
        let (w, first, kind) = (index(&f[3])?, index(&f[4])?, f[8].as_str().ok_or_else(bad)?);
        if !(w == 16 || w == 36) || ids.is_empty() || ids.len() % w != 0 {
            return Err(bad().into());
        }
        let parts = unpack(&mut codec, body, raw)?;
        if first.checked_add(ids.len() / w) != Some(parts.len()) {
            return Err(bad().into());
        }
        let ids = ids
            .chunks(w)
            .map(|id| match w {
                16 => Ok(Uuid::from_slice(id)?),
                _ => Ok(std::str::from_utf8(id)?.parse()?),
            })
            .collect::<Result<Vec<Uuid>>>()?;
        let n = ids.len();
        let src = o
            .sources
            .get(index(&f[1])?.wrapping_sub(1))
            .ok_or(INVALID)?;
        if let (Some(lane), Some(name)) = (src[0].as_str(), src[1].as_str()) {
            packs.push(Pack {
                lane: lane.into(),
                name: name.into(),
                body,
                raw,
                parts,
                first,
                ids,
                at: f[5].as_i64(),
                ex: f[6].as_i64(),
                kind: kind.into(),
                slot,
            });
        }
        slot += n;
    }
    Ok(Items {
        lanes,
        packs,
        size: slot,
    })
}

// Every saved copy of a packet, by its last ID. The object holding the longest suffix restores it
// for every subscription and marks each copy, so no other object restores it again.
struct Planned {
    object: String,
    first: usize,
    // No object restores it again.
    finished: bool,
    targets: Vec<(String, usize)>,
    // Name, object, slot and first position of each copy.
    copies: Vec<(String, String, usize, usize)>,
}
// The audience of each separately saved job of a lane. Its first restore takes every waiting subscription.
struct Jobs {
    names: Vec<String>,
    saved: HashMap<Uuid, u32>,
    audiences: Vec<Audience>,
}
// The subscriptions that saved a job. Jobs with the same subscriptions share one.
#[derive(Default)]
struct Audience {
    names: Vec<usize>,
    waiting: Vec<usize>,
    next: HashMap<(usize, bool), u32>,
}
impl Default for Jobs {
    fn default() -> Self {
        Self {
            names: Vec::new(),
            saved: HashMap::new(),
            audiences: vec![Audience::default()],
        }
    }
}
impl Jobs {
    fn join(&mut self, id: Uuid, name: usize, finished: bool) {
        let at = self.saved.entry(id).or_default();
        let size = self.audiences.len() as u32;
        let audience = &mut self.audiences[*at as usize];
        if audience.names.contains(&name) {
            return;
        }
        *at = *audience.next.entry((name, finished)).or_insert(size);
        if *at == size {
            let mut grown = Audience {
                names: audience.names.clone(),
                waiting: audience.waiting.clone(),
                next: HashMap::new(),
            };
            grown.names.push(name);
            if !finished {
                grown.waiting.push(name);
            }
            self.audiences.push(grown);
        }
    }
    fn waiting(&self, id: &Uuid) -> &[usize] {
        let at = self.saved.get(id).copied().unwrap_or_default();
        &self.audiences[at as usize].waiting
    }
    fn take(&mut self, id: &Uuid) -> Vec<usize> {
        let waiting = self.waiting(id).to_vec();
        self.saved.remove(id);
        waiting
    }
}
#[derive(Default)]
struct Plan {
    packets: HashMap<Uuid, Planned>,
    sizes: HashMap<String, usize>,
    jobs: HashMap<String, Jobs>,
}
impl Plan {
    // With finished, an earlier version already restored everything in the object.
    fn add(&mut self, key: &str, items: &Items, finished: bool) {
        self.sizes.insert(key.into(), items.size);
        for (lane, names, list) in &items.lanes {
            let jobs = self.jobs.entry(lane.clone()).or_default();
            let names: Vec<_> = names.iter().map(|n| position(&mut jobs.names, n)).collect();
            for item in list {
                for target in &item.targets {
                    jobs.join(item.id, names[target - 1], finished);
                }
            }
        }
        for p in &items.packs {
            if finished {
                let jobs = self.jobs.entry(p.lane.clone()).or_default();
                let name = position(&mut jobs.names, &p.name);
                p.ids.iter().for_each(|&id| jobs.join(id, name, true));
            }
            let last = *p.ids.last().unwrap();
            let packet = self.packets.entry(last).or_insert_with(|| Planned {
                object: key.into(),
                first: p.first,
                finished,
                targets: Vec::new(),
                copies: Vec::new(),
            });
            if !packet.finished && p.first < packet.first {
                packet.object = key.into();
                packet.first = p.first;
            }
            match packet.targets.iter_mut().find(|t| t.0 == p.name) {
                Some(t) => t.1 = t.1.min(p.first),
                None => packet.targets.push((p.name.clone(), p.first)),
            }
            packet
                .copies
                .push((p.name.clone(), key.into(), p.slot, p.first));
        }
    }
}
// A run of packet positions for the subscriptions that have not read it, with the saved slots it covers.
struct Segment<'p, 'a> {
    pack: &'p Pack<'a>,
    from: usize,
    to: usize,
    // The first slot of this object's copy.
    slot: usize,
    names: Vec<String>,
    marks: Vec<(&'p str, usize, usize)>,
}

fn time(v: Option<i64>) -> Value {
    v.map_or(json!(false), Value::from)
}
// Items of one subscription in an archive page, and the page's record count.
fn page_items(wire: &[u8], lane: &str, name: &str) -> Result<(Vec<Item>, usize)> {
    let archive = archive::read(wire)?;
    let records = list(&archive.value["records"])?;
    let mut items = Vec::new();
    for (slot, r) in records.iter().enumerate() {
        let src = if r["source"].is_object() {
            &r["source"]
        } else {
            &archive.value["source"]
        };
        let m = &r["metadata"];
        if src["kind"] == "group" && src["queue"] == lane && src["group"] == name {
            if let Some(kind) = m["type"].as_str() {
                items.push(Item {
                    id: text(&r["id"])?.parse()?,
                    kind: kind.into(),
                    at: m["scheduledAt"].as_i64(),
                    ex: m["expiresAt"].as_i64(),
                    payload: archive.bytes(&r["payload"])?,
                    targets: vec![1],
                    slot: Some(slot),
                });
            }
        }
    }
    Ok((items, records.len()))
}

// Save ready jobs older than the age limit for one logical shard.
#[derive(Default)]
struct Shard {
    shard: usize,
    token: String,
    prefix: String,
    held: bool,
    epoch: String,
    started: i64,
    seq: u32,
    table: Table,
    objects: BTreeMap<u32, String>,
    cursors: HashMap<String, String>,
    // When each subscription's next member turns old. Discovery finds the rest at least once per age.
    dues: HashMap<String, i64>,
    discover: i64,
    sources: HashMap<String, Option<Source>>,
    names: Option<HashMap<String, (String, String)>>,
    next_sweep: i64,
    cleanups: u8,
    orphaned: bool,
    recovery: Option<Vec<String>>,
    renew_at: i64,
}
impl Shard {
    fn new(namespace: &str, shard: usize) -> Self {
        Self {
            shard,
            token: Uuid::new_v4().to_string(),
            prefix: format!("{namespace}/{shard}/"),
            ..Default::default()
        }
    }
    fn run(&self, q: &DistributedQueue, op: &str, p: Value) -> Result<Reply> {
        q.node(self.shard)?.call(op, p, &[])
    }
    fn progress(&self, q: &DistributedQueue, p: Value) -> Result<Reply> {
        #[cfg(test)]
        hook(&q.0.t.name, "p:progress", &p)?;
        q.node(self.shard)?
            .execute("p:progress", p, &[], &[PROGRESS])
    }
    fn step(
        &mut self,
        q: &DistributedQueue,
        s: &Settings,
        sweep: bool,
        notes: &mut Vec<String>,
    ) -> Result<()> {
        if !self.held && !self.acquire(q, s)? {
            return Ok(());
        }
        let result = self.work(q, s, sweep, notes);
        if result.is_err() {
            self.discover = 0;
        }
        result
    }
    // A tick that finds nothing due sends no command. Renew the lease before it lapses.
    fn renew(&mut self, q: &DistributedQueue, s: &Settings, force: bool) -> Result<bool> {
        if !self.held || self.recovery.is_some() || !force && now() < self.renew_at {
            return Ok(true);
        }
        let (granted, marker) = self.lease(q, s, json!({"held":true}), &[])?;
        if granted && marker.as_deref() == Some(self.epoch.as_str()) {
            self.renew_at = now() + s.ttl / 3;
        } else {
            self.reset();
        }
        Ok(self.held)
    }
    fn work(
        &mut self,
        q: &DistributedQueue,
        s: &Settings,
        sweep: bool,
        notes: &mut Vec<String>,
    ) -> Result<()> {
        if !self.renew(q, s, false)? {
            return Ok(());
        }
        let now = now();
        if self.recovery.is_some() {
            self.recover(q, s, notes)
        } else if sweep || now >= self.next_sweep {
            self.sweep(q, s)
        } else if now >= self.discover {
            self.scan(q, s)
        } else {
            self.probe(q, s)
        }
    }
    fn release(&mut self, q: &DistributedQueue) -> Result<()> {
        if !self.held {
            return Ok(());
        }
        self.reset();
        self.run(q, "p:lease", json!({"token":self.token,"release":true}))?;
        Ok(())
    }
    fn reset(&mut self) {
        self.held = false;
        self.epoch.clear();
        self.table = Table::default();
        self.objects.clear();
        self.cursors.clear();
        self.dues.clear();
        self.discover = 0;
        self.sources.clear();
        self.names = None;
        self.recovery = None;
    }
    fn lease(
        &self,
        q: &DistributedQueue,
        s: &Settings,
        mut p: Value,
        marks: &[&[u8]],
    ) -> Result<(bool, Option<String>)> {
        p["token"] = json!(self.token);
        p["ttl"] = json!(s.ttl);
        #[cfg(test)]
        hook(&q.0.t.name, "p:lease", &p)?;
        let reply = q
            .node(self.shard)?
            .execute("p:lease", p, marks, &[PROGRESS])?;
        let mut r = rows(reply)?;
        let granted = matches!(r.first(), Some(Reply::Int(1)));
        let marker = match take(&mut r, 1) {
            Reply::BulkString(b) => Some(String::from_utf8(b)?),
            _ => None,
        };
        Ok((granted, marker))
    }
    fn acquire(&mut self, q: &DistributedQueue, s: &Settings) -> Result<bool> {
        let (granted, marker) = self.lease(q, s, json!({}), &[])?;
        if !granted {
            return Ok(false);
        }
        // A missing marker with saved objects means the shard lost its data.
        if marker.is_none() {
            let keys = s.store.list(&self.prefix)?;
            if !keys.is_empty() {
                self.held = true;
                self.recovery = Some(keys);
                return Ok(true);
            }
        }
        self.begin(q, s, marker, None)
    }
    // With marks, this ends a recovery. The shard must still hold everything that was restored.
    fn begin(
        &mut self,
        q: &DistributedQueue,
        s: &Settings,
        expect: Option<String>,
        marks: Option<&HashMap<&str, Vec<u8>>>,
    ) -> Result<bool> {
        let r = Uuid::new_v4();
        let r = r.as_bytes();
        let epoch = format!(
            "{:0>9}{:02x}{:02x}{:02x}",
            base36(now() as u64),
            r[0],
            r[1],
            r[2]
        );
        let (fields, maps): (Vec<&str>, Vec<&[u8]>) = marks
            .into_iter()
            .flatten()
            .map(|(key, map)| (*key, map.as_slice()))
            .unzip();
        let expected = expect.as_deref().map_or(json!(false), |m| json!(m));
        let p = json!({"held":true,"epoch":epoch,"expect":expected,"fields":fields});
        let (granted, marker) = self.lease(q, s, p, &maps)?;
        if !granted || marker.as_deref() != Some(epoch.as_str()) {
            return Ok(false);
        }
        self.held = true;
        self.epoch = epoch;
        self.started = now();
        self.seq = 0;
        self.renew_at = self.started + s.ttl / 3;
        // Older epochs stay until this one has saved everything old enough.
        self.cleanups = if expect.is_some() || marks.is_some() {
            2
        } else {
            0
        };
        self.next_sweep = self.started + s.sweep;
        Ok(true)
    }
    fn recover(
        &mut self,
        q: &DistributedQueue,
        s: &Settings,
        notes: &mut Vec<String>,
    ) -> Result<()> {
        let keys = self.recovery.clone().unwrap_or_default();
        let mut ensured = HashSet::new();
        // A job's subscriptions can be saved in different objects. Find every copy before restoring any.
        let mut plan = Plan::default();
        let (mut packed, mut separate) = (Vec::new(), Vec::new());
        // Restoring reads an object again, unless all of them fit in memory.
        let (mut cached, mut size) = (HashMap::new(), 0);
        let states = rows(self.progress(q, json!({"fields":keys}))?)?;
        let states: Vec<_> = states.into_iter().map(bytes).collect::<Result<_>>()?;
        let mut marks: HashMap<_, _> = keys.iter().map(String::as_str).zip(states).collect();
        // Only an earlier version finishes one object before the others. Plan what it restored first.
        let (mut order, left): (Vec<_>, Vec<_>) = keys
            .iter()
            .map(|key| (key.as_str(), marks[key.as_str()] == b"+"))
            .partition(|(_, finished)| *finished);
        if left.is_empty() {
            order.clear();
        }
        for (key, finished) in order.into_iter().chain(left) {
            if !self.lease(q, s, json!({"held":true}), &[])?.0 {
                self.reset();
                return Ok(());
            }
            let Some(data) = s.store.get(key)? else {
                continue;
            };
            let (o, items) = match s
                .open(key, &data)
                .and_then(|o| object_items(&o).map(|i| (o, i)))
            {
                Ok(object) => object,
                // Retrying cannot repair a damaged object. Report it and restore the rest.
                Err(e) => {
                    notes.push(format!("Skipped damaged persistence object {key}: {e}"));
                    continue;
                }
            };
            plan.add(key, &items, finished);
            if finished {
                continue;
            }
            let map = marks.get_mut(key).unwrap();
            map.resize(map.len().max(2).max(items.size.div_ceil(8)), 0);
            // A planned job can reach subscriptions listed only in a later object.
            q.ensure_subscriptions(&o.sources, &mut ensured)?;
            if !items.packs.is_empty() {
                packed.push(key);
            }
            if !items.lanes.is_empty() {
                separate.push(key);
            }
            size += data.len();
            if size <= CACHE_BYTES {
                cached.insert(key, data);
            } else {
                cached.clear();
            }
        }
        let token = self.token.clone();
        let recovery = Recovery {
            token: &token,
            marks: RefCell::new(marks),
        };
        let packed = packed.into_iter().map(|key| (key, true));
        for (key, packs) in packed.chain(separate.into_iter().map(|key| (key, false))) {
            if !self.lease(q, s, json!({"held":true}), &[])?.0 {
                self.reset();
                return Ok(());
            }
            let read;
            let data = match cached.get(key) {
                Some(data) => data,
                None => match s.store.get(key)? {
                    Some(data) => {
                        read = data;
                        &read
                    }
                    // Its jobs were planned from this object. Without it, their other copies need a new plan.
                    None => {
                        self.reset();
                        return Ok(());
                    }
                },
            };
            let items = object_items(&s.open(key, data)?)?;
            let page = Page {
                index: PROGRESS,
                key,
                size: items.size,
                recovery: Some(&recovery),
            };
            if packs {
                q.restore_packs(self.shard, page, &items.packs, &mut plan)?;
            } else {
                q.restore_jobs(self.shard, page, items.lanes, &mut plan)?;
            }
        }
        // Finish every object at once. A job can have copies in several, and each still needs the mark of the one restored.
        self.recovery = None;
        if !self.begin(q, s, None, Some(&recovery.marks.borrow()))? {
            self.reset();
        }
        Ok(())
    }
    fn schedule(&mut self, s: &Settings, dues: Vec<(String, Option<i64>)>) {
        for (base, at) in dues {
            match at {
                Some(at) => self.dues.insert(base, at + s.age),
                None => self.dues.remove(&base),
            };
        }
    }
    // None means the shard has another holder or epoch.
    fn scan_call(
        &mut self,
        q: &DistributedQueue,
        s: &Settings,
        params: Value,
    ) -> Result<Option<Scan>> {
        let mut p = json!({"token":self.token,"epoch":self.epoch,"age":s.age,"ttl":s.ttl});
        if let (Some(p), Value::Object(m)) = (p.as_object_mut(), params) {
            p.extend(m);
        }
        let r = rows(self.run(q, "p:scan", p)?)?;
        if matches!(r.first(), Some(Reply::Int(-1))) {
            self.reset();
            return Ok(None);
        }
        self.renew_at = now() + s.ttl / 3;
        scan_reply(r).map(Some)
    }
    fn page(
        &mut self,
        q: &DistributedQueue,
        s: &Settings,
        params: Value,
        draft: &mut Draft,
    ) -> Result<Option<Reply>> {
        let budget = OBJECT_BYTES.saturating_sub(draft.bytes).max(1);
        let mut p = json!({"entries":1024,"bytes":budget});
        if let (Some(p), Value::Object(m)) = (p.as_object_mut(), params) {
            p.extend(m);
        }
        let Some(scan) = self.scan_call(q, s, p)? else {
            return Ok(None);
        };
        draft.add(&scan, |keys| {
            rows(self.run(q, "p:bodies", json!({"keys":keys}))?)?
                .into_iter()
                .map(|b| match b {
                    Reply::BulkString(b) => Ok(Some(b)),
                    Reply::Nil => Ok(None),
                    _ => Err(INVALID.into()),
                })
                .collect()
        })?;
        Ok(Some(scan.after))
    }
    // Read only the subscriptions whose next member has turned old.
    fn probe(&mut self, q: &DistributedQueue, s: &Settings) -> Result<()> {
        let now = now();
        let bases: Vec<String> = self
            .dues
            .iter()
            .filter(|d| *d.1 <= now)
            .map(|d| d.0.clone())
            .collect();
        let mut draft = Draft::default();
        let mut i = 0;
        while i < bases.len() {
            let batch: Vec<Value> = bases[i..bases.len().min(i + 256)]
                .iter()
                .map(|b| {
                    json!([
                        b,
                        draft
                            .cursors
                            .get(b)
                            .or(self.cursors.get(b))
                            .map_or(json!(false), |c| json!(c))
                    ])
                })
                .collect();
            let Some(done) = self.page(
                q,
                s,
                json!({"bases":batch,"read":true,"limit":4096}),
                &mut draft,
            )?
            else {
                return Ok(());
            };
            i += number(done)?;
            if draft.bytes >= OBJECT_BYTES {
                self.flush(q, s, std::mem::take(&mut draft), None)?;
            }
        }
        self.flush(q, s, draft, None)
    }
    // Visit every subscription with ready jobs and save members that became old since its cursor.
    fn scan(&mut self, q: &DistributedQueue, s: &Settings) -> Result<()> {
        let started = now();
        let mut sorted: Vec<String> = self.cursors.keys().cloned().collect();
        sorted.sort_unstable();
        let (mut from, mut at) = (String::new(), 0);
        let mut draft = Draft::default();
        loop {
            let stop = sorted.len().min(at + 512);
            let cursors: serde_json::Map<String, Value> = sorted[at..stop]
                .iter()
                .filter_map(|b| Some((b.clone(), json!(self.cursors.get(b)?))))
                .collect();
            let mut p =
                json!({"from":from,"cursors":cursors,"read":true,"limit":4096,"steps":1024});
            if stop < sorted.len() {
                p["upto"] = json!(sorted[stop - 1]);
            }
            let Some(after) = self.page(q, s, p, &mut draft)? else {
                return Ok(());
            };
            if draft.bytes >= OBJECT_BYTES {
                self.flush(q, s, std::mem::take(&mut draft), None)?;
            }
            let Reply::BulkString(after) = after else {
                break;
            };
            let after = String::from_utf8(after)?;
            // No progress means every base up to the window's end is empty. Move the window.
            if after == from {
                at = stop;
                continue;
            }
            from = after;
            let key = if from.ends_with('~') {
                &from[..]
            } else {
                base(&from).unwrap_or(&from)
            };
            while at < sorted.len() && sorted[at].as_str() < key {
                at += 1;
            }
        }
        self.flush(q, s, draft, None)?;
        self.discover = started + s.age;
        Ok(())
    }
    // Write one object, then record its members. A failed write leaves cursors and dues unchanged.
    fn flush(
        &mut self,
        q: &DistributedQueue,
        s: &Settings,
        draft: Draft,
        other: Option<(&mut Table, &mut HashSet<u32>)>,
    ) -> Result<()> {
        let mut n = NONE;
        if !draft.entries.is_empty() || !draft.frames.is_empty() {
            let sources = self.resolve(q, &draft.gids)?;
            self.seq += 1;
            let key = format!("{}{}/{:010}", self.prefix, self.epoch, self.seq);
            if let Err(e) = s
                .store
                .put(&key, &s.seal(&key, encode(self.shard, &sources, &draft)))
            {
                self.orphaned = true;
                return Err(e);
            }
            n = self.seq;
            self.objects.insert(n, key);
        }
        if let Some((table, live)) = other {
            if n != NONE {
                live.insert(n);
            }
            table.extend(draft.marks.iter().map(|&m| (m, n)));
            return Ok(());
        }
        self.table.extend(draft.marks.iter().map(|&m| (m, n)));
        self.cursors.extend(draft.cursors);
        self.schedule(s, draft.dues);
        Ok(())
    }
    fn resolve(&mut self, q: &DistributedQueue, gids: &[String]) -> Result<Vec<Option<Source>>> {
        let missing: Vec<&String> = gids
            .iter()
            .filter(|g| !self.sources.contains_key(*g))
            .collect();
        if !missing.is_empty() {
            let found = rows(self.run(q, "p:sources", json!({"gids":missing}))?)?;
            if found.len() != missing.len() {
                return Err(INVALID.into());
            }
            for (gid, row) in missing.into_iter().zip(found) {
                let mut row = rows(row)?;
                let text = |v: Reply| -> Result<Option<String>> {
                    Ok(match v {
                        Reply::BulkString(b) => Some(String::from_utf8(b)?),
                        _ => None,
                    })
                };
                let (raw, filters) = (text(take(&mut row, 0))?, text(take(&mut row, 1))?);
                let v: Value = raw
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()?
                    .unwrap_or_default();
                let mut lane = v["lane"].as_str().map(String::from);
                if raw.is_some() && lane.is_none() {
                    if !self.names.as_ref().is_some_and(|n| n.contains_key(gid)) {
                        self.load_names(q)?;
                    }
                    lane = self
                        .names
                        .as_ref()
                        .and_then(|n| n.get(gid))
                        .map(|n| n.0.clone());
                }
                let source = match (raw, lane, v["name"].as_str()) {
                    (Some(raw), Some(lane), Some(name)) if !name.is_empty() => {
                        Some((lane, name.into(), raw, filters))
                    }
                    _ => None,
                };
                self.sources.insert(gid.clone(), source);
            }
        }
        Ok(gids.iter().map(|g| self.sources[g].clone()).collect())
    }
    // Subscriptions created before lanes were stored in their rows.
    fn load_names(&mut self, q: &DistributedQueue) -> Result<()> {
        let mut names = HashMap::new();
        let mut cursor = "0".to_string();
        loop {
            let mut r = rows(self.run(q, "p:names", json!({"cursor":cursor}))?)?;
            cursor = String::from_utf8(bytes(take(&mut r, 0))?)?;
            let flat = rows(take(&mut r, 1))?
                .into_iter()
                .map(bytes)
                .collect::<Result<Vec<_>>>()?;
            for pair in flat.chunks(2) {
                let field = latin(&pair[0]);
                if let (Some((lane, name)), Some(gid)) =
                    (field.get(2..).and_then(|f| f.split_once(':')), pair.get(1))
                {
                    names.insert(latin(gid), (lane.into(), name.into()));
                }
            }
            if cursor == "0" {
                break;
            }
        }
        self.names = Some(names);
        Ok(())
    }
    // Reconcile every old member: save stragglers, then delete objects with no live member.
    fn sweep(&mut self, q: &DistributedQueue, s: &Settings) -> Result<()> {
        let started = now();
        let mut table = Table::default();
        let mut cursors = HashMap::new();
        let mut live = HashSet::new();
        let mut stray: Vec<String> = Vec::new();
        let mut from = String::new();
        let mut draft = Draft::default();
        loop {
            let p = json!({"from":from,"limit":8192,"steps":2048,"entries":1});
            let Some(scan) = self.scan_call(q, s, p)? else {
                return Ok(());
            };
            self.schedule(s, scan.dues);
            walk(&scan.members, &mut cursors, |m| {
                let h = fingerprint(m);
                match self.table.get(&h) {
                    Some(&n) => {
                        table.insert(h, n);
                        live.insert(n);
                    }
                    None => stray.push(latin(m)),
                }
            });
            let more = matches!(scan.after, Reply::BulkString(_));
            if stray.len() >= 1024 || !more {
                // Strays share objects up to the size limit.
                while !stray.is_empty() {
                    let read = draft.marks.len();
                    let p = json!({"members":&stray[..stray.len().min(4096)]});
                    if self.page(q, s, p, &mut draft)?.is_none() {
                        return Ok(());
                    }
                    stray.drain(..(draft.marks.len() - read).min(stray.len()));
                    if draft.bytes >= OBJECT_BYTES {
                        let full = std::mem::take(&mut draft);
                        self.flush(q, s, full, Some((&mut table, &mut live)))?;
                    }
                }
            }
            match scan.after {
                Reply::BulkString(b) => from = String::from_utf8(b)?,
                _ => break,
            }
        }
        self.flush(q, s, draft, Some((&mut table, &mut live)))?;
        self.table = table;
        self.cursors = cursors;
        self.discover = started + s.age;
        let now = now();
        self.next_sweep = now + s.sweep.max(10 * (now - started));
        // A dead object stays listed until its delete succeeds, so a later sweep retries it.
        let (dead, keys): (Vec<u32>, Vec<String>) = self
            .objects
            .iter()
            .filter(|(n, _)| !live.contains(*n))
            .map(|(&n, k)| (n, k.clone()))
            .unzip();
        if !keys.is_empty() {
            // This sweep may have moved their jobs to newer objects. A recovery that began meanwhile does not know those.
            if !self.renew(q, s, true)? {
                return Ok(());
            }
            s.store.delete_many(&keys)?;
        }
        for n in dead {
            self.objects.remove(&n);
        }
        let aged = self.cleanups > 0 && started >= self.started + s.age;
        if aged || self.orphaned {
            // Keys listed while this epoch still holds the marker cannot belong to a later epoch.
            let keys = s.store.list(&self.prefix)?;
            if !self.renew(q, s, true)? {
                return Ok(());
            }
            let mine: HashSet<&String> = self.objects.values().collect();
            let own = format!("{}{}/", self.prefix, self.epoch);
            // Older epochs go only after this one has saved every job they hold.
            let stale: Vec<String> = keys
                .into_iter()
                .filter(|k| !mine.contains(k) && (aged || k.starts_with(&own)))
                .collect();
            if !stale.is_empty() {
                s.store.delete_many(&stale)?;
            }
            self.orphaned = false;
            if aged {
                self.cleanups -= 1;
                if self.cleanups == 0 {
                    self.progress(q, json!({"clear":true,"epoch":self.epoch}))?;
                }
            }
        }
        self.sources.clear();
        self.names = None;
        Ok(())
    }
}
// Delete 16 keys at a time in parallel.
pub(super) fn delete_individually<S: PersistenceStore + ?Sized>(
    store: &S,
    keys: &[String],
) -> Result<()> {
    for chunk in keys.chunks(16) {
        if let [key] = chunk {
            store.delete(key)?;
            continue;
        }
        let done: Vec<Result<()>> = thread::scope(|t| {
            let jobs: Vec<_> = chunk.iter().map(|k| t.spawn(|| store.delete(k))).collect();
            let failed = |_| Err("Persistence delete panicked".into());
            jobs.into_iter()
                .map(|j| j.join().unwrap_or_else(failed))
                .collect()
        });
        done.into_iter().collect::<Result<()>>()?;
    }
    Ok(())
}
fn base(member: &str) -> Option<&str> {
    let (gid, rest) = member.split_once('|')?;
    let class = rest.as_bytes().first()?;
    let valid = !gid.is_empty()
        && gid.bytes().all(|c| c.is_ascii_digit())
        && rest.as_bytes().get(1) == Some(&b'|');
    match class {
        b'0' | b'1' | b'3' if valid => Some(&member[..gid.len() + 3]),
        b'2' if valid => member.find('\x01').map(|i| &member[..=i]),
        _ => None,
    }
}
fn base36(mut n: u64) -> String {
    let mut s = Vec::new();
    loop {
        s.push(b"0123456789abcdefghijklmnopqrstuvwxyz"[(n % 36) as usize]);
        n /= 36;
        if n == 0 {
            break;
        }
    }
    s.reverse();
    String::from_utf8(s).unwrap()
}

impl DistributedQueue {
    /// Run one persistence pass now. A sweep also deletes objects whose jobs are gone.
    pub fn maintain_persistence(&self, sweep: bool) -> Result<()> {
        self.check()?;
        self.persist_pass(sweep)
    }
    /// Restore the jobs that the subscription's archive policy saved while it was paused.
    pub fn restore_consumer_group(&self, lane: i64, name: &str) -> Result<RestoreResult> {
        self.check()?;
        check_name(name)?;
        let sink = self.0.sink.clone().filter(|s| s.readable());
        let sink = sink.ok_or("Restoring requires an archive sink that reads pages")?;
        let mut total = RestoreResult::default();
        for i in 0..self.n() {
            let r = self.restore_pages(&*sink, i, &lane.to_string(), name, true)?;
            total.restored += r.restored;
            total.pending += r.pending;
        }
        Ok(total)
    }
    /// With restore, jobs archived during the pause return ahead of the jobs still waiting.
    /// Without it, they stay only in the archive.
    pub fn resume_consumer_group(&self, lane: i64, name: &str, restore: bool) -> Result<()> {
        self.call(
            "resumeConsumerGroup",
            json!([lane.to_string(), name, {"restore":restore}]),
        )?;
        Ok(())
    }
    pub(super) fn resumed(&self, lane: i64, name: &str, restore: bool) -> Result<()> {
        if restore {
            return self.restore_consumer_group(lane, name).map(drop);
        }
        self.forget_pages(lane, name)
    }
    /// Drop the receipts of archived pages. The pages stay in the archive.
    pub(super) fn forget_pages(&self, lane: i64, name: &str) -> Result<()> {
        let id = format!("p:{lane}:{name}");
        for i in 0..self.n() {
            self.pages(i, &id, json!({"id":id,"forget":true}))?;
        }
        Ok(())
    }
    /// One pass over the assigned shards. Passes never overlap.
    pub(super) fn persist_pass(&self, sweep: bool) -> Result<()> {
        let w = self
            .0
            .persist
            .as_ref()
            .ok_or("Persistence is not configured")?;
        let mut notes = Vec::new();
        let result = self.persist_shards(w, sweep, &mut notes);
        // Report outside the lock, so a handler may call back into the queue.
        for note in notes {
            self.report(&*Box::<dyn std::error::Error + Send + Sync>::from(note));
        }
        result
    }
    fn persist_shards(&self, w: &Worker, sweep: bool, notes: &mut Vec<String>) -> Result<()> {
        let mut shards = w.shards.lock().unwrap_or_else(|e| {
            let mut shards = e.into_inner();
            shards.values_mut().for_each(Shard::reset);
            shards
        });
        let assigned: Vec<usize> = if w.stopped.load(Ordering::Acquire) {
            vec![]
        } else {
            self.assigned_shards()?
                .into_iter()
                .map(usize::from)
                .collect()
        };
        let mut first = None;
        let gone: Vec<usize> = shards
            .keys()
            .filter(|i| !assigned.contains(i))
            .copied()
            .collect();
        for i in gone {
            if let Err(e) = shards.remove(&i).map_or(Ok(()), |mut s| s.release(self)) {
                first.get_or_insert(e);
            }
        }
        // A long step on one shard must not let the others lapse.
        for i in &assigned {
            if let Some(Err(e)) = shards.get_mut(i).map(|s| s.renew(self, &w.settings, false)) {
                first.get_or_insert(e);
            }
        }
        for i in assigned {
            let shard = shards
                .entry(i)
                .or_insert_with(|| Shard::new(&self.0.t.name, i));
            // A panic, for example in a custom store, resets only this shard.
            let step = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                shard.step(self, &w.settings, sweep, notes)
            }));
            if let Err(e) = step.unwrap_or_else(|_| {
                shard.reset();
                Err(format!("Persistence of shard {i} panicked").into())
            }) {
                first.get_or_insert(e);
            }
        }
        first.map_or(Ok(()), Err)
    }
    // Finish restores whose jobs waited for another subscription. Returns whether there were any.
    pub(super) fn continue_restores(&self) -> Result<bool> {
        let mut found = false;
        let Some(sink) = self.0.sink.clone().filter(|s| s.readable()) else {
            return Ok(found);
        };
        for i in self.assigned_shards()? {
            let i = i as usize;
            let ids = rows(
                self.node(i)?
                    .execute("p:restores", json!({}), &[], &["restores"])?,
            )?;
            found |= !ids.is_empty();
            for id in ids {
                // A failed restore waits for its retry time. It does not hold up the others.
                let restored = String::from_utf8(bytes(id)?)
                    .map_err(Into::into)
                    .and_then(|id| {
                        let (lane, name) =
                            id.get(2..).and_then(|r| r.split_once(':')).ok_or(INVALID)?;
                        self.restore_pages(&*sink, i, lane, name, false)
                    });
                if let Err(e) = restored {
                    self.report(&*e);
                }
            }
        }
        Ok(found)
    }
    fn pages(&self, i: usize, id: &str, p: Value) -> Result<Reply> {
        let (archived, restoring) = (format!("archived:{id}"), format!("restoring:{id}"));
        self.node(i)?
            .execute("p:pages", p, &[], &[&archived, &restoring, "restores", "fair", "fairKeys"])
    }
    // Restore archived pages of one resumed subscription in commit order.
    fn restore_pages(
        &self,
        sink: &dyn ArchiveSink,
        shard: usize,
        lane: &str,
        name: &str,
        start: bool,
    ) -> Result<RestoreResult> {
        let id = format!("p:{lane}:{name}");
        let restoring = format!("restoring:{id}");
        let mut front = None;
        let mut result = RestoreResult::default();
        let mut offset = 0;
        let mut done: Vec<String> = Vec::new();
        loop {
            let p =
                json!({"id":id,"lane":lane,"name":name,"offset":offset,"start":start,"done":done});
            let pages = rows(self.pages(shard, &id, p)?)?;
            done = Vec::new();
            if pages.is_empty() {
                return Ok(result);
            }
            for raw in pages {
                let page = String::from_utf8(bytes(raw)?)?;
                let mut left = 0;
                let read = sink
                    .read_page(&serde_json::from_str(&page)?)?
                    .map(|wire| page_items(&wire, lane, name));
                match read {
                    Some(Ok((items, size))) => {
                        let page_ref = Some(Page {
                            index: &restoring,
                            key: &page,
                            size,
                            recovery: None,
                        });
                        let names = [name.to_string()];
                        for s in self
                            .restore_items(shard, lane, &names, &items, page_ref, Some(&mut front))?
                            .unwrap_or_default()
                        {
                            match s {
                                1 => result.restored += 1,
                                2 => left += 1,
                                _ => {}
                            }
                        }
                    }
                    // Retrying cannot repair a damaged page. Report it and restore the rest.
                    Some(Err(e)) => {
                        self.report(&*Box::<dyn std::error::Error + Send + Sync>::from(format!(
                            "Skipped damaged archive page {page}: {e}"
                        )))
                    }
                    None => {}
                }
                if left > 0 {
                    result.pending += left;
                    offset += 1;
                } else {
                    done.push(page);
                }
            }
        }
    }
    // Restore the separately saved jobs of one object that no packet or earlier object restored.
    fn restore_jobs(
        &self,
        shard: usize,
        page: Page,
        lanes: Vec<Lane>,
        plan: &mut Plan,
    ) -> Result<()> {
        for (lane, _, mut items) in lanes {
            let jobs = plan.jobs.get_mut(&lane).ok_or(INVALID)?;
            items.retain_mut(|item| {
                item.targets = jobs.take(&item.id);
                !item.targets.is_empty()
            });
            self.restore_items(shard, &lane, &jobs.names, &items, Some(page), None)?;
        }
        Ok(())
    }
    // Restore saved frames as packets. Subscriptions at different offsets split a packet into segments,
    // so no ID lands in two packets. A packet cannot take another delivery of its jobs, so a job that
    // another subscription saved separately stays out of it. A declined call restores its jobs one by one.
    fn restore_packs(
        &self,
        shard: usize,
        page: Page,
        packs: &[Pack],
        plan: &mut Plan,
    ) -> Result<()> {
        let Plan {
            packets,
            sizes,
            jobs,
        } = plan;
        let (mut groups, mut by_body) = (Vec::<Vec<&Pack>>::new(), HashMap::new());
        for p in packs {
            let i = *by_body.entry(p.body).or_insert_with(|| {
                groups.push(Vec::new());
                groups.len() - 1
            });
            groups[i].push(p);
        }
        let (mut calls, mut by_call) = (Vec::<Vec<Segment>>::new(), HashMap::new());
        let mut fallback = Vec::new();
        for mut group in groups {
            group.sort_by_key(|p| p.first);
            let (head, n) = (group[0], group[0].parts.len());
            let planned = packets.get(head.ids.last().unwrap()).ok_or(INVALID)?;
            if planned.finished || planned.object != page.key || planned.first != head.first {
                continue;
            }
            let jobs = jobs.get(&head.lane);
            // Every saved suffix must be the tail of the longest one.
            let same = group.iter().all(|p| {
                (&p.lane, &p.kind, p.at, p.ex) == (&head.lane, &head.kind, head.at, head.ex)
                    && p.ids[..] == head.ids[p.first - head.first..]
            });
            let owned = self.n() < 2 || head.ids.iter().all(|&id| owner(id, self.n()) == shard);
            let mut firsts: Vec<usize> = planned.targets.iter().map(|t| t.1).collect();
            firsts.sort_unstable();
            firsts.dedup();
            for (i, &from) in firsts.iter().enumerate() {
                let to = firsts.get(i + 1).copied().unwrap_or(n);
                let names: Vec<String> = planned
                    .targets
                    .iter()
                    .filter(|t| t.1 <= from)
                    .map(|t| t.0.clone())
                    .collect();
                let mut add = |from: usize, to: usize, pack: bool| {
                    // Only this object's copy can be marked item by item.
                    let own = |c: &&(String, String, usize, usize)| c.1 == page.key && c.3 <= from;
                    let slot = planned.copies.iter().find(own).map(|c| c.2 + from - c.3);
                    let slot = slot.ok_or(INVALID)?;
                    if pack && page.marked(slot, to - from) {
                        return Ok(());
                    }
                    let marks = planned
                        .copies
                        .iter()
                        .filter_map(|(_, object, slot, first)| {
                            let start = from.max(*first);
                            (start < to)
                                .then(|| (object.as_str(), slot + start - first, to - start))
                        });
                    let segment = Segment {
                        pack: head,
                        from,
                        to,
                        slot,
                        names: names.clone(),
                        marks: marks.collect(),
                    };
                    if !pack {
                        fallback.push(segment);
                        return Ok(());
                    }
                    let call = (&head.lane, &head.kind, head.at, names.clone());
                    let i = *by_call.entry(call).or_insert_with(|| {
                        calls.push(Vec::new());
                        calls.len() - 1
                    });
                    calls[i].push(segment);
                    Result::Ok(())
                };
                let mut start = from;
                for pos in from..to {
                    let id = &head.ids[pos - head.first];
                    if jobs.is_some_and(|jobs| !jobs.waiting(id).is_empty()) {
                        if start < pos {
                            add(start, pos, same && owned)?;
                        }
                        add(pos, pos + 1, false)?;
                        start = pos + 1;
                    }
                }
                if start < to {
                    add(start, to, same && owned)?;
                }
            }
        }
        for mut segments in calls {
            while !segments.is_empty() {
                let (mut k, mut ids, mut bytes) = (0, 0, 0);
                while k < segments.len() && k < 96 && bytes < 4 * MIB {
                    let s = &segments[k];
                    if ids + s.to - s.from > 1000 {
                        break;
                    }
                    ids += s.to - s.from;
                    bytes += s.pack.raw.len();
                    k += 1;
                }
                let batch: Vec<Segment> = segments.drain(..k).collect();
                if !self.restore_packets(shard, page, &batch, sizes)? {
                    fallback.extend(batch);
                }
            }
        }
        // Declined segments go item by item, which handles existing IDs, closed lanes and other shards.
        let mut lanes: HashMap<&str, Vec<Item>> = HashMap::new();
        for s in &fallback {
            let p = s.pack;
            let jobs = jobs.entry(p.lane.clone()).or_default();
            let names: Vec<_> = s
                .names
                .iter()
                .map(|name| position(&mut jobs.names, name))
                .collect();
            let items = lanes.entry(&p.lane).or_default();
            for pos in s.from..s.to {
                let id = p.ids[pos - p.first];
                let mut targets = jobs.take(&id);
                targets.retain(|target| !names.contains(target));
                targets.extend(&names);
                items.push(Item {
                    id,
                    kind: p.kind.clone(),
                    at: p.at,
                    ex: p.ex,
                    payload: p.parts[pos].clone(),
                    targets,
                    slot: Some(s.slot + pos - s.from),
                });
            }
        }
        for (lane, items) in &lanes {
            self.restore_items(shard, lane, &jobs[*lane].names, items, Some(page), None)?;
        }
        Ok(())
    }
    // One e:pack call for segments sharing a lane, type, time and subscriptions. False when declined.
    fn restore_packets(
        &self,
        shard: usize,
        page: Page,
        batch: &[Segment],
        sizes: &HashMap<String, usize>,
    ) -> Result<bool> {
        let mut q = self.node(shard)?;
        let signed = q.options.completion_grace_ms > 0;
        let (mut ids, mut digests, mut frames, mut expires) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let mut bodies: Vec<std::borrow::Cow<[u8]>> = Vec::new();
        let mut pages: Vec<(&str, Vec<usize>)> = vec![(page.key, Vec::new())];
        for s in batch {
            let p = s.pack;
            let events: Vec<Event> = (s.from..s.to)
                .map(|pos| Event {
                    id: p.ids[pos - p.first],
                    kind: &p.kind,
                    payload: &p.parts[pos],
                    scheduled_at_ms: p.at,
                    fair_key: None,
                    cost: 1,
                })
                .collect();
            // A partly read packet gets a new frame holding only its unread payloads.
            bodies.push(if s.from == 0 && s.to == p.parts.len() {
                p.raw.into()
            } else {
                q.codec.pack(&events, false)?.into()
            });
            for e in &events {
                ids.extend_from_slice(e.id.as_bytes());
                if signed {
                    digests.extend_from_slice(&crate::publish::sign(&p.lane, e));
                }
            }
            frames.push(json!([Uuid::new_v4(), events.len()]));
            expires.push(time(p.ex));
            for &(object, start, count) in &s.marks {
                match pages.iter_mut().find(|pg| pg.0 == object) {
                    Some(pg) => pg.1.extend([start, count]),
                    None => pages.push((object, vec![start, count])),
                }
            }
        }
        let pages: Vec<Value> = pages
            .iter()
            .map(|(k, slots)| json!([k, sizes.get(*k), slots]))
            .collect();
        let head = batch[0].pack;
        let mut p = json!({"lane":head.lane,"kind":head.kind,"at":time(head.at),"vector":ids.len() / 16,
            "frames":frames,"restore":{"token":page.recovery.map(|r| r.token),"names":batch[0].names,"expires":expires,"pages":pages}});
        let mut all: Vec<&[u8]> = vec![&ids];
        all.extend(bodies.iter().map(|b| &b[..]));
        if signed {
            p["digestVector"] = json!(true);
            all.push(&digests);
        }
        #[cfg(test)]
        hook(&self.0.t.name, "e:pack", &p)?;
        let done = matches!(
            q.execute("e:pack", p, &all, &[PROGRESS])?,
            Reply::Int(1 | 3)
        );
        if done {
            for &(object, start, count) in batch.iter().flat_map(|s| &s.marks) {
                page.mark(object, start, count);
            }
        }
        Ok(done)
    }
    // Recreate missing subscriptions from the saved rows, once per recovery. Existing ones stay.
    fn ensure_subscriptions(&self, sources: &[Value], ensured: &mut HashSet<String>) -> Result<()> {
        for s in sources.iter().filter(|s| !s.is_null()) {
            if !ensured.insert(format!("{}|{}", text(&s[0])?, text(&s[1])?)) {
                continue;
            }
            let row: Value = serde_json::from_str(text(&s[2])?)?;
            let get = |k: &str, d: Value| row.get(k).filter(|v| !v.is_null()).cloned().unwrap_or(d);
            let filters: Vec<String> = match s[3].as_str() {
                Some(f) => serde_json::from_str(f)?,
                None => serde_json::from_value(get("filters", json!(["*"])))?,
            };
            let capacity = match get("capacity", json!(false)) {
                Value::Number(n) => json!(n.to_string()),
                v => v,
            };
            let config = json!({"filters":control::filters(&filters)?,"ackTimeoutMs":get("ackTimeoutMs",json!(900000)),
                "maxRetries":get("maxRetries",json!(0)),"retryDelayMs":get("retryDelayMs",json!(1000)),
                "retryMaxMs":get("retryMaxMs",json!(300000)),"required":get("required",json!(false)),
                "capacity":capacity,"seconds":get("seconds",json!(1)),"paused":false,"used":"0"});
            let p = json!({"lane":text(&s[0])?,"name":text(&s[1])?,"config":config});
            if let Err(e) = self.0.t.edit("e:create", p) {
                if !e.to_string().contains("already has") {
                    return Err(e);
                }
            }
        }
        Ok(())
    }
    /// Restore jobs under their original IDs. With a page, each item applies once.
    /// Statuses: 0 present, 1 restored, 2 busy, 3 no subscription, 4 expired, 5 conflicting ID, 6 lane closed.
    /// None means the page is already finished, or that a recovery lost its shard.
    fn restore_items(
        &self,
        shard: usize,
        lane: &str,
        names: &[String],
        items: &[Item],
        page: Option<Page>,
        mut front: Option<&mut Option<i64>>,
    ) -> Result<Option<Vec<i64>>> {
        let n = self.n();
        let mut batches: Vec<(usize, Vec<usize>)> = Vec::new();
        for (i, item) in items.iter().enumerate() {
            if page.is_some_and(|p| item.slot.is_some_and(|slot| p.marked(slot, 1))) {
                continue;
            }
            let to = if n > 1 { owner(item.id, n) } else { shard };
            match batches.iter_mut().find(|b| b.0 == to) {
                Some(b) => b.1.push(i),
                None => batches.push((to, vec![i])),
            }
        }
        let mut statuses = vec![0; items.len()];
        for (to, list) in batches {
            // A reshard moves ID ownership. Those items cannot share the page's progress map.
            let local = page.filter(|_| to == shard);
            let mut q = self.node(to)?;
            let mut first = 0;
            while first < list.len() {
                let batch = first;
                let (mut args, mut wires, mut size) = (Vec::new(), Vec::new(), 0);
                while first < list.len() && args.len() < 256 && size < 4 * MIB {
                    let it = &items[list[first]];
                    let wire = if q.options.compression {
                        q.codec.compress(&it.payload)?
                    } else {
                        None
                    };
                    let e = Event {
                        id: it.id,
                        kind: &it.kind,
                        payload: &it.payload,
                        scheduled_at_ms: it.at,
                        fair_key: None,
                        cost: 1,
                    };
                    let sig = URL_SAFE_NO_PAD.encode(crate::publish::sign(lane, &e));
                    let slot = local.and(it.slot).map_or(json!(false), |s| json!(s));
                    args.push(json!([
                        it.id,
                        sig,
                        it.kind,
                        time(it.at),
                        time(it.ex),
                        wire.is_some(),
                        it.targets,
                        slot
                    ]));
                    size += wire.as_ref().map_or(it.payload.len(), Vec::len);
                    wires.push(wire);
                    first += 1;
                }
                let bodies: Vec<&[u8]> = list[batch..first]
                    .iter()
                    .zip(&wires)
                    .map(|(&i, w)| w.as_deref().unwrap_or(&items[i].payload[..]))
                    .collect();
                let mut p = json!({"lane":lane,"names":names,"items":args,"front":front.is_some()});
                if let Some(Some(due)) = front.as_deref() {
                    p["due"] = json!(due);
                }
                // In recovery a completed ID counts as present, so two epochs never run it twice.
                if let Some(r) = page.and_then(|p| p.recovery) {
                    p["recover"] = json!(r.token);
                }
                let mut indexes: &[&str] = &[];
                let held;
                if let Some(Page {
                    index, key, size, ..
                }) = local
                {
                    p["page"] = json!(key);
                    p["size"] = json!(size);
                    held = [index];
                    indexes = &held;
                }
                #[cfg(test)]
                hook(&self.0.t.name, "e:restore", &p)?;
                let mut reply = rows(q.execute("e:restore", p, &bodies, indexes)?)?;
                let Some(due) = reply.pop() else {
                    return Ok(None);
                };
                if let (Some(f), Reply::Int(d)) = (front.as_deref_mut(), due) {
                    *f = Some(d);
                }
                if reply.len() != first - batch {
                    return Err(INVALID.into());
                }
                for (j, s) in reply.into_iter().enumerate() {
                    let Reply::Int(s) = s else {
                        return Err(INVALID.into());
                    };
                    let i = list[batch + j];
                    statuses[i] = s;
                    if let (Some(page), Some(slot), true) = (local, items[i].slot, s != 2) {
                        page.mark(page.key, slot, 1);
                    }
                }
            }
        }
        Ok(Some(statuses))
    }
}
