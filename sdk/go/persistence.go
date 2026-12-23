package tammar

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/maphash"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/google/uuid"
	"github.com/valkey-io/valkey-go"
)

// PersistenceStore holds persistence objects. Keys are never reused.
// Get returns nil when the object is absent, and Delete succeeds when it is already gone.
type PersistenceStore interface {
	Put(ctx context.Context, key string, body []byte) error
	Get(ctx context.Context, key string) ([]byte, error)
	List(ctx context.Context, prefix string) ([]string, error)
	Delete(ctx context.Context, key string) error
}

// PersistenceOptions saves ready jobs that waited AgeMS and restores them after data loss.
// Zero values use 60 s, 5 s and 30 s.
type PersistenceOptions struct {
	Store                      PersistenceStore
	AgeMS, IntervalMS, SweepMS int64
	// Secret signs objects, and only signed ones are restored. Give every worker the same 32 bytes or more.
	Secret []byte
}

// RestoreResult counts restored jobs and jobs that wait for another subscription to finish the same event.
type RestoreResult struct {
	Restored int `json:"restored"`
	Pending  int `json:"pending"`
}

// ResumeOptions with Restore brings back the jobs archived during the pause, ahead of the waiting jobs.
type ResumeOptions struct{ Restore bool }

// ArchivePageReader is an optional ArchiveSink extension. ReadPage returns nil when the page is gone.
type ArchivePageReader interface {
	ReadPage(context.Context, Object) ([]byte, error)
}

type MemoryPersistenceStore struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func NewMemoryPersistenceStore() *MemoryPersistenceStore {
	return &MemoryPersistenceStore{objects: map[string][]byte{}}
}
func (m *MemoryPersistenceStore) Put(_ context.Context, key string, body []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.objects == nil {
		m.objects = map[string][]byte{}
	}
	m.objects[key] = bytes.Clone(body)
	return nil
}
func (m *MemoryPersistenceStore) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.objects[key], nil
}
func (m *MemoryPersistenceStore) List(_ context.Context, prefix string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var keys []string
	for k := range m.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys, nil
}
func (m *MemoryPersistenceStore) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	return nil
}

// S3PersistenceStore keeps objects under a prefix. Use S3 Standard: other classes bill minimum durations.
type S3PersistenceStore struct {
	client         *s3.Client
	bucket, prefix string
}

// NewS3PersistenceStore uses tammar/persist/v1/ when prefix is empty.
func NewS3PersistenceStore(client *s3.Client, bucket, prefix string) (*S3PersistenceStore, error) {
	if client == nil || bucket == "" {
		return nil, errInvalid
	}
	if prefix == "" {
		prefix = "tammar/persist/v1/"
	}
	return &S3PersistenceStore{client, bucket, prefix}, nil
}
func (s *S3PersistenceStore) Put(ctx context.Context, key string, body []byte) error {
	_, e := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: &s.bucket, Key: aws.String(s.prefix + key),
		Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body)))})
	return e
}
func (s *S3PersistenceStore) Get(ctx context.Context, key string) ([]byte, error) {
	out, e := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: aws.String(s.prefix + key)})
	if statusCode(e) == 404 {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	defer out.Body.Close()
	body, e := io.ReadAll(io.LimitReader(out.Body, persistObjectLimit+1))
	if len(body) > persistObjectLimit {
		return nil, fmt.Errorf("tammar: persistence object %s exceeds 1 GiB", key)
	}
	return body, e
}
func (s *S3PersistenceStore) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	in := &s3.ListObjectsV2Input{Bucket: &s.bucket, Prefix: aws.String(s.prefix + prefix)}
	for {
		page, e := s.client.ListObjectsV2(ctx, in)
		if e != nil {
			return nil, e
		}
		for _, item := range page.Contents {
			keys = append(keys, strings.TrimPrefix(aws.ToString(item.Key), s.prefix))
		}
		if !aws.ToBool(page.IsTruncated) || page.NextContinuationToken == nil {
			break
		}
		in.ContinuationToken = page.NextContinuationToken
	}
	slices.Sort(keys)
	return keys, nil
}
func (s *S3PersistenceStore) Delete(ctx context.Context, key string) error {
	_, e := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.bucket, Key: aws.String(s.prefix + key)})
	if statusCode(e) == 404 {
		return nil
	}
	return e
}

// A false result without an error leaves this batch to single-object DELETE.
func (s *S3PersistenceStore) deleteBatch(ctx context.Context, keys []string) (bool, error) {
	objects := make([]types.ObjectIdentifier, len(keys))
	for i, key := range keys {
		full := s.prefix + key
		// The SDK's XML encoder replaces unsupported characters and invalid
		// UTF-8 with U+FFFD. Never send a potentially different object key.
		for _, r := range full {
			if r < ' ' || r == '\ufffd' || r == '\ufffe' || r == '\uffff' {
				return false, nil
			}
		}
		objects[i].Key = &full
	}
	end, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	out, err := s.client.DeleteObjects(end, &s3.DeleteObjectsInput{
		Bucket: &s.bucket,
		Delete: &types.Delete{Objects: objects, Quiet: aws.Bool(true)},
	})
	if err != nil {
		if status := statusCode(err); status == 405 || status == 501 {
			return false, nil
		}
		return false, err
	}
	// HTTP 200 can still contain failures. Keep the objects tracked for
	// the next sweep, just as for a failed individual deletion.
	if len(out.Errors) > 0 {
		first := out.Errors[0]
		return false, fmt.Errorf("tammar: S3 failed to delete %d objects, first key %q: %s", len(out.Errors), aws.ToString(first.Key), aws.ToString(first.Code))
	}
	return true, nil
}

const (
	persistObjectBytes = 8 << 20
	persistCache       = 16 << 20
	persistNone        = ^uint32(0)
	persistMagic       = "TAMMAR-PERSIST/1\n"
	// A signed object is this prefix, an HMAC-SHA256 of its key and content, and then the content.
	persistSigned      = "TAMMAR-PERSIST/2\n"
	persistObjectLimit = 1 << 30
)

var (
	persistProgress = []string{"persist:restoring"}
	// Each fair key orders its own members, so it is part of their base.
	persistBase      = regexp.MustCompile(`^\d+\|(?:[013]\||2\|[^\x01]*\x01)`)
	persistSeed      = maphash.MakeSeed()
	errNoReader      = errors.New("tammar: restoring requires an archive sink that can read pages")
	errNoPersistence = errors.New("tammar: persistence is not configured")
	errPlanGone      = errors.New("tammar: a planned persistence object is gone")
)

func nowMS() int64 { return time.Now().UnixMilli() }

// fingerprints maps 64-bit member hashes to the object that saved them. Zero marks an empty slot.
type fingerprints struct {
	keys []uint64
	vals []uint32
	size int
}

func newFingerprints() *fingerprints {
	return &fingerprints{keys: make([]uint64, 1024), vals: make([]uint32, 1024)}
}
func fingerprint(b []byte) uint64 {
	if h := maphash.Bytes(persistSeed, b); h != 0 {
		return h
	}
	return 1
}
func (f *fingerprints) slot(h uint64) int {
	mask := len(f.keys) - 1
	i := int(h^h>>29) & mask
	for f.keys[i] != 0 && f.keys[i] != h {
		i = (i + 1) & mask
	}
	return i
}
func (f *fingerprints) get(h uint64) uint32 { return f.vals[f.slot(h)] }
func (f *fingerprints) set(h uint64, v uint32) {
	if (f.size+1)*4 > len(f.keys)*3 {
		keys, vals := f.keys, f.vals
		f.keys, f.vals, f.size = make([]uint64, 2*len(keys)), make([]uint32, 2*len(vals)), 0
		for i, k := range keys {
			if k != 0 {
				f.set(k, vals[i])
			}
		}
	}
	i := f.slot(h)
	if f.keys[i] == 0 {
		f.size++
	}
	f.keys[i], f.vals[i] = h, v
}

// walkMembers visits newline-separated members with the end of their subscription prefix.
func walkMembers(b []byte, visit func(member []byte, base int)) {
	for len(b) > 0 {
		end := bytes.IndexByte(b, '\n')
		if end < 0 {
			end = len(b)
		}
		m := b[:end]
		base := len(m)
		if first := bytes.IndexByte(m, '|'); first >= 0 {
			if second := bytes.IndexByte(m[first+1:], '|'); second >= 0 {
				base = first + second + 2
				if m[first+1] == '2' {
					base += bytes.IndexByte(m[base:], 1) + 1
				}
			}
		}
		visit(m, base)
		b = b[min(end+1, len(b)):]
	}
}

// persistDraft is one object under construction. Each body is fetched once.
type persistDraft struct {
	entries, frames []string
	bodies          [][]byte
	gids            []string
	marks           []uint64
	dues            []string
	cursors         map[string]string
	sources, index  map[string]int
	bytes           int
}

func newDraft() *persistDraft {
	return &persistDraft{cursors: map[string]string{}, sources: map[string]int{}, index: map[string]int{}}
}
func (d *persistDraft) source(gid string) int {
	n, ok := d.sources[gid]
	if !ok {
		d.gids = append(d.gids, gid)
		n = len(d.gids)
		d.sources[gid] = n
	}
	return n
}
func (d *persistDraft) add(members, lines []byte, packs [][]byte, dues []string, fetch func([]string) ([][]byte, error)) error {
	d.dues = append(d.dues, dues...)
	var wanted []string
	seen := map[string]bool{}
	want := func(key string) {
		if _, ok := d.index[key]; !ok && !seen[key] {
			seen[key] = true
			wanted = append(wanted, key)
		}
	}
	var rows [][3]string
	if len(lines) > 0 {
		for _, row := range strings.Split(string(lines), "\n") {
			a := strings.IndexByte(row, '|')
			b := strings.IndexByte(row[a+1:], '|') + a + 1
			if a < 0 || b <= a {
				return errReply
			}
			want(row[a+1 : b])
			rows = append(rows, [3]string{row[:a], row[a+1 : b], row[b+1:]})
		}
	}
	if len(packs)%2 != 0 {
		return errReply
	}
	frames := make([][]string, 0, len(packs)/2)
	for i := 0; i < len(packs); i += 2 {
		desc := strings.SplitN(string(packs[i]), "|", 8)
		if len(desc) != 8 {
			return errReply
		}
		want(desc[1])
		frames = append(frames, desc)
	}
	for i := 0; i < len(wanted); i += 1000 {
		keys := wanted[i:min(i+1000, len(wanted))]
		found, e := fetch(keys)
		if e != nil {
			return e
		}
		if len(found) != len(keys) {
			return errReply
		}
		for j, body := range found {
			if body == nil {
				d.index[keys[j]] = 0
				continue
			}
			d.bodies = append(d.bodies, body)
			d.index[keys[j]] = len(d.bodies)
			d.bytes += len(body)
		}
	}
	for _, r := range rows {
		if n := d.index[r[1]]; n > 0 {
			text := "[" + r[2] + "," + strconv.Itoa(n) + "," + strconv.Itoa(d.source(r[0])) + "]"
			d.entries = append(d.entries, text)
			d.bytes += len(text)
		}
	}
	// A frame keeps its raw IDs as one more body. Restore expands it.
	for i, f := range frames {
		n := d.index[f[1]]
		if n == 0 {
			continue
		}
		ids := packs[2*i+1]
		d.bodies = append(d.bodies, ids)
		text := fmt.Sprintf("[%d,%d,%d,%s,%s,%s,%s,%s,%s]", n, d.source(f[0]), len(d.bodies), f[3], f[2], f[4], f[5], f[6], f[7])
		d.frames = append(d.frames, text)
		d.bytes += len(ids) + len(text)
	}
	last, lastMember := "", ""
	walkMembers(members, func(m []byte, base int) {
		d.marks = append(d.marks, fingerprint(m))
		if prefix := string(m[:base]); prefix != last {
			if last != "" {
				d.cursors[last] = lastMember
			}
			last = prefix
		}
		lastMember = string(m)
	})
	if last != "" {
		d.cursors[last] = lastMember
	}
	return nil
}

func encodePersist(shard int, sources []any, d *persistDraft) ([]byte, error) {
	src, e := json.Marshal(sources)
	if e != nil {
		return nil, e
	}
	sizes := make([]int, len(d.bodies))
	total := 0
	for i, b := range d.bodies {
		sizes[i] = len(b)
		total += len(b)
	}
	sz, _ := json.Marshal(sizes)
	header := fmt.Sprintf(`{"shard":%d,"sources":%s,"sizes":%s,"entries":[%s],"frames":[%s]}`,
		shard, src, sz, strings.Join(d.entries, ","), strings.Join(d.frames, ","))
	out := make([]byte, 0, len(persistMagic)+4+len(header)+total)
	out = append(out, persistMagic...)
	out = be.AppendUint32(out, uint32(len(header)))
	out = append(out, header...)
	for _, b := range d.bodies {
		out = append(out, b...)
	}
	return out, nil
}

// persistPack is a saved frame. It holds the unread suffix of one subscription's packet.
type persistPack struct {
	lane, name, kind  string
	body, first, slot int
	raw               []byte
	parts             [][]byte
	ids               []string
	at, ex            any
}

type persistObject struct {
	sources []any
	entries [][]any
	bodies  [][]byte
	packs   []persistPack
	size    int
}

func decodePersist(raw []byte) (*persistObject, error) {
	if len(raw) < len(persistMagic)+4 || string(raw[:len(persistMagic)]) != persistMagic {
		return nil, errFrame
	}
	start := len(persistMagic) + 4
	end := start + int(be.Uint32(raw[len(persistMagic):]))
	if end > len(raw) {
		return nil, errFrame
	}
	var h struct {
		Sources []any   `json:"sources"`
		Sizes   []int   `json:"sizes"`
		Entries [][]any `json:"entries"`
		Frames  [][]any `json:"frames"`
	}
	if e := json.Unmarshal(raw[start:end], &h); e != nil || h.Sources == nil || h.Entries == nil || h.Frames == nil {
		return nil, errFrame
	}
	o := &persistObject{sources: h.Sources, entries: h.Entries, size: len(h.Entries)}
	at := end
	for _, n := range h.Sizes {
		if n < 0 || n > len(raw)-at {
			return nil, errFrame
		}
		o.bodies = append(o.bodies, raw[at:at+n:at+n])
		at += n
	}
	if at != len(raw) {
		return nil, errFrame
	}
	// Frames stay packed. Slots count every entry, then every saved frame ID.
	parts := map[int][][]byte{}
	for _, f := range h.Frames {
		if len(f) != 9 {
			return nil, errFrame
		}
		body, src, list, w, first := int(num(f[0], 0)), int(num(f[1], 0)), int(num(f[2], 0)), int(num(f[3], 0)), int(num(f[4], -1))
		kind, ok := f[8].(string)
		if !ok || body < 1 || body > len(o.bodies) || src < 1 || src > len(o.sources) || list < 1 || list > len(o.bodies) ||
			w != 16 && w != 36 || first < 0 || len(o.bodies[list-1])%w != 0 || len(o.bodies[list-1]) == 0 {
			return nil, errFrame
		}
		all, ok := parts[body]
		if !ok {
			budget := pageBytes
			var e error
			if all, e = decodeFrame(o.bodies[body-1], &budget); e != nil {
				return nil, e
			}
			parts[body] = all
		}
		ids := o.bodies[list-1]
		if first+len(ids)/w != len(all) {
			return nil, errFrame
		}
		p := persistPack{kind: kind, body: body, first: first, slot: o.size, raw: o.bodies[body-1], parts: all,
			at: millis(f[5]), ex: millis(f[6])}
		for k := 0; k < len(ids); k += w {
			id := string(ids[k : k+w])
			if w == 16 {
				id = uuid.UUID(ids[k : k+16]).String()
			}
			if !validID(id) {
				return nil, errFrame
			}
			p.ids = append(p.ids, id)
		}
		o.size += len(p.ids)
		if s, _ := o.sources[src-1].([]any); len(s) == 4 && text(s[0]) != "" {
			p.lane, p.name = text(s[0]), str(s[1])
			o.packs = append(o.packs, p)
		}
	}
	for _, row := range o.entries {
		if len(row) != 3 {
			return nil, errFrame
		}
		head, _ := row[0].([]any)
		if len(head) < 10 || !validID(str(head[0])) || num(row[1], 0) < 1 || num(row[1], 0) > int64(len(o.bodies)) ||
			num(row[2], 0) < 1 || num(row[2], 0) > int64(len(o.sources)) {
			return nil, errFrame
		}
	}
	return o, nil
}

// validID accepts only canonical UUIDs, as owner() and the Lua side expect.
func validID(id string) bool { return len(id) == 36 && uuid.Validate(id) == nil }

// text reads a JSON string or integer as text.
func text(v any) string {
	if f, ok := v.(float64); ok && f == float64(int64(f)) {
		return decimal(int64(f))
	}
	return str(v)
}

// restoreItem has slot -1 when no saved slot can be marked.
type restoreItem struct {
	id, kind string
	at, ex   any
	payload  []byte
	targets  []int
	slot     int
}
type restorePage struct {
	index, key string
	size       int
	// The lease token of a recovery.
	recover string
	// During a recovery, a bit for each restored slot of every object.
	marks map[string][]byte
}

func (page *restorePage) marked(slot, count int) bool {
	saved := page.marks[page.key]
	for i := slot; i < slot+count; i++ {
		if i>>3 >= len(saved) || saved[i>>3]&(1<<(i&7)) == 0 {
			return false
		}
	}
	return true
}

func (page *restorePage) mark(key string, slot, count int) {
	saved := page.marks[key]
	// An object that an earlier version finished takes no marks.
	if saved == nil || string(saved) == "+" {
		return
	}
	for i := slot; i < slot+count; i++ {
		saved[i>>3] |= 1 << (i & 7)
	}
}

type restoreFront struct{ due any }

// restoreItems restores jobs under their original IDs. Statuses: 0 present, 1 restored,
// 2 waiting, 3 no subscription, 4 expired, 5 conflicting ID, 6 lane closed. Done reports an already finished page,
// or a recovery that lost its shard.
func (q *DistributedClient) restoreItems(ctx context.Context, shard int, lane string, names []string, items []restoreItem, page *restorePage, front *restoreFront) (statuses []int, done bool, err error) {
	statuses = make([]int, len(items))
	order, groups := []int{}, map[int][]int{}
	for i := range items {
		if page != nil && page.marked(items[i].slot, 1) {
			continue
		}
		to := shard
		if len(q.nodes) > 1 {
			to = owner(items[i].id, len(q.nodes))
		}
		if _, ok := groups[to]; !ok {
			order = append(order, to)
		}
		groups[to] = append(groups[to], i)
	}
	for _, to := range order {
		list := groups[to]
		// A reshard moves ID ownership. Those items cannot share the page's progress map.
		local := page != nil && to == shard
		c := q.nodes[to]
		for first := 0; first < len(list); {
			batch, size := first, 0
			var args [][]any
			var bodies []string
			var events []Event
			for ; first < len(list) && len(args) < 256 && size < 4<<20; first++ {
				it := &items[list[first]]
				wire := c.envelope(it.payload, nil)
				enc := wire != nil
				if !enc {
					wire = it.payload
				}
				e := Event{Type: it.kind, Payload: it.payload}
				if at, ok := it.at.(int64); ok {
					e.ScheduledAt = time.UnixMilli(at)
				}
				events = append(events, e)
				var slot any = false
				if local && it.slot >= 0 {
					slot = it.slot
				}
				args = append(args, []any{it.id, "", it.kind, it.at, it.ex, enc, it.targets, slot})
				bodies = append(bodies, valkey.BinaryString(wire))
				size += len(wire)
			}
			digest := signatures(lane, events)
			for i := range args {
				args[i][1] = base64.RawURLEncoding.EncodeToString(digest[32*i : 32*i+32])
			}
			p := params{"lane": lane, "names": names, "items": args, "front": front != nil}
			// During recovery, completion history means another object restored the job and it finished.
			if page != nil && page.recover != "" {
				p["recover"] = page.recover
			}
			var indexes []string
			if local {
				p["page"], p["size"] = page.key, page.size
				indexes = []string{page.index}
			}
			if front != nil && front.due != nil {
				p["due"] = front.due
			}
			m, e := c.run(ctx, "e:restore", p, indexes, bodies...)
			if e != nil {
				return nil, false, e
			}
			reply, e := m.ToArray()
			if e != nil {
				return nil, false, e
			}
			if len(reply) == 0 {
				return nil, true, nil
			}
			if due, e := reply[len(reply)-1].AsInt64(); e == nil && front != nil {
				front.due = due
			}
			if len(reply)-1 != first-batch {
				return nil, false, errReply
			}
			for j := range reply[:len(reply)-1] {
				n, e := reply[j].AsInt64()
				if e != nil {
					return nil, false, errReply
				}
				i := list[batch+j]
				statuses[i] = int(n)
				if local && n != 2 {
					page.mark(page.key, items[i].slot, 1)
				}
			}
		}
	}
	return statuses, false, nil
}

// millis reads a time saved as milliseconds or as an ISO string. Absent is false.
func millis(v any) any {
	switch x := v.(type) {
	case float64:
		return int64(x)
	case int64:
		return x
	case string:
		if t, e := time.Parse(time.RFC3339Nano, x); e == nil {
			return t.UnixMilli()
		}
	}
	return false
}

// ensureSubscriptions recreates subscriptions from their saved rows, each once per recovery.
func (q *DistributedClient) ensureSubscriptions(ctx context.Context, sources []any, ensured map[string]bool) error {
	for _, v := range sources {
		src, _ := v.([]any)
		if len(src) != 4 {
			continue
		}
		id := text(src[0]) + "|" + str(src[1])
		var row Object
		if ensured[id] || json.Unmarshal([]byte(str(src[2])), &row) != nil {
			continue
		}
		ensured[id] = true
		if f, ok := src[3].(string); ok && f != "" {
			var list []any
			if json.Unmarshal([]byte(f), &list) != nil {
				continue
			}
			row["filters"] = list
		}
		row["windowSeconds"] = row["seconds"]
		if _, e := q.invoke(ctx, "createConsumerGroup", text(src[0]), str(src[1]), row); e != nil && !strings.Contains(e.Error(), "already has") {
			return e
		}
	}
	return nil
}

// savedLane holds the separately saved jobs of one lane.
type savedLane struct {
	lane  string
	names []string
	items []restoreItem
}

// jobs decodes the separately saved jobs. The error is the last damage that made it skip one.
func (o *persistObject) jobs() (lanes []savedLane, skipped error) {
	parts := map[int][][]byte{}
	for slot, row := range o.entries {
		head := row[0].([]any)
		index := int(num(row[1], 0))
		src, _ := o.sources[num(row[2], 0)-1].([]any)
		kind, ok := head[1].(string)
		if len(src) != 4 || !ok || text(src[0]) == "" {
			continue
		}
		payload := o.bodies[index-1]
		var e error
		if head[9] != false {
			if parts[index] == nil {
				budget := pageBytes
				parts[index], e = decodeFrame(payload, &budget)
			}
			if pos := int(num(head[9], -1)); e == nil && (pos < 0 || pos >= len(parts[index])) {
				e = errFrame
			} else if e == nil {
				payload = parts[index][pos]
			}
		} else if head[8] == true {
			payload, e = decodeLegacy(payload, true, false)
		}
		if e != nil {
			skipped = e
			continue
		}
		lane := text(src[0])
		i := slices.IndexFunc(lanes, func(l savedLane) bool { return l.lane == lane })
		if i < 0 {
			i = len(lanes)
			lanes = append(lanes, savedLane{lane: lane})
		}
		l := &lanes[i]
		l.items = append(l.items, restoreItem{id: str(head[0]), kind: kind, at: millis(head[2]), ex: millis(head[3]),
			payload: payload, targets: []int{position(&l.names, str(src[1]))}, slot: slot})
	}
	return lanes, skipped
}

// position returns the one-based position of a name, adding it if needed.
func position(names *[]string, name string) int {
	i := slices.Index(*names, name)
	if i < 0 {
		i = len(*names)
		*names = append(*names, name)
	}
	return i + 1
}

// restoreJobs restores the separately saved jobs of one object that no packet or earlier object restored.
func (q *DistributedClient) restoreJobs(ctx context.Context, shard int, page *restorePage, lanes []savedLane, plan *recoveryPlan) error {
	for _, l := range lanes {
		var names []string
		var left []restoreItem
		for _, item := range l.items {
			waiting := plan.take(l.lane, item.id)
			if len(waiting) == 0 {
				continue
			}
			item.targets = nil
			for _, name := range waiting {
				item.targets = append(item.targets, position(&names, name))
			}
			left = append(left, item)
		}
		if _, _, e := q.restoreItems(ctx, shard, l.lane, names, left, page, nil); e != nil {
			return e
		}
	}
	return nil
}

// recoveryPlan holds every saved copy of a packet, by its last ID. The object holding the longest suffix
// restores it for every subscription and marks each copy, so no other object restores it again.
type recoveryPlan struct {
	packets map[string]*plannedPacket
	sizes   map[string]int
	// The audience of each separately saved job. Its first restore takes every waiting subscription.
	jobs      map[jobKey]uint32
	lanes     map[string]uint32
	audiences []audience
}

type jobKey struct {
	id   uuid.UUID
	lane uint32
}

// audience lists the subscriptions that saved a job. Jobs with the same subscriptions share one.
type audience struct {
	names, waiting []string
	next           map[string]uint32
}

func newRecoveryPlan() *recoveryPlan {
	return &recoveryPlan{packets: map[string]*plannedPacket{}, sizes: map[string]int{}, jobs: map[jobKey]uint32{},
		lanes: map[string]uint32{}, audiences: []audience{{next: map[string]uint32{}}}}
}

func (plan *recoveryPlan) key(lane, id string) jobKey {
	n, ok := plan.lanes[lane]
	if !ok {
		n = uint32(len(plan.lanes))
		plan.lanes[lane] = n
	}
	return jobKey{uuid.MustParse(id), n}
}

func (plan *recoveryPlan) join(key jobKey, name string, finished bool) {
	saved := plan.audiences[plan.jobs[key]]
	if slices.Contains(saved.names, name) {
		return
	}
	step := "-" + name
	if finished {
		step = "+" + name
	}
	next, ok := saved.next[step]
	if !ok {
		next = uint32(len(plan.audiences))
		saved.next[step] = next
		grown := audience{append(slices.Clone(saved.names), name), saved.waiting, map[string]uint32{}}
		if !finished {
			grown.waiting = append(slices.Clone(saved.waiting), name)
		}
		plan.audiences = append(plan.audiences, grown)
	}
	plan.jobs[key] = next
}

func (plan *recoveryPlan) waiting(lane, id string) []string {
	return plan.audiences[plan.jobs[plan.key(lane, id)]].waiting
}

func (plan *recoveryPlan) take(lane, id string) []string {
	waiting := plan.waiting(lane, id)
	delete(plan.jobs, plan.key(lane, id))
	return waiting
}

// packetCopy is one subscription's saved suffix. Targets use only name and first.
type packetCopy struct {
	name, object string
	slot, first  int
}

type plannedPacket struct {
	object          string
	first           int
	targets, copies []packetCopy
}

// add plans an object. With finished, an earlier version already restored everything in it.
func (plan *recoveryPlan) add(key string, o *persistObject, lanes []savedLane, finished bool) {
	plan.sizes[key] = o.size
	for _, l := range lanes {
		for _, item := range l.items {
			plan.join(plan.key(l.lane, item.id), l.names[item.targets[0]-1], finished)
		}
	}
	for _, p := range o.packs {
		first := p.first
		if finished {
			// No other suffix is longer, so no object restores this packet again.
			first = -1
			for _, id := range p.ids {
				plan.join(plan.key(p.lane, id), p.name, true)
			}
		}
		last := p.ids[len(p.ids)-1]
		pk := plan.packets[last]
		if pk == nil {
			pk = &plannedPacket{object: key, first: first}
			plan.packets[last] = pk
		} else if first < pk.first {
			pk.object, pk.first = key, first
		}
		if i := slices.IndexFunc(pk.targets, func(t packetCopy) bool { return t.name == p.name }); i < 0 {
			pk.targets = append(pk.targets, packetCopy{name: p.name, first: p.first})
		} else {
			pk.targets[i].first = min(pk.targets[i].first, p.first)
		}
		pk.copies = append(pk.copies, packetCopy{p.name, key, p.slot, p.first})
	}
}

// packSegment is a run of packet positions for the subscriptions that have not read it, with the saved slots it covers.
type packSegment struct {
	pack     *persistPack
	from, to int
	// The first slot of this object's copy.
	slot  int
	names []string
	marks []slotRange
}

type slotRange struct {
	object       string
	start, count int
}

// restorePacks restores saved frames as packets. Subscriptions at different offsets split a packet into
// segments, so no ID lands in two packets. A packet cannot take another delivery of its jobs, so a job that
// another subscription saved separately stays out of it. A declined call restores its jobs one by one.
func (q *DistributedClient) restorePacks(ctx context.Context, shard int, page *restorePage, packs []persistPack, plan *recoveryPlan) error {
	var bodies []int
	byBody := map[int][]*persistPack{}
	for i := range packs {
		p := &packs[i]
		if byBody[p.body] == nil {
			bodies = append(bodies, p.body)
		}
		byBody[p.body] = append(byBody[p.body], p)
	}
	var keys []string
	calls := map[string][]packSegment{}
	var fallback []packSegment
	for _, body := range bodies {
		group := byBody[body]
		slices.SortStableFunc(group, func(a, b *persistPack) int { return a.first - b.first })
		head := group[0]
		planned := plan.packets[head.ids[len(head.ids)-1]]
		if planned.object != page.key || planned.first != head.first {
			continue
		}
		// Every saved suffix must be the tail of the longest one.
		same := true
		for _, p := range group {
			same = same && p.lane == head.lane && p.kind == head.kind && p.at == head.at && p.ex == head.ex &&
				slices.Equal(p.ids, head.ids[p.first-head.first:])
		}
		owned := true
		for _, id := range head.ids {
			owned = owned && (len(q.nodes) < 2 || owner(id, len(q.nodes)) == shard)
		}
		var firsts []int
		for _, t := range planned.targets {
			firsts = append(firsts, t.first)
		}
		slices.Sort(firsts)
		firsts = slices.Compact(firsts)
		for i, from := range firsts {
			to := len(head.parts)
			if i+1 < len(firsts) {
				to = firsts[i+1]
			}
			var names []string
			for _, t := range planned.targets {
				if t.first <= from {
					names = append(names, t.name)
				}
			}
			key, _ := json.Marshal([]any{head.lane, head.kind, head.at, names})
			call := string(key)
			add := func(from, to int, packed bool) {
				saved := planned.copies[slices.IndexFunc(planned.copies, func(c packetCopy) bool { return c.object == page.key && c.first <= from })]
				slot := saved.slot + from - saved.first
				if packed && page.marked(slot, to-from) {
					return
				}
				s := packSegment{pack: head, from: from, to: to, slot: slot, names: names}
				for _, c := range planned.copies {
					if start := max(from, c.first); start < to {
						s.marks = append(s.marks, slotRange{c.object, c.slot + start - c.first, to - start})
					}
				}
				if !packed {
					fallback = append(fallback, s)
					return
				}
				if calls[call] == nil {
					keys = append(keys, call)
				}
				calls[call] = append(calls[call], s)
			}
			start := from
			for pos := from; pos < to; pos++ {
				if len(plan.waiting(head.lane, head.ids[pos-head.first])) == 0 {
					continue
				}
				if start < pos {
					add(start, pos, same && owned)
				}
				add(pos, pos+1, false)
				start = pos + 1
			}
			if start < to {
				add(start, to, same && owned)
			}
		}
	}
	for _, key := range keys {
		segments := calls[key]
		for i := 0; i < len(segments); {
			var batch []packSegment
			ids, size := 0, 0
			for ; i < len(segments) && len(batch) < 96 && size < 4<<20; i++ {
				s := segments[i]
				if ids+s.to-s.from > 1000 {
					break
				}
				batch = append(batch, s)
				ids += s.to - s.from
				size += len(s.pack.raw)
			}
			done, e := q.restorePacked(ctx, shard, page, plan, batch)
			if e != nil {
				return e
			}
			if !done {
				fallback = append(fallback, batch...)
			}
		}
	}
	// Declined segments go item by item, which handles existing IDs, closed lanes and other shards.
	var lanes []string
	byLane := map[string][]packSegment{}
	for _, s := range fallback {
		if byLane[s.pack.lane] == nil {
			lanes = append(lanes, s.pack.lane)
		}
		byLane[s.pack.lane] = append(byLane[s.pack.lane], s)
	}
	for _, lane := range lanes {
		var names []string
		var items []restoreItem
		for _, s := range byLane[lane] {
			p := s.pack
			for pos := s.from; pos < s.to; pos++ {
				item := restoreItem{id: p.ids[pos-p.first], kind: p.kind, at: p.at, ex: p.ex, payload: p.parts[pos], slot: s.slot + pos - s.from}
				waiting := slices.Clone(s.names)
				for _, name := range plan.take(lane, item.id) {
					if !slices.Contains(waiting, name) {
						waiting = append(waiting, name)
					}
				}
				for _, name := range waiting {
					item.targets = append(item.targets, position(&names, name))
				}
				items = append(items, item)
			}
		}
		if _, _, e := q.restoreItems(ctx, shard, lane, names, items, page, nil); e != nil {
			return e
		}
	}
	return nil
}

// restorePacked sends one batch of segments as packets and marks their saved slots. False means it was declined.
func (q *DistributedClient) restorePacked(ctx context.Context, shard int, page *restorePage, plan *recoveryPlan, batch []packSegment) (bool, error) {
	head := batch[0].pack
	var at time.Time
	if ms, ok := head.at.(int64); ok {
		at = time.UnixMilli(ms)
	}
	var ids []byte
	var events []Event
	frames, expires := make([][]any, len(batch)), make([]any, len(batch))
	bodies := make([]string, 1, len(batch)+2)
	order, slots := []string{page.key}, map[string][]int{page.key: {}}
	for i, s := range batch {
		p := s.pack
		for pos := s.from; pos < s.to; pos++ {
			id := uuid.MustParse(p.ids[pos-p.first])
			ids = append(ids, id[:]...)
			events = append(events, Event{Type: p.kind, Payload: p.parts[pos], ScheduledAt: at})
		}
		frames[i], expires[i] = []any{uuid.NewString(), s.to - s.from}, p.ex
		// A partly read packet gets a new frame holding only its unread payloads.
		body := p.raw
		if s.from > 0 || s.to < len(p.parts) {
			body = rawFrame(p.parts[s.from:s.to])
		}
		bodies = append(bodies, valkey.BinaryString(body))
		for _, m := range s.marks {
			if slots[m.object] == nil {
				order = append(order, m.object)
			}
			slots[m.object] = append(slots[m.object], m.start, m.count)
		}
	}
	bodies[0] = valkey.BinaryString(ids)
	pages := make([][]any, len(order))
	for i, key := range order {
		pages[i] = []any{key, plan.sizes[key], slots[key]}
	}
	c := q.nodes[shard]
	p := params{"lane": head.lane, "kind": head.kind, "at": head.at, "vector": len(events), "frames": frames,
		"restore": Object{"token": page.recover, "names": batch[0].names, "expires": expires, "pages": pages}}
	// Packets restored under a positive grace carry digests, as published ones do.
	if c.grace > 0 {
		p["digestVector"] = true
		bodies = append(bodies, valkey.BinaryString(signatures(head.lane, events)))
	}
	m, e := c.run(ctx, "e:pack", p, []string{page.index}, bodies...)
	if e != nil {
		return false, e
	}
	n, e := m.AsInt64()
	done := e == nil && (n == 1 || n == 3)
	if done {
		for _, s := range batch {
			for _, saved := range s.marks {
				page.mark(saved.object, saved.start, saved.count)
			}
		}
	}
	return done, nil
}

// rawFrame seals payloads in an uncompressed shared frame.
func rawFrame(parts [][]byte) []byte {
	size := 20 + 4*len(parts)
	for _, p := range parts {
		size += len(p)
	}
	b := make([]byte, size+18)
	raw := b[14 : len(b)-4]
	be.PutUint32(raw, 1)
	be.PutUint32(raw[8:], 17)
	be.PutUint32(raw[12:], uint32(len(parts)))
	be.PutUint32(raw[16:], 1)
	off := 20
	for _, p := range parts {
		be.PutUint32(raw[off:], uint32(len(p)))
		off += 4 + copy(raw[off+4:], p)
	}
	copy(b, magic)
	b[8], b[9] = 1, 2
	be.PutUint32(b[10:], uint32(size))
	be.PutUint32(b[len(b)-4:], crc32.ChecksumIEEE(b[:len(b)-4]))
	return b
}

func pageIndexes(id string) []string {
	return []string{"archived:" + id, "restoring:" + id, "restores"}
}

// forgetPages drops the receipts of archived pages. The pages stay in the archive.
func (q *DistributedClient) forgetPages(ctx context.Context, lane, name string) error {
	id := "p:" + lane + ":" + name
	for _, c := range q.nodes {
		if _, e := c.run(ctx, "p:pages", params{"id": id, "forget": true}, append(pageIndexes(id), fairIndexes...)); e != nil {
			return e
		}
	}
	return nil
}

// restorePages restores the archived pages of one paused subscription in commit order.
func (q *DistributedClient) restorePages(ctx context.Context, shard int, lane, name string, start bool) (RestoreResult, error) {
	var result RestoreResult
	if !q.archive.readable() {
		return result, errNoReader
	}
	id := "p:" + lane + ":" + name
	indexes := pageIndexes(id)
	front := &restoreFront{}
	offset, done := 0, []string{}
	for {
		m, e := q.nodes[shard].run(ctx, "p:pages", params{"id": id, "lane": lane, "name": name, "offset": offset, "start": start, "done": done}, indexes)
		if e != nil {
			return result, e
		}
		pages, e := m.ToArray()
		if e != nil {
			return result, e
		}
		done = []string{}
		if len(pages) == 0 {
			return result, nil
		}
		for _, x := range pages {
			raw, e := x.ToString()
			var receipt Object
			if e != nil || json.Unmarshal([]byte(raw), &receipt) != nil {
				return result, errReply
			}
			read, cancel := context.WithTimeout(ctx, time.Minute)
			data, e := q.archive.readPage(read, receipt)
			cancel()
			if e != nil {
				return result, e
			}
			var page Object
			if data != nil {
				if page, e = readArchive(data, max(archiveLimit, q.archive.target.MaxPageBytes)); e != nil {
					// Retrying cannot repair a damaged page. Report it and restore the rest.
					q.report(fmt.Errorf("tammar: skipped damaged archive page %s: %w", raw, e))
				}
			}
			left := 0
			if page != nil {
				pageSource := obj(page["source"])
				var items []restoreItem
				records := sliceOf[Object](page["records"])
				for slot, r := range records {
					src := obj(r["source"])
					if src == nil {
						src = pageSource
					}
					meta := obj(r["metadata"])
					kind, ok := meta["type"].(string)
					payload, _ := r["payload"].([]byte)
					if ok && src["kind"] == "group" && text(src["queue"]) == lane && str(src["group"]) == name && validID(str(r["id"])) {
						items = append(items, restoreItem{id: str(r["id"]), kind: kind, at: millis(meta["scheduledAt"]),
							ex: millis(meta["expiresAt"]), payload: payload, targets: []int{1}, slot: slot})
					}
				}
				statuses, _, e := q.restoreItems(ctx, shard, lane, []string{name}, items, &restorePage{index: indexes[1], key: raw, size: len(records)}, front)
				if e != nil {
					return result, e
				}
				for _, s := range statuses {
					if s == 1 {
						result.Restored++
					} else if s == 2 {
						left++
					}
				}
			}
			if left > 0 {
				result.Pending += left
				offset++
			} else {
				done = append(done, raw)
			}
		}
	}
}

func (q *DistributedClient) restoreConsumerGroup(ctx context.Context, lane, name string) (RestoreResult, error) {
	var total RestoreResult
	for shard := range q.nodes {
		r, e := q.restorePages(ctx, shard, lane, name, true)
		total.Restored += r.Restored
		total.Pending += r.Pending
		if e != nil {
			return total, e
		}
	}
	return total, nil
}

// continueRestores finishes restores whose jobs waited for another subscription, and reports
// whether there were any.
func (q *DistributedClient) continueRestores(ctx context.Context) (bool, error) {
	if !q.archive.readable() {
		return false, nil
	}
	var errs []error
	found := false
	for _, shard := range q.assigned() {
		m, e := q.nodes[shard].run(ctx, "p:restores", params{}, []string{"restores"})
		var ids []string
		if e == nil {
			ids, e = m.AsStrSlice()
		}
		if e != nil {
			errs = append(errs, e)
			continue
		}
		found = found || len(ids) > 0
		for _, id := range ids {
			split := strings.IndexByte(id[min(2, len(id)):], ':') + 2
			if !strings.HasPrefix(id, "p:") || split < 2 {
				continue
			}
			// A failed restore waits for its retry time. It does not hold up the others.
			if _, e := q.restorePages(ctx, shard, id[2:split], id[split+1:], false); e != nil {
				errs = append(errs, e)
			}
		}
	}
	return found, errors.Join(errs...)
}

// MaintainPersistence runs one persistence pass now. A sweep also deletes objects whose jobs are gone.
func (q *DistributedClient) MaintainPersistence(ctx context.Context, sweep bool) error {
	_, e := q.invoke(ctx, "maintainPersistence", sweep)
	return e
}

// RestoreConsumerGroup restores the jobs that the subscription's archive policy saved while it was paused.
func (q *DistributedClient) RestoreConsumerGroup(ctx context.Context, lane int64, group string) (RestoreResult, error) {
	return callJSON[RestoreResult](q, ctx, "restoreConsumerGroup", decimal(lane), group)
}

// ResumeConsumerGroup with Restore brings back the jobs archived during the pause.
// Without it, those pages stay only in the archive.
func (q *DistributedClient) ResumeConsumerGroup(ctx context.Context, lane int64, group string, o ...ResumeOptions) error {
	if len(o) > 1 {
		return errInvalid
	}
	return q.discard(ctx, "resumeConsumerGroup", decimal(lane), group, Object{"restore": len(o) == 1 && o[0].Restore})
}

type persistSettings struct {
	store                     PersistenceStore
	age, interval, sweep, ttl int64
	secret                    []byte
}

func (s *persistSettings) mac(key string, content []byte) []byte {
	h := hmac.New(sha256.New, s.secret)
	h.Write(append([]byte(key), 0))
	h.Write(content)
	return h.Sum(nil)
}

func (s *persistSettings) seal(key string, content []byte) []byte {
	if s.secret == nil {
		return content
	}
	return slices.Concat([]byte(persistSigned), s.mac(key, content), content)
}

// Without a secret, signed objects are read unverified, so workers can receive the secret one by one.
func (s *persistSettings) open(key string, raw []byte) (*persistObject, error) {
	mac, signed := bytes.CutPrefix(raw, []byte(persistSigned))
	if signed = signed && len(mac) >= sha256.Size; signed {
		mac, raw = mac[:sha256.Size], mac[sha256.Size:]
	}
	if s.secret != nil && !(signed && hmac.Equal(mac, s.mac(key, raw))) {
		return nil, errors.New("tammar: persistence object has no valid signature")
	}
	return decodePersist(raw)
}

func persistenceSettings(o *PersistenceOptions) (*persistSettings, error) {
	if o == nil {
		return nil, nil
	}
	s := &persistSettings{store: o.Store, age: o.AgeMS, interval: o.IntervalMS, sweep: o.SweepMS, secret: bytes.Clone(o.Secret)}
	if s.age == 0 {
		s.age = 60000
	}
	if s.interval == 0 {
		s.interval = 5000
	}
	if s.sweep == 0 {
		s.sweep = 30000
	}
	if s.store == nil || s.secret != nil && len(s.secret) < 32 || s.interval < 100 || s.interval > 3600000 || s.age < 1 || s.age > 7*86400000 || s.sweep < s.interval || s.sweep > 86400000 {
		return nil, errInvalid
	}
	s.ttl = max(30000, 5*s.interval)
	return s, nil
}

type persistWorker struct {
	q      *DistributedClient
	s      *persistSettings
	mu     sync.Mutex
	shards map[int]*shardPersist
}

// pass visits the assigned shards. Passes never overlap. Stopping releases every lease.
func (w *persistWorker) pass(ctx context.Context, sweep, stopping bool) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case <-w.q.done:
		// A pass that runs after Close started only releases leases.
		stopping = true
	default:
	}
	assigned := map[int]bool{}
	if !stopping {
		for _, i := range w.q.assigned() {
			assigned[i] = true
		}
	}
	var errs []error
	for shard, s := range w.shards {
		if !assigned[shard] {
			delete(w.shards, shard)
			errs = append(errs, s.release(ctx))
		}
	}
	// A long step on one shard must not let the others lapse.
	for _, s := range w.shards {
		if _, e := s.renew(ctx, false); e != nil {
			errs = append(errs, e)
		}
	}
	for shard := range len(w.q.nodes) {
		if !assigned[shard] {
			continue
		}
		s := w.shards[shard]
		if s == nil {
			s = &shardPersist{w: w, shard: shard, c: w.q.nodes[shard], token: uuid.NewString(),
				prefix: w.q.opts.Namespace + "/" + strconv.Itoa(shard) + "/"}
			s.reset()
			w.shards[shard] = s
		}
		errs = append(errs, s.step(ctx, sweep))
	}
	return errors.Join(errs...)
}

func (w *persistWorker) run(ctx context.Context) {
	for ctx.Err() == nil {
		started := time.Now()
		if e := w.pass(ctx, false, false); e != nil && ctx.Err() == nil {
			w.q.report(e)
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Duration(w.s.interval)*time.Millisecond - time.Since(started)):
		}
	}
	end, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if e := w.pass(end, false, true); e != nil {
		w.q.report(e)
	}
}

// shardPersist saves ready jobs older than the age limit for one logical shard.
type shardPersist struct {
	w                            *persistWorker
	c                            *Client
	shard, seq, cleanups         int
	token, prefix, epoch         string
	held, orphaned               bool
	started, nextSweep, discover int64
	renewAt                      int64
	table                        *fingerprints
	objects                      map[uint32]string
	cursors                      map[string]string
	dues                         map[string]int64
	sources                      map[string]any
	names                        map[string]string
	recovery                     []string
}

func (s *shardPersist) step(ctx context.Context, sweep bool) (err error) {
	defer func() {
		// Damaged data must not crash the process. Report a panic like any other failure.
		if r := recover(); r != nil {
			err = fmt.Errorf("tammar: persistence failed on shard %d: %v", s.shard, r)
		}
		if err != nil {
			s.discover = 0
		}
	}()
	if !s.held {
		if ok, e := s.acquire(ctx); !ok || e != nil {
			return e
		}
	}
	if held, e := s.renew(ctx, false); !held || e != nil {
		return e
	}
	now := nowMS()
	switch {
	case s.recovery != nil:
		return s.recover(ctx)
	case sweep || now >= s.nextSweep:
		return s.sweep(ctx)
	case now >= s.discover:
		return s.scan(ctx)
	}
	return s.probe(ctx)
}

// renew keeps the lease through ticks that send no command. It reports whether the shard is still held.
func (s *shardPersist) renew(ctx context.Context, now bool) (bool, error) {
	if !s.held || s.recovery != nil || !now && nowMS() < s.renewAt {
		return true, nil
	}
	granted, marker, e := s.lease(ctx, params{"held": true})
	if e != nil {
		return false, e
	}
	if granted && marker == s.epoch {
		s.renewAt = nowMS() + s.w.s.ttl/3
	} else {
		s.reset()
	}
	return s.held, nil
}
func (s *shardPersist) release(ctx context.Context) error {
	if !s.held {
		return nil
	}
	s.reset()
	_, e := s.c.run(ctx, "p:lease", params{"token": s.token, "release": true}, nil)
	return e
}

func (s *shardPersist) reset() {
	s.held, s.epoch, s.discover, s.recovery = false, "", 0, nil
	s.table = newFingerprints()
	s.objects, s.cursors, s.dues = map[uint32]string{}, map[string]string{}, map[string]int64{}
	s.sources, s.names = map[string]any{}, nil
}

func (s *shardPersist) lease(ctx context.Context, p params, maps ...string) (bool, string, error) {
	p["token"], p["ttl"] = s.token, s.w.s.ttl
	m, e := s.c.run(ctx, "p:lease", p, persistProgress, maps...)
	if e != nil {
		return false, "", e
	}
	a, e := m.ToArray()
	if e != nil || len(a) != 2 {
		return false, "", errReply
	}
	granted, _ := a[0].AsInt64()
	marker, _ := a[1].ToString()
	return granted == 1, marker, nil
}

func (s *shardPersist) acquire(ctx context.Context) (bool, error) {
	granted, marker, e := s.lease(ctx, params{})
	if !granted || e != nil {
		return false, e
	}
	// A missing marker with saved objects means the shard lost its data.
	if marker == "" {
		keys, e := s.w.s.store.List(ctx, s.prefix)
		if e != nil {
			return false, e
		}
		if len(keys) > 0 {
			s.held, s.recovery = true, keys
			return true, nil
		}
	}
	return s.begin(ctx, marker, nil)
}

// begin starts an epoch. With marks, it ends a recovery, and the shard must still hold everything that was restored.
func (s *shardPersist) begin(ctx context.Context, expect string, marks map[string][]byte) (bool, error) {
	var random [3]byte
	if _, e := rand.Read(random[:]); e != nil {
		return false, e
	}
	now := nowMS()
	ms := strconv.FormatInt(now, 36)
	epoch := strings.Repeat("0", max(0, 9-len(ms))) + ms + hex.EncodeToString(random[:])
	var want any = false
	if expect != "" {
		want = expect
	}
	fields, maps := make([]string, 0, len(marks)), make([]string, 0, len(marks))
	for key, saved := range marks {
		fields, maps = append(fields, key), append(maps, valkey.BinaryString(saved))
	}
	granted, marker, e := s.lease(ctx, params{"held": true, "epoch": epoch, "expect": want, "fields": fields}, maps...)
	if e != nil || !granted || marker != epoch {
		return false, e
	}
	s.held, s.epoch, s.started, s.seq, s.renewAt = true, epoch, now, 0, now+s.w.s.ttl/3
	// Older epochs stay until this one has saved everything old enough.
	s.cleanups = 0
	if expect != "" || marks != nil {
		s.cleanups = 2
	}
	s.nextSweep = now + s.w.s.sweep
	return true, nil
}

func (s *shardPersist) recover(ctx context.Context) error {
	q, ensured := s.w.q, map[string]bool{}
	// A job's subscriptions can be saved in different objects. Find every copy before restoring any.
	plan := newRecoveryPlan()
	// Restoring reads an object again, unless all of them fit in memory.
	cached, size := map[string][]byte{}, 0
	load := func(key string) ([]byte, error) {
		if raw, hit := cached[key]; hit {
			return raw, nil
		}
		read, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		return s.w.s.store.Get(read, key)
	}
	// each visits the objects while the lease holds.
	each := func(keys []string, visit func(key string) error) (bool, error) {
		for _, key := range keys {
			granted, _, e := s.lease(ctx, params{"held": true})
			if e == nil && granted {
				e = visit(key)
			}
			if e == errPlanGone {
				granted, e = false, nil
			}
			if e != nil {
				return false, e
			}
			if !granted {
				s.reset()
				return false, nil
			}
		}
		return true, nil
	}
	m, e := s.c.run(ctx, "p:progress", params{"fields": s.recovery}, persistProgress)
	if e != nil {
		return e
	}
	states, e := m.AsStrSlice()
	if e != nil || len(states) != len(s.recovery) {
		return errReply
	}
	// Only an earlier version finishes one object before the others. Plan what it restored first.
	var order, left []string
	finished, marks := map[string]bool{}, map[string][]byte{}
	for i, key := range s.recovery {
		marks[key] = []byte(states[i])
		if finished[key] = states[i] == "+"; finished[key] {
			order = append(order, key)
		} else {
			left = append(left, key)
		}
	}
	if len(left) == 0 {
		order = nil
	}
	var packed, separate []string
	if ok, e := each(append(order, left...), func(key string) error {
		raw, e := load(key)
		if e != nil || raw == nil {
			return e
		}
		o, e := s.w.s.open(key, raw)
		if e != nil {
			// Retrying cannot repair a damaged object. Report it and restore the rest.
			q.report(fmt.Errorf("tammar: skipped damaged persistence object %s: %w", key, e))
			return nil
		}
		lanes, e := o.jobs()
		if e != nil {
			q.report(fmt.Errorf("tammar: skipped damaged jobs in persistence object %s: %w", key, e))
		}
		plan.add(key, o, lanes, finished[key])
		if finished[key] {
			return nil
		}
		marks[key] = append(marks[key], make([]byte, max(0, max(2, (o.size+7)/8)-len(marks[key])))...)
		// A planned job can reach subscriptions listed only in a later object.
		if e := q.ensureSubscriptions(ctx, o.sources, ensured); e != nil {
			return e
		}
		if size += len(raw); size <= persistCache {
			cached[key] = raw
		} else {
			clear(cached)
		}
		if len(o.packs) > 0 {
			packed = append(packed, key)
		}
		if len(lanes) > 0 {
			separate = append(separate, key)
		}
		return nil
	}); !ok {
		return e
	}
	restore := func(keys []string, run func(page *restorePage, o *persistObject) error) (bool, error) {
		return each(keys, func(key string) error {
			raw, e := load(key)
			if e != nil {
				return e
			}
			// Its jobs were planned from this object. Without it, their other copies need a new plan.
			if raw == nil {
				return errPlanGone
			}
			o, e := s.w.s.open(key, raw)
			if e != nil {
				return e
			}
			return run(&restorePage{persistProgress[0], key, o.size, s.token, marks}, o)
		})
	}
	if ok, e := restore(packed, func(page *restorePage, o *persistObject) error {
		return q.restorePacks(ctx, s.shard, page, o.packs, plan)
	}); !ok {
		return e
	}
	if ok, e := restore(separate, func(page *restorePage, o *persistObject) error {
		lanes, _ := o.jobs()
		return q.restoreJobs(ctx, s.shard, page, lanes, plan)
	}); !ok {
		return e
	}
	// Finish every object at once. A job can have copies in several, and each still needs the mark of the one restored.
	s.recovery = nil
	if ok, e := s.begin(ctx, "", marks); !ok {
		s.reset()
		return e
	}
	return nil
}

// page reads one p:scan step into the draft. False means the lease or epoch was lost.
func (s *shardPersist) page(ctx context.Context, p params, d *persistDraft) (message, bool, error) {
	p["token"], p["epoch"], p["age"], p["ttl"] = s.token, s.epoch, s.w.s.age, s.w.s.ttl
	if p["entries"] == nil {
		p["entries"] = 1024
	}
	// Large bodies end the page before the object limit.
	p["bytes"] = persistObjectBytes - d.bytes
	m, e := s.c.run(ctx, "p:scan", p, nil)
	if e != nil {
		return message{}, false, e
	}
	a, e := m.ToArray()
	if e != nil {
		return message{}, false, e
	}
	if len(a) == 1 {
		s.reset()
		return message{}, false, nil
	}
	if len(a) != 5 {
		return message{}, false, errReply
	}
	s.renewAt = nowMS() + s.w.s.ttl/3
	members, _ := a[1].AsBytes()
	lines, _ := a[2].AsBytes()
	packs, e := a[3].ToArray()
	if e != nil {
		return message{}, false, e
	}
	raw := make([][]byte, len(packs))
	for i, x := range packs {
		if raw[i], e = x.AsBytes(); e != nil {
			return message{}, false, e
		}
	}
	dues, e := a[4].AsStrSlice()
	if e != nil {
		return message{}, false, e
	}
	fetch := func(keys []string) ([][]byte, error) {
		m, e := s.c.run(ctx, "p:bodies", params{"keys": keys}, nil)
		if e != nil {
			return nil, e
		}
		rows, e := m.ToArray()
		if e != nil {
			return nil, e
		}
		out := make([][]byte, len(rows))
		for i, r := range rows {
			if !r.IsNil() {
				if out[i], e = r.AsBytes(); e != nil {
					return nil, e
				}
			}
		}
		return out, nil
	}
	return a[0], true, d.add(members, lines, raw, dues, fetch)
}

func (s *shardPersist) schedule(dues []string) {
	for i := 0; i+1 < len(dues); i += 2 {
		if at, e := strconv.ParseInt(dues[i+1], 10, 64); e == nil {
			s.dues[dues[i]] = at + s.w.s.age
		} else {
			delete(s.dues, dues[i])
		}
	}
}

// probe reads only the subscriptions whose next member has turned old.
func (s *shardPersist) probe(ctx context.Context) error {
	now := nowMS()
	var bases []string
	for base, at := range s.dues {
		if at <= now {
			bases = append(bases, base)
		}
	}
	d := newDraft()
	for i := 0; i < len(bases); {
		batch := make([][]any, 0, 256)
		for _, b := range bases[i:min(i+256, len(bases))] {
			var cursor any = false
			if c, ok := d.cursors[b]; ok {
				cursor = c
			} else if c, ok := s.cursors[b]; ok {
				cursor = c
			}
			batch = append(batch, []any{b, cursor})
		}
		after, ok, e := s.page(ctx, params{"bases": batch, "read": true, "limit": 4096}, d)
		if e != nil || !ok {
			return e
		}
		n, e := after.AsInt64()
		if e != nil || n < 0 {
			return errReply
		}
		i += int(n)
		if d.bytes >= persistObjectBytes {
			if e := s.flush(ctx, d, s.table, nil); e != nil {
				return e
			}
			d = newDraft()
		}
	}
	return s.flush(ctx, d, s.table, nil)
}

// scan visits every subscription with ready jobs and saves members that became old since its cursor.
func (s *shardPersist) scan(ctx context.Context) error {
	started := nowMS()
	sorted := make([]string, 0, len(s.cursors))
	for k := range s.cursors {
		sorted = append(sorted, k)
	}
	slices.Sort(sorted)
	from, at := "", 0
	d := newDraft()
	for {
		stop := min(len(sorted), at+512)
		cursors := map[string]string{}
		for _, k := range sorted[at:stop] {
			cursors[k] = s.cursors[k]
		}
		p := params{"from": from, "cursors": cursors, "read": true, "limit": 4096, "steps": 1024}
		if stop < len(sorted) {
			p["upto"] = sorted[stop-1]
		}
		after, ok, e := s.page(ctx, p, d)
		if e != nil || !ok {
			return e
		}
		if d.bytes >= persistObjectBytes {
			if e := s.flush(ctx, d, s.table, nil); e != nil {
				return e
			}
			d = newDraft()
		}
		if after.IsNil() {
			break
		}
		next, e := after.ToString()
		if e != nil {
			return errReply
		}
		// No progress means every base up to the window's end is empty. Move the window.
		if next == from {
			at = stop
			continue
		}
		from = next
		key := from
		if !strings.HasSuffix(from, "~") {
			if b := persistBase.FindString(from); b != "" {
				key = b
			}
		}
		for at < len(sorted) && sorted[at] < key {
			at++
		}
	}
	if e := s.flush(ctx, d, s.table, nil); e != nil {
		return e
	}
	s.discover = started + s.w.s.age
	return nil
}

// flush writes one object, then records its members. A failed write leaves cursors and dues unchanged.
func (s *shardPersist) flush(ctx context.Context, d *persistDraft, table *fingerprints, live map[uint32]bool) error {
	n := persistNone
	if len(d.entries) > 0 || len(d.frames) > 0 {
		sources, e := s.resolve(ctx, d.gids)
		if e != nil {
			return e
		}
		body, e := encodePersist(s.shard, sources, d)
		if e != nil {
			return e
		}
		s.seq++
		key := fmt.Sprintf("%s%s/%010d", s.prefix, s.epoch, s.seq)
		write, cancel := context.WithTimeout(ctx, time.Minute)
		e = s.w.s.store.Put(write, key, s.w.s.seal(key, body))
		cancel()
		if e != nil {
			s.orphaned = true
			return e
		}
		n = uint32(s.seq)
		s.objects[n] = key
		if live != nil {
			live[n] = true
		}
	}
	for _, h := range d.marks {
		table.set(h, n)
	}
	if table != s.table {
		return nil
	}
	for base, member := range d.cursors {
		s.cursors[base] = member
	}
	s.schedule(d.dues)
	return nil
}

func (s *shardPersist) resolve(ctx context.Context, gids []string) ([]any, error) {
	var missing []string
	for _, gid := range gids {
		if _, ok := s.sources[gid]; !ok {
			missing = append(missing, gid)
		}
	}
	if len(missing) > 0 {
		m, e := s.c.run(ctx, "p:sources", params{"gids": missing}, nil)
		if e != nil {
			return nil, e
		}
		rows, e := m.ToArray()
		if e != nil || len(rows) != len(missing) {
			return nil, errReply
		}
		for i, r := range rows {
			pair, e := r.ToArray()
			if e != nil || len(pair) != 2 {
				return nil, errReply
			}
			raw, _ := pair[0].ToString()
			var row Object
			var src any
			if raw != "" && json.Unmarshal([]byte(raw), &row) == nil && str(row["name"]) != "" {
				lane := text(row["lane"])
				if row["lane"] == nil {
					if _, ok := s.names[missing[i]]; !ok {
						if e := s.loadNames(ctx); e != nil {
							return nil, e
						}
					}
					lane = s.names[missing[i]]
				}
				if lane != "" {
					var filters any = false
					if f, e := pair[1].ToString(); e == nil && f != "" {
						filters = f
					}
					src = []any{lane, row["name"], raw, filters}
				}
			}
			s.sources[missing[i]] = src
		}
	}
	out := make([]any, len(gids))
	for i, gid := range gids {
		out[i] = s.sources[gid]
	}
	return out, nil
}

// loadNames maps gids to lanes for subscriptions created before rows stored their lane.
func (s *shardPersist) loadNames(ctx context.Context) error {
	names := map[string]string{}
	for cursor := "0"; ; {
		m, e := s.c.run(ctx, "p:names", params{"cursor": cursor}, nil)
		if e != nil {
			return e
		}
		a, e := m.ToArray()
		if e != nil || len(a) != 2 {
			return errReply
		}
		cursor, _ = a[0].ToString()
		flat, e := a[1].AsStrSlice()
		if e != nil {
			return e
		}
		for i := 0; i+1 < len(flat); i += 2 {
			field := flat[i]
			if split := strings.IndexByte(field[min(2, len(field)):], ':') + 2; split >= 2 {
				names[flat[i+1]] = field[2:split]
			}
		}
		if cursor == "0" {
			break
		}
	}
	s.names = names
	return nil
}

// sweep reconciles every old member: save stragglers, then delete objects with no live member.
func (s *shardPersist) sweep(ctx context.Context) error {
	started := nowMS()
	table := newFingerprints()
	cursors := map[string]string{}
	live := map[uint32]bool{}
	var stray []string
	from, d := "", newDraft()
	for {
		m, e := s.c.run(ctx, "p:scan", params{"token": s.token, "epoch": s.epoch, "age": s.w.s.age, "ttl": s.w.s.ttl,
			"from": from, "limit": 8192, "steps": 2048, "entries": 1}, nil)
		if e != nil {
			return e
		}
		a, e := m.ToArray()
		if e != nil {
			return e
		}
		if len(a) == 1 {
			s.reset()
			return nil
		}
		if len(a) != 5 {
			return errReply
		}
		s.renewAt = nowMS() + s.w.s.ttl/3
		members, _ := a[1].AsBytes()
		dues, e := a[4].AsStrSlice()
		if e != nil {
			return e
		}
		s.schedule(dues)
		last, lastMember := "", ""
		walkMembers(members, func(member []byte, base int) {
			h := fingerprint(member)
			if n := s.table.get(h); n != 0 {
				table.set(h, n)
				live[n] = true
			} else {
				stray = append(stray, string(member))
			}
			if prefix := string(member[:base]); prefix != last {
				if last != "" {
					cursors[last] = lastMember
				}
				last = prefix
			}
			lastMember = string(member)
		})
		if last != "" {
			cursors[last] = lastMember
		}
		if len(stray) >= 1024 || a[0].IsNil() {
			// Strays share objects up to the size limit.
			for len(stray) > 0 {
				read := len(d.marks)
				_, ok, e := s.page(ctx, params{"members": stray[:min(len(stray), 4096)]}, d)
				if e != nil || !ok {
					return e
				}
				stray = stray[len(d.marks)-read:]
				if d.bytes >= persistObjectBytes {
					if e := s.flush(ctx, d, table, live); e != nil {
						return e
					}
					d = newDraft()
				}
			}
		}
		if a[0].IsNil() {
			break
		}
		if from, e = a[0].ToString(); e != nil {
			return errReply
		}
	}
	if e := s.flush(ctx, d, table, live); e != nil {
		return e
	}
	s.table, s.cursors, s.discover = table, cursors, started+s.w.s.age
	// Set before the deletes, so a delete that keeps failing cannot force a full sweep on every tick.
	now := nowMS()
	s.nextSweep = now + max(s.w.s.sweep, 10*(now-started))
	var dead []string
	var gone []uint32
	for n, key := range s.objects {
		if !live[n] {
			gone = append(gone, n)
			dead = append(dead, key)
		}
	}
	// This sweep may have moved their jobs to newer objects. A recovery that began meanwhile does not know those.
	if len(dead) > 0 {
		if held, e := s.renew(ctx, true); !held || e != nil {
			return e
		}
	}
	// A failed delete keeps the objects listed, so the next sweep retries them.
	if e := s.remove(ctx, dead); e != nil {
		return e
	}
	for _, n := range gone {
		delete(s.objects, n)
	}
	aged := s.cleanups > 0 && started >= s.started+s.w.s.age
	if aged || s.orphaned {
		// Keys listed while this epoch still holds the marker cannot belong to a later epoch.
		keys, e := s.w.s.store.List(ctx, s.prefix)
		if e != nil {
			return e
		}
		if held, e := s.renew(ctx, true); !held || e != nil {
			return e
		}
		mine := map[string]bool{}
		for _, key := range s.objects {
			mine[key] = true
		}
		own := s.prefix + s.epoch + "/"
		// Older epochs go only after this one has saved every job they hold.
		keys = slices.DeleteFunc(keys, func(k string) bool { return mine[k] || !aged && !strings.HasPrefix(k, own) })
		if e := s.remove(ctx, keys); e != nil {
			return e
		}
		s.orphaned = false
		if aged {
			if s.cleanups--; s.cleanups == 0 {
				if _, e := s.c.run(ctx, "p:progress", params{"clear": true, "epoch": s.epoch}, persistProgress); e != nil {
					return e
				}
			}
		}
	}
	s.sources, s.names = map[string]any{}, nil
	return nil
}

func (s *shardPersist) remove(ctx context.Context, keys []string) error {
	if store, ok := s.w.s.store.(*S3PersistenceStore); ok {
		for len(keys) > 1 {
			n := min(1000, len(keys))
			done, err := store.deleteBatch(ctx, keys[:n])
			if err != nil {
				return err
			}
			if !done {
				break
			}
			keys = keys[n:]
		}
	}
	for i := 0; i < len(keys); i += 16 {
		part := keys[i:min(i+16, len(keys))]
		errs := make([]error, len(part))
		var wg sync.WaitGroup
		for j, key := range part {
			wg.Add(1)
			go func() {
				defer wg.Done()
				// step's recover cannot reach this goroutine.
				defer func() {
					if r := recover(); r != nil {
						errs[j] = fmt.Errorf("tammar: deleting %s panicked: %v", key, r)
					}
				}()
				end, cancel := context.WithTimeout(ctx, 30*time.Second)
				defer cancel()
				errs[j] = s.w.s.store.Delete(end, key)
			}()
		}
		wg.Wait()
		if e := errors.Join(errs...); e != nil {
			return e
		}
	}
	return nil
}
