package tammar

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	"github.com/valkey-io/valkey-go"
)

const (
	testURL = "redis://127.0.0.1:6379"
	mockS3  = "http://127.0.0.1:4569"
)

var bg = context.Background()

func container(t testing.TB) {
	if os.Getenv("TAMMAR_TEST_CONTAINER") != "1" {
		t.Skip("set TAMMAR_TEST_CONTAINER=1")
	}
}

func check(t testing.TB, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}

func namespace() string {
	b := make([]byte, 8)
	rand.Read(b)
	return "gopersist" + hex.EncodeToString(b)
}

func job(at time.Time) Event {
	b := make([]byte, 48)
	rand.Read(b)
	return Event{ID: uuid.NewString(), Type: "job", Payload: b, ScheduledAt: at}
}

func open(t testing.TB, name string, store PersistenceStore, edit func(*DistributedOptions)) *DistributedClient {
	t.Helper()
	zero := 0
	o := DistributedOptions{URL: testURL, Namespace: name, MaintenanceIntervalMS: &zero}
	if store != nil {
		o.Persistence = &PersistenceOptions{Store: store, AgeMS: 20, IntervalMS: 3600000, SweepMS: 3600000}
	}
	if edit != nil {
		edit(&o)
	}
	q, e := OpenDistributed(bg, o)
	check(t, e)
	t.Cleanup(func() {
		q.Close()
		// Tests share one Valkey, so each leaves no keys behind.
		c, e := valkey.NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}, DisableCache: true})
		if e == nil {
			defer c.Close()
			if keys, _ := c.Do(bg, c.B().Keys().Pattern("{tammar:"+name+"*").Build()).AsStrSlice(); len(keys) > 0 {
				c.Do(bg, c.B().Del().Key(keys...).Build())
			}
		}
	})
	return q
}

func raw(t *testing.T) valkey.Client {
	c, e := valkey.NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}, DisableCache: true})
	check(t, e)
	t.Cleanup(c.Close)
	return c
}

// wipe loses every key of the namespace, as a failed cache node would.
func wipe(t *testing.T, c valkey.Client, name string) {
	keys, e := c.Do(bg, c.B().Keys().Pattern("{tammar:"+name+"*").Build()).AsStrSlice()
	check(t, e)
	if len(keys) > 0 {
		check(t, c.Do(bg, c.B().Del().Key(keys...).Build()).Error())
	}
}

func drain(t *testing.T, q *DistributedClient, lane int64, group string) []Delivery {
	t.Helper()
	return drainWithLimit(t, q, lane, group, 1)
}

// drainPacked checks every restored delivery with one claim and ACK per batch.
func drainPacked(t *testing.T, q *DistributedClient, group string) []Delivery {
	t.Helper()
	return drainWithLimit(t, q, 1, group, 64)
}

func drainWithLimit(t *testing.T, q *DistributedClient, lane int64, group string, limit int) []Delivery {
	t.Helper()
	var seen []Delivery
	for _, scheduled := range []bool{false, true} {
		for {
			rows, e := q.ConsumeEvents(bg, lane, group, limit, ReadOptions{Scheduled: scheduled})
			check(t, e)
			if len(rows) == 0 {
				break
			}
			ackBatch(t, q, lane, group, rows)
			seen = append(seen, rows...)
		}
	}
	return seen
}

func ackBatch(t *testing.T, q *DistributedClient, lane int64, group string, rows []Delivery) {
	t.Helper()
	if len(rows) == 0 {
		return
	}
	receipts := make([]string, len(rows))
	for i, row := range rows {
		receipts[i] = row.Receipt
	}
	n, e := q.AckEvents(bg, lane, group, receipts)
	check(t, e)
	if n != len(rows) {
		t.Fatalf("acknowledged %d of %d deliveries", n, len(rows))
	}
}

func ids[T Event | Delivery](rows []T) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		switch v := any(r).(type) {
		case Event:
			out[i] = v.ID
		case Delivery:
			out[i] = v.ID
		}
	}
	slices.Sort(out)
	return out
}

func same(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("got %v\nwant %v", got, want)
	}
}

func count(m *MemoryPersistenceStore) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.objects)
}

func persist(t *testing.T, q *DistributedClient, sweep bool) {
	t.Helper()
	check(t, q.MaintainPersistence(bg, sweep))
}

func TestPersistenceOffByDefault(t *testing.T) {
	container(t)
	name := namespace()
	c := raw(t)
	q := open(t, name, nil, nil)
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	_, e = q.PublishEvent(bg, 1, job(time.Time{}), 0)
	check(t, e)
	if e := c.Do(bg, c.B().Hget().Key("{tammar:"+name+"}:groups").Field("#persist").Build()).Error(); !valkey.IsValkeyNil(e) {
		t.Fatal("marker written without persistence")
	}
	if e := q.MaintainPersistence(bg, false); e == nil || !strings.Contains(e.Error(), "not configured") {
		t.Fatal(e)
	}
}

func TestPersistenceRecoversLostNamespace(t *testing.T) {
	container(t)
	name := namespace()
	store := NewMemoryPersistenceStore()
	c := raw(t)
	q := open(t, name, store, nil)
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{MaxRetries: 3, AckTimeoutMS: 60000})
	check(t, e)
	_, e = q.CreateConsumerGroup(bg, 1, "b", ConsumerOptions{})
	check(t, e)
	_, e = q.CreateConsumerGroup(bg, 2, "solo", ConsumerOptions{Filters: []string{"job"}})
	check(t, e)
	shared := []Event{job(time.Time{}), job(time.Time{}), job(time.Time{})}
	// A compressible payload exercises the encoded path.
	shared[2].Payload = bytes.Repeat([]byte("tammar "), 300)
	solo := []Event{job(time.Time{}), job(time.Now().Add(-time.Minute))}
	for _, x := range shared {
		_, e = q.PublishEvent(bg, 1, x, 0)
		check(t, e)
	}
	_, e = q.PublishEvent(bg, 2, solo[0], 0)
	check(t, e)
	persist(t, q, false)
	if count(store) != 0 {
		t.Fatal("young jobs were saved")
	}
	_, e = q.PublishEvent(bg, 2, solo[1], 0)
	check(t, e)
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)
	if count(store) != 1 {
		t.Fatal("expected one object, got", count(store))
	}
	// A job finished before the loss can return, but none of the waiting ones may be lost.
	if len(drain(t, q, 1, "b")) == 0 {
		t.Fatal("nothing to drain")
	}
	persist(t, q, false)
	if count(store) != 1 {
		t.Fatal("a scan saved old members again")
	}

	wipe(t, c, name)
	peer := open(t, name, store, nil)
	persist(t, peer, false)
	a := drain(t, peer, 1, "a")
	same(t, ids(a), ids(shared))
	for _, row := range a {
		i := slices.IndexFunc(shared, func(x Event) bool { return x.ID == row.ID })
		if !bytes.Equal(row.Payload, shared[i].Payload) {
			t.Fatal("payload changed")
		}
	}
	same(t, ids(drain(t, peer, 1, "b")), ids(shared))
	same(t, ids(drain(t, peer, 2, "solo")), ids(solo))
	if e := c.Do(bg, c.B().Hget().Key("{tammar:"+name+"}:groups").Field("#persist").Build()).Error(); e != nil {
		t.Fatal("no marker after recovery")
	}
}

func TestPersistenceSweepSavesStraggler(t *testing.T) {
	container(t)
	name := namespace()
	store := NewMemoryPersistenceStore()
	c := raw(t)
	q := open(t, name, store, nil)
	zero := 0
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{AckTimeoutMS: 10, MaxRetries: 5, RetryDelayMS: &zero})
	check(t, e)
	early := job(time.Time{})
	_, e = q.PublishEvent(bg, 1, early, 0)
	check(t, e)
	d, e := q.ConsumeEvent(bg, 1, "a", ReadOptions{})
	check(t, e)
	if d == nil || d.ID != early.ID {
		t.Fatal("expected the early job")
	}
	time.Sleep(30 * time.Millisecond)
	late := job(time.Time{})
	_, e = q.PublishEvent(bg, 1, late, 0)
	check(t, e)
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)
	if count(store) != 1 {
		t.Fatal("expected one object")
	}
	// The expired lease requeues the early job at its old deadline, behind the scan cursor.
	_, e = q.MaintainConsumerEvents(bg, 2048)
	check(t, e)
	persist(t, q, false)
	if count(store) != 1 {
		t.Fatal("a scan looked behind its cursor")
	}
	persist(t, q, true)
	if count(store) != 2 {
		t.Fatal("the sweep missed the straggler")
	}

	wipe(t, c, name)
	peer := open(t, name, store, nil)
	persist(t, peer, false)
	same(t, ids(drain(t, peer, 1, "a")), ids([]Event{early, late}))
	time.Sleep(40 * time.Millisecond)
	persist(t, peer, true)
	if count(store) != 0 {
		t.Fatal("finished objects or the old epoch remain:", count(store))
	}
}

func TestPersistencePackedBatches(t *testing.T) {
	container(t)
	name := namespace()
	store := NewMemoryPersistenceStore()
	c := raw(t)
	q := open(t, name, store, nil)
	for _, g := range []string{"a", "b"} {
		_, e := q.CreateConsumerGroup(bg, 3, g, ConsumerOptions{})
		check(t, e)
	}
	batch := make([]Event, 50)
	for i := range batch {
		batch[i] = job(time.Time{})
	}
	_, e := q.PublishEvents(bg, 3, batch, 0)
	check(t, e)
	// Items scheduled apart are saved one by one.
	spread := make([]Event, 5)
	for i := range spread {
		spread[i] = job(time.Now().Add(-time.Duration(i+1) * time.Second))
	}
	_, e = q.PublishEvents(bg, 3, spread, 0)
	check(t, e)
	_, e = q.PublishEvent(bg, 3, job(time.Now().Add(time.Hour)), 0)
	check(t, e)
	// Part of a frame is already claimed. Only the rest is saved.
	claimed, e := q.ConsumeEvents(bg, 3, "b", 1, ReadOptions{})
	check(t, e)
	if len(claimed) != 1 {
		t.Fatal("nothing claimed")
	}
	_, e = q.AckEvent(bg, 3, "b", claimed[0].Receipt)
	check(t, e)
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)

	wipe(t, c, name)
	peer := open(t, name, store, nil)
	persist(t, peer, false)
	all := append(slices.Clone(batch), spread...)
	same(t, ids(drain(t, peer, 3, "a")), ids(all))
	rest := slices.DeleteFunc(all, func(x Event) bool { return x.ID == claimed[0].ID })
	same(t, ids(drain(t, peer, 3, "b")), ids(rest))
}

func TestPersistenceLeaseTakeover(t *testing.T) {
	container(t)
	name := namespace()
	store := NewMemoryPersistenceStore()
	a := open(t, name, store, nil)
	persist(t, a, false)
	b := open(t, name, store, nil)
	_, e := a.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	for range 3 {
		_, e = a.PublishEvent(bg, 1, job(time.Time{}), 0)
		check(t, e)
	}
	time.Sleep(40 * time.Millisecond)
	persist(t, a, false)
	persist(t, b, false)
	if count(store) != 1 {
		t.Fatal("two holders saved the shard")
	}
	keys, _ := store.List(bg, "")
	check(t, a.Close())
	persist(t, b, false)
	if count(store) != 2 {
		t.Fatal("the new holder did not save its epoch")
	}
	time.Sleep(40 * time.Millisecond)
	persist(t, b, true)
	if now, _ := store.List(bg, ""); len(now) != 1 || now[0] == keys[0] {
		t.Fatal("the previous epoch remains:", now)
	}
}

func TestPersistenceSkipsDamagedObject(t *testing.T) {
	skipsDamage(t, func([]byte) []byte { return []byte("not an object") })
}

func TestPersistenceSkipsDamagedPayload(t *testing.T) {
	skipsDamage(t, damagePayload)
}

// crafted builds an object around a hand-written header.
func crafted(header, bodies string) []byte {
	raw := binary.BigEndian.AppendUint32([]byte(persistMagic), uint32(len(header)))
	return append(append(raw, header...), bodies...)
}

// These objects once panicked the persistence goroutine. They must be reported and skipped.
func TestPersistenceSkipsCraftedObject(t *testing.T) {
	for name, header := range map[string]string{
		"empty entry": `{"shard":0,"sources":[],"sizes":[],"entries":[[]],"frames":[]}`,
		"huge size":   `{"shard":0,"sources":[],"sizes":[9223372036854775807],"entries":[],"frames":[]}`,
		"short ID": `{"shard":0,"sources":[["1","a","{\"name\":\"a\",\"lane\":\"1\"}",false]],"sizes":[1],` +
			`"entries":[[["x","job",false,false,0,false,false,false,false,false],1,1]],"frames":[]}`,
	} {
		t.Run(name, func(t *testing.T) { skipsDamage(t, func([]byte) []byte { return crafted(header, "p") }) })
	}
}

type panicStore struct{ *MemoryPersistenceStore }

func (panicStore) Get(context.Context, string) ([]byte, error) { panic("store bug") }

func TestPersistenceReportsPanic(t *testing.T) {
	container(t)
	name := namespace()
	store := NewMemoryPersistenceStore()
	c := raw(t)
	q := open(t, name, store, nil)
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	_, e = q.PublishEvent(bg, 1, job(time.Time{}), 0)
	check(t, e)
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)
	wipe(t, c, name)
	// The background pass meets the panic first. The process survives and reports it.
	reported := make(chan error, 8)
	peer := open(t, name, panicStore{store}, func(o *DistributedOptions) { o.OnIdleError = func(e error) { reported <- e } })
	select {
	case e := <-reported:
		if !strings.Contains(e.Error(), "store bug") {
			t.Fatal(e)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("panic not reported")
	}
	if e := peer.MaintainPersistence(bg, false); e == nil || !strings.Contains(e.Error(), "store bug") {
		t.Fatal("a later pass did not report the panic:", e)
	}
}

func TestMemoryPersistenceStoreZeroValue(t *testing.T) {
	var m MemoryPersistenceStore
	check(t, m.Put(bg, "k", []byte("v")))
	if b, _ := m.Get(bg, "k"); string(b) != "v" {
		t.Fatal(b)
	}
}

// A long pause lets the lease lapse. Without a new holder, the shard keeps its epoch and saved objects.
func TestPersistenceLapsedLeaseKeepsEpoch(t *testing.T) {
	container(t)
	name := namespace()
	store := NewMemoryPersistenceStore()
	c := raw(t)
	q := manual(t, name, store, 60000, nil)
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	groups := "{tammar:" + name + "}:groups"
	field := func(f string) string {
		v, e := c.Do(bg, c.B().Hget().Key(groups).Field(f).Build()).ToString()
		check(t, e)
		return v
	}
	lapse := func() {
		lease := field("#persist:lease")
		check(t, c.Do(bg, c.B().Hset().Key(groups).FieldValue().FieldValue("#persist:lease", lease[:strings.LastIndexByte(lease, '|')]+"|1").Build()).Error())
	}
	old := func() {
		_, e := q.PublishEvent(bg, 1, job(time.Now().Add(-2*time.Minute)), 0)
		check(t, e)
	}
	old()
	persist(t, q, false)
	marker := field("#persist")
	lapse()
	old()
	persist(t, q, true)
	keys, _ := store.List(bg, "")
	if field("#persist") != marker || len(keys) != 2 {
		t.Fatalf("marker %s -> %s, objects %v", marker, field("#persist"), keys)
	}
	for _, k := range keys {
		if !strings.Contains(k, "/"+marker+"/") {
			t.Fatal("object outside the epoch:", k)
		}
	}
	// An idle pass sends no scan, so it renews the lease itself.
	lapse()
	q.persistence.mu.Lock()
	q.persistence.shards[0].renewAt = 0
	q.persistence.mu.Unlock()
	persist(t, q, false)
	if strings.HasSuffix(field("#persist:lease"), "|1") || field("#persist") != marker {
		t.Fatal("the idle pass did not renew the lease:", field("#persist:lease"))
	}
}

func TestPersistenceLargePayloadsSplitObjects(t *testing.T) {
	container(t)
	store := NewMemoryPersistenceStore()
	q := open(t, namespace(), store, nil)
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	for range 20 {
		x := job(time.Time{})
		x.Payload = make([]byte, 1<<20)
		rand.Read(x.Payload)
		_, e = q.PublishEvent(bg, 1, x, 0)
		check(t, e)
	}
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)
	store.mu.Lock()
	defer store.mu.Unlock()
	var sizes []int
	for _, b := range store.objects {
		sizes = append(sizes, len(b))
	}
	if len(sizes) != 3 || slices.Max(sizes) > 9<<20 {
		t.Fatal("object sizes:", sizes)
	}
}

// manual opens a client whose persistence runs only through MaintainPersistence.
func manual(t *testing.T, name string, store PersistenceStore, age int64, edit func(*DistributedOptions)) *DistributedClient {
	q := open(t, name, nil, edit)
	restart(t, q, store, age)
	return q
}

// restart gives the client a new persistence worker, as a new process would have.
func restart(t *testing.T, q *DistributedClient, store PersistenceStore, age int64) {
	settings, e := persistenceSettings(&PersistenceOptions{Store: store, AgeMS: age, IntervalMS: 3600000, SweepMS: 3600000})
	check(t, e)
	q.persistence = &persistWorker{q: q, s: settings, shards: map[int]*shardPersist{}}
}

// restores sends each call of op (e:restore by default) through fail, which may answer it with an error, then calls after.
type restores struct {
	valkey.Client
	op    string
	fail  func(Object) bool
	after func()
}

func (r *restores) Do(ctx context.Context, cmd valkey.Completed) valkey.ValkeyResult {
	if args := cmd.Commands(); len(args) > 4 {
		if n, e := strconv.Atoi(args[2]); e == nil && len(args) > 4+n && args[3+n] == cmp.Or(r.op, "e:restore") {
			var p Object
			json.Unmarshal([]byte(args[4+n]), &p)
			if r.fail != nil && r.fail(p) {
				return r.Client.Do(ctx, r.Client.B().Arbitrary("TAMMAR.LOST").Build())
			}
			defer func() {
				if r.after != nil {
					r.after()
				}
			}()
		}
	}
	return r.Client.Do(ctx, cmd)
}

func TestPersistenceInterruptedRecovery(t *testing.T) {
	container(t)
	name := namespace()
	store := NewMemoryPersistenceStore()
	c := raw(t)
	q := open(t, name, store, nil)
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	jobs := make([]Event, 600)
	for i := range jobs {
		jobs[i] = job(time.Time{})
		_, e = q.PublishEvent(bg, 1, jobs[i], 0)
		check(t, e)
	}
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)
	check(t, q.Close())
	wipe(t, c, name)
	// No background loop, so every pass runs here through a connection that loses restores.
	peer := manual(t, name, store, 20, nil)
	db, calls := peer.nodes[0].db, 0
	peer.nodes[0].db = &restores{Client: db, fail: func(Object) bool { calls++; return calls > 1 }}
	if e := peer.MaintainPersistence(bg, false); e == nil || !strings.Contains(e.Error(), "TAMMAR.LOST") {
		t.Fatal("expected the lost restore:", e)
	}
	// Jobs finished in between must not return when the recovery continues.
	first := drain(t, peer, 1, "a")
	if len(first) != 256 {
		t.Fatal("first batch:", len(first))
	}
	peer.nodes[0].db = db
	persist(t, peer, false)
	same(t, ids(append(first, drain(t, peer, 1, "a")...)), ids(jobs))
}

type flakyStore struct {
	*MemoryPersistenceStore
	failDelete, failPut atomic.Bool
}

func (f *flakyStore) Delete(ctx context.Context, key string) error {
	if f.failDelete.Load() {
		return errors.New("delete failed")
	}
	return f.MemoryPersistenceStore.Delete(ctx, key)
}

// Put fails once after failPut is set.
func (f *flakyStore) Put(ctx context.Context, key string, body []byte) error {
	if f.failPut.CompareAndSwap(true, false) {
		return errors.New("put failed")
	}
	return f.MemoryPersistenceStore.Put(ctx, key, body)
}

// A failed delete keeps the object tracked, so a later sweep deletes it.
func TestPersistenceRetriesFailedDelete(t *testing.T) {
	container(t)
	store := &flakyStore{MemoryPersistenceStore: NewMemoryPersistenceStore()}
	q := open(t, namespace(), store, nil)
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	_, e = q.PublishEvent(bg, 1, job(time.Time{}), 0)
	check(t, e)
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)
	drain(t, q, 1, "a")
	store.failDelete.Store(true)
	if e := q.MaintainPersistence(bg, true); e == nil {
		t.Fatal("expected the failed delete")
	}
	store.failDelete.Store(false)
	persist(t, q, true)
	if n := count(store.MemoryPersistenceStore); n != 0 {
		t.Fatal("the finished object remains:", n)
	}
}

func TestPersistenceTwoEpochsRunOnce(t *testing.T) {
	container(t)
	name := namespace()
	store := NewMemoryPersistenceStore()
	c := raw(t)
	a := open(t, name, store, nil)
	_, e := a.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	x := job(time.Time{})
	_, e = a.PublishEvent(bg, 1, x, 0)
	check(t, e)
	time.Sleep(40 * time.Millisecond)
	persist(t, a, false)
	check(t, a.Close())
	b := open(t, name, store, nil)
	persist(t, b, false)
	if n := count(store); n != 2 {
		t.Fatal("objects:", n)
	}
	check(t, b.Close())
	wipe(t, c, name)
	peer := manual(t, name, store, 20, nil)
	var seen []Delivery
	first := true
	// The job finishes between the two objects.
	peer.nodes[0].db = &restores{Client: peer.nodes[0].db, after: func() {
		if first {
			first = false
			seen = drain(t, peer, 1, "a")
		}
	}}
	persist(t, peer, false)
	same(t, ids(append(seen, drain(t, peer, 1, "a")...)), []string{x.ID})
}

func TestPersistenceFailedWriteKeepsRecovered(t *testing.T) {
	container(t)
	name := namespace()
	store := &flakyStore{MemoryPersistenceStore: NewMemoryPersistenceStore()}
	c := raw(t)
	q := open(t, name, store, nil)
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	_, e = q.PublishEvent(bg, 1, job(time.Time{}), 0)
	check(t, e)
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)
	saved, _ := store.List(bg, "")
	check(t, q.Close())
	wipe(t, c, name)
	// Restored jobs stay young for a minute, so only the recovered object holds them.
	peer := manual(t, name, store, 60000, nil)
	persist(t, peer, false)
	_, e = peer.PublishEvent(bg, 1, job(time.Now().Add(-2*time.Minute)), 0)
	check(t, e)
	store.failPut.Store(true)
	if e := peer.MaintainPersistence(bg, true); e == nil || !strings.Contains(e.Error(), "put failed") {
		t.Fatal("expected the failed put:", e)
	}
	persist(t, peer, true)
	keys, _ := store.List(bg, "")
	for _, k := range saved {
		if !slices.Contains(keys, k) {
			t.Fatal("a recovered object was deleted:", k, keys)
		}
	}
}

func TestPersistenceStraysShareObjects(t *testing.T) {
	container(t)
	store := NewMemoryPersistenceStore()
	// Without batching, each job is its own member.
	q := manual(t, namespace(), store, 20, func(o *DistributedOptions) { o.Extra = Object{"autoBatch": false} })
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	for range 3000 {
		_, e = q.PublishEvent(bg, 1, job(time.Time{}), 0)
		check(t, e)
	}
	time.Sleep(40 * time.Millisecond)
	persist(t, q, true)
	if n := count(store); n != 1 {
		t.Fatal("objects:", n)
	}
}

// damagePayload marks the first payload as a packed frame, so that only its decoding fails.
func damagePayload(raw []byte) []byte {
	end := 21 + int(binary.BigEndian.Uint32(raw[17:21]))
	d := json.NewDecoder(bytes.NewReader(raw[21:end]))
	d.UseNumber()
	var h map[string]any
	if d.Decode(&h) != nil {
		panic("invalid header")
	}
	h["entries"].([]any)[0].([]any)[0].([]any)[9] = 0
	body, _ := json.Marshal(h)
	return slices.Concat(raw[:17], binary.BigEndian.AppendUint32(nil, uint32(len(body))), body, raw[end:])
}

func skipsDamage(t *testing.T, damage func([]byte) []byte) {
	container(t)
	name := namespace()
	store := NewMemoryPersistenceStore()
	c := raw(t)
	q := open(t, name, store, nil)
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	first, second := job(time.Time{}), job(time.Time{})
	for _, x := range []Event{first, second} {
		_, e = q.PublishEvent(bg, 1, x, 0)
		check(t, e)
		time.Sleep(40 * time.Millisecond)
		persist(t, q, false)
	}
	keys, _ := store.List(bg, "")
	if len(keys) != 2 {
		t.Fatal("expected two objects")
	}
	old, e := store.Get(bg, keys[0])
	check(t, e)
	check(t, store.Put(bg, keys[0], damage(old)))
	wipe(t, c, name)
	var mu sync.Mutex
	var errs []error
	peer := open(t, name, store, func(o *DistributedOptions) {
		o.OnIdleError = func(e error) { mu.Lock(); errs = append(errs, e); mu.Unlock() }
	})
	persist(t, peer, false)
	same(t, ids(drain(t, peer, 1, "a")), []string{second.ID})
	mu.Lock()
	defer mu.Unlock()
	if len(errs) == 0 || !strings.Contains(errs[0].Error(), "damaged") {
		t.Fatal("damage not reported:", errs)
	}
}

func TestPersistenceSharded(t *testing.T) {
	container(t)
	name := namespace()
	store := NewMemoryPersistenceStore()
	c := raw(t)
	shards := func(o *DistributedOptions) { o.URL, o.Shards = "", []string{testURL, testURL, testURL} }
	q := open(t, name, store, shards)
	for _, g := range []string{"a", "b"} {
		_, e := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{})
		check(t, e)
	}
	var all []Event
	for range 20 {
		x := job(time.Time{})
		_, e := q.PublishEvent(bg, 1, x, 0)
		check(t, e)
		all = append(all, x)
	}
	batch := make([]Event, 30)
	for i := range batch {
		batch[i] = job(time.Time{})
	}
	_, e := q.PublishEvents(bg, 1, batch, 0)
	check(t, e)
	all = append(all, batch...)
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)
	if keys, _ := store.List(bg, name+"/"); len(keys) != 3 {
		t.Fatal("expected one object per shard:", keys)
	}
	wipe(t, c, name)
	peer := open(t, name, store, shards)
	persist(t, peer, false)
	same(t, ids(drain(t, peer, 1, "a")), ids(all))
	same(t, ids(drain(t, peer, 1, "b")), ids(all))
}

type memorySink struct {
	mu    sync.Mutex
	pages map[string][]byte
}

func (m *memorySink) Put(_ context.Context, o Object, body io.ReadSeeker) error {
	b, e := io.ReadAll(body)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pages[str(o["key"])] = b
	return e
}
func (m *memorySink) Verify(_ context.Context, o Object) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.pages[str(o["key"])]
	return ok, nil
}
func (m *memorySink) DeleteExpired(context.Context, Object) error { return nil }
func (m *memorySink) ReadPage(_ context.Context, o Object) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pages[str(o["key"])], nil
}

func archiveA(t *testing.T, q *DistributedClient) {
	zero := int64(0)
	check(t, q.SetRetention(bg, Object{"kind": "consumer", "lane": int64(1), "group": "a"}, RetentionPolicy{Action: "archive", AfterMS: &zero}))
}

func archived(t *testing.T, q *DistributedClient, want int) {
	t.Helper()
	r, e := q.MaintainRetention(bg, 8)
	check(t, e)
	if r.Archived != want {
		t.Fatalf("archived %d, want %d", r.Archived, want)
	}
}

func restored(t *testing.T, q *DistributedClient, want RestoreResult) {
	t.Helper()
	r, e := q.RestoreConsumerGroup(bg, 1, "a")
	check(t, e)
	if r != want {
		t.Fatalf("restored %+v, want %+v", r, want)
	}
}

func withSink(sink ArchiveSink) func(*DistributedOptions) {
	return func(o *DistributedOptions) { o.ArchiveSink = sink }
}

func TestRestoreOnResume(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, withSink(&memorySink{pages: map[string][]byte{}}))
	for _, g := range []string{"a", "b"} {
		_, e := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{})
		check(t, e)
	}
	archiveA(t, q)
	singles := []Event{job(time.Time{}), job(time.Time{}), job(time.Time{})}
	for _, x := range singles {
		_, e := q.PublishEvent(bg, 1, x, 0)
		check(t, e)
	}
	packed := []Event{job(time.Time{}), job(time.Time{}), job(time.Time{}), job(time.Time{})}
	_, e := q.PublishEvents(bg, 1, packed, 0)
	check(t, e)
	check(t, q.PauseConsumerGroup(bg, 1, "a"))
	archived(t, q, 7)
	newer := job(time.Time{})
	_, e = q.PublishEvent(bg, 1, newer, 0)
	check(t, e)
	check(t, q.ResumeConsumerGroup(bg, 1, "a", ResumeOptions{Restore: true}))
	// Packed events stay live for b, so they wait until b finishes them.
	var first []string
	for {
		d, e := q.ConsumeEvent(bg, 1, "a", ReadOptions{})
		check(t, e)
		if d == nil {
			break
		}
		first = append(first, d.ID)
		_, e = q.AckEvent(bg, 1, "a", d.Receipt)
		check(t, e)
	}
	if len(first) != 4 || !slices.Equal(first[:3], []string{singles[0].ID, singles[1].ID, singles[2].ID}) || first[3] != newer.ID {
		t.Fatal("unexpected order:", first)
	}
	if n := len(drain(t, q, 1, "b")); n != 8 {
		t.Fatal("b drained", n)
	}
	restored(t, q, RestoreResult{Restored: 4})
	same(t, ids(drain(t, q, 1, "a")), ids(packed))
	// Every page finished, so a later call restores nothing twice.
	restored(t, q, RestoreResult{})
}

func TestRestoreOnce(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, withSink(&memorySink{pages: map[string][]byte{}}))
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	archiveA(t, q)
	x := job(time.Time{})
	_, e = q.PublishEvent(bg, 1, x, 0)
	check(t, e)
	check(t, q.PauseConsumerGroup(bg, 1, "a"))
	archived(t, q, 1)
	check(t, q.ResumeConsumerGroup(bg, 1, "a", ResumeOptions{Restore: true}))
	same(t, ids(drain(t, q, 1, "a")), []string{x.ID})
	restored(t, q, RestoreResult{})
	// A second pause archives into a new list that only the next resume restores.
	check(t, q.PauseConsumerGroup(bg, 1, "a"))
	next := job(time.Time{})
	_, e = q.PublishEvent(bg, 1, next, 0)
	check(t, e)
	archived(t, q, 1)
	check(t, q.ResumeConsumerGroup(bg, 1, "a", ResumeOptions{Restore: true}))
	same(t, ids(drain(t, q, 1, "a")), []string{next.ID})
}

func TestRestoreSkipsDamagedPage(t *testing.T) {
	container(t)
	sink := &memorySink{pages: map[string][]byte{}}
	var mu sync.Mutex
	var errs []error
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.ArchiveSink = sink
		o.OnIdleError = func(e error) { mu.Lock(); errs = append(errs, e); mu.Unlock() }
	})
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	archiveA(t, q)
	_, e = q.PublishEvent(bg, 1, job(time.Time{}), 0)
	check(t, e)
	check(t, q.PauseConsumerGroup(bg, 1, "a"))
	archived(t, q, 1)
	sink.mu.Lock()
	for k := range sink.pages {
		sink.pages[k] = []byte("not a page")
	}
	sink.mu.Unlock()
	check(t, q.ResumeConsumerGroup(bg, 1, "a", ResumeOptions{Restore: true}))
	mu.Lock()
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "damaged archive page") {
		t.Fatal("damage not reported:", errs)
	}
	mu.Unlock()
	// The damaged page is done, so a later call does not read it again.
	restored(t, q, RestoreResult{})
	mu.Lock()
	defer mu.Unlock()
	if len(errs) != 1 {
		t.Fatal("the damaged page was read again:", errs)
	}
}

func TestRestoreAfterSecondPause(t *testing.T) {
	container(t)
	name := namespace()
	c := raw(t)
	q := open(t, name, nil, func(o *DistributedOptions) { o.ArchiveSink = &memorySink{pages: map[string][]byte{}} })
	for _, g := range []string{"a", "b"} {
		_, e := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{})
		check(t, e)
	}
	archiveA(t, q)
	packed := []Event{job(time.Time{}), job(time.Time{}), job(time.Time{}), job(time.Time{})}
	_, e := q.PublishEvents(bg, 1, packed, 0)
	check(t, e)
	check(t, q.PauseConsumerGroup(bg, 1, "a"))
	archived(t, q, 4)
	// b still holds the packed events, so the restore waits.
	check(t, q.ResumeConsumerGroup(bg, 1, "a", ResumeOptions{Restore: true}))
	check(t, q.PauseConsumerGroup(bg, 1, "a"))
	second := []Event{job(time.Time{}), job(time.Time{}), job(time.Time{})}
	for _, x := range second {
		_, e = q.PublishEvent(bg, 1, x, 0)
		check(t, e)
	}
	archived(t, q, 3)
	check(t, q.ResumeConsumerGroup(bg, 1, "a", ResumeOptions{Restore: true}))
	seen := drain(t, q, 1, "a")
	same(t, ids(seen), ids(second))
	drain(t, q, 1, "b")
	restored(t, q, RestoreResult{Restored: 4})
	same(t, ids(append(seen, drain(t, q, 1, "a")...)), ids(append(packed, second...)))
	if n, _ := c.Do(bg, c.B().Exists().Key("{tammar:"+name+"}:archived:p:1:a", "{tammar:"+name+"}:restores").Build()).AsInt64(); n != 0 {
		t.Fatal("restore indexes remain:", n)
	}
}

func TestRestoreKeepsReceiptsOnLiveEvent(t *testing.T) {
	container(t)
	name := namespace()
	c := raw(t)
	zero := int64(0)
	q := open(t, name, nil, func(o *DistributedOptions) {
		o.ArchiveSink = &memorySink{pages: map[string][]byte{}}
		o.CompletionGraceMS = &zero
	})
	for _, g := range []string{"a", "b", "c"} {
		_, e := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{})
		check(t, e)
	}
	// A waiting job on another lane keeps the state hash.
	_, e := q.CreateConsumerGroup(bg, 2, "z", ConsumerOptions{})
	check(t, e)
	_, e = q.PublishEvent(bg, 2, job(time.Time{}), 0)
	check(t, e)
	archiveA(t, q)
	_, e = q.PublishEvent(bg, 1, job(time.Time{}), 0)
	check(t, e)
	check(t, q.PauseConsumerGroup(bg, 1, "a"))
	archived(t, q, 1)
	d, e := q.ConsumeEvent(bg, 1, "b", ReadOptions{})
	check(t, e)
	_, e = q.AckEvent(bg, 1, "b", d.Receipt)
	check(t, e)
	check(t, q.ResumeConsumerGroup(bg, 1, "a", ResumeOptions{Restore: true}))
	drain(t, q, 1, "a")
	drain(t, q, 1, "c")
	fields, e := c.Do(bg, c.B().Hkeys().Key("{tammar:"+name+"}:state").Build()).AsStrSlice()
	check(t, e)
	for _, f := range fields {
		if strings.HasPrefix(f, "t:") {
			t.Fatal("a receipt remains:", fields)
		}
	}
}

func TestRestoreWaitsForResume(t *testing.T) {
	container(t)
	sink := &memorySink{pages: map[string][]byte{}}
	q := open(t, namespace(), nil, withSink(sink))
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	archiveA(t, q)
	_, e = q.PublishEvent(bg, 1, job(time.Time{}), 0)
	check(t, e)
	check(t, q.PauseConsumerGroup(bg, 1, "a"))
	archived(t, q, 1)
	if _, e := q.RestoreConsumerGroup(bg, 1, "a"); e == nil || !strings.Contains(e.Error(), "resume the subscription") {
		t.Fatal("restore while paused:", e)
	}
	check(t, q.ResumeConsumerGroup(bg, 1, "a"))
	restored(t, q, RestoreResult{})
	if d, _ := q.ConsumeEvent(bg, 1, "a", ReadOptions{}); d != nil {
		t.Fatal("a plain resume restored a job")
	}
	if len(sink.pages) != 1 {
		t.Fatal("the archive lost its page")
	}
}

func TestDeleteDropsPageReceipts(t *testing.T) {
	container(t)
	name := namespace()
	c := raw(t)
	q := open(t, name, nil, withSink(&memorySink{pages: map[string][]byte{}}))
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	archiveA(t, q)
	_, e = q.PublishEvent(bg, 1, job(time.Time{}), 0)
	check(t, e)
	check(t, q.PauseConsumerGroup(bg, 1, "a"))
	archived(t, q, 1)
	receipts := func() int {
		keys, e := c.Do(bg, c.B().Keys().Pattern("{tammar:"+name+"*archived:*").Build()).AsStrSlice()
		check(t, e)
		return len(keys)
	}
	if receipts() != 1 {
		t.Fatal("no receipt index after archiving")
	}
	check(t, q.DeleteConsumerGroup(bg, 1, "a"))
	if n := receipts(); n != 0 {
		t.Fatal("receipt index left after delete:", n)
	}
}

func TestPersistenceScanMovesPastDrainedWindow(t *testing.T) {
	container(t)
	store := NewMemoryPersistenceStore()
	q := open(t, namespace(), store, nil)
	bases := make([][2]string, 0, 600)
	for i := range 600 {
		g := fmt.Sprintf("g%d", i)
		gid, e := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{})
		check(t, e)
		bases = append(bases, [2]string{fmt.Sprint(gid) + "|", g})
	}
	first := job(time.Time{})
	_, e := q.PublishEvent(bg, 1, first, 0)
	check(t, e)
	time.Sleep(40 * time.Millisecond)
	check(t, q.MaintainPersistence(bg, false))
	// Only the subscription whose base sorts last keeps a waiting job.
	last := slices.MaxFunc(bases, func(a, b [2]string) int { return strings.Compare(a[0], b[0]) })
	second := job(time.Time{})
	_, e = q.PublishEvent(bg, 1, second, 0)
	check(t, e)
	want := ids([]Event{first, second})
	for _, b := range bases {
		if b == last {
			continue
		}
		rows, e := q.ConsumeEvents(bg, 1, b[1], 3, ReadOptions{})
		check(t, e)
		if got := ids(rows); !slices.Equal(got, want) {
			t.Fatalf("subscription %s got IDs %v, want %v", b[1], got, want)
		}
		ackBatch(t, q, 1, b[1], rows)
	}
	time.Sleep(40 * time.Millisecond)
	check(t, q.MaintainPersistence(bg, false))
	if n := count(store); n != 2 {
		t.Fatal("objects:", n)
	}
}

func s3Env(t *testing.T) *s3.Client {
	for k, v := range map[string]string{"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test", "AWS_REGION": "us-east-1", "AWS_EC2_METADATA_DISABLED": "true"} {
		t.Setenv(k, v)
	}
	return s3.New(s3.Options{Region: "us-east-1", BaseEndpoint: aws.String(mockS3), UsePathStyle: true,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{AccessKeyID: "test", SecretAccessKey: "test"}, nil
		})})
}

func deleteTestStore(t *testing.T, handle http.HandlerFunc) *S3PersistenceStore {
	t.Helper()
	server := httptest.NewServer(handle)
	t.Cleanup(server.Close)
	client := s3.New(s3.Options{Region: "us-east-1", BaseEndpoint: aws.String(server.URL),
		UsePathStyle: true, Credentials: aws.AnonymousCredentials{}, RetryMaxAttempts: 1})
	store, err := NewS3PersistenceStore(client, "gopersist", "test/")
	check(t, err)
	return store
}

func TestS3PersistenceDeleteBatches(t *testing.T) {
	var batches [][]string
	var mu sync.Mutex
	store := deleteTestStore(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == "DELETE" {
			batches = append(batches, []string{strings.TrimPrefix(r.URL.Path, "/gopersist/")})
			w.WriteHeader(204)
			return
		}
		var body struct {
			Quiet bool
			Keys  []string `xml:"Object>Key"`
		}
		if r.Method != "POST" || !r.URL.Query().Has("delete") || xml.NewDecoder(r.Body).Decode(&body) != nil || !body.Quiet {
			t.Error("invalid DeleteObjects request")
			w.WriteHeader(400)
			return
		}
		batches = append(batches, body.Keys)
		io.WriteString(w, "<DeleteResult/>")
	})
	s := &shardPersist{w: &persistWorker{s: &persistSettings{store: store}}}
	keys := make([]string, 1002)
	for i := range keys {
		keys[i] = "a&b/" + strconv.Itoa(i)
	}
	for _, n := range []int{0, 1, 1001, 1002} {
		check(t, s.remove(bg, keys[:n]))
	}
	mu.Lock()
	defer mu.Unlock()
	if len(batches) != 5 {
		t.Fatalf("got %d requests, want 5", len(batches))
	}
	for i, want := range [][]string{keys[:1], keys[:1000], keys[1000:1001], keys[:1000], keys[1000:]} {
		if len(batches[i]) != len(want) {
			t.Fatalf("request %d: got %d keys, want %d", i, len(batches[i]), len(want))
		}
		for j, key := range want {
			if batches[i][j] != "test/"+key {
				t.Fatalf("unexpected key %q", batches[i][j])
			}
		}
	}
}

func TestS3PersistenceDeleteFallback(t *testing.T) {
	for _, status := range []int{405, 501, 403} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			var multi, single atomic.Int32
			store := deleteTestStore(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "DELETE" {
					single.Add(1)
					w.WriteHeader(204)
					return
				}
				if multi.Add(1) == 1 && status == 501 {
					io.WriteString(w, "<DeleteResult/>")
					return
				}
				w.WriteHeader(status)
			})
			s := &shardPersist{w: &persistWorker{s: &persistSettings{store: store}}}
			keys := []string{"a", "b", "c"}
			want := int32(1)
			if status == 501 {
				// A successful first batch must not be retried in the fallback.
				for i := range 1000 {
					keys = append(keys, strconv.Itoa(i))
				}
				want++
			}
			err := s.remove(bg, keys)
			if multi.Load() != want {
				t.Fatalf("got %d multi-delete requests", multi.Load())
			}
			if status == 403 {
				if statusCode(err) != 403 || single.Load() != 0 {
					t.Fatalf("unexpected fallback: %v, singles %d", err, single.Load())
				}
			} else if err != nil || single.Load() != 3 {
				t.Fatalf("missing fallback: %v, singles %d", err, single.Load())
			}
		})
	}
}

func TestS3PersistenceDeletePreservesNonXMLKeys(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	store := deleteTestStore(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		w.WriteHeader(204)
	})
	store.prefix = "a\x01/"
	s := &shardPersist{w: &persistWorker{s: &persistSettings{store: store}}}
	check(t, s.remove(bg, []string{"a", "b"}))
	mu.Lock()
	defer mu.Unlock()
	slices.Sort(paths)
	same(t, paths, []string{"/gopersist/a\x01/a", "/gopersist/a\x01/b"})
}

func TestS3PersistenceRetriesPartialDelete(t *testing.T) {
	container(t)
	var attempts atomic.Int32
	store := deleteTestStore(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "GET":
			io.WriteString(w, "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>")
		case "POST":
			if attempts.Add(1) == 1 {
				io.WriteString(w, "<DeleteResult><Error><Code>AccessDenied</Code><Key>test/b</Key></Error></DeleteResult>")
				return
			}
			io.WriteString(w, "<DeleteResult/>")
		default:
			w.WriteHeader(204)
		}
	})
	q := manual(t, namespace(), store, 20, nil)
	persist(t, q, false)
	shard := q.persistence.shards[0]
	shard.objects = map[uint32]string{1: "a", 2: "b"}
	err := q.MaintainPersistence(bg, true)
	if err == nil || !strings.Contains(err.Error(), "AccessDenied") || len(shard.objects) != 2 {
		t.Fatalf("lost a partial failure: %v, objects %v", err, shard.objects)
	}
	persist(t, q, true)
	if len(shard.objects) > 0 || attempts.Load() != 2 {
		t.Fatal("failed batch was not retried")
	}
}

func TestS3PersistenceStore(t *testing.T) {
	container(t)
	name := namespace()
	store, e := NewS3PersistenceStore(s3Env(t), "gopersist", "gopersist/"+name+"/")
	check(t, e)
	for i := range 5 {
		check(t, store.Put(bg, fmt.Sprintf("x/%d", 4-i), []byte{byte(i)}))
	}
	keys, e := store.List(bg, "x/")
	check(t, e)
	same(t, keys, []string{"x/0", "x/1", "x/2", "x/3", "x/4"})
	if b, e := store.Get(bg, "x/1"); e != nil || !bytes.Equal(b, []byte{3}) {
		t.Fatal(b, e)
	}
	if b, e := store.Get(bg, "missing"); b != nil || e != nil {
		t.Fatal("missing object:", b, e)
	}
	shard := &shardPersist{w: &persistWorker{s: &persistSettings{store: store}}}
	check(t, shard.remove(bg, append(keys, "missing")))
	check(t, store.Delete(bg, "missing"))
	if keys, _ = store.List(bg, "x/"); len(keys) != 0 {
		t.Fatal(keys)
	}

	// A full save and recovery through S3.
	c := raw(t)
	q := open(t, name, store, nil)
	_, e = q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	jobs := []Event{job(time.Time{}), job(time.Time{})}
	_, e = q.PublishEvents(bg, 1, jobs, 0)
	check(t, e)
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)
	check(t, q.Close())
	wipe(t, c, name)
	peer := open(t, name, store, nil)
	persist(t, peer, false)
	same(t, ids(drain(t, peer, 1, "a")), ids(jobs))
	time.Sleep(40 * time.Millisecond)
	persist(t, peer, true)
	if keys, _ = store.List(bg, ""); len(keys) != 0 {
		t.Fatal("objects remain:", keys)
	}
}

func TestS3ArchiveRestore(t *testing.T) {
	container(t)
	name := namespace()
	// Leave no archive pages in the shared bucket.
	pages, e := NewS3PersistenceStore(s3Env(t), "gopersist", "gopersist/"+name+"/")
	check(t, e)
	t.Cleanup(func() {
		keys, _ := pages.List(bg, "")
		for _, k := range keys {
			pages.Delete(bg, k)
		}
	})
	q := open(t, name, nil, func(o *DistributedOptions) {
		o.S3 = &S3Options{Bucket: "gopersist", Prefix: "gopersist/" + name + "/archive/", Endpoint: mockS3, ForcePathStyle: true, Region: "us-east-1"}
	})
	_, e = q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	archiveA(t, q)
	jobs := []Event{job(time.Time{}), job(time.Time{}), job(time.Time{})}
	for _, x := range jobs {
		_, e = q.PublishEvent(bg, 1, x, 0)
		check(t, e)
	}
	check(t, q.PauseConsumerGroup(bg, 1, "a"))
	archived(t, q, 3)
	newer := job(time.Time{})
	_, e = q.PublishEvent(bg, 1, newer, 0)
	check(t, e)
	check(t, q.ResumeConsumerGroup(bg, 1, "a", ResumeOptions{Restore: true}))
	var got []string
	for _, d := range drain(t, q, 1, "a") {
		got = append(got, d.ID)
	}
	if !slices.Equal(got, []string{jobs[0].ID, jobs[1].ID, jobs[2].ID, newer.ID}) {
		t.Fatal("unexpected order:", got)
	}
	restored(t, q, RestoreResult{})
}

// usage sums the Valkey memory of every key of the namespace.
func usage(t *testing.T, c valkey.Client, name string) int64 {
	t.Helper()
	n, e := c.Do(bg, c.B().Eval().Script(`local n=0
for _,k in ipairs(redis.call('KEYS',ARGV[1])) do n=n+redis.call('MEMORY','USAGE',k,'SAMPLES',0) end
return n`).Numkeys(0).Arg("{tammar:"+name+"*}:*").Build()).AsInt64()
	check(t, e)
	return n
}

func jobs(n, size int) []Event {
	out := make([]Event, n)
	if size == 0 {
		size = 48
	}
	for i := range out {
		payload := make([]byte, size)
		rand.Read(payload)
		out[i] = Event{ID: uuid.NewString(), Type: "job", Payload: payload}
	}
	return out
}

// publish sends events in batches of 1000.
func publish(t *testing.T, q *DistributedClient, events []Event) {
	t.Helper()
	for i := 0; i < len(events); i += 1000 {
		_, e := q.PublishEvents(bg, 1, events[i:min(i+1000, len(events))], 0)
		check(t, e)
	}
}

// consume acks up to n deliveries of a subscription and returns their IDs.
func consume(t *testing.T, q *DistributedClient, group string, n int) map[string]bool {
	t.Helper()
	rows, e := q.ConsumeEvents(bg, 1, group, n, ReadOptions{})
	check(t, e)
	ackBatch(t, q, 1, group, rows)
	read := make(map[string]bool, len(rows))
	for _, d := range rows {
		read[d.ID] = true
	}
	return read
}

func without(events []Event, read map[string]bool) []Event {
	return slices.DeleteFunc(slices.Clone(events), func(x Event) bool { return read[x.ID] })
}

func graceMS(ms int64) func(*DistributedOptions) {
	return func(o *DistributedOptions) { o.CompletionGraceMS = &ms }
}

func packed(t *testing.T, c valkey.Client, name string, before int64) {
	t.Helper()
	if after := usage(t, c, name); after >= before*3/2 {
		t.Fatalf("frames did not stay packed: %d bytes before, %d after", before, after)
	}
}

func TestPersistenceRestoresPackets(t *testing.T) {
	for _, grace := range []int64{0, 60000} {
		t.Run(fmt.Sprint("grace ", grace), func(t *testing.T) {
			container(t)
			name := namespace()
			store := NewMemoryPersistenceStore()
			c := raw(t)
			q := open(t, name, store, graceMS(grace))
			for _, g := range []string{"a", "b"} {
				_, e := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{})
				check(t, e)
			}
			batch := jobs(200, 0)
			publish(t, q, batch)
			// b read part of the first frame, so the packets split at its offset.
			consume(t, q, "b", 10)
			time.Sleep(40 * time.Millisecond)
			persist(t, q, false)
			before := usage(t, c, name)
			wipe(t, c, name)
			peer := open(t, name, store, graceMS(grace))
			persist(t, peer, false)
			packed(t, c, name, before)
			payloads := map[string][]byte{}
			for _, x := range batch {
				payloads[x.ID] = x.Payload
			}
			a, b := drain(t, peer, 1, "a"), drain(t, peer, 1, "b")
			if len(a) != 200 || len(b) != 190 {
				t.Fatal("drained", len(a), len(b))
			}
			for _, d := range append(a, b...) {
				if !bytes.Equal(d.Payload, payloads[d.ID]) {
					t.Fatal("payload changed")
				}
			}
		})
	}
}

func TestPersistenceInterruptedPackedRecovery(t *testing.T) {
	container(t)
	name := namespace()
	store := NewMemoryPersistenceStore()
	c := raw(t)
	// Without completion history, only the progress map stops a second restore.
	q := open(t, name, store, graceMS(0))
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	batch := jobs(3000, 0)
	publish(t, q, batch)
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)
	wipe(t, c, name)
	peer := manual(t, name, store, 20, graceMS(0))
	db, packs := peer.nodes[0].db, 0
	peer.nodes[0].db = &restores{Client: db, op: "e:pack", fail: func(Object) bool { packs++; return packs > 1 }}
	if e := peer.MaintainPersistence(bg, false); e == nil || !strings.Contains(e.Error(), "TAMMAR.LOST") {
		t.Fatal("expected the lost restore:", e)
	}
	seen := drainPacked(t, peer, "a")
	if len(seen) != 1000 {
		t.Fatal("first batch:", len(seen))
	}
	peer.nodes[0].db = db
	persist(t, peer, false)
	same(t, ids(append(seen, drainPacked(t, peer, "a")...)), ids(batch))
}

// twoEpochs saves the same frames in two epochs, then loses the namespace.
func twoEpochs(t *testing.T, edit func(*DistributedOptions)) (string, *MemoryPersistenceStore, []Event) {
	name := namespace()
	store := NewMemoryPersistenceStore()
	a := open(t, name, store, edit)
	_, e := a.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	batch := jobs(100, 0)
	publish(t, a, batch)
	time.Sleep(40 * time.Millisecond)
	persist(t, a, false)
	check(t, a.Close())
	b := open(t, name, store, edit)
	persist(t, b, false)
	if n := count(store); n != 2 {
		t.Fatal("objects:", n)
	}
	check(t, b.Close())
	wipe(t, raw(t), name)
	return name, store, batch
}

func TestPersistenceFrameTwoEpochsRunOnce(t *testing.T) {
	container(t)
	name, store, batch := twoEpochs(t, nil)
	peer := manual(t, name, store, 20, nil)
	var seen []Delivery
	first := true
	// The jobs finish between the two objects.
	peer.nodes[0].db = &restores{Client: peer.nodes[0].db, op: "e:pack", after: func() {
		if first {
			first = false
			seen = drain(t, peer, 1, "a")
		}
	}}
	persist(t, peer, false)
	same(t, ids(append(seen, drain(t, peer, 1, "a")...)), ids(batch))
}

// The recovery stops before it finishes the objects. Only the first one's marks on the second stop a second restore.
func TestPersistenceFrameTwoEpochsInterrupted(t *testing.T) {
	container(t)
	name, store, batch := twoEpochs(t, graceMS(0))
	peer := manual(t, name, store, 20, graceMS(0))
	db := peer.nodes[0].db
	peer.nodes[0].db = &restores{Client: db, op: "p:lease", fail: func(p Object) bool {
		// The call that ends a recovery names its objects.
		fields, _ := p["fields"].([]any)
		return len(fields) > 0
	}}
	if e := peer.MaintainPersistence(bg, false); e == nil || !strings.Contains(e.Error(), "TAMMAR.LOST") {
		t.Fatal("expected the lost last call:", e)
	}
	seen := drain(t, peer, 1, "a")
	peer.nodes[0].db = db
	persist(t, peer, false)
	same(t, ids(append(seen, drain(t, peer, 1, "a")...)), ids(batch))
}

func TestPersistencePacketAcrossObjects(t *testing.T) {
	container(t)
	name := namespace()
	store := NewMemoryPersistenceStore()
	c := raw(t)
	q := open(t, name, store, nil)
	for _, g := range []string{"a", "b"} {
		_, e := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{})
		check(t, e)
	}
	// 10 MiB of 64 KiB frames fill more than one object, so a's and b's frames land apart.
	batch := jobs(10000, 1000)
	publish(t, q, batch)
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)
	if n := count(store); n < 2 {
		t.Fatal("objects:", n)
	}
	wipe(t, c, name)
	peer := open(t, name, store, nil)
	persist(t, peer, false)
	want := ids(batch)
	same(t, ids(drainPacked(t, peer, "a")), want)
	same(t, ids(drainPacked(t, peer, "b")), want)
}

func TestPersistenceInterruptedBetweenObjects(t *testing.T) {
	container(t)
	name := namespace()
	store := NewMemoryPersistenceStore()
	c := raw(t)
	// Without completion history, only the progress marks stop a second restore.
	q := open(t, name, store, graceMS(0))
	for _, g := range []string{"a", "b"} {
		_, e := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{})
		check(t, e)
	}
	batch := jobs(10000, 1000)
	publish(t, q, batch)
	// a's frames fill the first object. b's copy of the first packet is longer, so a later object restores it.
	read := consume(t, q, "a", 10)
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)
	keys, _ := store.List(bg, "")
	if len(keys) < 2 {
		t.Fatal("objects:", keys)
	}
	wipe(t, c, name)
	peer := manual(t, name, store, 20, graceMS(0))
	db := peer.nodes[0].db
	// Stop when the second object starts. The first restored its packets for both subscriptions.
	peer.nodes[0].db = &restores{Client: db, op: "e:pack", fail: func(p Object) bool {
		return obj(p["restore"])["pages"].([]any)[0].([]any)[0] == keys[1]
	}}
	if e := peer.MaintainPersistence(bg, false); e == nil || !strings.Contains(e.Error(), "TAMMAR.LOST") {
		t.Fatal("expected the lost packet:", e)
	}
	a, b := drainPacked(t, peer, "a"), drainPacked(t, peer, "b")
	if len(b) == 0 {
		t.Fatal("the first object restored nothing for b")
	}
	peer.nodes[0].db = db
	persist(t, peer, false)
	same(t, ids(append(a, drainPacked(t, peer, "a")...)), ids(without(batch, read)))
	same(t, ids(append(b, drainPacked(t, peer, "b")...)), ids(batch))
}

func TestPersistenceShardedPackets(t *testing.T) {
	container(t)
	name := namespace()
	store := NewMemoryPersistenceStore()
	c := raw(t)
	shards := func(o *DistributedOptions) { o.URL, o.Shards = "", []string{testURL, testURL, testURL} }
	q := open(t, name, store, shards)
	for _, g := range []string{"a", "b"} {
		_, e := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{})
		check(t, e)
	}
	batch := jobs(2000, 0)
	publish(t, q, batch)
	read := consume(t, q, "b", 10)
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)
	before := usage(t, c, name)
	wipe(t, c, name)
	peer := open(t, name, store, shards)
	persist(t, peer, false)
	packed(t, c, name, before)
	same(t, ids(drainPacked(t, peer, "a")), ids(batch))
	same(t, ids(drainPacked(t, peer, "b")), ids(without(batch, read)))
}

// One subscription's retry is a separate job while another still has the packet that holds it.
func TestPersistenceRestoresRetriesBesidePackets(t *testing.T) {
	container(t)
	retry := 1
	for _, x := range [][2]string{{"a", "b"}, {"b", "a"}} {
		frames, separate := x[0], x[1]
		name, store, c := namespace(), NewMemoryPersistenceStore(), raw(t)
		q := open(t, name, store, nil)
		for _, g := range []string{"a", "b"} {
			_, e := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{MaxRetries: 3, RetryDelayMS: &retry})
			check(t, e)
		}
		batch := jobs(256, 0)
		publish(t, q, batch)
		rows, e := q.ConsumeEvents(bg, 1, separate, 100, ReadOptions{})
		check(t, e)
		var failed []string
		var done []Delivery
		read := map[string]bool{}
		for i, row := range rows {
			if i%10 == 0 {
				failed = append(failed, row.Receipt)
			} else {
				done = append(done, row)
				read[row.ID] = true
			}
		}
		ackBatch(t, q, 1, separate, done)
		age := func() { time.Sleep(40 * time.Millisecond) }
		age()
		persist(t, q, false)
		_, e = q.FailEvents(bg, 1, separate, failed, "retry")
		check(t, e)
		age()
		_, e = q.MaintainConsumerEvents(bg, 2048)
		check(t, e)
		age()
		persist(t, q, true)
		before := usage(t, c, name)
		wipe(t, c, name)
		peer := manual(t, name, store, 20, nil)
		db := peer.nodes[0].db
		seen := map[string]map[string]bool{"a": {}, "b": {}}
		collect := func() {
			for g := range seen {
				for _, d := range drainPacked(t, peer, g) {
					seen[g][d.ID] = true
				}
			}
		}
		// A worker finishes whatever is back before recovery restores the next part.
		early := func() {
			if peer.nodes[0].db != db {
				peer.nodes[0].db = db
				packed(t, c, name, before)
				collect()
			}
		}
		peer.nodes[0].db = &restores{Client: &restores{Client: db, after: early}, op: "e:pack", after: early}
		persist(t, peer, false)
		collect()
		for g, want := range map[string][]Event{frames: batch, separate: without(batch, read)} {
			if missing := len(without(want, seen[g])); missing != 0 || len(seen[g]) != len(want) {
				t.Errorf("%s lost %d of %d jobs", g, missing, len(want))
			}
		}
	}
}

func TestPersistenceMergesSubscriptionsOfOneJob(t *testing.T) {
	container(t)
	retry := 1
	name, store, c := namespace(), NewMemoryPersistenceStore(), raw(t)
	q := open(t, name, store, func(o *DistributedOptions) { o.Extra = Object{"autoBatch": false} })
	for _, g := range []string{"a", "b"} {
		_, e := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{MaxRetries: 3, RetryDelayMS: &retry})
		check(t, e)
	}
	only := job(time.Time{})
	_, e := q.PublishEvent(bg, 1, only, 0)
	check(t, e)
	d, e := q.ConsumeEvent(bg, 1, "b", ReadOptions{})
	check(t, e)
	age := func() { time.Sleep(40 * time.Millisecond) }
	age()
	persist(t, q, false)
	_, e = q.FailEvent(bg, 1, "b", d.Receipt, "retry")
	check(t, e)
	age()
	_, e = q.MaintainConsumerEvents(bg, 2048)
	check(t, e)
	age()
	persist(t, q, false)
	if n := count(store); n != 2 {
		t.Fatal("objects:", n)
	}
	wipe(t, c, name)
	peer := manual(t, name, store, 20, nil)
	db := peer.nodes[0].db
	var seen []string
	peer.nodes[0].db = &restores{Client: db, after: func() {
		for _, g := range []string{"a", "b"} {
			for _, d := range drain(t, peer, 1, g) {
				seen = append(seen, g+d.ID)
			}
		}
	}}
	persist(t, peer, false)
	same(t, seen, []string{"a" + only.ID, "b" + only.ID})
}

// cut loses the connection at one call, before it is sent or before its reply arrives.
type cut struct {
	valkey.Client
	at, calls int
	reply     bool
}

func (c *cut) Do(ctx context.Context, cmd valkey.Completed) valkey.ValkeyResult {
	c.calls++
	if c.calls < c.at {
		return c.Client.Do(ctx, cmd)
	}
	if c.calls == c.at && c.reply {
		c.Client.Do(ctx, cmd)
	}
	return c.Client.Do(ctx, c.Client.B().Arbitrary("TAMMAR.LOST").Build())
}

func TestPersistenceRecoveryCutAnywhere(t *testing.T) {
	container(t)
	for _, groups := range [][]string{{"a"}, {"a", "b"}} {
		for _, grace := range []int64{0, 3600000} {
			t.Run(fmt.Sprintf("groups %v grace %d", groups, grace), func(t *testing.T) { cutAnywhere(t, groups, grace) })
		}
	}
}

func cutAnywhere(t *testing.T, groups []string, grace int64) {
	retry := 1
	name, store, c := namespace(), NewMemoryPersistenceStore(), raw(t)
	edit := func(o *DistributedOptions) {
		o.CompletionGraceMS = &grace
		o.Extra = Object{"autoBatch": false}
	}
	q := open(t, name, store, edit)
	persist(t, q, false)
	last := groups[len(groups)-1]
	for _, g := range groups {
		_, e := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{MaxRetries: 3, RetryDelayMS: &retry})
		check(t, e)
	}
	batch := jobs(46, 0)
	for i, x := range batch {
		if i == 2 {
			publish(t, q, batch[2:42])
		}
		if i < 2 || i >= 42 {
			_, e := q.PublishEvent(bg, 1, x, 0)
			check(t, e)
		}
	}
	finished := consume(t, q, "a", 9)
	// These jobs return on their own, so a later object holds copies that the first one lacks.
	held, e := q.ConsumeEvents(bg, 1, last, 7, ReadOptions{})
	check(t, e)
	age := func() { time.Sleep(40 * time.Millisecond) }
	age()
	persist(t, q, false)
	for _, d := range held {
		_, e := q.FailEvent(bg, 1, last, d.Receipt, "retry")
		check(t, e)
	}
	age()
	_, e = q.MaintainConsumerEvents(bg, 2048)
	check(t, e)
	age()
	persist(t, q, false)
	check(t, q.Close())
	// A new epoch saves every waiting job again.
	next := open(t, name, store, edit)
	persist(t, next, false)
	check(t, next.Close())
	if n := count(store); n != 3 {
		t.Fatal("objects:", n)
	}
	var want []string
	for _, g := range groups {
		for _, x := range batch {
			if g != "a" || !finished[x.ID] {
				want = append(want, g+x.ID)
			}
		}
	}
	slices.Sort(want)

	peer := manual(t, name, store, 20, edit)
	db := peer.nodes[0].db
	for _, other := range []bool{false, true} {
		for early := 1; early <= len(groups); early++ {
			for _, reply := range []bool{false, true} {
				for at, done := 1, false; !done; at++ {
					wipe(t, c, name)
					saved := NewMemoryPersistenceStore()
					saved.objects = maps.Clone(store.objects)
					restart(t, peer, saved, 20)
					link := &cut{Client: db, at: at, reply: reply}
					peer.nodes[0].db = link
					e := peer.MaintainPersistence(bg, false)
					peer.nodes[0].db = db
					if done = link.calls < at; done {
						check(t, e)
					}
					var seen []string
					read := func(groups []string) {
						for _, g := range groups {
							for {
								rows, e := peer.ConsumeEvents(bg, 1, g, 64, ReadOptions{})
								if e != nil && !strings.Contains(e.Error(), "unknown consumer group") {
									t.Fatal(e)
								}
								if len(rows) == 0 {
									break
								}
								ackBatch(t, peer, 1, g, rows)
								for _, d := range rows {
									seen = append(seen, g+d.ID)
								}
							}
						}
					}
					read(groups[:early])
					if other {
						// The stopped worker's lease runs out.
						check(t, c.Do(bg, c.B().Hdel().Key("{tammar:"+name+"}:groups").Field("#persist:lease").Build()).Error())
						restart(t, peer, saved, 20)
					}
					persist(t, peer, false)
					persist(t, peer, false)
					read(groups)
					slices.Sort(seen)
					if !slices.Equal(seen, want) {
						t.Fatalf("other %v, %d groups read, call %d, reply %v: got %v\nwant %v", other, early, at, reply, seen, want)
					}
				}
			}
		}
	}
}

func TestPersistenceKeepsWhatAnEarlierVersionFinished(t *testing.T) {
	container(t)
	retry := 1
	name, store, c := namespace(), NewMemoryPersistenceStore(), raw(t)
	edit := func(o *DistributedOptions) {
		graceMS(0)(o)
		o.Extra = Object{"autoBatch": false}
	}
	q := open(t, name, store, edit)
	persist(t, q, false)
	for _, g := range []string{"a", "b"} {
		_, e := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{MaxRetries: 3, RetryDelayMS: &retry})
		check(t, e)
	}
	batch := jobs(12, 0)
	_, e := q.PublishEvent(bg, 1, batch[0], 0)
	check(t, e)
	publish(t, q, batch[1:6])
	held, e := q.ConsumeEvent(bg, 1, "b", ReadOptions{})
	check(t, e)
	age := func() { time.Sleep(40 * time.Millisecond) }
	age()
	persist(t, q, false)
	_, e = q.FailEvent(bg, 1, "b", held.Receipt, "retry")
	check(t, e)
	check(t, q.Close())
	// The next epoch saves these jobs again, with newer ones and the copy that b was holding.
	next := open(t, name, store, edit)
	_, e = next.PublishEvent(bg, 1, batch[6], 0)
	check(t, e)
	publish(t, next, batch[7:])
	age()
	_, e = next.MaintainConsumerEvents(bg, 2048)
	check(t, e)
	age()
	persist(t, next, false)
	check(t, next.Close())
	keys, _ := store.List(bg, "")
	if len(keys) < 2 {
		t.Fatal("objects:", keys)
	}
	wipe(t, c, name)
	// Earlier versions finished an object once its own jobs were back.
	progress := c.B().Hset().Key("{tammar:"+name+"}:persist:restoring").FieldValue().FieldValue(keys[0], "+").Build()
	check(t, c.Do(bg, progress).Error())
	peer := open(t, name, store, edit)
	persist(t, peer, false)
	same(t, ids(drain(t, peer, 1, "a")), ids(batch[6:]))
	same(t, ids(drain(t, peer, 1, "b")), ids(append([]Event{batch[0]}, batch[6:]...)))
}

// losing empties shards at call number at and at every fifth call after it, before the call or after its reply.
type losing struct {
	calls, at, times int
	reply            bool
	lose             func()
}

type losingClient struct {
	valkey.Client
	*losing
}

// next counts a call. The caller defers the result.
func (l *losing) next() func() {
	l.calls++
	if l.times == 0 || l.calls < l.at || (l.calls-l.at)%5 != 0 {
		return func() {}
	}
	l.times--
	if l.reply {
		return l.lose
	}
	l.lose()
	return func() {}
}

func (l losingClient) Do(ctx context.Context, cmd valkey.Completed) valkey.ValkeyResult {
	defer l.next()()
	return l.Client.Do(ctx, cmd)
}

func TestPersistenceRecoveryLosesItsShardAgain(t *testing.T) {
	container(t)
	for _, x := range []struct {
		shards int
		lost   []int
		times  int
	}{{1, []int{0}, 1}, {2, []int{0}, 1}, {2, []int{0, 1}, 3}} {
		t.Run(fmt.Sprintf("shards %d lost %v times %d", x.shards, x.lost, x.times), func(t *testing.T) { loseAnywhere(t, x.shards, x.lost, x.times) })
	}
}

func loseAnywhere(t *testing.T, shards int, lost []int, times int) {
	name, store, c := namespace(), NewMemoryPersistenceStore(), raw(t)
	edit := func(o *DistributedOptions) {
		graceMS(0)(o)
		o.Extra = Object{"autoBatch": false}
		sharded(shards, nil)(o)
	}
	q := open(t, name, store, edit)
	persist(t, q, false)
	for _, g := range []string{"a", "b"} {
		_, e := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{})
		check(t, e)
	}
	batch := jobs(46, 0)
	publish(t, q, batch[:40])
	for _, x := range batch[40:] {
		_, e := q.PublishEvent(bg, 1, x, 0)
		check(t, e)
	}
	time.Sleep(25 * time.Millisecond)
	persist(t, q, false)
	check(t, q.Close())

	peer := manual(t, name, store, 1, edit)
	for _, reply := range []bool{false, true} {
		for at, done := 1, false; !done; at++ {
			wipe(t, c, name)
			saved := NewMemoryPersistenceStore()
			saved.objects = maps.Clone(store.objects)
			restart(t, peer, saved, 1)
			link := &losing{at: at, times: times, reply: reply, lose: func() { lose(t, c, peer, lost...) }}
			for _, node := range peer.nodes {
				db := node.db
				node.db = losingClient{db, link}
				defer func() { node.db = db }()
			}
			for range times + 2 {
				// A loss while the shard's settings come back fails the pass, and the next one goes on.
				if e := peer.MaintainPersistence(bg, false); !lostShard(e) {
					check(t, e)
				}
			}
			done, link.times = link.calls < at, 0
			// The new epoch replaces the saved objects. A loss after that shows whether it holds every job.
			for range 3 {
				time.Sleep(3 * time.Millisecond)
				persist(t, peer, true)
			}
			for key := range saved.objects {
				if store.objects[key] != nil {
					t.Fatal("an old object is left:", key)
				}
			}
			for _, node := range peer.nodes {
				node.db = node.db.(losingClient).Client
			}
			wipe(t, c, name)
			restart(t, peer, saved, 1)
			persist(t, peer, false)
			for _, g := range []string{"a", "b"} {
				if got := ids(drainWithLimit(t, peer, 1, g, 64)); !slices.Equal(got, ids(batch)) {
					t.Fatalf("call %d, reply %v: %s got %d of %d", at, reply, g, len(got), len(batch))
				}
			}
		}
	}
}

// A replica that takes over can miss the last writes that were confirmed.
func TestPersistenceRecoveryRepeatsWhatAFailoverDropped(t *testing.T) {
	container(t)
	name, store, c := namespace(), NewMemoryPersistenceStore(), raw(t)
	edit := func(o *DistributedOptions) {
		graceMS(0)(o)
		o.Extra = Object{"autoBatch": false}
	}
	q := open(t, name, store, edit)
	persist(t, q, false)
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	batch := jobs(1300, 0)
	publish(t, q, batch[:1000])
	for _, x := range batch[1000:] {
		_, e := q.PublishEvent(bg, 1, x, 0)
		check(t, e)
	}
	time.Sleep(40 * time.Millisecond)
	persist(t, q, false)
	check(t, q.Close())
	for _, op := range []string{"e:pack", "e:restore"} {
		wipe(t, c, name)
		peer := manual(t, name, store, 20, edit)
		db, dropped, saved := peer.nodes[0].db, false, map[string]string{}
		peer.nodes[0].db = &restores{Client: db, op: op, fail: func(Object) bool {
			if !dropped {
				keys, e := c.Do(bg, c.B().Keys().Pattern("{tammar:"+name+"}:*").Build()).AsStrSlice()
				check(t, e)
				for _, key := range keys {
					saved[key], e = c.Do(bg, c.B().Dump().Key(key).Build()).ToString()
					check(t, e)
				}
			}
			return false
		}, after: func() {
			if dropped {
				return
			}
			dropped = true
			wipe(t, c, name)
			for key, value := range saved {
				check(t, c.Do(bg, c.B().Restore().Key(key).Ttl(0).SerializedValue(value).Build()).Error())
			}
		}}
		persist(t, peer, false)
		persist(t, peer, false)
		same(t, ids(drainWithLimit(t, peer, 1, "a", 64)), ids(batch))
	}
}

// losingStore counts the store's calls with those of the client.
type losingStore struct {
	*MemoryPersistenceStore
	*losing
}

func (l losingStore) Put(ctx context.Context, key string, body []byte) error {
	defer l.next()()
	return l.MemoryPersistenceStore.Put(ctx, key, body)
}

func (l losingStore) List(ctx context.Context, prefix string) ([]string, error) {
	defer l.next()()
	return l.MemoryPersistenceStore.List(ctx, prefix)
}

func (l losingStore) Delete(ctx context.Context, key string) error {
	defer l.next()()
	return l.MemoryPersistenceStore.Delete(ctx, key)
}

// readStore calls before ahead of each read.
type readStore struct {
	*MemoryPersistenceStore
	before func()
}

func (s readStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.before()
	return s.MemoryPersistenceStore.Get(ctx, key)
}

// Another worker lists the objects right after the loss, and reads them once the old holder is done.
func TestPersistenceLateDeleteKeepsWhatARecoveryNeeds(t *testing.T) {
	container(t)
	c, retry := raw(t), 1
	for _, reply := range []bool{false, true} {
		for at, done := 1, false; !done; at++ {
			name, store := namespace(), NewMemoryPersistenceStore()
			q := manual(t, name, store, 20, nil)
			persist(t, q, false)
			_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{MaxRetries: 3, RetryDelayMS: &retry})
			check(t, e)
			batch := jobs(3, 0)
			for _, x := range batch {
				_, e := q.PublishEvent(bg, 1, x, 0)
				check(t, e)
			}
			age := func() { time.Sleep(25 * time.Millisecond) }
			age()
			persist(t, q, false)
			// The retries move to a new object, which leaves the first one without a job.
			rows, e := q.ConsumeEvents(bg, 1, "a", 3, ReadOptions{})
			check(t, e)
			for _, d := range rows {
				_, e := q.FailEvent(bg, 1, "a", d.Receipt, "retry")
				check(t, e)
			}
			age()
			_, e = q.MaintainConsumerEvents(bg, 2048)
			check(t, e)
			age()
			next := open(t, name, nil, nil)
			swept, passed := make(chan struct{}), make(chan error, 1)
			link := &losing{at: at, times: 1, reply: reply, lose: func() {
				wipe(t, c, name)
				listed := make(chan struct{})
				var once sync.Once
				restart(t, next, readStore{store, func() { once.Do(func() { close(listed) }); <-swept }}, 20)
				finished := make(chan struct{})
				go func() {
					defer close(finished)
					passed <- next.MaintainPersistence(bg, false)
				}()
				select {
				case <-listed:
				case <-finished:
				}
			}}
			q.persistence.s.store = losingStore{store, link}
			q.nodes[0].db = losingClient{q.nodes[0].db, link}
			persist(t, q, true)
			close(swept)
			if done = link.calls < at; done {
				break
			}
			check(t, <-passed)
			persist(t, next, false)
			if got := ids(drain(t, next, 1, "a")); !slices.Equal(got, ids(batch)) {
				t.Fatalf("call %d, reply %v: got %d of %d", at, reply, len(got), len(batch))
			}
		}
	}
}

func TestPersistencePlansAgainWithoutAGoneObject(t *testing.T) {
	container(t)
	name, store := namespace(), NewMemoryPersistenceStore()
	q := open(t, name, store, nil)
	persist(t, q, false)
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	// Too much to keep between the plan and the restore, so each object is read again.
	batch := jobs(18000, 512)
	publish(t, q, batch)
	time.Sleep(25 * time.Millisecond)
	persist(t, q, false)
	check(t, q.Close())
	old, e := store.List(bg, "")
	check(t, e)
	next := open(t, name, store, nil)
	persist(t, next, false)
	check(t, next.Close())
	planned, reads := count(store), 0
	wipe(t, raw(t), name)
	peer := manual(t, name, readStore{store, func() {
		if reads++; reads > planned {
			for _, key := range old {
				check(t, store.Delete(bg, key))
			}
		}
	}}, 20, nil)
	persist(t, peer, false)
	persist(t, peer, false)
	if reads <= planned {
		t.Fatal("no object was read again")
	}
	same(t, ids(drainWithLimit(t, peer, 1, "a", 512)), ids(batch))
}

func TestPersistenceSecret(t *testing.T) {
	container(t)
	name, store, c := namespace(), NewMemoryPersistenceStore(), raw(t)
	secret := func(o *DistributedOptions) { o.Persistence.Secret = bytes.Repeat([]byte("s"), 32) }
	q := open(t, name, store, secret)
	persist(t, q, false)
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	var jobs []Event
	for range 4 {
		x := job(time.Time{})
		_, e = q.PublishEvent(bg, 1, x, 0)
		check(t, e)
		jobs = append(jobs, x)
		time.Sleep(40 * time.Millisecond)
		persist(t, q, false)
	}
	keys, _ := store.List(bg, "")
	if len(keys) != 4 {
		t.Fatal("expected four objects, got", len(keys))
	}
	get := func(i int) []byte {
		body, e := store.Get(bg, keys[i])
		check(t, e)
		return bytes.Clone(body)
	}
	forged := get(0)
	forged[len(forged)-1] ^= 1
	check(t, store.Put(bg, keys[0], forged))
	check(t, store.Put(bg, keys[1], get(1)[17+32:]))
	check(t, store.Put(bg, keys[2], get(3)))
	wipe(t, c, name)
	var mu sync.Mutex
	var errs []error
	peer := open(t, name, store, func(o *DistributedOptions) {
		secret(o)
		o.OnIdleError = func(e error) { mu.Lock(); errs = append(errs, e); mu.Unlock() }
	})
	persist(t, peer, false)
	same(t, ids(drain(t, peer, 1, "a")), []string{jobs[3].ID})
	mu.Lock()
	defer mu.Unlock()
	if len(errs) != 3 || !strings.Contains(errs[0].Error(), "no valid signature") {
		t.Fatal(errs)
	}
	if _, e := persistenceSettings(&PersistenceOptions{Store: store, Secret: []byte("short")}); e == nil {
		t.Fatal("a short secret was accepted")
	}
}
