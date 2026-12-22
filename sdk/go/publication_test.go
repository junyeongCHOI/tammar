package tammar

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestEventTypeSegments(t *testing.T) {
	for _, value := range []string{"job", "a.Z-9._", strings.Repeat("x", 128)} {
		if !validEventType(value) {
			t.Fatalf("rejected %q", value)
		}
	}
	for _, value := range []string{"", ".", "..", "x.", ".x", "a..b", "*", "a.*", "a b", "a\n", "한글", strings.Repeat("x", 129)} {
		if validEventType(value) {
			t.Fatalf("accepted %q", value)
		}
	}
}

func TestRequiredGroupsValidateLocally(t *testing.T) {
	q := &Client{}
	for _, name := range []string{"", " leading", "trailing ", "a\nb", "\xff", strings.Repeat("a", 129)} {
		if _, err := q.PublishEventWithRequiredGroups(bg, 1, job(time.Time{}), 0, []string{"ok", name}); !errors.Is(err, errInvalid) {
			t.Fatalf("required group %q: %v", name, err)
		}
	}
}

func TestRequiredGroupsDirect(t *testing.T) {
	container(t)
	name := namespace()
	q, err := Open(Options{URL: testURL, Namespace: name})
	check(t, err)
	defer q.Close()
	defer wipe(t, raw(t), name)
	_, err = q.CreateConsumerGroup(bg, 1, "audit", ConsumerOptions{})
	check(t, err)
	event := job(time.Time{})
	event.Type = "order.created"
	required := []string{"orders", "결제", "orders"}
	_, err = q.CreateConsumerGroup(bg, 1, "orders", ConsumerOptions{Filters: []string{"order.*"}})
	check(t, err)
	// An unrelated subscriber must not hide a missing or filtered-out group.
	for i := 0; i < 2; i++ {
		if ok, err := q.PublishEventWithRequiredGroups(bg, 1, event, 0, required); err == nil || ok {
			t.Fatalf("accepted before every required group matched: %v, %v", ok, err)
		}
		if i == 0 {
			_, err = q.CreateConsumerGroup(bg, 1, "결제", ConsumerOptions{Filters: []string{"order.cancelled"}})
			check(t, err)
		}
	}
	check(t, q.SetConsumerFilters(bg, 1, "결제", []string{event.Type}))
	if ok, err := q.PublishEventWithRequiredGroups(bg, 1, event, 0, required); err != nil || !ok {
		t.Fatalf("publish after registration: %v, %v", ok, err)
	}
	if ok, err := q.PublishEvent(bg, 1, event, 0); err != nil || ok {
		t.Fatalf("replay: %v, %v", ok, err)
	}
	for _, group := range []string{"audit", "orders", "결제"} {
		rows, err := q.ConsumeEvents(bg, 1, group, 2, ReadOptions{})
		check(t, err)
		if len(rows) != 1 || rows[0].ID != event.ID {
			t.Fatalf("expected one delivery to %q", group)
		}
	}
}

func TestRequiredGroupsDistributed(t *testing.T) {
	container(t)
	for _, extra := range []Object{nil, {"autoBatch": false, "completionGraceMs": 0, "fastSingle": true}} {
		q := open(t, namespace(), nil, func(o *DistributedOptions) { o.Extra = extra })
		_, err := q.CreateConsumerGroup(bg, 1, "workers", ConsumerOptions{})
		check(t, err)
		e := job(time.Time{})
		if ok, err := q.PublishEventWithRequiredGroups(bg, 1, e, 0, []string{"missing"}); err == nil || ok {
			t.Fatalf("required single bypassed validation: %v, %v", ok, err)
		}
		if ok, err := q.PublishEventWithRequiredGroups(bg, 1, e, 0, []string{"workers"}); err != nil || !ok {
			t.Fatalf("required single: %v, %v", ok, err)
		}
		if ok, err := q.PublishEventWithRequiredGroups(bg, 1, job(time.Time{}), 0, nil); err != nil || !ok {
			t.Fatalf("ordinary single: %v, %v", ok, err)
		}
		if n := len(drain(t, q, 1, "workers")); n != 2 {
			t.Fatalf("got %d jobs", n)
		}
	}
}

func TestRequiredGroupsShardPreflight(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.URL = ""
		o.Shards = []string{testURL, testURL}
	})
	_, err := q.CreateConsumerGroup(bg, 1, "audit", ConsumerOptions{})
	check(t, err)
	_, err = q.CreateConsumerGroup(bg, 1, "orders", ConsumerOptions{Filters: []string{"order.created"}})
	check(t, err)
	events := jobs(4, 32)
	for shard, kind := range []string{"order.created", "order.cancelled"} {
		ids, err := routedIDs(2, 2, shard)
		check(t, err)
		for i, id := range ids {
			e := &events[2*shard+i]
			e.ID, e.Type = id, kind
			if i == 0 {
				e.ScheduledAt = time.UnixMilli(1700000000000)
			}
		}
	}
	publish := func() (int, error) {
		return q.PublishEventsWithRequiredGroups(bg, 1, events, 0, []string{"orders"})
	}
	if n, err := publish(); err == nil || n != 0 {
		t.Fatalf("accepted filtered shard: %d, %v", n, err)
	}
	if n := len(drain(t, q, 1, "audit")); n != 0 {
		t.Fatalf("wrote %d jobs before all shards passed preflight", n)
	}
	check(t, q.SetConsumerFilters(bg, 1, "orders", []string{"order.*"}))
	for _, want := range []int{len(events), 0} {
		if n, err := publish(); err != nil || n != want {
			t.Fatalf("published %d, %v, want %d", n, err, want)
		}
	}
	if n, err := q.PublishEventsWithRequiredGroups(bg, 1, events, 0, []string{"missing"}); err == nil || n != 0 {
		t.Fatalf("unchecked replay: %d, %v", n, err)
	}
	if n := len(drain(t, q, 1, "orders")); n != len(events) {
		t.Fatalf("got %d deliveries", n)
	}
}

func TestRequiredGroupsInvoke(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, nil)
	rows := []Object{}
	for _, kind := range []string{"one", "two"} {
		_, err := q.CreateConsumerGroup(bg, 1, kind, ConsumerOptions{Filters: []string{kind}})
		check(t, err)
		rows = append(rows, Object{"eventId": uuid.NewString(), "type": kind, "payload": []byte(kind), "requiredGroups": []any{kind}})
	}
	options := Object{"requiredGroups": []string{"audit"}, "ttlMs": 60000}
	if _, err := q.Invoke(bg, "publishEvents", 1, rows, options); err == nil {
		t.Fatal("ignored common required groups")
	}
	_, err := q.CreateConsumerGroup(bg, 1, "audit", ConsumerOptions{})
	check(t, err)
	for _, bad := range []any{[]string{"one"}, "two", []any{123}, []string{""}} {
		rows[1]["requiredGroups"] = bad
		if _, err := q.Invoke(bg, "publishEvents", 1, rows, options); err == nil {
			t.Fatalf("ignored invalid requirement %v", bad)
		}
	}
	rows[1]["requiredGroups"] = []string{"two"}
	if n, err := q.Invoke(bg, "publishEvents", 1, rows, options); err != nil || n != 2 {
		t.Fatalf("mixed batch: %v, %v", n, err)
	}
	rows[1]["type"] = "one"
	rows[1]["eventId"] = uuid.NewString()
	if _, err := q.Invoke(bg, "publishEvents", 1, rows, options); err == nil {
		t.Fatal("unchecked packed group union")
	}
	if _, err := q.Invoke(bg, "publishEvent", 1, rows[1], 0); err == nil {
		t.Fatal("ignored single required groups")
	}
}

func TestRequiredGroupsStream(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, nil)
	_, err := q.CreateConsumerGroup(bg, 1, "one", ConsumerOptions{Filters: []string{"job"}})
	check(t, err)
	_, err = q.CreateConsumerGroup(bg, 1, "audit", ConsumerOptions{})
	check(t, err)
	type stream func(context.Context, int64, <-chan Event, int64, BatchOptions, []string) (int64, error)
	for _, publish := range []stream{q.PublishStreamWithRequiredGroups, q.nodes[0].PublishStreamWithRequiredGroups} {
		source := make(chan Event, 3)
		source <- job(time.Time{})
		source <- job(time.Time{})
		bad := job(time.Time{})
		bad.Type = "other"
		source <- bad
		close(source)
		n, err := publish(bg, 1, source, 0, BatchOptions{MaxEvents: 2}, []string{"one"})
		if err == nil || n != 2 || len(drain(t, q, 1, "audit")) != 2 {
			t.Fatalf("expected only the first batch, got %d, %v", n, err)
		}
	}
}

func TestFrameBudgetSplitsAtPayloadBoundary(t *testing.T) {
	q := &Client{}
	body := make([]byte, maxBytes/2)
	body[0] = 42
	batch := []Event{{Payload: body}, {Payload: []byte("small")}, {Payload: body}}
	wire, count := q.encodeFrame(batch)
	if count != 2 {
		t.Fatalf("first frame has %d events", count)
	}
	budget := pageBytes
	parts, err := decodeFrame(wire, &budget)
	check(t, err)
	if len(parts) != count || !bytes.Equal(parts[0], body) || string(parts[1]) != "small" {
		t.Fatal("unexpected frame payloads")
	}
}

func TestPartialWireViewAndWritableFrame(t *testing.T) {
	q := &Client{}
	input := jobs(3, 1024)
	wire, n := q.encodeFrame(input)
	if n != len(input) || wire[9] != 2 {
		t.Fatal("expected an uncompressed frame")
	}
	budget := pageBytes
	view, err := frameBodies(wire, &budget, true)
	check(t, err)
	writable, err := decodeFrame(wire, &budget)
	check(t, err)
	if &view[0][0] != &wire[14+20+4] {
		t.Fatal("read-only frame cloned the wire payload")
	}
	writable[0][0] ^= 1
	if !bytes.Equal(view[0], input[0].Payload) || cap(writable[0]) != len(writable[0]) {
		t.Fatal("writable frame aliases the wire or an adjacent payload")
	}
}

func TestPartialTurnKeepsCachedScheduleAndStopsOnReplay(t *testing.T) {
	container(t)
	name := namespace()
	q, err := Open(Options{URL: testURL, Namespace: name})
	check(t, err)
	defer q.Close()
	defer wipe(t, raw(t), name)
	_, err = q.CreateConsumerGroup(bg, 1, "workers", ConsumerOptions{})
	check(t, err)
	events := make([]Event, 10)
	for i := range events {
		events[i] = job(time.UnixMilli(1700000000000 - int64(i)))
	}
	_, err = q.PublishEvents(bg, 1, events, 0)
	check(t, err)
	read := ReadOptions{Scheduled: true}
	first, err := q.ConsumeEvents(bg, 1, "workers", 4, read)
	check(t, err)
	if len(first) != 4 || q.partial.Load() == nil {
		t.Fatal("expected a cached partial frame")
	}
	acked, next, err := q.TurnEventBlocks(bg, 1, "workers", first, 4, read)
	check(t, err)
	if acked != 4 || len(next) != 4 || next[0].ID != events[5].ID || !bytes.Equal(next[3].Payload, events[2].Payload) {
		t.Fatal("turn lost the scheduled order")
	}
	acked, stale, err := q.TurnEventBlocks(bg, 1, "workers", first, 4, read)
	check(t, err)
	if acked != 0 || len(stale) != 0 {
		t.Fatal("replayed ACK advanced the turn")
	}
	acked, last, err := q.TurnEventBlocks(bg, 1, "workers", next, 4, read)
	check(t, err)
	if acked != 4 || len(last) != 2 || last[1].ID != events[0].ID {
		t.Fatal("lost the tail after replay")
	}
	acked, rest, err := q.TurnEventBlocks(bg, 1, "workers", last, 4, read)
	check(t, err)
	if acked != 2 || len(rest) != 0 {
		t.Fatal("tail was not settled")
	}
}

func TestDistributedBlockTurnDoesNotAdvanceOnReplay(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.URL = ""
		o.Shards = []string{testURL, testURL}
	})
	_, err := q.CreateConsumerGroup(bg, 1, "workers", ConsumerOptions{})
	check(t, err)
	ids, err := q.NewEventIDs(bg, 6)
	check(t, err)
	events := jobs(6, 32)
	for i := range events {
		events[i].ID = ids[i]
	}
	_, err = q.PublishEvents(bg, 1, events, 0)
	check(t, err)
	first, err := q.ConsumeEventBlocks(bg, 1, "workers", 2, ReadOptions{})
	check(t, err)
	next, err := q.TurnEventBlocks(bg, 1, "workers", first, 2, ReadOptions{})
	check(t, err)
	if next["acknowledged"] != float64(2) {
		t.Fatal("first turn failed")
	}
	if n, err := q.AckEventBlocks(bg, 1, "workers", first); err != nil || n != 2 {
		t.Fatalf("repeated plain ACK: %d, %v", n, err)
	}
	stale, err := q.TurnEventBlocks(bg, 1, "workers", first, 2, ReadOptions{})
	check(t, err)
	if stale["acknowledged"] != float64(0) || len(stale["blocks"].([]Object)) != 0 {
		t.Fatal("replayed turn claimed new events")
	}
	routes := []Object{{"lane": 1, "scheduled": false, "readShard": owner(ids[0], 2)}}
	pages := []Object{{"lane": 1, "blocks": next["blocks"]}}
	for _, want := range []float64{2, 0} {
		page, err := q.TurnEventPages(bg, "workers", pages, routes, 1, nil)
		check(t, err)
		if page["acknowledged"] != want || len(page["pages"].([]Object)) != int(want)/2 {
			t.Fatal("unexpected page turn result")
		}
	}
}

// The dispatch semaphore evaluates ctx.Done after selecting a shard. Expire
// that assignment at this exact boundary without relying on timer delays.
type expireAtDispatch struct {
	context.Context
	expire func()
}

func (c expireAtDispatch) Done() <-chan struct{} {
	c.expire()
	return c.Context.Done()
}

func TestAssignmentExpiresBeforeDispatch(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.URL = ""
		o.Shards = []string{testURL}
		o.WorkerGroup = "workers"
		o.WorkerLeaseMS = 300000
	})
	active := q.active.Load()
	expire := func() context.Context {
		q.active.Store(active)
		return expireAtDispatch{bg, sync.OnceFunc(func() {
			q.active.Store(&assignment{active.ids, time.Now()})
		})}
	}
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	_, err = q.PublishEvents(bg, 1, jobs(8, 32), 0)
	check(t, err)
	first, err := q.ConsumeEvent(bg, 1, "g", ReadOptions{})
	check(t, err)
	next, err := q.TurnEvent(expire(), 1, "g", &first.Receipt, ReadOptions{})
	check(t, err)
	if next["acknowledged"] != true || next["event"] != nil {
		t.Error("expired event turn must only ACK")
	}
	blocks, err := q.ConsumeEventBlocks(expire(), 1, "g", 2, ReadOptions{})
	check(t, err)
	pages, err := q.ConsumeEventPages(expire(), "g", []Object{{"lane": 1}}, 2, nil)
	check(t, err)
	if len(blocks) != 0 || len(pages) != 0 {
		t.Error("expired worker claimed blocks or pages")
	}
	q.active.Store(active)
	if got := len(drain(t, q, 1, "g")); got != 7 {
		t.Errorf("remaining messages = %d, want 7", got)
	}
	_, err = q.EnqueueBatch(bg, 2, []string{uuid.NewString(), uuid.NewString()}, []string{"first", "next"}, 0)
	check(t, err)
	message, err := q.Consume(bg, 2, 0)
	check(t, err)
	turn, err := q.Turn(expire(), 2, message, 0)
	check(t, err)
	if turn["acknowledged"] != true || turn["message"] != nil {
		t.Error("expired legacy turn must only ACK")
	}
}

func TestPartialFanoutReusesFrameAcrossReads(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.FanoutGroups = []string{"a", "b"}
		o.Extra = Object{"readyFanout": true}
	})
	for _, group := range q.opts.FanoutGroups {
		_, err := q.CreateConsumerGroup(bg, 1, group, ConsumerOptions{})
		check(t, err)
	}
	events := jobs(12, 1024)
	_, err := q.PublishEvents(bg, 1, events, 0)
	check(t, err)
	var cached *partialFrames
	for i := 0; i < 3; i++ {
		var page Object
		if i == 1 {
			page, err = q.ConsumeReadyFanoutBlocks(bg, 4, nil)
		} else {
			page, err = q.ConsumeFanoutBlocks(bg, 1, 4, ReadOptions{})
		}
		check(t, err)
		frame := q.nodes[0].partial.Load()
		if i == 0 {
			cached = frame
		}
		if cached == nil || i < 2 && frame != cached || i == 2 && frame != nil {
			t.Fatalf("partial fanout cache not reused or released on read %d", i)
		}
		blocks := page["blocks"].([]Object)
		if len(blocks) != 1 || blocks[0]["eventIds"].([]string)[0] != events[4*i].ID {
			t.Fatal("wrong partial fanout IDs")
		}
		bodies := blocks[0]["payloads"].([][]byte)
		if !bytes.Equal(bodies[0], events[4*i].Payload) {
			t.Fatal("wrong partial fanout payload")
		}
		clear(bodies[0])
		if !bytes.Equal(cached.frames[0].bodies[4*i], events[4*i].Payload) {
			t.Fatal("mutable payload exposed the shared cache")
		}
		n, err := q.AckFanoutBlocks(bg, 1, blocks)
		check(t, err)
		if n != 4 {
			t.Fatalf("fanout ACK = %d", n)
		}
	}
}

func TestInterleavedPartialReadsKeepEachLane(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, nil)
	var batches [2][]Event
	for i := range batches {
		lane := int64(i + 1)
		_, err := q.CreateConsumerGroup(bg, lane, "g", ConsumerOptions{})
		check(t, err)
		batches[i] = jobs(12, 1024)
		_, err = q.PublishEvents(bg, lane, batches[i], 0)
		check(t, err)
	}
	for step := range 3 {
		for i, batch := range batches {
			lane := int64(i + 1)
			rows, err := q.ConsumeEvents(bg, lane, "g", 4, ReadOptions{})
			check(t, err)
			if len(rows) != 4 {
				t.Fatalf("expected four deliveries, got %d", len(rows))
			}
			for j, d := range rows {
				want := batch[step*4+j]
				if d.ID != want.ID || !bytes.Equal(d.Payload, want.Payload) {
					t.Fatal("wrong lane or frame")
				}
			}
			if step == 0 && i == 1 {
				args := params{}
				q.nodes[0].offerFrame(args, 4)
				keys, _ := args["cache"].([]string)
				if len(keys) != 2 || keys[0] == keys[1] {
					t.Fatalf("missing cache keys: %v", keys)
				}
			}
		}
	}
	if q.nodes[0].partial.Load() != nil {
		t.Fatal("completed frames still cached")
	}
}

func TestAutoPublisherKeepsReplayMaskAndPayloads(t *testing.T) {
	container(t)
	const size = 16
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.Extra = Object{"autoBatch": Object{"maxItems": size, "maxWaitMs": 100}}
	})
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	events := jobs(size, 32)
	want := map[string][]byte{}
	for i := range events {
		events[i].Payload = bytes.Repeat([]byte{byte(i)}, 19*i)
		want[events[i].ID] = events[i].Payload
	}
	_, err = q.PublishEvents(bg, 1, events[:1], 0)
	check(t, err)
	events[0].ID = strings.ToUpper(events[0].ID)
	var wg sync.WaitGroup
	for i, event := range events {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ok, err := q.PublishEvent(bg, 1, event, 0); err != nil || ok != (i != 0) {
				t.Errorf("auto publish %d returned %v, %v", i, ok, err)
			}
		}()
	}
	wg.Wait()
	check(t, q.Flush(bg))
	for _, d := range drain(t, q, 1, "g") {
		if body, ok := want[d.ID]; !ok || !bytes.Equal(body, d.Payload) {
			t.Fatal("wrong auto publication payload")
		}
		delete(want, d.ID)
	}
	if len(want) != 0 {
		t.Fatalf("missing %d deliveries", len(want))
	}
}

func TestMixedShardPublicationValidatesBeforeWriting(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.URL = ""
		o.Shards = []string{testURL, testURL}
	})
	_, err := q.CreateConsumerGroup(bg, 1, "workers", ConsumerOptions{})
	check(t, err)
	events := jobs(130, 32)
	for i := range events {
		if i%2 == 0 {
			events[i].ScheduledAt = time.UnixMilli(-int64(i%7) * 300000)
		}
		events[i].Payload[0] = byte(i)
	}
	// Force two shards, including two spellings of the same UUID in a batch.
	events[0].ID = "abcd0000-0000-4000-8000-000000000000"
	events[1].ID = "abcd0000-0000-4000-8000-000000000001"
	for _, id := range []string{strings.ToUpper(events[0].ID), strings.Repeat("z", 36), "invalid"} {
		bad := events[1]
		bad.ID = id
		if _, err := q.PublishEvents(bg, 1, []Event{events[0], events[1], bad}, 0); err == nil {
			t.Fatalf("accepted ID %q", id)
		}
	}
	for _, want := range []int{len(events), 0} {
		if n, err := q.PublishEvents(bg, 1, events, 0); err != nil || n != want {
			t.Fatalf("publish = %d, %v, want %d", n, err, want)
		}
	}
	seen := make(map[string]bool)
	for _, d := range drain(t, q, 1, "workers") {
		event := events[d.Payload[0]]
		if seen[d.ID] || d.ID != event.ID || !bytes.Equal(d.Payload, event.Payload) || !d.ScheduledAt.Equal(event.ScheduledAt) {
			t.Fatal("mixed publication lost ID, time or payload")
		}
		seen[d.ID] = true
	}
	if len(seen) != len(events) {
		t.Fatalf("received %d events, want %d", len(seen), len(events))
	}
}

func TestCompactCommandsRespectInflightLimit(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.MaxInflight = 1
		o.Extra = Object{"fastSingle": true, "autoBatch": false, "completionGraceMs": 0}
	})
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	first := job(time.Time{})
	_, err = q.PublishEvent(bg, 1, first, 0)
	check(t, err)
	q.slots <- struct{}{}
	for _, call := range []func(context.Context) error{
		func(ctx context.Context) error { _, e := q.PublishEvent(ctx, 1, job(time.Time{}), 0); return e },
		func(ctx context.Context) error { _, e := q.TurnEvent(ctx, 1, "g", nil, ReadOptions{}); return e },
		func(ctx context.Context) error { _, e := q.ConsumeEvent(ctx, 1, "g", ReadOptions{}); return e },
	} {
		ctx, cancel := context.WithTimeout(bg, 10*time.Millisecond)
		err := call(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("command bypassed the occupied slot: %v", err)
		}
	}
	<-q.slots
	canceled, cancel := context.WithCancel(bg)
	cancel()
	if _, err := q.ConsumeEvent(canceled, 1, "g", ReadOptions{}); err != context.Canceled {
		t.Fatalf("canceled before dispatch must have a known outcome: %v", err)
	}
	if got := drain(t, q, 1, "g"); len(got) != 1 || got[0].ID != first.ID {
		t.Fatal("a canceled command reached Valkey")
	}
}

func TestSingleReadKeepsCompactRoute(t *testing.T) {
	container(t)
	for _, scheduled := range []bool{false, true} {
		q := open(t, namespace(), nil, func(o *DistributedOptions) {
			o.URL, o.Shards = "", []string{testURL, testURL}
			o.Extra = Object{"fastSingle": true, "autoBatch": false, "completionGraceMs": 0}
		})
		_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
		check(t, err)
		read := ReadOptions{Scheduled: scheduled, Worker: "consumer"}
		events := jobs(3, 64)
		for i := range events {
			events[i].ID = fmt.Sprintf("00000000-0000-4000-8000-%012x", 2*i+1)
			if scheduled {
				events[i].ScheduledAt = time.UnixMilli(1700000000000 + int64(i))
			}
			_, err = q.PublishEvent(bg, 1, events[i], 0)
			check(t, err)
		}
		rows, err := q.ConsumeOnShard(bg, 1, "g", 0, 1, read)
		check(t, err)
		if len(rows) != 0 {
			t.Fatal("claimed from the wrong shard")
		}
		for i := range events {
			row, err := q.ConsumeEvent(bg, 1, "g", read)
			check(t, err)
			if row == nil || row.ID != events[i].ID || !row.ScheduledAt.Equal(events[i].ScheduledAt) {
				t.Fatal("wrong compact read")
			}
			node := q.nodes[1]
			live, err := node.db.Do(bg, node.db.B().Hexists().Key(node.prefix+"single").Field("t"+row.Receipt).Build()).AsBool()
			check(t, err)
			if !live {
				t.Fatal("single read expanded the compact queue")
			}
			ok, err := q.AckEvent(bg, 1, "g", row.Receipt)
			check(t, err)
			if !ok {
				t.Fatal("compact receipt was not acknowledged")
			}
		}
	}
}

func TestCompactSingleReadExpiryAndClock(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.URL, o.Shards = "", []string{testURL}
		o.WorkerGroup, o.WorkerLeaseMS = "workers", 300000
		o.Extra = Object{"fastSingle": true, "autoBatch": false, "completionGraceMs": 0}
	})
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	events := jobs(2, 64)
	for _, event := range events {
		_, err = q.PublishEvent(bg, 1, event, 0)
		check(t, err)
	}
	active := q.active.Load()
	expire := func() context.Context {
		return expireAtDispatch{bg, sync.OnceFunc(func() {
			q.active.Store(&assignment{active.ids, time.Now()})
		})}
	}
	read := ReadOptions{Worker: "consumer"}
	none, err := q.ConsumeEvent(expire(), 1, "g", read)
	check(t, err)
	if none != nil {
		t.Fatal("expired worker claimed a compact delivery")
	}
	q.active.Store(active)
	first, err := q.ConsumeEvent(bg, 1, "g", read)
	check(t, err)
	if first == nil || first.ID != events[0].ID {
		t.Fatal("first compact delivery missing")
	}
	turn, err := q.TurnEvent(expire(), 1, "g", &first.Receipt, read)
	check(t, err)
	if turn["acknowledged"] != true || turn["event"] != nil {
		t.Fatal("expired worker must only settle the previous receipt")
	}
	q.active.Store(active)
	var clock int64
	rows, err := q.consume(bg, 1, "g", 1, readFields(read), &clock)
	check(t, err)
	if clock <= 0 || len(rows) != 1 || rows[0].ID != events[1].ID {
		t.Fatal("timed read requires the server clock and the remaining event")
	}
}

func TestCompactRouteOpenedDuringColdRead(t *testing.T) {
	container(t)
	for _, at := range []time.Time{{}, time.UnixMilli(1700000000000)} {
		q := open(t, namespace(), nil, func(o *DistributedOptions) {
			o.Extra = Object{"fastSingle": true, "autoBatch": false, "completionGraceMs": 0}
		})
		_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
		check(t, err)
		event := job(at)
		read := ReadOptions{Scheduled: !at.IsZero()}
		node := q.nodes[0]
		opened := false
		// Insert the first job after the compact miss, before the ordinary read.
		node.db = &restores{Client: node.db, op: "e:claim", fail: func(Object) bool {
			if !opened {
				opened = true
				n, err := q.offer(bg, 1, event, 0)
				check(t, err)
				if n <= 0 {
					t.Fatal("failed to initialize compact route")
				}
			}
			return false
		}}
		first, err := q.TurnEvent(bg, 1, "g", nil, read)
		check(t, err)
		if !opened || first["event"] != nil {
			t.Fatal("a cold fallback expanded the newly created compact route")
		}
		next, err := q.TurnEvent(bg, 1, "g", nil, read)
		check(t, err)
		if next["event"].(Object)["eventId"] != event.ID {
			t.Fatal("lost the first compact event")
		}
	}
}

func TestCompactWireAndTypedTurn(t *testing.T) {
	container(t)
	for _, scheduled := range []bool{false, true} {
		q := open(t, namespace(), nil, func(o *DistributedOptions) {
			o.URL, o.Shards = "", []string{testURL}
			o.Extra = Object{"fastSingle": true, "autoBatch": false, "completionGraceMs": 0}
		})
		const lane = int64(-123456789)
		_, err := q.CreateConsumerGroup(bg, lane, "g", ConsumerOptions{})
		check(t, err)
		event := job(time.Time{})
		event.Type = "order.Job-2_x"
		event.ID = strings.ToUpper(event.ID)
		var expiry any = false
		prefix, ttl := "I", int64(0)
		if scheduled {
			event.ScheduledAt = time.Now().Add(-time.Second).Truncate(time.Millisecond)
			prefix, ttl = "S", 600000
			expiry = ttl
		}
		ok, err := q.PublishEvent(bg, lane, event, ttl)
		check(t, err)
		if !ok {
			t.Fatal("single offer was not published")
		}
		node := q.nodes[0]
		read := func(field string) string {
			v, err := node.db.Do(bg, node.db.B().Hget().Key(node.prefix+"single").Field(field).Build()).ToString()
			check(t, err)
			return v
		}
		route := prefix + string(canonical([]any{decimal(lane), event.Type, scheduled, expiry}))
		sig := base64.RawURLEncoding.EncodeToString(signatures(decimal(lane), []Event{event}))
		if read("p") != route || read(strings.ToLower(event.ID)) != sig {
			t.Fatal("compact offer changed the route or payload signature")
		}
		opts := ReadOptions{Scheduled: scheduled, Worker: "worker"}
		first, err := q.TurnEvent(bg, lane, "g", nil, opts)
		check(t, err)
		row := first["event"].(Object)
		if first["acknowledged"] != false || row["eventId"] != strings.ToLower(event.ID) ||
			!bytes.Equal(row["payload"].([]byte), event.Payload) || !row["scheduledAt"].(time.Time).Equal(event.ScheduledAt) {
			t.Fatal("unexpected compact delivery")
		}
		ticket := strings.ToUpper(row["receipt"].(string))
		for _, want := range []bool{true, false} {
			next, err := q.TurnEvent(bg, lane, "g", &ticket, opts)
			check(t, err)
			if next["acknowledged"] != want || next["event"] != nil {
				t.Fatal("incorrect final ACK or replay")
			}
		}
	}
}

func TestCompactFanoutKeepsEscapedGroupNames(t *testing.T) {
	container(t)
	groups := []string{"a<한글>", "b\"c"}
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.FanoutGroups = groups
		o.Extra = Object{"autoBatch": false, "completionGraceMs": 0}
	})
	for _, group := range groups {
		_, err := q.CreateConsumerGroup(bg, 1, group, ConsumerOptions{})
		check(t, err)
	}
	event := job(time.Time{})
	added, err := q.PublishEvent(bg, 1, event, 0)
	check(t, err)
	node := q.nodes[0]
	route, err := node.db.Do(bg, node.db.B().Hget().Key(node.prefix+"single").Field("p").Build()).ToString()
	check(t, err)
	if !added || route != "I"+string(canonical([]any{"1", event.Type, false, false, groups})) {
		t.Fatal("incorrect fanout route")
	}
	first, err := q.TurnFanout(bg, 1, nil, ReadOptions{})
	check(t, err)
	row := first["event"].(Object)
	token := row["receipt"].(string)
	if first["fallback"] != false || row["eventId"] != event.ID || len(token) != 72 {
		t.Fatal("unexpected shared delivery")
	}
	last, err := q.TurnFanout(bg, 1, &token, ReadOptions{})
	check(t, err)
	if last["acknowledged"] != true || last["event"] != nil {
		t.Fatal("shared turn did not settle the final delivery")
	}
}

func TestSingleOfferReadsIDFromRow(t *testing.T) {
	container(t)
	for _, at := range []time.Time{{}, time.UnixMilli(1700000000000)} {
		q := open(t, namespace(), nil, func(o *DistributedOptions) {
			o.Extra = Object{"fastSingle": true, "autoBatch": false, "completionGraceMs": 0}
		})
		_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
		check(t, err)
		event := job(at)
		for i := range 2 {
			event.ID = uuid.NewString()
			n, err := q.offer(bg, 1, event, 0)
			check(t, err)
			if n <= 0 {
				t.Fatalf("offer %d returned %d", i, n)
			}
			if n, err := q.offer(bg, 1, event, 0); err != nil || n != 0 {
				t.Fatalf("replay returned %d, %v", n, err)
			}
		}
		event.Payload[0] ^= 1
		if _, err := q.offer(bg, 1, event, 0); err == nil {
			t.Fatal("accepted conflicting ID")
		}
	}
}

func TestCompactOffersPauseBetweenRoutes(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.Extra = Object{"fastSingle": true, "autoBatch": false, "completionGraceMs": 0}
	})
	c := raw(t)
	lanes := []int64{1, 2}
	for _, lane := range lanes {
		_, err := q.CreateConsumerGroup(bg, lane, "g", ConsumerOptions{})
		check(t, err)
	}
	const n = 200
	start, before := time.Now(), scriptCalls(t, c)
	for i := range n {
		ok, err := q.PublishEvent(bg, lanes[i%2], job(time.Time{}), 0)
		check(t, err)
		if !ok {
			t.Fatal("not published")
		}
	}
	// Each pause may end in one more attempt of two requests.
	extra := scriptCalls(t, c) - before - n
	if limit := 4 + 2*int(time.Since(start)/offerPause); extra > limit {
		t.Fatalf("%d publishes cost %d extra requests, want at most %d", n, extra, limit)
	}
	for _, lane := range lanes {
		if got := drain(t, q, lane, "g"); len(got) != n/2 {
			t.Fatalf("lane %d delivered %d", lane, len(got))
		}
	}
	// The route opens again once a single lane has the shard to itself.
	time.Sleep(offerPause)
	_, err := q.PublishEvent(bg, 1, job(time.Time{}), 0)
	check(t, err)
	node := q.nodes[0]
	compact, err := node.db.Do(bg, node.db.B().Hexists().Key(node.prefix+"single").Field("p").Build()).AsBool()
	check(t, err)
	if !compact {
		t.Fatal("the compact route never opened again")
	}
}

func TestSingleReadsRememberOrdinaryQueue(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.Extra = Object{"fastSingle": true, "autoBatch": false, "completionGraceMs": 0}
	})
	c := raw(t)
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	_, err = q.PublishEvents(bg, 1, jobs(40, 32), 0)
	check(t, err)
	before := scriptCalls(t, c)
	for range 20 {
		row, err := q.ConsumeEvent(bg, 1, "g", ReadOptions{})
		check(t, err)
		_, err = q.AckEvent(bg, 1, "g", row.Receipt)
		check(t, err)
	}
	var token *string
	for i := range 21 {
		turn, err := q.TurnEvent(bg, 1, "g", token, ReadOptions{})
		check(t, err)
		if turn["acknowledged"] != (i > 0) || (turn["event"] == nil) != (i == 20) {
			t.Fatalf("turn %d: %v", i, turn)
		}
		if i < 20 {
			receipt := turn["event"].(Object)["receipt"].(string)
			token = &receipt
		}
	}
	for range 20 {
		if row, err := q.ConsumeEvent(bg, 1, "g", ReadOptions{Scheduled: true}); row != nil || err != nil {
			t.Fatal(row, err)
		}
	}
	// 20 reads, 20 ACKs, 21 turns and 20 empty reads, plus one compact miss.
	if calls := scriptCalls(t, c) - before; calls > 82 {
		t.Fatalf("81 operations took %d requests", calls)
	}
	// Readers must notice when a compact route opens, without expanding it.
	for round := range 2 {
		events := jobs(40, 32)
		for _, e := range events {
			_, err = q.PublishEvent(bg, 1, e, 0)
			check(t, err)
		}
		q.nodes[0].ordinary.Store(true)
		rows, receipts := make([]string, len(events)), make([]string, len(events))
		var wg sync.WaitGroup
		for i := range rows {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var id, receipt string
				if round == 0 {
					row, err := q.ConsumeEvent(bg, 1, "g", ReadOptions{})
					if err != nil || row == nil {
						t.Error(row, err)
						return
					}
					id, receipt = row.ID, row.Receipt
				} else {
					turn, err := q.TurnEvent(bg, 1, "g", nil, ReadOptions{})
					if err != nil || turn["event"] == nil {
						t.Error(turn, err)
						return
					}
					id, receipt = turn["event"].(Object)["eventId"].(string), turn["event"].(Object)["receipt"].(string)
				}
				node := q.nodes[0]
				live, err := node.db.Do(bg, node.db.B().Hexists().Key(node.prefix+"single").Field("t"+receipt).Build()).AsBool()
				if err != nil || !live {
					t.Errorf("read expanded the compact route: %v", err)
				}
				rows[i], receipts[i] = id, receipt
			}()
		}
		wg.Wait()
		want := ids(events)
		slices.Sort(rows)
		slices.Sort(want)
		same(t, rows, want)
		n, err := q.AckEvents(bg, 1, "g", receipts)
		check(t, err)
		if n != len(events) {
			t.Fatalf("acknowledged %d of %d", n, len(events))
		}
	}
}

func TestSerialPublisherAndPartialTurns(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, nil)
	_, err := q.CreateConsumerGroup(bg, 1, "workers", ConsumerOptions{})
	check(t, err)
	solo := job(time.Time{})
	for _, want := range []bool{true, false} {
		ok, err := q.PublishEvent(bg, 1, solo, 0)
		check(t, err)
		if ok != want || q.batch.timer != nil || q.batch.pending != 0 {
			t.Fatal("serial publish did not finish inline")
		}
	}
	if rows := drain(t, q, 1, "workers"); len(rows) != 1 || rows[0].ID != solo.ID {
		t.Fatal("unexpected delivery")
	}
	due := time.UnixMilli(1700000000000)
	batch := []Event{job(time.Time{}), job(time.Time{}), job(due), job(due)}
	for _, want := range []int{4, 0} {
		n, err := q.PublishEvents(bg, 1, batch, 0)
		check(t, err)
		if n != want {
			t.Fatalf("published %d, want %d", n, want)
		}
	}
	for _, scheduled := range []bool{false, true} {
		var token *string
		var got []string
		for i := 0; i < 3; i++ {
			turn, err := q.TurnEvent(bg, 1, "workers", token, ReadOptions{Scheduled: scheduled})
			check(t, err)
			if turn["acknowledged"] != (token != nil) {
				t.Fatal("unexpected ACK")
			}
			if i == 2 {
				if turn["event"] != nil {
					t.Fatal("unexpected delivery")
				}
				break
			}
			d := turn["event"].(Object)
			got = append(got, d["eventId"].(string))
			id := d["receipt"].(string)
			token = &id
			if (q.nodes[0].partial.Load() != nil) != (i == 0) {
				t.Fatal("partial frame was not retained and released")
			}
		}
		want := batch[:2]
		if scheduled {
			want = batch[2:]
		}
		if !slices.Equal(got, []string{want[0].ID, want[1].ID}) {
			t.Fatal("wrong delivery order")
		}
	}
}

func TestDefaultPublisherKeepsInflightWorkUntilFlush(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.MaxInflight = 1
		o.Extra = Object{"maxPending": 2}
	})
	_, err := q.CreateConsumerGroup(bg, 1, "workers", ConsumerOptions{})
	check(t, err)
	events := []Event{job(time.Time{}), job(time.Time{})}
	originals := [][]byte{bytes.Clone(events[0].Payload), bytes.Clone(events[1].Payload)}
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	// Block Valkey writes while the first call goes out alone and the second
	// goes through a window. No timing assumption about transport latency.
	q.slots <- struct{}{}
	release := sync.OnceFunc(func() { <-q.slots })
	defer release()
	pending := func() int {
		q.batch.mu.Lock()
		defer q.batch.mu.Unlock()
		return q.batch.pending
	}
	done := []chan error{make(chan error, 1), make(chan error, 1)}
	for i, e := range events {
		go func() {
			_, err := q.PublishEvent(ctx, 1, e, 0)
			done[i] <- err
		}()
		deadline := time.Now().Add(2 * time.Second)
		for pending() != i+1 {
			if time.Now().After(deadline) {
				t.Fatal("publication was not admitted")
			}
			time.Sleep(time.Millisecond)
		}
	}
	if _, err := q.PublishEvent(bg, 1, job(time.Time{}), 0); !errors.Is(err, ErrCapacity) {
		t.Fatalf("missing capacity limit: %v", err)
	}
	cancel()
	if _, err := q.PublishEvent(ctx, 1, job(time.Time{}), 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled before admission: %v", err)
	}
	for i := range events {
		if err := <-done[i]; !errors.Is(err, context.Canceled) || !errors.Is(err, ErrUnknownOutcome) {
			t.Fatalf("canceled during write %d: %v", i, err)
		}
		// The payload belongs to the caller again.
		clear(events[i].Payload)
	}
	if q.pending != 2 || q.used != 96 || pending() != 2 {
		t.Fatal("an abandoned write must keep its capacity")
	}
	wait, stop := context.WithTimeout(bg, 10*time.Millisecond)
	defer stop()
	if err := q.Flush(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("flush returned before pending writes: %v", err)
	}
	release()
	check(t, q.Flush(bg))
	if q.used != 0 || q.pending != 0 {
		t.Fatal("admission capacity was not released")
	}
	rows := drain(t, q, 1, "workers")
	if len(rows) != 2 {
		t.Fatalf("delivered %d of 2", len(rows))
	}
	for _, row := range rows {
		i := slices.IndexFunc(events, func(e Event) bool { return e.ID == row.ID })
		if i < 0 || !bytes.Equal(row.Payload, originals[i]) {
			t.Fatal("in-flight payloads changed")
		}
	}
}

func TestPublishEventHonorsDeadline(t *testing.T) {
	container(t)
	c := raw(t)
	for _, extra := range []Object{nil, {"autoBatch": Object{"maxItems": 8}}, {"autoBatch": false}} {
		q := open(t, namespace(), nil, func(o *DistributedOptions) { o.Extra = extra })
		_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
		check(t, err)
		events := jobs(3, 700)
		var want []string
		check(t, c.Do(bg, c.B().Arbitrary("CLIENT", "PAUSE", "600", "ALL").Build()).Error())
		ctx, cancel := context.WithTimeout(bg, 50*time.Millisecond)
		start := time.Now()
		other := make(chan error, 1)
		time.AfterFunc(20*time.Millisecond, func() {
			_, err := q.StorageStats(bg)
			other <- err
		})
		var wg sync.WaitGroup
		for _, e := range events {
			want = append(want, e.ID)
			e.Payload = bytes.Clone(e.Payload)
			wg.Add(1)
			go func() {
				defer wg.Done()
				ok, err := q.PublishEvent(ctx, 1, e, 0)
				if ok || !errors.Is(err, ErrUnknownOutcome) || !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("%v: %v, %v", extra, ok, err)
				}
				// The payload belongs to the caller again.
				clear(e.Payload)
			}()
		}
		wg.Wait()
		cancel()
		if waited := time.Since(start); waited > 400*time.Millisecond {
			t.Fatalf("%v: waited %v past a 50ms deadline", extra, waited)
		}
		// Batched writes leave the shared connection open for other callers.
		if err := <-other; err != nil && extra["autoBatch"] != false {
			t.Fatalf("%v: a deadline failed an unrelated call: %v", extra, err)
		}
		// Retrying the same IDs settles an unknown outcome.
		for _, e := range events {
			_, err := q.PublishEvent(bg, 1, e, 0)
			check(t, err)
		}
		check(t, q.Flush(bg))
		rows := drain(t, q, 1, "g")
		if len(rows) != len(events) {
			t.Fatalf("got %v, want %v", ids(rows), want)
		}
		for i, row := range rows {
			j := slices.Index(want, row.ID)
			if j < 0 || slices.Contains(ids(rows[:i]), row.ID) {
				t.Fatalf("got %v, want %v", ids(rows), want)
			}
			if !bytes.Equal(row.Payload, events[j].Payload) {
				t.Fatal("an abandoned write sent a reused payload")
			}
		}
	}
}

// Exercise the default adaptive publisher with one caller. Explicit batch
// settings and concurrent producers still use the shared timer.
func BenchmarkSerialPublish(b *testing.B) {
	container(b)
	q := open(b, namespace(), nil, nil)
	_, err := q.CreateConsumerGroup(bg, 1, "workers", ConsumerOptions{})
	check(b, err)
	event := job(time.Time{})
	id := uuid.New()
	var sequence uint32
	b.ReportAllocs()
	for b.Loop() {
		binary.BigEndian.PutUint32(id[12:], sequence)
		sequence++
		event.ID = id.String()
		if ok, err := q.PublishEvent(bg, 1, event, 0); !ok || err != nil {
			b.Fatal(ok, err)
		}
	}
}

func BenchmarkPreparePublication(b *testing.B) {
	for _, n := range []int{1, 64, 1000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			events := make([]Event, n)
			for i := range events {
				events[i] = job(time.Time{})
			}
			q := &Client{}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := q.preparePublication(events, 0); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
