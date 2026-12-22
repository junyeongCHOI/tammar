package tammar

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/valkey-io/valkey-go"
)

func framed(t *testing.T, groups map[string][]string) (*DistributedClient, string) {
	t.Helper()
	container(t)
	name := namespace()
	q := open(t, name, nil, nil)
	for group, filters := range groups {
		_, err := q.CreateConsumerGroup(bg, 1, group, ConsumerOptions{Filters: filters})
		check(t, err)
	}
	return q, name
}

func TestScheduledFramesHoldNeighborsInTime(t *testing.T) {
	q, _ := framed(t, map[string][]string{"g": nil})
	c := raw(t)
	events := jobs(640, 1024)
	first := time.Now().Add(-time.Minute).Truncate(time.Millisecond)
	due := map[string]time.Time{}
	for i, rank := range rand.Perm(len(events)) {
		// The first 64 are due now and the others in an hour.
		events[i].ScheduledAt = first.Add(time.Duration(rank) * time.Millisecond)
		if rank >= 64 {
			events[i].ScheduledAt = events[i].ScheduledAt.Add(time.Hour)
		} else {
			due[events[i].ID] = events[i].ScheduledAt
		}
	}
	publish(t, q, events)
	before := sentBytes(t, c)
	rows, err := q.ConsumeEvents(bg, 1, "g", 64, ReadOptions{Scheduled: true})
	check(t, err)
	got := sentBytes(t, c) - before
	if got > 2*64*1024 {
		t.Fatalf("read %d bytes for 64 KiB of due payloads", got)
	}
	if len(rows) != 64 {
		t.Fatalf("got %d due events", len(rows))
	}
	for i, d := range rows {
		if at, ok := due[d.ID]; !ok || !d.ScheduledAt.Equal(at) || i > 0 && d.ScheduledAt.Before(rows[i-1].ScheduledAt) {
			t.Fatal("wrong due event or order")
		}
	}
}

func TestScheduledWindowReportsEachCall(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.Extra = Object{"autoBatch": Object{"maxItems": 256, "maxWaitMs": 1000}}
	})
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	events := jobs(256, 32)
	first := time.Now().Add(-time.Hour)
	for i, rank := range rand.Perm(len(events)) {
		events[i].ScheduledAt = first.Add(time.Duration(rank) * time.Second)
	}
	old := map[string]bool{}
	for _, e := range events[100:110] {
		old[e.ID] = true
	}
	publish(t, q, events[100:110])
	var wg sync.WaitGroup
	for _, e := range events {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if ok, err := q.PublishEvent(bg, 1, e, 0); err != nil || ok == old[e.ID] {
				t.Errorf("published %v, %v, known %v", ok, err, old[e.ID])
			}
		}()
	}
	wg.Wait()
	same(t, ids(drainPacked(t, q, "g")), ids(events))
}

// spreadTypes gives the events types t0..tN in turn.
func spreadTypes(events []Event, n int) []Event {
	for i := range events {
		events[i].Type = fmt.Sprint("t", i%n)
	}
	return events
}

func TestMixedTypesStayPacked(t *testing.T) {
	c := raw(t)
	bytesFor := func(types int) int64 {
		q, name := framed(t, map[string][]string{"g": nil})
		publish(t, q, spreadTypes(jobs(640, 48), types))
		return usage(t, c, name)
	}
	one, eight := bytesFor(1), bytesFor(8)
	if eight > one*3/2 {
		t.Fatalf("8 types take %d bytes per event, one type %d", eight/640, one/640)
	}
}

func TestMixedTypesKeepEveryField(t *testing.T) {
	for _, shards := range []int{1, 2} {
		for _, grace := range []int64{0, 60000} {
			container(t)
			q := open(t, namespace(), nil, func(o *DistributedOptions) {
				o.CompletionGraceMS = &grace
				if shards > 1 {
					o.URL, o.Shards = "", []string{testURL, testURL}
				}
			})
			for group, filters := range map[string][]string{"all": nil, "odd": {"t1", "t3"}} {
				_, err := q.CreateConsumerGroup(bg, 1, group, ConsumerOptions{Filters: filters})
				check(t, err)
			}
			events := spreadTypes(jobs(500, 48), 5)
			base := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
			want := map[string]Event{}
			for i := range events {
				if events[i].Type == "t3" || events[i].Type != "t0" && rand.IntN(2) == 0 {
					events[i].ScheduledAt = base.Add(time.Duration(rand.IntN(3e6)) * time.Millisecond)
				}
				want[events[i].ID] = events[i]
			}
			if n, err := q.PublishEventsWithRequiredGroups(bg, 1, events, 0, []string{"odd"}); err == nil {
				t.Fatalf("published %d events without a required group", n)
			}
			other := slices.Clone(events)
			other[499].Type = "t2"
			for _, try := range []struct {
				batch []Event
				want  int
			}{{events, len(events)}, {events, 0}, {other, -1}} {
				n, err := q.PublishEvents(bg, 1, try.batch, 0)
				if (err != nil) != (try.want < 0) || n != max(0, try.want) {
					t.Fatalf("published %d, %v, want %d", n, err, try.want)
				}
			}
			rows := drainPacked(t, q, "all")
			same(t, ids(rows), ids(events))
			for _, d := range rows {
				e := want[d.ID]
				if d.Type != e.Type || !bytes.Equal(d.Payload, e.Payload) || !d.ScheduledAt.Equal(e.ScheduledAt) {
					t.Fatalf("got %+v, want %+v", d.Event, e)
				}
			}
			same(t, ids(drainPacked(t, q, "odd")), ids(slices.DeleteFunc(slices.Clone(events), func(e Event) bool {
				return e.Type != "t1" && e.Type != "t3"
			})))
		}
	}
}

var netInput = regexp.MustCompile(`total_net_input_bytes:(\d+)`)

func receivedBytes(t *testing.T, c valkey.Client) int {
	s, err := c.Do(bg, c.B().Info().Section("stats").Build()).ToString()
	check(t, err)
	n, err := strconv.Atoi(netInput.FindStringSubmatch(s)[1])
	check(t, err)
	return n
}

func TestPartialReplayStaysPacked(t *testing.T) {
	c := raw(t)
	const n, size = 640, 128
	for _, shards := range []int{1, 2} {
		var memory, sent [2]int64
		for i, known := range []int{0, 32} {
			container(t)
			name := namespace()
			q := open(t, name, nil, func(o *DistributedOptions) {
				if shards > 1 {
					o.URL, o.Shards = "", []string{testURL, testURL}
				}
			})
			_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
			check(t, err)
			events := spreadTypes(jobs(n, size), 4)
			if known > 0 {
				publish(t, q, events[:known])
			}
			before := receivedBytes(t, c)
			if got, err := q.PublishEvents(bg, 1, events, 0); err != nil || got != n-known {
				t.Fatalf("published %d, %v", got, err)
			}
			sent[i] = int64(receivedBytes(t, c) - before)
			memory[i] = usage(t, c, name)
			changed := slices.Clone(events)
			changed[1].Payload = []byte("changed")
			changed = append(changed, spreadTypes(jobs(5, size), 1)...)
			if got, err := q.PublishEvents(bg, 1, changed, 0); err == nil || got != 0 {
				t.Fatalf("accepted a changed payload: %d, %v", got, err)
			}
			same(t, ids(drainPacked(t, q, "g")), ids(events))
		}
		if memory[1] > memory[0]*5/4 || sent[1] > sent[0]*3 {
			t.Fatalf("%d shards: a partial replay sent %d bytes and stored %d per event, a new batch %d and %d",
				shards, sent[1]/n, memory[1]/n, sent[0]/n, memory[0]/n)
		}
	}
}

func TestAutoBatchConflictRejectsOnlyItsCall(t *testing.T) {
	container(t)
	zero := int64(0)
	for name, edit := range map[string]func(*DistributedOptions){
		"default":  func(*DistributedOptions) {},
		"no grace": func(o *DistributedOptions) { o.CompletionGraceMS = &zero },
		"shards":   func(o *DistributedOptions) { o.URL, o.Shards = "", []string{testURL, testURL} },
		"fanout":   func(o *DistributedOptions) { o.FanoutGroups = []string{"g", "h"} },
	} {
		t.Run(name, func(t *testing.T) {
			q := open(t, namespace(), nil, func(o *DistributedOptions) {
				edit(o)
				o.Extra = Object{"autoBatch": Object{"adaptive": true, "maxWaitMs": 50}}
			})
			for _, group := range []string{"g", "h"} {
				_, err := q.CreateConsumerGroup(bg, 1, group, ConsumerOptions{})
				check(t, err)
			}
			events := jobs(52, 32)
			for i := range events {
				if i%2 == 1 {
					events[i].ScheduledAt = time.UnixMilli(time.Now().UnixMilli())
				}
			}
			publish(t, q, events[:2])
			calls := slices.Clone(events)
			calls[0].Payload = []byte("changed")
			errs := make([]error, len(calls))
			added := make([]bool, len(calls))
			var wg sync.WaitGroup
			for i, e := range calls {
				wg.Add(1)
				go func() {
					defer wg.Done()
					added[i], errs[i] = q.PublishEvent(bg, 1, e, 0)
				}()
			}
			wg.Wait()
			for i, err := range errs {
				if (err != nil) != (i == 0) || added[i] != (i > 1) {
					t.Errorf("call %d returned %v, %v", i, added[i], err)
				}
			}
			same(t, ids(drainPacked(t, q, "g")), ids(events))
		})
	}
}

func TestLoneEventsShareCommands(t *testing.T) {
	container(t)
	zero := int64(0)
	for name, edit := range map[string]func(*DistributedOptions){
		"default":  func(*DistributedOptions) {},
		"no grace": func(o *DistributedOptions) { o.CompletionGraceMS = &zero },
		"shards":   func(o *DistributedOptions) { o.URL, o.Shards = "", []string{testURL, testURL} },
	} {
		t.Run(name, func(t *testing.T) {
			q, c := open(t, namespace(), nil, func(o *DistributedOptions) {
				edit(o)
				o.Extra = Object{"autoBatch": Object{"adaptive": true, "maxWaitMs": 50}}
			}), raw(t)
			for _, group := range []string{"a", "b"} {
				_, err := q.CreateConsumerGroup(bg, 1, group, ConsumerOptions{Filters: []string{"job", group}})
				check(t, err)
			}
			// One record takes the compact form and two subscribers share the other one.
			_, err := q.CreateConsumerGroup(bg, 2, "a", ConsumerOptions{})
			check(t, err)
			type call struct {
				lane, ttl int64
				event     Event
				groups    []string
			}
			start := time.Now().Truncate(time.Millisecond)
			calls := make([]call, 128)
			for i, e := range jobs(len(calls), 32) {
				calls[i] = call{lane: int64(1 + i%2), event: e}
				if i%5 == 0 {
					calls[i].event.ScheduledAt = start.Add(-time.Duration(i) * time.Millisecond)
				}
				if i%4 != 0 {
					calls[i].ttl = int64(600000 + i)
				}
				if i%3 == 0 {
					calls[i].groups = [][]string{{"b", "a"}, {"a"}}[i%2]
				}
			}
			publish := func(calls []call) ([]bool, []error) {
				added, errs := make([]bool, len(calls)), make([]error, len(calls))
				var wg sync.WaitGroup
				for i, x := range calls {
					wg.Add(1)
					go func() {
						defer wg.Done()
						added[i], errs[i] = q.PublishEventWithRequiredGroups(bg, x.lane, x.event, x.ttl, x.groups)
					}()
				}
				wg.Wait()
				return added, errs
			}
			for _, want := range []bool{true, false} {
				before := scriptCalls(t, c)
				added, errs := publish(calls)
				// A slow machine spreads the calls over more windows. One command each would take over 100.
				if n := scriptCalls(t, c) - before; want && n > 64 {
					t.Errorf("%d commands for %d single events", n, len(calls))
				}
				for i := range calls {
					if added[i] != want || errs[i] != nil {
						t.Fatalf("call %d returned %v, %v", i, added[i], errs[i])
					}
				}
			}
			// Each refusal belongs to one call.
			changed, other := calls[0], job(time.Time{})
			changed.event.Payload, changed.ttl = []byte("changed"), 5000
			other.Type = "other"
			good := call{lane: 1, event: job(time.Time{}), ttl: 600000}
			added, errs := publish([]call{changed, {lane: 1, event: other, ttl: 5001},
				{lane: 1, event: job(time.Time{}), ttl: 5002, groups: []string{"missing"}}, good})
			for i, reason := range []string{"conflicting event ID", "no subscriber", "required consumer group missing"} {
				if errs[i] == nil || !strings.Contains(errs[i].Error(), reason) {
					t.Errorf("got %v, want %s", errs[i], reason)
				}
			}
			if !added[3] || errs[3] != nil {
				t.Errorf("a refusal reached another call: %v", errs[3])
			}
			calls = append(calls, good)
			for _, target := range []struct {
				lane  int64
				group string
			}{{1, "a"}, {1, "b"}, {2, "a"}} {
				pending := map[string]call{}
				for _, x := range calls {
					if x.lane == target.lane {
						pending[x.event.ID] = x
					}
				}
				for _, d := range drainWithLimit(t, q, target.lane, target.group, 64) {
					x := pending[d.ID]
					delete(pending, d.ID)
					from := d.ScheduledAt
					if from.IsZero() {
						from = start
					}
					late := d.ExpiresAt.Sub(from.Add(time.Duration(x.ttl) * time.Millisecond))
					if !bytes.Equal(d.Payload, x.event.Payload) || !d.ScheduledAt.Equal(x.event.ScheduledAt) ||
						d.ExpiresAt.IsZero() != (x.ttl == 0) || x.ttl != 0 && (late < 0 || late > 10*time.Second) {
						t.Fatalf("got %+v for %+v", d, x)
					}
				}
				if len(pending) != 0 {
					t.Fatalf("%d events missing", len(pending))
				}
			}
		})
	}
}

func TestJoinedEventsKeepTheirLifetime(t *testing.T) {
	container(t)
	for _, shards := range []int{1, 3} {
		t.Run(fmt.Sprint(shards), func(t *testing.T) {
			q, c := open(t, namespace(), nil, func(o *DistributedOptions) {
				if shards > 1 {
					sharded(shards, nil)(o)
				}
				o.Extra = Object{"autoBatch": Object{"adaptive": true, "maxWaitMs": 50}}
			}), raw(t)
			// Lane 1 stores compact records. Two subscribers share a record on lane 2.
			for lane, groups := range map[int64][]string{1: {"a"}, 2: {"a", "b"}} {
				for _, g := range groups {
					_, err := q.CreateConsumerGroup(bg, lane, g, ConsumerOptions{})
					check(t, err)
				}
			}
			at := time.Now().Add(-time.Second).Truncate(time.Millisecond)
			ttls := []int64{0, 1500, 600001, 600002, 600003, 600004}
			want := map[string]int64{}
			var wg sync.WaitGroup
			before := scriptCalls(t, c)
			for lane := range int64(2) {
				for shard := range shards {
					ids, err := routedIDs(len(ttls), shards, shard)
					check(t, err)
					for i, ttl := range ttls {
						e := job(at)
						e.ID = ids[i]
						want[e.ID] = ttl
						wg.Add(1)
						go func() {
							defer wg.Done()
							if added, err := q.PublishEvent(bg, lane+1, e, ttl); err != nil || !added {
								t.Error(added, err)
							}
						}()
					}
				}
			}
			wg.Wait()
			// The first call has no company.
			if n := scriptCalls(t, c) - before; n > 2*shards+1 {
				t.Errorf("%d commands", n)
			}
			read := func(lane int64, g string) map[string]time.Time {
				rows := map[string]time.Time{}
				for {
					page, err := q.ConsumeEvents(bg, lane, g, 64, ReadOptions{Scheduled: true})
					check(t, err)
					if len(page) == 0 {
						return rows
					}
					for _, d := range page {
						rows[d.ID] = d.ExpiresAt
					}
				}
			}
			for lane, g := range map[int64]string{1: "a", 2: "a"} {
				rows := read(lane, g)
				if len(rows) != shards*len(ttls) {
					t.Fatalf("lane %d delivered %d events", lane, len(rows))
				}
				for id, expires := range rows {
					if ttl := want[id]; ttl == 0 && !expires.IsZero() || ttl != 0 && !expires.Equal(at.Add(time.Duration(ttl)*time.Millisecond)) {
						t.Errorf("lane %d: TTL %d expires at %v, published for %v", lane, ttl, expires, at)
					}
				}
			}
			// Only the short lifetime ends before the other group reads.
			time.Sleep(time.Until(at.Add(1600 * time.Millisecond)))
			rows := read(2, "b")
			if len(rows) != shards*(len(ttls)-1) {
				t.Errorf("group b received %d events after one lifetime ended", len(rows))
			}
			for id := range rows {
				if want[id] == 1500 {
					t.Error("an expired event was delivered")
				}
			}
		})
	}
}

func TestJoinedEventsAreValidated(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.Extra = Object{"autoBatch": Object{"adaptive": true, "maxWaitMs": 50, "maxBytes": 1 << 30}, "maxPendingBytes": 1 << 30}
	})
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	// Different lifetimes join lone events. A common one packs them.
	for _, step := range []int64{0, 1} {
		var wg sync.WaitGroup
		for i := range 8 {
			e := job(time.Now())
			if i == 3 {
				e.ScheduledAt = time.UnixMilli(maxMS + 1)
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				added, err := q.PublishEvent(bg, 1, e, 600000+step*int64(i))
				if i == 3 && err == nil || i != 3 && (err != nil || !added) {
					t.Errorf("step %d: call %d returned %v, %v", step, i, added, err)
				}
			}()
		}
		wg.Wait()
	}
	stats, err := q.StorageStats(bg)
	check(t, err)
	if stats.Ready != 14 {
		t.Errorf("stored %+v", stats)
	}
	// A command holds up to 64 MiB, whatever the window allows.
	for _, step := range []int64{0, 1} {
		var wg sync.WaitGroup
		for i := range 5 {
			e := job(time.Now())
			e.Payload = make([]byte, 15<<20)
			wg.Add(1)
			go func() {
				defer wg.Done()
				if added, err := q.PublishEvent(bg, 1, e, 700000+step*int64(i)); err != nil || !added {
					t.Errorf("step %d: large call %d returned %v, %v", step, i, added, err)
				}
			}()
		}
		wg.Wait()
	}
}

func TestInvokePublishesWithoutRequiredGroups(t *testing.T) {
	container(t)
	for _, auto := range []bool{false, true} {
		q := open(t, namespace(), nil, func(o *DistributedOptions) { o.Extra = Object{"autoBatch": auto} })
		_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
		check(t, err)
		e := job(time.Time{})
		added, err := q.Invoke(bg, "publishEvent", 1, Object{"eventId": e.ID, "type": e.Type, "payload": e.Payload}, Object{})
		if err != nil || added != true {
			t.Errorf("autoBatch %v returned %v, %v", auto, added, err)
		}
	}
}

func TestArrangedBatchesSkipOrdering(t *testing.T) {
	at := func(i int) time.Time { return time.UnixMilli(1900000000000 + int64(i)).UTC() }
	for name, x := range map[string]struct {
		n  int
		at func(int) time.Time
	}{
		"immediate":                {1000, func(int) time.Time { return time.Time{} }},
		"one time":                 {1000, func(int) time.Time { return at(0) }},
		"ascending":                {1000, at},
		"immediate then ascending": {1000, func(i int) time.Time { return map[bool]time.Time{false: at(i)}[i < 500] }},
		"one frame":                {64, func(i int) time.Time { return at(-i) }},
	} {
		events := make([]Event, x.n)
		for i := range events {
			events[i] = job(x.at(i))
		}
		q := &Client{}
		// The IDs are the only allocation.
		if n := testing.AllocsPerRun(20, func() {
			if b, err := q.preparePublication(events, 0); err != nil || !b.pack || b.types != 1 || b.order != nil {
				t.Fatal(b.pack, b.types, err)
			}
		}); n != 1 {
			t.Errorf("%s: %v allocations", name, n)
		}
	}
}
