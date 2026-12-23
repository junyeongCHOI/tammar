package tammar

import (
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func keyed(count int, key string, cost int) []Event {
	events := make([]Event, count)
	for i := range events {
		events[i] = Event{ID: uuid.NewString(), Type: "job.run", Payload: []byte("body"), Fair: &Fair{key, cost}}
	}
	return events
}

func byKey(rows []Delivery) map[string]int {
	counts := map[string]int{}
	for _, d := range rows {
		if d.Fair != nil {
			counts[d.Fair.Key]++
		}
	}
	return counts
}

func TestFairReads(t *testing.T) {
	container(t)
	fair := ReadOptions{Fair: true}
	for _, shards := range []int{1, 3} {
		t.Run(fmt.Sprint(shards), func(t *testing.T) {
			q := open(t, "fair"+uuid.NewString(), nil, func(o *DistributedOptions) {
				o.URL, o.Shards = "", slices.Repeat([]string{testURL}, shards)
			})
			_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
			check(t, err)
			plain := Event{ID: uuid.NewString(), Type: "job.run", Payload: []byte("plain")}
			n, err := q.PublishEvents(bg, 1, append(keyed(300, "큰|2|고객", 2), plain), 0)
			if check(t, err); n != 301 {
				t.Fatal(n)
			}
			var wait sync.WaitGroup
			for _, e := range keyed(120, "b", 1) {
				wait.Add(1)
				go func() {
					defer wait.Done()
					if ok, err := q.PublishEvent(bg, 1, e, 0); !ok || err != nil {
						t.Error(ok, err)
					}
				}()
			}
			wait.Wait()
			var rows []Delivery
			costs := map[string]int{}
			for range 9 {
				page, err := q.ConsumeEvents(bg, 1, "g", 100, ReadOptions{Fair: true, MaxCost: 20})
				check(t, err)
				total := 0
				for _, d := range page {
					total += d.Fair.Cost
					costs[d.Fair.Key] += d.Fair.Cost
					if d.Type != "job.run" {
						t.Fatal(d.Type)
					}
				}
				if total > 20 {
					t.Fatal(total)
				}
				rows = append(rows, page...)
			}
			// A read of 20 can take one customer's turn on each shard.
			if d := costs["b"] - costs["큰|2|고객"]; max(d, -d) > 4+20*shards {
				t.Fatal(costs)
			}
			receipts := make([]string, len(rows))
			for i := range rows {
				receipts[i] = rows[i].Receipt
			}
			n, err = q.ReleaseEvents(bg, 1, "g", receipts)
			if check(t, err); n != len(rows) {
				t.Fatal(n, len(rows))
			}
			total := 0
			for {
				page, err := q.ConsumeEvents(bg, 1, "g", 100, fair)
				if check(t, err); len(page) == 0 {
					break
				}
				for _, d := range page {
					if d.Attempt != 1 {
						t.Fatal(d.Attempt)
					}
				}
				total += len(page)
			}
			if total != 420 {
				t.Fatal(total)
			}
			var found []Delivery
			for range shards {
				page, err := q.ConsumeEvents(bg, 1, "g", 9, ReadOptions{})
				check(t, err)
				found = append(found, page...)
			}
			if len(found) != 1 || found[0].Fair != nil {
				t.Fatal(found)
			}
			for _, e := range []Event{keyed(1, "a", -1)[0], keyed(1, " a", 1)[0], keyed(1, "", 0)[0], keyed(1, "", 1000001)[0]} {
				if _, err := q.PublishEvent(bg, 1, e, 0); err == nil {
					t.Fatal("accepted an invalid key or cost")
				}
			}
			if _, err := q.ConsumeEvents(bg, 1, "g", 1, ReadOptions{MaxCost: 1}); err == nil {
				t.Fatal("accepted MaxCost without Fair")
			}
		})
	}
}

func TestFairDeadLettersAndInvoke(t *testing.T) {
	container(t)
	q := open(t, "fair"+uuid.NewString(), nil, nil)
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	row := Object{"eventId": uuid.NewString(), "type": "job", "payload": []byte("x"), "fairKey": "고객", "cost": 4}
	if ok, err := q.Invoke(bg, "publishEvent", 1, row); ok != true || err != nil {
		t.Fatal(ok, err)
	}
	d, err := q.object(bg, "consumeEvent", 1, "g", Object{"fair": true, "maxCost": 9})
	if check(t, err); d["type"] != "job" || d["fairKey"] != "고객" || d["cost"] != 4 {
		t.Fatal(d)
	}
	_, err = q.FailEvent(bg, 1, "g", str(d["receipt"]), "no")
	check(t, err)
	dead, err := q.deadLetters(bg, 1, "g", 9)
	if check(t, err); len(dead) != 1 || dead[0].Type != "job" || *dead[0].Fair != (Fair{"고객", 4}) {
		t.Fatal(dead)
	}
}

func TestFairQueuesSurviveShardLoss(t *testing.T) {
	container(t)
	name, store := "fair"+uuid.NewString(), NewMemoryPersistenceStore()
	q := open(t, name, store, nil)
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	check(t, q.MaintainPersistence(bg, false))
	for _, sweep := range []bool{false, true} {
		events := slices.Concat(keyed(20, "고객-가", 2), keyed(3, "고객-나", 1))
		_, err := q.PublishEvents(bg, 1, events, 0)
		check(t, err)
		time.Sleep(60 * time.Millisecond)
		check(t, q.MaintainPersistence(bg, sweep))
	}
	wipe(t, raw(t), name)
	next := open(t, name, store, nil)
	_, err = next.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	check(t, next.MaintainPersistence(bg, false))
	rows, err := next.ConsumeEvents(bg, 1, "g", 100, ReadOptions{Fair: true})
	if check(t, err); byKey(rows)["고객-가"] != 40 || byKey(rows)["고객-나"] != 6 {
		t.Fatal(byKey(rows))
	}
}

func TestFairFrames(t *testing.T) {
	container(t)
	for _, c := range []struct {
		shards int
		grace  int64
		strict bool
	}{{1, 0, false}, {1, 60000, false}, {3, 60000, false}, {1, 60000, true}} {
		t.Run(fmt.Sprint(c), func(t *testing.T) {
			name := "fair" + uuid.NewString()
			q := open(t, name, nil, func(o *DistributedOptions) {
				o.URL, o.Shards, o.CompletionGraceMS = "", slices.Repeat([]string{testURL}, c.shards), &c.grace
				o.Extra = Object{"strictFair": c.strict}
			})
			_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{MaxRetries: 1, RetryDelayMS: new(int)})
			check(t, err)
			events := slices.Concat(keyed(150, "a", 1), keyed(70, "나", 3), keyed(1, "c", 1))
			want := map[string]Fair{}
			for i := range events {
				events[i].Fair.Cost += i % 3
				events[i].Payload = []byte(events[i].ID)
				if i >= 150 && i < 180 {
					events[i].ScheduledAt = time.UnixMilli(1700000000000).UTC()
				}
				want[events[i].ID] = *events[i].Fair
			}
			publish := func(events []Event, count int) {
				t.Helper()
				if n, err := q.PublishEvents(bg, 1, events, 0); n != count || err != nil {
					t.Fatal(n, err)
				}
			}
			publish(events[:200], 200)
			publish(events[:200], 0)
			publish(events, 21)
			changed := slices.Clone(events[:9])
			changed[3].Fair = &Fair{"a", 99}
			if _, err := q.PublishEvents(bg, 1, changed, 0); err == nil {
				t.Fatal("accepted a changed cost")
			}
			if _, err := q.PublishEventsWithRequiredGroups(bg, 1, keyed(5, "a", 1), 0, []string{"missing"}); err == nil {
				t.Fatal("ignored a required group")
			}
			stats, err := q.StorageStats(bg)
			check(t, err)
			if (stats.Bodies > 30*int64(c.shards)) != c.strict {
				t.Fatal(stats)
			}
			got, failed := map[string]Fair{}, 0
			for idle := 0; idle < 3; idle++ {
				rows, err := q.ConsumeEvents(bg, 1, "g", 50, ReadOptions{Fair: true, MaxCost: 90})
				check(t, err)
				total := 0
				for _, d := range rows {
					if d.Type != "job.run" || string(d.Payload) != d.ID || d.ScheduledAt.IsZero() == (d.Fair.Key == "나" && d.Fair.Cost > 0 && slices.ContainsFunc(events[150:180], func(e Event) bool { return e.ID == d.ID })) {
						t.Fatal(d)
					}
					total += d.Fair.Cost
					if failed < 5 {
						failed++
						_, err = q.FailEvent(bg, 1, "g", d.Receipt, "no")
						check(t, err)
						continue
					}
					got[d.ID] = *d.Fair
					ok, err := q.AckEvent(bg, 1, "g", d.Receipt)
					if check(t, err); !ok {
						t.Fatal("receipt expired")
					}
					idle = -1
				}
				if total > 90 {
					t.Fatal(total)
				}
			}
			if !maps.Equal(got, want) {
				t.Fatal(len(got), len(want))
			}
		})
	}
	if _, err := OpenDistributed(bg, DistributedOptions{URL: testURL, Extra: Object{"strictFair": 1}}); err == nil {
		t.Fatal("accepted strictFair of 1")
	}
}

func TestFairKeySeparatorKeepsConflicts(t *testing.T) {
	container(t)
	q := open(t, "fair"+uuid.NewString(), nil, nil)
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	e := Event{ID: uuid.NewString(), Type: "job.run", Payload: []byte("x"), Fair: &Fair{"a|false", 1}}
	for _, want := range []bool{true, false} {
		added, err := q.PublishEvent(bg, 1, e, 0)
		if check(t, err); added != want {
			t.Fatal(added)
		}
	}
	e.Payload, e.Fair = []byte("false|x"), &Fair{"a", 1}
	if _, err := q.PublishEvent(bg, 1, e, 0); err == nil {
		t.Fatal("a different event passed as a duplicate")
	}
}
