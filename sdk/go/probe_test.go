package tammar

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valkey-io/valkey-go"
)

// rounds counts commands and the waves of overlapping ones.
type rounds struct {
	valkey.Client
	*roundCount
}

type roundCount struct{ commands, waves, active atomic.Int32 }

func (r rounds) Do(ctx context.Context, cmd valkey.Completed) valkey.ValkeyResult {
	r.commands.Add(1)
	if r.active.Add(1) == 1 {
		r.waves.Add(1)
	}
	time.Sleep(5 * time.Millisecond)
	defer r.active.Add(-1)
	return r.Client.Do(ctx, cmd)
}

func sharded(n int, edit func(*DistributedOptions)) func(*DistributedOptions) {
	return func(o *DistributedOptions) {
		o.URL, o.Shards = "", slices.Repeat([]string{testURL}, n)
		if edit != nil {
			edit(o)
		}
	}
}

func TestEmptyPollAsksShardsTogether(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, sharded(32, nil))
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	poll := func() {
		rows, err := q.ConsumeEvents(bg, 1, "g", 64, ReadOptions{})
		if err != nil || len(rows) != 0 {
			t.Fatal(rows, err)
		}
	}
	poll()
	count := &roundCount{}
	for _, node := range q.nodes {
		node.db = rounds{node.db, count}
	}
	poll()
	if count.waves.Load() != 6 || count.commands.Load() != 32 {
		t.Fatalf("an empty poll of 32 shards took %d round trips and %d commands", count.waves.Load(), count.commands.Load())
	}
}

func TestPollFindsDueWorkOnAnyShard(t *testing.T) {
	container(t)
	const width = 8
	zero := int64(0)
	page := func(pages []Object) string {
		for _, p := range pages {
			for _, b := range p["blocks"].([]Object) {
				return b["eventIds"].([]string)[0]
			}
		}
		return ""
	}
	event := func(turn Object, err error) (string, error) {
		if e, ok := turn["event"].(Object); ok {
			return e["eventId"].(string), err
		}
		return "", err
	}
	first := func(rows []Delivery, err error) (string, error) {
		if len(rows) == 0 {
			return "", err
		}
		return rows[0].ID, err
	}
	for name, poll := range map[string]func(*DistributedClient) (string, error){
		"single": func(q *DistributedClient) (string, error) {
			return first(q.ConsumeEvents(bg, 1, "a", 1, ReadOptions{}))
		},
		"page": func(q *DistributedClient) (string, error) {
			return first(q.ConsumeEvents(bg, 1, "a", 64, ReadOptions{}))
		},
		"scheduled": func(q *DistributedClient) (string, error) {
			return first(q.ConsumeEvents(bg, 1, "a", 64, ReadOptions{Scheduled: true}))
		},
		"turn": func(q *DistributedClient) (string, error) { return event(q.turnEvent(bg, 1, "a", "", Object{}, false)) },
		"joint": func(q *DistributedClient) (string, error) {
			pages, err := q.fanout(bg, 1, 64, Object{}, false)
			return page(pages), err
		},
		"fanout": func(q *DistributedClient) (string, error) { return event(q.turnEvent(bg, 1, "", "", Object{}, true)) },
		"ready": func(q *DistributedClient) (string, error) {
			pages, err := q.fanout(bg, 1, 64, Object{}, true)
			return page(pages), err
		},
	} {
		for _, auto := range []bool{false, true} {
			joint := name == "joint" || name == "fanout" || name == "ready"
			if joint && !auto && name != "fanout" {
				continue
			}
			t.Run(fmt.Sprint(name, auto), func(t *testing.T) {
				q := open(t, namespace(), nil, sharded(width, func(o *DistributedOptions) {
					o.Extra = Object{"autoBatch": auto}
					if joint {
						o.FanoutGroups, o.CompletionGraceMS = []string{"a", "b"}, &zero
						o.Extra["readyFanout"], o.Extra["fastSingle"] = name == "ready", !auto
					}
				}))
				_, err := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
				check(t, err)
				if joint {
					_, err = q.CreateConsumerGroup(bg, 1, "b", ConsumerOptions{})
					check(t, err)
				}
				for shard := range width {
					ids, err := routedIDs(1, width, shard)
					check(t, err)
					e := job(time.Time{})
					e.ID = ids[0]
					if name == "scheduled" {
						e.ScheduledAt = time.Now().Add(-time.Second)
					}
					if joint && auto {
						_, err = q.PublishEvents(bg, 1, []Event{e}, 0)
					} else {
						_, err = q.PublishEvent(bg, 1, e, 0)
					}
					check(t, err)
					for _, want := range []string{e.ID, ""} {
						if id, err := poll(q); err != nil || id != want {
							t.Fatalf("shard %d returned %q, %v, want %q", shard, id, err, want)
						}
					}
				}
			})
		}
	}
	// An expired lease is due again without a separate sweep.
	q := open(t, namespace(), nil, sharded(width, nil))
	retry := 0
	_, err := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{AckTimeoutMS: 200, RetryDelayMS: &retry, MaxRetries: 9})
	check(t, err)
	for shard := range width {
		ids, err := routedIDs(1, width, shard)
		check(t, err)
		e := job(time.Time{})
		e.ID = ids[0]
		_, err = q.PublishEvent(bg, 1, e, 0)
		check(t, err)
		if id, err := first(q.ConsumeEvents(bg, 1, "a", 64, ReadOptions{})); id != e.ID {
			t.Fatal(id, err)
		}
		time.Sleep(210 * time.Millisecond)
		rows, err := q.ConsumeEvents(bg, 1, "a", 64, ReadOptions{})
		if len(rows) != 1 || rows[0].ID != e.ID {
			t.Fatalf("lost the lease on shard %d: %v, %v", shard, rows, err)
		}
		ackBatch(t, q, 1, "a", rows)
	}
}

func TestDiscoveryTakes1024Lanes(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, nil)
	lanes := make([]int64, 1024)
	for i := range lanes {
		lanes[i] = int64(i + 1)
	}
	for _, lane := range []int64{1, 257, 1024} {
		_, err := q.CreateConsumerGroup(bg, lane, "g", ConsumerOptions{})
		check(t, err)
		_, err = q.PublishEvent(bg, lane, job(time.Time{}), 0)
		check(t, err)
	}
	for op, args := range map[string][]any{
		"readyEventLanes":   {lanes, "g"},
		"consumeEventPages": {"g", Object{"lanes": lanes}, 64},
	} {
		rows, err := q.Invoke(bg, op, args...)
		check(t, err)
		if n := len(rows.([]Object)); n != 3 {
			t.Errorf("%s found %d of 3 lanes", op, n)
		}
	}
	if _, err := q.Invoke(bg, "readyEventLanes", append(lanes, 1025), "g"); err == nil {
		t.Error("1,025 lanes were accepted")
	}
}
