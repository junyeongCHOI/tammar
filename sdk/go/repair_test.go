package tammar

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/valkey-io/valkey-go"
)

// lose drops every key of the given shards, as failed cache nodes would.
func lose(t *testing.T, c valkey.Client, q *DistributedClient, shards ...int) {
	t.Helper()
	for _, shard := range shards {
		keys, err := c.Do(bg, c.B().Keys().Pattern(q.nodes[shard].prefix+"*").Build()).AsStrSlice()
		check(t, err)
		if len(keys) > 0 {
			check(t, c.Do(bg, c.B().Del().Key(keys...).Build()).Error())
		}
	}
}

func TestLostShardReturnsFromItsPeers(t *testing.T) {
	container(t)
	for _, lost := range []int{1, 0} {
		for _, restarted := range []bool{false, true} {
			t.Run(fmt.Sprint(lost, restarted), func(t *testing.T) {
				name := namespace()
				q, c := open(t, name, nil, sharded(4, nil)), raw(t)
				_, err := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
				check(t, err)
				_, err = q.CreateConsumerGroup(bg, 2, "b", ConsumerOptions{Filters: []string{"job"}})
				check(t, err)
				_, err = q.PublishEvents(bg, 1, jobs(64, 0), 0)
				check(t, err)
				lose(t, c, q, lost)
				if restarted {
					q = open(t, name, nil, sharded(4, nil))
				}
				added := jobs(64, 0)
				if n, err := q.PublishEvents(bg, 2, added, 0); n != 64 || err != nil {
					t.Fatal(n, err)
				}
				same(t, ids(drainWithLimit(t, q, 2, "b", 64)), ids(added))
				if n := len(drainWithLimit(t, q, 1, "a", 64)); n == 0 || n >= 64 {
					t.Errorf("%d of 64 events survived", n)
				}
				_, err = q.CreateConsumerGroup(bg, 3, "c", ConsumerOptions{})
				check(t, err)
				if n, err := q.PublishEvents(bg, 3, jobs(8, 0), 0); n != 8 || err != nil {
					t.Error(n, err)
				}
			})
		}
	}
}

func TestEveryCallRestoresItsShard(t *testing.T) {
	container(t)
	for _, auto := range []bool{false, true} {
		q, c := open(t, namespace(), nil, sharded(4, func(o *DistributedOptions) {
			o.FanoutGroups, o.Extra = []string{"a", "b"}, Object{"autoBatch": auto}
		})), raw(t)
		check(t, q.CreateGroup(bg, "customer:a", 100, 60))
		for _, g := range q.opts.FanoutGroups {
			_, err := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{})
			check(t, err)
		}
		for name, call := range map[string]func() error{
			"PublishEvent":  func() error { _, err := q.PublishEvent(bg, 1, jobs(1, 0)[0], 0); return err },
			"PublishEvents": func() error { _, err := q.PublishEvents(bg, 1, jobs(32, 0), 0); return err },
			"ConsumeEvent":  func() error { _, err := q.ConsumeEvent(bg, 1, "a", ReadOptions{}); return err },
			"ConsumeEvents": func() error { _, err := q.ConsumeEvents(bg, 1, "a", 8, ReadOptions{}); return err },
			"turnEventBlocks": func() error {
				_, err := q.Invoke(bg, "turnEventBlocks", 1, "a", []any{}, 64)
				return err
			},
			"consumeFanoutBlocks": func() error { _, err := q.Invoke(bg, "consumeFanoutBlocks", 1, 8); return err },
			"turnFanout":          func() error { _, err := q.Invoke(bg, "turnFanout", 1, nil); return err },
			"readyEventLanes":     func() error { _, err := q.Invoke(bg, "readyEventLanes", []any{1}, "a"); return err },
			"StorageStats":        func() error { _, err := q.StorageStats(bg); return err },
			"GroupInfo":           func() error { _, err := q.GroupInfo(bg, "customer:a"); return err },
			"SetGroupRate":        func() error { return q.SetGroupRate(bg, "customer:a", 10, 60) },
			"maintain":            func() error { _, err := q.MaintainConsumerEvents(bg, 256); return err },
		} {
			lose(t, c, q, 0, 1)
			for range q.nodes {
				if err := call(); err != nil {
					t.Errorf("%s: %v", name, err)
				}
			}
		}
	}
}

func TestLosingEveryShardStartsAgain(t *testing.T) {
	container(t)
	name := namespace()
	q, peer, c := open(t, name, nil, sharded(4, nil)), open(t, name, nil, sharded(4, nil)), raw(t)
	// The primary can also go before the first edit.
	lose(t, c, q, 0)
	_, err := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, err)
	lose(t, c, q, 0, 1, 2, 3)
	if _, err := peer.PublishEvent(bg, 1, jobs(1, 0)[0], 0); err == nil || !strings.Contains(err.Error(), "no subscriber") {
		t.Errorf("publishing without a subscription returned %v", err)
	}
	var wait sync.WaitGroup
	for i, client := range []*DistributedClient{q, peer} {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if _, err := client.CreateConsumerGroup(bg, int64(1+i), "a", ConsumerOptions{}); err != nil {
				t.Error(err)
			}
		}()
	}
	wait.Wait()
	added := jobs(64, 0)
	if n, err := peer.PublishEvents(bg, 1, added, 0); n != 64 || err != nil {
		t.Fatal(n, err)
	}
	same(t, ids(drainWithLimit(t, q, 1, "a", 64)), ids(added))
}

type shardConfiguration struct {
	groups, subscriptions map[string]string
	members, timers       []string
}

func configurations(t *testing.T, c valkey.Client, q *DistributedClient) []shardConfiguration {
	t.Helper()
	rows := make([]shardConfiguration, len(q.nodes))
	for i, node := range q.nodes {
		var errs [4]error
		rows[i].groups, errs[0] = c.Do(bg, c.B().Hgetall().Key(node.prefix+"groups").Build()).AsStrMap()
		rows[i].subscriptions, errs[1] = c.Do(bg, c.B().Hgetall().Key(node.prefix+"subscriptions").Build()).AsStrMap()
		rows[i].members, errs[2] = c.Do(bg, c.B().Zrange().Key(node.prefix+"members").Min("0").Max("-1").Build()).AsStrSlice()
		rows[i].timers, errs[3] = c.Do(bg, c.B().Zrange().Key(node.prefix+"groupTimers").Min("0").Max("-1").Build()).AsStrSlice()
		check(t, cmp.Or(errs[:]...))
	}
	return rows
}

func TestRestoredShardKeepsSettingsWithoutGrantingQuotaTwice(t *testing.T) {
	container(t)
	for _, rotate := range []bool{false, true} {
		t.Run(fmt.Sprint(rotate), func(t *testing.T) {
			name, edit := namespace(), sharded(4, func(o *DistributedOptions) { o.NamespaceSlots = rotate })
			q, peer, c := open(t, name, nil, edit), open(t, name, nil, edit), raw(t)
			check(t, q.CreateGroup(bg, "customer:a", 42, 3600))
			check(t, q.CreateGroup(bg, "customer:b", 40, 3600))
			check(t, q.CreateGroup(bg, "customer:c", 0, 60))
			_, err := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{Capacity: 41, WindowSeconds: 3600})
			check(t, err)
			_, err = q.CreateConsumerGroup(bg, 2, "b", ConsumerOptions{})
			check(t, err)
			check(t, q.SetLaneGroups(bg, 1, []string{"customer:a"}))
			check(t, q.SetLaneGroups(bg, 2, []string{"customer:b"}))
			check(t, q.PauseGroup(bg, "customer:c"))
			_, err = q.PublishEvents(bg, 1, jobs(256, 0), 0)
			check(t, err)
			seen, err := q.ConsumeEvents(bg, 1, "a", 64, ReadOptions{})
			check(t, err)
			before := configurations(t, c, q)
			lose(t, c, q, 0, 2)
			// Concurrent clients agree on one copy.
			var wait sync.WaitGroup
			for _, run := range []func() error{
				func() error { _, err := q.PublishEvents(bg, 1, jobs(256, 0), 0); return err },
				func() error { _, err := peer.PublishEvents(bg, 1, jobs(256, 0), 0); return err },
				func() error { return peer.SetGroupRate(bg, "customer:b", 30, 3600) },
			} {
				wait.Add(1)
				go func() {
					defer wait.Done()
					if err := run(); err != nil {
						t.Error(err)
					}
				}()
			}
			wait.Wait()
			if n, err := q.PublishEvents(bg, 2, jobs(64, 0), 0); n != 64 || err != nil {
				t.Error(n, err)
			}
			admitted := len(seen)
			for {
				rows, err := q.ConsumeEvents(bg, 1, "a", 64, ReadOptions{})
				check(t, err)
				if len(rows) == 0 {
					break
				}
				admitted += len(rows)
			}
			if admitted > 41 {
				t.Errorf("admitted %d events with a capacity of 41", admitted)
			}
			for i, row := range configurations(t, c, q) {
				if !slices.Equal(row.members, before[1].members) || !slices.Equal(row.timers, before[1].timers) {
					t.Errorf("shard %d has other members or timers", i)
				}
				if got, want := slices.Sorted(maps.Keys(row.subscriptions)), slices.Sorted(maps.Keys(before[1].subscriptions)); !slices.Equal(got, want) {
					t.Errorf("shard %d subscribes %v, want %v", i, got, want)
				}
				for field, value := range before[i].groups {
					if field[0] != 'q' {
						continue
					}
					var old, now Object
					check(t, json.Unmarshal([]byte(value), &old))
					check(t, json.Unmarshal([]byte(row.groups[field]), &now))
					names := []string{"state", "seconds", "capacity", "slice"}
					if field == "qcustomer:b" {
						names = names[:2]
					}
					for _, k := range names {
						if old[k] != now[k] {
							t.Errorf("shard %d: %s of %s is %v, want %v", i, k, field, now[k], old[k])
						}
					}
				}
			}
			info, err := q.GroupInfo(bg, "customer:b")
			check(t, err)
			if num(info["capacity"], 0) != 30 {
				t.Errorf("the edit was lost: %v", info)
			}
		})
	}
}

func TestLosingThePrimaryDuringAnEdit(t *testing.T) {
	container(t)
	for _, at := range []string{"m:hold", "g:rate"} {
		q, c := open(t, namespace(), nil, sharded(4, nil)), raw(t)
		check(t, q.CreateGroup(bg, "customer:a", 40, 60))
		_, err := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
		check(t, err)
		primary := q.nodes[0]
		db, lost := primary.db, false
		primary.db = &restores{Client: db, op: at, fail: func(Object) bool {
			if !lost {
				lost = true
				lose(t, c, q, 0)
			}
			return false
		}}
		check(t, q.SetGroupRate(bg, "customer:a", 20, 60))
		primary.db = db
		if !lost {
			t.Fatal(at, "did not run")
		}
		added := jobs(64, 0)
		if n, err := q.PublishEvents(bg, 1, added, 0); n != 64 || err != nil {
			t.Fatal(at, n, err)
		}
		same(t, ids(drainWithLimit(t, q, 1, "a", 64)), ids(added))
		check(t, q.SetGroupRate(bg, "customer:a", 12, 60))
		info, err := q.GroupInfo(bg, "customer:a")
		check(t, err)
		if num(info["capacity"], 0) != 12 {
			t.Errorf("%s: %v", at, info)
		}
	}
}
