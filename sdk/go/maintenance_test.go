package tammar

import (
	"testing"
	"time"
)

func TestQuietShardsAreCheckedLessOften(t *testing.T) {
	container(t)
	interval, retry := 20, 0
	for _, shards := range []int{1, 4} {
		q := open(t, namespace(), nil, func(o *DistributedOptions) {
			o.MaintenanceIntervalMS = &interval
			if shards > 1 {
				sharded(shards, nil)(o)
			}
		})
		c := raw(t)
		_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{AckTimeoutMS: 500, MaxRetries: 1, RetryDelayMS: &retry})
		check(t, err)
		before := scriptCalls(t, c)
		time.Sleep(time.Second)
		// A shard starts at one check per 20 ms and settles at one per 320 ms.
		limit := 60
		if shards > 1 {
			limit = shards * 10
		}
		if n := scriptCalls(t, c) - before; n < shards || n > limit {
			t.Errorf("%d idle shards took %d scripts in a second", shards, n)
		}
		ids, err := routedIDs(1, shards, shards/2)
		check(t, err)
		e := job(time.Time{})
		e.ID = ids[0]
		_, err = q.PublishEvent(bg, 1, e, 0)
		check(t, err)
		d, err := q.ConsumeEvent(bg, 1, "g", ReadOptions{})
		check(t, err)
		// Nobody polls. The check that saw the lease returns when it expires.
		time.Sleep(time.Until(d.AckDueAt) + 60*time.Millisecond)
		stats, err := q.StorageStats(bg)
		check(t, err)
		if stats.Ready != 1 {
			t.Errorf("%d shards: the expired lease was not requeued: %+v", shards, stats)
		}
		check(t, q.Close())
	}
}

func TestQuietRetentionSlowsDownUntilPolicyChanges(t *testing.T) {
	container(t)
	interval := 10
	q, c := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.MaintenanceIntervalMS = &interval
		o.Extra = Object{"retention": Object{}}
	}), raw(t)
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{Required: true, AckTimeoutMS: 1})
	check(t, err)
	before := scriptCalls(t, c)
	time.Sleep(time.Second)
	// One maintenance check per tick and a slowing retention check.
	if n := scriptCalls(t, c) - before; n > 120 {
		t.Errorf("an idle queue took %d scripts in a second", n)
	}
	_, err = q.PublishEvent(bg, 1, job(time.Time{}), 0)
	check(t, err)
	_, err = q.ConsumeEvent(bg, 1, "g", ReadOptions{})
	check(t, err)
	time.Sleep(5 * time.Millisecond)
	zero := int64(0)
	check(t, q.SetRetention(bg, Object{"kind": "dlq", "lane": 1, "group": "g"}, RetentionPolicy{Action: "discard", AfterMS: &zero}))
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		stats, err := q.StorageStats(bg)
		check(t, err)
		if stats.Bodies == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the policy did not run: %+v", stats)
		}
	}
}

func TestTimerSweepClearsEveryDuePolicy(t *testing.T) {
	container(t)
	zero := int64(0)
	for _, x := range [][2]int{{24, 24}, {150, 1}} {
		policies, due := x[0], x[1]
		q := open(t, namespace(), nil, sharded(2, func(o *DistributedOptions) { o.CompletionGraceMS = &zero }))
		for lane := 1; lane <= policies; lane++ {
			_, err := q.CreateConsumerGroup(bg, int64(lane), "g", ConsumerOptions{Required: true, AckTimeoutMS: 1})
			check(t, err)
			check(t, q.SetRetention(bg, Object{"kind": "dlq", "lane": lane, "group": "g"}, RetentionPolicy{Action: "discard", AfterMS: &zero}))
		}
		for i := range due {
			lane := int64(policies - i)
			var events []Event
			for shard := range 2 {
				ids, err := routedIDs(1, 2, shard)
				check(t, err)
				e := job(time.Time{})
				e.ID = ids[0]
				events = append(events, e)
			}
			_, err := q.PublishEvents(bg, lane, events, 0)
			check(t, err)
			for n := 0; n < 2; {
				rows, err := q.ConsumeEvents(bg, lane, "g", 8, ReadOptions{})
				check(t, err)
				n += len(rows)
			}
		}
		time.Sleep(10 * time.Millisecond)
		_, err := q.MaintainConsumerEvents(bg, 2048)
		check(t, err)
		dead := func() int64 {
			stats, err := q.StorageStats(bg)
			check(t, err)
			return stats.Dead
		}
		if n := dead(); n != int64(2*due) {
			t.Fatalf("%d dead letters", n)
		}
		// A manual sweep keeps its page limit.
		result, err := q.MaintainRetention(bg, 1)
		if err != nil || result.Discarded != 1 {
			t.Errorf("one page of %d policies returned %+v, %v", policies, result, err)
		}
		check(t, q.retain(bg, time.Second))
		if n := dead(); n != 0 {
			t.Errorf("a timer sweep of %d policies left %d of %d dead letters", policies, n, 2*due)
		}
	}
}
