package tammar

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// maxmemory is server-wide, so these tests must not run beside others.
func TestFullServerRefusesOnlyPublication(t *testing.T) {
	container(t)
	c := raw(t)
	limit := func(v string) {
		check(t, c.Do(context.Background(), c.B().ConfigSet().ParameterValue().ParameterValue("maxmemory", v).Build()).Error())
	}
	t.Cleanup(func() { limit("0") })
	refused := func(what string, err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "OOM ") || errors.Is(err, ErrUnknownOutcome) {
			t.Errorf("%s returned %v", what, err)
		}
	}
	for _, shards := range []int{1, 2} {
		q := open(t, namespace(), nil, func(o *DistributedOptions) {
			if shards > 1 {
				sharded(shards, nil)(o)
			}
			o.Extra = Object{"autoBatch": false}
		})
		for _, g := range []string{"a", "b"} {
			_, err := q.CreateConsumerGroup(bg, 1, g, ConsumerOptions{AckTimeoutMS: 300})
			check(t, err)
		}
		_, err := q.PublishEvents(bg, 1, jobs(200, 32), 0)
		check(t, err)
		abandoned, err := q.ConsumeEvents(bg, 1, "b", 100, ReadOptions{})
		check(t, err)
		limit("1")
		fresh := job(time.Time{})
		_, err = q.PublishEvent(bg, 1, fresh, 0)
		refused("publishing one", err)
		if shards == 1 {
			_, err = q.PublishEvents(bg, 1, jobs(64, 32), 0)
			refused("publishing a batch", err)
		}
		rows, err := q.ConsumeEvents(bg, 1, "a", 1000, ReadOptions{})
		check(t, err)
		_, err = q.FailEvents(bg, 1, "a", []string{rows[0].Receipt}, "bad")
		check(t, err)
		ackBatch(t, q, 1, "a", rows[1:])
		// An expired lease used to stop every claim on the shard.
		time.Sleep(time.Until(abandoned[0].AckDueAt) + 10*time.Millisecond)
		again, err := q.ConsumeEvents(bg, 1, "b", 100, ReadOptions{})
		if err != nil || len(again) == 0 {
			t.Errorf("claimed %d after a lease expired: %v", len(again), err)
		}
		check(t, q.PauseConsumerGroup(bg, 1, "b"))
		check(t, q.ResumeConsumerGroup(bg, 1, "b"))
		if shards > 1 {
			// A lost shard returns too.
			lose(t, c, q, 1)
			for len(drainWithLimit(t, q, 1, "b", 64)) > 0 {
			}
		}
		limit("0")
		if added, err := q.PublishEvent(bg, 1, fresh, 0); err != nil || !added {
			t.Error(added, err)
		}
	}
}
