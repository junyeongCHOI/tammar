package tammar

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDeadlineEndsOnlyItsCall(t *testing.T) {
	container(t)
	c := raw(t)
	for name, late := range map[string]func(*DistributedClient, context.Context) error{
		"PublishEvent": func(q *DistributedClient, ctx context.Context) error {
			_, err := q.PublishEvent(ctx, 1, job(time.Time{}), 0)
			return err
		},
		"ConsumeEvents": func(q *DistributedClient, ctx context.Context) error {
			_, err := q.ConsumeEvents(ctx, 1, "g", 8, ReadOptions{})
			return err
		},
		"PauseConsumerGroup": func(q *DistributedClient, ctx context.Context) error { return q.PauseConsumerGroup(ctx, 1, "g") },
		"Warmup":             (*DistributedClient).Warmup,
	} {
		q := open(t, namespace(), nil, sharded(1, func(o *DistributedOptions) { o.Extra = Object{"autoBatch": false} }))
		_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
		check(t, err)
		check(t, c.Do(bg, c.B().ClientPause().Timeout(300).All().Build()).Error())
		ended := make(chan error, 1)
		start := time.Now()
		go func() {
			ctx, cancel := context.WithTimeout(bg, 60*time.Millisecond)
			defer cancel()
			ended <- late(q, ctx)
		}()
		time.Sleep(20 * time.Millisecond)
		if _, err := q.StorageStats(bg); err != nil {
			t.Errorf("%s: another call failed: %v", name, err)
		}
		if d := time.Since(start); d < 200*time.Millisecond {
			t.Errorf("%s: the other call ended after %v", name, d)
		}
		if err := <-ended; !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("%s returned %v", name, err)
		}
	}
}
