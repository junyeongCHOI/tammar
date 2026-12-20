package tammar

import (
	"context"
	"regexp"
	"strconv"
	"testing"
	"time"
)

var evalsha = regexp.MustCompile(`cmdstat_evalsha:calls=(\d+)`)

// idleCalls counts the script calls of an idle one-worker pool over 500ms.
func idleCalls(t *testing.T, idle, maxIdle time.Duration) int {
	q, c := open(t, namespace(), nil, nil), raw(t)
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	calls := func() int {
		s, e := c.Do(bg, c.B().Info().Section("commandstats").Build()).ToString()
		check(t, e)
		n, _ := strconv.Atoi(evalsha.FindStringSubmatch(s)[1])
		return n
	}
	ctx, cancel := context.WithTimeout(bg, 500*time.Millisecond)
	defer cancel()
	before := calls()
	check(t, q.RunEventWorkers(ctx, 1, "a", func(context.Context, Delivery) error { return nil },
		WorkerOptions{Adaptive: Object{"max": 1}, Idle: idle, MaxIdle: maxIdle}))
	return calls() - before
}

func TestWorkersBackOffWhenIdle(t *testing.T) {
	container(t)
	fixed := idleCalls(t, 5*time.Millisecond, 5*time.Millisecond)
	backoff := idleCalls(t, 5*time.Millisecond, 80*time.Millisecond)
	if fixed < 3*backoff {
		t.Fatalf("fixed %d calls, backoff %d", fixed, backoff)
	}
}
