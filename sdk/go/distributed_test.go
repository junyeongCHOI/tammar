package tammar

import (
	"bytes"
	"context"
	"log"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/valkey-io/valkey-go"
)

type logLines chan string

func (l logLines) Write(b []byte) (int, error) {
	select {
	case l <- string(b):
	default:
	}
	return len(b), nil
}

func TestBackgroundErrorsAreReported(t *testing.T) {
	container(t)
	logged := make(logLines, 1)
	previous, output, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(slog.NewTextHandler(logged, nil)))
	defer func() {
		slog.SetDefault(previous)
		log.SetOutput(output)
		log.SetFlags(flags)
	}()
	c := raw(t)
	fail := func(onError func(error)) *DistributedClient {
		name := namespace()
		// Maintenance fails on every tick.
		check(t, c.Do(bg, c.B().Set().Key("{tammar:"+name+"}:timers").Value("x").Build()).Error())
		tick := 10
		return open(t, name, nil, func(o *DistributedOptions) { o.MaintenanceIntervalMS, o.OnIdleError = &tick, onError })
	}
	handled := make(chan error, 1)
	q := fail(func(err error) {
		select {
		case handled <- err:
		default:
		}
	})
	select {
	case <-handled:
	case <-time.After(5 * time.Second):
		t.Fatal("OnIdleError was not called")
	}
	check(t, q.Close())
	if len(logged) != 0 {
		t.Fatalf("logged a handled error: %s", <-logged)
	}
	defer fail(nil).Close()
	select {
	case line := <-logged:
		if !strings.Contains(line, "level=WARN") || !strings.Contains(line, "WRONGTYPE") {
			t.Fatal(line)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a background error vanished")
	}
}

var netOutput = regexp.MustCompile(`total_net_output_bytes:(\d+)`)

func sentBytes(t *testing.T, c valkey.Client) int {
	s, err := c.Do(bg, c.B().Info().Section("stats").Build()).ToString()
	check(t, err)
	n, err := strconv.Atoi(netOutput.FindStringSubmatch(s)[1])
	check(t, err)
	return n
}

func TestDeadLettersReadOnlyReturnedPayloads(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, func(o *DistributedOptions) {
		o.URL, o.Shards = "", []string{testURL, testURL, testURL, testURL}
		o.Extra = Object{"autoBatch": false}
	})
	c := raw(t)
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{Required: true})
	check(t, err)
	if rows, err := q.DeadLetters(bg, 1, "g", 10); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
	const size = 10 << 10
	payloads := map[string][]byte{}
	for _, e := range jobs(40, size) {
		payloads[e.ID] = e.Payload
		_, err = q.PublishEvent(bg, 1, e, 0)
		check(t, err)
	}
	for range payloads {
		d, err := q.ConsumeEvent(bg, 1, "g", ReadOptions{})
		check(t, err)
		_, err = q.FailEvent(bg, 1, "g", d.Receipt, "boom")
		check(t, err)
		time.Sleep(time.Millisecond)
	}
	verify := func(limit, want int) []Delivery {
		rows, err := q.DeadLetters(bg, 1, "g", limit)
		check(t, err)
		if len(rows) != want {
			t.Fatalf("limit %d returned %d of %d", limit, len(rows), want)
		}
		for i, d := range rows {
			if !bytes.Equal(d.Payload, payloads[d.ID]) || i > 0 && d.FailedAt.After(rows[i-1].FailedAt) {
				t.Fatal("wrong payload or order at", i)
			}
		}
		return rows
	}
	all := verify(1000, 40)
	before := sentBytes(t, c)
	newest := verify(5, 5)
	if sent := sentBytes(t, c) - before; sent > 8*size {
		t.Fatalf("5 letters of %d bytes took %d bytes", size, sent)
	}
	same(t, ids(newest), ids(all[:5]))
	// Letters of one expired frame share a payload.
	expired := jobs(200, 64)
	for i := range expired {
		payloads[expired[i].ID] = expired[i].Payload
	}
	_, err = q.PublishEvents(bg, 1, expired, 1)
	check(t, err)
	time.Sleep(5 * time.Millisecond)
	rows := verify(1000, 240)
	if n := slices.IndexFunc(rows, func(d Delivery) bool { return d.Reason != "expired" }); n != 200 {
		t.Fatalf("%d expired letters came first", n)
	}
	verify(50, 50)
}

// before runs once, just before the given call.
type before struct {
	valkey.Client
	at, calls int
	run       func()
}

func (b *before) Do(ctx context.Context, cmd valkey.Completed) valkey.ValkeyResult {
	if b.calls++; b.calls == b.at {
		b.run()
	}
	return b.Client.Do(ctx, cmd)
}

// Another client makes the same edit, then a different one, before each call of the first client in turn.
func TestEditFinishedByAnotherClientSucceeds(t *testing.T) {
	container(t)
	subscribed := func(q *DistributedClient) error {
		_, err := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
		return err
	}
	grouped := func(q *DistributedClient) error { return q.CreateGroup(bg, "customer:g", 10, 60) }
	for name, edit := range map[string][2]func(*DistributedClient) error{
		"CreateConsumerGroup": {nil, subscribed},
		"SetConsumerFilters": {subscribed, func(q *DistributedClient) error {
			return q.SetConsumerFilters(bg, 1, "a", []string{"job", "other"})
		}},
		"PauseConsumerGroup": {subscribed, func(q *DistributedClient) error { return q.PauseConsumerGroup(bg, 1, "a") }},
		"CreateGroup":        {nil, grouped},
		"SetGroupRate":       {grouped, func(q *DistributedClient) error { return q.SetGroupRate(bg, "customer:g", 20, 30) }},
		"CreateLane":         {grouped, func(q *DistributedClient) error { return q.CreateLane(bg, 1, []string{"customer:g"}) }},
	} {
		t.Run(name, func(t *testing.T) {
			for at, done := 1, false; !done; at++ {
				name := namespace()
				q, other := open(t, name, nil, sharded(3, nil)), open(t, name, nil, sharded(3, nil))
				if edit[0] != nil {
					check(t, edit[0](q))
				}
				check(t, other.Warmup(bg))
				link := &before{Client: q.nodes[0].db, at: at, run: func() {
					check(t, edit[1](other))
					check(t, other.CreateGroup(bg, "customer:later", 1, 1))
				}}
				q.nodes[0].db = link
				if err := edit[1](q); err != nil {
					t.Fatal("call", at, err)
				}
				done = link.calls < at
			}
		})
	}
}

// Whoever comes second learns of the first policy, and the first policy stays.
func TestConcurrentPoliciesKeepTheFirst(t *testing.T) {
	container(t)
	for at, done := 1, false; !done; at++ {
		name := namespace()
		q, other := open(t, name, nil, sharded(3, nil)), open(t, name, nil, sharded(3, nil))
		create := func(q *DistributedClient, timeout int) error {
			_, err := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{AckTimeoutMS: timeout})
			return err
		}
		check(t, other.Warmup(bg))
		var second error
		link := &before{Client: q.nodes[0].db, at: at, run: func() {
			second = create(other, 40000)
			check(t, other.CreateGroup(bg, "customer:later", 1, 1))
		}}
		q.nodes[0].db = link
		first := create(q, 30000)
		if done = link.calls < at; done {
			check(t, first)
			break
		}
		kept, won, lost := 30000, first, second
		if second == nil {
			kept, won, lost = 40000, second, first
		}
		if won != nil || lost == nil || !strings.Contains(lost.Error(), "already has another policy") {
			t.Fatal("call", at, first, second)
		}
		check(t, create(q, kept))
	}
}
