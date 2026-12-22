package tammar

import (
	"bytes"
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
