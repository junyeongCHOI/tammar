package tammar

import (
	"context"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/valkey-io/valkey-go"
)

var evalsha = regexp.MustCompile(`cmdstat_evalsha:calls=(\d+)`)

// scriptCalls counts the script calls the server has run.
func scriptCalls(t *testing.T, c valkey.Client) int {
	s, e := c.Do(bg, c.B().Info().Section("commandstats").Build()).ToString()
	check(t, e)
	n := 0
	if m := evalsha.FindStringSubmatch(s); m != nil {
		n, _ = strconv.Atoi(m[1])
	}
	return n
}

// idleCalls counts the script calls of an idle one-worker pool over 500ms.
func idleCalls(t *testing.T, idle, maxIdle time.Duration) int {
	q, c := open(t, namespace(), nil, nil), raw(t)
	_, e := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, e)
	ctx, cancel := context.WithTimeout(bg, 500*time.Millisecond)
	defer cancel()
	before := scriptCalls(t, c)
	check(t, q.RunEventWorkers(ctx, 1, "a", func(context.Context, Delivery) error { return nil },
		WorkerOptions{Adaptive: Object{"max": 1}, Idle: idle, MaxIdle: maxIdle}))
	return scriptCalls(t, c) - before
}

func TestWorkersBackOffWhenIdle(t *testing.T) {
	container(t)
	fixed := idleCalls(t, 5*time.Millisecond, 5*time.Millisecond)
	backoff := idleCalls(t, 5*time.Millisecond, 80*time.Millisecond)
	if fixed < 3*backoff {
		t.Fatalf("fixed %d calls, backoff %d", fixed, backoff)
	}
}

func TestHandlerErrorsWithInvalidText(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, nil)
	_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
	check(t, err)
	for text, want := range map[string]string{
		"bad \xff\xfe bytes":                "bad \uFFFD bytes",
		"\xff" + strings.Repeat("한", 600):   "\uFFFD" + strings.Repeat("한", 511),
		strings.Repeat("x", 511) + "한\xffy": strings.Repeat("x", 511) + "한",
		"\x00 ":                             "event handler failed",
	} {
		event := job(time.Time{})
		_, err = q.PublishEvents(bg, 1, []Event{event}, 0)
		check(t, err)
		n, err := q.ProcessEvents(bg, 1, "g", func(context.Context, Delivery) error { return errors.New(text) }, ProcessOptions{})
		if n != 0 || err == nil || errors.Is(err, errInvalid) {
			t.Fatalf("%q was not settled: %v", text, err)
		}
		dead, err := q.DeadLetters(bg, 1, "g", 10)
		check(t, err)
		if len(dead) != 1 || dead[0].ID != event.ID || dead[0].Reason != want || !utf8.ValidString(dead[0].Reason) {
			t.Fatalf("%q reached the dead letters as %+v", text, dead)
		}
		_, err = q.DiscardEvents(bg, 1, "g", []string{event.ID})
		check(t, err)
	}
}

func TestHandlerFailuresShareOneCommand(t *testing.T) {
	container(t)
	for _, shards := range []int{1, 2} {
		q, c := open(t, namespace(), nil, func(o *DistributedOptions) {
			if shards > 1 {
				o.URL, o.Shards = "", []string{testURL, testURL}
			}
		}), raw(t)
		_, err := q.CreateConsumerGroup(bg, 1, "g", ConsumerOptions{})
		check(t, err)
		for _, parts := range []int{1, 64} {
			// One frame, then separate records.
			events, index := jobs(64, 32), map[string]int{}
			for i, e := range events {
				index[e.ID] = i
			}
			for i := 0; i < 64; i += 64 / parts {
				_, err = q.PublishEvents(bg, 1, events[i:i+64/parts], 0)
				check(t, err)
			}
			for {
				before := scriptCalls(t, c)
				n := 0
				_, err = q.ProcessEvents(bg, 1, "g", func(_ context.Context, d Delivery) error {
					n++
					switch index[d.ID] % 4 {
					case 1:
						return errors.New("same")
					case 2:
						return nil
					}
					return errors.New("reason " + d.ID)
				}, ProcessOptions{})
				if n == 0 {
					break
				}
				// Claim, ACK and fail. An empty shard adds one claim.
				if calls := scriptCalls(t, c) - before; calls > 2+shards {
					t.Fatalf("%d events took %d commands", n, calls)
				}
				if err == nil {
					t.Fatal("handler failures were not reported")
				}
			}
			dead, err := q.DeadLetters(bg, 1, "g", 1000)
			check(t, err)
			if len(dead) != 48 {
				t.Fatalf("got %d dead letters", len(dead))
			}
			same := 0
			for _, d := range dead {
				if d.Reason == "same" {
					same++
				} else if d.Reason != "reason "+d.ID {
					t.Fatalf("%s failed with %q", d.ID, d.Reason)
				}
			}
			if same != 16 {
				t.Fatalf("%d events share a reason", same)
			}
			_, err = q.DiscardEvents(bg, 1, "g", ids(dead))
			check(t, err)
		}
	}
}
