package tammar

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func eachShards(t *testing.T, run func(t *testing.T, open func(func(*DistributedOptions)) *DistributedClient, lose func())) {
	container(t)
	for _, shards := range []int{1, 3} {
		t.Run(fmt.Sprint(shards), func(t *testing.T) {
			name := namespace()
			run(t, func(edit func(*DistributedOptions)) *DistributedClient {
				return open(t, name, nil, func(o *DistributedOptions) {
					o.URL, o.Shards = "", slices.Repeat([]string{testURL}, shards)
					if edit != nil {
						edit(o)
					}
				})
			}, func() { wipe(t, raw(t), name) })
		})
	}
}

func TestGroupsComeBackAfterATotalLoss(t *testing.T) {
	eachShards(t, func(t *testing.T, open func(func(*DistributedOptions)) *DistributedClient, lose func()) {
		q := open(nil)
		_, err := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{Filters: []string{"job"}})
		check(t, err)
		_, err = q.CreateConsumerGroup(bg, 2, "b", ConsumerOptions{})
		check(t, err)
		check(t, q.PauseConsumerGroup(bg, 2, "b"))
		for i, call := range []func() error{
			func() error { _, e := q.PublishEvents(bg, 1, jobs(9, 0), 0); return e },
			func() error { _, e := q.PublishEvent(bg, 1, jobs(1, 0)[0], 0); return e },
			func() error { _, e := q.ConsumeEvents(bg, 1, "a", 9, ReadOptions{}); return e },
			func() error { return q.SetConsumerRate(bg, 1, "a", 100, 1) },
			func() error {
				faults := make([]error, 20)
				var wait sync.WaitGroup
				for i := range faults {
					wait.Add(1)
					go func() { defer wait.Done(); _, faults[i] = q.PublishEvents(bg, 1, jobs(2, 0), 0) }()
				}
				wait.Wait()
				return errors.Join(faults...)
			},
		} {
			lose()
			if err := call(); err != nil {
				t.Fatal(i, err)
			}
			if n, err := q.PublishEvents(bg, 2, jobs(3, 0), 0); n != 3 || err != nil {
				t.Fatal(i, n, err)
			}
			if rows, err := q.ConsumeEvents(bg, 2, "b", 9, ReadOptions{}); len(rows) != 0 || err != nil {
				t.Fatal("not paused", i, len(rows), err)
			}
		}
		// Only a loss brings a group back, not a deletion.
		_, err = q.CreateConsumerGroup(bg, 3, "c", ConsumerOptions{})
		check(t, err)
		check(t, open(nil).DeleteConsumerGroup(bg, 3, "c"))
		if _, err := q.PublishEvents(bg, 3, jobs(1, 0), 0); err == nil || !strings.Contains(err.Error(), "no subscriber") {
			t.Fatal(err)
		}
	})
}

func TestDeadLettersContinuePastOnePage(t *testing.T) {
	eachShards(t, func(t *testing.T, open func(func(*DistributedOptions)) *DistributedClient, _ func()) {
		q := open(nil)
		_, err := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
		check(t, err)
		events := jobs(1300, 0)
		for page := range slices.Chunk(events, 650) {
			_, err := q.PublishEvents(bg, 1, page, 0)
			check(t, err)
		}
		for n := 0; n < len(events); {
			rows, err := q.ConsumeEvents(bg, 1, "a", 1000, ReadOptions{})
			check(t, err)
			receipts := make([]string, len(rows))
			for i, d := range rows {
				receipts[i] = d.Receipt
			}
			if len(receipts) > 0 {
				_, err = q.FailEvents(bg, 1, "a", receipts, "no")
				check(t, err)
			}
			n += len(rows)
		}
		for _, limit := range []int{1000, 77} {
			var seen, last []Delivery
			for {
				page, err := q.DeadLetters(bg, 1, "a", limit, last...)
				check(t, err)
				if len(page) == 0 {
					break
				}
				seen, last = append(seen, page...), page[len(page)-1:]
			}
			same(t, ids(seen), ids(events))
		}
	})
}

func TestAPoolSurvivesFailuresAndLostData(t *testing.T) {
	eachShards(t, func(t *testing.T, open func(func(*DistributedOptions)) *DistributedClient, lose func()) {
		q, publisher := open(nil), open(nil)
		_, err := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
		check(t, err)
		ctx, cancel := context.WithTimeout(bg, 20*time.Second)
		defer cancel()
		broken := errors.New("broken")
		var calls, handled, reported atomic.Int64
		done := make(chan error, 1)
		go func() {
			done <- q.RunEventWorkers(ctx, 1, "a", func(context.Context, Delivery) error {
				if calls.Add(1)%3 == 0 {
					return broken
				}
				handled.Add(1)
				return nil
			}, WorkerOptions{ProcessOptions: ProcessOptions{Limit: 8}, Idle: time.Millisecond, MaxIdle: 5 * time.Millisecond, OnError: func(err error) error {
				// Losing the data also rejects the settlement of the deliveries in hand.
				if !errors.Is(err, broken) && !strings.Contains(err.Error(), "rejected") {
					return err
				}
				reported.Add(1)
				return nil
			}})
		}()
		for range 2 {
			before := handled.Load()
			for {
				// The pool alone brings the group back for a publisher that never declared it.
				if _, err := publisher.PublishEvents(ctx, 1, jobs(60, 0), 0); err == nil {
					break
				} else if ctx.Err() != nil {
					t.Fatal(err)
				}
				time.Sleep(5 * time.Millisecond)
			}
			for handled.Load() < before+40 && ctx.Err() == nil {
				time.Sleep(time.Millisecond)
			}
			lose()
		}
		cancel()
		if err := <-done; err != nil || reported.Load() == 0 || handled.Load() < 80 {
			t.Fatal(err, reported.Load(), handled.Load())
		}
	})
}

func TestAPoolStopsOnRequestAndBoundsItsDeliveries(t *testing.T) {
	container(t)
	q := open(t, namespace(), nil, nil)
	_, err := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{})
	check(t, err)
	_, err = q.PublishEvents(bg, 1, jobs(1, 0), 0)
	check(t, err)
	fail := func(context.Context, Delivery) error { return errInvalid }
	stop := errors.New("stop")
	if err := q.RunEventWorkers(bg, 1, "a", fail, WorkerOptions{OnError: func(error) error { return stop }}); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	for _, o := range []WorkerOptions{{MaxInFlight: -1}, {ProcessOptions: ProcessOptions{Limit: 1001}}, {ProcessOptions: ProcessOptions{ReadOptions: ReadOptions{MaxCost: 1}}}} {
		if err := q.RunEventWorkers(bg, 1, "a", fail, o); !errors.Is(err, errInvalid) {
			t.Fatal(o, err)
		}
	}
	_, err = q.PublishEvents(bg, 1, jobs(200, 0), 0)
	check(t, err)
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	var active, done, most, parallel atomic.Int64
	raise := func(to *atomic.Int64, n int64) {
		for old := to.Load(); n > old && !to.CompareAndSwap(old, n); old = to.Load() {
		}
	}
	check(t, q.RunEventWorkers(ctx, 1, "a", func(context.Context, Delivery) error {
		raise(&parallel, active.Add(1))
		stats, err := q.nodes[0].StorageStats(bg)
		raise(&most, stats.Timers)
		active.Add(-1)
		if done.Add(1) == 200 {
			cancel()
		}
		return err
	}, WorkerOptions{ProcessOptions: ProcessOptions{Limit: 16, Concurrency: 16}, Adaptive: Object{"min": 4, "max": 4}, MaxInFlight: 40}))
	if most.Load() > 40 || parallel.Load() <= 16 || parallel.Load() > 40 {
		t.Fatal(most.Load(), parallel.Load())
	}
}

func TestLimitsCountTheCost(t *testing.T) {
	eachShards(t, func(t *testing.T, open func(func(*DistributedOptions)) *DistributedClient, _ func()) {
		q := open(nil)
		_, err := q.CreateConsumerGroup(bg, 1, "a", ConsumerOptions{Capacity: 100, WindowSeconds: 86400})
		check(t, err)
		_, err = q.PublishEvents(bg, 1, append(keyed(20, "", 7), keyed(1, "", 1)...), 0)
		check(t, err)
		var wait sync.WaitGroup
		for _, e := range keyed(5, "", 7) {
			wait.Add(1)
			go func() {
				defer wait.Done()
				if ok, err := q.PublishEvent(bg, 1, e, 0); !ok || err != nil {
					t.Error(ok, err)
				}
			}()
		}
		wait.Wait()
		total := 0
		for range 20 {
			rows, err := q.ConsumeEvents(bg, 1, "a", 100, ReadOptions{})
			check(t, err)
			for _, d := range rows {
				if d.Type != "job.run" || d.Fair != nil && d.Fair.Key != "" {
					t.Fatal(d.Type, d.Fair)
				}
				if total++; d.Fair != nil {
					total += d.Fair.Cost - 1
				}
			}
		}
		if total <= 93 || total > 100 {
			t.Fatal(total)
		}
	})
}

func TestADemotedPrimaryIsLeft(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	defer listener.Close()
	var connections atomic.Int64
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			demoted := connections.Add(1) == 1
			go func() {
				defer conn.Close()
				in := bufio.NewReader(conn)
				for {
					line, err := in.ReadString('\n')
					if err != nil {
						return
					}
					n, _ := strconv.Atoi(strings.TrimSpace(line[1:]))
					args := make([]string, n)
					for i := range args {
						size, _ := in.ReadString('\n')
						length, _ := strconv.Atoi(strings.TrimSpace(size[1:]))
						text := make([]byte, length+2)
						if _, err := io.ReadFull(in, text); err != nil {
							return
						}
						args[i] = string(text[:length])
					}
					reply := "+OK\r\n"
					if strings.HasPrefix(strings.ToUpper(args[0]), "EVAL") {
						if reply = ":0\r\n"; demoted {
							reply = "-READONLY You can't write against a read only replica.\r\n"
						}
					}
					io.WriteString(conn, reply)
				}
			}()
		}
	}()
	q, err := Open(Options{URL: "redis://" + listener.Addr().String()})
	check(t, err)
	defer q.Close()
	for start := time.Now(); ; time.Sleep(time.Millisecond) {
		_, err := q.MaintainConsumerEvents(bg, 1)
		if err == nil {
			break
		}
		if !strings.Contains(err.Error(), "READONLY") || time.Since(start) > 5*time.Second {
			t.Fatal(err)
		}
	}
	if n := connections.Load(); n != 2 {
		t.Fatal(n)
	}
}
