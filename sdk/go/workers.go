package tammar

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// ProcessOptions bounds both deliveries per claim and parallel application callbacks.
type ProcessOptions struct {
	ReadOptions
	Limit, Concurrency int // Defaults 64 and 1.
}

type Handler func(context.Context, Delivery) error

func failureText(cause error) string {
	// Valkey rejects invalid UTF-8, which would leave the event leased until its deadline.
	text := strings.TrimSpace(strings.ReplaceAll(strings.ToValidUTF8(cause.Error(), "\uFFFD"), "\x00", ""))
	if len(text) > 512 {
		chars := []rune(text)
		text = string(chars[:min(512, len(chars))])
	}
	if text == "" {
		return "event handler failed"
	}
	return text
}

func runHandler(ctx context.Context, handle Handler, d Delivery) (err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("handler panicked")
		}
	}()
	return handle(ctx, d)
}

func (q *DistributedClient) ProcessEvents(ctx context.Context, lane int64, group string, handle Handler, o ProcessOptions) (int, error) {
	n, err := q.process(ctx, lane, group, handle, o, func(int) {})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// process also returns the claimed count with errors of handlers and settlement. A failed claim returns zero.
func (q *DistributedClient) process(ctx context.Context, lane int64, group string, handle Handler, o ProcessOptions, claimed func(int)) (int, error) {
	if o.Limit == 0 {
		o.Limit = 64
	}
	if o.Concurrency == 0 {
		o.Concurrency = 1
	}
	if handle == nil || !validCount(o.Concurrency) {
		return 0, errInvalid
	}
	var clock int64
	start := time.Now()
	rows, err := q.consume(ctx, lane, group, o.Limit, readFields(o.ReadOptions), &clock)
	claimed(len(rows))
	if err != nil || len(rows) == 0 {
		return 0, err
	}
	if clock <= 0 {
		return 0, errReply
	}
	deadline := func(d Delivery) time.Time {
		return start.Add(time.Duration(d.AckDueAt.UnixMilli()-clock) * time.Millisecond)
	}
	first := deadline(rows[0])
	for _, d := range rows {
		if t := deadline(d); t.Before(first) {
			first = t
		}
	}
	var next atomic.Int32
	var mu sync.Mutex
	var faults []error
	ok := make([]string, 0, len(rows))
	var failed []string
	// Most failures share the first reason. Name only the receipts that differ.
	common, reasons := "", map[string]string{}
	worker := func() {
		for {
			i := int(next.Add(1) - 1)
			if i >= len(rows) {
				return
			}
			d := rows[i]
			expired := !time.Now().Before(deadline(d))
			var cause error
			if !expired {
				cause = runHandler(ctx, handle, d)
			}
			mu.Lock()
			switch {
			case expired:
				faults = append(faults, fmt.Errorf("deadline passed for %s", d.ID))
			case cause != nil:
				reason := failureText(cause)
				if len(failed) == 0 {
					common = reason
				} else if reason != common {
					reasons[d.Receipt] = reason
				}
				failed = append(failed, d.Receipt)
				faults = append(faults, fmt.Errorf("handler failed for %s: %w", d.ID, cause))
			default:
				ok = append(ok, d.Receipt)
			}
			mu.Unlock()
		}
	}
	// Reserve enough time to settle completed work even when another handler stalls.
	settle := context.WithoutCancel(ctx)
	ack := func(ids []string) error {
		if len(ids) == 0 {
			return nil
		}
		n, err := q.AckEvents(settle, lane, group, ids)
		if err == nil && n != len(ids) {
			return errors.New("event acknowledgement rejected")
		}
		return err
	}
	var earlyErr error
	fired := make(chan struct{})
	remaining := time.Until(first)
	timer := time.AfterFunc(remaining-min(time.Second, remaining/4), func() {
		mu.Lock()
		ids := ok
		ok = nil
		mu.Unlock()
		earlyErr = ack(ids)
		close(fired)
	})
	var wg sync.WaitGroup
	for i := 1; i < min(o.Concurrency, len(rows)); i++ {
		wg.Add(1)
		go func() { defer wg.Done(); worker() }()
	}
	worker()
	wg.Wait()
	if !timer.Stop() {
		<-fired
	}
	faults = append(faults, earlyErr, ack(ok))
	if len(failed) > 0 {
		faults = append(faults, q.failEach(settle, lane, group, failed, common, reasons))
	}
	return len(rows), errors.Join(faults...)
}

// failEach settles one claim, whose receipts belong to one shard.
func (q *DistributedClient) failEach(ctx context.Context, lane int64, group string, receipts []string, reason string, reasons map[string]string) error {
	keys, err := tokens(receipts, true)
	if err != nil {
		return err
	}
	c := q.nodes[receiptShard(receipts[0], len(q.nodes))]
	n, err := c.count(ctx, "e:fail", params{"lane": decimal(lane), "name": group, "ids": keys, "reason": reason, "reasons": reasons})
	if err == nil && n != len(receipts) {
		err = errors.New("event failure rejected")
	}
	return err
}

// WorkerOptions: empty polls wait Idle (default 25ms), doubling up to MaxIdle (default 1s)
// until a poll finds work.
type WorkerOptions struct {
	ProcessOptions
	Adaptive                Object // min, max, initial, targetLatencyMs, workersPerUnit
	Interval, Idle, MaxIdle time.Duration
	ReadLoad                func() (Object, error)
	OnSample                func(Object, int) error
	// OnError receives handler, settlement and connection errors, and the pool keeps polling.
	// Return an error to stop it. nil reports to OnIdleError.
	OnError func(error) error
	// MaxInFlight bounds the deliveries that the whole pool holds. Zero means no bound.
	MaxInFlight int
}

// RunEventWorkers stops admitting new polls on cancellation and drains in-flight handlers.
// Invalid arguments and a closed client stop the pool as well.
func (q *DistributedClient) RunEventWorkers(ctx context.Context, lane int64, group string, handle Handler, o WorkerOptions) error {
	if o.Interval == 0 {
		o.Interval = time.Second
	}
	if o.Idle == 0 {
		o.Idle = 25 * time.Millisecond
	}
	if o.MaxIdle == 0 {
		o.MaxIdle = time.Second
	}
	if o.Limit == 0 {
		o.Limit = 64
	}
	if o.OnError == nil {
		o.OnError = func(err error) error { q.report(err); return nil }
	}
	if handle == nil || !validCount(o.Limit) || o.MaxInFlight < 0 || o.Interval < time.Millisecond || o.Idle < time.Millisecond || o.MaxIdle < 0 {
		return errInvalid
	}
	o.MaxIdle = max(o.MaxIdle, o.Idle)
	pool, err := q.object(ctx, "adaptiveWorkers", o.Adaptive)
	if err != nil {
		return err
	}
	steady := context.WithoutCancel(ctx)
	defer q.Release(steady, pool)
	initial, ok := pool["concurrency"].(float64)
	if !ok || initial < 1 || initial > 16 {
		return errReply
	}
	width := int(initial)
	type poll struct {
		n       int
		elapsed time.Duration
		err     error
	}
	done := make(chan poll, 16)
	ticker := time.NewTicker(o.Interval)
	defer ticker.Stop()
	start := time.Now()
	var total, hits, polls, running int
	var busy time.Duration
	wait := o.Idle
	var faults []error
	var free atomic.Int64
	freed := make(chan struct{}, 1)
	if free.Store(int64(o.MaxInFlight)); o.MaxInFlight == 0 {
		free.Store(math.MaxInt64)
	}
	give := func(n int) {
		if n == 0 {
			return
		}
		free.Add(int64(n))
		select {
		case freed <- struct{}{}:
		default:
		}
	}
	for ctx.Err() == nil && len(faults) == 0 {
		for running < width && free.Load() > 0 {
			running++
			// Reserve before the claim, then keep only what it returned.
			options := o.ProcessOptions
			options.Limit = int(min(int64(o.Limit), free.Load()))
			free.Add(-int64(options.Limit))
			go func(wait time.Duration) {
				t := time.Now()
				held := options.Limit
				n, e := q.process(steady, lane, group, handle, options, func(n int) { give(held - n); held = n })
				give(held)
				elapsed := time.Since(t)
				if e != nil && (n > 0 || !errors.Is(e, errInvalid) && !errors.Is(e, errClosed)) {
					e = o.OnError(e)
				}
				if n == 0 && e == nil {
					select {
					case <-ctx.Done():
					case <-time.After(wait):
					}
				}
				done <- poll{n, elapsed, e}
			}(wait)
		}
		select {
		case <-ctx.Done():
		case <-freed:
		case p := <-done:
			running--
			polls++
			if p.n > 0 {
				total += p.n
				hits++
				busy += p.elapsed
				wait = o.Idle
			} else {
				wait = min(2*wait, o.MaxIdle)
			}
			if p.err != nil {
				faults = append(faults, p.err)
			}
		case <-ticker.C:
			sample := Object{}
			if o.ReadLoad != nil {
				load, e := o.ReadLoad()
				if e != nil {
					faults = append(faults, e)
					continue
				}
				for k, v := range load {
					sample[k] = v
				}
			}
			sample["elapsedMs"] = float64(time.Since(start)) / 1e6
			sample["completed"] = total
			sample["hitRatio"] = float64(hits) / float64(max(1, polls))
			sample["meanLatencyMs"] = float64(busy) / float64(max(1, hits)) / 1e6
			start = time.Now()
			total, hits, polls, busy = 0, 0, 0, 0
			width, err = q.number(steady, "sampleWorkers", pool, sample)
			if err == nil && (width < 1 || width > 16) {
				err = errReply
			}
			if err == nil && o.OnSample != nil {
				err = o.OnSample(sample, width)
			}
			if err != nil {
				faults = append(faults, err)
			}
		}
	}
	for ; running > 0; running-- {
		faults = append(faults, (<-done).err)
	}
	return errors.Join(faults...)
}
