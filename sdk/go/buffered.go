package tammar

import (
	"context"
	"errors"
	"sync"
	"time"
)

type BufferedLane struct {
	q      *DistributedClient
	handle Object
	mu     sync.Mutex
	closed bool
}

func (q *DistributedClient) Buffered(ctx context.Context, lane int64, options Object) (*BufferedLane, error) {
	return q.buffer(ctx, "buffered", decimal(lane), options)
}
func (q *DistributedClient) BufferedAt(ctx context.Context, lane int64, at time.Time, options Object) (*BufferedLane, error) {
	return q.buffer(ctx, "bufferedAt", decimal(lane), at, options)
}
func (q *DistributedClient) buffer(ctx context.Context, op string, args ...any) (*BufferedLane, error) {
	v, err := q.object(ctx, op, args...)
	if err != nil {
		return nil, err
	}
	return &BufferedLane{q: q, handle: v}, nil
}

func (b *BufferedLane) Enqueue(ctx context.Context, id string, payload []byte) (bool, error) {
	v, err := b.q.invoke(ctx, "bufferedCall", b.handle, "enqueue", []any{id, payload})
	if err != nil {
		return false, err
	}
	ok, valid := v.(bool)
	if !valid {
		return false, errReply
	}
	return ok, nil
}
func (b *BufferedLane) Flush(ctx context.Context) error {
	return b.q.discard(ctx, "bufferedCall", b.handle, "flush", []any{})
}
func (b *BufferedLane) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	return b.q.discard(context.Background(), "bufferedCall", b.handle, "close", []any{})
}

func (b *BufferedLane) Process(ctx context.Context, handle func(string, []byte) error) (int, error) {
	if handle == nil || !b.mu.TryLock() {
		return 0, errInvalid
	}
	defer b.mu.Unlock()
	start := time.Now()
	data, err := b.q.object(ctx, "bufferedCall", b.handle, "claim", []any{})
	if err != nil || data == nil {
		return 0, err
	}
	block, _ := data["block"].(Object)
	ids, _ := block["eventIds"].([]any)
	bodies, _ := block["payloads"].([]any)
	due, _ := block["ackDueAt"].(time.Time)
	clock, _ := data["clockMs"].(float64)
	if len(ids) == 0 || len(ids) != len(bodies) || due.IsZero() || clock <= 0 {
		return 0, errReply
	}
	deadline := start.Add(time.Duration(due.UnixMilli()-int64(clock)) * time.Millisecond)
	failed := []any{}
	var faults []error
	settle := context.WithoutCancel(ctx)
	process := func(_ context.Context, d Delivery) error { return handle(d.ID, d.Payload) }
	for i, id := range ids {
		if !time.Now().Before(deadline) {
			j := 0
			for k := 0; k < i; k++ {
				op, args := "ackItem", []any{block, k}
				if j < len(failed) && failed[j].([]any)[0].(int) == k {
					op = "failItem"
					args = append(args, failed[j].([]any)[1])
					j++
				}
				ok, e := b.q.invoke(settle, op, args...)
				if ok != true || e != nil {
					faults = append(faults, e, errReply)
				}
			}
			faults = append(faults, errors.New("buffered handler deadline passed"), b.q.Release(settle, block))
			return 0, errors.Join(faults...)
		}
		eid, ok := id.(string)
		payload, valid := bodies[i].([]byte)
		if !ok || !valid {
			return 0, errReply
		}
		if cause := runHandler(ctx, process, Delivery{Event: Event{ID: eid, Payload: payload}}); cause != nil {
			failed = append(failed, []any{i, failureText(cause)})
			faults = append(faults, cause)
		}
	}
	ok, e := b.q.invoke(settle, "bufferedCall", b.handle, "settle", []any{block, failed})
	if e != nil {
		faults = append(faults, e)
	} else if ok != true {
		faults = append(faults, errReply)
	}
	if len(faults) > 0 {
		return 0, errors.Join(faults...)
	}
	return len(ids), nil
}
