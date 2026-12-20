package tammar

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	"slices"
	"strconv"
	"time"
)

func str(v any) string { s, _ := v.(string); return s }
func obj(v any) Object { o, _ := v.(Object); return o }
func num(v any, def int64) int64 {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int64:
		return x
	case float64:
		if x == float64(int64(x)) {
			return int64(x)
		}
	case string:
		if n, e := strconv.ParseInt(x, 10, 64); e == nil {
			return n
		}
	case *int:
		if x != nil {
			return int64(*x)
		}
	case *int64:
		if x != nil {
			return *x
		}
	}
	return def
}
func sliceOf[T any](v any) []T {
	if s, ok := v.([]T); ok {
		return s
	}
	a, ok := v.([]any)
	if !ok {
		return nil
	}
	s := make([]T, len(a))
	for i, b := range a {
		x, ok := b.(T)
		if !ok {
			return nil
		}
		s[i] = x
	}
	return s
}
func (q *DistributedClient) Invoke(ctx context.Context, op string, args ...any) (result any, err error) {
	defer func() {
		if recover() != nil {
			result = nil
			err = errInvalid
		}
	}()
	return q.invoke(ctx, op, args...)
}
func (q *DistributedClient) invoke(ctx context.Context, op string, args ...any) (any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-q.done:
		return nil, errClosed
	default:
	}
	var a [8]any
	if len(args) > len(a) {
		return nil, errInvalid
	}
	copy(a[:], args)
	n := func(i int, d int) int { return int(num(a[i], int64(d))) }
	lane, g := num(a[0], 0), str(a[1])
	c := q.nodes[0]
	switch op {
	case "warmup":
		for _, p := range q.pools {
			if err := p.db.Do(ctx, p.db.B().Ping().Build()).Error(); err != nil {
				return nil, err
			}
		}
		return nil, nil
	case "flush":
		return nil, q.flush(ctx)
	case "refreshAssignment":
		if err := q.renew(ctx, q.opts.WorkerLeaseMS); err != nil {
			return nil, err
		}
		fallthrough
	case "assignedShards":
		return append([]int{}, q.assigned()...), nil
	case "newEventIds":
		return routedIDs(n(0, 0), len(q.nodes), int(q.rotation.Add(1)-1)%len(q.nodes))
	case "generateShardId":
		ids, e := routedIDs(1, n(1, 0), n(0, -1))
		if e != nil {
			return nil, e
		}
		return ids[0], nil
	case "shardIndex", "shardFor":
		id := str(a[0])
		w := n(1, len(q.nodes))
		if op == "shardFor" {
			return legacySlot(id)
		}
		if len(id) != 36 || uuid.Validate(id) != nil || w < 1 || w > 256 {
			return nil, errInvalid
		}
		return owner(id, w), nil
	case "shardSlots":
		if !validCount(n(0, 0)) || n(0, 0) > 256 {
			return nil, errInvalid
		}
		return shardSlots(n(0, 0), g, a[1] != nil), nil
	case "storageStats":
		var t Stats
		for _, node := range q.nodes {
			v, e := node.StorageStats(ctx)
			if e != nil {
				return nil, e
			}
			t.Ready += v.Ready
			t.Dead += v.Dead
			t.Bodies += v.Bodies
			t.History += v.History
			t.Timers += v.Timers
			t.LegacyBodies += v.LegacyBodies
			t.LegacyHistory += v.LegacyHistory
		}
		return t, nil
	case "createConsumerGroup":
		v := obj(a[2])
		o := ConsumerOptions{Filters: sliceOf[string](v["filters"]), AckTimeoutMS: int(num(v["ackTimeoutMs"], 900000)), MaxRetries: int(num(v["maxRetries"], 0)), Capacity: num(v["capacity"], 0), WindowSeconds: int(num(v["windowSeconds"], 1)), Required: v["required"] == true}
		if v["retryDelayMs"] != nil {
			t := int(num(v["retryDelayMs"], -1))
			o.RetryDelayMS = &t
		}
		if v["retryMaxMs"] != nil {
			t := int(num(v["retryMaxMs"], -1))
			o.RetryMaxMS = &t
		}
		return c.CreateConsumerGroup(ctx, lane, g, o)
	case "setConsumerRate":
		return nil, c.SetConsumerRate(ctx, lane, g, num(a[2], 0), n(3, 1))
	case "setConsumerFilters":
		return nil, c.SetConsumerFilters(ctx, lane, g, sliceOf[string](a[2]))
	case "pauseConsumerGroup":
		return nil, c.PauseConsumerGroup(ctx, lane, g)
	case "resumeConsumerGroup":
		if e := c.ResumeConsumerGroup(ctx, lane, g); e != nil {
			return nil, e
		}
		if obj(a[2])["restore"] == true {
			return q.restoreConsumerGroup(ctx, decimal(lane), g)
		}
		return nil, q.forgetPages(ctx, decimal(lane), g)
	case "deleteConsumerGroup":
		if e := c.DeleteConsumerGroup(ctx, lane, g); e != nil {
			return nil, e
		}
		// A deleted subscription cannot restore its archived pages.
		return nil, q.forgetPages(ctx, decimal(lane), g)
	case "createLane":
		return nil, c.CreateLane(ctx, lane, sliceOf[string](a[1]))
	case "setLaneGroups":
		return nil, c.SetLaneGroups(ctx, lane, sliceOf[string](a[1]))
	case "setLaneQuotas":
		return nil, c.SetLaneQuotas(ctx, lane, sliceOf[string](a[1]))
	case "setQuota":
		return nil, c.SetQuota(ctx, str(a[0]), n(1, 1), num(a[2], 0))
	case "createGroup":
		return nil, c.CreateGroup(ctx, str(a[0]), num(a[1], 0), n(2, 1))
	case "setGroupRate":
		return nil, c.SetGroupRate(ctx, str(a[0]), num(a[1], 0), n(2, 1))
	case "pauseGroup":
		return nil, c.PauseGroup(ctx, str(a[0]))
	case "resumeGroup":
		if a[1] == nil {
			return nil, c.ResumeGroup(ctx, str(a[0]))
		}
		p, e := rate(num(obj(a[1])["capacity"], 0), int(num(obj(a[1])["windowSeconds"], 1)))
		if e != nil || !validKey(str(a[0]), true) {
			return nil, errInvalid
		}
		p["key"], p["resume"] = a[0], true
		_, e = c.call(ctx, "g:rate", p)
		return nil, e
	case "setGroupState":
		if !slices.Contains([]string{"PAUSED", "ACTIVE", "DRAINING", "STOPPED", "CANCELLED"}, g) {
			return nil, errInvalid
		}
		return nil, c.state(ctx, str(a[0]), g)
	case "maintainConsumerEvents":
		total := 0
		for _, node := range q.nodes {
			x, e := node.MaintainConsumerEvents(ctx, n(0, 1000))
			if e != nil {
				return total, e
			}
			total += x
		}
		return total, nil
	case "redriveEvents", "discardEvents", "redriveEvent", "discardEvent":
		action := "e:redrive"
		if op == "discardEvent" || op == "discardEvents" {
			action = "e:discard"
		}
		if id, ok := a[2].(string); ok {
			x, e := q.settle(ctx, lane, g, action, []string{id}, "", false)
			return x == 1, e
		}
		return q.settle(ctx, lane, g, action, sliceOf[string](a[2]), "", false)
	case "deadLetters":
		limit := n(2, 100)
		var rows []Delivery
		for _, node := range q.nodes {
			v, e := node.DeadLetters(ctx, lane, g, limit)
			if e != nil {
				return nil, e
			}
			rows = append(rows, v...)
			slices.SortStableFunc(rows, func(x, y Delivery) int { return y.FailedAt.Compare(x.FailedAt) })
			if len(rows) > limit {
				clear(rows[limit:])
				rows = rows[:limit]
			}
		}
		out := make([]Object, len(rows))
		for i, d := range rows {
			out[i] = deliveryObject(d)
		}
		return out, nil
	}
	return q.operation(ctx, op, a)
}

// Object fields keep their concrete types even when the timestamps are absent.
var absentTime any = time.Time{}

func deliveryTime(t time.Time) any {
	if t == (time.Time{}) {
		return absentTime
	}
	return t
}

func deliveryObject(d Delivery) Object {
	var attempt any = float64(1)
	if d.Attempt != 1 {
		attempt = float64(d.Attempt)
	}
	return Object{
		"eventId": d.ID, "type": d.Type, "payload": d.Payload, "receipt": d.Receipt, "attempt": attempt,
		"ackDueAt": d.AckDueAt, "scheduledAt": deliveryTime(d.ScheduledAt), "expiresAt": deliveryTime(d.ExpiresAt),
		"failedAt": deliveryTime(d.FailedAt), "worker": d.Worker, "reason": d.Reason,
	}
}
func (q *DistributedClient) discard(ctx context.Context, op string, args ...any) error {
	_, err := q.invoke(ctx, op, args...)
	return err
}
func callJSON[T any](q *DistributedClient, ctx context.Context, op string, args ...any) (T, error) {
	var out T
	x, e := q.invoke(ctx, op, args...)
	if e != nil {
		return out, e
	}
	if v, ok := x.(T); ok {
		return v, nil
	}
	b, e := json.Marshal(x)
	if e == nil {
		e = json.Unmarshal(b, &out)
	}
	return out, e
}
func (q *DistributedClient) object(ctx context.Context, op string, args ...any) (Object, error) {
	x, e := q.invoke(ctx, op, args...)
	if x == nil || e != nil {
		return nil, e
	}
	v, ok := x.(Object)
	if !ok {
		return nil, fmt.Errorf("%w: %s", errReply, op)
	}
	return v, nil
}
func (q *DistributedClient) objects(ctx context.Context, op string, args ...any) ([]Object, error) {
	x, e := q.invoke(ctx, op, args...)
	if x == nil || e != nil {
		return nil, e
	}
	v, ok := x.([]Object)
	if !ok {
		return nil, errReply
	}
	return v, nil
}
func (q *DistributedClient) number(ctx context.Context, op string, args ...any) (int, error) {
	x, e := q.invoke(ctx, op, args...)
	return int(num(x, 0)), e
}
func (q *DistributedClient) Release(ctx context.Context, refs ...Object) error {
	for _, v := range refs {
		if h, ok := v["$handle"].(interface{ release() }); ok {
			h.release()
		}
		delete(v, "$handle")
	}
	return ctx.Err()
}
func ordinal(lane int64) string { return fmt.Sprintf("%020d", uint64(lane)^(1<<63)) }
func tick(ms int64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}
