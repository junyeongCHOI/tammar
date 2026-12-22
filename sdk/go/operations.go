package tammar

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/valkey-io/valkey-go"
)

func (q *DistributedClient) operation(ctx context.Context, op string, a [8]any) (any, error) {
	c := q.nodes[0]
	k := str(a[0])
	l := num(a[0], 0)
	valid := func() bool { return validKey(k, true) }
	call := func(name string, p params) (any, error) { _, err := c.call(ctx, name, p); return nil, err }
	switch op {
	case "groupInfo":
		return q.groupInfo(ctx, k)
	case "groupHibernation", "maintainGroups":
		name, p := "g:sleep", params{"key": k}
		if op == "maintainGroups" {
			n := num(a[0], 1000)
			if n < 1 || n > 50000 {
				return nil, errInvalid
			}
			name, p = "g:maintain", params{"limit": n}
		} else if !valid() {
			return nil, errInvalid
		}
		var best Object
		for _, node := range q.nodes {
			var row Object
			m, e := node.call(ctx, name, cloneParams(p))
			if valkey.IsValkeyNil(e) {
				continue
			}
			if e != nil {
				return nil, e
			}
			if e = m.DecodeJSON(&row); e != nil {
				return nil, e
			}
			if row == nil {
				continue
			}
			if op == "maintainGroups" {
				row["laneId"] = num(row["laneId"], 0)
				if best == nil {
					best = row
				}
				continue
			}
			row["groupKey"] = k
			for _, key := range []string{"lanes", "sleeping", "pending"} {
				row[key] = num(row[key], 0)
			}
			for _, key := range []string{"pausedAt", "dueAt"} {
				if row[key] != nil {
					row[key] = tick(num(row[key], 0))
				}
			}
			if best != nil && (row["lanes"] != best["lanes"] || row["state"] != best["state"] || row["afterSeconds"] != best["afterSeconds"]) {
				return nil, errLayout
			}
			if best == nil || row["pending"].(int64) > best["pending"].(int64) || row["phase"] == "PAUSED" && best["phase"] == "HIBERNATED" {
				best = row
			}
		}
		return best, nil
	case "groupLanes":
		v := obj(a[1])
		n := num(v["limit"], 10000)
		if n < 1 || n > 10000 || !valid() {
			return nil, errInvalid
		}
		var after any
		if v["after"] != nil {
			after = ordinal(num(v["after"], 0))
		}
		rows, e := c.call(ctx, "g:members", params{"key": k, "after": after, "limit": n})
		if e != nil {
			return nil, e
		}
		var ids []string
		if rows.DecodeJSON(&ids) != nil {
			return nil, errReply
		}
		out := make([]any, len(ids))
		for i, id := range ids {
			x, e := strconv.ParseInt(id, 10, 64)
			if e != nil {
				return nil, errReply
			}
			out[i] = x
		}
		return out, nil
	case "laneGroups":
		r, e := c.call(ctx, "g:list", params{"lane": decimal(l)})
		if e != nil {
			return nil, e
		}
		var ids []string
		e = r.DecodeJSON(&ids)
		return ids, e
	case "attachGroup", "detachGroup":
		if !validKey(str(a[1]), true) {
			return nil, errInvalid
		}
		action := "g:attach"
		if op == "detachGroup" {
			action = "g:detach"
		}
		return call(action, params{"key": a[1], "lane": decimal(l), "ordinal": ordinal(l)})
	case "deleteQuota":
		if !validKey(k, false) {
			return nil, errInvalid
		}
		return call("g:deleteQuota", params{"key": k})
	case "deleteGroup":
		if !valid() {
			return nil, errInvalid
		}
		return call("g:delete", params{"key": k})
	case "configureFairConsume":
		children := slices.Clone(sliceOf[string](a[1]))
		sort.Strings(children)
		if !validKey(k, false) || children != nil && (len(children) < 2 || len(children) > 128) {
			return nil, errInvalid
		}
		for i, id := range children {
			if !validKey(id, true) || id == k || i > 0 && id == children[i-1] {
				return nil, errInvalid
			}
		}
		return call("g:fair", params{"key": k, "children": children})
	case "configureGroupScale":
		n := num(a[1], -1)
		if !valid() || n < 0 || n > 65536 {
			return nil, errInvalid
		}
		return call("g:scale", params{"key": k, "quantum": n})
	case "setGroupHibernation":
		n := num(a[1], -1)
		if !valid() || n < -1 || n > math.MaxInt32 {
			return nil, errInvalid
		}
		return call("g:delay", params{"key": k, "afterSeconds": a[1]})
	case "adaptiveWorkers", "sampleWorkers", "workersForCapacity", "workerShards":
		return adaptive(op, a)
	case "deliveryKey", "reserveDelivery", "completeDelivery":
		return q.protection(ctx, op, a)
	case "setRetention":
		var p RetentionPolicy
		if v, ok := a[1].(RetentionPolicy); ok {
			p = v
		} else {
			b, e := json.Marshal(a[1])
			if e != nil || json.Unmarshal(b, &p) != nil {
				return nil, errInvalid
			}
		}
		return nil, q.configure(ctx, obj(a[0]), p)
	case "getRetention":
		return q.policy(ctx, obj(a[0]))
	case "maintainRetention":
		if e := q.renew(ctx, q.opts.WorkerLeaseMS); e != nil {
			return nil, e
		}
		return q.archive.run(ctx, q, int(num(a[0], int64(q.archive.pages))), false)
	case "maintainPersistence":
		if q.persistence == nil {
			return nil, errNoPersistence
		}
		return nil, q.persistence.pass(ctx, a[0] == true || obj(a[0])["sweep"] == true, false)
	case "restoreConsumerGroup":
		if !validName(str(a[1])) {
			return nil, errInvalid
		}
		return q.restoreConsumerGroup(ctx, decimal(l), str(a[1]))
	case "readArchivePage":
		raw, _ := a[0].([]byte)
		return readArchive(raw, int(num(a[1], archiveLimit)))
	case "enqueue", "enqueueBatch", "enqueueBlock", "enqueueBuffered", "sendAt", "sendAtBatch", "sendAtBlock", "putOne":
		return q.enqueue(ctx, op, a)
	case "turnOne", "turn", "turnShard", "consume", "consumeBatch", "consumeBlock", "turnBlockShard", "consumeScheduled", "turnScheduled", "scheduleWaitMs", "waitScheduled":
		return q.legacyRead(ctx, op, a)
	case "ackOne", "failOne", "ack", "fail", "ackBatch", "ackBlock", "ackItem", "failItem", "maintainLegacy", "legacyDeadLetters", "discardLegacy", "buffered", "bufferedAt", "bufferedCall":
		return q.legacySettle(ctx, op, a)
	}
	return q.blockCall(ctx, op, a)
}
func cloneParams(p params) params {
	v := make(params, len(p))
	for k, x := range p {
		v[k] = x
	}
	return v
}
func (q *DistributedClient) groupInfo(ctx context.Context, k string) (Object, error) {
	if !validKey(k, true) {
		return nil, errInvalid
	}
	var rev string
	var data Object
	var used int64
	for i, c := range q.nodes {
		m, e := c.call(ctx, "g:info", params{"keys": []string{k}, "totals": i > 0})
		if e != nil {
			return nil, e
		}
		r, e := m.ToArray()
		if e != nil || len(r) != 2 {
			return nil, errReply
		}
		version, e := r[1].ToString()
		if e != nil || i > 0 && rev != version {
			return nil, errLayout
		}
		rev = version
		if r[0].IsNil() {
			if data != nil {
				return nil, errLayout
			}
			continue
		}
		if i == 0 {
			if r[0].DecodeJSON(&data) != nil {
				return nil, errReply
			}
			used = num(data["used"], 0)
		} else {
			if data == nil {
				return nil, errLayout
			}
			n, e := r[0].AsInt64()
			if e != nil {
				return nil, e
			}
			used += n
		}
	}
	if data == nil {
		return nil, nil
	}
	var cap, hold any
	if data["capacity"] != nil && data["capacity"] != false {
		cap = num(data["capacity"], 0)
	}
	if data["hold"] != nil {
		hold = tick(num(data["hold"], 0))
	}
	return Object{"groupKey": k, "state": data["state"], "capacity": cap, "windowSeconds": data["seconds"], "used": used, "holdUntil": hold}, nil
}
func (q *DistributedClient) maintain(ctx context.Context, interval time.Duration) error {
	ids := q.assigned()
	if q.live == "" {
		ids = make([]int, len(q.nodes))
		for i := range ids {
			ids[i] = i
		}
	}
	_, e := scatter(len(ids), func(j int) (int, error) {
		c := q.nodes[ids[j]]
		if q.layout != "" && c.idle.resting() {
			return 0, nil
		}
		due, next := c.deadline(ctx)
		if due == 0 {
			c.idle.rest(interval, next)
			return 0, nil
		}
		c.idle.reset()
		var events, groups, legacy error
		if due&1 != 0 {
			_, events = c.MaintainConsumerEvents(ctx, 2048)
		}
		if due&2 != 0 {
			if _, groups = c.call(ctx, "g:maintain", params{"limit": 256, "background": true}); valkey.IsValkeyNil(groups) {
				groups = nil
			}
		}
		if due&4 != 0 {
			_, legacy = c.run(ctx, "l:tick", params{"limit": 1000}, legacyIndexes)
		}
		return 0, errors.Join(events, groups, legacy)
	})
	return e
}

// retain runs the retention policies and finishes waiting restores. It slows down while
// both find nothing to do.
func (q *DistributedClient) retain(ctx context.Context, interval time.Duration) error {
	if !q.archive.enabled.Load() || q.archive.idle.resting() {
		return nil
	}
	result, err := q.archive.run(ctx, q, q.archive.pages, true)
	if err != nil {
		return err
	}
	waiting, err := q.continueRestores(ctx)
	if waiting || result.Scanned+result.ExpiredObjects > 0 {
		q.archive.idle.reset()
	} else {
		q.archive.idle.rest(interval, noDeadline)
	}
	return err
}

type controller struct {
	lo, hi, width, limit, ceiling, idle, busy, slow, probe, samples int
	factor, target, baseline, total                                 float64
	settle                                                          bool
}

func realNumber(x any, d float64) float64 {
	if n, ok := x.(float64); ok {
		return n
	}
	return float64(num(x, int64(d)))
}
func adaptive(op string, a [8]any) (any, error) {
	if op == "workerShards" {
		i, n := int(num(a[0], -1)), int(num(a[1], 0))
		if i < 0 || i >= n || n > 16 {
			return nil, errInvalid
		}
		ids := []int{}
		for ; i < 16; i += n {
			ids = append(ids, i)
		}
		return ids, nil
	}
	cfg := obj(a[0])
	if op == "workersForCapacity" {
		cfg = Object{"workersPerUnit": a[1], "min": a[2], "max": a[3]}
	}
	lo, hi := int(num(cfg["min"], 1)), int(num(cfg["max"], 16))
	initial := int(num(cfg["initial"], int64(lo)))
	factor, target := realNumber(cfg["workersPerUnit"], 1), realNumber(cfg["targetLatencyMs"], 25)
	if lo < 1 || hi > 16 || initial < lo || initial > hi || !(factor > 0 && target > 0) {
		return nil, errInvalid
	}
	if op == "workersForCapacity" {
		capacity := realNumber(a[0], -1)
		if capacity < 0 {
			return nil, errInvalid
		}
		return min(hi, max(lo, int(capacity*factor))), nil
	}
	if op == "adaptiveWorkers" {
		return Object{"$handle": &controller{lo: lo, hi: hi, width: initial, limit: hi, ceiling: hi, factor: factor, target: target}, "concurrency": float64(initial)}, nil
	}
	w, ok := cfg["$handle"].(*controller)
	if !ok {
		return nil, errInvalid
	}
	v := obj(a[1])
	ratio, latency := realNumber(v["hitRatio"], -1), realNumber(v["meanLatencyMs"], -1)
	ms, count := realNumber(v["elapsedMs"], -1), realNumber(v["completed"], -1)
	if ms <= 0 || count < 0 || ratio < 0 || ratio > 1 || latency < 0 {
		return nil, errInvalid
	}
	resize := func(n int) int {
		w.busy, w.idle, w.slow, w.probe, w.samples, w.total = 0, 0, 0, 0, 0, 0
		w.settle = true
		w.width = n
		return n
	}
	if v["capacity"] != nil {
		capacity := realNumber(v["capacity"], -1)
		if capacity < 0 {
			return nil, errInvalid
		}
		limit := min(w.hi, max(w.lo, int(capacity*w.factor)))
		if w.limit != limit {
			w.limit, w.ceiling, w.probe, w.busy = limit, limit, 0, 0
			if w.width > limit {
				return resize(limit), nil
			}
		}
	}
	if w.settle {
		w.settle = false
		return w.width, nil
	}
	rate := count * 1000 / ms
	busy, idle := ratio >= .7, ratio < .1
	if v["backlog"] != nil {
		backlog := num(v["backlog"], -1)
		if backlog < 0 {
			return nil, errInvalid
		}
		busy, idle = backlog > int64(w.width), backlog == 0 && ratio < .4
	}
	busy = busy && count > 0
	if idle {
		w.idle++
	} else {
		w.idle = 0
	}
	if latency > w.target*1.25 {
		w.slow++
	} else {
		w.slow = 0
	}
	if w.idle >= 3 {
		w.ceiling = w.limit
		return resize(max(w.lo, w.width/2)), nil
	}
	if w.slow >= 2 && w.width > w.lo {
		w.ceiling = w.width - 1
		return resize(max(w.lo, w.width*3/4)), nil
	}
	if w.probe > 0 && busy {
		w.total += rate
		w.samples++
		if w.samples == 2 {
			from := w.probe
			w.probe = 0
			if w.total/2 < w.baseline*1.05 {
				w.ceiling = from
				return resize(from), nil
			}
		}
		return w.width, nil
	}
	if !busy {
		w.probe = 0
	}
	if busy && latency <= w.target {
		w.busy++
	} else {
		w.busy = 0
	}
	if w.busy >= 2 && w.width < w.ceiling {
		from := w.width
		resize(min(w.ceiling, from+(from+1)/2))
		w.probe, w.baseline = from, rate
	}
	return w.width, nil
}
