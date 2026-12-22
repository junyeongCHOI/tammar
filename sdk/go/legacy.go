package tammar

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"github.com/google/uuid"

	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

var legacyIndexes = []string{"legacy:ready", "legacy:dead"}

func legacySlot(id string) (int, error) {
	b, e := uuid.Parse(id)
	if e != nil || len(id) != 36 {
		return 0, errInvalid
	}
	return int(sha256.Sum256(b[:])[0] & 15), nil
}
func decodeLegacy(b []byte, enc, text bool) ([]byte, error) {
	budget := maxBytes
	if text {
		if enc {
			if bytes.HasPrefix(b, []byte("~pqz1:z")) {
				d, e := base64.StdEncoding.DecodeString(string(b[7:]))
				if e != nil || len(d) < 18 || d[9] != 1 || string(d[:8]) != magic {
					return nil, errFrame
				}
				b, e = decodeBody(d, true, false, &budget)
				if e != nil {
					return nil, e
				}
			} else if bytes.HasPrefix(b, []byte("~pqz1:r~pqz1:")) {
				b = b[7:]
			} else {
				return nil, errFrame
			}
		}
		if !utf8.Valid(b) || bytes.IndexByte(b, 0) >= 0 || len(b) > maxBytes {
			return nil, errFrame
		}
		return b, nil
	}
	return decodeBody(b, enc, false, &budget)
}

func (q *DistributedClient) enqueue(ctx context.Context, op string, a [8]any) (any, error) {
	var ids []string
	var bodies [][]byte
	var times any
	lane := num(a[0], 0)
	mode := "u"
	ttl := num(a[3], 0)
	single := true
	switch op {
	case "putOne":
		mode = "o"
		fallthrough
	case "sendAt":
		b, ok := a[2].([]byte)
		if !ok {
			return nil, errInvalid
		}
		ids = []string{str(a[1])}
		bodies = [][]byte{b}
		times = a[3]
		ttl = num(a[4], 0)
	case "enqueue":
		text, ok := a[2].(string)
		if !ok {
			return nil, errInvalid
		}
		ids = []string{str(a[1])}
		bodies = [][]byte{[]byte(text)}
		mode = "t"
	case "enqueueBatch":
		mode = "t"
		single = false
		ids = sliceOf[string](a[1])
		for _, s := range sliceOf[string](a[2]) {
			bodies = append(bodies, []byte(s))
		}
	case "enqueueBuffered", "sendAtBatch":
		ids = sliceOf[string](a[1])
		bodies = sliceOf[[]byte](a[2])
		single = false
		if op == "sendAtBatch" {
			times = a[3]
			ttl = num(a[4], 0)
		}
	case "enqueueBlock", "sendAtBlock":
		mode = "b"
		ids = []string{str(a[1])}
		bodies = sliceOf[[]byte](a[2])
		if op == "sendAtBlock" {
			times = a[3]
			ttl = num(a[4], 0)
		}
	}
	if strings.HasPrefix(op, "sendAt") && times == nil {
		return nil, errInvalid
	}
	size := 0
	for _, b := range bodies {
		size += len(b)
	}
	if e := q.acquire(len(bodies), size); e != nil {
		return nil, e
	}
	defer q.release(len(bodies), size)
	n, e := q.legacyWrite(ctx, lane, mode, ids, bodies, times, ttl, nil)
	if single {
		return n > 0, e
	}
	return n, e
}

func (q *DistributedClient) legacyWrite(ctx context.Context, lane int64, kind string, ids []string, bodies [][]byte, times any, ttl int64, mask []bool) (int, error) {
	fixed := kind == "b"
	n := len(bodies)
	if n < 1 || n > 10000 || kind != "t" && n > 1000 || fixed && len(ids) != 1 || !fixed && len(ids) != n || ttl < 0 || ttl > maxMS {
		return 0, errInvalid
	}
	byShard := map[int][]int{}
	blocks := map[int64]string{}
	rows := make([]params, n)
	data := make([]string, n)
	digest := sha256.New()
	size := 0
	for i, b := range bodies {
		size += len(b)
		if len(b) > maxBytes || size > pageBytes || kind == "t" && (!utf8.Valid(b) || bytes.IndexByte(b, 0) >= 0) {
			return 0, errInvalid
		}
		id := strings.ToLower(ids[min(i, len(ids)-1)])
		slot, e := legacySlot(id)
		if e != nil {
			return 0, e
		}
		shard := owner(id, len(q.nodes))
		byShard[shard] = append(byShard[shard], i)
		var at any
		var t time.Time
		mode := kind
		switch x := times.(type) {
		case time.Time:
			t = x
		case []time.Time:
			if len(x) != n {
				return 0, errInvalid
			}
			t = x[i]
		case nil:
		default:
			return 0, errInvalid
		}
		if times != nil {
			if t.IsZero() || t.UnixMilli() < -maxMS || t.UnixMilli() > maxMS {
				return 0, errInvalid
			}
			at = t.UnixMilli()
			mode = strings.ToUpper(kind)
		}
		h := sha256.New()
		h.Write(canonical([]any{decimal(lane), mode, at}))
		h.Write(b)
		sig := checksum(h.Sum(nil))
		digest.Write([]byte(sig))
		row := params{"d": kind + ":" + id, "sig": sig, "m": mode, "s": slot}
		if !fixed {
			row["id"] = id
		}
		if at != nil {
			row["at"] = at
		}
		if fixed {
			row["b"] = id
		} else if kind == "u" {
			key := num(at, -maxMS-1)
			block := blocks[key]
			if block == "" {
				block = uuid.NewString()
				blocks[key] = block
			}
			row["b"] = block
			row["s"], _ = legacySlot(block)
		}
		if q.nodes[0].compress {
			wire := q.nodes[0].envelope(b, nil)
			if kind == "t" {
				if wire != nil && 7+base64.StdEncoding.EncodedLen(len(wire))+32 < len(b) {
					wire = []byte("~pqz1:z" + checksum(wire))
				} else if bytes.HasPrefix(b, []byte("~pqz1:")) {
					wire = append([]byte("~pqz1:r"), b...)
				} else {
					wire = nil
				}
			}
			if wire != nil {
				row["enc"] = true
				b = wire
			}
		}
		data[i] = string(b)
		rows[i] = row
	}
	var head params
	if fixed {
		head = rows[0]
		head["sig"] = checksum(digest.Sum(nil))
		for i, v := range rows {
			rows[i] = params{}
			if v["enc"] == true {
				rows[i]["enc"] = true
			}
		}
	}
	shards := make([]int, 0, len(byShard))
	for ix := range byShard {
		shards = append(shards, ix)
	}
	send := func(i int, check bool) (int, error) {
		ix := shards[i]
		indices := byShard[ix]
		part := make([]params, len(indices))
		values := make([]string, len(indices))
		for j, k := range indices {
			part[j] = rows[k]
			values[j] = data[k]
		}
		p := params{"lane": decimal(lane), "rows": part}
		if ttl != 0 {
			p["ttl"] = ttl
		}
		if fixed {
			p["fixed"] = head
		}
		if check {
			p["validateOnly"] = true
			values = nil
		}
		reply, e := q.nodes[ix].run(ctx, "l:put", p, legacyIndexes, values...)
		if e != nil || check {
			return 0, e
		}
		flags, e := reply.ToArray()
		if e != nil || len(flags) != len(indices) && !fixed {
			return 0, errReply
		}
		total := 0
		for j, v := range flags {
			flag, e := v.AsInt64()
			if e != nil {
				return 0, e
			}
			if flag == 1 {
				total++
				if mask != nil {
					mask[indices[j]] = true
				}
			}
		}
		return total, nil
	}
	if len(shards) > 1 {
		if _, e := scatter(len(shards), func(i int) (int, error) { return send(i, true) }); e != nil {
			return 0, e
		}
	}
	return scatter(len(shards), func(i int) (int, error) { return send(i, false) })
}

func blockToken(row Object) params {
	return params{"b": row["blockId"], "i": row["first"], "r": row["receipt"]}
}
func (q *DistributedClient) receiptShard(id string) (int, error) {
	b, e := uuid.Parse(id)
	if e != nil || len(id) != 36 {
		return 0, errInvalid
	}
	return int(b[0]) % len(q.nodes), nil
}
func legacyMode(scheduled, buffered bool) string {
	m := "b"
	if buffered {
		m = "u"
	}
	if scheduled {
		m = strings.ToUpper(m)
	}
	return m
}
func decodeJob(row []message) (Object, error) {
	if len(row) != 2 {
		return nil, errReply
	}
	var j Object
	if row[0].DecodeJSON(&j) != nil {
		return nil, errReply
	}
	d := Object{"eventId": j["id"], "receipt": j["r"], "scheduledAt": tick(num(j["at"], 0)), "ackDueAt": tick(num(j["due"], 0)), "expiresAt": tick(num(j["exp"], 0)), "blockId": j["b"], "shard": j["s"], "first": j["i"]}
	if j["reason"] != nil {
		d["reason"], d["error"], d["failedAt"], d["index"] = j["reason"], j["err"], tick(num(j["failed"], 0)), j["i"]
	}
	if j["reason"] != "expired" {
		b, e := row[1].AsBytes()
		if e != nil {
			return nil, e
		}
		text := j["m"] == "t"
		plain, e := decodeLegacy(b, j["enc"] == true, text)
		if e != nil {
			return nil, e
		}
		if text {
			d["payload"] = string(plain)
		} else {
			d["payload"] = plain
		}
	}
	return d, nil
}
func (q *DistributedClient) legacyClaim(ctx context.Context, lane int64, mode string, limit int, timeout int64, shard int, prior Object, clock *int64) (bool, []Object, error) {
	if limit < 1 || limit > 10000 || mode != "t" && limit > 1000 || timeout < 1 || timeout > maxMS || shard < -1 || shard >= 16 {
		return false, nil, errInvalid
	}
	ids, start, e := q.poll(nil)
	if e != nil {
		return false, nil, e
	}
	ack := false
	var prev params
	if prior != nil {
		if mode == "t" || mode == "o" || mode == "O" {
			prev = params{"d": strings.ToLower(mode) + ":" + str(prior["eventId"]), "r": prior["receipt"]}
		} else {
			prev = blockToken(prior)
		}
		ix, e := q.receiptShard(str(prev["r"]))
		if e != nil {
			return false, nil, e
		}
		start = slices.Index(ids, ix)
		if start < 0 {
			ids = []int{ix}
			start = 0
			limit = 0
		}
	}
	for j := range ids {
		ix := ids[(start+j)%len(ids)]
		count := 1
		if mode == "t" {
			count = max(1, limit)
		}
		tokens := make([]string, count)
		for k := range tokens {
			tokens[k] = q.seed(ix)
		}
		p := params{"lane": decimal(lane), "m": mode, "scheduled": strings.ToUpper(mode) == mode, "limit": limit, "timeout": timeout, "tokens": tokens, "decode": true}
		if shard >= 0 {
			p["shard"] = shard
		}
		if clock != nil {
			p["leaseClock"] = true
		}
		if prev != nil {
			p["prev"] = prev
		}
		m, e := q.nodes[ix].run(ctx, "l:get", p, legacyIndexes)
		// A quota refill retries only the claim after settling prev.
		if prev != nil && p["prev"] == nil {
			ack, prev = true, nil
		}
		if e == errAssignmentLost {
			continue
		}
		if e != nil {
			return ack, nil, e
		}
		res, e := m.ToArray()
		if e != nil || len(res) < 2 {
			return ack, nil, errReply
		}
		if prev != nil {
			n, e := res[0].AsInt64()
			if e != nil || n != 1 {
				return n == 2, nil, e
			}
			ack = true
			prev = nil
		}
		jobs, e := res[1].ToArray()
		if e != nil {
			return ack, nil, e
		}
		if len(jobs) == 0 {
			continue
		}
		if clock != nil {
			if len(res) < 3 {
				return ack, nil, errReply
			}
			*clock, e = res[2].AsInt64()
			if e != nil {
				return ack, nil, e
			}
		}
		out := make([]Object, len(jobs))
		for i, job := range jobs {
			row, e := job.ToArray()
			if e != nil {
				return ack, nil, e
			}
			out[i], e = decodeJob(row)
			if e != nil {
				return ack, nil, e
			}
		}
		return ack, out, nil
	}
	return ack, nil, nil
}
func legacyBlock(rows []Object) Object {
	if len(rows) == 0 {
		return nil
	}
	d := rows[0]
	ids := make([]any, len(rows))
	bodies := make([]any, len(rows))
	for i, row := range rows {
		ids[i], bodies[i] = row["eventId"], row["payload"]
	}
	delete(d, "payload")
	delete(d, "eventId")
	d["count"], d["eventIds"], d["payloads"] = float64(len(rows)), ids, bodies
	return d
}
func (q *DistributedClient) legacyRead(ctx context.Context, op string, a [8]any) (any, error) {
	lane := num(a[0], 0)
	n := func(i, def int) int { return int(num(a[i], int64(def))) }
	mode, limit, timeout, shard, turn := "t", 1, int64(900000), -1, false
	var prior Object
	switch op {
	case "turnOne":
		turn = true
		mode = "o"
		if a[2] == true {
			mode = "O"
		}
		shard = n(1, -2)
		prior = obj(a[3])
		timeout = num(a[4], timeout)
	case "turnShard":
		turn = true
		shard = n(1, -2)
		prior = obj(a[2])
		timeout = num(a[3], timeout)
	case "turn":
		turn = true
		prior = obj(a[1])
		timeout = num(a[2], timeout)
	case "consume":
		timeout = num(a[1], timeout)
	case "consumeBatch", "consumeBlock":
		limit = n(1, 1000)
		timeout = num(a[2], timeout)
		if op == "consumeBlock" {
			mode = "b"
		}
	case "turnBlockShard":
		turn = true
		shard = n(1, -2)
		prior = obj(a[2])
		p := obj(a[3])
		mode = legacyMode(p["scheduled"] == true, p["buffered"] != false)
		limit = int(num(p["limit"], 1))
		timeout = num(p["timeoutMs"], timeout)
	case "consumeScheduled":
		mode = legacyMode(true, a[3] != false)
		limit = n(1, 1000)
		timeout = num(a[2], timeout)
		shard = n(4, -1)
	case "turnScheduled":
		turn = true
		prior = obj(a[1])
		mode = legacyMode(true, a[4] != false)
		limit = n(2, 1000)
		timeout = num(a[3], timeout)
		shard = n(5, -1)
	case "scheduleWaitMs":
		wait := n(3, 200)
		if !validCount(wait) {
			return 0, errInvalid
		}
		shard = n(2, -1)
		if shard < -1 || shard > 15 {
			return 0, errInvalid
		}
		for _, ix := range q.assigned() {
			p := params{"lane": decimal(lane), "m": legacyMode(true, a[1] != false), "scheduled": true, "limit": wait}
			if shard >= 0 {
				p["shard"] = shard
			}
			m, e := q.nodes[ix].run(ctx, "l:wait", p, legacyIndexes)
			if e != nil {
				return nil, e
			}
			w, e := m.AsInt64()
			if e != nil {
				return nil, e
			}
			wait = min(wait, int(w))
			if wait == 0 {
				break
			}
		}
		return wait, nil
	case "waitScheduled":
		p := obj(a[1])
		timeout = num(p["timeoutMs"], timeout)
		limit = int(num(p["limit"], 1000))
		m := int(num(p["maxPollMs"], 200))
		if !validCount(m) {
			return nil, errInvalid
		}
		var read *int
		if p["shard"] != nil {
			x := int(num(p["shard"], -1))
			read = &x
		}
		for {
			block, e := q.ConsumeScheduled(ctx, lane, limit, timeout, p["buffered"] != false, read)
			if e != nil || block != nil {
				return block, e
			}
			ms, e := q.ScheduleWaitMS(ctx, lane, p["buffered"] != false, read, m)
			if e != nil {
				return nil, e
			}
			select {
			case <-q.done:
				return nil, errClosed
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(time.Duration(max(1, ms)) * time.Millisecond):
			}
		}
	}
	ack, rows, e := q.legacyClaim(ctx, lane, mode, limit, timeout, shard, prior, nil)
	if e != nil {
		return nil, e
	}
	if op == "consumeBatch" {
		return rows, nil
	}
	var row Object
	field := "message"
	if mode == "t" || mode == "o" || mode == "O" {
		if len(rows) > 0 {
			row = rows[0]
		}
	} else {
		row = legacyBlock(rows)
		field = "group"
	}
	if turn {
		var value any
		if row != nil {
			value = row
		}
		return Object{"acknowledged": ack, field: value}, nil
	}
	return row, nil
}

type legacyBuffer struct {
	pub                publisher
	lane, timeout, ttl int64
	at                 time.Time
}

func (q *DistributedClient) bufferCall(ctx context.Context, op string, a [8]any) (any, error) {
	if op != "bufferedCall" {
		b := &legacyBuffer{lane: num(a[0], 0)}
		cfg := obj(a[1])
		if op == "bufferedAt" {
			b.at, _ = a[1].(time.Time)
			if b.at.IsZero() {
				return nil, errInvalid
			}
			cfg = obj(a[2])
		}
		b.timeout = num(cfg["timeoutMs"], 900000)
		b.ttl = num(cfg["ttlMs"], 0)
		if b.timeout < 1 || b.timeout > maxMS || b.ttl < 0 || b.ttl > maxMS {
			return nil, errInvalid
		}
		p := Object{"maxItems": 256, "maxWaitMs": 2, "maxPendingBytes": 64 << 20}
		for k, v := range cfg {
			p[k] = v
		}
		if p["maxPending"] == nil {
			p["maxPending"] = 4 * num(p["maxItems"], 256)
		}
		if e := b.pub.init(q, p); e != nil {
			return nil, e
		}
		b.pub.legacy = true
		return Object{"$handle": b}, nil
	}
	b, ok := obj(a[0])["$handle"].(*legacyBuffer)
	if !ok {
		return nil, errInvalid
	}
	args, _ := a[2].([]any)
	switch str(a[1]) {
	case "enqueue":
		id, raw := str(args[0]), args[1].([]byte)
		return b.pub.add(ctx, b.lane, Event{ID: id, Payload: raw, Type: "buffered", ScheduledAt: b.at}, b.ttl, nil)
	case "close", "flush":
		if a[1] == "close" {
			b.pub.mu.Lock()
			b.pub.closed = true
			b.pub.mu.Unlock()
		}
		return nil, b.pub.flush(ctx)
	case "claim":
		var clock int64
		_, rows, e := q.legacyClaim(ctx, b.lane, legacyMode(!b.at.IsZero(), true), b.pub.maxItems, b.timeout, -1, nil, &clock)
		if e != nil || len(rows) == 0 {
			return nil, e
		}
		return Object{"block": legacyBlock(rows), "clockMs": float64(clock)}, nil
	case "settle":
		p := params{"block": blockToken(obj(args[0]))}
		if failed := sliceOf[any](args[1]); len(failed) > 0 {
			p["failed"] = failed
		}
		return q.settleLegacyBlock(ctx, p)
	}
	return nil, errInvalid
}
func (q *DistributedClient) settleLegacyBlock(ctx context.Context, p params) (bool, error) {
	b := p["block"].(params)
	ix, e := q.receiptShard(str(b["r"]))
	if e != nil {
		return false, e
	}
	m, e := q.nodes[ix].run(ctx, "l:settle", p, legacyIndexes)
	if e != nil {
		return false, e
	}
	n, e := m.AsInt64()
	return n == 1, e
}
func (q *DistributedClient) legacySettle(ctx context.Context, op string, a [8]any) (any, error) {
	lane := num(a[0], 0)
	switch op {
	case "buffered", "bufferedAt", "bufferedCall":
		return q.bufferCall(ctx, op, a)
	case "discardLegacy":
		key := str(a[1])
		ix := 0
		if q.layout != "" {
			prefix, k, ok := strings.Cut(key, ":")
			if !ok {
				return false, nil
			}
			n, e := strconv.Atoi(prefix)
			if e != nil || n < 0 || n >= len(q.nodes) {
				return false, nil
			}
			key = k
			ix = n
		}
		m, e := q.nodes[ix].run(ctx, "l:discard", params{"lane": decimal(lane), "key": key}, legacyIndexes)
		if e != nil {
			return nil, e
		}
		n, e := m.AsInt64()
		return n == 1, e
	case "maintainLegacy":
		n := int(num(a[0], 1000))
		if n < 1 || n > 5000 {
			return nil, errInvalid
		}
		return scatter(len(q.nodes), func(i int) (int, error) {
			m, e := q.nodes[i].run(ctx, "l:tick", params{"limit": n}, legacyIndexes)
			if e != nil {
				return 0, e
			}
			v, e := m.AsInt64()
			return int(v), e
		})
	case "legacyDeadLetters":
		n := int(num(a[1], 100))
		if !validCount(n) {
			return nil, errInvalid
		}
		var rows []Object
		for i, c := range q.nodes {
			m, e := c.run(ctx, "l:dead", params{"lane": decimal(lane), "limit": n}, legacyIndexes)
			if e != nil {
				return nil, e
			}
			list, e := m.ToArray()
			if e != nil {
				return nil, e
			}
			for _, entry := range list {
				fields, e := entry.ToArray()
				if e != nil || len(fields) != 3 {
					return nil, errReply
				}
				id, e := fields[0].ToString()
				if e != nil {
					return nil, e
				}
				d, e := decodeJob(fields[1:])
				if e != nil {
					return nil, e
				}
				if q.layout != "" {
					id = strconv.Itoa(i) + ":" + id
				}
				d["id"] = id
				rows = append(rows, d)
			}
			slices.SortStableFunc(rows, func(a, b Object) int { return a["failedAt"].(time.Time).Compare(b["failedAt"].(time.Time)) })
			if len(rows) > n {
				clear(rows[n:])
				rows = rows[:n]
			}
		}
		return rows, nil
	case "ackBlock", "ackItem", "failItem":
		row := obj(a[0])
		block := blockToken(row)
		p := params{"block": block}
		if op != "ackBlock" {
			ix := num(a[1], -1)
			if ix < 0 || ix >= num(row["count"], 0) {
				return false, errInvalid
			}
			block["index"] = ix
		}
		if op == "failItem" {
			if !legacyReason(str(a[2])) {
				return false, errInvalid
			}
			p["reason"] = a[2]
		}
		return q.settleLegacyBlock(ctx, p)
	}
	ids, tickets := []string{str(a[0])}, []string{str(a[1])}
	if op == "ackBatch" {
		ids = sliceOf[string](a[0])
		tickets = sliceOf[string](a[1])
	}
	if len(ids) < 1 || len(ids) > 10000 || len(ids) != len(tickets) {
		return nil, errInvalid
	}
	mode := "t"
	if op == "ackOne" || op == "failOne" {
		mode = "o"
	}
	if (op == "fail" || op == "failOne") && !legacyReason(str(a[2])) {
		return nil, errInvalid
	}
	groups := map[int][]params{}
	var shards []int
	seen := map[string]string{}
	for i, id := range ids {
		if len(id) != 36 || uuid.Validate(id) != nil {
			return nil, errInvalid
		}
		id = strings.ToLower(id)
		r := strings.ToLower(tickets[i])
		if prev, ok := seen[id]; ok {
			if prev != r {
				return nil, errInvalid
			}
			continue
		}
		seen[id] = r
		ix, e := q.receiptShard(r)
		if e != nil {
			return nil, e
		}
		if groups[ix] == nil {
			shards = append(shards, ix)
		}
		groups[ix] = append(groups[ix], params{"d": mode + ":" + id, "r": r})
	}
	n, e := scatter(len(shards), func(j int) (int, error) {
		ix := shards[j]
		p := params{"rows": groups[ix]}
		if op == "fail" || op == "failOne" {
			p["reason"] = a[2]
		}
		m, e := q.nodes[ix].run(ctx, "l:settle", p, legacyIndexes)
		if e != nil {
			return 0, e
		}
		n, e := m.AsInt64()
		return int(n), e
	})
	if op == "ackBatch" {
		return n, e
	}
	return n == 1, e
}
func legacyReason(s string) bool {
	return strings.TrimSpace(s) != "" && utf8.ValidString(s) && !strings.ContainsRune(s, 0) && len(s) <= 4096
}
