package tammar

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type blockLease struct {
	lane    int64
	g, root string
	ids     []string
	count   int
}

func eventBlock(lane int64, g string, rows []Delivery, roots string) Object {
	d := rows[0]
	n := len(rows)
	ids := make([]string, n)
	receipts := make([]string, n)
	payloads := make([][]byte, n)
	for j, v := range rows {
		ids[j] = v.ID
		receipts[j] = v.Receipt
		payloads[j] = v.Payload
	}
	lease := &blockLease{lane, g, roots, receipts, n}
	b := Object{"$handle": lease, "count": float64(n), "type": d.Type, "attempt": float64(d.Attempt), "payloads": payloads, "ackDueAt": d.AckDueAt, "eventIds": ids, "receipts": slices.Clone(receipts), "scheduledAt": d.ScheduledAt, "expiresAt": d.ExpiresAt}
	if roots != "" {
		at, ex := make([]time.Time, n), make([]time.Time, n)
		for i, row := range rows {
			at[i] = row.ScheduledAt
			ex[i] = row.ExpiresAt
		}
		tickets := make([][]string, len(roots)/34)
		for i := range tickets {
			tickets[i] = make([]string, n)
			for j := range rows {
				tickets[i][j] = roots[34*i:34*(i+1)] + suffix[j]
			}
		}
		b["scheduledAt"], b["expiresAt"], b["receipts"] = at, ex, tickets
	}
	return b
}
func eventBlocks(lane int64, g string, rows []Delivery) []Object {
	out := []Object{}
	for len(rows) > 0 {
		n := 1
		for n < min(len(rows), 64) && rows[n].Receipt[:34] == rows[0].Receipt[:34] && rows[n].ScheduledAt.Equal(rows[0].ScheduledAt) && rows[n].ExpiresAt.Equal(rows[0].ExpiresAt) {
			n++
		}
		out = append(out, eventBlock(lane, g, rows[:n], ""))
		rows = rows[n:]
	}
	return out
}
func (q *DistributedClient) settleBlocks(ctx context.Context, lane int64, g string, blocks []Object, joint, turn bool) (int, int, error) {
	var ids []string
	expected := 0
	for _, block := range blocks {
		ticket, ok := block["$handle"].(*blockLease)
		if !ok || ticket.lane != lane || ticket.g != g || joint != (ticket.root != "") {
			return 0, 0, errInvalid
		}
		if joint {
			ids = append(ids, ticket.root+strconv.Itoa(ticket.count))
		} else {
			ids = append(ids, ticket.ids...)
		}
		expected += ticket.count
	}
	if expected == 0 {
		return 0, 0, nil
	}
	if !validCount(expected) {
		return 0, 0, errInvalid
	}
	if !joint {
		n, e := q.settle(ctx, lane, g, "e:ack", ids, "", turn)
		return n, expected, e
	}
	ix, e := q.receiptShard(ids[0][:34] + "00")
	if e != nil {
		return 0, 0, e
	}
	for _, id := range ids {
		if id[:2] != ids[0][:2] && len(q.nodes) > 1 {
			return 0, 0, errInvalid
		}
	}
	n, e := q.nodes[ix].count(ctx, "e:jointAck", params{"lane": decimal(lane), "groups": q.opts.FanoutGroups, "ids": ids})
	return n, expected, e
}
func (q *DistributedClient) fanoutPage(ix int, lane int64, m message, cache *partialFrames) (Object, error) {
	if m.IsInt64() {
		n, _ := m.AsInt64()
		if n == -4 {
			return Object{"blocks": []Object{}, "fallback": true}, nil
		}
		return nil, errReply
	}
	rows, e := m.ToArray()
	if e != nil {
		return nil, e
	}
	out := make([]Object, len(rows))
	budget := pageBytes
	for j, entry := range rows {
		row, e := entry.ToArray()
		if e != nil || len(row) != 4 && (len(row) != 1 || cache == nil) {
			return nil, errReply
		}
		var h header
		if row[0].DecodeJSON(&h) != nil || len(h.Roots) != 34*len(q.opts.FanoutGroups) || len(h.Roots) < 68 {
			return nil, errReply
		}
		h.Root = h.Roots[:34]
		if len(row) == 4 {
			row = []message{row[0], row[1], {}, row[2], row[3]}
		}
		d, e := q.nodes[ix].packet(nil, row, &h, &budget, nil, 64, cache)
		if e != nil || len(d) == 0 {
			return nil, errReply
		}
		out[j] = eventBlock(lane, "", d, h.Roots)
	}
	return Object{"blocks": out, "fallback": false}, nil
}
func (q *DistributedClient) fanout(ctx context.Context, lane int64, n int, p Object, dispatch bool) ([]Object, error) {
	groups := q.opts.FanoutGroups
	worker := str(p["worker"])
	maxPages := num(p["maxPages"], 8)
	if !validCount(n) || len(groups) < 2 || dispatch && q.opts.Extra["readyFanout"] != true || worker != "" && !validName(worker) || maxPages < 1 || maxPages > 32 {
		return nil, errInvalid
	}
	ids, offset, e := q.poll(p)
	if e != nil {
		return nil, e
	}
	var fallback bool
	route := ""
	if !dispatch {
		route = singleReader(decimal(lane), strings.Join(groups, "\n"), p["scheduled"] == true)
	}
	for ix := range q.dueShards(ctx, ids, offset, route) {
		args := params{"groups": groups, "seed": q.seed(ix), "limit": n}
		var cache *partialFrames
		if n < 64 {
			// Joint reads require an explicit list to identify the first
			// partial frame. Pin that snapshot for every page of this reply.
			args["cache"] = []string{}
			cache = q.nodes[ix].offerFrame(args, n)
		}
		if worker != "" {
			args["worker"] = worker
		}
		op := "e:joint"
		if dispatch {
			op = "e:dispatch"
			args["maxPages"] = maxPages
		} else {
			args["lane"], args["scheduled"] = decimal(lane), p["scheduled"] == true
		}
		data, e := q.nodes[ix].call(ctx, op, args)
		if e == errAssignmentLost {
			continue
		}
		if e != nil {
			return nil, e
		}
		if !dispatch {
			page, e := q.fanoutPage(ix, lane, data, cache)
			if e != nil {
				return nil, e
			}
			if page["fallback"] == true {
				fallback = true
			} else if len(page["blocks"].([]Object)) > 0 {
				return []Object{page}, nil
			}
			continue
		}
		rows, e := data.ToArray()
		if e != nil {
			return nil, e
		}
		if len(rows) == 0 {
			continue
		}
		out := make([]Object, len(rows))
		for i, row := range rows {
			page, e := row.ToArray()
			if e != nil || len(page) != 3 {
				return nil, errReply
			}
			l, e := page[0].AsInt64()
			if e != nil {
				return nil, e
			}
			s, _ := page[1].AsInt64()
			scheduled := s == 1
			chunk := page[2]
			if chunk.IsInt64() {
				code, _ := chunk.AsInt64()
				if code == -7 {
					args["lane"], args["scheduled"] = decimal(l), scheduled
					chunk, e = q.nodes[ix].call(ctx, "e:joint", args)
					if e == errAssignmentLost {
						out[i] = Object{"lane": l, "scheduled": scheduled, "blocks": []Object{}, "fallback": false}
						continue
					}
					if e != nil {
						return nil, e
					}
				}
			}
			out[i], e = q.fanoutPage(ix, l, chunk, cache)
			if e != nil {
				return nil, e
			}
			out[i]["lane"], out[i]["scheduled"] = l, scheduled
		}
		return out, nil
	}
	if dispatch {
		if err := q.nodes[0].declared.idle(ctx); err != nil {
			return nil, err
		}
		return []Object{}, nil
	}
	return []Object{{"blocks": []Object{}, "fallback": fallback}}, nil
}
func lanesFor(v any) ([]string, error) {
	var ids []string
	switch a := v.(type) {
	case []int64:
		for _, id := range a {
			ids = append(ids, decimal(id))
		}
	case []int:
		for _, id := range a {
			ids = append(ids, strconv.Itoa(id))
		}
	case []any:
		for _, id := range a {
			ids = append(ids, decimal(num(id, 0)))
		}
	case []string:
		ids = a
	}
	if len(ids) < 1 || len(ids) > 1024 {
		return nil, errInvalid
	}
	seen := map[string]bool{}
	for _, id := range ids {
		if _, e := strconv.ParseInt(id, 10, 64); e != nil || seen[id] {
			return nil, errInvalid
		}
		seen[id] = true
	}
	return ids, nil
}
func (q *DistributedClient) ready(ctx context.Context, lanes any, g string, p Object) ([]Object, error) {
	list, e := lanesFor(lanes)
	if e != nil || !validName(g) {
		return nil, errInvalid
	}
	shards, _, e := q.poll(p)
	if e != nil {
		return nil, e
	}
	out := []Object{}
	for _, ix := range shards {
		args := params{"lanes": list, "name": g}
		if v, ok := p["scheduled"].(bool); ok {
			args["scheduled"] = v
		}
		if p["eligibleOnly"] == true {
			args["eligibleOnly"] = true
		}
		m, e := q.nodes[ix].call(ctx, "e:ready", args)
		if e == errAssignmentLost {
			continue
		}
		if e != nil {
			return nil, e
		}
		hits, e := m.ToArray()
		if e != nil {
			return nil, e
		}
		for _, item := range hits {
			v, e := item.AsInt64()
			if e != nil {
				return nil, e
			}
			scheduled := v < 0
			if scheduled {
				v = -v
			}
			if v < 1 || v > int64(len(list)) {
				return nil, errReply
			}
			row := Object{"lane": num(list[v-1], 0), "scheduled": scheduled}
			if q.layout != "" {
				row["readShard"] = ix
			}
			out = append(out, row)
		}
	}
	return out, nil
}

// pageRead is a checked page request for one shard.
type pageRead struct {
	group string
	shard int
	limit int
	lanes []string // Scanned lanes. Nil for explicit routes.
	hints []string
	args  params
}

func (q *DistributedClient) pageRead(g string, routes any, limit int, p Object) (*pageRead, error) {
	if !validName(g) || !validCount(limit) {
		return nil, errInvalid
	}
	scan := obj(routes)
	args := params{"groups": []string{g}, "perRoute": limit}
	r := &pageRead{group: g, limit: limit, hints: []string{}, args: args}
	if w := str(p["worker"]); w != "" {
		if !validName(w) {
			return nil, errInvalid
		}
		args["worker"] = w
	}
	if scan != nil {
		var e error
		r.lanes, e = lanesFor(scan["lanes"])
		if e != nil {
			return nil, e
		}
		if r.shard, e = q.pageShard(scan); e != nil {
			return nil, e
		}
		cap := int(num(scan["maxPages"], 8))
		if cap < 1 || cap > 16 {
			return nil, errInvalid
		}
		args["scan"], args["maxPages"], args["limit"] = r.lanes, cap, min(1000, limit*cap)
		if v, ok := scan["scheduled"].(bool); ok {
			args["scheduled"] = v
		}
	} else {
		list := sliceOf[Object](routes)
		if len(list) < 1 || len(list) > 16 || len(list)*limit > 1000 {
			return nil, errInvalid
		}
		for i, route := range list {
			ix, e := q.pageShard(route)
			if e != nil {
				return nil, e
			}
			if i > 0 && ix != r.shard {
				return nil, errInvalid
			}
			r.shard = ix
			mode := "0"
			if route["scheduled"] == true {
				mode = "1"
			}
			hint := mode + decimal(num(route["lane"], 0))
			if slices.Contains(r.hints, hint) {
				return nil, errInvalid
			}
			r.hints = append(r.hints, hint)
		}
		args["limit"] = limit * len(r.hints)
	}
	args["routes"] = r.hints
	return r, nil
}

// A page read covers one shard. Defaulting to the first would hide the others.
func (q *DistributedClient) pageShard(o Object) (int, error) {
	if o["readShard"] == nil && len(q.nodes) > 1 {
		return 0, fmt.Errorf("%w: set readShard to read pages from a sharded queue", errInvalid)
	}
	ix := int(num(o["readShard"], 0))
	if ix < 0 || ix >= len(q.nodes) {
		return 0, errInvalid
	}
	return ix, nil
}

// scanPositions rotates later scans past the last returned route.
type scanPositions struct {
	mu   sync.Mutex
	next map[string]int
}

func (s *scanPositions) start(key string, routes int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n, ok := s.next[key]; ok || len(s.next) < 256 {
		return n
	}
	// Vary the first route when more scans compete than the cache holds.
	return 2 * rand.IntN(routes)
}

func (s *scanPositions) save(key string, cursor int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.next == nil {
		s.next = make(map[string]int)
	}
	if _, ok := s.next[key]; !ok && len(s.next) >= 256 {
		for old := range s.next {
			delete(s.next, old)
			break
		}
	}
	s.next[key] = cursor
}

func (q *DistributedClient) pages(ctx context.Context, r *pageRead) ([]Object, error) {
	ix, args := r.shard, r.args
	if !slices.Contains(q.assigned(), ix) {
		return []Object{}, nil
	}
	args["seed"] = q.seed(ix)
	var key string
	if r.lanes != nil {
		key = fmt.Sprint(ix, args["scheduled"], r.lanes, r.group)
		args["cursor"] = q.scans.start(key, len(r.lanes))
	}
	m, e := q.nodes[ix].call(ctx, "e:pages", args)
	if e == errAssignmentLost {
		return []Object{}, nil
	}
	if e != nil {
		return nil, e
	}
	pages, e := m.ToArray()
	if e != nil {
		return nil, e
	}
	out := make([]Object, len(pages))
	var last int
	for i, row := range pages {
		fields, e := row.ToArray()
		if e != nil || len(fields) != 2 {
			return nil, errReply
		}
		n, e := fields[0].AsInt64()
		if e != nil {
			return nil, e
		}
		mode := n < 0
		if mode {
			n = -n
		}
		if n < 1 {
			return nil, errReply
		}
		var lane int64
		if r.lanes != nil {
			if n > int64(len(r.lanes)) {
				return nil, errReply
			}
			lane = num(r.lanes[n-1], 0)
			// The scheduled half of a lane is still due after its immediate one.
			last = 2 * int(n)
			if !mode && args["scheduled"] == nil {
				last--
			}
		} else {
			if n > int64(len(r.hints)) {
				return nil, errReply
			}
			h := r.hints[n-1]
			mode = h[0] == '1'
			lane = num(h[1:], 0)
		}
		fallback := fields[1].IsInt64()
		blocks := []Object{}
		if !fallback {
			d, e := q.nodes[ix].deliveries(fields[1], r.limit, false, nil)
			if e != nil {
				return nil, e
			}
			blocks = eventBlocks(lane, r.group, d)
		}
		out[i] = Object{"lane": lane, "scheduled": mode, "fallback": fallback, "blocks": blocks, "readShard": ix}
	}
	if last > 0 {
		q.scans.save(key, last)
	}
	return out, nil
}

// A malformed requiredGroups must never silently become an unchecked publish.
func requestedGroups(o Object) ([]string, error) {
	raw, ok := o["requiredGroups"]
	if !ok {
		return nil, nil
	}
	names := sliceOf[string](raw)
	if names == nil {
		if _, typed := raw.([]string); !typed {
			return nil, errInvalid
		}
	}
	return names, validateGroupNames(names)
}

func (q *DistributedClient) blockCall(ctx context.Context, op string, a [8]any) (any, error) {
	lane, g := num(a[0], 0), str(a[1])
	switch op {
	case "publishEvent", "publishEvents":
		one := op == "publishEvent"
		rows := sliceOf[Object](a[1])
		if one {
			rows = []Object{obj(a[1])}
		}
		ttl := num(a[2], 0)
		var groups *publicationGroups
		if opts := obj(a[2]); opts != nil {
			if v, exists := opts["ttlMs"]; exists {
				ttl = num(v, -1)
			}
			names, err := requestedGroups(opts)
			if err != nil {
				return nil, err
			}
			if len(names) > 0 {
				groups = &publicationGroups{all: names}
			}
		}
		events := make([]Event, len(rows))
		for i, row := range rows {
			body, ok := row["payload"].([]byte)
			if !ok {
				return nil, errInvalid
			}
			at, _ := row["scheduledAt"].(time.Time)
			events[i] = Event{ID: str(row["eventId"]), Type: str(row["type"]), Payload: body, ScheduledAt: at}
			if row["fairKey"] != nil || row["cost"] != nil {
				events[i].Fair = &Fair{Key: str(row["fairKey"]), Cost: int(num(row["cost"], 1))}
			}
			names, err := requestedGroups(row)
			if err != nil {
				return nil, err
			}
			if len(names) != 0 {
				if groups == nil {
					groups = &publicationGroups{}
				}
				if groups.byID == nil {
					groups.byID = make(map[string][]string)
				}
				groups.byID[events[i].ID] = names
			}
		}
		if one {
			return q.PublishEventWithRequiredGroups(ctx, lane, events[0], ttl, groups.packed(events))
		}
		return q.publishEvents(ctx, lane, events, ttl, groups)
	case "ackEvent":
		return q.AckEvent(ctx, lane, g, str(a[2]))
	case "failEvent":
		return q.FailEvent(ctx, lane, g, str(a[2]), str(a[3]))
	case "ackEvents":
		return q.AckEvents(ctx, lane, g, sliceOf[string](a[2]))
	case "failEvents":
		return q.FailEvents(ctx, lane, g, sliceOf[string](a[2]), str(a[3]))
	case "releaseEvents":
		return q.ReleaseEvents(ctx, lane, g, sliceOf[string](a[2]))
	case "consumeEvent", "consumeEvents", "consumeEventBlocks":
		limit, opts := int(num(a[2], 1)), obj(a[3])
		if op == "consumeEvent" {
			limit = 1
			opts = obj(a[2])
		}
		if op == "consumeEventBlocks" && opts["fair"] == true {
			return nil, errInvalid
		}
		rows, e := q.consume(ctx, lane, g, limit, opts, nil)
		if e != nil {
			return nil, e
		}
		if op == "consumeEventBlocks" {
			return eventBlocks(lane, g, rows), nil
		}
		if op == "consumeEvent" {
			if len(rows) == 0 {
				return nil, nil
			}
			return deliveryObject(rows[0]), nil
		}
		list := make([]Object, len(rows))
		for i, d := range rows {
			list[i] = deliveryObject(d)
		}
		return list, nil
	case "turnEvent", "turnFanout":
		joint := op == "turnFanout"
		prev, p := a[2], obj(a[3])
		if joint {
			prev, p = a[1], obj(a[2])
		}
		token := str(prev)
		if v, ok := prev.(*string); ok && v != nil {
			token = *v
		}
		return q.turnEvent(ctx, lane, g, strings.ToLower(token), p, joint)
	case "ackEventBlocks", "turnEventBlocks", "ackFanoutBlocks":
		joint := op == "ackFanoutBlocks"
		blocks := sliceOf[Object](a[2])
		if obj(a[4])["fair"] == true {
			return nil, errInvalid
		}
		if joint {
			blocks = sliceOf[Object](a[1])
			g = ""
		}
		n, expected, e := q.settleBlocks(ctx, lane, g, blocks, joint, op == "turnEventBlocks")
		if e != nil || op != "turnEventBlocks" {
			return n, e
		}
		out := Object{"acknowledged": float64(n), "blocks": []Object{}}
		if n == expected {
			rows, e := q.consume(ctx, lane, g, int(num(a[3], 64)), obj(a[4]), nil)
			if e != nil {
				return nil, e
			}
			out["blocks"] = eventBlocks(lane, g, rows)
		}
		return out, nil
	case "readyEventLanes":
		return q.ready(ctx, a[0], g, obj(a[2]))
	case "consumeEventPages":
		read, e := q.pageRead(str(a[0]), a[1], int(num(a[2], 64)), obj(a[3]))
		if e != nil {
			return nil, e
		}
		return q.pages(ctx, read)
	case "ackEventPages", "turnEventPages", "ackReadyFanoutPages", "turnReadyFanoutPages":
		joint := strings.Contains(op, "Fanout")
		prev, group := a[1], str(a[0])
		if joint {
			prev = a[0]
			group = ""
		}
		// Reject the next read before settling the previous pages.
		var read *pageRead
		if op == "turnEventPages" {
			var e error
			if read, e = q.pageRead(group, a[2], int(num(a[3], 64)), obj(a[4])); e != nil {
				return nil, e
			}
		}
		total := 0
		complete := true
		for _, page := range sliceOf[Object](prev) {
			n, want, e := q.settleBlocks(ctx, num(page["lane"], 0), group, sliceOf[Object](page["blocks"]), joint, op == "turnEventPages")
			if e != nil {
				return nil, e
			}
			total += n
			complete = complete && n == want
		}
		if strings.HasPrefix(op, "ack") {
			return total, nil
		}
		out := Object{"acknowledged": float64(total), "pages": []Object{}}
		var e error
		if complete {
			if joint {
				out["pages"], e = q.fanout(ctx, 0, int(num(a[1], 0)), obj(a[2]), true)
			} else {
				out["pages"], e = q.pages(ctx, read)
			}
		}
		return out, e
	case "consumeFanoutBlocks", "consumeReadyFanoutBlocks", "consumeReadyFanoutPages":
		dispatch := op != "consumeFanoutBlocks"
		n := int(num(a[1], 0))
		if dispatch {
			n = int(lane)
		}
		opts := obj(a[2])
		if dispatch {
			opts = obj(a[1])
			if op == "consumeReadyFanoutBlocks" {
				opts = Object{"maxPages": 1, "worker": opts["worker"], "readShard": opts["readShard"]}
			}
		}
		pages, e := q.fanout(ctx, lane, n, opts, dispatch)
		if e != nil {
			return nil, e
		}
		if op == "consumeReadyFanoutPages" {
			return pages, nil
		}
		if len(pages) == 0 {
			return Object{"lane": nil, "scheduled": false, "blocks": []Object{}, "fallback": false}, nil
		}
		return pages[0], nil
	}
	return nil, errInvalid
}
