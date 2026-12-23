package tammar

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

func owner(id string, width int) int {
	if width == 1 {
		return 0
	}
	if width&(width-1) == 0 {
		b := id[len(id)-1]
		n := int(b&15) + 9*int(b>>6)
		if width > 16 {
			b = id[len(id)-2]
			n |= (int(b&15) + 9*int(b>>6)) << 4
		}
		return n & (width - 1)
	}
	s := id[len(id)-8:]
	n := uint32(0)
	for i := 0; i < 8; i++ {
		c := s[i]
		n = n<<4 | (uint32(c&15) + 9*uint32(c>>6))
	}
	return int(n % uint32(width))
}

func routedIDs(count, width, index int) ([]string, error) {
	if !validCount(count) || width < 1 || width > 256 || index < 0 || index >= width {
		return nil, errInvalid
	}
	raw := make([]byte, count*16)
	if _, err := rand.Read(raw); err != nil {
		return nil, err
	}
	ids := make([]string, count)
	for i := range ids {
		d := raw[16*i:]
		d[6] = d[6]&15 | 64
		d[8] = d[8]&63 | 128
		n := int64(be.Uint32(d[12:]))
		n += int64(index) - n%int64(width)
		if n > 0xffffffff {
			n -= int64(width)
		}
		be.PutUint32(d[12:], uint32(n))
		ids[i] = uuid.UUID(d[:16]).String()
	}
	return ids, nil
}

func (q *DistributedClient) PublishEvent(ctx context.Context, lane int64, e Event, ttl int64) (bool, error) {
	if q.batch.maxItems > 1 {
		return q.batch.add(ctx, lane, e, ttl, nil)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	select {
	case <-q.done:
		return false, errClosed
	default:
	}
	if err := q.acquire(1, len(e.Payload)); err != nil {
		return false, err
	}
	defer q.release(1, len(e.Payload))
	if len(e.ID) != 36 {
		return false, errInvalid
	}
	ix := owner(e.ID, len(q.nodes))
	n, err := q.offer(ctx, lane, e, ttl)
	if n < 0 && err == nil {
		n, err = q.nodes[ix].PublishEvents(ctx, lane, []Event{e}, ttl)
	}
	if n > 0 && err == nil && len(q.nodes) > 1 && !e.sized() {
		q.single.remember(lane, ix, !e.ScheduledAt.IsZero())
	}
	return n > 0, err
}

// PublishEventWithRequiredGroups checks each subscription on the destination shard.
// A failed check never rejects another caller's event.
func (q *DistributedClient) PublishEventWithRequiredGroups(ctx context.Context, lane int64, e Event, ttl int64, requiredGroups []string) (bool, error) {
	if len(requiredGroups) == 0 {
		return q.PublishEvent(ctx, lane, e, ttl)
	}
	if q.batch.maxItems > 1 {
		if err := validateGroupNames(requiredGroups); err != nil {
			return false, err
		}
		return q.batch.add(ctx, lane, e, ttl, requiredGroups)
	}
	n, err := q.PublishEventsWithRequiredGroups(ctx, lane, []Event{e}, ttl, requiredGroups)
	return n == 1, err
}

type singleReadHint struct {
	mu               sync.Mutex
	lane             int64
	shard            int
	fair             uint
	preferred        uint8
	ready, scheduled bool
}

func (h *singleReadHint) remember(lane int64, shard int, scheduled bool) {
	h.mu.Lock()
	h.lane, h.shard, h.scheduled, h.ready = lane, shard, scheduled, true
	h.mu.Unlock()
}

func (h *singleReadHint) start(lane int64, scheduled bool, active []int, fallback int) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.ready || h.lane != lane || h.scheduled != scheduled {
		return fallback
	}
	h.ready = false
	// Periodically rotate without the local hint so remote writes receive service.
	h.preferred++
	if h.preferred%8 == 0 {
		i := h.fair % uint(len(active))
		h.fair++
		return int(i)
	}
	if i := slices.Index(active, h.shard); i >= 0 {
		return i
	}
	return fallback
}

func (q *DistributedClient) PublishEvents(ctx context.Context, lane int64, events []Event, ttl int64) (int, error) {
	return q.publishEvents(ctx, lane, events, ttl, nil)
}

// PublishEventsWithRequiredGroups checks every named subscription for every
// event type during shard preflight and again when each shard writes.
func (q *DistributedClient) PublishEventsWithRequiredGroups(ctx context.Context, lane int64, events []Event, ttl int64, requiredGroups []string) (int, error) {
	groups, err := publicationRequirements(requiredGroups)
	if err != nil {
		return 0, err
	}
	return q.publishEvents(ctx, lane, events, ttl, groups)
}

func (q *DistributedClient) publishEvents(ctx context.Context, lane int64, events []Event, ttl int64, groups *publicationGroups) (int, error) {
	if !validCount(len(events)) || ttl < 0 || ttl > maxMS {
		return 0, errInvalid
	}
	select {
	case <-q.done:
		return 0, errClosed
	default:
	}
	size := 0
	for i := range events {
		size += len(events[i].Payload)
	}
	if err := q.acquire(len(events), size); err != nil {
		return 0, err
	}
	defer q.release(len(events), size)
	width := len(q.nodes)
	if width == 1 {
		return q.nodes[0].publish(ctx, lane, events, ttl, nil, nil, groups)
	}
	var ids [1000]int
	shards := make([]int, 0, min(width, len(events)))
	counts := [256]int{}
	for i, e := range events {
		if len(e.ID) != 36 {
			return 0, errInvalid
		}
		ix := owner(e.ID, width)
		ids[i] = ix

		if counts[ix] == 0 {
			shards = append(shards, ix)
		}
		counts[ix]++
	}
	if size > pageBytes {
		return 0, errInvalid
	}
	if len(shards) == 1 {
		return q.nodes[ids[0]].publish(ctx, lane, events, ttl, nil, nil, groups)
	}
	pages := make([][]Event, width)
	ordered := make([]Event, len(events))
	offset := 0
	for _, ix := range shards {
		end := offset + counts[ix]
		pages[ix] = ordered[offset:offset:end]
		offset = end
	}
	for i, ix := range ids[:len(events)] {
		pages[ix] = append(pages[ix], events[i])
	}
	prepared := make([]*publication, len(shards))
	_, err := scatter(len(shards), func(i int) (int, error) {
		ix := shards[i]
		node := q.nodes[ix]
		batch, e := node.preparePublication(pages[ix], ttl)
		if e != nil {
			return 0, e
		}
		n, e := node.checkPrepared(ctx, lane, &batch, ttl, groups)
		if n > 0 && e == nil {
			prepared[i] = &batch
		}
		return n, e
	})
	if err != nil {
		return 0, err
	}
	return scatter(len(shards), func(i int) (int, error) {
		ix := shards[i]
		if prepared[i] == nil {
			return 0, nil
		}
		return q.nodes[ix].publishPrepared(ctx, lane, prepared[i], ttl, nil, groups)
	})
}

func readFields(o ReadOptions) Object {
	p := Object{"scheduled": o.Scheduled, "worker": o.Worker}
	if o.Fair || o.MaxCost != 0 {
		p["fair"], p["maxCost"] = o.Fair, o.MaxCost
	}
	return p
}
func (q *DistributedClient) ConsumeEvent(ctx context.Context, lane int64, g string, o ReadOptions) (*Delivery, error) {
	rows, err := q.ConsumeEvents(ctx, lane, g, 1, o)
	if len(rows) == 0 || err != nil {
		return nil, err
	}
	return &rows[0], nil
}
func (q *DistributedClient) ConsumeEvents(ctx context.Context, lane int64, g string, n int, o ReadOptions) ([]Delivery, error) {
	return q.consume(ctx, lane, g, n, readFields(o), nil)
}
func (q *DistributedClient) ConsumeOnShard(ctx context.Context, lane int64, g string, shard, n int, o ReadOptions) ([]Delivery, error) {
	p := readFields(o)
	p["readShard"] = shard
	return q.consume(ctx, lane, g, n, p, nil)
}
func (q *DistributedClient) poll(p Object) ([]int, int, error) {
	select {
	case <-q.done:
		return nil, 0, errClosed
	default:
	}
	active := q.assigned()
	if p["readShard"] != nil {
		ix := int(num(p["readShard"], -1))
		if ix < 0 || ix >= len(q.nodes) {
			return nil, 0, errInvalid
		}
		if !slices.Contains(active, ix) {
			return nil, 0, nil
		}
		return []int{ix}, 0, nil
	}
	if len(active) < 2 {
		return active, 0, nil
	}
	return active, int(q.cursor.Add(1)-1) % len(active), nil
}
func (q *DistributedClient) seed(ix int) string {
	id := uuid.New()
	if q.layout != "" {
		id[0] = byte(ix)
	}
	return id.String()
}
func (q *DistributedClient) consume(ctx context.Context, lane int64, g string, n int, p Object, clock *int64) ([]Delivery, error) {
	w := str(p["worker"])
	fair, maxCost := p["fair"] == true, int(num(p["maxCost"], 0))
	if !validCount(n) || !validName(g) || w != "" && !validName(w) || !(ReadOptions{Fair: fair, MaxCost: maxCost}).validFair() {
		return nil, errInvalid
	}
	ids, start, err := q.poll(p)
	if err != nil {
		return nil, err
	}
	scheduled := p["scheduled"] == true
	if n == 1 && len(ids) > 1 && q.batch.maxItems <= 1 && p["readShard"] == nil && !fair {
		start = q.single.start(lane, scheduled, ids, start)
	}
	route := decimal(lane)
	read := singleReader(route, g, scheduled)
	var who string
	if fair {
		read = route + "|2|" + g
	} else if n == 1 && clock == nil && q.fast() && len(q.opts.FanoutGroups) == 0 {
		who = read
	}
	for ix := range q.dueShards(ctx, ids, start, read) {
		c := q.nodes[ix]
	retry:
		seed := q.seed(ix)
		var cold any
		if who != "" && c.ordinary.Load() {
			cold = "probe"
		} else if who != "" {
			d, status, e := c.compactRead(ctx, "turn", who, "", seed, w, scheduled)
			if e == errAssignmentLost {
				continue
			}
			if e != nil {
				return nil, e
			}
			if d.Receipt != "" {
				return []Delivery{d}, nil
			}
			if status == 0 {
				continue
			}
			if status == -1 {
				c.ordinary.Store(true)
				cold = true
			}
		}
		a := params{"lane": route, "name": g, "limit": n, "scheduled": scheduled, "decode": true, "seed": seed}
		if cold != nil {
			a["cold"] = cold
		}
		if w != "" {
			a["worker"] = w
		}
		if clock != nil {
			a["leaseClock"] = true
		}
		var cache *partialFrames
		if fair {
			a.fair(maxCost)
		} else {
			cache = c.offerFrame(a, n)
		}
		m, e := c.call(ctx, "e:claim", a)
		if e == errAssignmentLost {
			continue
		}
		if e != nil {
			return nil, e
		}
		if c.compactAgain(m) {
			goto retry
		}
		rows, e := m.ToArray()
		if e != nil {
			return nil, e
		}
		if len(rows) == 0 {
			continue
		}
		if clock != nil {
			*clock, e = rows[len(rows)-1].AsInt64()
			if e != nil {
				return nil, e
			}
			rows = rows[:len(rows)-1]
		}
		return c.decodeRows(rows, n, false, cache)
	}
	return nil, nil
}

func receiptShard(id string, width int) int {
	return int((id[0]&15+9*(id[0]>>6))*16+(id[1]&15)+9*(id[1]>>6)) % width
}

func (q *DistributedClient) settle(ctx context.Context, lane int64, g, op string, ids []string, reason string, turn bool) (int, error) {
	if !validCount(len(ids)) || !validName(g) {
		return 0, errInvalid
	}
	width := len(q.nodes)
	if width == 1 {
		return q.nodes[0].settle(ctx, lane, g, op, ids, reason, turn)
	}
	byID := op == "e:redrive" || op == "e:discard"
	target := func(id string) int {
		if byID {
			return owner(id, width)
		}
		return receiptShard(id, width)
	}
	first := -1
	var parts map[int][]string
	for i, id := range ids {
		if len(id) != 36 {
			return 0, errInvalid
		}
		ix := target(id)
		if first == -1 {
			first = ix
		}
		if parts == nil && ix != first {
			parts = map[int][]string{first: ids[:i:i]}
		}
		if parts != nil {
			parts[ix] = append(parts[ix], id)
		}
	}
	if parts == nil {
		return q.nodes[first].settle(ctx, lane, g, op, ids, reason, turn)
	}
	for _, id := range ids {
		if uuid.Validate(id) != nil {
			return 0, errInvalid
		}
	}
	keys := make([]int, 0, len(parts))
	for k := range parts {
		keys = append(keys, k)
	}
	return scatter(len(keys), func(j int) (int, error) {
		ix := keys[j]
		return q.nodes[ix].settle(ctx, lane, g, op, parts[ix], reason, turn)
	})
}
func (q *DistributedClient) AckEvents(ctx context.Context, lane int64, g string, ids []string) (int, error) {
	return q.settle(ctx, lane, g, "e:ack", ids, "", false)
}
func (q *DistributedClient) FailEvents(ctx context.Context, lane int64, g string, ids []string, reason string) (int, error) {
	return q.settle(ctx, lane, g, "e:fail", ids, reason, false)
}

// ReleaseEvents gives back deliveries that were not processed. They become ready at once and use no attempt.
func (q *DistributedClient) ReleaseEvents(ctx context.Context, lane int64, g string, ids []string) (int, error) {
	return q.settle(ctx, lane, g, "release", ids, "", false)
}
func (q *DistributedClient) AckEvent(ctx context.Context, lane int64, g, id string) (bool, error) {
	n, e := q.AckEvents(ctx, lane, g, []string{id})
	return n == 1, e
}
func (q *DistributedClient) FailEvent(ctx context.Context, lane int64, g, id, r string) (bool, error) {
	n, e := q.FailEvents(ctx, lane, g, []string{id}, r)
	return n == 1, e
}

type publishRoute struct {
	lane, ttl int64
	kind      string
	scheduled bool
	groups    string
}
type channelKey struct {
	publishRoute
	shard int
}
type packet struct {
	events   []Event
	ids      []byte
	groups   []string
	done     chan struct{}
	inserted []bool
	errs     []error // Set when any call failed.
	deadline time.Time
	target   int
	bytes    int
	keys     map[uuid.UUID]bool
}
type publisher struct {
	timer                                               *time.Timer
	adaptive, directIdle                                bool
	target                                              [256]uint16
	legacy, closed                                      bool
	q                                                   *DistributedClient
	mu                                                  sync.Mutex
	maxItems, maxBytes, limit, byteLimit, pending, used int
	queued                                              map[publishRoute]int
	wait                                                time.Duration
	windows                                             map[channelKey]*packet
	drained                                             chan struct{}
}

func (p *publisher) init(q *DistributedClient, opt any) error {
	if opt == false {
		return nil
	}
	cfg := obj(opt)
	p.q = q
	p.directIdle = opt == nil && p == &q.batch && len(q.opts.FanoutGroups) == 0
	p.windows = make(map[channelKey]*packet)
	p.maxItems = int(num(cfg["maxItems"], 64))
	p.adaptive = cfg["adaptive"] == true || (cfg["adaptive"] == nil && cfg["maxItems"] == nil)
	if p.adaptive && len(q.opts.FanoutGroups) > 0 && len(q.opts.Shards) > 1 && cfg["maxItems"] == nil {
		p.maxItems = 512
	}

	p.maxBytes = int(num(cfg["maxBytes"], 1048576))
	p.wait = time.Duration(num(cfg["maxWaitMs"], 2)) * time.Millisecond
	p.limit = int(num(cfg["maxPending"], int64(q.maxPending)))
	p.byteLimit = int(num(cfg["maxPendingBytes"], int64(q.maxPendingBytes)))
	if !validCount(p.maxItems) || p.maxBytes <= 0 || p.wait < time.Millisecond || p.wait > 2147483647*time.Millisecond || p.limit < 1 || p.byteLimit < 1 {
		return errInvalid
	}
	p.maxBytes = min(p.maxBytes, pageBytes)
	return nil
}
func (p *publisher) add(ctx context.Context, lane int64, e Event, ttl int64, groups []string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	id, err := uuid.Parse(e.ID)
	if len(e.ID) != 36 || err != nil || ttl < 0 || ttl > maxMS || len(e.Payload) > p.q.nodes[0].bodyLimit() || !validEventType(e.Type) || !validSchedule(e.ScheduledAt) || !e.Fair.valid() {
		return false, errInvalid
	}
	k := channelKey{publishRoute{lane, ttl, e.Type, !e.ScheduledAt.IsZero(), strings.Join(groups, "\x00")}, owner(e.ID, len(p.q.nodes))}
	if e.sized() {
		// Events with a key or size never share a frame, so their types and schedules can mix.
		k.kind, k.scheduled = "", false
	}
	p.mu.Lock()
	select {
	case <-p.q.done:
		p.mu.Unlock()
		return false, errClosed
	default:
	}
	if p.closed {
		p.mu.Unlock()
		return false, errClosed
	}
	// The writer, not the caller, returns this capacity in finish.
	if err := p.q.acquire(1, len(e.Payload)); err != nil {
		p.mu.Unlock()
		return false, err
	}
	if p.pending >= p.limit || p.used+len(e.Payload) > p.byteLimit {
		p.q.release(1, len(e.Payload))
		p.mu.Unlock()
		return false, errors.New("tammar: publication backlog full")
	}
	if p.pending == 0 {
		p.drained = make(chan struct{})
		if p.legacy {
			p.q.buffers.Store(p, true)
		}
	}
	p.pending++
	p.used += len(e.Payload)
	// A serial producer cannot fill its own window. Keep the request counted
	// until it returns so concurrent calls still batch, and Flush waits for it.
	direct := p.directIdle && p.pending == 1
	if direct && ctx.Done() == nil {
		p.mu.Unlock()
		n, err := p.q.nodes[k.shard].PublishEventsWithRequiredGroups(ctx, lane, []Event{e}, ttl, groups)
		p.finish(1, len(e.Payload), nil)
		return n == 1, err
	}
	if ctx.Done() != nil {
		// The write can outlive this call, which returns the payload to the caller.
		e.Payload = bytes.Clone(e.Payload)
	}
	if direct {
		p.mu.Unlock()
		b := &packet{events: []Event{e}, groups: slices.Clone(groups), done: make(chan struct{}), bytes: len(e.Payload)}
		go p.write(k, b)
		return b.wait(ctx, 0)
	}
	b := p.windows[k]
	if b != nil && (b.bytes+len(e.Payload) > p.maxBytes || b.keys[id]) {
		p.drain(k, b)
		b = nil
	}
	if b == nil {
		target := p.maxItems
		if p.adaptive {
			target = min(64, target)
			if p.target[k.shard] != 0 {
				target = min(p.maxItems, int(p.target[k.shard]))
			}
		}
		size := min(target, 64)
		if p.adaptive || p.legacy {
			size = min(size, 16)
		}
		b = &packet{
			events: make([]Event, 0, size), done: make(chan struct{}),
			groups: slices.Clone(groups), keys: make(map[uuid.UUID]bool, size), deadline: time.Now().Add(p.wait), target: target,
		}
		if !p.legacy {
			b.ids = make([]byte, 0, size*16)
		}
		p.windows[k] = b
		if p.timer == nil {
			p.timer = time.AfterFunc(p.wait, p.expire)
		}
	}
	b.keys[id] = true
	if !p.legacy {
		b.ids = append(b.ids, id[:]...)
	}
	index := len(b.events)
	b.events = append(b.events, e)
	b.bytes += len(e.Payload)
	if p.queued == nil && !p.legacy && !p.adaptive && len(p.q.nodes) > 1 {
		p.queued = make(map[publishRoute]int)
	}
	if p.queued != nil {
		p.queued[k.publishRoute]++
	}
	if len(b.events) == b.target || b.bytes >= p.maxBytes {
		p.drain(k, b)
	}
	// A full window can dispatch even when its events span several shards.
	if p.queued[k.publishRoute] >= p.maxItems {
		for shard := range p.q.nodes {
			key := channelKey{k.publishRoute, shard}
			if batch := p.windows[key]; batch != nil {
				p.drain(key, batch)
			}
		}
	}
	p.mu.Unlock()
	return b.wait(ctx, index)
}

func (b *packet) wait(ctx context.Context, index int) (bool, error) {
	select {
	case <-b.done:
	case <-ctx.Done():
		select {
		case <-b.done:
		default:
			return false, fmt.Errorf("%w: %w", ErrUnknownOutcome, ctx.Err())
		}
	}
	if b.errs != nil {
		return b.inserted[index], b.errs[index]
	}
	return b.inserted[index], nil
}

func (p *publisher) drain(k channelKey, b *packet) {
	p.seal(k, b)
	go p.write(k, b)
}

func (p *publisher) seal(k channelKey, b *packet) {
	delete(p.windows, k)
	if p.queued != nil {
		route := k.publishRoute
		left := p.queued[route] - len(b.events)
		if left == 0 {
			delete(p.queued, route)
		} else {
			p.queued[route] = left
		}
	}
	b.keys = nil
	if p.adaptive && len(b.events) >= b.target {
		p.target[k.shard] = uint16(min(p.maxItems, 2*b.target))
	}
}

type window struct {
	key channelKey
	*packet
}

// release sends the windows. A lone event keeps its own record. Lifetimes, types, due times
// and requirements may differ within a command, so events that found no company still share
// round trips.
func (p *publisher) release(windows []window) {
	type target struct {
		lane  int64
		shard int
	}
	lone := map[target][]window{}
	for _, w := range windows {
		if len(w.events) > 1 || p.legacy || p.q.nodes[0].fanout() {
			p.drain(w.key, w.packet)
			continue
		}
		p.seal(w.key, w.packet)
		to := target{w.key.lane, w.key.shard}
		lone[to] = append(lone[to], w)
	}
	for _, peers := range lone {
		for len(peers) > 0 {
			n, size := 1, peers[0].bytes
			for n < min(len(peers), p.maxItems) && size+peers[n].bytes <= p.maxBytes {
				size += peers[n].bytes
				n++
			}
			go p.writeTogether(peers[:n])
			peers = peers[n:]
		}
	}
}

// writeTogether skips the batch checks. add validated each event and release bounds the size.
func (p *publisher) writeTogether(peers []window) {
	if len(peers) > 1 {
		batch := &publication{}
		for _, w := range peers {
			batch.events = append(batch.events, w.events[0])
			batch.each = append(batch.each, terms{w.key.ttl, w.groups})
		}
		mask, key := make([]bool, len(peers)), peers[0].key
		_, err := p.q.nodes[key.shard].publishItems(context.Background(), decimal(key.lane), batch, false, false, mask, nil)
		if !refused(err) {
			for i, w := range peers {
				w.inserted = mask[i : i+1]
				if err != nil {
					w.errs = []error{err}
				}
				p.finish(1, w.bytes, w.done)
			}
			return
		}
	}
	// Nothing was written. Each call gets its own result.
	for _, w := range peers {
		go p.write(w.key, w.packet)
	}
}

func (p *publisher) write(k channelKey, b *packet) {
	count := len(b.events)
	b.inserted = make([]bool, count)
	b.errs = p.attempt(k, b.events, b.ids, b.groups, b.inserted)
	b.events, b.ids = nil, nil
	p.finish(count, b.bytes, b.done)
}

// attempt returns an error for each call, or nil if all succeeded. The store refuses a
// conflict before writing, so halve the events until only that call fails.
func (p *publisher) attempt(k channelKey, events []Event, ids []byte, groups []string, mask []bool) []error {
	n := len(events)
	err := p.send(k, events, ids, groups, mask)
	if err == nil {
		return nil
	}
	errs := make([]error, n)
	if n == 1 || !refused(err) {
		for i := range errs {
			errs[i] = err
		}
		return errs
	}
	var wait sync.WaitGroup
	for _, r := range [][2]int{{0, n / 2}, {n / 2, n}} {
		from, to := r[0], r[1]
		var part []byte
		if ids != nil {
			part = ids[16*from : 16*to]
		}
		wait.Add(1)
		go func() {
			defer wait.Done()
			copy(errs[from:to], p.attempt(k, events[from:to], part, groups, mask[from:to]))
		}()
	}
	wait.Wait()
	return errs
}

func (p *publisher) send(k channelKey, events []Event, ids []byte, groups []string, mask []bool) error {
	if !p.legacy {
		var required *publicationGroups
		if len(groups) != 0 {
			required = &publicationGroups{all: groups}
		}
		_, err := p.q.nodes[k.shard].publish(context.Background(), k.lane, events, k.ttl, mask, ids, required)
		return err
	}
	names := make([]string, len(events))
	payloads := make([][]byte, len(events))
	for i, e := range events {
		names[i], payloads[i] = e.ID, e.Payload
	}
	var at any
	if k.scheduled {
		at = events[0].ScheduledAt
	}
	_, err := p.q.legacyWrite(context.Background(), k.lane, "u", names, payloads, at, k.ttl, mask)
	return err
}

func (p *publisher) finish(count, size int, done chan struct{}) {
	p.q.release(count, size)
	p.mu.Lock()
	p.pending -= count
	p.used -= size
	if done != nil {
		close(done)
	}
	if p.pending == 0 {
		if p.legacy {
			p.q.buffers.Delete(p)
		}
		close(p.drained)
	}
	p.mu.Unlock()
}

func (p *publisher) flush(ctx context.Context) error {
	p.mu.Lock()
	var ready []window
	for k, b := range p.windows {
		ready = append(ready, window{k, b})
	}
	p.release(ready)
	d := p.drained
	p.mu.Unlock()
	if d != nil {
		select {
		case <-d:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// A single timer services all open windows of this publisher.
func (p *publisher) expire() {
	p.mu.Lock()
	defer p.mu.Unlock()
	// Windows opened within a millisecond close together.
	now := time.Now().Add(time.Millisecond)
	var first time.Time
	var ready []window
	for k, b := range p.windows {
		if b.deadline.After(now) {
			if first.IsZero() || b.deadline.Before(first) {
				first = b.deadline
			}
			continue
		}
		if p.adaptive {
			target := 16 * ((len(b.events) + 15) / 16)
			if len(p.q.opts.FanoutGroups) > 0 {
				target = 64 * ((len(b.events) + 47) / 48)
			}
			p.target[k.shard] = uint16(min(p.maxItems, target))
		}
		ready = append(ready, window{k, b})
	}
	p.release(ready)
	if first.IsZero() {
		p.timer = nil
	} else {
		p.timer.Reset(time.Until(first))
	}
}
