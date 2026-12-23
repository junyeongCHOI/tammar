package tammar

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/valkey-io/valkey-go"
)

const maxMS = 49999999999999

func validEventType(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' {
			continue
		}
		if c != '.' || i == 0 || i == len(s)-1 || s[i-1] == '.' {
			return false
		}
	}
	return true
}

type Event struct {
	ID, Type    string
	Payload     []byte
	ScheduledAt time.Time // Zero means immediate.
	Fair        *Fair     // Key and size. nil means no key and cost 1.
}

// Fair names the customer that an event belongs to and the size charged to it and to rate limits.
type Fair struct {
	Key  string // 1..128 bytes of UTF-8. Only fair reads return events with a key. Empty with a Cost sets just the size.
	Cost int    // 1..1000000. Zero means 1.
}

func (f *Fair) valid() bool {
	return f == nil || (validName(f.Key) || f.Key == "" && f.Cost > 0) && f.Cost >= 0 && f.Cost <= 1000000
}

// sized reports that the event needs a record of its own.
func (e *Event) sized() bool { return e.Fair != nil && (e.Fair.Key != "" || e.Fair.Cost > 1) }

// kind is the stored type. It carries the key and cost. Event types cannot contain #.
func (e *Event) kind() string {
	if !e.sized() {
		return e.Type
	}
	return e.Type + "#" + strconv.Itoa(max(1, e.Fair.Cost)) + "#" + e.Fair.Key
}

func (e *Event) splitFair() {
	kind, rest, keyed := strings.Cut(e.Type, "#")
	if !keyed {
		return
	}
	cost, key, _ := strings.Cut(rest, "#")
	n, _ := strconv.Atoi(cost)
	e.Type, e.Fair = kind, &Fair{key, n}
}

func validSchedule(t time.Time) bool {
	return t.IsZero() || t.UnixMilli() >= -maxMS && t.UnixMilli() <= maxMS
}

func stamp(t time.Time) any {
	if t.IsZero() {
		return false
	}
	return t.UnixMilli()
}

func signatures(lane string, events []Event) []byte {
	return appendSignatures(make([]byte, 0, len(events)*sha256.Size), lane, events)
}

// Fields are joined by |, so a | in a fair key becomes a control character, which no key can contain.
func signedKind(kind string) string { return strings.ReplaceAll(kind, "|", "\x1f") }

func appendSignatures(digests []byte, lane string, events []Event) []byte {
	h := sha256.New()
	var prefix [192]byte
	for i := range events {
		e := &events[i]
		head := append(prefix[:0], lane...)
		head = append(head, '|')
		head = append(head, signedKind(e.kind())...)
		head = append(head, '|')
		if e.ScheduledAt.IsZero() {
			head = append(head, "false"...)
		} else {
			head = strconv.AppendInt(head, e.ScheduledAt.UnixMilli(), 10)
		}
		h.Reset()
		h.Write(append(head, '|'))
		h.Write(e.Payload)
		digests = h.Sum(digests)
	}
	return digests
}

// PublishEvent reports whether the event was newly inserted.
func (q *Client) PublishEvent(ctx context.Context, lane int64, event Event, ttlMS int64) (bool, error) {
	n, err := q.PublishEvents(ctx, lane, []Event{event}, ttlMS)
	return n == 1, err
}

// PublishEventWithRequiredGroups checks that every named group subscribes to the event type.
func (q *Client) PublishEventWithRequiredGroups(ctx context.Context, lane int64, event Event, ttlMS int64, requiredGroups []string) (bool, error) {
	n, err := q.PublishEventsWithRequiredGroups(ctx, lane, []Event{event}, ttlMS, requiredGroups)
	return n == 1, err
}

// PublishEventsWithRequiredGroups requires every named group to match every event.
// Other matching groups also receive the events. Empty requirements disable the check.
func (q *Client) PublishEventsWithRequiredGroups(ctx context.Context, lane int64, events []Event, ttlMS int64, requiredGroups []string) (int, error) {
	groups, err := publicationRequirements(requiredGroups)
	if err != nil {
		return 0, err
	}
	return q.publish(ctx, lane, events, ttlMS, nil, nil, groups)
}

// Keep publication-only requirements out of Event, which is embedded in every
// Delivery. Invoke can supply extra per-event names that follow IDs across shards.
type publicationGroups struct {
	all  []string
	byID map[string][]string
}

func publicationRequirements(names []string) (*publicationGroups, error) {
	if len(names) == 0 {
		return nil, nil
	}
	if err := validateGroupNames(names); err != nil {
		return nil, err
	}
	return &publicationGroups{all: names}, nil
}

func validateGroupNames(names []string) error {
	for _, name := range names {
		if !validName(name) {
			return errInvalid
		}
	}
	return nil
}

// Packed events on one shard share a type and therefore the same subscribers.
func (g *publicationGroups) packed(events []Event) []string {
	if g == nil {
		return nil
	}
	if g.byID == nil {
		return g.all
	}
	names := slices.Clone(g.all)
	for i := range events {
		names = append(names, g.byID[events[i].ID]...)
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// PublishEvents returns the number of new events. A positive TTL starts at delivery eligibility.
func (q *Client) PublishEvents(ctx context.Context, lane int64, events []Event, ttlMS int64) (int, error) {
	return q.publish(ctx, lane, events, ttlMS, nil, nil, nil)
}
func (q *Client) publish(ctx context.Context, lane int64, events []Event, ttlMS int64, mask []bool, ids []byte, groups *publicationGroups) (int, error) {
	batch, err := q.prepareWithIDs(events, ttlMS, ids)
	if err != nil {
		return 0, err
	}
	return q.publishPrepared(ctx, lane, &batch, ttlMS, mask, groups)
}

// The validation and write phases share the same ordered events and UUID vector.
type publication struct {
	events      []Event
	ids         []byte
	order       []row // Set when the events left their input order.
	pack, mixed bool
	customers   [][]int // Positions of each customer's events, if they can share frames.
	types       int     // Known when packed.
	digests     []byte
	fresh       []bool // Set by a check that found both new and known events.
	each        []terms
}

// terms are the lifetime and requirements of a single event that only shares a command.
type terms struct {
	ttl    int64
	groups []string
}

type row struct {
	kind, index int
	at          int64
}

// maxRoutes is the number of types that one packed write accepts.
const maxRoutes = 32

// due sorts immediate events before every scheduled one.
func (e *Event) due() int64 {
	if e.ScheduledAt.IsZero() {
		return math.MinInt64
	}
	return e.ScheduledAt.UnixMilli()
}

// arranged reports whether events of one type can keep their input order.
func (b *publication) arranged() bool {
	scheduled, sorted, last := 0, true, int64(math.MinInt64)
	for i := range b.events {
		e := &b.events[i]
		if e.Type != b.events[0].Type {
			return false
		}
		if !b.mixed {
			continue
		}
		at := e.due()
		if at != math.MinInt64 {
			scheduled++
		} else if scheduled > 0 {
			return false
		}
		sorted = sorted && at >= last
		last = at
	}
	return sorted || scheduled <= 64
}

// arrange groups events by type, immediate ones first, and otherwise keeps input order.
// Scheduled events that need several frames follow due time, so each frame holds
// neighbors in time.
func (b *publication) arrange(always bool) {
	if b.arranged() {
		b.types = 1
		return
	}
	n := len(b.events)
	kinds := map[string]int{}
	var counts [][2]int // Immediate and scheduled events of each type.
	rows := make([]row, n)
	for i := range b.events {
		e := &b.events[i]
		kind, ok := kinds[e.Type]
		if !ok {
			kind = len(counts)
			kinds[e.Type] = kind
			counts = append(counts, [2]int{})
		}
		rows[i] = row{kind, i, e.due()}
		if e.ScheduledAt.IsZero() {
			counts[kind][0]++
		} else {
			counts[kind][1]++
		}
	}
	b.types = len(counts)
	frames := 0
	for _, c := range counts {
		frames += (c[0]+63)/64 + (c[1]+63)/64
	}
	// A frame of one event costs more than its own record.
	if b.types > maxRoutes || b.types > 1 && n < 2*frames && !always {
		b.pack = false
		return
	}
	for i, r := range rows {
		if r.at != math.MinInt64 && counts[r.kind][1] <= 64 {
			rows[i].at = 0
		}
	}
	order := func(x, y row) int {
		if x.kind != y.kind {
			return x.kind - y.kind
		}
		if x.at != y.at {
			return cmp.Compare(x.at, y.at)
		}
		return x.index - y.index
	}
	if slices.IsSortedFunc(rows, order) {
		return
	}
	slices.SortFunc(rows, order)
	events, ids := make([]Event, n), make([]byte, 0, n*16)
	for i, r := range rows {
		events[i] = b.events[r.index]
		ids = append(ids, b.ids[16*r.index:16*r.index+16]...)
	}
	b.events, b.ids, b.order = events, ids, rows
}

// remaining selects the new events of a partly known batch and their positions in it.
func (q *Client) remaining(b *publication) (*publication, []int) {
	part := &publication{mixed: b.mixed}
	var positions []int
	for i, added := range b.fresh {
		if added {
			part.events = append(part.events, b.events[i])
			part.ids = append(part.ids, b.ids[16*i:16*i+16]...)
			positions = append(positions, i)
		}
	}
	part.pack = b.pack && (len(positions) > 1 || q.fanout())
	if part.pack {
		part.arrange(q.fanout())
	}
	if b.customers != nil {
		part.customers = byCustomer(part.events)
	}
	return part, positions
}

func (q *Client) fanout() bool {
	return q.distributed != nil && len(q.distributed.opts.FanoutGroups) > 0
}

func (b *publication) sign(route string) []byte {
	if b.digests == nil {
		b.digests = signatures(route, b.events)
	}
	return b.digests
}

// report fills the caller's mask, which follows the input order.
func (b *publication) report(mask []bool, i int, added bool) {
	if mask == nil {
		return
	}
	if b.order != nil {
		i = b.order[i].index
	}
	mask[i] = added
}

func (q *Client) preparePublication(events []Event, ttlMS int64) (publication, error) {
	return q.prepareWithIDs(events, ttlMS, nil)
}

// An auto window has already parsed each UUID and split at duplicates.
func (q *Client) prepareWithIDs(events []Event, ttlMS int64, ids []byte) (publication, error) {
	n := len(events)
	if !validCount(n) || ttlMS < 0 || ttlMS > maxMS {
		return publication{}, errors.New("tammar: invalid count or TTL")
	}
	// Store one-based positions; compare all 128 bits on a collision.
	var seen [2048]uint16
	total := 0
	pack, mixed, fair := n >= 2 || q.fanout(), false, n >= 2
	if q.distributed != nil {
		x := q.distributed.opts.Extra["compression"]
		if x == false || x == "decode" || x == true || obj(x)["mode"] == "individual" {
			pack, fair = false, false
		}
		fair = fair && q.distributed.opts.Extra["strictFair"] != true
	}
	parsed := ids != nil
	if parsed && len(ids) != n*16 {
		return publication{}, errInvalid
	}
	if !parsed && (n > 1 || pack) {
		ids = make([]byte, n*16)
	}
	first := &events[0]
	bodyLimit := q.bodyLimit()
	for i := range events {
		e := &events[i]
		if !parsed {
			id, err := uuid.Parse(e.ID)
			if err != nil || len(e.ID) != 36 {
				return publication{}, errors.New("tammar: expected UUID")
			}
			if n > 1 {
				key := int(be.Uint16(id[:])^be.Uint16(id[14:])) & 2047
				for seen[key] != 0 {
					k := 16 * (int(seen[key]) - 1)
					if uuid.UUID(ids[k:k+16]) == id {
						return publication{}, errors.New("tammar: repeated ID in batch")
					}
					key = (key + 1) & 2047
				}
				seen[key] = uint16(i + 1)
			}
			if ids != nil {
				copy(ids[16*i:], id[:])
			}
		}
		total += len(e.Payload)
		if len(e.Payload) > bodyLimit || total > pageBytes {
			return publication{}, errors.New("tammar: payload limit exceeded")
		}
		if (i == 0 || e.Type != first.Type) && !validEventType(e.Type) {
			return publication{}, errors.New("tammar: invalid event type")
		}
		if !e.Fair.valid() {
			return publication{}, errors.New("tammar: invalid fair key or cost")
		}
		if e.sized() {
			pack = false
		}
		fair = fair && e.Fair != nil && e.Fair.Key != "" && len(e.Payload) <= maxBytes-24
		if !validSchedule(e.ScheduledAt) {
			return publication{}, errors.New("tammar: invalid scheduled time")
		}
		mixed = mixed || first.ScheduledAt.UnixMilli() != e.ScheduledAt.UnixMilli()
		pack = pack && len(e.Payload) <= maxBytes-24
	}
	batch := publication{events: events, ids: ids, pack: pack, mixed: mixed}
	if pack {
		batch.arrange(q.fanout())
	}
	if fair {
		batch.customers = byCustomer(events)
	}
	return batch, nil
}

func publicationTTL(ms int64) any {
	if ms > 0 {
		return ms
	}
	return false
}

// checkPrepared counts the new events without writing. Cross-slot preflight sends only
// UUIDs. Retry conflicts use full signatures.
func (q *Client) checkPrepared(ctx context.Context, lane int64, batch *publication, ttlMS int64, groups *publicationGroups) (int, error) {
	events, n := batch.events, len(batch.events)
	route := decimal(lane)
	if batch.pack {
		p := params{"lane": route, "vector": n, "unique": true, "validateOnly": true}
		var routes [][]any
		for i := 0; i < n; {
			end := typeEnd(events, i)
			required := groups.packed(events[i:end])
			if batch.types > 1 {
				routes = append(routes, []any{route, events[i].Type, false, 0, 0})
				if len(required) != 0 {
					routes[len(routes)-1] = append(routes[len(routes)-1], required)
				}
			} else {
				p["kind"] = events[i].Type
				if len(required) != 0 {
					p["requiredGroups"] = required
				}
			}
			i = end
		}
		if routes != nil {
			p["routes"] = routes
		}
		m, err := q.call(ctx, "e:pack", p, valkey.BinaryString(batch.ids))
		if err != nil {
			return 0, err
		}
		if m.IsInt64() {
			status, _ := m.AsInt64()
			if status == 1 {
				return n, nil
			}
		}
	}
	if batch.customers != nil {
		if accepted, err := q.publishFair(ctx, route, batch, nil, groups, true); err != nil || accepted == n {
			return accepted, err
		}
	}
	return q.publishItems(ctx, route, batch, publicationTTL(ttlMS), true, nil, groups)
}

func (q *Client) publishPrepared(ctx context.Context, lane int64, batch *publication, ttlMS int64, mask []bool, groups *publicationGroups) (int, error) {
	n, route, ttl := len(batch.events), decimal(lane), publicationTTL(ttlMS)
	if (batch.pack || batch.customers != nil) && batch.fresh == nil {
		var accepted int
		var err error
		if batch.pack {
			accepted, err = q.publishPacked(ctx, route, batch, ttl, groups)
		} else {
			accepted, err = q.publishFair(ctx, route, batch, ttl, groups, false)
		}
		if err == nil && accepted == n {
			for i := range n {
				batch.report(mask, i, true)
			}
		}
		if err != nil || accepted >= 0 {
			return accepted, err
		}
		if n > 1 && (batch.pack || batch.customers != nil) {
			if accepted, err = q.publishItems(ctx, route, batch, ttl, true, nil, groups); err != nil || accepted == 0 {
				return 0, err
			}
		}
	}
	if batch.fresh == nil {
		return q.publishItems(ctx, route, batch, ttl, false, mask, groups)
	}
	// A replay mixed with new events would store each new one separately. Pack only those.
	part, positions := q.remaining(batch)
	added := make([]bool, len(positions))
	count, err := q.publishPrepared(ctx, lane, part, ttlMS, added, groups)
	for i, at := range positions {
		batch.report(mask, at, added[i])
	}
	return count, err
}

// publishItems writes a record for each event. A check sends no bodies and writes nothing.
func (q *Client) publishItems(ctx context.Context, route string, batch *publication, ttl any, checking bool, mask []bool, groups *publicationGroups) (int, error) {
	events, n := batch.events, len(batch.events)
	var single [sha256.Size]byte
	var raw []byte
	if n == 1 && batch.digests == nil {
		raw = appendSignatures(single[:0], route, events)
	} else {
		raw = batch.sign(route)
	}
	items := make([][]any, n)
	// Signatures are immutable and only used for this publication's metadata.
	width := base64.RawURLEncoding.EncodedLen(sha256.Size)
	encoded := make([]byte, n*width)
	p := params{"lane": route, "items": items, "ttl": ttl}
	var bodies []string
	if !checking {
		bodies = make([]string, n)
	}
	for i := range events {
		e := &events[i]
		slot := encoded[i*width : (i+1)*width]
		base64.RawURLEncoding.Encode(slot, raw[i*sha256.Size:(i+1)*sha256.Size])
		sig := valkey.BinaryString(slot)
		var wire []byte
		if !checking {
			wire = q.envelope(e.Payload, nil)
		}
		items[i] = []any{strings.ToLower(e.ID), sig, e.kind(), stamp(e.ScheduledAt), i + 1, false, wire != nil}
		if e.sized() {
			p["fair"] = true
		}
		if checking {
			continue
		}
		if wire != nil {
			bodies[i] = valkey.BinaryString(wire)
		} else {
			bodies[i] = string(e.Payload)
		}
	}
	for i, own := range batch.each {
		// Slot 8 is reserved for the verified frame ID on replay.
		items[i] = append(items[i], false, false, publicationTTL(own.ttl))
		if len(own.groups) != 0 {
			items[i][8] = own.groups
		}
	}
	if groups != nil {
		if len(groups.all) != 0 {
			p["requiredGroups"] = groups.all
		}
		if groups.byID != nil {
			for i := range events {
				if names := groups.byID[events[i].ID]; len(names) != 0 {
					// Slot 8 is reserved for the verified frame ID on replay.
					items[i] = append(items[i], false, names)
				}
			}
		}
	}
	if checking {
		p["validateOnly"] = true
	}
	for round := 0; round <= n; round++ {
		m, err := q.call(ctx, "e:publish", p, bodies...)
		if err != nil {
			return 0, err
		}
		rows, err := m.ToArray()
		if err != nil || len(rows) == 0 {
			return 0, errReply
		}
		if flag, _ := rows[0].AsInt64(); flag == -2 && len(rows) >= 2 {
			if err := verifyReplay(rows[1], events, items); err != nil {
				return 0, err
			}
			if len(rows) == 3 {
				if added, err := rows[2].AsInt64(); err == nil && added == 0 {
					return 0, nil
				}
			}
			continue
		}
		if len(rows) != n {
			return 0, errReply
		}
		count := 0
		var fresh []bool
		if checking {
			fresh = make([]bool, n)
		}
		for i := range rows {
			a, err := rows[i].AsInt64()
			if err != nil || a < 0 || a > 1 {
				return 0, errReply
			}
			count += int(a)
			if checking {
				fresh[i] = a == 1
			} else {
				batch.report(mask, i, a == 1)
			}
		}
		if checking && count > 0 && count < n {
			batch.fresh = fresh
		}
		return count, nil
	}
	return 0, errors.New("tammar: event IDs changed during verification")
}

// typeEnd returns the end of the arranged events that share the type of events[i].
func typeEnd(events []Event, i int) int {
	kind := events[i].Type
	for i < len(events) && events[i].Type == kind {
		i++
	}
	return i
}

// A negative result asks the caller to verify individual signatures and replayed frames.
func (q *Client) publishPacked(ctx context.Context, lane string, batch *publication, ttl any, groups *publicationGroups) (int, error) {
	events, n := batch.events, len(batch.events)
	frames := make([][2]any, 0, n/64+2*batch.types)
	args := make([]string, 1, 3+cap(frames))
	args[0] = valkey.BinaryString(batch.ids)
	p := params{"lane": lane, "ttl": ttl, "vector": n, "unique": true}
	// Each type of a mixed batch is a route of one command, so a shard still accepts all or nothing.
	var routes [][]any
	for i := 0; i < n; {
		first, start, end := i, len(frames), typeEnd(events, i)
		scheduled, immediateEnd := first, start
		for scheduled < end && events[scheduled].ScheduledAt.IsZero() {
			scheduled++
		}
		for i < end {
			left := end - i
			if i < scheduled {
				left = scheduled - i
			}
			size := min(left, 64)
			if left == 65 {
				size = 63
			}
			wire, count := q.encodeFrame(events[i : i+size])
			if wire == nil {
				return -1, nil
			}
			frames = append(frames, [2]any{uuid.NewString(), count})
			args = append(args, valkey.BinaryString(wire))
			i += count
			if i == scheduled && i < end {
				immediateEnd = len(frames)
			}
		}
		required, at := groups.packed(events[first:end]), stamp(events[first].ScheduledAt)
		if batch.types > 1 {
			route := []any{lane, events[first].Type, at, immediateEnd, len(frames)}
			if len(required) != 0 {
				route = append(route, required)
			}
			routes = append(routes, route)
			continue
		}
		p["kind"], p["at"] = events[first].Type, at
		if immediateEnd > 0 {
			p["immediateFrames"] = immediateEnd
		}
		if len(required) != 0 {
			p["requiredGroups"] = required
		}
	}
	p["frames"] = frames
	if routes != nil {
		p["routes"] = routes
	}
	if q.distributed != nil && q.distributed.opts.Extra["fanoutCoalesceMs"] != nil {
		p["coalesce"] = q.distributed.opts.Extra["fanoutCoalesceMs"]
	}
	if q.grace > 0 {
		p["digestVector"] = true
		args = append(args, valkey.BinaryString(batch.sign(lane)))
	}
	if batch.mixed {
		if schedule := compactTimes(events, frames, p); schedule != nil {
			args = append(args, valkey.BinaryString(schedule))
		}
	}
	m, err := q.call(ctx, "e:pack", p, args...)
	if err != nil {
		return 0, err
	}
	if m.IsArray() {
		return -1, nil
	}
	status, err := m.AsInt64()
	if err == nil {
		switch status {
		case 1:
			return n, nil
		case 2:
			return 0, nil
		case 0:
			return -1, nil
		}
	}
	return 0, errReply
}

// byCustomer groups events of one key, type and due time. It returns nil if no two events can share a frame.
func byCustomer(events []Event) [][]int {
	type customer struct {
		kind, key string
		at        int64
	}
	found := make(map[customer]int)
	var groups [][]int
	for i := range events {
		e := &events[i]
		c := customer{e.Type, e.Fair.Key, e.due()}
		g, ok := found[c]
		if !ok {
			g = len(groups)
			found[c] = g
			groups = append(groups, nil)
		}
		groups[g] = append(groups[g], i)
	}
	if len(groups) == len(events) {
		return nil
	}
	return groups
}

// publishFair gives each customer's events frames of their own. A frame takes its turn as a whole.
// A negative result asks for individual handling.
func (q *Client) publishFair(ctx context.Context, lane string, batch *publication, ttl any, groups *publicationGroups, checking bool) (int, error) {
	n := len(batch.events)
	p := params{"lane": lane, "vector": n, "unique": true}
	entry := func(events []Event, cost any) []any {
		var names any = false
		if required := groups.packed(events); len(required) != 0 {
			names = required
		}
		return []any{events[0].Type, events[0].Fair.Key, cost, stamp(events[0].ScheduledAt), names}
	}
	pick := func(rows []int) []Event {
		events := make([]Event, len(rows))
		for i, row := range rows {
			events[i] = batch.events[row]
		}
		return events
	}
	var fair [][]any
	if checking {
		for _, rows := range batch.customers {
			fair = append(fair, entry(pick(rows), 1))
		}
		p["validateOnly"], p["fair"] = true, fair
		m, err := q.call(ctx, "e:pack", p, valkey.BinaryString(batch.ids))
		if err != nil {
			return 0, err
		}
		if status, _ := m.AsInt64(); status != 1 {
			return -1, nil
		}
		return n, nil
	}
	var frames [][2]any
	var order, lone []int
	args := make([]string, 1, n/8+3)
	for _, rows := range batch.customers {
		events := pick(rows)
		for start := 0; start < len(rows); {
			size := min(len(rows)-start, 64)
			if len(rows)-start == 65 {
				size = 63
			}
			var wire []byte
			if size > 1 {
				wire, size = q.encodeFrame(events[start : start+size])
			}
			part := events[start : start+size]
			// Large raw frames would be read as a whole for a few events.
			if size == 1 || wire[9] == 2 && len(wire) > 65536+18 {
				lone = append(lone, rows[start:start+size]...)
				start += size
				continue
			}
			list, same := make([]int, size), true
			for i := range part {
				list[i] = max(1, part[i].Fair.Cost)
				same = same && list[i] == list[0]
			}
			var cost any = list
			if same {
				cost = list[0]
			}
			frames = append(frames, [2]any{uuid.NewString(), size})
			fair = append(fair, entry(part, cost))
			args = append(args, valkey.BinaryString(wire))
			order = append(order, rows[start:start+size]...)
			start += size
		}
	}
	if len(frames) == 0 {
		batch.customers = nil
		return -1, nil
	}
	digests := batch.sign(lane)
	for _, i := range lone {
		e := batch.events[i : i+1]
		wire := q.envelope(e[0].Payload, nil)
		sig := base64.RawURLEncoding.EncodeToString(digests[i*sha256.Size : (i+1)*sha256.Size])
		fair = append(fair, append(entry(e, max(1, e[0].Fair.Cost)), wire != nil, sig))
		if wire == nil {
			wire = e[0].Payload
		}
		args = append(args, string(wire))
	}
	order = append(order, lone...)
	ids := make([]byte, 0, len(batch.ids))
	for _, i := range order {
		ids = append(ids, batch.ids[16*i:16*i+16]...)
	}
	args[0] = valkey.BinaryString(ids)
	p["ttl"], p["frames"], p["fair"] = ttl, frames, fair
	if q.grace > 0 {
		p["digestVector"] = true
		ordered := make([]byte, 0, len(digests))
		for _, i := range order {
			ordered = append(ordered, digests[i*sha256.Size:(i+1)*sha256.Size]...)
		}
		args = append(args, valkey.BinaryString(ordered))
	}
	m, err := q.call(ctx, "e:pack", p, args...)
	if err != nil {
		return 0, err
	}
	if m.IsArray() {
		return -1, nil
	}
	if status, err := m.AsInt64(); err != nil || status != 0 && status != 1 {
		return 0, errReply
	} else if status == 0 {
		return -1, nil
	}
	return n, nil
}

// Each word holds an 18-bit time delta and a 6-bit source index.
func compactTimes(events []Event, frames [][2]any, p params) []byte {
	raw := make([]byte, 3*len(events))
	lows, highs := make([]int64, len(frames)), make([]int64, len(frames))
	start := 0
	var words [64]int64
	for f, frame := range frames {
		n := frame[1].(int)
		for i := 0; i < n; i++ {
			t := events[start+i].ScheduledAt
			ms := int64(0)
			if !t.IsZero() {
				ms = t.UnixMilli()
			}
			words[i] = ms*64 + int64(i)
		}
		slices.Sort(words[:n])
		lows[f], highs[f] = words[0]>>6, words[n-1]>>6
		if highs[f]-lows[f] > 0x3ffff {
			times := make([]int64, len(events))
			for i := range events {
				if !events[i].ScheduledAt.IsZero() {
					times[i] = events[i].ScheduledAt.UnixMilli()
				}
			}
			p["times"] = times
			return nil
		}
		for i := 0; i < n; i++ {
			v := words[i] - lows[f]*64
			at := 3 * (start + i)
			raw[at], raw[at+1], raw[at+2] = byte(v>>16), byte(v>>8), byte(v)
		}
		start += n
	}
	p["mins"], p["maxes"] = lows, highs
	return raw
}

var errConflict = errors.New("tammar: conflicting event ID")

// refused reports that nothing was written, possibly because of a single event.
func refused(err error) bool {
	if err == errConflict {
		return true
	}
	e, ok := valkey.IsValkeyErr(err)
	if !ok {
		return false
	}
	switch e.Error() {
	case "conflicting event ID", "conflicting message ID", "duplicate ID in batch",
		"no subscriber for event type", "required consumer group missing or not subscribed":
		return true
	}
	return false
}

func verifyReplay(probes message, events []Event, items [][]any) error {
	frames, err := probes.ToArray()
	if err != nil || len(frames) == 0 {
		return errReply
	}
	budget := pageBytes
	for i := range frames {
		f, err := frames[i].ToArray()
		if err != nil || len(f) != 3 {
			return errReply
		}
		key, err := f[0].ToString()
		if err != nil {
			return err
		}
		bodies, err := unpack(f[1], &budget, true)
		if err != nil {
			return err
		}
		slots, err := f[2].ToArray()
		if err != nil {
			return err
		}
		for j := range slots {
			x, err := slots[j].ToArray()
			if err != nil || len(x) != 2 {
				return errReply
			}
			k, e1 := x[0].AsInt64()
			pos, e2 := x[1].AsInt64()
			if e1 != nil || e2 != nil || k < 1 || k > int64(len(events)) || pos < 0 || pos >= int64(len(bodies)) {
				return errReply
			}
			if !bytes.Equal(events[k-1].Payload, bodies[pos]) {
				return errConflict
			}
			if len(items[k-1]) == 7 {
				items[k-1] = append(items[k-1], key)
			} else {
				items[k-1][7] = key
			}
		}
	}
	return nil
}
