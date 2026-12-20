package tammar

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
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

func appendSignatures(digests []byte, lane string, events []Event) []byte {
	h := sha256.New()
	var prefix [192]byte
	for i := range events {
		e := &events[i]
		head := append(prefix[:0], lane...)
		head = append(head, '|')
		head = append(head, e.Type...)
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
	return q.publishPrepared(ctx, lane, batch, ttlMS, false, mask, groups)
}

// The validation and write phases share the same ordered events and UUID vector.
type publication struct {
	events      []Event
	ids         []byte
	pack, mixed bool
	immediate   int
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
	pack, mixed := n >= 2 || q.distributed != nil && len(q.distributed.opts.FanoutGroups) > 0, false
	if q.distributed != nil {
		x := q.distributed.opts.Extra["compression"]
		if x == false || x == "decode" || x == true || obj(x)["mode"] == "individual" {
			pack = false
		}
	}
	parsed := ids != nil
	if parsed && len(ids) != n*16 {
		return publication{}, errInvalid
	}
	if !parsed && (n > 1 || pack) {
		ids = make([]byte, n*16)
	}
	immediate := 0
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
		if e.ScheduledAt.IsZero() {
			immediate++
		} else {
			if t := e.ScheduledAt.UnixMilli(); t < -maxMS || t > maxMS {
				return publication{}, errors.New("tammar: invalid scheduled time")
			}
			mixed = mixed || first.ScheduledAt.UnixMilli() != e.ScheduledAt.UnixMilli()
		}
		pack = pack && first.Type == e.Type && len(e.Payload) <= maxBytes-24
	}
	return publication{events, ids, pack, mixed, immediate}, nil
}

func (q *Client) publishPrepared(ctx context.Context, lane int64, batch publication, ttlMS int64, preflight bool, mask []bool, groups *publicationGroups) (int, error) {
	events, ids, n := batch.events, batch.ids, len(batch.events)
	pack, mixed, immediate := batch.pack, batch.mixed, batch.immediate
	route := decimal(lane)
	var ttl any = false
	if ttlMS > 0 {
		ttl = ttlMS
	}
	var required []string
	if groups != nil && pack {
		required = groups.packed(events)
	}
	// Cross-slot preflight sends only UUIDs. Retry conflicts use full signatures below.
	if preflight && pack {
		p := params{"lane": route, "kind": events[0].Type, "vector": n, "unique": true, "validateOnly": true}
		if len(required) != 0 {
			p["requiredGroups"] = required
		}
		m, err := q.call(ctx, "e:pack", p, valkey.BinaryString(ids))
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
	var digest []byte
	if pack && !preflight {
		if immediate == n {
			immediate = 0
		}
		if immediate > 0 && slices.ContainsFunc(events[:immediate], func(e Event) bool { return !e.ScheduledAt.IsZero() }) {
			// Keep each delivery mode in input order, with a frame boundary between them.
			ordered, vector := make([]Event, n), make([]byte, n*16)
			front, back := 0, immediate
			for i := range events {
				j := front
				if events[i].ScheduledAt.IsZero() {
					front++
				} else {
					j = back
					back++
				}
				ordered[j] = events[i]
				copy(vector[16*j:], ids[16*i:16*i+16])
			}
			events, ids, mixed = ordered, vector, true
		}
		if q.grace > 0 {
			digest = signatures(route, events)
		}
		accepted, err := q.publishPacked(ctx, route, events, ttl, ids, digest, mixed, immediate, required)
		if err == nil && accepted == n {
			for i := range mask {
				mask[i] = true
			}
		}
		if err != nil || accepted >= 0 {
			return accepted, err
		}
	}
	raw := digest
	if raw == nil {
		if n == 1 {
			var single [sha256.Size]byte
			raw = appendSignatures(single[:0], route, events)
		} else {
			raw = signatures(route, events)
		}
	}
	items := make([][]any, n)
	// Signatures are immutable and only used for this publication's metadata.
	width := base64.RawURLEncoding.EncodedLen(sha256.Size)
	encoded := make([]byte, n*width)
	var bodies []string
	if !preflight {
		bodies = make([]string, n)
	}
	for i := range events {
		e := &events[i]
		slot := encoded[i*width : (i+1)*width]
		base64.RawURLEncoding.Encode(slot, raw[i*sha256.Size:(i+1)*sha256.Size])
		sig := valkey.BinaryString(slot)
		var wire []byte
		if !preflight {
			wire = q.envelope(e.Payload, nil)
		}
		items[i] = []any{strings.ToLower(e.ID), sig, e.Type, stamp(e.ScheduledAt), i + 1, false, wire != nil}
		if preflight {
			continue
		}
		if wire != nil {
			bodies[i] = valkey.BinaryString(wire)
		} else {
			bodies[i] = string(e.Payload)
		}
	}
	p := params{"lane": route, "items": items, "ttl": ttl}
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
	if preflight {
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
		for i := range rows {
			a, err := rows[i].AsInt64()
			if err != nil || a < 0 || a > 1 {
				return 0, errReply
			}
			count += int(a)
			if mask != nil {
				mask[i] = a == 1
			}
		}
		return count, nil
	}
	return 0, errors.New("tammar: event IDs changed during verification")
}

// A negative result asks the caller to verify individual signatures and replayed frames.
func (q *Client) publishPacked(ctx context.Context, lane string, events []Event, ttl any, ids, digest []byte, mixed bool, immediate int, required []string) (int, error) {
	n := len(events)
	frames := make([][2]any, 0, (immediate+63)/64+(n-immediate+63)/64)
	args := make([]string, 1, 3+cap(frames))
	args[0] = valkey.BinaryString(ids)
	immediateFrames := 0
	for i := 0; i < n; {
		left := n - i
		if i < immediate {
			left = immediate - i
			immediateFrames++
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
	}
	p := params{"lane": lane, "kind": events[0].Type, "ttl": ttl, "at": stamp(events[0].ScheduledAt), "vector": n, "unique": true, "frames": frames}
	if len(required) != 0 {
		p["requiredGroups"] = required
	}
	if q.distributed != nil && q.distributed.opts.Extra["fanoutCoalesceMs"] != nil {
		p["coalesce"] = q.distributed.opts.Extra["fanoutCoalesceMs"]
	}
	if digest != nil {
		p["digestVector"] = true
		args = append(args, valkey.BinaryString(digest))
	}
	if immediateFrames > 0 {
		p["immediateFrames"] = immediateFrames
	}
	if mixed {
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
				return errors.New("tammar: conflicting event ID")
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
