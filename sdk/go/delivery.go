package tammar

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strconv"
	"time"

	"github.com/valkey-io/valkey-go"
)

type Delivery struct {
	Event
	Attempt             int
	Receipt             string
	ExpiresAt, AckDueAt time.Time
	// Dead letters have a failure time and no receipt.
	FailedAt       time.Time
	Reason, Worker string
}

// Lua uses false for absent timestamps and frame positions. Zero is meaningful.
type optional struct {
	value int64
	set   bool
}

func (n *optional) UnmarshalJSON(b []byte) error {
	if string(b) == "false" || string(b) == "null" {
		*n = optional{}
		return nil
	}
	x, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil || x < -2*maxMS || x > 2*maxMS {
		return errReply
	}
	*n = optional{x, true}
	return nil
}
func (n optional) time() time.Time {
	if !n.set {
		return time.Time{}
	}
	return time.UnixMilli(n.value).UTC()
}

type header struct {
	ID, Kind, Body, Receipt, Root, Roots, Reason, Worker, IDs, Frame string
	At, Ex, TTL, Due, Pos, Failed                                    optional
	Attempt, First, Count                                            int
	Bin, Enc, Separate                                               bool
	Map                                                              []int
	Times                                                            []int64
	Fair                                                             *struct {
		K string
		C costs
	}
	Timeout *struct {
		Due    optional
		Worker string
	}
}

// costs lists the size of each event in one customer's frame. One number covers them all.
type costs []int

func (c *costs) UnmarshalJSON(b []byte) error {
	if len(b) > 0 && b[0] == '[' {
		return json.Unmarshal(b, (*[]int)(c))
	}
	*c = make(costs, 1)
	return json.Unmarshal(b, &(*c)[0])
}

func singleHeader(raw []byte, id message) (header, error) {
	key, err := id.ToString()
	if err != nil {
		return header{}, err
	}
	// Decode only the single-event fields. The worker is an optional ninth
	// element, so leave space for it without growing the slice on each read.
	var s struct {
		kind, receipt string
		at, ex, due   optional
		enc           bool
	}
	fields := []any{nil, &s.kind, &s.at, &s.ex, &s.enc, nil, &s.receipt, &s.due, nil}
	if json.Unmarshal(raw, &fields) != nil || len(fields) < 8 {
		return header{}, errReply
	}
	return header{ID: key, Attempt: 1, Kind: s.kind, At: s.at, Ex: s.ex, Enc: s.enc, Receipt: s.receipt, Due: s.due}, nil
}

func objectHeader(raw []byte) (header, error) {
	var h header
	err := json.Unmarshal(raw, &h)
	return h, err
}

func singleBody(data message, encoded bool, budget *int) ([]byte, error) {
	body, err := data.AsBytes()
	if err != nil {
		return nil, err
	}
	return decodeBody(body, encoded, false, budget)
}

type partialFrame struct {
	key           string
	vector, clock []byte
	bodies        [][]byte
	size          int
}

// Immutable snapshots let overlapping requests decode exactly the frames
// advertised to Valkey, even if another reader evicts one in the meantime.
type partialFrames struct {
	keys   [4]string
	frames [4]*partialFrame
	count  int
}

func (c *partialFrames) find(key string) *partialFrame {
	if c != nil {
		for i, k := range c.keys[:c.count] {
			if k == key {
				return c.frames[i]
			}
		}
	}
	return nil
}

func (q *Client) updateFrame(frame *partialFrame, remove bool) {
	for {
		old := q.partial.Load()
		if remove && old.find(frame.key) != frame {
			return
		}
		if remove && old.count == 1 {
			if q.partial.CompareAndSwap(old, nil) {
				return
			}
			continue
		}
		next := &partialFrames{}
		remaining := 256 << 10
		add := func(f *partialFrame) {
			next.keys[next.count], next.frames[next.count] = f.key, f
			next.count++
			remaining -= f.size
		}
		if !remove {
			add(frame)
		}
		if old != nil {
			for _, f := range old.frames[:old.count] {
				if next.count < len(next.frames) && f.key != frame.key && f.size <= remaining {
					add(f)
				}
			}
		}
		if q.partial.CompareAndSwap(old, next) {
			return
		}
	}
}

func (q *Client) deliveries(reply message, limit int, dead bool, cache *partialFrames) ([]Delivery, error) {
	rows, err := reply.ToArray()
	if err != nil {
		return nil, err
	}
	return q.decodeRows(rows, limit, dead, cache)
}
func (q *Client) decodeRows(rows []message, limit int, dead bool, cache *partialFrames) ([]Delivery, error) {
	if len(rows) > limit {
		return nil, errReply
	}
	if len(rows) == 0 {
		return nil, nil
	}
	var out []Delivery
	var frames map[string][][]byte
	var expired map[int]Delivery
	budget := pageBytes
	for i := range rows {
		row, err := rows[i].ToArray()
		if err != nil || len(row) == 0 || (len(row) == 1 && (dead || cache == nil)) {
			return nil, errReply
		}
		raw, err := row[0].AsBytes()
		if err != nil {
			return nil, err
		}
		var h header
		if !dead && len(row) > 2 && !row[2].IsNil() {
			h, err = singleHeader(raw, row[2])
		} else {
			h, err = objectHeader(raw)
		}
		if err != nil || h.Kind == "" {
			return nil, errReply
		}
		packed := len(row) == 1 || len(row) >= 4 || h.IDs != ""
		if i == 0 && (!packed || len(rows) > 1 || dead) {
			// Reserve several frames once. A lone frame grows to its exact count below.
			capacity := len(rows)
			if packed && !dead {
				capacity = min(limit, capacity*64)
			}
			out = make([]Delivery, 0, capacity)
		}
		if packed {
			if dead && expired == nil {
				expired = make(map[int]Delivery)
			}
			out, err = q.packet(out, row, &h, &budget, expired, limit, cache)
			if err != nil {
				return nil, err
			}
			continue
		}
		d := Delivery{
			Event:     Event{ID: h.ID, Type: h.Kind, ScheduledAt: h.At.time()},
			ExpiresAt: h.Ex.time(), Attempt: h.Attempt, Receipt: h.Receipt,
			AckDueAt: h.Due.time(), Reason: h.Reason, Worker: h.Worker, FailedAt: h.Failed.time(),
		}
		if len(h.ID) != 36 || (!dead && (len(h.Receipt) != 36 || !h.Due.set)) || len(out) >= limit {
			return nil, errReply
		}
		d.splitFair()
		if !h.Pos.set {
			d.Payload, err = singleBody(row[1], h.Enc, &budget)
			if err != nil {
				return nil, err
			}
		} else {
			if frames == nil {
				frames = make(map[string][][]byte)
			}
			if !row[1].IsNil() {
				if frames[h.Body] != nil {
					return nil, errReply
				}
				frames[h.Body], err = unpack(row[1], &budget, true)
				if err != nil {
					return nil, err
				}
			}
			bodies := frames[h.Body]
			if h.Pos.value < 0 || h.Pos.value >= int64(len(bodies)) {
				return nil, errReply
			}
			d.Payload = bytes.Clone(bodies[h.Pos.value])
		}
		out = append(out, d)
	}
	if len(expired) == 0 {
		return out, nil
	}
	total := len(out) + len(expired)
	if total > limit {
		return nil, errReply
	}
	merged := make([]Delivery, total)
	next := 0
	for i := range merged {
		if d, ok := expired[i]; ok {
			merged[i] = d
			continue
		}
		if next >= len(out) {
			return nil, errReply
		}
		merged[i] = out[next]
		next++
	}
	return merged, nil
}

var suffix = func() (s [64]string) {
	const hex = "0123456789abcdef"
	for i := range s {
		s[i] = string([]byte{hex[i>>4], hex[i&15]})
	}
	return
}()

func (q *Client) packet(out []Delivery, row []message, h *header, budget *int, expired map[int]Delivery, limit int, cache *partialFrames) ([]Delivery, error) {
	var vector, clock []byte
	var cached *partialFrame
	var ranks, individual []message
	var bodies [][]byte
	var err error
	if expired != nil {
		if len(row) != 5 || h.Separate {
			return nil, errReply
		}
		ranks, err = row[4].ToArray()
		if err != nil || len(ranks) == 0 {
			return nil, errReply
		}
		vector, err = row[2].AsBytes()
		if err == nil && !row[3].IsNil() {
			clock, err = row[3].AsBytes()
		}
	} else {
		if len(h.Root) != 34 || !h.Due.set {
			return nil, errReply
		}
		if len(row) == 1 {
			cached = cache.find(h.Frame)
			if cached == nil || h.Separate {
				return nil, errReply
			}
			vector, clock, bodies = cached.vector, cached.clock, cached.bodies
		} else if len(row) > 3 && !row[3].IsNil() {
			vector, err = row[3].AsBytes()
		} else {
			vector = []byte(h.IDs)
		}
		if err == nil && len(row) > 4 && !row[4].IsNil() {
			clock, err = row[4].AsBytes()
		}
	}
	width := 36
	if h.Bin {
		width = 16
	}
	n := len(vector) / width
	if err != nil || n < 1 || n > 64 || len(vector) != n*width || len(ranks) > n ||
		(clock != nil && (len(clock) != 3*n || !h.At.set || h.Map != nil || h.Times != nil)) ||
		(h.Fair != nil && (h.Fair.K == "" || len(h.Fair.C) != 1 && len(h.Fair.C) != n)) ||
		(h.Map != nil && len(h.Map) != n) || (h.Times != nil && len(h.Times) != n) {
		return nil, errReply
	}
	count, start := h.Count, h.First
	if count == 0 {
		count = n
	}
	if start != 0 {
		start--
	}
	if expired != nil {
		count = len(ranks)
	}
	if count < 1 || count > n || start < 0 || start > n-count || len(out)+len(expired)+count > limit {
		return nil, errReply
	}
	if h.Separate {
		individual, err = row[1].ToArray()
		if err != nil || len(individual) != count {
			return nil, errReply
		}
	} else {
		before := *budget
		if bodies == nil {
			bodies, err = unpack(row[1], budget, count < n)
		} else if count == n {
			return nil, errReply
		}
		if err != nil || len(bodies) != n {
			return nil, errFrame
		}
		if h.Frame != "" && count < n && expired == nil {
			if len(row) > 1 && start+count < n && before-*budget <= 256<<10 {
				q.updateFrame(&partialFrame{h.Frame, vector, clock, bodies, before - *budget}, false)
			} else if len(row) == 1 && start+count == n {
				q.updateFrame(cached, true)
			}
		}
	}
	var seen uint64
	var ids, receipts []byte
	if h.Bin {
		ids = make([]byte, 36*count)
	}
	due := h.Due.time()
	var fair []Fair
	if h.Fair != nil {
		fair = make([]Fair, count)
	}
	if expired == nil {
		out = slices.Grow(out, count)
		receipts = make([]byte, 36*count)
	}
	for i := 0; i < count; i++ {
		rank, offset := start+i, 0
		if expired != nil {
			code, err := ranks[i].AsInt64()
			if err != nil || code < 0 || code >= int64(limit)*64 || int(code&63) >= n {
				return nil, errReply
			}
			rank, offset = int(code&63), int(code>>6)
			if _, ok := expired[offset]; ok {
				return nil, errReply
			}
		}
		pos, at, ex := rank, h.At, h.Ex
		if clock != nil {
			v := clock[3*rank:]
			word := int(v[0])<<16 | int(v[1])<<8 | int(v[2])
			pos = word & 63
			at.value += int64(word >> 6)
		} else if h.Map != nil {
			pos = h.Map[rank] - 1
		}
		if pos < 0 || pos >= n || seen&(1<<pos) != 0 {
			return nil, errReply
		}
		seen |= 1 << pos
		if h.Times != nil {
			at = optional{h.Times[pos], true}
		}
		if at.set && h.TTL.set {
			ex = optional{at.value + h.TTL.value, true}
		}
		d := Delivery{Event: Event{Type: h.Kind, ScheduledAt: at.time()}, ExpiresAt: ex.time()}
		if fair != nil {
			fair[i] = Fair{h.Fair.K, h.Fair.C[min(pos, len(h.Fair.C)-1)]}
			d.Fair = &fair[i]
		}
		id := vector[pos*width : (pos+1)*width]
		if h.Bin {
			uuid := ids[36*i : 36*(i+1)]
			hex.Encode(uuid[:8], id[:4])
			uuid[8], uuid[13], uuid[18], uuid[23] = '-', '-', '-', '-'
			hex.Encode(uuid[9:13], id[4:6])
			hex.Encode(uuid[14:18], id[6:8])
			hex.Encode(uuid[19:23], id[8:10])
			hex.Encode(uuid[24:], id[10:])
			d.ID = valkey.BinaryString(uuid)
		} else {
			d.ID = valkey.BinaryString(id)
		}
		if h.Separate {
			d.Payload, err = singleBody(individual[i], h.Enc, budget)
			if err != nil {
				return nil, err
			}
		} else {
			d.Payload = bodies[pos]
			if count < n && (expired != nil || count == 1) {
				d.Payload = bytes.Clone(d.Payload)
			}
		}
		if expired != nil {
			if h.Timeout != nil {
				d.Reason, d.FailedAt, d.Worker, d.Attempt = "ack_timeout", h.Timeout.Due.time(), h.Timeout.Worker, 1
			} else {
				d.Reason, d.FailedAt = "expired", d.ExpiresAt
			}
			expired[offset] = d
		} else {
			receipt := receipts[36*i : 36*(i+1)]
			copy(receipt, h.Root)
			copy(receipt[34:], suffix[i])
			d.Attempt, d.Receipt, d.AckDueAt = 1, valkey.BinaryString(receipt), due
			out = append(out, d)
		}
	}
	if expired == nil && !h.Separate && count > 1 && count < n {
		// Return writable slices detached from the cached frame. Cap each
		// slice at its own length so appends cannot overwrite the next body.
		page := out[len(out)-count:]
		// A long-lived small body must not pin a large sibling. Keep each
		// shared allocation within Go's small object size class.
		for len(page) > 0 {
			n, size := 1, len(page[0].Payload)
			for n < len(page) && size+len(page[n].Payload) <= 32<<10 {
				size += len(page[n].Payload)
				n++
			}
			storage := make([]byte, size)
			for i := range page[:n] {
				length := copy(storage, page[i].Payload)
				page[i].Payload = storage[:length:length]
				storage = storage[length:]
			}
			page = page[n:]
		}
	}
	return out, nil
}
