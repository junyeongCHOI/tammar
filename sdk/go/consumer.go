package tammar

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

type ReadOptions struct {
	Scheduled bool
	Worker    string
	// Fair returns only events with a Fair key, the least served key first. It ignores Scheduled.
	Fair bool
	// MaxCost bounds the total cost of a fair read. A larger event is still delivered, alone.
	MaxCost int
}

func (o ReadOptions) validFair() bool { return o.MaxCost >= 0 && (o.Fair || o.MaxCost == 0) }

func (p params) fair(maxCost int) {
	p["fair"], p["scheduled"] = true, false
	if maxCost > 0 {
		p["maxCost"] = maxCost
	}
}

var errInvalid = errors.New("tammar: invalid arguments")

func validName(s string) bool {
	return len(s) > 0 && len(s) <= 128 && utf8.ValidString(s) && strings.TrimSpace(s) == s && strings.IndexFunc(s, unicode.IsControl) < 0
}

func (q *Client) ConsumeEvents(ctx context.Context, lane int64, group string, limit int, o ReadOptions) ([]Delivery, error) {
	_, rows, err := q.TurnEventBlocks(ctx, lane, group, nil, limit, o)
	return rows, err
}

// TurnEventBlocks acknowledges the previous page and claims another when every ACK succeeds.
// Partial ACK counts are returned without claiming more events.
func (q *Client) TurnEventBlocks(ctx context.Context, lane int64, group string, previous []Delivery, limit int, o ReadOptions) (int, []Delivery, error) {
	if !validCount(limit) || !validName(group) || o.Worker != "" && !validName(o.Worker) || len(previous) > 1000 || !o.validFair() {
		return 0, nil, errInvalid
	}
	route := decimal(lane)
	p := params{"lane": route, "name": group, "limit": limit, "scheduled": o.Scheduled, "decode": true, "seed": uuid.NewString()}
	if o.Worker != "" {
		p["worker"] = o.Worker
	}
	var cache *partialFrames
	if o.Fair {
		p.fair(o.MaxCost)
	} else {
		cache = q.offerFrame(p, limit)
	}
	acked := 0
	if len(previous) > 0 {
		ids := leaseTokens(len(previous), func(i int) string { return previous[i].Receipt })
		packed := ids != nil
		var err error
		if !packed {
			receipts := make([]string, len(previous))
			for i := range previous {
				receipts[i] = previous[i].Receipt
			}
			ids, err = tokens(receipts, false)
			if err != nil || len(ids) != len(previous) {
				return 0, nil, errInvalid
			}
		}
		if packed && limit > 1 && len(ids) <= 96 && !o.Fair {
			p["ids"], p["expected"] = ids, len(previous)
			m, err := q.call(ctx, "e:claim", p)
			if err != nil {
				return 0, nil, err
			}
			if m.IsArray() {
				rows, err := q.deliveries(m, limit, false, cache)
				return len(previous), rows, err
			}
			n, err := m.AsInt64()
			if err != nil || n >= int64(len(previous)) || n < 0 && n != -4 {
				return 0, nil, errReply
			}
			if n >= 0 {
				return int(n), nil, nil
			}
			delete(p, "ids")
			delete(p, "expected")
		}
		acked, err = q.count(ctx, "e:ack", params{"lane": route, "name": group, "ids": ids, "turn": true})
		if err != nil || acked != len(previous) {
			return acked, nil, err
		}
	}
	m, err := q.call(ctx, "e:claim", p)
	if err != nil {
		return acked, nil, err
	}
	rows, err := q.deliveries(m, limit, false, cache)
	return acked, rows, err
}

// Pin the exact frame offered to Valkey until this request returns.
func (q *Client) offerFrame(p params, limit int) *partialFrames {
	if limit > 64 {
		return nil
	}
	cache := q.partial.Load()
	if cache != nil {
		p["cache"] = cache.keys[:cache.count]
	}
	return cache
}

// Read receipts directly from a delivery page or an ID slice. A contiguous
// lease can be acknowledged with one root and count.
func leaseTokens(count int, receipt func(int) string) []string {
	if count <= 1 {
		return nil
	}
	frames := (count + 63) / 64
	runs := make([]string, 0, frames)
	seen := make(map[string]bool, frames)
	for i := 0; i < count; {
		id := receipt(i)
		if len(id) != 36 || id[14] != '8' || id[34:] != "00" {
			return nil
		}
		root := id[:34]
		if seen[root] || uuid.Validate(id) != nil || id != strings.ToLower(id) {
			return nil
		}
		seen[root] = true
		n := 1
		for n < 64 && i+n < count {
			next := receipt(i + n)
			if len(next) != 36 || next[:34] != root || next[34:] != suffix[n] {
				break
			}
			n++
		}
		runs = append(runs, root+"#"+strconv.Itoa(n))
		i += n
	}
	return runs
}

func tokens(ids []string, compact bool) ([]string, error) {
	if !validCount(len(ids)) {
		return nil, errInvalid
	}
	if len(ids) == 1 {
		id := ids[0]
		if len(id) != 36 || uuid.Validate(id) != nil {
			return nil, errInvalid
		}
		if lower := strings.ToLower(id); lower != id {
			return []string{lower}, nil
		}
		return ids, nil
	}
	if compact {
		if runs := leaseTokens(len(ids), func(i int) string { return ids[i] }); runs != nil {
			return runs, nil
		}
	}
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if len(id) != 36 || uuid.Validate(id) != nil {
			return nil, errInvalid
		}
		id = strings.ToLower(id)
		if !seen[id] {
			out = append(out, id)
			seen[id] = true
		}
	}
	return out, nil
}

func (q *Client) settle(ctx context.Context, lane int64, group, op string, ids []string, reason string, turn bool) (int, error) {
	if !validName(group) {
		return 0, errInvalid
	}
	keys, err := tokens(ids, op == "e:ack" || op == "e:fail" || op == "release")
	if err != nil {
		return 0, err
	}
	p := params{"lane": decimal(lane), "name": group, "ids": keys}
	if turn {
		// A replayed ACK may succeed during grace, but cannot advance a turn.
		p["turn"] = true
	}
	if op == "release" {
		op, p["reason"] = "e:fail", false
	} else if op == "e:fail" {
		if len(reason) == 0 || len(reason) > 2048 || !utf8.ValidString(reason) || strings.ContainsRune(reason, 0) {
			return 0, errInvalid
		}
		p["reason"] = reason
	}
	return q.count(ctx, op, p)
}

func (q *Client) AckEvents(ctx context.Context, lane int64, group string, receipts []string) (int, error) {
	return q.settle(ctx, lane, group, "e:ack", receipts, "", false)
}

func (q *Client) FailEvents(ctx context.Context, lane int64, group string, receipts []string, reason string) (int, error) {
	return q.settle(ctx, lane, group, "e:fail", receipts, reason, false)
}

// ReleaseEvents gives back deliveries that were not processed. They become ready at once and use no attempt.
func (q *Client) ReleaseEvents(ctx context.Context, lane int64, group string, receipts []string) (int, error) {
	return q.settle(ctx, lane, group, "release", receipts, "", false)
}

func (q *Client) RedriveEvents(ctx context.Context, lane int64, group string, ids []string) (int, error) {
	return q.settle(ctx, lane, group, "e:redrive", ids, "", false)
}

func (q *Client) DiscardEvents(ctx context.Context, lane int64, group string, ids []string) (int, error) {
	return q.settle(ctx, lane, group, "e:discard", ids, "", false)
}

// DeadLetters lists the newest first. Pass the last letter of a page as before to read the next one.
// An empty page is the end.
func (q *Client) DeadLetters(ctx context.Context, lane int64, group string, limit int, before ...Delivery) ([]Delivery, error) {
	p, err := deadPage(lane, group, limit, before)
	if err != nil {
		return nil, err
	}
	m, err := q.call(ctx, "e:dead", p)
	if err != nil {
		return nil, err
	}
	return q.deliveries(m, limit, true, nil)
}

func deadPage(lane int64, group string, limit int, before []Delivery) (params, error) {
	if !validCount(limit) || !validName(group) || len(before) > 1 {
		return nil, errInvalid
	}
	p := params{"lane": decimal(lane), "name": group, "limit": limit}
	if len(before) == 1 {
		if len(before[0].ID) != 36 || uuid.Validate(before[0].ID) != nil || !validSchedule(before[0].FailedAt) {
			return nil, errInvalid
		}
		p["before"] = []any{before[0].FailedAt.UnixMilli(), before[0].ID}
	}
	return p, nil
}
