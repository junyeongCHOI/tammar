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
	if !validCount(limit) || !validName(group) || o.Worker != "" && !validName(o.Worker) || len(previous) > 1000 {
		return 0, nil, errInvalid
	}
	route := decimal(lane)
	p := params{"lane": route, "name": group, "limit": limit, "scheduled": o.Scheduled, "decode": true, "seed": uuid.NewString()}
	if o.Worker != "" {
		p["worker"] = o.Worker
	}
	acked := 0
	if len(previous) > 0 {
		receipts := make([]string, len(previous))
		for i := range previous {
			receipts[i] = previous[i].Receipt
		}
		ids, packed, err := tokens(receipts, true)
		if err != nil {
			return 0, nil, err
		}
		if !packed && len(ids) != len(previous) {
			return 0, nil, errInvalid
		}
		if packed && limit > 64 && len(ids) <= 96 {
			p["ids"], p["expected"] = ids, len(previous)
			m, err := q.call(ctx, "e:claim", p)
			if err != nil {
				return 0, nil, err
			}
			if m.IsArray() {
				rows, err := q.deliveries(m, limit, false, nil)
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
	// Pin the exact frame offered to Valkey until this request returns.
	var cache *partialFrame
	if limit <= 64 {
		cache = q.partial.Load()
		if cache != nil {
			p["cache"] = [1]string{cache.key}
		}
	}
	m, err := q.call(ctx, "e:claim", p)
	if err != nil {
		return acked, nil, err
	}
	rows, err := q.deliveries(m, limit, false, cache)
	return acked, rows, err
}

// A contiguous lease can be acknowledged with one root and count.
func tokens(ids []string, compact bool) ([]string, bool, error) {
	if !validCount(len(ids)) {
		return nil, false, errInvalid
	}
	if len(ids) == 1 {
		id := ids[0]
		if len(id) != 36 || uuid.Validate(id) != nil {
			return nil, false, errInvalid
		}
		if lower := strings.ToLower(id); lower != id {
			return []string{lower}, false, nil
		}
		return ids, false, nil
	}
	if compact {
		runs := make([]string, 0, (len(ids)+63)/64)
		seen := make(map[string]bool)
		for i := 0; i < len(ids); {
			id := ids[i]
			if len(id) != 36 || id[14] != '8' || id[34:] != "00" {
				break
			}
			root := id[:34]
			if seen[root] || uuid.Validate(id) != nil || id != strings.ToLower(id) {
				break
			}
			seen[root] = true
			n := 1
			for n < 64 && i+n < len(ids) {
				next := ids[i+n]
				if len(next) != 36 || next[:34] != root || next[34:] != suffix[n] {
					break
				}
				n++
			}
			runs = append(runs, root+"#"+strconv.Itoa(n))
			i += n
			if i == len(ids) {
				return runs, true, nil
			}
		}
	}
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if len(id) != 36 || uuid.Validate(id) != nil {
			return nil, false, errInvalid
		}
		id = strings.ToLower(id)
		if !seen[id] {
			out = append(out, id)
			seen[id] = true
		}
	}
	return out, false, nil
}

func (q *Client) settle(ctx context.Context, lane int64, group, op string, ids []string, reason string) (int, error) {
	if !validName(group) {
		return 0, errInvalid
	}
	keys, _, err := tokens(ids, op == "e:ack" || op == "e:fail")
	if err != nil {
		return 0, err
	}
	p := params{"lane": decimal(lane), "name": group, "ids": keys}
	if op == "e:fail" {
		if len(reason) == 0 || len(reason) > 2048 || !utf8.ValidString(reason) || strings.ContainsRune(reason, 0) {
			return 0, errInvalid
		}
		p["reason"] = reason
	}
	return q.count(ctx, op, p)
}

func (q *Client) AckEvents(ctx context.Context, lane int64, group string, receipts []string) (int, error) {
	return q.settle(ctx, lane, group, "e:ack", receipts, "")
}

func (q *Client) FailEvents(ctx context.Context, lane int64, group string, receipts []string, reason string) (int, error) {
	return q.settle(ctx, lane, group, "e:fail", receipts, reason)
}

func (q *Client) RedriveEvents(ctx context.Context, lane int64, group string, ids []string) (int, error) {
	return q.settle(ctx, lane, group, "e:redrive", ids, "")
}

func (q *Client) DiscardEvents(ctx context.Context, lane int64, group string, ids []string) (int, error) {
	return q.settle(ctx, lane, group, "e:discard", ids, "")
}

func (q *Client) DeadLetters(ctx context.Context, lane int64, group string, limit int) ([]Delivery, error) {
	if !validCount(limit) || !validName(group) {
		return nil, errInvalid
	}
	m, err := q.call(ctx, "e:dead", params{"lane": decimal(lane), "name": group, "limit": limit})
	if err != nil {
		return nil, err
	}
	return q.deliveries(m, limit, true, nil)
}
