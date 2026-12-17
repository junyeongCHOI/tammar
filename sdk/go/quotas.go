package tammar

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"
)

func validKey(key string, group bool) bool {
	if len(key) > 256 || strings.TrimSpace(key) == "" || strings.ContainsRune(key, 0) || !utf8.ValidString(key) {
		return false
	}
	prefix, name, _ := strings.Cut(key, ":")
	return !group || ((prefix == "customer" || prefix == "channel" || prefix == "campaign") && strings.TrimSpace(name) != "")
}

func (q *Client) policy(ctx context.Context, op, key string, capacity int64, window int) error {
	if !validKey(key, op != "g:quota") {
		return errInvalid
	}
	p, err := rate(capacity, window)
	if err != nil {
		return err
	}
	p["key"] = key
	_, err = q.call(ctx, op, p)
	return err
}

func (q *Client) SetQuota(ctx context.Context, key string, windowSeconds int, capacity int64) error {
	if capacity == 0 {
		return errInvalid
	}
	return q.policy(ctx, "g:quota", key, capacity, windowSeconds)
}

func (q *Client) CreateGroup(ctx context.Context, key string, capacity int64, windowSeconds int) error {
	return q.policy(ctx, "g:create", key, capacity, windowSeconds)
}

func (q *Client) SetGroupRate(ctx context.Context, key string, capacity int64, windowSeconds int) error {
	return q.policy(ctx, "g:rate", key, capacity, windowSeconds)
}

func (q *Client) state(ctx context.Context, key, state string) error {
	if !validKey(key, true) {
		return errInvalid
	}
	_, err := q.call(ctx, "g:state", params{"key": key, "state": state})
	return err
}

func (q *Client) PauseGroup(ctx context.Context, key string) error {
	return q.state(ctx, key, "PAUSED")
}

func (q *Client) ResumeGroup(ctx context.Context, key string) error {
	return q.state(ctx, key, "ACTIVE")
}

func (q *Client) bind(ctx context.Context, op string, lane int64, keys []string) error {
	seen := make(map[string]bool, len(keys))
	for _, key := range keys {
		if seen[key] || !validKey(key, op == "g:groups") {
			return errInvalid
		}
		seen[key] = true
	}
	if keys == nil {
		keys = []string{}
	}
	ordinal := fmt.Sprintf("%020d", uint64(lane)^(1<<63))
	_, err := q.call(ctx, op, params{"lane": decimal(lane), "ordinal": ordinal, "keys": keys})
	return err
}

func (q *Client) CreateLane(ctx context.Context, lane int64, quotas []string) error {
	return q.bind(ctx, "g:lane", lane, quotas)
}

func (q *Client) SetLaneGroups(ctx context.Context, lane int64, keys []string) error {
	return q.bind(ctx, "g:groups", lane, keys)
}

func (q *Client) SetLaneQuotas(ctx context.Context, lane int64, keys []string) error {
	return q.bind(ctx, "g:quotas", lane, keys)
}
