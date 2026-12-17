package tammar

import (
	"context"
	"math"
	"slices"
	"strings"
)

type ConsumerOptions struct {
	Filters                  []string // nil subscribes to all types. An empty slice subscribes to none.
	AckTimeoutMS, MaxRetries int
	RetryDelayMS, RetryMaxMS *int // nil uses the default. Zero allows immediate retries.
	Required                 bool
	Capacity                 int64 // Zero disables this limit.
	WindowSeconds            int
}

func filters(values []string) ([]string, error) {
	if len(values) > 256 {
		return nil, errInvalid
	}
	copyOf := append([]string{}, values...)
	for _, s := range copyOf {
		if len(s) > 128 || s != "*" && !eventType.MatchString(strings.TrimSuffix(s, ".*")) {
			return nil, errInvalid
		}
	}
	slices.Sort(copyOf)
	return slices.Compact(copyOf), nil
}

func rate(capacity int64, window int) (params, error) {
	if capacity < 0 || capacity == math.MaxInt64 || window < 1 || window > math.MaxInt32 {
		return nil, errInvalid
	}
	p := params{"capacity": false, "seconds": window}
	if capacity != 0 {
		p["capacity"] = decimal(capacity)
	}
	return p, nil
}

func (q *Client) CreateConsumerGroup(ctx context.Context, lane int64, group string, o ConsumerOptions) (int64, error) {
	if o.Filters == nil {
		o.Filters = []string{"*"}
	}
	if o.AckTimeoutMS == 0 {
		o.AckTimeoutMS = 900000
	}
	if o.WindowSeconds == 0 {
		o.WindowSeconds = 1
	}
	delay, ceiling := 1000, 300000
	if o.RetryDelayMS != nil {
		delay = *o.RetryDelayMS
	}
	if o.RetryMaxMS != nil {
		ceiling = *o.RetryMaxMS
	}
	if !validName(group) || o.AckTimeoutMS < 1 || o.AckTimeoutMS > 604800000 || o.MaxRetries < 0 || o.MaxRetries > 100 ||
		delay < 0 || ceiling < delay || ceiling > 604800000 {
		return 0, errInvalid
	}
	cfg, err := rate(o.Capacity, o.WindowSeconds)
	if err != nil {
		return 0, err
	}
	fs, err := filters(o.Filters)
	if err != nil {
		return 0, err
	}
	cfg["filters"], cfg["ackTimeoutMs"], cfg["maxRetries"] = fs, o.AckTimeoutMS, o.MaxRetries
	cfg["retryDelayMs"], cfg["retryMaxMs"] = delay, ceiling
	cfg["required"], cfg["paused"], cfg["used"] = o.Required, false, "0"
	m, err := q.call(ctx, "e:create", params{"lane": decimal(lane), "name": group, "config": cfg})
	if err != nil {
		return 0, err
	}
	return m.AsInt64()
}

func (q *Client) edit(ctx context.Context, lane int64, group, op string, p params) error {
	if !validName(group) {
		return errInvalid
	}
	p["lane"], p["name"] = decimal(lane), group
	_, err := q.call(ctx, op, p)
	return err
}

func (q *Client) SetConsumerFilters(ctx context.Context, lane int64, group string, values []string) error {
	fs, err := filters(values)
	if err != nil {
		return err
	}
	return q.edit(ctx, lane, group, "e:filters", params{"filters": fs})
}

func (q *Client) SetConsumerRate(ctx context.Context, lane int64, group string, capacity int64, windowSeconds int) error {
	p, err := rate(capacity, windowSeconds)
	if err != nil {
		return err
	}
	return q.edit(ctx, lane, group, "e:rate", p)
}

func (q *Client) PauseConsumerGroup(ctx context.Context, lane int64, group string) error {
	return q.edit(ctx, lane, group, "e:pause", params{"paused": true})
}

func (q *Client) ResumeConsumerGroup(ctx context.Context, lane int64, group string) error {
	return q.edit(ctx, lane, group, "e:pause", params{"paused": false})
}

func (q *Client) DeleteConsumerGroup(ctx context.Context, lane int64, group string) error {
	return q.edit(ctx, lane, group, "g:deleteConsumer", params{})
}

type Stats struct {
	Ready, Dead, Bodies, History, Timers, LegacyBodies, LegacyHistory int64
}

func (q *Client) StorageStats(ctx context.Context) (Stats, error) {
	var stats Stats
	m, err := q.call(ctx, "e:stats", params{})
	if err == nil {
		err = m.DecodeJSON(&stats)
	}
	return stats, err
}

func (q *Client) MaintainConsumerEvents(ctx context.Context, limit int) (int, error) {
	if limit < 1 || limit > 50000 {
		return 0, errInvalid
	}
	count := 0
	for count < limit {
		step := min(1024, limit-count)
		n, err := q.count(ctx, "e:sweep", params{"limit": step})
		if err != nil {
			return count, err
		}
		count += n
		if n < min(step, 256) {
			break
		}
	}
	return count, nil
}
