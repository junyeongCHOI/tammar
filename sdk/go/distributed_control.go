package tammar

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"time"
)

type RetentionPolicy struct {
	Action         string  `json:"action"`
	AfterMS        *int64  `json:"afterMs,omitempty"`
	RetentionHours float64 `json:"retentionHours,omitempty"`
}

type RetentionResult struct {
	Scanned        int `json:"scanned"`
	Archived       int `json:"archived"`
	Discarded      int `json:"discarded"`
	ExpiredObjects int `json:"expiredObjects"`
}

func (q *DistributedClient) Warmup(ctx context.Context) error { return q.discard(ctx, "warmup") }
func (q *DistributedClient) Flush(ctx context.Context) error  { return q.discard(ctx, "flush") }
func (q *DistributedClient) RefreshAssignment(ctx context.Context) ([]int, error) {
	return callJSON[[]int](q, ctx, "refreshAssignment")
}
func (q *DistributedClient) AssignedShards(ctx context.Context) ([]int, error) {
	return callJSON[[]int](q, ctx, "assignedShards")
}
func (q *DistributedClient) NewEventIDs(ctx context.Context, count int) ([]string, error) {
	return callJSON[[]string](q, ctx, "newEventIds", count)
}
func (q *DistributedClient) SetRetention(ctx context.Context, target Object, p RetentionPolicy) error {
	return q.discard(ctx, "setRetention", target, p)
}
func (q *DistributedClient) MaintainRetention(ctx context.Context, pages int) (RetentionResult, error) {
	return callJSON[RetentionResult](q, ctx, "maintainRetention", pages)
}
func (q *DistributedClient) ReadArchivePage(ctx context.Context, raw []byte) (any, error) {
	return q.invoke(ctx, "readArchivePage", raw)
}
func (q *DistributedClient) StorageStats(ctx context.Context) (Stats, error) {
	return callJSON[Stats](q, ctx, "storageStats")
}

func (q *DistributedClient) GetRetention(ctx context.Context, target Object) (RetentionPolicy, error) {
	return q.policy(ctx, target)
}

func capacityArg(n int64) any {
	if n == 0 {
		return nil
	}
	return n
}

func (q *DistributedClient) CreateConsumerGroup(ctx context.Context, lane int64, group string, o ConsumerOptions) (int64, error) {
	fields := Object{"required": o.Required, "maxRetries": o.MaxRetries, "capacity": capacityArg(o.Capacity)}
	if o.Filters != nil {
		fields["filters"] = o.Filters
	}
	if o.AckTimeoutMS != 0 {
		fields["ackTimeoutMs"] = o.AckTimeoutMS
	}
	if o.RetryDelayMS != nil {
		fields["retryDelayMs"] = *o.RetryDelayMS
	}
	if o.RetryMaxMS != nil {
		fields["retryMaxMs"] = *o.RetryMaxMS
	}
	if o.WindowSeconds != 0 {
		fields["windowSeconds"] = o.WindowSeconds
	}
	result, err := q.invoke(ctx, "createConsumerGroup", decimal(lane), group, fields)
	if err != nil {
		return 0, err
	}
	n, ok := result.(int64)
	if !ok {
		return 0, errReply
	}
	return n, nil
}

func (q *DistributedClient) ResumeGroup(ctx context.Context, key string, limit ...Object) error {
	if len(limit) > 1 {
		return errInvalid
	}
	if len(limit) == 1 {
		return q.discard(ctx, "resumeGroup", key, limit[0])
	}
	return q.discard(ctx, "resumeGroup", key)
}

func (q *DistributedClient) SetGroupHibernation(ctx context.Context, key string, afterSeconds *int) error {
	return q.discard(ctx, "setGroupHibernation", key, afterSeconds)
}
func (q *DistributedClient) CreateGroup(ctx context.Context, key string, capacity int64, window int) error {
	return q.discard(ctx, "createGroup", key, capacityArg(capacity), window)
}
func (q *DistributedClient) DeleteGroup(ctx context.Context, key string) error {
	return q.discard(ctx, "deleteGroup", key)
}
func (q *DistributedClient) SetGroupRate(ctx context.Context, key string, capacity int64, window int) error {
	return q.discard(ctx, "setGroupRate", key, capacityArg(capacity), window)
}
func (q *DistributedClient) ConfigureGroupScale(ctx context.Context, key string, quantum int) error {
	return q.discard(ctx, "configureGroupScale", key, quantum)
}
func (q *DistributedClient) SetGroupState(ctx context.Context, key string, state string) error {
	return q.discard(ctx, "setGroupState", key, state)
}
func (q *DistributedClient) PauseGroup(ctx context.Context, key string) error {
	return q.discard(ctx, "pauseGroup", key)
}
func (q *DistributedClient) AttachGroup(ctx context.Context, lane int64, key string) error {
	return q.discard(ctx, "attachGroup", decimal(lane), key)
}
func (q *DistributedClient) DetachGroup(ctx context.Context, lane int64, key string) error {
	return q.discard(ctx, "detachGroup", decimal(lane), key)
}
func (q *DistributedClient) CreateLane(ctx context.Context, lane int64, keys []string) error {
	if keys == nil {
		keys = []string{}
	}
	return q.discard(ctx, "createLane", decimal(lane), keys)
}
func (q *DistributedClient) SetLaneGroups(ctx context.Context, lane int64, keys []string) error {
	if keys == nil {
		keys = []string{}
	}
	return q.discard(ctx, "setLaneGroups", decimal(lane), keys)
}
func (q *DistributedClient) SetLaneQuotas(ctx context.Context, lane int64, keys []string) error {
	if keys == nil {
		keys = []string{}
	}
	return q.discard(ctx, "setLaneQuotas", decimal(lane), keys)
}
func (q *DistributedClient) SetQuota(ctx context.Context, key string, window int, capacity int64) error {
	return q.discard(ctx, "setQuota", key, window, capacityArg(capacity))
}
func (q *DistributedClient) DeleteQuota(ctx context.Context, key string) error {
	return q.discard(ctx, "deleteQuota", key)
}
func (q *DistributedClient) SetConsumerFilters(ctx context.Context, lane int64, group string, filters []string) error {
	if filters == nil {
		filters = []string{}
	}
	return q.discard(ctx, "setConsumerFilters", decimal(lane), group, filters)
}
func (q *DistributedClient) SetConsumerRate(ctx context.Context, lane int64, group string, capacity int64, window int) error {
	return q.discard(ctx, "setConsumerRate", decimal(lane), group, capacityArg(capacity), window)
}
func (q *DistributedClient) PauseConsumerGroup(ctx context.Context, lane int64, group string) error {
	return q.discard(ctx, "pauseConsumerGroup", decimal(lane), group)
}
func (q *DistributedClient) DeleteConsumerGroup(ctx context.Context, lane int64, group string) error {
	return q.discard(ctx, "deleteConsumerGroup", decimal(lane), group)
}
func (q *DistributedClient) GroupInfo(ctx context.Context, key string) (Object, error) {
	return q.object(ctx, "groupInfo", key)
}
func (q *DistributedClient) GroupHibernation(ctx context.Context, key string) (Object, error) {
	return q.object(ctx, "groupHibernation", key)
}
func (q *DistributedClient) MaintainGroups(ctx context.Context, limit int) (Object, error) {
	return q.object(ctx, "maintainGroups", limit)
}
func (q *DistributedClient) LaneGroups(ctx context.Context, lane int64) ([]string, error) {
	return callJSON[[]string](q, ctx, "laneGroups", decimal(lane))
}
func (q *DistributedClient) GroupLanes(ctx context.Context, key string, after *int64, limit int) ([]int64, error) {
	p := Object{"limit": limit}
	if after != nil {
		p["after"] = *after
	}
	value, err := q.invoke(ctx, "groupLanes", key, p)
	if err != nil {
		return nil, err
	}
	rows, ok := value.([]any)
	if !ok {
		return nil, errReply
	}
	ids := make([]int64, len(rows))
	for i, row := range rows {
		switch n := row.(type) {
		case int64:
			ids[i] = n
		case float64:
			ids[i] = int64(n)
		default:
			return nil, errReply
		}
	}
	return ids, nil
}
func (q *DistributedClient) MaintainConsumerEvents(ctx context.Context, limit int) (int, error) {
	return callJSON[int](q, ctx, "maintainConsumerEvents", limit)
}
func (q *DistributedClient) RedriveEvents(ctx context.Context, lane int64, group string, ids []string) (int, error) {
	return callJSON[int](q, ctx, "redriveEvents", decimal(lane), group, ids)
}
func (q *DistributedClient) DiscardEvents(ctx context.Context, lane int64, group string, ids []string) (int, error) {
	return callJSON[int](q, ctx, "discardEvents", decimal(lane), group, ids)
}

// DeadLetters lists the newest first. Pass the last letter of a page as before to read the next one.
// An empty page is the end.
func (q *DistributedClient) DeadLetters(ctx context.Context, lane int64, group string, limit int, before ...Delivery) ([]Delivery, error) {
	rows, err := q.objects(ctx, "deadLetters", decimal(lane), group, limit, before)
	if err != nil {
		return nil, err
	}
	out := make([]Delivery, len(rows))
	for i, fields := range rows {
		d := &out[i]
		d.ID, _ = fields["eventId"].(string)
		d.Type, _ = fields["type"].(string)
		d.Payload, _ = fields["payload"].([]byte)
		d.Reason, _ = fields["reason"].(string)
		d.Worker, _ = fields["worker"].(string)
		d.ScheduledAt, _ = fields["scheduledAt"].(time.Time)
		d.ExpiresAt, _ = fields["expiresAt"].(time.Time)
		d.FailedAt, _ = fields["failedAt"].(time.Time)
		attempt, _ := fields["attempt"].(float64)
		d.Attempt = int(attempt)
		if cost := int(num(fields["cost"], 0)); cost > 0 {
			d.Fair = &Fair{str(fields["fairKey"]), cost}
		}
		if d.ID == "" || d.Type == "" || d.Reason == "" {
			return nil, errReply
		}
	}
	return out, nil
}

// deadHead lists a dead letter without its payload.
type deadHead struct {
	key       string
	at, bytes int64
	shard     int
}

func (h *deadHead) UnmarshalJSON(b []byte) error {
	return json.Unmarshal(b, &[]any{&h.key, &h.at, &h.bytes})
}

// Each shard lists its newest letters first. Only the merged page is worth its payloads.
func (q *DistributedClient) deadLetters(ctx context.Context, lane int64, group string, limit int, before ...Delivery) ([]Delivery, error) {
	if len(q.nodes) == 1 {
		return q.nodes[0].DeadLetters(ctx, lane, group, limit, before...)
	}
	head, err := deadPage(lane, group, limit, before)
	if err != nil {
		return nil, err
	}
	head["peek"] = true
	var newest []deadHead
	for start := 0; start < len(q.nodes); start += 16 {
		nodes := q.nodes[start:min(start+16, len(q.nodes))]
		heads := make([][]deadHead, len(nodes))
		_, err := scatter(len(nodes), func(i int) (int, error) {
			m, err := nodes[i].call(ctx, "e:dead", maps.Clone(head))
			if err != nil {
				return 0, err
			}
			if m.DecodeJSON(&heads[i]) != nil {
				return 0, errReply
			}
			for j := range heads[i] {
				heads[i][j].shard = start + i
			}
			return 0, nil
		})
		if err != nil {
			return nil, err
		}
		newest = append(newest, slices.Concat(heads...)...)
		// The index order, so that the last letter of a page continues every shard.
		slices.SortFunc(newest, func(x, y deadHead) int { return cmp.Compare(y.key, x.key) })
		newest = newest[:min(limit, len(newest))]
	}
	type page struct {
		keys   []string
		budget int64
	}
	pages := map[int]*page{}
	var shards []int
	remaining := int64(pageBytes)
	for _, h := range newest {
		if h.bytes > remaining && len(pages) > 0 {
			break
		}
		if pages[h.shard] == nil {
			pages[h.shard] = &page{}
			shards = append(shards, h.shard)
		}
		pages[h.shard].keys = append(pages[h.shard].keys, h.key)
		pages[h.shard].budget += h.bytes
		remaining -= h.bytes
	}
	found := make([][]Delivery, len(shards))
	_, err = scatter(len(shards), func(i int) (int, error) {
		node, p := q.nodes[shards[i]], pages[shards[i]]
		m, err := node.call(ctx, "e:dead", params{"lane": decimal(lane), "name": group, "limit": limit, "keys": p.keys, "budget": p.budget})
		if err != nil {
			return 0, err
		}
		found[i], err = node.deliveries(m, len(p.keys), true, nil)
		return 0, err
	})
	if err != nil {
		return nil, err
	}
	rows := slices.Concat(found...)
	slices.SortFunc(rows, func(x, y Delivery) int { return cmp.Or(y.FailedAt.Compare(x.FailedAt), cmp.Compare(y.ID, x.ID)) })
	return rows, nil
}
