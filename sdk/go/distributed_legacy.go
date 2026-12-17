package tammar

import (
	"context"
	"time"
)

// Legacy message and block operations use the same TTL convention as PublishEvents.
func expiry(ms int64, args ...any) []any {
	if ms == 0 {
		return args
	}
	return append(args, ms)
}
func timeoutMS(ms int64) int64 {
	if ms == 0 {
		return 900000
	}
	return ms
}
func prior(ticket Object) any {
	if ticket == nil {
		return nil
	}
	return ticket
}

func (q *DistributedClient) boolean(ctx context.Context, op string, args ...any) (bool, error) {
	v, err := q.invoke(ctx, op, args...)
	if err != nil {
		return false, err
	}
	b, ok := v.(bool)
	if !ok {
		return false, errReply
	}
	return b, nil
}

func (q *DistributedClient) PutOne(ctx context.Context, lane int64, id string, body []byte, at time.Time, ttlMS int64) (bool, error) {
	var scheduled any
	if !at.IsZero() {
		scheduled = at
	}
	return q.boolean(ctx, "putOne", expiry(ttlMS, decimal(lane), id, body, scheduled)...)
}
func (q *DistributedClient) Enqueue(ctx context.Context, lane int64, id, payload string, ttlMS int64) (bool, error) {
	return q.boolean(ctx, "enqueue", expiry(ttlMS, decimal(lane), id, payload)...)
}
func (q *DistributedClient) EnqueueBatch(ctx context.Context, lane int64, ids, payloads []string, ttlMS int64) (int, error) {
	return q.number(ctx, "enqueueBatch", expiry(ttlMS, decimal(lane), ids, payloads)...)
}
func (q *DistributedClient) EnqueueBuffered(ctx context.Context, lane int64, ids []string, bodies [][]byte, ttlMS int64) (int, error) {
	return q.number(ctx, "enqueueBuffered", expiry(ttlMS, decimal(lane), ids, bodies)...)
}
func (q *DistributedClient) EnqueueBlock(ctx context.Context, lane int64, id string, bodies [][]byte, ttlMS int64) (bool, error) {
	return q.boolean(ctx, "enqueueBlock", expiry(ttlMS, decimal(lane), id, bodies)...)
}
func (q *DistributedClient) SendAt(ctx context.Context, lane int64, id string, body []byte, at time.Time, ttlMS int64) (bool, error) {
	return q.boolean(ctx, "sendAt", expiry(ttlMS, decimal(lane), id, body, at)...)
}

// SendAtBatch accepts one time.Time for every row or a []time.Time in publication order.
func (q *DistributedClient) SendAtBatch(ctx context.Context, lane int64, ids []string, bodies [][]byte, at any, ttlMS int64) (int, error) {
	return q.number(ctx, "sendAtBatch", expiry(ttlMS, decimal(lane), ids, bodies, at)...)
}
func (q *DistributedClient) SendAtBlock(ctx context.Context, lane int64, id string, bodies [][]byte, at time.Time, ttlMS int64) (bool, error) {
	return q.boolean(ctx, "sendAtBlock", expiry(ttlMS, decimal(lane), id, bodies, at)...)
}
func (q *DistributedClient) TurnOne(ctx context.Context, lane int64, shard int, scheduled bool, previous Object, timeout int64) (Object, error) {
	return q.object(ctx, "turnOne", decimal(lane), shard, scheduled, prior(previous), timeoutMS(timeout))
}
func (q *DistributedClient) Turn(ctx context.Context, lane int64, previous Object, timeout int64) (Object, error) {
	return q.object(ctx, "turn", decimal(lane), prior(previous), timeoutMS(timeout))
}
func (q *DistributedClient) TurnShard(ctx context.Context, lane int64, shard int, previous Object, timeout int64) (Object, error) {
	return q.object(ctx, "turnShard", decimal(lane), shard, prior(previous), timeoutMS(timeout))
}
func (q *DistributedClient) Consume(ctx context.Context, lane int64, timeout int64) (Object, error) {
	return q.object(ctx, "consume", decimal(lane), timeoutMS(timeout))
}
func (q *DistributedClient) ConsumeBatch(ctx context.Context, lane int64, limit int, timeout int64) ([]Object, error) {
	return q.objects(ctx, "consumeBatch", decimal(lane), limit, timeoutMS(timeout))
}
func (q *DistributedClient) TurnBlockShard(ctx context.Context, lane int64, shard int, previous, options Object) (Object, error) {
	return q.object(ctx, "turnBlockShard", decimal(lane), shard, prior(previous), options)
}
func (q *DistributedClient) ConsumeBlock(ctx context.Context, lane int64, limit int, timeout int64) (Object, error) {
	return q.object(ctx, "consumeBlock", decimal(lane), limit, timeoutMS(timeout))
}
func optionalShard(shard *int, args ...any) []any {
	if shard != nil {
		return append(args, *shard)
	}
	return args
}
func (q *DistributedClient) ConsumeScheduled(ctx context.Context, lane int64, limit int, timeout int64, buffered bool, shard *int) (Object, error) {
	return q.object(ctx, "consumeScheduled", optionalShard(shard, decimal(lane), limit, timeoutMS(timeout), buffered)...)
}
func (q *DistributedClient) TurnScheduled(ctx context.Context, lane int64, previous Object, limit int, timeout int64, buffered bool, shard *int) (Object, error) {
	return q.object(ctx, "turnScheduled", optionalShard(shard, decimal(lane), prior(previous), limit, timeoutMS(timeout), buffered)...)
}
func (q *DistributedClient) ScheduleWaitMS(ctx context.Context, lane int64, buffered bool, shard *int, maxPollMS int) (int, error) {
	if maxPollMS == 0 {
		maxPollMS = 200
	}
	if maxPollMS < 1 || maxPollMS > 1000 {
		return 0, errInvalid
	}
	return q.number(ctx, "scheduleWaitMs", decimal(lane), buffered, shard, maxPollMS)
}
func (q *DistributedClient) WaitScheduled(ctx context.Context, lane int64, options Object) (Object, error) {
	return q.object(ctx, "waitScheduled", decimal(lane), options)
}

func (q *DistributedClient) AckOne(ctx context.Context, id, receipt string) (bool, error) {
	return q.boolean(ctx, "ackOne", id, receipt)
}
func (q *DistributedClient) FailOne(ctx context.Context, id, receipt, reason string) (bool, error) {
	return q.boolean(ctx, "failOne", id, receipt, reason)
}
func (q *DistributedClient) Ack(ctx context.Context, id, receipt string) (bool, error) {
	return q.boolean(ctx, "ack", id, receipt)
}
func (q *DistributedClient) Fail(ctx context.Context, id, receipt, reason string) (bool, error) {
	return q.boolean(ctx, "fail", id, receipt, reason)
}
func (q *DistributedClient) AckBatch(ctx context.Context, ids, receipts []string) (int, error) {
	return q.number(ctx, "ackBatch", ids, receipts)
}
func (q *DistributedClient) AckBlock(ctx context.Context, block Object) (bool, error) {
	return q.boolean(ctx, "ackBlock", block)
}
func (q *DistributedClient) AckItem(ctx context.Context, block Object, index int) (bool, error) {
	return q.boolean(ctx, "ackItem", block, index)
}
func (q *DistributedClient) FailItem(ctx context.Context, block Object, index int, reason string) (bool, error) {
	return q.boolean(ctx, "failItem", block, index, reason)
}
func (q *DistributedClient) MaintainLegacy(ctx context.Context, limit int) (int, error) {
	return q.number(ctx, "maintainLegacy", limit)
}
func (q *DistributedClient) LegacyDeadLetters(ctx context.Context, lane int64, limit int) ([]Object, error) {
	return q.objects(ctx, "legacyDeadLetters", decimal(lane), limit)
}
func (q *DistributedClient) DiscardLegacy(ctx context.Context, lane int64, id string) (bool, error) {
	return q.boolean(ctx, "discardLegacy", decimal(lane), id)
}

func (q *DistributedClient) ShardFor(ctx context.Context, id string) (int, error) {
	return q.number(ctx, "shardFor", id)
}
func (q *DistributedClient) RedriveEvent(ctx context.Context, lane int64, group, id string) (bool, error) {
	return q.boolean(ctx, "redriveEvent", decimal(lane), group, id)
}
func (q *DistributedClient) DiscardEvent(ctx context.Context, lane int64, group, id string) (bool, error) {
	return q.boolean(ctx, "discardEvent", decimal(lane), group, id)
}
