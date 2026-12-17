package tammar

import "context"

// Block and page objects retain the original engine's receipt state through opaque handles.
func (q *DistributedClient) ConsumeEventBlocks(ctx context.Context, lane int64, group string, limit int, o ReadOptions) ([]Object, error) {
	return q.objects(ctx, "consumeEventBlocks", decimal(lane), group, limit, readFields(o))
}
func (q *DistributedClient) AckEventBlocks(ctx context.Context, lane int64, group string, blocks any) (int, error) {
	return q.number(ctx, "ackEventBlocks", decimal(lane), group, blocks)
}
func (q *DistributedClient) TurnEventBlocks(ctx context.Context, lane int64, group string, previous any, limit int, o ReadOptions) (Object, error) {
	if previous == nil {
		previous = []any{}
	}
	return q.object(ctx, "turnEventBlocks", decimal(lane), group, previous, limit, readFields(o))
}
func (q *DistributedClient) ReadyEventLanes(ctx context.Context, lanes []int64, group string, options Object) ([]Object, error) {
	return q.objects(ctx, "readyEventLanes", lanes, group, options)
}
func (q *DistributedClient) ConsumeEventPages(ctx context.Context, group string, routes any, limit int, options Object) ([]Object, error) {
	return q.objects(ctx, "consumeEventPages", group, routes, limit, options)
}
func (q *DistributedClient) TurnEventPages(ctx context.Context, group string, previous any, routes any, limit int, options Object) (Object, error) {
	if previous == nil {
		previous = []any{}
	}
	return q.object(ctx, "turnEventPages", group, previous, routes, limit, options)
}
func (q *DistributedClient) AckEventPages(ctx context.Context, group string, pages any) (int, error) {
	return q.number(ctx, "ackEventPages", group, pages)
}
func (q *DistributedClient) ConsumeFanoutBlocks(ctx context.Context, lane int64, limit int, o ReadOptions) (Object, error) {
	return q.object(ctx, "consumeFanoutBlocks", decimal(lane), limit, readFields(o))
}
func (q *DistributedClient) AckFanoutBlocks(ctx context.Context, lane int64, blocks any) (int, error) {
	return q.number(ctx, "ackFanoutBlocks", decimal(lane), blocks)
}
func (q *DistributedClient) ConsumeReadyFanoutBlocks(ctx context.Context, limit int, options Object) (Object, error) {
	return q.object(ctx, "consumeReadyFanoutBlocks", limit, options)
}
func (q *DistributedClient) ConsumeReadyFanoutPages(ctx context.Context, limit int, options Object) ([]Object, error) {
	return q.objects(ctx, "consumeReadyFanoutPages", limit, options)
}
func (q *DistributedClient) AckReadyFanoutPages(ctx context.Context, pages any) (int, error) {
	return q.number(ctx, "ackReadyFanoutPages", pages)
}
func (q *DistributedClient) TurnReadyFanoutPages(ctx context.Context, previous any, limit int, options Object) (Object, error) {
	if previous == nil {
		previous = []any{}
	}
	return q.object(ctx, "turnReadyFanoutPages", previous, limit, options)
}
func (q *DistributedClient) TurnEvent(ctx context.Context, lane int64, group string, previous *string, o ReadOptions) (Object, error) {
	return q.object(ctx, "turnEvent", decimal(lane), group, previous, readFields(o))
}
func (q *DistributedClient) TurnFanout(ctx context.Context, lane int64, previous *string, o ReadOptions) (Object, error) {
	return q.object(ctx, "turnFanout", decimal(lane), previous, readFields(o))
}
