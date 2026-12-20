package tammar

import (
	"context"
	"time"
)

type BatchOptions struct {
	MaxEvents int           // 1..1000. Default 512.
	MaxWait   time.Duration // Default one millisecond from the first event.
}

// PublishStream batches a bounded channel using one timer and one in-flight publish.
// Transfer payload ownership when sending. Close the channel to flush the tail.
// On cancellation or error, only confirmed inserts count toward the result.
func (q *Client) PublishStream(ctx context.Context, lane int64, source <-chan Event, ttlMS int64, o BatchOptions) (int64, error) {
	return publishStream(ctx, lane, source, ttlMS, o, q.PublishEvents)
}

func (q *DistributedClient) PublishStream(ctx context.Context, lane int64, source <-chan Event, ttlMS int64, o BatchOptions) (int64, error) {
	return publishStream(ctx, lane, source, ttlMS, o, q.PublishEvents)
}

// PublishStreamWithRequiredGroups checks the subscriptions on every batch.
// Earlier batches stay published if a later check fails.
func (q *Client) PublishStreamWithRequiredGroups(ctx context.Context, lane int64, source <-chan Event, ttlMS int64, o BatchOptions, requiredGroups []string) (int64, error) {
	groups, err := publicationRequirements(requiredGroups)
	if err != nil {
		return 0, err
	}
	return publishStream(ctx, lane, source, ttlMS, o, func(ctx context.Context, lane int64, events []Event, ttl int64) (int, error) {
		return q.publish(ctx, lane, events, ttl, nil, nil, groups)
	})
}

// PublishStreamWithRequiredGroups checks every batch on its destination shards.
func (q *DistributedClient) PublishStreamWithRequiredGroups(ctx context.Context, lane int64, source <-chan Event, ttlMS int64, o BatchOptions, requiredGroups []string) (int64, error) {
	groups, err := publicationRequirements(requiredGroups)
	if err != nil {
		return 0, err
	}
	return publishStream(ctx, lane, source, ttlMS, o, func(ctx context.Context, lane int64, events []Event, ttl int64) (int, error) {
		return q.publishEvents(ctx, lane, events, ttl, groups)
	})
}

func publishStream(ctx context.Context, lane int64, source <-chan Event, ttlMS int64, o BatchOptions, publish func(context.Context, int64, []Event, int64) (int, error)) (int64, error) {
	if o.MaxEvents == 0 {
		o.MaxEvents = 512
	}
	if o.MaxWait == 0 {
		o.MaxWait = time.Millisecond
	}
	if source == nil || !validCount(o.MaxEvents) || o.MaxWait < 0 || ttlMS < 0 || ttlMS > maxMS {
		return 0, errInvalid
	}
	batch := make([]Event, 0, o.MaxEvents)
	timer := time.NewTimer(o.MaxWait)
	defer timer.Stop()
	var total int64
	for {
		select {
		case <-ctx.Done():
			return total, ctx.Err()
		case first, ok := <-source:
			if !ok {
				return total, nil
			}
			batch = append(batch, first)
		}
		timer.Reset(o.MaxWait)
		size := len(batch[0].Payload)
		closed := false
	collect:
		for len(batch) < o.MaxEvents && size < maxBytes {
			select {
			case <-ctx.Done():
				return total, ctx.Err()
			case <-timer.C:
				break collect
			case e, ok := <-source:
				if !ok {
					closed = true
					break collect
				}
				size += len(e.Payload)
				batch = append(batch, e)
			}
		}
		n, err := publish(ctx, lane, batch, ttlMS)
		total += int64(n)
		if err != nil || closed {
			return total, err
		}
		clear(batch)
		batch = batch[:0]
	}
}
