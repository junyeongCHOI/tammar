# Fair consumption by key

Give each event a `fairKey`, such as a customer ID, and read with `fair: true`.
Customers then take turns, however much one of them has queued. Keys need no
registration, and their number has no limit.

```ts
await queue.createConsumerGroup(1, 'workers');
await queue.publishEvents(1, [
  { eventId: randomUUID(), type: 'mail.send', payload: big, fairKey: 'customer:a', cost: 500 },
  { eventId: randomUUID(), type: 'mail.send', payload: small, fairKey: 'customer:b' }
]);

const events = await queue.consumeEvents(1, 'workers', 100, { fair: true, maxCost: 1_000 });
await queue.ackEvents(1, 'workers', done.map(event => event.receipt));
await queue.releaseEvents(1, 'workers', unprocessed.map(event => event.receipt));
```

- **Cost.** `cost` is the size of an event, a whole number from 1 to 1,000,000. The default is 1. Shares follow the total cost, not the number of events. A customer with events of cost 10 gets one event for every ten that a customer with events of cost 1 gets.
- **Order.** Customers with events of the same cost go in the order their work arrived, and one that waits for its next turn is not held up by others that keep arriving. A customer that arrives waits for a few turns at most of those that always have work, so one with small events can pass an earlier one with large events.
- **Idle customers.** The others use the share of a customer without waiting events. An idle customer does not save up credit for later.
- **Cost without a key.** An event can have a `cost` and no `fairKey`. Every ordinary read then returns it like any other event.
- **Rate limits.** Limits of consumer groups, shared groups and quotas count the cost, whether or not the event has a key. With a capacity of 1,000 per second, a subscription claims events with a total cost of 1,000 each second. An event larger than the whole limit waits for an unused window and then takes all of it. Releasing or retrying an event does not refund the limit.
- **Limiting a read.** `maxCost` bounds the total cost of one read, next to the limit on the number of events. An event larger than `maxCost` is delivered alone, so it cannot block its customer.
- **Unused work.** `releaseEvents` gives back deliveries that you did not process. They become ready at once, use no attempt, and their cost returns to their customer. Failed deliveries that will be retried and deliveries that passed their ACK deadline return their cost too. A dead letter returns its cost when it is redriven. The cost of an event returns as a whole. Released events join the back of their customer's queue.
- **Scope.** Each subscription has its own shares. Events of one customer keep their order of publication or schedule within a shard, except for returned ones.

## Reading keyed events

Only fair reads return events with a `fairKey`, and fair reads return nothing
else. Run a separate reader if a subscription also receives events without a key.
A fair read covers immediate and due scheduled events together and ignores
`scheduled`. Each delivery and dead letter carries `fairKey` and `cost`.

`consumeEvent`, `consumeEvents`, `processEvents` and `runEventWorkers` accept
`fair` and `maxCost`. Block, page and fanout reads do not, and
`readyEventLanes` does not report lanes that hold only keyed events. Rate
limits, pauses, filters, retries, archives and persistence work as usual.

With several shards, each shard shares its own events fairly. Event IDs spread
every customer over all shards, so the shares even out for customers with many
events.

Upgrade every client and worker of a namespace before you publish events with a
`fairKey`. Earlier versions cannot read them.

Versions 1.10 and later sign events whose `fairKey` contains `|` differently. If you
use such keys, upgrade all publishers together. A retry of such an event across the
two versions fails with a conflicting event ID instead of counting as a duplicate.

## Frames and precision

With packing on, which is the default, up to 64 events of one customer in a
publish command share a frame. They must have the same type and schedule. Single
`publishEvent` calls that run at the same time share commands too. A frame takes its
turn as a whole, so shares can be off by one frame, up to 64 events of one customer.
The difference counts against that customer's next turns and does not add up.

Limits stay exact. `limit`, `maxCost` and rate limits take only a part of a frame if
the rest does not fit, and the other events keep their place.

Set `strictFair: true` on the queue that publishes to store every keyed event on its
own. Customers then alternate event by event. Readers need no setting, and one
namespace can hold both kinds.

| Server time per event | Publish | Read | ACK | Memory |
| --- | --- | --- | --- | --- |
| No key, packed | 0.6 µs | 0.3 µs | 0.1 µs | 304 B |
| `strictFair`, or one event per customer and command | 3.3 µs | 5 µs | 2.3 µs | 700–860 B |
| 4 events per customer and command | 2.8 µs | 2.3 µs | 0.9 µs | 526 B |
| 8 events per customer and command | 1.7 µs | 1.3 µs | 0.5 µs | 410 B |
| 64 events per customer and command | 0.6 µs | 0.4 µs | 0.2 µs | 314 B |

Measured with commands of 1,000 events, random 200-byte payloads and Valkey 9.2 on one
machine. Smaller reads cost more: with a limit of 10, a read costs 6 µs per event with
frames of 64 and 11 µs with `strictFair`. Reading customers that arrived one at a time costs
up to 2 µs more per event, and less if their keys go up in the order they arrived.

Frames help when customers publish several events per command. Prefer
`publishEvents` and `consumeEvents` over single calls. With several shards, event
IDs decide the shard, so `newEventIds` keeps the events of one call together. Events
with a `cost` and no `fairKey` always have records of their own.

## Other SDKs

| SDK | Publish | Read | Return |
| --- | --- | --- | --- |
| Python | `Event(..., fair_key="a", cost=5)` | `consume_events(lane, group, 100, fair=True, max_cost=1000)` | `release_events` |
| Go | `Event{Fair: &tammar.Fair{Key: "a", Cost: 5}}` | `ReadOptions{Fair: true, MaxCost: 1000}` | `ReleaseEvents` |
| Rust | `Event::new(id, kind, payload).fair("a", 5)` | `ReadOptions { fair: true, max_cost: Some(1000), ..Default::default() }`, or `consume_fair` on `Queue` | `release_events` |

For a cost without a key, use `Event(..., cost=5)` in Python, `&tammar.Fair{Cost: 5}`
in Go and `Event::new(id, kind, payload).with_cost(5)` in Rust. Upgrade every worker
before you publish the first event with a key or a cost.

To keep every keyed event on its own, pass `strict_fair=True` in Python,
`Extra: tammar.Object{"strictFair": true}` in Go and `"strictFair": true` in the options
of a Rust `DistributedQueue`.

## Replacing `configureFairConsume`

Earlier versions split a shared quota among 2 to 128 registered groups with
`configureFairConsume`. That method is gone. Before upgrading, call
`configureFairConsume(parent, null)` for each parent that used it. Its rate limit
then applies to all attached lanes together.
