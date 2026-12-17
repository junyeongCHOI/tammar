# Fair consumption under a shared quota

Call `configureFairConsume(parent, children)` to reserve a share of a finite
shared limit for each of 2 to 128 child groups. A parent can be a quota created
with `setQuota` or a rate-limited group created with `createGroup`. Attach each
participating lane to the parent and exactly one of its configured child groups.

```ts
await queue.setQuota('shared', 60, 101);
await queue.createGroup('customer:alpha');
await queue.createGroup('customer:beta');
await queue.setLaneQuotas(10, ['shared']);
await queue.setLaneQuotas(20, ['shared']);
await queue.setLaneGroups(10, ['customer:alpha']);
await queue.setLaneGroups(20, ['customer:beta']);
await queue.configureFairConsume('shared', ['customer:alpha', 'customer:beta']);
```

In each 60-second window, one child group can claim up to 51 deliveries and the
other up to 50. The extra delivery rotates at window boundaries. If the parent
capacity is smaller than the number of children, some children receive zero in
a window and the available deliveries rotate among the children. Windows align
to Unix time, and unused shares expire at each boundary. A child keeps its
share when idle, paused, or temporarily without any lanes. That lets it start
consuming later in the window without another child having spent its share.

A share covers all lanes, workers, and subscriptions in that child. A delivery
to several subscribers charges one permit per recipient. Claims also satisfy
the parent limit and every other applicable quota and policy. A lane attached
to a fair parent with zero or multiple matching children can still accept
publications, but its claims wait until the lane matches exactly one child.
Changing a lane's group affects future claims. Earlier charges stay with the
child that incurred them.

With shards, each child's permits are divided among the shards. A busy shard
can borrow unspent permits for that same child from other shards. This uses the
existing quota transfer protocol and can require another poll after a short
claim, as with any shared quota.

Pass `null` to remove the fair allocation. A new allocation, including adding
or removing children, takes effect immediately when the current parent window
has no charges. After a parent has been charged, a change holds further parent
claims until the next window. This also applies when removing the allocation
or changing the limit of a rate-limited fair parent. A change to window width
uses the existing rate-change hold. Publishing and acknowledging remain
available during a hold. Calling `configureFairConsume` again with the same
children preserves the allocation and current balances.
