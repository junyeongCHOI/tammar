"""Fair consumption by key. The TypeScript suite covers the shared script in depth."""
import asyncio
import unittest
from collections import Counter
from dataclasses import replace
from uuid import uuid4

from redis.asyncio import Redis
from test_shards import URL

from tammar import DistributedQueue, Event, MemoryPersistenceStore, Queue

FAIR = dict(fair=True)


def jobs(count, key=None, cost=1, **options):
    return [Event(str(uuid4()), "job.run", b"body", fair_key=key, cost=cost, **options) for _ in range(count)]


def keys(rows):
    return Counter(row.fair_key for row in rows)


class Fair(unittest.IsolatedAsyncioTestCase):
    def queues(self, **options):
        namespace = uuid4().hex
        yield Queue(URL, namespace=namespace + "n", **options)
        for shards in (1, 3):
            yield DistributedQueue([URL] * shards, namespace=f"{namespace}{shards}", maintenance_interval_ms=0)

    async def test_customers_alternate_by_cost(self):
        for q in self.queues():
            async with q:
                await q.create_consumer_group(1, "g")
                await q.publish_events(1, [*jobs(300, "큰|2|고객", 2), *jobs(60, "b", 1), *jobs(5)])
                await asyncio.gather(*(q.publish_event(1, e) for e in jobs(60, "b", 1)))
                rows = []
                for _ in range(9):
                    page = await q.consume_events(1, "g", 100, max_cost=20, **FAIR)
                    self.assertLessEqual(sum(row.cost for row in page), 20)
                    rows += page
                costs = Counter()
                for row in rows:
                    costs[row.fair_key] += row.cost
                    self.assertEqual(row.type, "job.run")
                # A read of 20 can take one customer's turn on each shard.
                self.assertLessEqual(abs(costs["b"] - costs["큰|2|고객"]), 4 + 20 * getattr(q, "_width", 1))
                self.assertEqual(await q.ack_events(1, "g", [row.receipt for row in rows]), len(rows))
                plain = await q.consume_events(1, "g", 100)
                self.assertEqual([row.fair_key for row in plain], [None] * len(plain))

    async def test_a_separator_in_a_key_does_not_hide_a_conflict(self):
        for q in self.queues():
            async with q:
                await q.create_consumer_group(1, "g")
                event = Event(str(uuid4()), "job.run", b"x", fair_key="a|false")
                self.assertTrue(await q.publish_event(1, event))
                self.assertFalse(await q.publish_event(1, event))
                with self.assertRaisesRegex(Exception, "conflict"):
                    await q.publish_event(1, replace(event, fair_key="a", payload=b"false|x"))

    async def test_release_gives_the_cost_back_without_an_attempt(self):
        for q in self.queues():
            async with q:
                await q.create_consumer_group(1, "g")
                event = jobs(1, "a", 3)[0]
                self.assertTrue(await q.publish_event(1, event))
                self.assertFalse(await q.publish_event(1, event))
                self.assertEqual(await q.publish_events(1, [event, *jobs(1, "b")]), 1)
                rows = [row for _ in range(3) for row in await q.consume_events(1, "g", 9, **FAIR)]
                self.assertEqual(len(rows), 2)
                self.assertEqual(await q.release_events(1, "g", [row.receipt for row in rows]), 2)
                rows = [row for _ in range(3) for row in await q.consume_events(1, "g", 9, **FAIR)]
                self.assertEqual([row.attempt for row in rows], [1, 1])
                await q.fail_events(1, "g", [row.receipt for row in rows], "no")
                dead = await q.dead_letters(1, "g")
                self.assertEqual({(row.type, row.fair_key, row.cost) for row in dead},
                                 {("job.run", "a", 3), ("job.run", "b", 1)})

    async def test_frames_of_one_customer(self):
        variants = [dict(grace=grace, strict=strict) for grace in (0, 60000) for strict in (False, True)]
        for v in variants:
            namespace = uuid4().hex
            for q in (Queue(URL, namespace=namespace, completion_grace_ms=v["grace"], strict_fair=v["strict"]),
                      DistributedQueue([URL] * 3, namespace=namespace + "s", maintenance_interval_ms=0,
                                       completion_grace_ms=v["grace"], strict_fair=v["strict"])):
                async with q:
                    await q.create_consumer_group(1, "g", max_retries=1, retry_delay_ms=0)
                    at = 1700000000000
                    events = [*jobs(150, "a"), *jobs(70, "나", 3), *jobs(30, "나", scheduled_at_ms=at), *jobs(1, "c")]
                    events = [replace(e, payload=e.event_id.encode(), cost=e.cost + i % 3) for i, e in enumerate(events)]
                    self.assertEqual(await q.publish_events(1, events[:200]), 200)
                    self.assertEqual(await q.publish_events(1, events[:200]), 0)
                    self.assertEqual(await q.publish_events(1, events), 51)
                    with self.assertRaises(Exception):
                        await q.publish_events(1, [replace(events[3], cost=99), *events[4:9]])
                    with self.assertRaises(Exception):
                        await q.publish_events(1, jobs(5, "a"), required_groups=["missing"])
                    self.assertEqual((await q.storage_stats())["bodies"] > 90, v["strict"])
                    seen, failed, idle = {}, 0, 0
                    while idle < 3:
                        rows = await q.consume_events(1, "g", 50, max_cost=90, **FAIR)
                        self.assertLessEqual(sum(row.cost for row in rows), 90)
                        idle = 0 if rows else idle + 1
                        back = [row.receipt for row in rows[:5]] if not failed else []
                        failed += len(back)
                        if back:
                            self.assertEqual(await q.fail_events(1, "g", back, "no"), len(back))
                        done = rows[len(back):]
                        if done:
                            self.assertEqual(await q.ack_events(1, "g", [row.receipt for row in done]), len(done))
                        for row in done:
                            seen[row.event_id] = (row.type, row.payload, row.scheduled_at_ms, row.fair_key, row.cost)
                    self.assertEqual(seen, {e.event_id: (e.type, e.payload, e.scheduled_at_ms, e.fair_key, e.cost)
                                            for e in events})

    async def test_expired_frames_keep_key_and_cost(self):
        for q in self.queues():
            async with q:
                await q.create_consumer_group(1, "g", required=True)
                events = [replace(e, cost=1 + i) for i, e in enumerate(jobs(20, "a"))]
                await asyncio.gather(*(q.publish_event(1, e, ttl_ms=20) for e in events))
                await asyncio.sleep(.05)
                for _ in range(3):
                    self.assertEqual(await q.consume_events(1, "g", 100, **FAIR), [])
                dead = await q.dead_letters(1, "g", 100)
                self.assertEqual({(row.event_id, row.type, row.fair_key, row.cost) for row in dead},
                                 {(e.event_id, e.type, e.fair_key, e.cost) for e in events})

    async def test_invalid_options(self):
        for options in (dict(key="a", cost=0), dict(key=" a"), dict(key=""), dict(cost=1000001)):
            with self.assertRaises(ValueError):
                jobs(1, **options)
        for q in self.queues():
            async with q:
                with self.assertRaises(ValueError):
                    await q.consume_events(1, "g", 1, max_cost=1)

    async def test_handlers_and_dynamic_calls(self):
        async with DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=0) as q:
            await q.create_consumer_group(1, "g")
            row = dict(eventId=str(uuid4()), type="job", payload=b"x", fairKey="a", cost=4)
            self.assertTrue(await q.invoke("publishEvent", 1, row))
            found = await q.invoke("consumeEvent", 1, "g", dict(fair=True, maxCost=9))
            self.assertEqual((found["type"], found["fairKey"], found["cost"]), ("job", "a", 4))
            await q.publish_events(1, jobs(6, "a"))
            seen = []
            self.assertEqual(await q.process_events(1, "g", seen.append, max_cost=4, **FAIR), 4)
            self.assertEqual(keys(seen), {"a": 4})

    async def test_saved_customers_come_back(self):
        redis, namespace, store = Redis.from_url(URL), uuid4().hex, MemoryPersistenceStore()
        self.addAsyncCleanup(redis.aclose)
        options = dict(namespace=namespace, maintenance_interval_ms=0, persistence=dict(store=store, ageMs=1))
        async with DistributedQueue([URL], **options) as q:
            await q.create_consumer_group(1, "g")
            await q.maintain_persistence()
            for sweep in (False, True):
                await q.publish_events(1, [*jobs(20, "고객-가", 2), *jobs(3, "고객-나"), *jobs(2)])
                await asyncio.sleep(.01)
                await q.maintain_persistence(sweep=sweep)
            await redis.delete(*await redis.keys("*" + namespace + "*"))
        async with DistributedQueue([URL], **options) as q:
            await q.create_consumer_group(1, "g")
            await q.maintain_persistence()
            self.assertEqual(keys(await q.consume_events(1, "g", 100, **FAIR)), {"고객-가": 40, "고객-나": 6})
            self.assertEqual(len(await q.consume_events(1, "g", 100)), 4)


if __name__ == "__main__":
    unittest.main()
