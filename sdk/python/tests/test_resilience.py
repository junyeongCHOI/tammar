"""Recovery of consumer groups, long dead-letter lists, worker pools and limits by cost."""
import asyncio
import unittest
from uuid import uuid4

from redis.asyncio import Redis
from redis.exceptions import ResponseError
from test_shards import URL

from tammar import DistributedQueue, Event, Queue, RuntimeFailure


def jobs(count, **options):
    return [Event(str(uuid4()), "job", b"body", **options) for _ in range(count)]


class Resilience(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis, self.namespace = Redis.from_url(URL), uuid4().hex
        self.addAsyncCleanup(self.redis.aclose)

    def queues(self, native=True):
        if native:
            yield Queue(URL, namespace=self.namespace + "n")
        for shards in (1, 3):
            yield self.open(shards)

    def open(self, shards, **options):
        return DistributedQueue([URL] * shards, namespace=f"{self.namespace}{shards}", maintenance_interval_ms=0, **options)

    async def lose(self):
        if keys := await self.redis.keys("*" + self.namespace + "*"):
            await self.redis.delete(*keys)

    async def test_groups_come_back_after_a_total_loss(self):
        calls = (lambda q: q.publish_events(1, jobs(9)), lambda q: q.publish_event(1, jobs(1)[0]),
                 lambda q: q.consume_events(1, "a", 9), lambda q: q.set_consumer_rate(1, "a", 100),
                 lambda q: asyncio.gather(*(q.publish_events(1, jobs(2)) for _ in range(9))))
        for q in self.queues():
            async with q:
                await q.create_consumer_group(1, "a", filters=["job"])
                await q.create_consumer_group(2, "b")
                await q.pause_consumer_group(2, "b")
                for call in calls:
                    await self.lose()
                    await call(q)
                    self.assertEqual(await q.publish_events(2, jobs(3)), 3)
                    self.assertEqual(await q.consume_events(2, "b", 9), [])
                # Only a loss brings a group back, not a deletion.
                await self.lose()
                await q.create_consumer_group(3, "c")
                await q.publish_events(1, jobs(1))
                other = self.open(q._width) if isinstance(q, DistributedQueue) else None
                if other:
                    async with other:
                        await other.delete_consumer_group(3, "c")
                    with self.assertRaises((RuntimeFailure, ResponseError)):
                        await q.publish_events(3, jobs(1))

    async def test_dead_letters_continue_past_one_page(self):
        for q in self.queues():
            async with q:
                await q.create_consumer_group(1, "a")
                events = jobs(1300)
                for i in range(0, 1300, 650):
                    await q.publish_events(1, events[i:i + 650])
                count = 0
                while count < 1300:
                    rows = await q.consume_events(1, "a", 1000)
                    count += len(rows)
                    await q.fail_events(1, "a", [row.receipt for row in rows], "no")
                for limit in (1000, 77):
                    seen, last = [], None
                    while page := await q.dead_letters(1, "a", limit, last):
                        seen += page
                        last = page[-1]
                    self.assertEqual(sorted(row.event_id for row in seen), sorted(e.event_id for e in events))

    async def test_a_pool_survives_failures_and_lost_data(self):
        for q in self.queues(native=False):
            async with q:
                await q.create_consumer_group(1, "a")
                stop, done, errors, calls = asyncio.Event(), set(), [], 0

                def handle(event):
                    nonlocal calls
                    calls += 1
                    if calls % 3 == 0:
                        raise ValueError("broken")
                    done.add(event.event_id)

                pool = asyncio.create_task(q.run_event_workers(
                    1, "a", handle, stop=stop, limit=8, idle_ms=1, max_idle_ms=5, on_error=errors.append))
                for _ in range(2):
                    await q.publish_events(1, jobs(60))
                    while len(done) < 40:
                        await asyncio.sleep(.005)
                    self.assertTrue(errors)
                    self.assertTrue(all(isinstance(e.__cause__, ValueError) for e in errors))
                    await self.lose()
                    # The idle pool alone brings the group back for a publisher that never declared it.
                    async with self.open(q._width) as publisher:
                        async with asyncio.timeout(5):
                            while True:
                                try:
                                    await publisher.publish_events(1, jobs(1))
                                    break
                                except RuntimeFailure:
                                    await asyncio.sleep(.01)
                    done.clear()
                    errors.clear()
                    calls = 0
                stop.set()
                await pool

    async def test_a_pool_stops_when_on_error_raises_or_arguments_are_invalid(self):
        async with self.open(1) as q:
            await q.create_consumer_group(1, "a")
            await q.publish_events(1, jobs(1))

            def stop(error):
                raise LookupError("stop")

            with self.assertRaises(LookupError):
                await q.run_event_workers(1, "a", lambda event: 1 / 0, on_error=stop)
            for options in (dict(limit=0), dict(max_in_flight=0), dict(max_cost=1)):
                with self.assertRaises(ValueError):
                    await q.run_event_workers(1, "a", print, **options)

    async def test_a_pool_holds_at_most_max_in_flight(self):
        async with self.open(1) as q:
            await q.create_consumer_group(1, "a")
            await q.publish_events(1, jobs(200))
            stop, most, active, parallel, done = asyncio.Event(), 0, 0, 0, 0

            async def handle(event):
                nonlocal most, active, parallel, done
                active += 1
                parallel = max(parallel, active)
                most = max(most, (await q.storage_stats())["timers"])
                active -= 1
                done += 1
                if done == 200:
                    stop.set()

            await q.run_event_workers(1, "a", handle, stop=stop, min_workers=4, max_workers=4, limit=16,
                                      concurrency=16, max_in_flight=40)
            self.assertLessEqual(most, 40)
            self.assertTrue(16 < parallel <= 40, parallel)

    async def test_limits_count_the_cost(self):
        for q in self.queues():
            async with q:
                await q.create_consumer_group(1, "a", capacity=100, window_seconds=86400)
                await q.publish_events(1, [*jobs(20, cost=7), *jobs(1)])
                await asyncio.gather(*(q.publish_event(1, e) for e in jobs(5, cost=7)))
                rows = []
                for _ in range(20):
                    rows += await q.consume_events(1, "a", 100)
                self.assertGreater(sum(row.cost or 1 for row in rows), 93)
                self.assertLessEqual(sum(row.cost or 1 for row in rows), 100)
                self.assertEqual({(row.type, row.fair_key) for row in rows}, {("job", None)})

    async def test_a_demoted_primary_is_left(self):
        async def serve(reader, writer):
            nonlocal connections
            connections += 1
            while line := await reader.readline():
                args = []
                for _ in range(int(line[1:])):
                    args.append(await reader.readexactly(int((await reader.readline())[1:]) + 2))
                writer.write(b"-READONLY You can't write against a read only replica.\r\n"
                             if args[0].upper().startswith(b"EVAL") else b"+OK\r\n")
            writer.close()

        connections = 0
        async with await asyncio.start_server(serve, "127.0.0.1", 0) as server:
            q = Queue(f"redis://127.0.0.1:{server.sockets[0].getsockname()[1]}")
            for expected in (1, 2):
                with self.assertRaises(ResponseError):
                    await q.storage_stats()
                self.assertEqual(connections, expected)
            await q.aclose()


if __name__ == "__main__":
    unittest.main()
