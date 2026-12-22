"""A server over maxmemory. The limit is server-wide, so run this file alone."""
import asyncio
import unittest
from uuid import uuid4

from redis.asyncio import Redis
from test_shards import URL, jobs

from tammar import DistributedQueue, RuntimeFailure


class FullServer(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = Redis.from_url(URL)
        self.addAsyncCleanup(self.redis.aclose)
        self.addAsyncCleanup(self.limit, 0)

    async def limit(self, size):
        await self.redis.config_set("maxmemory", size)

    def open(self, shards, **options):
        q = DistributedQueue([URL] * shards, namespace=uuid4().hex, maintenance_interval_ms=0, **options)
        self.addAsyncCleanup(q.aclose)
        return q

    async def drain(self, q, group):
        count = 0
        while rows := await q.consume_events(1, group, 64):
            count += await q.ack_events(1, group, [row.receipt for row in rows])
        return count

    async def test_a_refused_publish_has_a_known_outcome(self):
        for shards in (1, 2):
            q = self.open(shards)
            await q.create_consumer_group(1, "g")
            await q.publish_events(1, jobs(8))
            refused = jobs(8)
            await self.limit(1)
            for call in (q.publish_event(1, refused[0]), q.publish_events(1, refused)):
                with self.subTest(shards=shards), self.assertRaisesRegex(RuntimeFailure, "maxmemory"):
                    await call
            self.assertEqual(await self.drain(q, "g"), 8)
            await self.limit(0)
            self.assertEqual(await q.publish_events(1, refused), 8)

    async def test_settings_change_and_shards_lend_their_quota(self):
        for shards in (1, 4):
            with self.subTest(shards=shards):
                q = self.open(shards)
                await q.create_group("customer:a", 400)
                await q.create_consumer_group(1, "a", capacity=400, window_seconds=3600)
                await q.create_consumer_group(1, "b")
                await q.publish_events(1, jobs(400))
                await self.limit(1)
                await q.pause_consumer_group(1, "b")
                self.assertEqual(await q.consume_events(1, "b", 64), [])
                await q.resume_consumer_group(1, "b")
                await q.pause_group("customer:a")
                await q.resume_group("customer:a")
                await q.set_group_rate("customer:a", 500)
                # Shards with more than their share of the jobs borrow quota from the others.
                self.assertEqual([await self.drain(q, group) for group in "ab"], [400, 400])
                await q.create_consumer_group(1, "c")
                await q.delete_consumer_group(1, "b")
                await self.limit(0)
                self.assertEqual((await q.group_info("customer:a"))["capacity"], 500)

    async def test_a_lost_shard_returns_with_one_connection(self):
        q = self.open(4, max_connections=1)
        await q.create_consumer_group(1, "a")
        await q.publish_events(1, jobs(64))
        await self.limit(1)
        await self.redis.delete(*await self.redis.keys(q._nodes[1].prefix + "*"))
        left = await asyncio.wait_for(self.drain(q, "a"), 10)
        await self.limit(0)
        self.assertTrue(0 < left < 64)
        self.assertEqual(await q.publish_events(1, jobs(64)), 64)


if __name__ == "__main__":
    unittest.main()
