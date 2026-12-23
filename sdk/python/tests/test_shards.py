"""Idle polls, background checks and recovery across logical shards."""
import asyncio
import os
import threading
import unittest
from time import monotonic, time_ns
from unittest.mock import patch
from uuid import uuid4

import orjson
from redis.asyncio import Redis

from tammar import DistributedQueue, Event, _router
from tammar._probes import DUE

URL = os.environ.get("VALKEY_URL", "redis://127.0.0.1:6379")


def jobs(count):
    return [Event(str(uuid4()), "job", b"body") for _ in range(count)]


class IdlePolls(unittest.IsolatedAsyncioTestCase):
    async def test_an_empty_poll_asks_the_later_shards_together(self):
        async with DistributedQueue([URL] * 32, namespace=uuid4().hex, maintenance_interval_ms=0) as q:
            await q.create_consumer_group(1, "g")
            evaluate, trips, asked = _router._eval, [], 0

            async def count(client, source, keys, *args):
                nonlocal asked
                asked += 1
                trips.append((source is DUE, asked))
                try:
                    return await evaluate(client, source, keys, *args)
                finally:
                    asked -= 1

            with patch.object(_router, "_eval", count):
                self.assertEqual(await q.consume_events(1, "g", 64), [])
            # Two claims, then 2, 4, 8 and 16 shards at once.
            self.assertEqual(trips, [(False, 1), (False, 1), *((True, i) for n in (2, 4, 8, 16) for i in range(1, n + 1))])

    async def test_one_poll_finds_due_work_on_any_shard(self):
        async def page(q, **options):
            return [e.event_id for e in await q.consume_events(1, "a", 64, **options)]

        async def joint(q):
            return [uid for block in (await q.consume_fanout_blocks(1, 64))["blocks"] for uid in block["eventIds"]]

        async def single(q):
            event = await q.consume_event(1, "a")
            return [event.event_id] if event else []

        async def fanout(q):
            event = (await q.turn_fanout(1))["event"]
            return [event["eventId"]] if event else []

        async def ready(q):
            pages = await q.consume_ready_fanout_pages(64)
            return [uid for page in pages for block in page["blocks"] for uid in block["eventIds"]]

        groups = dict(fanout_groups=["a", "b"], completion_grace_ms=0)
        compact = dict(auto_batch=False, fast_single=True, completion_grace_ms=0)
        for name, poll, options in (("page", page, {}), ("scheduled", lambda q: page(q, scheduled=True), {}),
                                    ("single", single, {}), ("compact", single, compact), ("joint", joint, groups),
                                    ("fanout", fanout, groups | compact), ("ready", ready, dict(groups, ready_fanout=True))):
            async with DistributedQueue([URL] * 8, namespace=uuid4().hex, maintenance_interval_ms=0, **options) as q:
                for group in ("a", "b"):
                    await q.create_consumer_group(1, group)
                for shard in range(8):
                    uid = await q.generate_shard_id(shard, 8)
                    due = time_ns() // 1000000 - 1000 if name == "scheduled" else None
                    await q.publish_event(1, Event(uid, "job", b"body", due))
                    with self.subTest(name=name, shard=shard):
                        self.assertEqual(await poll(q), [uid])
                        self.assertEqual(await poll(q), [])

    async def test_a_poll_finds_expired_leases_on_any_shard(self):
        async with DistributedQueue([URL] * 8, namespace=uuid4().hex, maintenance_interval_ms=0) as q:
            await q.create_consumer_group(1, "g", ack_timeout_ms=200, retry_delay_ms=0, max_retries=9)
            for shard in range(8):
                uid = await q.generate_shard_id(shard, 8)
                await q.publish_event(1, Event(uid, "job", b"body"))
                self.assertEqual([e.event_id for e in await q.consume_events(1, "g", 64)], [uid])
                await asyncio.sleep(.21)
                again, = await q.consume_events(1, "g", 64)
                self.assertEqual((again.event_id, again.attempt), (uid, 2))
                self.assertTrue(await q.ack_event(1, "g", again.receipt))


class IdleChecks(unittest.IsolatedAsyncioTestCase):
    async def test_quiet_shards_are_checked_less_often_but_on_time_for_the_next_deadline(self):
        async with DistributedQueue([URL] * 4, namespace=uuid4().hex, maintenance_interval_ms=20) as q:
            await q.create_consumer_group(1, "g", ack_timeout_ms=500, max_retries=1, retry_delay_ms=0)
            evaluate, scripts = _router._eval, 0

            async def count(*args):
                nonlocal scripts
                scripts += 1
                return await evaluate(*args)

            start = monotonic()
            with patch.object(_router, "_eval", count):
                await asyncio.sleep(.4)
            # A shard is checked after 20, 40, 80 and 160 ms, then every 320 ms.
            self.assertTrue(4 <= scripts <= 4 * (5 + (monotonic() - start) / .32), f"{scripts} scripts")
            await q.publish_event(1, Event(await q.generate_shard_id(2, 4), "job", b"body"))
            claimed = await q.consume_event(1, "g")
            # Nobody polls. The check that saw the lease returns when it expires.
            await asyncio.sleep(claimed.ack_due_at_ms / 1000 - time_ns() / 1e9 + .08)
            self.assertEqual((await q.storage_stats())["ready"], 1)

    async def test_the_timer_sweeps_every_kind_of_due_work(self):
        async with DistributedQueue([URL] * 2, namespace=uuid4().hex, maintenance_interval_ms=10,
                                    persistent_history=True, completion_grace_ms=1) as q:
            # An event lease, finished IDs, a paused group and a job lease, none of which another call settles.
            await q.create_consumer_group(1, "g", ack_timeout_ms=30, max_retries=1, retry_delay_ms=0)
            for shard in range(2):
                for left in (False, True):
                    await q.publish_event(1, Event(await q.generate_shard_id(shard, 2), "job", b"body"))
                    event = await q.consume_event(1, "g")
                    self.assertTrue(left or await q.ack_event(1, "g", event.receipt))
            await q.create_group("customer:k")
            await q.set_lane_groups(2, ["customer:k"])
            await q.set_group_hibernation("customer:k", 1)
            await q.pause_group("customer:k")
            await q.enqueue(3, str(uuid4()), "text")
            self.assertIsNotNone(await q.consume(3, timeout_ms=30))

            async def settled():
                stats = await q.storage_stats()
                phase = (await q.group_hibernation("customer:k"))["phase"]
                return stats["ready"], stats["history"], phase, len(await q.legacy_dead_letters(3))

            for _ in range(200):
                if (now := await settled()) == (2, 0, "HIBERNATED", 1):
                    break
                await asyncio.sleep(.02)
            self.assertEqual(now, (2, 0, "HIBERNATED", 1))

    async def test_a_retention_timer_with_nothing_to_do_slows_down_until_a_policy_changes(self):
        async with DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=10, retention={}) as q:
            await q.create_consumer_group(1, "g", required=True, ack_timeout_ms=1)
            local, sweeps = q._local, 0

            async def count(index, op, *args, **options):
                nonlocal sweeps
                sweeps += op == "r:next"
                return await local(index, op, *args, **options)

            q._local = count
            await asyncio.sleep(.6)
            self.assertTrue(0 < sweeps <= 30, f"{sweeps} sweeps")
            await q.publish_event(1, Event(str(uuid4()), "job", b"body"))
            await q.consume_event(1, "g")
            await q.set_retention(dict(kind="dlq", lane=1, group="g"), dict(action="discard", after_ms=0))
            for _ in range(200):
                if not (await q.storage_stats())["bodies"]:
                    break
                await asyncio.sleep(.01)
            self.assertEqual((await q.storage_stats())["bodies"], 0)


class Retention(unittest.IsolatedAsyncioTestCase):
    async def test_one_timer_sweep_clears_every_due_policy_however_many_are_idle(self):
        for policies, due in ((24, 24), (150, 1)):
            async with DistributedQueue([URL] * 2, namespace=uuid4().hex, maintenance_interval_ms=0,
                                        completion_grace_ms=0) as q:
                for lane in range(1, policies + 1):
                    await q.create_consumer_group(lane, "g", required=True, ack_timeout_ms=1)
                    await q.set_retention(dict(kind="dlq", lane=lane, group="g"), dict(action="discard", after_ms=0))
                for lane in range(policies, policies - due, -1):
                    await q.publish_events(lane, [Event(await q.generate_shard_id(i, 2), "job", b"body") for i in (0, 1)])
                    claimed = 0
                    while claimed < 2:
                        claimed += len(await q.consume_events(lane, "g", 8))
                await asyncio.sleep(.01)
                await q.maintain_consumer_events()
                with self.subTest(policies=policies, due=due):
                    self.assertEqual((await q.storage_stats())["dead"], 2 * due)
                    # A manual sweep keeps its page limit.
                    self.assertEqual((await q.maintain_retention(1))["discarded"], 1)
                    await q._maintenance_tick()
                    self.assertEqual((await q.storage_stats())["dead"], 0)

    async def test_closing_stops_an_archive_sweep_and_leaves_the_rest_queued(self):
        for finishes in (False, True):
            namespace, archived, writes, errors = uuid4().hex, set(), 0, []
            writing, blocked = asyncio.Event(), asyncio.Event()

            class Sink:
                async def write_page(self, page):
                    nonlocal writes
                    writes += 1
                    rows = [row["id"] async for row in page["records"]]
                    writing.set()
                    try:
                        await blocked.wait()
                    except asyncio.CancelledError:
                        if not finishes:
                            raise
                    archived.update(rows)
                    return {"key": "page", "checksumSHA256": "checksum"}

            settings = dict(namespace=namespace, retention={"sink": Sink(), "page_size": 16}, on_idle_error=errors.append)
            q = DistributedQueue([URL], maintenance_interval_ms=10, **settings)
            await q.create_consumer_group(1, "g", required=True, ack_timeout_ms=1)
            events = [Event(str(uuid4()), "job", b"body") for _ in range(64)]
            await q.publish_events(1, events)
            self.assertEqual(len(await q.consume_events(1, "g", 64)), 64)
            await q.set_retention(dict(kind="dlq", lane=1, group="g"), dict(action="archive", after_ms=0))
            await writing.wait()
            with self.subTest(finishes=finishes):
                try:
                    await asyncio.wait_for(asyncio.shield(q.aclose()), 2)
                finally:
                    blocked.set()
                self.assertEqual((writes, len(archived), errors), (1, 16 if finishes else 0, []))
                async with DistributedQueue([URL], maintenance_interval_ms=0, **settings) as peer:
                    await peer.maintain_retention()
                    self.assertEqual(archived, {e.event_id for e in events})
                    self.assertEqual((await peer.storage_stats())["dead"], 0)

    async def test_closing_drops_a_slow_s3_upload(self):
        writing, blocked, puts = threading.Event(), threading.Event(), 0

        class Client:
            def put_object(self, **_):
                nonlocal puts
                puts += 1
                writing.set()
                blocked.wait(10)
                raise ConnectionError("Too late")

            def head_object(self, **_):
                raise ConnectionError("Too late")

        q = DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=10,
                             s3=dict(bucket="b", client=Client(), bundle_wait_ms=0))
        await q.create_consumer_group(1, "g", required=True, ack_timeout_ms=1)
        await q.publish_events(1, [Event(str(uuid4()), "job", b"body") for _ in range(8)])
        self.assertEqual(len(await q.consume_events(1, "g", 8)), 8)
        await q.set_retention(dict(kind="dlq", lane=1, group="g"), dict(action="archive", after_ms=0))
        await asyncio.to_thread(writing.wait)
        try:
            await asyncio.wait_for(asyncio.shield(q.aclose()), 2)
        finally:
            blocked.set()
        self.assertEqual(puts, 1)


class ShardLoss(unittest.IsolatedAsyncioTestCase):
    SIZE = 4

    async def asyncSetUp(self):
        self.redis = Redis.from_url(URL)
        self.addAsyncCleanup(self.redis.aclose)

    def open(self, namespace, **options):
        q = DistributedQueue([URL] * self.SIZE, namespace=namespace, maintenance_interval_ms=0, **options)
        self.addAsyncCleanup(q.aclose)
        return q

    async def lose(self, q, *shards):
        """Lose every key of the given shards, as failed cache nodes would."""
        for shard in shards:
            if keys := await self.redis.keys(q._nodes[shard].prefix + "*"):
                await self.redis.delete(*keys)

    async def configuration(self, q):
        rows = []
        for node in q._nodes:
            groups, subscriptions, timers, members = (node.control[i] for i in (4, 5, 8, 13))
            rows.append((await self.redis.hgetall(groups), await self.redis.hgetall(subscriptions),
                         await self.redis.zrange(members, 0, -1), await self.redis.zrange(timers, 0, -1)))
        return rows

    async def drain(self, q, lane, group):
        seen = []
        while rows := await q.consume_events(lane, group, 64):
            seen += [row.event_id for row in rows]
            await q.ack_events(lane, group, [row.receipt for row in rows])
        return sorted(seen)

    async def test_running_and_restarted_clients_restore_a_shard_from_its_peers(self):
        for lost in (1, 0):
            for restarted in (False, True):
                with self.subTest(lost=lost, restarted=restarted):
                    namespace = uuid4().hex
                    q = self.open(namespace)
                    await q.create_consumer_group(1, "a")
                    await q.create_consumer_group(2, "b", filters=["job"])
                    await q.publish_events(1, jobs(64))
                    await self.lose(q, lost)
                    client = self.open(namespace) if restarted else q
                    added = jobs(64)
                    self.assertEqual(await client.publish_events(2, added), 64)
                    self.assertEqual(await self.drain(client, 2, "b"), sorted(e.event_id for e in added))
                    self.assertLess(len(await self.drain(client, 1, "a")), 64)
                    await client.create_consumer_group(3, "c")
                    self.assertEqual(await client.publish_events(3, jobs(8)), 8)

    async def test_every_ordinary_call_restores_the_shard_that_it_needs(self):
        calls = dict(
            publish_event=lambda q: q.publish_event(1, jobs(1)[0]),
            publish_events=lambda q: q.publish_events(1, jobs(32)),
            consume_event=lambda q: q.consume_event(1, "a"),
            consume_events=lambda q: q.consume_events(1, "a", 8),
            turn_event=lambda q: q.turn_event(1, "a"),
            consume_fanout_blocks=lambda q: q.consume_fanout_blocks(1, 8),
            turn_fanout=lambda q: q.turn_fanout(1),
            storage_stats=lambda q: q.storage_stats(),
            group_info=lambda q: q.group_info("customer:a"),
            set_group_rate=lambda q: q.set_group_rate("customer:a", 10),
            maintain_consumer_events=lambda q: q.maintain_consumer_events(),
            enqueue=lambda q: q.enqueue(2, str(uuid4()), "text"),
            consume=lambda q: q.consume(2),
        )
        for options in ({}, dict(auto_batch=False, completion_grace_ms=0)):
            q = self.open(uuid4().hex, fanout_groups=["a", "b"], **options)
            await q.create_group("customer:a", 100)
            await q.create_consumer_group(1, "a")
            await q.create_consumer_group(1, "b")
            for name, call in calls.items():
                await self.lose(q, 0, 1)
                with self.subTest(name=name, **options):
                    for _ in range(self.SIZE):
                        await call(q)

    async def test_losing_every_shard_starts_again_without_a_restart(self):
        namespace = uuid4().hex
        q, peer = self.open(namespace), self.open(namespace)
        await q.create_consumer_group(1, "a")
        await peer.warmup()
        await self.lose(q, 0, 1, 2, 3)
        # Only the client that created the group can create it again.
        with self.assertRaisesRegex(RuntimeError, "(?i)no subscriber"):
            await peer.publish_event(1, jobs(1)[0])
        await asyncio.gather(q.consume_events(1, "a", 1), peer.create_consumer_group(2, "b"))
        added = jobs(64)
        self.assertEqual(await peer.publish_events(1, added), 64)
        self.assertEqual(await self.drain(q, 1, "a"), sorted(e.event_id for e in added))

    async def test_a_restored_shard_keeps_its_settings_without_granting_quota_twice(self):
        for rotate in (False, True):
            namespace = uuid4().hex
            q, peer = self.open(namespace, namespace_slots=rotate), self.open(namespace, namespace_slots=rotate)
            await peer.warmup()
            await q.create_group("customer:a", 42, 3600)
            await q.create_group("customer:b", 40, 3600)
            await q.create_group("customer:c")
            await q.create_consumer_group(1, "a", capacity=41, window_seconds=3600)
            await q.create_consumer_group(2, "b")
            await q.set_lane_groups(1, ["customer:a"])
            await q.set_lane_groups(2, ["customer:b"])
            await q.pause_group("customer:c")
            await q.publish_events(1, jobs(256))
            seen = len(await q.consume_events(1, "a", 64))
            before = await self.configuration(q)
            await self.lose(q, 0, 2)
            # Concurrent clients agree on one copy.
            await asyncio.gather(q.publish_events(1, jobs(256)), peer.publish_events(1, jobs(256)),
                                 peer.set_group_rate("customer:b", 30, 3600))
            self.assertEqual(await q.publish_events(2, jobs(64)), 64)
            while rows := await q.consume_events(1, "a", 64):
                seen += len(rows)
            self.assertLessEqual(seen, 41)
            after = await self.configuration(q)
            for old, (groups, subscriptions, members, timers) in zip(before, after):
                self.assertEqual((members, timers), before[1][2:])
                self.assertEqual(subscriptions.keys(), before[1][1].keys())
                for field, value in old[0].items():
                    if field.startswith(b"q"):
                        was, now = orjson.loads(value), orjson.loads(groups[field])
                        keys = ("state", "seconds") + (() if field == b"qcustomer:b" else ("capacity", "slice"))
                        self.assertEqual([now.get(k) for k in keys], [was.get(k) for k in keys], field)
            self.assertEqual((await q.group_info("customer:b"))["capacity"], 30)

    async def test_losing_the_primary_shard_during_an_edit_keeps_the_queue_usable(self):
        for at in (b"m:hold", b"g:rate"):
            q = self.open(uuid4().hex)
            await q.create_group("customer:a", 40)
            await q.create_consumer_group(1, "a")
            evaluate, lost = _router._eval, False

            async def lose(client, source, keys, *args):
                nonlocal lost
                if args and args[0] == at and not lost:
                    lost = True
                    await self.lose(q, 0)
                return await evaluate(client, source, keys, *args)

            with self.subTest(at=at), patch.object(_router, "_eval", lose):
                await q.set_group_rate("customer:a", 20)
                self.assertTrue(lost)
                self.assertEqual(await q.publish_events(1, jobs(64)), 64)
                self.assertEqual(len(await self.drain(q, 1, "a")), 64)
                await q.set_group_rate("customer:a", 12)
                self.assertEqual((await q.group_info("customer:a"))["capacity"], 12)


class ConcurrentEdits(unittest.IsolatedAsyncioTestCase):
    async def interleave(self, edit, other, prepare=None):
        """Make another client's edit, then a later one, before each call of the first client in turn."""
        at, done = 1, False
        while not done:
            namespace, calls = uuid4().hex, 0
            async with (DistributedQueue([URL] * 3, namespace=namespace, maintenance_interval_ms=0) as q,
                        DistributedQueue([URL] * 3, namespace=namespace, maintenance_interval_ms=0) as peer):
                if prepare:
                    await prepare(q)
                await peer.warmup()
                script, second = q._script, None

                async def pause(*args):
                    nonlocal calls, second
                    calls += 1
                    if calls == at:
                        second, = await asyncio.gather(other(peer), return_exceptions=True)
                        await peer.create_group("customer:later", 1)
                    return await script(*args)

                q._script = pause
                first, = await asyncio.gather(edit(q), return_exceptions=True)
                done = calls < at
                yield q, first, second
            at += 1

    async def test_the_same_edit_finished_by_another_client_succeeds(self):
        def subscribe(q):
            return q.create_consumer_group(1, "a")

        for edit, prepare in ((subscribe, None),
                              (lambda q: q.set_consumer_filters(1, "a", ["job", "other"]), subscribe),
                              (lambda q: q.create_group("customer:a", 10, 60), None)):
            async for _, first, second in self.interleave(edit, edit, prepare):
                self.assertNotIsInstance(first, Exception)
                self.assertNotIsInstance(second, Exception)

    async def test_the_first_of_two_policies_stays(self):
        def create(timeout):
            return lambda q: q.create_consumer_group(1, "a", ack_timeout_ms=timeout)

        async for q, first, second in self.interleave(create(30_000), create(40_000)):
            if second is None:
                self.assertNotIsInstance(first, Exception)
                continue
            lost, won = (first, second) if isinstance(first, Exception) else (second, first)
            self.assertRegex(str(lost), "already has another policy")
            self.assertNotIsInstance(won, Exception)
            await create(40_000 if lost is first else 30_000)(q)


if __name__ == "__main__":
    unittest.main()
