"""Boundary conditions on claims, receipts and subscription filters."""
import asyncio
import os
import unittest
from time import time_ns
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from redis.exceptions import ResponseError
from tammar import Delivery, DistributedQueue, Event, Queue, RuntimeFailure, _due_order

URL = os.environ.get("VALKEY_URL", "redis://127.0.0.1:6379")


def frame(q, count=2, scheduled=False):
    root = "00000000-0000-8000-a000-0000000000"
    rows = [Delivery(str(uuid4()), "job", b"x", i if scheduled else None, None, 1, root + f"{i:02x}", 123)
            for i in range(count)]
    return q._blocks(1, "g", rows)


class LocalBoundaries(unittest.IsolatedAsyncioTestCase):
    def queue(self, **settings):
        q = DistributedQueue([URL], maintenance_interval_ms=0, **settings)
        q._running = True
        self.addAsyncCleanup(q.aclose)
        return q

    async def test_required_groups_fast_single_and_invoke(self):
        q = self.queue(auto_batch=False, fast_single=True, completion_grace_ms=0)
        q._compact = AsyncMock(return_value=1)
        q._local = AsyncMock(return_value=[1])
        raw = dict(eventId=str(uuid4()), type="job", payload=b"x")
        event = Event(raw["eventId"], "job", b"x")
        for groups in ("x", [" x"], ["x", 1], ["x" * 129], [""]):
            with self.subTest(groups=groups), self.assertRaises(ValueError):
                await q.publish_event(1, event, required_groups=groups)
        q._compact.assert_not_awaited()
        q._local.assert_not_awaited()
        await q.publish_event(1, event, required_groups=[])
        q._compact.assert_awaited_once()
        raw["requiredGroups"] = ["a", "a"]
        for method, data in (("publishEvent", raw), ("publishEvents", [raw])):
            self.assertTrue(await q.invoke(method, 1, data, {"ttlMs": 90, "requiredGroups": ["b"]}))
            _, op, params, _ = q._local.await_args.args
            self.assertEqual((op, params["ttl"], set(params["requiredGroups"])), ("e:publish", 90, {"a", "b"}))
        self.assertEqual(q._local.await_count, 2)
        q._compact.assert_awaited_once()

    async def test_mutated_or_copied_handle_is_rejected_before_ack(self):
        q = self.queue()
        q._local = AsyncMock(return_value=[])
        block, = frame(q)
        block["count"] = 1
        for invalid in (block, block.copy()):
            with self.subTest(invalid=type(invalid)), self.assertRaises(ValueError):
                await q.turn_event_blocks(1, "g", [invalid], 2)
        q._local.assert_not_awaited()

    async def test_release_validates_all_handles_before_dropping_any(self):
        first, other = self.queue(), self.queue()
        block, = frame(first)
        foreign, = frame(other)
        with self.assertRaises(ValueError):
            await first.release(block, foreign)
        await first.release(block)

    async def test_overlap_between_raw_and_compact_receipt_pages(self):
        q = self.queue()
        q._local = AsyncMock(return_value=1)
        blocks = frame(q, scheduled=True)
        pages = [dict(lane=1, blocks=blocks), dict(lane=1, blocks=blocks[:1])]
        with self.assertRaises(ValueError):
            await q.ack_event_pages("g", pages)
        q._local.assert_not_awaited()

    async def test_only_submitted_handles_are_released_during_ack(self):
        q = self.queue()
        for page in (False, True):
            original, replacement = frame(q, scheduled=True)
            blocks = [original]

            async def local(*args):
                blocks[:] = [replacement]
                return 1

            q._local = local
            if page:
                await q.ack_event_pages("g", [dict(lane=1, blocks=blocks)])
            else:
                await q.ack_event_blocks(1, "g", blocks)
            with self.subTest(page=page):
                await q.release(replacement)
                with self.assertRaises(ValueError):
                    await q.release(original)

    async def test_invalid_ack_count_preserves_handle_for_reconciliation(self):
        q = self.queue()
        for reply in (None, -1, True, 3):
            block, = frame(q)
            q._local = AsyncMock(return_value=reply)
            with self.subTest(reply=reply):
                with self.assertRaises(RuntimeError):
                    await q.ack_event_blocks(1, "g", [block])
                q._local.assert_awaited_once()
                await q.release(block)

    async def test_page_reply_uses_the_route_sent_before_await(self):
        q = self.queue()
        route, lanes = dict(lane=1, scheduled=False, read_shard=0), [1]

        async def local(_, op, params):
            route.update(lane=2, scheduled=True)
            lanes[0] = 2
            return [[1, -4]] if op == "e:pages" else [1]

        q._local = local
        page, = await q.consume_event_pages("g", [route])
        self.assertEqual((page["lane"], page["scheduled"]), (1, False))
        lanes[0] = 1
        self.assertEqual(await q.ready_event_lanes(lanes, "g"), [dict(lane=1, scheduled=False, readShard=0)])

    async def test_timed_claim_rejects_an_invalid_clock(self):
        q = self.queue()
        row = [b'[0,"job",false,false,false,0,"receipt",111]', b"body", str(uuid4()).encode()]
        for reply in ([111], [row, False], [row, -1]):
            q._local = AsyncMock(return_value=reply)
            with self.subTest(reply=reply), self.assertRaises(RuntimeError):
                await q._claim(1, "g", 1, timed=True)

    async def test_invalid_combined_claim_response_does_not_ack(self):
        q = self.queue()
        for value in (None, -5, 3, True):
            q._local = AsyncMock(return_value=value)
            with self.subTest(value=value), self.assertRaises(RuntimeError):
                await q.turn_event_blocks(1, "g", frame(q), 2)
            self.assertEqual(q._local.await_count, 1)

    async def test_direct_claim_rejects_invalid_counts_and_excess_rows(self):
        async with Queue(URL) as q:
            root = "00000000-0000-8000-a000-0000000000"
            previous = [Delivery(str(uuid4()), "job", b"x", None, None, 1, root + f"{i:02x}", 123)
                        for i in range(2)]
            q._run = AsyncMock(return_value=3)
            with self.subTest(reply="count"), self.assertRaises(RuntimeError):
                await q.turn_event_blocks(1, "g", previous, 2)
            row = [b'[0,"job",false,false,false,0,"receipt",111]', b"body", str(uuid4()).encode()]
            q._run = AsyncMock(return_value=[row, row])
            with self.subTest(reply="rows"), self.assertRaises(RuntimeError):
                await q.consume_event(1, "g")

    async def test_missing_page_reply_never_retries_the_ack(self):
        q = self.queue()
        q._local = AsyncMock(return_value=None)
        prior = [dict(lane=1, blocks=frame(q))]
        with self.assertRaises(RuntimeError):
            await q.turn_event_pages("g", prior, [dict(lane=1, scheduled=False, read_shard=0)])
        self.assertEqual(q._local.await_count, 1)

    async def test_bad_page_index_cannot_select_another_lane(self):
        q = self.queue()
        q._local = AsyncMock(return_value=[[0, -4]])
        with self.assertRaises(RuntimeError):
            await q.consume_event_pages("g", [dict(lane=1, scheduled=False, read_shard=0)])

    async def test_invalid_dispatch_reply_cannot_look_like_empty_queue(self):
        q = self.queue(ready_fanout=True, fanout_groups=["a", "b"])
        q._local = AsyncMock(return_value=None)
        with self.assertRaises(RuntimeError):
            await q.consume_ready_fanout_pages()

    async def test_empty_receipt_is_not_the_first_turn(self):
        q = self.queue(fast_single=True, fanout_groups=["a", "b"])
        q._compact, q._local = AsyncMock(return_value=0), AsyncMock(return_value=[])
        for call in (q.turn_event(1, "g", ""), q.turn_fanout(1, "")):
            with self.subTest(call=call), self.assertRaises(ValueError):
                await call
        q._compact.assert_not_awaited()
        q._local.assert_not_awaited()

    async def test_legacy_turns_reject_empty_or_copied_handles(self):
        q = self.queue()
        q._local = AsyncMock(return_value=[0, []])
        for call in (q.turn(1, {}), q.turn_one(1, 0, False, {}), q.turn_block_shard(1, 0, {}),
                     q.turn_scheduled(1, {"count": 5}), q.ack_block({"count": 5})):
            with self.subTest(call=call), self.assertRaises(ValueError):
                await call
        q._local.assert_not_awaited()


@unittest.skipUnless(os.environ.get("TAMMAR_TEST_CONTAINER") == "1", "needs a Valkey container")
class ValkeyBoundaries(unittest.IsolatedAsyncioTestCase):
    async def test_required_groups_isolate_concurrent_publishes_and_allow_late_workers(self):
        for q, error in ((Queue(URL, namespace=uuid4().hex), ResponseError),
                         (DistributedQueue([URL, URL], namespace=uuid4().hex, maintenance_interval_ms=0), RuntimeFailure)):
            async with q:
                await q.create_consumer_group(1, "all")
                await q.create_consumer_group(1, "other", filters=["different"])
                names = ["late"]
                guarded = Event(str(uuid4()), "job", b"guarded", required_groups=names)
                names.clear()
                plain = Event(str(uuid4()), "job", b"plain")
                wrong = Event(str(uuid4()), "job", b"wrong")
                results = await asyncio.gather(q.publish_event(1, guarded), q.publish_event(1, plain),
                                               q.publish_event(1, wrong, required_groups=["other"]),
                                               return_exceptions=True)
                self.assertIs(results[1], True)
                for exc in results[::2]:
                    self.assertIsInstance(exc, error)
                    self.assertIn("required consumer group", str(exc))
                self.assertEqual((await q.consume_event(1, "all")).event_id, plain.event_id)
                self.assertIsNone(await q.consume_event(1, "all"))
                await q.create_consumer_group(1, "late", filters=["job"])
                self.assertTrue(await q.publish_event(1, guarded))
                for group in ("all", "late"):
                    self.assertEqual((await q.consume_event(1, group)).event_id, guarded.event_id)

    async def test_required_groups_checked_before_writing_any_shard(self):
        async with DistributedQueue([URL, URL], namespace=uuid4().hex, maintenance_interval_ms=0) as q:
            await q.create_consumer_group(1, "all")
            await q.create_consumer_group(1, "special", filters=["special.*"])
            a, b, c = [await q.generate_shard_id(i, 2) for i in (0, 1, 1)]
            events = [Event(a, "job", b"a"), Event(b, "job", b"b", 1700000000000),
                      Event(c, "job", b"c", required_groups=["special"])]
            with self.assertRaisesRegex(RuntimeFailure, "required consumer group"):
                await q.publish_events(1, events)
            events[-1] = Event(c, "special.job", b"c", required_groups=["special"])
            with self.assertRaisesRegex(RuntimeFailure, "required consumer group"):
                await q.publish_events(1, events, required_groups=["missing"])
            self.assertEqual(await q.publish_events(1, events, required_groups=["all"]), 3)
            self.assertEqual((await q.consume_event(1, "special")).event_id, c)
            self.assertEqual((await q.consume_event(1, "all", scheduled=True)).event_id, b)

    async def test_required_groups_check_old_ids_and_cached_filters(self):
        async with DistributedQueue([URL], namespace=uuid4().hex, auto_batch=False, fast_single=True,
                                    completion_grace_ms=0, maintenance_interval_ms=0) as q:
            await q.create_consumer_group(1, "all")
            original = Event(str(uuid4()), "job", b"one")
            self.assertTrue(await q.publish_event(1, original))
            with self.assertRaisesRegex(RuntimeFailure, "required consumer group"):
                await q.publish_event(1, original, required_groups=["late"])
            await q.create_consumer_group(1, "late")
            self.assertFalse(await q.publish_event(1, original, required_groups=["late"]))
            self.assertIsNone(await q.consume_event(1, "late"))
            batch = [Event(str(uuid4()), "job", b"x", due) for due in (None, 1700000000000)]
            await q.set_consumer_filters(1, "late", [])
            with self.assertRaisesRegex(RuntimeFailure, "required consumer group"):
                await q.publish_events(1, batch, required_groups=["late"])
            await q.set_consumer_filters(1, "late", ["job"])
            self.assertEqual(await q.publish_events(1, batch, required_groups=["late"]), 2)

    async def test_direct_claims_and_receipts_share_the_connection_limit(self):
        async with Queue(URL, namespace=uuid4().hex, max_connections=1) as q:
            await q.create_consumer_group(1, "g")
            await q.publish_events(1, [Event(str(uuid4()), "job", bytes([i])) for i in range(4)])
            rows = await asyncio.gather(*(q.consume_event(1, "g") for _ in range(4)))
            self.assertEqual(len({e.event_id for e in rows}), 4)
            self.assertTrue(all(await asyncio.gather(*(q.ack_event(1, "g", e.receipt) for e in rows))))

    async def test_reconfiguration_and_claim_share_the_connection_limit(self):
        async with DistributedQueue([URL, URL], namespace=uuid4().hex, max_connections=1,
                                    maintenance_interval_ms=0) as q:
            await q.create_consumer_group(1, "g")
            await q.publish_events(1, [Event(str(uuid4()), "job", b"work")])
            change = q.create_consumer_group(2, "other")
            _, event = await asyncio.wait_for(asyncio.gather(change, q.consume_event(1, "g")), 5)
            self.assertEqual(event.payload, b"work")

    async def test_warmup_worker_renewal_and_claim_share_the_connection_limit(self):
        async with DistributedQueue([URL], namespace=uuid4().hex, worker_group="pool", worker_lease_ms=300_000,
                                    max_connections=1, maintenance_interval_ms=0) as q:
            await q.create_consumer_group(1, "g")
            await q.publish_events(1, [Event(str(uuid4()), "job", b"work")])
            owned, event, _ = await asyncio.gather(q.refresh_assignment(), q.consume_event(1, "g"), q.warmup())
            self.assertEqual(owned, [0])
            self.assertEqual(event.payload, b"work")

    async def test_compact_reads_share_the_connection_limit(self):
        async with DistributedQueue([URL], namespace=uuid4().hex, max_connections=1, maintenance_interval_ms=0,
                                    fast_single=True, auto_batch=False, completion_grace_ms=0) as q:
            await q.create_consumer_group(1, "g")
            items = [Event(str(uuid4()), "job", bytes([i])) for i in range(6)]
            for event in items:
                await q.publish_event(1, event)
            rows = await asyncio.gather(*(q.consume_event(1, "g") for _ in items))
            self.assertCountEqual([e.event_id for e in rows], [e.event_id for e in items])
            self.assertEqual(await q.ack_events(1, "g", [e.receipt for e in rows]), len(items))

    async def test_waiting_turn_settles_without_reading_after_handoff(self):
        for fast in (False, True):
            async with DistributedQueue([URL], namespace=uuid4().hex, worker_group="pool", worker_lease_ms=300_000,
                                        max_connections=1, maintenance_interval_ms=0, fast_single=fast,
                                        auto_batch=False, completion_grace_ms=0) as q:
                await q.create_consumer_group(1, "g")
                for payload in (b"first", b"last"):
                    await q.publish_event(1, Event(str(uuid4()), "job", payload))
                previous = await q.consume_event(1, "g")
                async with q._inflight:
                    waiting = asyncio.create_task(q.turn_event(1, "g", previous.receipt))
                    await asyncio.sleep(0)
                    q._until = 0
                with self.subTest(fast=fast):
                    self.assertEqual(await waiting, dict(acknowledged=True, event=None))
                    self.assertEqual(await q.refresh_assignment(), [0])
                    self.assertEqual((await q.consume_event(1, "g")).payload, b"last")

    async def test_receipt_retry_and_concurrent_turn_only_claim_once(self):
        async with DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=0) as q:
            await q.create_consumer_group(1, "g")
            items = [Event(str(uuid4()), "job", bytes([i])) for i in range(64)]
            await q.publish_events(1, items)
            first = await q.consume_event(1, "g")
            for _ in range(2):
                self.assertTrue(await q.ack_event(1, "g", first.receipt))
            self.assertEqual(await q.turn_event(1, "g", first.receipt), dict(acknowledged=False, event=None))
            prior = await q.consume_event_blocks(1, "g", 8)
            turns = await asyncio.gather(*(q.turn_event_blocks(1, "g", prior, 8) for _ in range(2)))
            self.assertCountEqual([n for n, _ in turns], [8, 0])
            following = [b for _, blocks in turns for b in blocks]
            self.assertEqual(await q.ack_event_blocks(1, "g", following), 8)
            remaining = await q.consume_events(1, "g", 64)
            self.assertEqual([e.event_id for e in remaining], [e.event_id for e in items[17:]])

    async def test_legacy_text_and_block_handles_still_settle(self):
        async with DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=0) as q:
            self.assertTrue(await q.enqueue(1, str(uuid4()), "payload"))
            message = (await q.turn(1))["message"]
            self.assertEqual(message["payload"], "payload")
            self.assertEqual(await q.turn(1, message), dict(acknowledged=True, message=None))
            self.assertTrue(await q.enqueue_block(1, str(uuid4()), [b"a", b"b"]))
            block = await q.consume_block(1)
            self.assertEqual(block["payloads"], [b"a", b"b"])
            self.assertTrue(await q.ack_block(block))
            with self.assertRaises(ValueError):
                await q.ack_block(block)

    async def test_expired_worker_settles_without_reading_and_can_rejoin(self):
        async with DistributedQueue([URL], namespace=uuid4().hex, worker_group="pool",
                                    worker_lease_ms=300_000, maintenance_interval_ms=0) as q:
            await q.create_consumer_group(1, "g")
            items = [Event(str(uuid4()), "job", bytes([i])) for i in range(4)]
            await q.publish_events(1, items)
            previous = await q.consume_event_blocks(1, "g", 2)
            q._until = 0
            self.assertEqual(await q.turn_event_blocks(1, "g", previous, 2), (2, []))
            self.assertEqual(await q.refresh_assignment(), [0])
            processed = []
            self.assertEqual(await q.process_events(1, "g", processed.append, limit=4), 2)
            self.assertEqual([e.event_id for e in processed], [e.event_id for e in items[2:]])

    async def test_failure_reasons_replace_lone_surrogates(self):
        async with DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=0) as q:
            await q.create_consumer_group(1, "g")
            texts = ["bad \udcff name", "\ud83d", "\0 \U0001f600 ok"]
            await q.publish_events(1, [Event(str(uuid4()), "job", text.encode("utf-8", "surrogatepass"))
                                       for text in texts])

            def fail(event):
                raise ValueError(event.payload.decode("utf-8", "surrogatepass"))

            with self.assertRaisesRegex(RuntimeError, r"with 3 error\(s\)"):
                await q.process_events(1, "g", fail, limit=3)
            dead = await q.dead_letters(1, "g")
            self.assertEqual({d.reason for d in dead}, {"bad \ufffd name", "\ufffd", "\U0001f600 ok"})

    async def test_a_conflicting_publish_leaves_the_other_calls_of_its_automatic_batch_intact(self):
        for options in (dict(), dict(completion_grace_ms=0), dict(shards=[URL, URL]), dict(fanout_groups=["g", "h"])):
            async with DistributedQueue(options.pop("shards", [URL]), namespace=uuid4().hex, maintenance_interval_ms=0,
                                        **options) as q:
                for group in ("g", "h"):
                    await q.create_consumer_group(1, group)
                original = Event(str(uuid4()), "job", b"x")
                self.assertTrue(await q.publish_event(1, original))
                events = [Event(str(uuid4()), "job", b"y", 1 if i % 2 else None) for i in range(50)]
                calls = [*events[:25], Event(original.event_id, "job", b"other"), original, *events[25:]]
                results = await asyncio.gather(*(q.publish_event(1, e) for e in calls), return_exceptions=True)
                with self.subTest(options=options):
                    self.assertRegex(str(results.pop(25)), "(?i)conflicting event ID")
                    self.assertEqual(results, [True] * 25 + [False] + [True] * 25)
                    self.assertEqual(await q.publish_events(1, events), 0)

                # Text messages use the same automatic batches.
                uid = str(uuid4())
                self.assertTrue(await q.enqueue(1, uid, "x"))
                ids = [*(str(uuid4()) for _ in range(9)), uid]
                results = await asyncio.gather(*(q.enqueue(1, uid, "y") for uid in ids), return_exceptions=True)
                with self.subTest(options=options, kind="text"):
                    self.assertRegex(str(results.pop()), "(?i)conflicting message ID")
                    self.assertEqual(results, [True] * 9)

    async def test_concurrent_calls_with_different_options_share_requests_and_fail_on_their_own(self):
        wait = {"max_wait_ms": 60000}
        for q in (Queue(URL, namespace=uuid4().hex),
                  DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=0, auto_batch=wait),
                  DistributedQueue([URL] * 2, namespace=uuid4().hex, maintenance_interval_ms=0, auto_batch=wait,
                                   completion_grace_ms=0)):
            async with q:
                for group in ("a", "b"):
                    await q.create_consumer_group(1, group)
                    await q.create_consumer_group(2, group)
                width, run = q._width, q._run
                calls = []

                async def count(op, params, *bodies):
                    calls.append(op)
                    return await run(op, params, *bodies)

                q._run = count
                now = time_ns() // 1000000
                options = [dict(required_groups=groups, ttl_ms=ttl) for groups in (None, ["a"], ["b"], ["a", "b"])
                           for ttl in (None, 60000)]
                for size, lanes, op in ((1, [1], "e:publish"), (4, [1, 2], "e:pack")):
                    published = [(lane, Event(str(uuid4())[:-1] + str(i % width), f"job.{i % 3}", b"%d" % i,
                                              now - i * 1000 if i % 2 else None), option)
                                 for i, option in enumerate(options) for lane in lanes for _ in range(size)]

                    async def publish(rows):
                        pending = asyncio.gather(*(q.publish_event(lane, event, **option) for lane, event, option in rows),
                                                 return_exceptions=True)
                        if isinstance(q, DistributedQueue):
                            await asyncio.sleep(0)
                            await q.flush()
                        return await pending

                    with self.subTest(queue=type(q).__name__, width=width, size=size):
                        calls.clear()
                        self.assertEqual(await publish(published), [True] * len(published))
                        self.assertEqual(calls, [op] * width)
                        calls.clear()
                        added = [(1, Event(str(uuid4()), "job.1", b"x"), {}) for _ in range(size)]
                        missing = [(1, Event(str(uuid4()), "job.1", b"x"), dict(required_groups=["a", "later"]))]
                        results = await publish([*published, *missing, *added])
                        self.assertRegex(str(results.pop(len(published))), "required consumer group")
                        self.assertEqual(results, [False] * len(published) + [True] * size)
                        for group in ("a", "b"):
                            for lane in lanes:
                                expected = {e.event_id: (e.type, e.payload, e.scheduled_at_ms, option.get("ttl_ms"))
                                            for route, e, option in published + added if route == lane}
                                for scheduled in (False, True):
                                    while rows := await q.consume_events(lane, group, 1000, scheduled=scheduled):
                                        for row in rows:
                                            kind, payload, at, ttl = expected.pop(row.event_id)
                                            self.assertEqual((row.type, row.payload, row.scheduled_at_ms), (kind, payload, at))
                                            self.assertEqual(row.expires_at_ms is None, ttl is None)
                                            if at:
                                                self.assertEqual(row.expires_at_ms, ttl and at + ttl)
                                self.assertFalse(expected)

    async def test_calls_that_share_a_request_keep_their_own_expiry(self):
        async def now(q):
            # Lifetimes start on the server's clock, which can differ from this one.
            seconds, micros = await q.client.time()
            return seconds * 1000 + micros // 1000

        wait = {"max_wait_ms": 60000}
        for shards, grace in ((None, 60000), (1, 60000), (2, 60000), (2, 0)):
            # The first call sets the common lifetime of the command. Try it with and without one.
            for lifetimes in ((None, 40, 60000, 120000), (120000, None, 40, 60000)):
                for size, op in ((1, "e:publish"), (4, "e:pack")):
                    q = (Queue(URL, namespace=uuid4().hex, completion_grace_ms=grace) if shards is None else
                         DistributedQueue([URL] * shards, namespace=uuid4().hex, maintenance_interval_ms=0,
                                          auto_batch=wait, completion_grace_ms=grace))
                    async with q:
                        await q.create_consumer_group(1, "g")
                        width, run, calls = q._width, q._run, []

                        async def count(op, params, *bodies):
                            calls.append(op)
                            return await run(op, params, *bodies)

                        q._run = count
                        before = await now(q)
                        rows = {}
                        for shard in range(width):
                            for ttl in lifetimes:
                                for scheduled in (None, before - 10):
                                    for _ in range(size):
                                        uid = str(uuid4())[:-1] + str(shard)
                                        rows[uid] = Event(uid, "job", b"body", scheduled), ttl
                        pending = asyncio.gather(*(q.publish_event(1, event, ttl_ms=ttl) for event, ttl in rows.values()))
                        await asyncio.sleep(0)
                        if shards:
                            await q.flush()
                        self.assertEqual(await pending, [True] * len(rows))
                        after = await now(q)
                        with self.subTest(shards=shards, grace=grace, first=lifetimes[0], size=size):
                            self.assertEqual(calls, [op] * width)
                            await asyncio.sleep(.06)
                            seen = set()
                            for scheduled in (False, True):
                                while claimed := await q.consume_events(1, "g", 1000, scheduled=scheduled):
                                    for row in claimed:
                                        event, ttl = rows[row.event_id]
                                        seen.add(row.event_id)
                                        if ttl is None:
                                            self.assertIsNone(row.expires_at_ms)
                                        elif scheduled:
                                            self.assertEqual(row.expires_at_ms, event.scheduled_at_ms + ttl)
                                        else:
                                            self.assertTrue(before + ttl <= row.expires_at_ms <= after + ttl)
                            self.assertEqual(seen, {uid for uid, (_, ttl) in rows.items() if ttl != 40})

    async def test_several_types_share_frames_all_or_nothing_on_each_shard(self):
        start = time_ns() // 1000000 - 86400000
        types = ["file.created", "file.removed", "user.joined"]
        for shards, grace in ((1, 60000), (1, 0), (2, 60000)):
            for spread in (None, 1, 600000):
                q = DistributedQueue([URL] * shards, namespace=uuid4().hex, maintenance_interval_ms=0,
                                     completion_grace_ms=grace)
                await q.create_consumer_group(1, "all")
                await q.create_consumer_group(1, "files", filters=["file.*"])
                ids = [await q.generate_shard_id(i >> 1 & shards - 1, shards) for i in range(444)]

                def event(i, uid, **change):
                    row = dict(type="user.left" if i == 77 else types[i % 3], payload=b"%d" % i,
                               scheduled_at_ms=start + i * 7 % 97 * spread if spread and i % 5 else None,
                               required_groups=["files"] if i % 3 == 1 else None)
                    return Event(uid, **row | change)

                def publish(events):
                    return q.publish_events(1, events, required_groups=["all"])

                page = [event(i, ids[i]) for i in range(384)]
                added = [event(i, uid) for i, uid in enumerate(ids[384:])]
                async with q:
                    with self.subTest(shards=shards, grace=grace, spread=spread):
                        missing = page.copy()
                        missing[100] = event(100, ids[100], required_groups=["files", "later"])
                        with self.assertRaisesRegex(RuntimeFailure, "required consumer group"):
                            await publish(missing)
                        self.assertEqual((await q.storage_stats())["ready"], 0)
                        self.assertEqual(await publish(page), len(page))
                        stats = await q.storage_stats()
                        # Every type and delivery mode starts a frame of its own. A record per event would leave 384 bodies.
                        self.assertLessEqual(stats["bodies"], 18 if shards == 2 else 12)
                        self.assertEqual(stats["ready"], 384 + 256)

                        # Bytes, times and types decide a retry, not the batch that carried it.
                        self.assertEqual(await publish(page), 0)
                        self.assertEqual(await publish(page[380:190:-1]), 0)
                        self.assertEqual(await q.publish_events(1, [e for e in page if e.type == types[1]]), 0)
                        self.assertFalse(any(await asyncio.gather(*(q.publish_event(1, e) for e in page[70:90]))))
                        mixed = [*page[:50], *added, *page[300:]]
                        for change in (dict(type=types[2]), dict(payload=b"other"), dict(scheduled_at_ms=1)):
                            changed = mixed.copy()
                            changed[3] = event(3, ids[3], **change)
                            with self.assertRaisesRegex((RuntimeFailure, ValueError), "(?i)conflicting event ID"):
                                await publish(changed)
                        self.assertEqual((await q.storage_stats())["ready"], 384 + 256)
                        self.assertEqual(await publish(mixed), len(added))
                        self.assertLessEqual((await q.storage_stats())["bodies"], stats["bodies"] + 6 * shards)

                        for group in ("all", "files"):
                            pending = {e.event_id: e for e in page + added if group == "all" or e.type in types[:2]}
                            for scheduled in (False, True):
                                while rows := await q.consume_events(1, group, 50, scheduled=scheduled):
                                    for row in rows:
                                        e = pending.pop(row.event_id)
                                        self.assertEqual((row.type, row.payload, row.scheduled_at_ms),
                                                         (e.type, e.payload, e.scheduled_at_ms))
                                    self.assertEqual(await q.ack_events(1, group, [r.receipt for r in rows]), len(rows))
                            self.assertFalse(pending)
                        stats = await q.storage_stats()
                        self.assertEqual([stats[k] for k in ("ready", "timers", "bodies")], [0, 0, 0])
                        self.assertEqual(await publish(page), 0 if grace else len(page))

    async def test_many_types_and_joint_subscribers_keep_every_event_of_a_mixed_batch(self):
        groups = ["a", "b"]
        for count in (4, 40):
            async with DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=0,
                                        fanout_groups=groups) as q:
                for group in groups:
                    await q.create_consumer_group(1, group)
                pending = {str(uuid4()): f"job.{i % count}" for i in range(200)}
                events = [Event(uid, kind, uid.encode()) for uid, kind in pending.items()]
                with self.subTest(count=count):
                    self.assertEqual(await q.publish_events(1, events), 200)
                    self.assertEqual(await q.publish_events(1, events), 0)
                    if count == 4:
                        self.assertEqual((await q.storage_stats())["bodies"], 4)
                        while blocks := (await q.consume_fanout_blocks(1, 100))["blocks"]:
                            for block in blocks:
                                for uid, payload in zip(block["eventIds"], block["payloads"]):
                                    self.assertEqual((block["type"], payload), (pending.pop(uid), uid.encode()))
                            await q.ack_fanout_blocks(1, blocks)
                    else:
                        for row in await q.consume_events(1, "a", 1000):
                            self.assertEqual((row.type, row.payload), (pending.pop(row.event_id), row.event_id.encode()))
                    self.assertFalse(pending)

    async def test_a_replay_mixed_with_new_events_stores_the_new_ones_in_shared_frames(self):
        for shards in (1, 2):
            async with DistributedQueue([URL] * shards, namespace=uuid4().hex, maintenance_interval_ms=0) as q:
                await q.create_consumer_group(1, "g")
                events = [Event(await q.generate_shard_id(i % shards, shards), "job", b"x" * 100, 1 if i % 3 else None)
                          for i in range(512)]
                self.assertEqual(await q.publish_events(1, events[:32]), 32)
                stats = await q.storage_stats()
                self.assertEqual(await q.publish_events(1, events), 480)
                self.assertLessEqual((await q.storage_stats())["bodies"] - stats["bodies"], 10)
                # The automatic batcher keeps the result of each call.
                late = [Event(str(uuid4()), "job", b"x") for _ in range(40)]
                calls = [*late[:20], *events[:3], *late[20:]]
                self.assertEqual(await asyncio.gather(*(q.publish_event(1, e) for e in calls)),
                                 [e in late for e in calls])
                seen = []
                for scheduled in (False, True):
                    while rows := await q.consume_events(1, "g", 1000, scheduled=scheduled):
                        seen += [row.event_id for row in rows]
                self.assertCountEqual(seen, [e.event_id for e in events + late])

    async def test_scheduled_events_leave_no_due_frame_waiting_for_a_later_event(self):
        now = time_ns() // 1000000
        for shards in (1, 2):
            async with DistributedQueue([URL] * shards, namespace=uuid4().hex, maintenance_interval_ms=0) as q:
                await q.create_consumer_group(1, "g")
                # Every other event is an hour away. Each shard fills four due and four later frames.
                ids = [uid for i in range(shards) for uid in await q.new_event_ids(512)]
                events = [Event(uid, "job", i.to_bytes(2, "big"),
                                now + 3600000 + i if i % 2 else now - 1000 - i * 37 % 512) for i, uid in enumerate(ids)]
                for start in range(0, len(events), 512):
                    self.assertEqual(await q.publish_events(1, events[start:start + 512]), 512)
                self.assertEqual((await q.storage_stats())["bodies"], 8 * shards)
                due = {e.event_id: (e.payload, e.scheduled_at_ms) for e in events[::2]}
                while rows := await q.consume_events(1, "g", 100, scheduled=True):
                    for row in rows:
                        self.assertEqual((row.payload, row.scheduled_at_ms), due.pop(row.event_id))
                    self.assertEqual(await q.ack_events(1, "g", [row.receipt for row in rows]), len(rows))
                self.assertFalse(due)
                self.assertEqual((await q.storage_stats())["bodies"], 4 * shards)
                self.assertEqual(await q.publish_events(1, events[511::-1]), 0)

    def test_a_batch_already_in_due_order_is_not_sorted(self):
        for times in ([None] * 200, [5] * 200, range(200), [None] * 100 + [*range(100)], [3, 1, 2]):
            events = [Event(str(uuid4()), "job", b"x", at) for at in times]
            self.assertIs(_due_order(events)[0], events)

    async def test_different_failure_reasons_share_one_request(self):
        for shards in (1, 2):
            async with DistributedQueue([URL] * shards, namespace=uuid4().hex, maintenance_interval_ms=0) as q:
                await q.create_consumer_group(1, "g")
                # A packed frame and single events.
                ids = await q.new_event_ids(24)
                await q.publish_events(1, [Event(uid, "job", b"x") for uid in ids[:20]])
                for uid in ids[20:]:
                    await q.publish_event(1, Event(uid, "job", b"x"))
                seen = {}

                def handle(event):
                    seen[event.event_id] = None if len(seen) % 4 == 3 else f"reason {len(seen) // 2}"
                    if seen[event.event_id]:
                        raise ValueError(seen[event.event_id])

                with patch.object(q, "_local", wraps=q._local) as local, self.assertRaises(RuntimeError):
                    while await q.process_events(1, "g", handle, limit=100):
                        pass
                self.assertEqual([call.args[1] for call in local.await_args_list].count("e:fail"), 1)
                self.assertEqual({row.event_id: row.reason for row in await q.dead_letters(1, "g")},
                                 {uid: reason for uid, reason in seen.items() if reason})
                self.assertEqual(len(seen), 24)

    async def test_buffered_handlers_keep_finished_work_and_any_failure_text(self):
        for how in ("handler", "call", "text"):
            async with DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=0) as q:
                lane = await q.buffered(1, timeout_ms=300)
                await asyncio.gather(*(lane.enqueue(str(uuid4()), bytes([i])) for i in range(4)))
                hold = asyncio.Event()

                async def handle(_, body):
                    if body == b"\1":
                        raise ValueError("bad \udcff name")
                    if body == b"\2" and how != "text":
                        hold.set()
                        if how == "handler":
                            raise asyncio.CancelledError
                        await asyncio.sleep(60)

                task = asyncio.create_task(lane.process(handle))
                if how == "call":
                    await hold.wait()
                    task.cancel()
                with self.subTest(how=how):
                    with self.assertRaises(RuntimeError if how == "text" else asyncio.CancelledError):
                        await task
                    # Only the two that never finished reach their ACK deadline.
                    await asyncio.sleep(.35)
                    await q.maintain_legacy()
                    dead = {row["payload"]: row["error"] for row in await q.legacy_dead_letters(1)}
                    self.assertEqual(dead.pop(b"\1"), "bad \ufffd name")
                    self.assertEqual(sorted(dead), [] if how == "text" else [b"\2", b"\3"])

    async def test_ready_lane_filter_skips_paused_groups(self):
        async with DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=0) as q:
            for lane in range(5):
                await q.create_consumer_group(lane, "g", filters=["job.*"])
                await q.publish_events(lane, [Event(str(uuid4()), "job.a", b"x")])
                if lane:
                    await q.pause_consumer_group(lane, "g")
            self.assertEqual(await q.ready_event_lanes(range(5), "g", eligible_only=True),
                             [dict(lane=0, scheduled=False, readShard=0)])

    async def test_page_scans_reach_every_lane_when_more_scans_run_than_the_cache_holds(self):
        async with DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=0) as q:
            lanes = [1, 2, 3, 4]
            for lane in lanes:
                await q.create_consumer_group(lane, "g")
            # The first route always has more work. Other scans keep pushing this one out of the cache.
            for lane in lanes:
                for due in (None, 1700000000000):
                    await q.publish_events(lane, [Event(uid, "job", b"x", due) for uid in await q.new_event_ids(300)])
            seen = set()
            for _ in range(240):
                q._scans = {i: 0 for i in range(256)}
                page, = await q.consume_event_pages("g", dict(lanes=lanes, readShard=0, maxPages=1), 1)
                seen.add((page["lane"], page["scheduled"]))
            self.assertEqual(seen, {(lane, scheduled) for lane in lanes for scheduled in (False, True)})

    async def test_mixed_time_boundaries_and_retry(self):
        async with Queue(URL, namespace=uuid4().hex) as q:
            await q.create_consumer_group(1, "g", filters=["job.*"], max_retries=1, retry_delay_ms=0)
            times = [None, 0, -1, 262142, 262143, 49_999_999_999_999]
            items = [Event(str(uuid4()), "job.test", bytes([i]), at) for i, at in enumerate(times)]
            self.assertEqual(await q.publish_events(1, items), len(items))
            immediate = await q.consume_event(1, "g")
            self.assertEqual(immediate.event_id, items[0].event_id)
            self.assertIsNone(immediate.scheduled_at_ms)
            self.assertTrue(await q.ack_event(1, "g", immediate.receipt))
            due = await q.consume_events(1, "g", 64, scheduled=True)
            self.assertEqual([(e.event_id, e.scheduled_at_ms) for e in due],
                             [(items[i].event_id, times[i]) for i in (2, 1, 3, 4)])
            self.assertTrue(await q.fail_event(1, "g", due[0].receipt, "retry"))
            self.assertEqual(await q.ack_events(1, "g", [e.receipt for e in due[1:]]), 3)
            retried = await q.consume_event(1, "g", scheduled=True)
            self.assertEqual((retried.event_id, retried.attempt), (due[0].event_id, 2))
            self.assertTrue(await q.ack_event(1, "g", retried.receipt))
            self.assertIsNone(await q.consume_event(1, "g", scheduled=True))
