"""Boundary conditions on claims, receipts and subscription filters."""
import asyncio
import os
import unittest
from unittest.mock import AsyncMock
from uuid import uuid4

from redis.exceptions import ResponseError
from tammar import Delivery, DistributedQueue, Event, Queue, RuntimeFailure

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

    async def test_ready_lane_filter_skips_paused_groups(self):
        async with DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=0) as q:
            for lane in range(5):
                await q.create_consumer_group(lane, "g", filters=["job.*"])
                await q.publish_events(lane, [Event(str(uuid4()), "job.a", b"x")])
                if lane:
                    await q.pause_consumer_group(lane, "g")
            self.assertEqual(await q.ready_event_lanes(range(5), "g", eligible_only=True),
                             [dict(lane=0, scheduled=False, readShard=0)])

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
