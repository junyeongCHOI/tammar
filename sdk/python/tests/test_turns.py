"""Packed delivery, compact publication and combined ACK/claim regressions."""
import asyncio
import os
import unittest
from base64 import urlsafe_b64encode
from time import monotonic
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import orjson

from tammar import DistributedQueue, Event, Queue, RuntimeFailure, UnknownOutcomeError, _digest, _digests
from tammar._codec import Codec

URL = os.environ.get("VALKEY_URL", "redis://127.0.0.1:6379")


def jobs(count, scheduled=False):
    return [Event(str(uuid4()), "job", i.to_bytes(4, "big"),
                  1700000000000 + i % 67 if scheduled else None) for i in range(count)]


class PackedDelivery(unittest.TestCase):
    def test_digests_match_individual_publish(self):
        prefix = b"1|job|"
        for events in (jobs(70), jobs(70, True), jobs(30) + jobs(70, True)):
            uniform = len({e.scheduled_at_ms for e in events}) == 1
            expected = b"".join(_digest("1", e) for e in events)
            self.assertEqual(_digests(prefix, events, uniform), expected)

    def test_scheduled_slice_keeps_high_bits_slot_order_and_receipt_offsets(self):
        codec = Codec(True)
        events = jobs(4)
        vector = b"".join(e._binary for e in events)
        packed = codec.pack(events)
        order = [(0, 1), (1024, 3), (262143, 0), (262143, 2)]
        schedule = b"".join(((d << 6) | i).to_bytes(3, "big") for d, i in order)
        root = str(uuid4())[:34]
        meta = dict(bin=True, first=2, count=2, kind="job", at=100, ttl=50, due=999, root=root)
        rows = codec.rows([[orjson.dumps(meta), packed, None, vector, schedule]])
        for k, (delta, slot) in enumerate(order[1:3]):
            self.assertEqual(rows[k].event_id, events[slot].event_id)
            self.assertEqual(rows[k].payload, events[slot].payload)
            self.assertEqual(rows[k].scheduled_at_ms, 100 + delta)
            self.assertEqual(rows[k].expires_at_ms, 150 + delta)
            self.assertEqual(rows[k].receipt, root + f"{k:02x}")
        with self.assertRaisesRegex(ValueError, "Invalid frame slot"):
            codec.rows([[orjson.dumps(meta), packed, None, vector, b"\xff" * 12]])


class LocalTurns(unittest.IsolatedAsyncioTestCase):
    def queue(self, **settings):
        q = DistributedQueue([URL], maintenance_interval_ms=0, **settings)
        q._running = True
        self.addAsyncCleanup(q.aclose)
        return q

    async def test_fanout_receipts_match_each_group_and_slot(self):
        groups = tuple(f"group{i}" for i in range(16))
        q = self.queue(fanout_groups=groups)
        events = jobs(64)
        roots = "".join(str(uuid4())[:34] for _ in groups)
        meta = orjson.dumps(dict(roots=roots, bin=True, at=False, kind="job", due=999))
        rows = [[meta, q._codec.pack(events), b"".join(e._binary for e in events), None]]
        block = q._fanout_page(1, rows)["blocks"][0]
        reference, = q._codec.fanout(rows, groups, None)
        self.assertEqual(block["eventIds"], [e.event_id for e in events])
        self.assertEqual(block["receipts"], [[reference.receipt(g, i) for i in range(64)] for g in groups])

    async def test_cold_probe_stays_on_its_shard_after_previous_ack(self):
        q = DistributedQueue([URL, URL], maintenance_interval_ms=0, auto_batch=False,
                             fast_single=True, completion_grace_ms=0)
        q._running = True
        self.addAsyncCleanup(q.aclose)
        previous = "00" + str(uuid4())[2:]
        q._compact = AsyncMock(side_effect=[0, -1])
        q._local = AsyncMock(return_value=-1)
        result = await q.turn_event(1, "g", previous)
        self.assertEqual(result, dict(acknowledged=True, event=None))
        self.assertEqual([(c.args[0], c.args[3]) for c in q._compact.await_args_list], [(0, previous), (1, "")])
        q._local.assert_awaited_once()
        shard, op, params = q._local.await_args.args
        self.assertEqual((shard, op, params["cold"]), (1, "e:claim", "probe"))
        self.assertNotIn("previous", params)

    async def test_cold_probe_excludes_pending_receipts_and_explicit_refusals(self):
        for code, previous in ((-1, str(uuid4())), (-3, None), (-4, None)):
            with self.subTest(code=code):
                q = self.queue(auto_batch=False, fast_single=True, completion_grace_ms=0)
                q._compact = AsyncMock(return_value=code)
                q._local = AsyncMock(side_effect=[0, []] if code == -3 else [[]])
                result = await q.turn_event(1, "g", previous)
                self.assertEqual(result, dict(acknowledged=bool(previous), event=None))
                _, op, params = q._local.await_args.args
                self.assertEqual(op, "e:claim")
                self.assertNotIn("cold", params)

    async def test_limit_one_reads_try_compact_once_even_on_refusal(self):
        q = self.queue(auto_batch=False, fast_single=True, completion_grace_ms=0)
        q._compact = AsyncMock(return_value=-4)
        q._local = AsyncMock(return_value=[])
        for method, empty in ((q.consume_events, []), (q.consume_event, None),
                              (q.turn_event, dict(acknowledged=False, event=None))):
            with self.subTest(method=method.__name__):
                q._compact.reset_mock()
                q._local.reset_mock()
                self.assertEqual(await method(1, "g", scheduled=True, worker="w"), empty)
                q._compact.assert_awaited_once()
                q._local.assert_awaited_once()
                shard, op, params = q._local.await_args.args
                self.assertEqual((shard, op, params["worker"], params["scheduled"]), (0, "e:claim", "w", True))

    async def test_compact_reads_keep_limit_shard_and_timed_claim_validation(self):
        q = DistributedQueue([URL, URL], auto_batch=False, fast_single=True, completion_grace_ms=0,
                             maintenance_interval_ms=0)
        q._running = True
        self.addAsyncCleanup(q.aclose)
        q._compact = AsyncMock(return_value=0)
        q._local = AsyncMock(return_value=[])
        for limit in (True, 1.0, 0, 1001):
            with self.subTest(limit=limit), self.assertRaises(ValueError):
                await q.consume_events(1, "g", limit)
        for options in (dict(worker=" w"), dict(scheduled=1), dict(read_shard=2)):
            with self.subTest(options=options), self.assertRaises((TypeError, ValueError)):
                await q.consume_events(1, "g", 1, **options)
        q._local.assert_not_awaited()
        self.assertEqual(await q.consume_events(1, "g", 1, read_shard=1), [])
        self.assertEqual(q._local.await_args.args[0], 1)
        self.assertIsNone(await q.consume_event(1, "g", read_shard=0))
        self.assertEqual(q._local.await_args.args[0], 0)
        self.assertEqual(await q.consume_events(1, "g", 2), [])
        self.assertEqual(await q._claim(1, "g", 1, timed=True), ([], None))
        self.assertTrue(q._local.await_args.args[2]["leaseClock"])
        q._compact.assert_not_awaited()

    async def test_compact_fallback_encodes_once(self):
        q = self.queue(auto_batch=False, fast_single=True, completion_grace_ms=0)
        event = Event(str(uuid4()), "job", b"x" * 8192)
        q._codec.encode = Mock(wraps=q._codec.encode)

        async def compact(*args):
            return -2

        async def local(i, op, params, body):
            self.assertEqual(op, "e:publish")
            self.assertNotIn("requiredGroups", params)
            item, = params["items"]
            self.assertEqual(len(item), 7)
            self.assertEqual(item[1], urlsafe_b64encode(_digest("1", event))[:-1].decode())
            self.assertEqual(q._codec.decode(body, item[6]), event.payload)
            return [1]

        q._compact, q._local = compact, local
        self.assertTrue(await q.publish_event(1, event))
        q._codec.encode.assert_called_once_with(event.payload)

    async def test_single_publish_still_verifies_a_packed_duplicate(self):
        q = self.queue(auto_batch=False)
        event, = jobs(1)
        frame = q._codec.pack([event])
        for body in (event.payload, b"changed"):
            q._local = AsyncMock(side_effect=[[-2, [[b"@frame", frame, [[1, 0]]]]], [0]])
            replay = Event(event.event_id, event.type, body)
            if body != event.payload:
                with self.assertRaisesRegex(ValueError, "Conflicting event ID"):
                    await q.publish_event(1, replay)
                q._local.assert_awaited_once()
            else:
                self.assertFalse(await q.publish_event(1, replay))
                self.assertEqual(q._local.await_count, 2)
                self.assertEqual(q._local.await_args.args[2]["items"][0][7], "@frame")

    async def test_required_groups_survive_packing_and_replay_verification(self):
        q = self.queue()
        guarded = Event(str(uuid4()), "job", b"x", required_groups=["a"])
        batch = [guarded, *jobs(64, scheduled=True)]
        q._local = AsyncMock(return_value=1)
        self.assertEqual(await q.publish_events(1, batch, required_groups=["b"]), 65)
        q._local.assert_awaited_once()
        _, op, params, *_ = q._local.await_args.args
        self.assertEqual((op, params["requiredGroups"]), ("e:pack", ("a", "b")))
        frame = q._codec.pack([guarded])
        q._local = AsyncMock(side_effect=[[-2, [[b"@frame", frame, [[1, 0]]]]], [0, 1]])
        other = Event(str(uuid4()), "other", b"y")
        self.assertEqual(await q.publish_events(1, [guarded, other]), 1)
        params = q._local.await_args.args[2]
        self.assertNotIn("requiredGroups", params)
        self.assertEqual(params["items"][0][7:], ["@frame", ("a",)])
        self.assertEqual(len(params["items"][1]), 7)

    async def test_idle_publisher_does_not_wait_for_the_default_batch_timer(self):
        for options, immediate in (({}, True), ({"auto_batch": {"max_wait_ms": 5000}}, False),
                                   ({"fanout_groups": ["a", "b"]}, False)):
            q = self.queue(**options)
            # Advance the loop deterministically without depending on the host timer resolution.
            q._wait = 5
            q._publish = AsyncMock(return_value=[1])
            pending = asyncio.create_task(q.publish_event(1, jobs(1)[0]))
            for _ in range(3):
                await asyncio.sleep(0)
            with self.subTest(options=options):
                self.assertEqual(q._publish.await_count, int(immediate))
            await q.flush()
            self.assertTrue(await pending)

    async def test_burst_keeps_a_single_batch_and_per_item_results(self):
        q = self.queue()
        q._publish = AsyncMock(return_value=[0, 1] * 32)
        results = await asyncio.gather(*(q.publish_event(1, event) for event in jobs(64)))
        self.assertEqual(results, [False, True] * 32)
        q._publish.assert_awaited_once()

    async def test_short_publish_reply_cannot_confirm_part_of_a_batch(self):
        q = self.queue(auto_batch={"max_items": 3})
        q._publish = AsyncMock(return_value=[1, 0])
        results = await asyncio.gather(*(q.publish_event(1, e) for e in jobs(3)), return_exceptions=True)
        self.assertTrue(all(isinstance(v, RuntimeError) for v in results))
        q._publish.assert_awaited_once()

    async def test_only_a_refused_request_is_split_and_sent_again(self):
        q = self.queue(auto_batch={"max_items": 80})
        events, stored = jobs(80), []

        async def publish(lane, part, ttl, **_):
            if events[77] in part:
                raise RuntimeFailure("ResponseError", "conflicting event ID")
            if events[78] in part:
                raise UnknownOutcomeError("lost reply")
            stored.extend(part)
            return [1] * len(part)

        q._publish = publish
        results = await asyncio.gather(*(q.publish_event(1, e) for e in events), return_exceptions=True)
        self.assertRegex(str(results[77]), "conflicting")
        self.assertIsInstance(results[78], UnknownOutcomeError)
        # The event sent along with the lost reply is unconfirmed too.
        self.assertIsInstance(results[79], UnknownOutcomeError)
        self.assertEqual(results[:77], [True] * 77)
        self.assertCountEqual(stored, events[:77])

    async def test_repeated_full_bursts_do_not_wait_for_an_adaptive_timer(self):
        for width in (1, 2):
            q = DistributedQueue([URL] * width, maintenance_interval_ms=0)
            q._running, q._wait = True, 5
            self.addAsyncCleanup(q.aclose)
            q._run = AsyncMock(return_value=1)
            for turn in range(2):
                events = [Event(await q.generate_shard_id(i % width, width), "job", bytes([i])) for i in range(64)]
                pending = asyncio.gather(*(q.publish_event(1, e) for e in events))
                for _ in range(3):
                    await asyncio.sleep(0)
                with self.subTest(width=width, turn=turn):
                    self.assertEqual(q._run.await_count, width)
                    self.assertTrue(all("requiredGroups" not in c.args[1] for c in q._run.await_args_list))
                await q.flush()
                self.assertTrue(all(await pending))
                q._run.reset_mock()

    async def test_partial_concurrent_burst_still_waits_for_more_submissions(self):
        q = self.queue()
        q._wait = 5
        q._publish = AsyncMock(return_value=[1] * 64)
        events = jobs(64)
        first = asyncio.gather(*(q.publish_event(1, e) for e in events[:8]))
        for _ in range(3):
            await asyncio.sleep(0)
        q._publish.assert_not_awaited()
        last = asyncio.gather(*(q.publish_event(1, e) for e in events[8:]))
        self.assertTrue(all(await first))
        self.assertTrue(all(await last))
        q._publish.assert_awaited_once()
        self.assertEqual(q._publish.await_args.args[1], events)

    async def test_cancelled_batch_member_does_not_shift_later_acknowledgements(self):
        q = self.queue(auto_batch={"max_items": 3})
        q._publish = AsyncMock(return_value=[1, 0, 1])
        first, second, last = [asyncio.create_task(q.publish_event(1, e)) for e in jobs(3)]
        await asyncio.sleep(0)
        second.cancel()
        self.assertTrue(await first)
        self.assertTrue(await last)
        with self.assertRaises(asyncio.CancelledError):
            await second
        self.assertEqual((q._count, q._bytes), (0, 0))

    async def test_transfer_retries_do_not_repeat_the_ack(self):
        q = self.queue()
        for retry in (-7, -10):
            calls = []

            async def execute(op, params, **kwargs):
                calls.append(params.copy())
                return retry if len(calls) == 1 else []

            async def change(*args):
                return None

            q._nodes[0] = SimpleNamespace(execute=execute)
            q._change = change
            ack, rows, _ = await q._turn_claim(1, "g", 64, ["0" * 34 + "#64"], 64)
            self.assertEqual((ack, rows), (64, []))
            self.assertIn("ids", calls[0])
            self.assertNotIn("ids", calls[1])
            self.assertNotIn("expected", calls[1])

    async def test_lease_lost_while_waiting_never_admits_more_work(self):
        q = self.queue()
        q._worker, q._until = "pool", 0
        calls = []

        async def execute(op, params, **kwargs):
            calls.append((op, params.get("limit")))
            return 1 if op == "e:jointAck" else []

        q._nodes[0] = SimpleNamespace(execute=execute)
        await q._local(0, "e:claim", dict(limit=64, ids=["token"]))
        self.assertEqual(await q._local(0, "e:pages", dict(ids=["token"])), -4)
        self.assertEqual(await q._local(0, "e:dispatch", dict(groups=["a", "b"], pages=["page"])), 1)
        self.assertEqual(calls, [("e:claim", 0), ("e:jointAck", None)])

    async def test_partial_turn_falls_back_only_after_refusal(self):
        q = self.queue()
        for settled in (25, 24):
            calls = []

            async def local(index, op, params):
                calls.append((op, "ids" in params))
                if op == "e:ack":
                    self.assertTrue(params["turn"])
                    return settled
                return -4 if "ids" in params else []

            q._local = local
            ack, rows, _ = await q._turn_claim(1, "g", 25, ["0" * 34 + "#25"], 25)
            self.assertEqual((ack, rows), (settled, []))
            expected = [("e:claim", True), ("e:ack", True)]
            if settled == 25:
                expected.append(("e:claim", False))
            self.assertEqual(calls, expected)


@unittest.skipUnless(os.environ.get("TAMMAR_TEST_CONTAINER") == "1", "needs a Valkey container")
class TurnIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        q = self.queue = DistributedQueue([URL, URL], namespace=uuid4().hex,
                                         maintenance_interval_ms=0, auto_batch=False)
        self.addAsyncCleanup(q.aclose)
        await q.create_consumer_group(1, "g")
        self.calls = []
        local = q._local

        async def record(index, op, params, *args, **kwargs):
            self.calls.append((index, op))
            return await local(index, op, params, *args, **kwargs)

        q._local = record

    async def test_owner_acks_once_before_polling_another_shard(self):
        q = self.queue
        for shard in range(2):
            await q.publish_event(1, Event(await q.generate_shard_id(shard, 2), "job", b"x"))
        first = await q.consume_event(1, "g", read_shard=0)
        # Start at the receipt owner. It has no more work, so poll the other shard.
        q._claim_hint = None
        self.calls.clear()
        result = await q.turn_event(1, "g", first.receipt)
        self.assertTrue(result["acknowledged"])
        self.assertEqual(self.calls, [(0, "e:claim"), (1, "e:claim")])
        self.assertTrue(await q.ack_event(1, "g", result["event"]["receipt"]))
        self.assertFalse((await q.turn_event(1, "g", first.receipt))["acknowledged"])

    async def test_fanout_partial_claims_reuse_each_shards_frame(self):
        async with DistributedQueue([URL, URL], namespace=uuid4().hex, maintenance_interval_ms=0,
                                    fanout_groups=["a", "b"], completion_grace_ms=0) as q:
            for group in ("a", "b"):
                await q.create_consumer_group(1, group)
            local = q._local
            wire = []

            async def record(index, op, params, *args, **kwargs):
                rows = await local(index, op, params, *args, **kwargs)
                if op == "e:joint":
                    wire.extend(len(row) for row in rows)
                return rows

            q._local = record
            for shard in (0, 1):
                wire.clear()
                events = [Event(await q.generate_shard_id(shard, 2), "job", bytes([i])) for i in range(64)]
                await q.publish_events(1, events)
                actual = []
                for limit in (16, 16, 64):
                    page = await q.consume_fanout_blocks(1, limit, read_shard=shard)
                    blocks = page["blocks"]
                    actual.extend(uid for b in blocks for uid in b["eventIds"])
                    self.assertEqual(await q.ack_fanout_blocks(1, blocks), min(32, limit))
                self.assertEqual(actual, [e.event_id for e in events])
                with self.subTest(shard=shard):
                    self.assertEqual(wire, [4, 1, 1])
                    self.assertFalse(q._codec.partial)

    async def test_limit_one_and_scalar_reads_share_compact_queue(self):
        for scheduled in (False, True):
            async with DistributedQueue([URL, URL], read_shard=1, namespace=uuid4().hex, maintenance_interval_ms=0,
                                        auto_batch=False, fast_single=True, completion_grace_ms=0) as q:
                await q.create_consumer_group(1, "g")
                events = [Event(await q.generate_shard_id(1, 2), "job", bytes([i]),
                                1700000000000 + i if scheduled else None) for i in range(2)]
                for event in events:
                    self.assertTrue(await q.publish_event(1, event))
                q._compact = AsyncMock(wraps=q._compact)
                q._local = AsyncMock(wraps=q._local)
                first, = await q.consume_events(1, "g", 1, scheduled=scheduled, worker="w")
                second = await q.consume_event(1, "g", scheduled=scheduled, worker="w")
                self.assertEqual(await q.consume_events(1, "g", scheduled=scheduled), [])
                self.assertEqual([c.args[0] for c in q._compact.await_args_list], [1, 1, 1])
                q._local.assert_not_awaited()
                for actual, expected in zip((first, second), events):
                    self.assertEqual((actual.event_id, actual.payload, actual.scheduled_at_ms),
                                     (expected.event_id, expected.payload, expected.scheduled_at_ms))
                self.assertEqual(await q.ack_events(1, "g", [first.receipt, second.receipt]), 2)

    async def test_mixed_routes_pause_compact_offers_on_their_shard(self):
        async with DistributedQueue([URL, URL], namespace=uuid4().hex, maintenance_interval_ms=0,
                                    auto_batch=False, fast_single=True, completion_grace_ms=0) as q:
            await q.create_consumer_group(1, "g")
            calls, compact, local = [], q._compact, q._local

            async def offer(i, *args):
                calls.append((i, "offer"))
                return await compact(i, *args)

            async def run(i, op, *args, **kwargs):
                calls.append((i, op))
                return await local(i, op, *args, **kwargs)

            async def publish(shard, *types):
                calls.clear()
                for kind in types:
                    self.assertTrue(await q.publish_event(1, Event(await q.generate_shard_id(shard, 2), kind, b"x")))
                return calls

            q._compact, q._local = offer, run
            await publish(0, "job")
            await publish(1, "job")
            self.assertEqual(q._offer_after, [0, 0])
            self.assertEqual(await publish(0, "mail"), [(0, "offer"), (0, "e:prime"), (0, "e:publish")])
            self.assertLessEqual(q._offer_after[0], monotonic() + 0.1)
            q._offer_after[0] += 60
            self.assertEqual(await publish(0, "job", "mail", "job"), [(0, "e:publish")] * 3)
            self.assertEqual(await publish(1, "job"), [(1, "offer")])
            rows = await q.consume_events(1, "g", 10, read_shard=0)
            self.assertEqual(await q.ack_events(1, "g", [row.receipt for row in rows]), 5)

            # One route is worth another attempt once the hold ends.
            q._offer_after[0] = monotonic()
            await publish(0, "job")
            self.assertEqual(await publish(0, "job"), [(0, "offer")])

    async def test_first_empty_read_does_not_dismantle_a_concurrent_compact_publish(self):
        for scheduled in (False, True):
            async with DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=0,
                                        auto_batch=False, fast_single=True, completion_grace_ms=0) as q:
                await q.create_consumer_group(1, "g")
                event, = jobs(1, scheduled)
                compact = q._compact

                async def publish_between_reads(*args):
                    result = await compact(*args)
                    self.assertEqual(result, -1)
                    q._compact = AsyncMock(wraps=compact)
                    self.assertTrue(await q.publish_event(1, event))
                    return result

                q._compact = publish_between_reads
                self.assertIsNone(await q.consume_event(1, "g", scheduled=scheduled))
                q._compact.reset_mock()
                first = await q.turn_event(1, "g", scheduled=scheduled)
                self.assertFalse(first["acknowledged"])
                self.assertEqual(first["event"]["eventId"], event.event_id)
                q._compact.assert_awaited_once()
                last = await q.turn_event(1, "g", first["event"]["receipt"], scheduled=scheduled)
                self.assertEqual(last, dict(acknowledged=True, event=None))

    async def test_regular_turns_skip_repeated_compact_misses_and_switch_back(self):
        async with DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=0,
                                    auto_batch=False, fast_single=True, completion_grace_ms=0) as q:
            await q.create_consumer_group(1, "g")
            batch = jobs(16)
            await q.publish_events(1, batch)
            q._compact = AsyncMock(wraps=q._compact)
            token = None
            for event in batch:
                result = await q.turn_event(1, "g", token)
                self.assertEqual(result["acknowledged"], token is not None)
                self.assertEqual(result["event"]["eventId"], event.event_id)
                token = result["event"]["receipt"]
            self.assertEqual(await q.turn_event(1, "g", token), dict(acknowledged=True, event=None))
            with self.subTest(layout="regular"):
                q._compact.assert_awaited_once()
            first, last = jobs(2)
            for event in (first, last):
                await q.publish_event(1, event)
            q._compact.reset_mock()
            self.assertEqual(await q.turn_event(1, "g", token), dict(acknowledged=False, event=None))
            claimed = await q.consume_event(1, "g")
            self.assertEqual(claimed.event_id, first.event_id)
            result = await q.turn_event(1, "g", claimed.receipt)
            self.assertEqual(result["event"]["eventId"], last.event_id)
            self.assertTrue(result["acknowledged"])
            self.assertTrue(q._compact.await_count)

    async def test_ready_fanout_turn_reuses_partial_frames_across_lanes(self):
        async with DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=0,
                                    fanout_groups=["a", "b"], ready_fanout=True, completion_grace_ms=0) as q:
            pending = set()
            for lane in (1, 2):
                for group in ("a", "b"):
                    await q.create_consumer_group(lane, group)
                events = jobs(64)
                pending.update((lane, e.event_id) for e in events)
                await q.publish_events(lane, events)
            q._codec.unpack = Mock(wraps=q._codec.unpack)
            pages = []
            for i in range(9):
                count, pages = await q.turn_ready_fanout_pages(pages, 16, max_pages=1)
                self.assertEqual(count, 16 if i else 0)
                for page in pages:
                    for block in page["blocks"]:
                        for uid in block["eventIds"]:
                            pending.remove((page["lane"], uid))
            self.assertFalse(pending)
            self.assertEqual(q._codec.unpack.call_count, 2)
            self.assertFalse(q._codec.partial)

    async def test_packed_turn_then_cross_shard_ack(self):
        q = self.queue
        ids = [await q.generate_shard_id(0, 2) for _ in range(128)]
        await q.publish_events(1, [Event(uid, "job", b"x") for uid in ids])
        blocks = await q.consume_event_blocks(1, "g", 64, read_shard=0)
        self.calls.clear()
        n, more = await q.turn_event_blocks(1, "g", blocks, 64, read_shard=0)
        self.assertEqual(n, 64)
        self.assertEqual(self.calls, [(0, "e:claim")])
        with self.assertRaises(ValueError):
            await q.ack_event_blocks(1, "g", blocks)
        self.calls.clear()
        self.assertEqual(await q.turn_event_blocks(1, "g", more, 64, read_shard=1), (64, []))
        self.assertEqual(self.calls, [(0, "e:ack"), (1, "e:claim")])

    async def test_partial_block_turn_with_completion_history(self):
        q = self.queue
        ids = [await q.generate_shard_id(0, 2) for _ in range(64)]
        await q.publish_events(1, [Event(uid, "job", b"x") for uid in ids])
        first = await q.consume_event_blocks(1, "g", 25, read_shard=0)
        self.calls.clear()
        n, second = await q.turn_event_blocks(1, "g", first, 25, read_shard=0)
        self.assertEqual(n, 25)
        self.assertEqual(self.calls, [(0, "e:claim")])
        self.assertEqual(second[0]["eventIds"], ids[25:50])
        self.assertEqual(await q.ack_event_blocks(1, "g", second), 25)

    async def test_direct_client_combines_one_full_frame(self):
        async with Queue(URL, namespace=uuid4().hex) as q:
            await q.create_consumer_group(1, "g")
            await q.publish_events(1, jobs(128))
            rows = await q.consume_events(1, "g", 64)
            run = q._run

            async def record(op, params, *args):
                self.calls.append(op)
                return await run(op, params, *args)

            q._run = record
            n, more = await q.turn_event_blocks(1, "g", rows, 64)
            self.assertEqual((n, len(more)), (64, 64))
            self.assertEqual(self.calls, ["e:claim"])
            self.assertEqual(await q.turn_event_blocks(1, "g", more, 64), (64, []))

    async def test_packed_pages_across_explicit_routes_and_scans(self):
        q = self.queue
        ids = [await q.generate_shard_id(0, 2) for _ in range(128)]
        await q.publish_events(1, [Event(uid, "job", b"x") for uid in ids])
        routes = [dict(lane=1, read_shard=0, scheduled=False)]
        first = await q.consume_event_pages("g", routes, 64)
        self.calls.clear()
        n, second = await q.turn_event_pages("g", first, dict(lanes=[1], read_shard=0), 64)
        self.assertEqual(n, 64)
        self.assertEqual(self.calls, [(0, "e:pages")])
        self.assertEqual(await q.turn_event_pages("g", second, routes, 64), (64, []))
        self.assertEqual(self.calls, [(0, "e:pages"), (0, "e:pages")])

    async def test_split_page_and_stale_receipts(self):
        q = self.queue
        ids = [await q.generate_shard_id(0, 2) for _ in range(64)]
        await q.publish_events(1, [Event(uid, "job", b"x") for uid in ids])
        routes = [dict(lane=1, read_shard=0, scheduled=False)]
        first = await q.consume_event_pages("g", routes, 16)
        self.calls.clear()
        n, second = await q.turn_event_pages("g", first, routes, 16)
        self.assertEqual(n, 16)
        self.assertEqual(self.calls, [(0, "e:pages")])
        receipts = second[0]["blocks"][0]["receipts"]
        self.assertEqual(await q.ack_events(1, "g", receipts), 16)
        self.assertEqual(await q.turn_event_pages("g", second, routes, 16), (0, []))
        self.assertEqual(len(await q.consume_events(1, "g", 32, read_shard=0)), 32)

    async def test_ready_fanout_turn_keeps_both_receipt_sets(self):
        q = DistributedQueue([URL], namespace=uuid4().hex, maintenance_interval_ms=0,
                             ready_fanout=True, fanout_groups=["a", "b"])
        self.addAsyncCleanup(q.aclose)
        await q.create_consumer_group(1, "a")
        await q.create_consumer_group(1, "b")
        await q.publish_events(1, jobs(128))
        first = await q.consume_ready_fanout_pages(64)
        n, second = await q.turn_ready_fanout_pages(first, 64)
        self.assertEqual(n, 64)
        self.assertEqual(len(second[0]["blocks"][0]["receipts"]), 2)
        self.assertEqual(await q.turn_ready_fanout_pages(second, 64), (64, []))
        with self.assertRaises(ValueError):
            await q.ack_ready_fanout_pages(first)
