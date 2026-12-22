"""Regression checks for bounded frame reuse and persistence request counts."""
import os
import unittest
from struct import pack
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch
from uuid import UUID, uuid4

import orjson
from redis.asyncio.connection import Connection, SSLConnection
from redis.exceptions import DataError

from tammar import DistributedQueue, Event, MemoryPersistenceStore, S3PersistenceStore, _schedule, _tokens
from tammar._codec import Codec
from tammar._persistence import _Draft, _Shard, _encode, _object_items
from tammar._router import ids


class CommandCosts(unittest.IsolatedAsyncioTestCase):
    async def test_script_commands_pack_small_arguments_once_and_stream_large_bodies(self):
        for scheme, base in (("redis", Connection), ("rediss", SSLConnection)):
            with self.subTest(scheme=scheme):
                q = DistributedQueue([f"{scheme}://127.0.0.1:1"], maintenance_interval_ms=0)
                self.addAsyncCleanup(q.aclose)
                connection = q.client.connection_pool.make_connection()
                self.assertIsInstance(connection, base)
                args = ("EVALSHA", "0" * 40, 2, b"{q}:a", b"{q}:b", "1|0|안녕", b"", b"\x00\r\n\xff")
                expected = b"".join(Connection.pack_command(connection, *args))
                with patch.object(type(connection.encoder), "encode", side_effect=AssertionError):
                    self.assertEqual(connection.pack_command(*args), [expected])
                large = b"a" * (1 << 20)
                self.assertTrue(any(part is large for part in connection.pack_command(*args, large)))
                with self.assertRaises(DataError):
                    connection.pack_command(*args, True)
                for command in (("SCRIPT LOAD", b"return 1"), (*args, 7), (b"PING",)):
                    self.assertEqual(connection.pack_command(*command), Connection.pack_command(connection, *command))

    async def test_legacy_receipts_use_one_random_buffer_per_claim(self):
        q = DistributedQueue(["redis://127.0.0.1:1"] * 3, read_shard=2, maintenance_interval_ms=0)
        self.addAsyncCleanup(q.aclose)
        q._running = True
        q._local = AsyncMock(return_value=(0, []))
        with patch("os.urandom", wraps=os.urandom) as random:
            await q._get(1, "t", 1000, 10000)
            random.assert_called_once_with(16000)
        tokens = q._local.await_args.args[2]["tokens"]
        self.assertEqual(len(set(tokens)), 1000)
        self.assertTrue(all(UUID(token).version == 4 and token.startswith("02") for token in tokens))

    def test_generated_event_ids_keep_uuid_version_and_shard(self):
        for width in (1, 3, 8, 255, 256):
            values = ids(width - 1, width, 1000)
            self.assertEqual(len(set(values)), 1000)
            self.assertTrue(all(UUID(v).version == 4 and int(v[-8:], 16) % width == width - 1 for v in values))


class FrameCosts(unittest.TestCase):
    def test_schedule_keeps_24_bit_words_and_stable_ties_per_frame(self):
        frames = [list(range(63, 0, -1)) + [0], [-10, 262133, -10, 0], [1, 1]]
        params = {"frames": [(str(i), len(times)) for i, times in enumerate(frames)]}
        bodies = []
        _schedule(params, sum(frames, []), bodies)
        expected = b"".join(((at - min(frame)) << 6 | i).to_bytes(3, "big")
                            for frame in frames for i, at in sorted(enumerate(frame), key=lambda x: x[1]))
        self.assertEqual(bodies, [expected])
        self.assertEqual(params["mins"], [0, -10, 1])
        self.assertEqual(params["maxes"], [63, 262133, 1])
        params = {"frames": [("0", 2)]}
        bodies = []
        _schedule(params, [-1, 262143], bodies)
        self.assertFalse(bodies)
        self.assertEqual(params["times"], [-1, 262143])

    def test_compact_receipts_keep_partial_and_sparse_ranges(self):
        roots = [f"{i:08x}-0000-8000-8000-0000000000" for i in range(3)]
        ids = [root + f"{slot:02x}" for root, size in zip(roots, (64, 2, 1)) for slot in range(size)]
        self.assertEqual(_tokens(ids, True), [roots[0] + "#64", roots[1] + "#2", roots[2] + "#1"])
        self.assertEqual(_tokens(ids[::2], True), ids[::2])

    def test_uniform_and_variable_packets_keep_exact_lengths_and_ids(self):
        codec = Codec(False)
        for sizes in ([0], [0] * 64, [32] * 64, [1, 4, 0, 1, 2] * 9):
            events = [Event(str(uuid4()), "job", bytes([i]) * n) for i, n in enumerate(sizes)]
            raw = pack(">5I", 1, 0, 17, len(events), 1)
            raw += b"".join(pack(">I", len(e.payload)) + e.payload for e in events)
            wire = codec.pack(events)
            self.assertEqual(wire, codec.encode(raw, True))
            vector = b"".join(e._binary for e in events)
            meta = dict(bin=True, kind="job", at=False, ex=False, due=1, root=str(uuid4())[:34])
            order = list(reversed(range(len(events))))
            schedule = b"".join(i.to_bytes(3, "big") for i in order)
            for ranks, times in ((range(len(events)), None), (order, schedule)):
                actual = codec.rows([[orjson.dumps(meta), wire, None, vector, times]])
                self.assertEqual([r.event_id for r in actual], [events[i].event_id for i in ranks])
                self.assertEqual([r.payload for r in actual], [events[i].payload for i in ranks])

    def test_large_partial_frames_share_one_budget_and_survive_inflight_eviction(self):
        codec = Codec(True)
        events = [Event(str(uuid4()), "job", bytes([i]) * 8192) for i in range(64)]
        vector = b"".join(e._binary for e in events)
        wire = codec.pack(events)
        meta = dict(bin=True, kind="job", at=False, ex=False, due=1, root=str(uuid4())[:34], count=1)
        for i in range(5):
            meta["frame"] = f"1|0|r0@{i}"
            codec.rows([[orjson.dumps(meta), wire, None, vector, None]])
            if i == 0:
                pending = codec.snapshot("1", False)
        self.assertEqual(len(codec.partial), 4)
        self.assertNotIn("1|0|r0@0", codec.partial)
        meta.update(frame="1|0|r0@0", first=64)
        row, = codec.rows([[orjson.dumps(meta)]], cache=pending)
        self.assertEqual((row.event_id, row.payload), (events[-1].event_id, events[-1].payload))


class SingleCosts(unittest.IsolatedAsyncioTestCase):
    async def test_compact_headers_reuse_only_matching_routes(self):
        q = DistributedQueue(["redis://127.0.0.1:1"], maintenance_interval_ms=0, fast_single=True,
                             auto_batch=False, completion_grace_ms=0, fanout_groups=["g1", "g2"])
        self.addAsyncCleanup(q.aclose)
        q._running = True
        q._compact = AsyncMock(return_value=1)
        previous = None
        for lane, kind, ttl, due in ((1, "a", None, None), (1, "a", None, None), (1, "a", 10, None),
                                    (2, "b", 10, None), (2, "b", 10, 1700000000000), (2, "b", 10, 1700000000001)):
            event = Event(str(uuid4()), kind, b"bytes", due)
            await q.publish_event(lane, event, ttl_ms=ttl)
            _, _, route, _, _, body = q._compact.await_args.args
            expected = (b"S" if due else b"I") + orjson.dumps([str(lane), kind, bool(due), ttl or False, ["g1", "g2"]])
            self.assertEqual(route, expected)
            if route == previous:
                self.assertIs(route, previous)
            self.assertEqual(body, (str(due).encode() if due else b"") + event.event_id.encode()
                             + b"0\x01" + kind.encode() + event.payload)
            previous = route

    async def test_initial_and_repeated_offer_send_the_id_once(self):
        q = DistributedQueue(["redis://127.0.0.1:1"], maintenance_interval_ms=0, fast_single=True,
                             auto_batch=False, completion_grace_ms=0)
        self.addAsyncCleanup(q.aclose)
        q._running = True
        for when in (None, 1700000000000):
            q._compact = AsyncMock(side_effect=(-1, 1))
            q._local = AsyncMock(return_value=1)
            event = Event(str(uuid4()), "job", b"data", when)
            self.assertTrue(await q.publish_event(1, event))
            self.assertEqual(q._compact.await_count, 2)
            for call in q._compact.await_args_list:
                _, file, _, key, _, body = call.args
                self.assertEqual((file, key), ("offer.lua", b""))
                start = 13 if when else 0
                self.assertEqual(body[start:start + 36], event.event_id.encode())

    @unittest.skipUnless(os.environ.get("TAMMAR_TEST_CONTAINER") == "1", "needs a Valkey container")
    async def test_compact_offers_preserve_immediate_and_scheduled_ids(self):
        for when in (None, 1700000000000):
            async with DistributedQueue([os.environ.get("VALKEY_URL", "redis://127.0.0.1:6379")],
                                        namespace=uuid4().hex, maintenance_interval_ms=0,
                                        fast_single=True, auto_batch=False, completion_grace_ms=0) as q:
                await q.create_consumer_group(1, "g")
                events = [Event(str(uuid4()), "job", bytes([i]), when) for i in range(2)]
                for event in events:
                    self.assertTrue(await q.publish_event(1, event))
                    self.assertFalse(await q.publish_event(1, event))
                for event in events:
                    row = await q.consume_event(1, "g", scheduled=when is not None)
                    self.assertEqual((row.event_id, row.payload, row.scheduled_at_ms),
                                     (event.event_id, event.payload, when))
                    self.assertTrue(await q.ack_event(1, "g", row.receipt))


class PersistenceCosts(unittest.IsolatedAsyncioTestCase):
    async def test_bulk_delete_is_bounded_and_prefix_scoped(self):
        client = Mock()
        client.delete_objects.return_value = {}
        store = S3PersistenceStore("bucket", "private/", client=client)
        shard = _Shard(None, dict(namespace="jobs", store=store), 0)
        keys = [f"jobs/0/old/{i}" for i in range(2001)]
        await shard._remove(keys)
        calls = client.delete_objects.call_args_list
        self.assertEqual([len(c.kwargs["Delete"]["Objects"]) for c in calls], [1000, 1000])
        self.assertEqual([row["Key"] for c in calls for row in c.kwargs["Delete"]["Objects"]],
                         ["private/" + key for key in keys[:-1]])
        self.assertTrue(all(c.kwargs["Bucket"] == "bucket" and c.kwargs["Delete"]["Quiet"] for c in calls))
        client.delete_object.assert_called_once_with(Bucket="bucket", Key="private/" + keys[-1])

    async def test_bulk_delete_falls_back_for_non_xml_keys_and_prefixes(self):
        for ch in ("\0", "\x08", "\x0b", "\x0c", "\x0e", "\x1f", "\ud800", "\udfff", "\ufffe", "\uffff"):
            for prefix, keys in ((f"p{ch}/", ["a", "b"]), ("p/", ["a", f"b{ch}"])):
                with self.subTest(prefix=prefix, keys=keys):
                    client = Mock()
                    client.delete_objects.return_value = {}
                    store = S3PersistenceStore("bucket", prefix, client=client)
                    shard = _Shard(None, dict(namespace="jobs", store=store), 0)
                    await shard._remove(keys)
                    client.delete_objects.assert_not_called()
                    self.assertCountEqual([c.kwargs["Key"] for c in client.delete_object.call_args_list],
                                          [prefix + key for key in keys])

    async def test_non_xml_key_preserves_already_completed_batches(self):
        client = Mock()
        client.delete_objects.return_value = {}
        store = S3PersistenceStore("bucket", "p/", client=client)
        shard = _Shard(None, dict(namespace="jobs", store=store), 0)
        first = ["\t\n\r&<>한글\U0001f600"] + [str(i) for i in range(999)]
        await shard._remove(first + ["a", "b\uffff", "c"])
        client.delete_objects.assert_called_once()
        objects = client.delete_objects.call_args.kwargs["Delete"]["Objects"]
        self.assertEqual([obj["Key"] for obj in objects], ["p/" + key for key in first])
        self.assertCountEqual([c.kwargs["Key"] for c in client.delete_object.call_args_list],
                              ["p/a", "p/b\uffff", "p/c"])

    async def test_bulk_delete_partial_error_keeps_objects_for_next_sweep(self):
        client = Mock()
        client.delete_objects.side_effect = [{"Errors": [{"Code": "AccessDenied"}]}, {}]
        store = S3PersistenceStore("bucket", client=client)
        shard = _Shard(None, dict(namespace="jobs", store=store, age=10, sweep=1000, ttl=30000), 0)
        shard._run = AsyncMock(return_value=(None, b"", None, None, []))
        shard.objects = {1: "jobs/0/one", 2: "jobs/0/two"}
        with self.assertRaisesRegex(RuntimeError, "AccessDenied"):
            await shard._sweep()
        self.assertEqual(len(shard.objects), 2)
        await shard._sweep()
        self.assertEqual(shard.objects, {})
        self.assertEqual(client.delete_objects.call_count, 2)

    async def test_single_delete_clients_keep_working(self):
        client = SimpleNamespace(delete_object=Mock())
        store = S3PersistenceStore("bucket", "test/", client=client)
        shard = _Shard(None, dict(namespace="jobs", store=store), 0)
        await shard._remove(["one", "two"])
        self.assertCountEqual([c.kwargs["Key"] for c in client.delete_object.call_args_list],
                              ["test/one", "test/two"])

    async def test_unsupported_bulk_endpoint_and_custom_delete_hooks(self):
        client = Mock()
        client.delete_objects.side_effect = NotImplementedError()
        store = S3PersistenceStore("bucket", client=client)
        shard = _Shard(None, dict(namespace="jobs", store=store), 0)
        await shard._remove(["one", "two"])
        self.assertEqual(client.delete_object.call_count, 2)
        store.delete = AsyncMock()
        await shard._remove(["one", "two"])
        self.assertEqual(store.delete.await_count, 2)

    @unittest.skipUnless(os.environ.get("TAMMAR_TEST_CONTAINER") == "1" and os.environ.get("TAMMAR_TEST_S3"),
                         "needs the local S3 mock")
    async def test_s3_multi_delete_keeps_other_objects(self):
        import boto3
        client = boto3.client("s3", region_name="us-east-1", endpoint_url=os.environ["TAMMAR_TEST_S3"],
                              aws_access_key_id="test", aws_secret_access_key="test")
        self.addCleanup(client.close)
        store = S3PersistenceStore("pypersist", f"pypersist/{uuid4().hex}/", client=client)
        shard = _Shard(None, dict(namespace="jobs", store=store), 0)
        for key in ("one", "two", "live"):
            await store.put(key, b"value")
        with patch.object(client, "delete_objects", wraps=client.delete_objects) as bulk:
            await shard._remove(["one", "two", "missing"])
            bulk.assert_called_once()
        self.assertEqual(await store.list(""), ["live"])
        await store.delete("live")

    async def test_single_object_restore_decodes_one_time(self):
        store = MemoryPersistenceStore()
        await store.put("jobs/0/one", _encode(0, [], _Draft()))
        shard = _Shard(SimpleNamespace(_codec=Codec(True)), dict(namespace="jobs", store=store), 0)
        shard.recovery = ["jobs/0/one"]
        shard._lease = AsyncMock(return_value=(True, False))
        shard._begin = AsyncMock(return_value=True)
        shard._run = AsyncMock(return_value=[b""])
        with patch("tammar._persistence._object_items", wraps=_object_items) as decode:
            await shard._recover()
            decode.assert_called_once()
