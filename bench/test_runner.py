"""Fast, service-free checks for the Docker harness."""
import io
import os
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import Mock, patch

import run


class RunnerTests(unittest.TestCase):
    def test_publish_only_measures_fresh_sessions_without_a_subscriber(self):
        proc = Mock(stdin=io.BytesIO())
        proc.wait.return_value = 0
        # Each session starts with one initial call and one unmeasured round.
        warm = [[b"READY"], [0, 100, 99, 1], [0, 100, 99, 1]]
        first = warm + [[0, 1_000_000, 8, 0], [0, 4_000_000, 12, 0], [b"RSS", 1024]]
        second = warm + [[0, 1_000_000, 4, 0], [0, 2_000_000, 8, 0], [b"RSS", 1024]]
        with patch("run.docker", return_value="OK"), patch("run.client", return_value=proc) as client, \
                patch("run.receive", side_effect=first + second), patch("builtins.print"), run.ExitStack() as stack:
            cluster = run.Cluster(stack, "image", 1, publish_only=True)
            self.assertFalse(cluster.sub)
            cluster.counters = Mock(side_effect=[(0, 0, 0, 1, 5), (0, 0, 0, 5, 33),
                                                 (0, 0, 0, 9, 60), (0, 0, 0, 13, 80)])
            stats = cluster.run("rust", "rust", mode="single", width=1, n=2, warm=1,
                                rounds=2, sessions=2, measure=True)
        self.assertEqual([c.args[-1]["ROLE"] for c in client.call_args_list], ["pub", "pub"])
        self.assertIsNone(stats["receiver"])
        self.assertEqual((stats["jobs"], stats["total_jobs_s"]), (8, 1000))
        self.assertEqual(stats["pub_throttled_rounds"], [])
        self.assertEqual([(s["total_jobs_s"], s["median_jobs_s"], s["pub_us_job"], s["script_us_job"])
                          for s in stats["sessions"]], [(800, 1250, 5, 7), (1333, 1500, 3, 5)])

    def test_reply_handles_adjacent_lines_and_stalled_partial_output(self):
        read, write = os.pipe()
        with os.fdopen(read, "rb") as pipe, os.fdopen(write, "wb", buffering=0) as writer:
            process = Mock(stdout=pipe, replies=bytearray())
            writer.write(b"1 2\nRSS 42\nDO")
            self.assertEqual(run.receive(process), [b"1", b"2"])
            self.assertEqual(run.receive(process), [b"RSS", b"42"])
            with self.assertRaises(TimeoutError):
                run.receive(process, .01)
            writer.write(b"NE\n")
            self.assertEqual(run.receive(process), [b"DONE"])

    def test_fixture_layout_and_shard_order(self):
        with tempfile.TemporaryDirectory() as tmp:
            # The last two cases cross the 1 MiB write boundary.
            for shards, size, printable in [(1, 1, False), (1, 32, True), (2, 33, False),
                                            (4, 17, False), (1, 4099, True), (2, 4099, False)]:
                count = 260 if size > 4096 else 1200
                run.fixtures(Path(tmp), shards, count, size, printable)
                for shard in range(shards):
                    data = (Path(tmp) / f"jobs{shard}.bin").read_bytes()
                    self.assertEqual(len(data), count * (16 + size))
                    seen = set()
                    for i in range(count):
                        pos = i * (16 + size)
                        key = data[pos:pos + 16]
                        self.assertEqual(uuid.UUID(bytes=key).version, 4)
                        self.assertEqual(key[-1] % shards, shard)
                        if shards > 1:
                            self.assertEqual(int.from_bytes(key[:6] + key[9:11], "big"), i)
                        if printable:
                            self.assertTrue(data[pos + 16:pos + 16 + size].decode("ascii").isprintable())
                        seen.add(key)
                    self.assertEqual(len(seen), count)

    def test_interop_keeps_every_direction_and_mode(self):
        from interop import cases
        runs = list(cases(("bulk", "fast", "split")))
        self.assertEqual(len(runs), 120)
        self.assertEqual(set(runs), {(a, b, mode, scheduled)
                                     for a in run.CLIENTS for b in run.CLIENTS if a != b
                                     for mode in ("bulk", "fast", "split") for scheduled in (False, True)})

    def test_interop_requires_both_clients_to_finish_both_rounds(self):
        from interop import verify
        for failure in ("", "bad reply", "exit"):
            clients = [Mock(stdin=io.BytesIO()), Mock(stdin=io.BytesIO())]
            for i, client in enumerate(clients):
                client.wait.return_value = int(i == 1 and failure == "exit")
            replies = [[b"READY"]] * 2 + [[b"DONE"]] * 4
            if failure == "bad reply":
                replies[-1] = [b"ERROR"]
            with patch("interop.launch", side_effect=clients), patch("interop.receive", side_effect=replies), \
                    patch("interop.verify_empty") as empty:
                if failure:
                    with self.assertRaises(RuntimeError):
                        verify("go", "rust", "bulk", False)
                else:
                    verify("go", "rust", "bulk", False)
                    empty.assert_awaited_once()
                for client in clients:
                    self.assertEqual(client.stdin.getvalue(), b"GO\nGO\n")


if __name__ == "__main__":
    unittest.main()
