"""Idle backoff of the worker pool, mirroring test/workers.test.mjs, and settlement of one batch."""
import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from tammar._workers import poll, process

CONTROL = dict(min=1, max=1, workersPerUnit=1, targetLatencyMs=25)


async def idle_delays(idle_ms, max_idle_ms, work):
    remaining = iter(work)
    delays, stop = [], asyncio.Event()

    async def claim():
        result = next(remaining, None)
        if result is None:
            stop.set()
            return 1
        return result

    async def sleep(delay):
        delays.append(delay * 1000)

    queue = SimpleNamespace(_stop=asyncio.Event())
    with patch("tammar._workers.asyncio", wraps=asyncio, sleep=sleep, FIRST_COMPLETED=asyncio.FIRST_COMPLETED):
        await asyncio.wait_for(poll(queue, claim, stop, CONTROL, 1000, idle_ms, max_idle_ms, None, None), 1)
    return delays


class IdleBackoff(unittest.IsolatedAsyncioTestCase):
    async def test_empty_polls_back_off_up_to_max_idle(self):
        self.assertEqual(await idle_delays(5, 5, [0] * 6), [5] * 6)
        self.assertEqual(await idle_delays(5, 80, [0] * 6), [5, 10, 20, 40, 80, 80])

    async def test_a_poll_that_finds_work_resets_the_wait(self):
        self.assertEqual(await idle_delays(5, 80, [0] * 5 + [1, 0, 0, 0]),
                         [5, 10, 20, 40, 80, 5, 10, 20])


class Settlement(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.acked, self.failed, self.started = [], {}, []
        self.queue = SimpleNamespace(_claim=self.claim, ack_events=self.ack, _run=self.fail_events)

    async def claim(self, lane, group, limit, timed):
        rows = [SimpleNamespace(receipt=i, ack_due_at_ms=60_000) for i in range(limit)]
        return rows, asyncio.get_running_loop().time()

    async def ack(self, lane, group, ids):
        await asyncio.sleep(0)
        self.acked += ids
        return len(ids)

    async def fail_events(self, op, params):
        self.failed.update((i, params["reasons"].get(i, params["reason"])) for i in params["ids"])
        return len(params["ids"])

    def process(self, handler, concurrency, limit):
        async def run(event):
            self.started.append(event.receipt)
            await handler(event.receipt)

        return asyncio.create_task(process(self.queue, 1, "g", run, limit, concurrency, {}))

    async def test_a_cancelled_handler_keeps_finished_work(self):
        async def handler(i):
            if i == 1:
                raise ValueError("bad")
            if i == 2:
                await asyncio.sleep(0.01)
                raise asyncio.CancelledError
            if i > 2:
                await asyncio.sleep(0.02)

        for concurrency, started, acked in ((1, [0, 1, 2], [0]), (4, [0, 1, 2, 3, 4, 5], [0, 3, 4, 5])):
            with self.subTest(concurrency=concurrency):
                self.setUp()
                with self.assertRaises(asyncio.CancelledError):
                    await self.process(handler, concurrency, 8)
                self.assertEqual((self.started, self.acked, self.failed), (started, acked, {1: "bad"}))

    async def test_a_cancelled_batch_settles_before_it_ends(self):
        for concurrency in (1, 3):
            with self.subTest(concurrency=concurrency):
                self.setUp()
                task = self.process(lambda i: asyncio.sleep(60 if i == 2 else 0), concurrency, 3)
                await asyncio.sleep(0.01)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                self.assertEqual(self.acked, [0, 1])

    async def test_cancellation_waits_for_an_ack_in_flight(self):
        entered, release = asyncio.Event(), asyncio.Event()
        ack = self.queue.ack_events

        async def slow(*args):
            entered.set()
            await release.wait()
            return await ack(*args)

        self.queue.ack_events = slow
        task = self.process(lambda i: asyncio.sleep(0), 1, 2)
        await entered.wait()
        task.cancel()
        await asyncio.sleep(0.01)
        self.assertFalse(task.done())
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(self.acked, [0, 1])


if __name__ == "__main__":
    unittest.main()
