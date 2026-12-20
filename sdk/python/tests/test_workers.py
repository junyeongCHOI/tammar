"""Idle backoff of the worker pool. Mirrors test/workers.test.mjs."""
import asyncio
import time
import unittest
from types import SimpleNamespace

from tammar._workers import poll

CONTROL = dict(min=1, max=1, workersPerUnit=1, targetLatencyMs=25)


async def polls(seconds, idle_ms, max_idle_ms, work=lambda n: 0):
    times, stop = [], asyncio.Event()

    async def claim():
        times.append(time.monotonic())
        return work(len(times))

    queue = SimpleNamespace(_stop=asyncio.Event())
    task = asyncio.create_task(poll(queue, claim, stop, CONTROL, 1000, idle_ms, max_idle_ms, None, None))
    await asyncio.sleep(seconds)
    stop.set()
    await task
    return times


class IdleBackoff(unittest.IsolatedAsyncioTestCase):
    async def test_empty_polls_back_off_up_to_max_idle(self):
        self.assertGreater(len(await polls(.3, 5, 5)), 25)
        self.assertLess(len(await polls(.3, 5, 80)), 12)

    async def test_a_poll_that_finds_work_resets_the_wait(self):
        times = await polls(.3, 5, 80, lambda n: 1 if n == 6 else 0)
        self.assertGreater(len(times), 8)
        self.assertLess(times[7] - times[5], .04)


if __name__ == "__main__":
    unittest.main()
