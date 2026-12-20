"""Idle backoff of the worker pool. Mirrors test/workers.test.mjs."""
import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from tammar._workers import poll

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


if __name__ == "__main__":
    unittest.main()
