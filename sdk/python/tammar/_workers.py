"""Native adaptive polling and bounded callback dispatch."""
import asyncio
from inspect import isawaitable

from math import isfinite

from ._protocol import number, subscriber


async def _call(fn, *args):
    result = fn(*args)
    return await result if isawaitable(result) else result


def _reason(error, default="Event handler failed"):
    # Valkey stores UTF-8. File names and other undecodable bytes can put lone surrogates in a message.
    text = str(error)[:512].encode("utf-16", "surrogatepass").decode("utf-16", "replace")
    return text.replace("\0", "").strip() or default


async def _settled(job):
    # Cancellation must not redeliver work that already finished.
    task = asyncio.create_task(job)
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await asyncio.wait((task,))
        raise


class Seats:
    """Deliveries that a pool may still claim."""
    def __init__(self, free):
        self.free = free
        self.freed = asyncio.Event()

    def give(self, count):
        if count:
            self.free += count
            self.freed.set()


async def process(queue, lane, group, handler, limit, concurrency, options, on_error=None, seats=None):
    if seats is None:
        return await _process(queue, lane, group, handler, limit, concurrency, options, on_error)
    # Reserve before the claim, then keep only what it returned.
    held = min(limit, seats.free)
    seats.free -= held

    def claimed(count):
        nonlocal held
        seats.give(held - count)
        held = count

    try:
        return await _process(queue, lane, group, handler, held, concurrency, options, on_error, claimed)
    finally:
        seats.give(held)


async def _process(queue, lane, group, handler, limit, concurrency, options, on_error=None, claimed=None):
    number(limit, 1, 1000)
    number(concurrency, 1, 1000)
    if not callable(handler):
        raise TypeError("Expected an event handler")
    rows, clock = await queue._claim(lane, group, limit, timed=True, **options)
    if claimed:
        claimed(len(rows))
    if not rows:
        return 0
    loop = asyncio.get_running_loop()
    ready, failures, errors = [], {}, []
    events = iter(rows)

    async def settle(ids, submit):
        if not ids:
            return
        try:
            if await submit(ids) != len(ids):
                raise RuntimeError("One or more receipts were rejected")
        except Exception as error:
            errors.append(error)

    def acknowledge(ids):
        return queue.ack_events(lane, group, ids)

    def fail(ids):
        # Most failures share the first reason. Name only the receipts that differ.
        first = failures[ids[0]]
        reasons = {token: reason for token, reason in failures.items() if reason != first}
        return queue._run("e:fail", dict(subscriber(lane, group), ids=ids, reason=first, reasons=reasons))

    async def run():
        for event in events:
            if loop.time() >= clock + event.ack_due_at_ms / 1000:
                errors.append(TimeoutError("ACK deadline passed before handler start"))
                continue
            try:
                value = handler(event)
                if isawaitable(value):
                    await value
                ready.append(event.receipt)
            except asyncio.CancelledError:
                # Start no more handlers. Those already running can still finish.
                for _ in events:
                    pass
                raise
            except Exception as error:
                failures[event.receipt] = _reason(error)
                errors.append(error)

    # Reserve time to acknowledge completed handlers while others are waiting.
    early = None

    def flush():
        nonlocal ready, early
        if ready:
            early = asyncio.create_task(settle(ready, acknowledge))
            ready = []

    async def finish():
        if early:
            await early
        await settle(ready, acknowledge)
        await settle(list(failures), fail)

    remaining = clock + min(e.ack_due_at_ms for e in rows) / 1000 - loop.time()
    timer = loop.call_later(remaining - min(1, remaining / 4), flush)
    try:
        if concurrency == 1:
            await run()
        else:
            runs = (run() for _ in range(min(len(rows), concurrency)))
            for result in await asyncio.gather(*runs, return_exceptions=True):
                if result is not None:
                    raise result
    finally:
        timer.cancel()
        await _settled(finish())
    if errors:
        failure = RuntimeError(f"Batch processing failed with {len(errors)} error(s)")
        failure.__cause__ = errors[0]
        if on_error is None:
            raise failure
        await _call(on_error, failure)
    return len(rows)


async def poll(queue, callback, stop, controller, interval_ms, idle_ms, max_idle_ms, read_load, on_sample,
               on_error=None, seats=None):
    for value in (interval_ms, idle_ms, max_idle_ms):
        number(value, 1, 2147483647)
    if any(fn is not None and not callable(fn) for fn in (read_load, on_sample)):
        raise TypeError("Expected worker callbacks")
    control = Controller(controller)
    width = control.width
    loop = asyncio.get_running_loop()
    started = loop.time()
    polls = hits = completed = latency = 0
    wait, cap = idle_ms, max(idle_ms, max_idle_ms)
    running, idle = set(), set()
    signals = {asyncio.create_task(signal.wait()) for signal in (queue._stop, stop) if signal is not None}

    async def once():
        nonlocal polls, hits, completed, latency, wait
        before = loop.time()
        try:
            count = await callback()
        except (TypeError, ValueError):
            raise  # Invalid arguments fail every poll.
        except Exception as error:
            if on_error is None or queue._stop.is_set():
                raise
            await _call(on_error, error)
            count = 0
        polls += 1
        if count:
            hits += 1
            completed += count
            latency += (loop.time() - before) * 1000
            wait = idle_ms
        else:
            delay, wait = wait, min(wait * 2, cap)
            task = asyncio.current_task()
            idle.add(task)
            try:
                await asyncio.sleep(delay / 1000)
            finally:
                idle.discard(task)

    try:
        while not queue._stop.is_set() and not (stop and stop.is_set()):
            while len(running) < width and (seats is None or seats.free > 0):
                running.add(asyncio.create_task(once()))
                if seats:
                    # Let the poll reserve its deliveries.
                    await asyncio.sleep(0)
            waiting = running | signals
            if seats:
                seats.freed.clear()
                waiting.add(freed := asyncio.create_task(seats.freed.wait()))
            delay = max(0, started + interval_ms / 1000 - loop.time())
            try:
                done, _ = await asyncio.wait(waiting, timeout=delay,
                                             return_when=asyncio.FIRST_COMPLETED)
            finally:
                if seats:
                    freed.cancel()
            if seats:
                done.discard(freed)
            if done & signals:
                break
            for task in done:
                running.remove(task)
                task.result()
            if loop.time() - started >= interval_ms / 1000:
                sample = dict(await _call(read_load) or {}) if read_load else {}
                now = loop.time()
                sample.update(elapsedMs=(now - started) * 1000, completed=completed,
                              hitRatio=hits / polls if polls else 0, meanLatencyMs=latency / hits if hits else 0)
                polls = hits = completed = latency = 0
                started = now
                width = control.update(sample)
                if on_sample:
                    await _call(on_sample, sample, width)
    finally:
        for task in signals | idle:
            task.cancel()
        results = await asyncio.gather(*running, *signals, return_exceptions=True)
    for result in results:
        if isinstance(result, Exception):
            raise result

def workers_for_capacity(capacity, workers_per_unit=1, minimum=1, maximum=16):
    number(minimum, 1, number(maximum, 1, 16))
    if not isfinite(capacity) or capacity < 0 or not isfinite(workers_per_unit) or workers_per_unit <= 0:
        raise ValueError("Invalid worker capacity")
    return max(minimum, int(min(maximum, capacity * workers_per_unit)))


class Controller:
    def __init__(self, options):
        self.low, self.high = options["min"], options["max"]
        self.unit, self.target = options["workersPerUnit"], options["targetLatencyMs"]
        self.width = number(options.get("initial", self.low), self.low, self.high)
        workers_for_capacity(1, self.unit, self.low, self.high)
        if not isfinite(self.target) or self.target <= 0:
            raise ValueError("Invalid target latency")
        self.limit = self.ceiling = self.high
        self.busy = self.slow = self.idle = self.settle = 0
        self.probe = None

    def _resize(self, width):
        self.busy = self.slow = self.idle = 0
        self.width = width
        self.settle = 1
        self.probe = None
        return width

    def update(self, sample):
        if "capacity" in sample:
            limit = workers_for_capacity(sample["capacity"], self.unit, self.low, self.high)
            if limit != self.limit:
                self.limit = self.ceiling = limit
                self.probe, self.busy = None, 0
                if self.width > limit:
                    return self._resize(limit)
        if self.settle:
            self.settle -= 1
            return self.width
        hits, latency, backlog = sample["hitRatio"], sample["meanLatencyMs"], sample.get("backlog")
        if backlog is not None:
            number(backlog, 0, 2**53 - 1)
        rate = sample["completed"] * 1000 / sample["elapsedMs"]
        busy = rate > 0 and (hits >= .7 if backlog is None else backlog > self.width)
        idle = hits < .1 if backlog is None else backlog == 0 and hits < .4
        self.idle = self.idle + 1 if idle else 0
        self.slow = self.slow + 1 if latency > self.target * 1.25 else 0
        if self.idle >= 3:
            self.ceiling = self.limit
            return self._resize(max(self.low, self.width // 2))
        if self.slow >= 2 and self.width > self.low:
            self.ceiling = self.width - 1
            return self._resize(max(self.low, self.width * 3 // 4))
        if self.probe and busy:
            width, baseline, first = self.probe
            if first is None:
                self.probe = width, baseline, rate
            else:
                self.probe = None
                if (rate + first) / 2 < baseline * 1.05:
                    self.ceiling = width
                    return self._resize(width)
            return self.width
        self.probe = None
        self.busy = self.busy + 1 if busy and latency <= self.target else 0
        if self.busy >= 2 and self.width < self.ceiling:
            previous = self.width
            self._resize(min(self.ceiling, (3 * previous + 1) // 2))
            self.probe = previous, rate, None
        return self.width
