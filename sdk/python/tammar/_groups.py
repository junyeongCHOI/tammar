"""Consumer groups that a client created, kept to recreate them after a data loss."""
import asyncio
import re
from time import monotonic

_MISSING = re.compile("unknown consumer group|no subscriber for event type|"
                      "required consumer group missing or not subscribed", re.IGNORECASE)
_CHECK = 5


class DeclaredGroups:
    # A data loss also removes the store's birth mark, which tells a lost group from a deleted one.
    def __init__(self, run):
        self._run = run
        self._groups = {}
        self._born = self._active = None
        self._restored = self._checked = float("-inf")

    async def add(self, group):
        self._groups[group["lane"], group["name"]] = group
        if self._born is None:
            try:
                self._born = await self._run("e:born", {})
            except Exception:
                pass  # Without a mark, a missing group counts as deleted.

    def edit(self, group, **edit):
        if found := self._groups.get((group["lane"], group["name"])):
            found["config"].update(edit)

    def discard(self, group):
        self._groups.pop((group["lane"], group["name"]), None)

    async def recover(self, error):
        """Whether to send a refused call again. Nothing of it was executed."""
        return bool(self._groups) and _MISSING.search(str(error)) is not None and await self._check()

    async def check_idle(self):
        """Dispatch reads report no missing group, so an idle one looks for a data loss now and then."""
        if self._groups and monotonic() - self._checked >= _CHECK:
            await self._check()

    async def _check(self):
        # One caller's cancellation must not stop the others.
        if self._active is None:
            self._active = asyncio.create_task(self._restore())
            self._active.add_done_callback(self._finished)
        return await asyncio.shield(self._active)

    def _finished(self, task):
        self._active = None
        if not task.cancelled():
            task.exception()

    async def _restore(self):
        self._checked = monotonic()
        born = await self._run("e:born", {})
        if self._born is None or born == self._born:
            return monotonic() - self._restored < _CHECK
        for group in list(self._groups.values()):
            try:
                await self._run("e:create", group)
            except Exception as error:
                # Another client recreated it with settings of its own.
                if "already has" not in str(error):
                    raise
        self._born = await self._run("e:born", {})
        self._restored = monotonic()
        return True
