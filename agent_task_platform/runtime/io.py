"""Bounded async facade; SQLite remains on its existing transaction writer."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from functools import partial


class RepositoryIO:
    def __init__(self):
        self._pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix='runtime-repository')
        # Reserve two lanes for control commands, independently of ordinary work.
        self._ordinary = asyncio.Semaphore(2)
        self._control = asyncio.Semaphore(2)
        self._closed = False

    async def call(self, fn, *args, control=False, **kwargs):
        if self._closed:
            raise RuntimeError('repository facade closed')
        async with (self._control if control else self._ordinary):
            future = asyncio.wrap_future(self._pool.submit(partial(fn, *args, **kwargs)))
            try:
                # Bound event-loop notification latency even on hosts whose
                # cross-thread selector wakeup is delayed. Never resubmit SQL.
                while not future.done():
                    await asyncio.wait((future,), timeout=.05)
                return future.result()
            except asyncio.CancelledError:
                # Do not abandon an executing transaction or release a local lane early.
                await asyncio.shield(future)
                raise

    def close(self):
        self._closed = True
        self._pool.shutdown(wait=True)
