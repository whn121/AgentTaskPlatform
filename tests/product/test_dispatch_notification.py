"""Scheduler wake-up protocol: hints are not a source of truth."""
import asyncio
from types import SimpleNamespace
import unittest

from agent_task_platform.product.host import ProductHost
from agent_task_platform.runtime.engine import Lifecycle


class DispatchNotification(unittest.IsolatedAsyncioTestCase):
    def host(self):
        host = object.__new__(ProductHost)
        host.engine = SimpleNamespace(state=Lifecycle.READY, _bind_loop=lambda: None)
        host._front_requests = set()
        host._front_phase = 'OPEN'
        host.accepting = True
        host._schedule_signal = asyncio.Event()
        host._reconcile_interval = 5
        return host

    async def finish(self, host, dispatcher):
        host.accepting = False
        host._schedule_signal.set()
        await asyncio.wait_for(dispatcher, 1)

    async def test_commit_during_scan_forces_a_second_scan(self):
        host = self.host()
        entered, release, rescanned = (asyncio.Event() for _ in range(3))

        async def scan():
            if not entered.is_set():
                entered.set()
                await release.wait()
            else:
                rescanned.set()

        host._schedule = scan
        task = asyncio.create_task(host._dispatch())
        self.addAsyncCleanup(self.finish, host, task)
        await asyncio.wait_for(entered.wait(), 1)
        host._schedule_signal.set()
        release.set()
        await asyncio.wait_for(rescanned.wait(), 1)  # Faster than the fallback.

    async def test_cancelled_http_waiter_leaves_durable_commit_notification(self):
        host = self.host()
        entered, durable = asyncio.Event(), asyncio.Event()

        async def call(_, *args, **kwargs):
            entered.set()
            await durable.wait()
            return 'committed'

        host.io = SimpleNamespace(call=call)
        delivery = asyncio.create_task(host._front_call(lambda: None, wake_scheduler=True))
        await asyncio.wait_for(entered.wait(), 1)
        delivery.cancel()
        self.assertFalse(host._schedule_signal.is_set())
        durable.set()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(delivery, 1)
        self.assertTrue(host._schedule_signal.is_set())
        self.assertFalse(host._front_requests)

    async def test_reconciliation_runs_without_a_hint(self):
        host = self.host()
        host._reconcile_interval = .02
        visits = 0
        reconciled = asyncio.Event()

        async def scan():
            nonlocal visits
            visits += 1
            if visits == 2:
                reconciled.set()

        host._schedule = scan
        task = asyncio.create_task(host._dispatch())
        self.addAsyncCleanup(self.finish, host, task)
        await asyncio.wait_for(reconciled.wait(), 1)
