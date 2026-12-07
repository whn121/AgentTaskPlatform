"""Injectable UTC and monotonic clocks, with explicit microsecond units."""
from dataclasses import dataclass
from threading import Lock
from typing import Protocol
import asyncio
import time

from .domain.types import integer


@dataclass(frozen=True)
class TimePoint:
    utc_us: int
    monotonic_us: int


class Clock(Protocol):
    def now(self) -> TimePoint: ...


class WaitingClock(Clock, Protocol):
    async def sleep_until(self, monotonic_us: int) -> None: ...


class SystemClock:
    def now(self) -> TimePoint:
        return TimePoint(time.time_ns() // 1000, time.monotonic_ns() // 1000)

    async def sleep_until(self, monotonic_us: int) -> None:
        integer(monotonic_us, "monotonic_us")
        while (remaining := monotonic_us - self.now().monotonic_us) > 0:
            await asyncio.sleep(remaining / 1_000_000)


class ManualClock:
    """Thread-safe deterministic clock; only explicitly injected by tests/callers."""
    def __init__(self, utc_us: int = 1_800_000_000_000_000, monotonic_us: int = 0):
        self._lock = Lock()
        self._time = TimePoint(integer(utc_us, "utc_us"), integer(monotonic_us, "monotonic_us"))
        self._waiters: list[tuple[int, asyncio.AbstractEventLoop, asyncio.Future]] = []

    def now(self) -> TimePoint:
        with self._lock:
            return self._time

    def advance(self, microseconds: int) -> None:
        integer(microseconds, "microseconds")
        with self._lock:
            self._time = TimePoint(integer(self._time.utc_us + microseconds, "utc_us"),
                                   integer(self._time.monotonic_us + microseconds, "monotonic_us"))
            ready = [w for w in self._waiters if w[0] <= self._time.monotonic_us]
        for _, loop, future in ready:
            loop.call_soon_threadsafe(self._wake, future)

    def set_utc(self, utc_us: int) -> None:
        """Deliberately permits UTC rollback for fault tests; monotonic is unchanged."""
        integer(utc_us, "utc_us")
        with self._lock:
            self._time = TimePoint(utc_us, self._time.monotonic_us)

    @staticmethod
    def _wake(future: asyncio.Future) -> None:
        if not future.done():
            future.set_result(None)

    async def sleep_until(self, monotonic_us: int) -> None:
        """Only advance() wakes time waits; wall-clock sleep is never implicit."""
        integer(monotonic_us, "monotonic_us")
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        waiter = (monotonic_us, loop, future)
        with self._lock:
            if self._time.monotonic_us >= monotonic_us:
                return
            self._waiters.append(waiter)
        try:
            await future
        finally:
            with self._lock:
                self._waiters.remove(waiter)
