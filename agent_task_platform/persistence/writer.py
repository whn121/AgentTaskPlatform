"""Bounded single-writer queue with reserved control capacity."""
from collections import deque
from concurrent.futures import Future
from dataclasses import dataclass
from threading import Condition, Thread
from typing import Callable
import time

from ..domain.errors import StorageUnavailable


@dataclass
class Work:
    function: Callable
    future: Future
    deadline: float


class Writer:
    def __init__(self, open_connection: Callable, execute: Callable):
        self._open = open_connection
        self._execute = execute
        self._cv = Condition()
        self._normal: deque[Work] = deque()
        self._control: deque[Work] = deque()
        self._closed = False
        self._started: Future = Future()
        self._thread = Thread(target=self._run, name="controlled-m1-sqlite", daemon=False)
        self._thread.start()
        self._started.result()

    def submit(self, function: Callable, *, control: bool = False, timeout: float = 5) -> Future:
        if timeout <= 0:
            raise StorageUnavailable("command deadline expired")
        work = Work(function, Future(), time.monotonic() + timeout)
        with self._cv:
            queue = self._control if control else self._normal
            if self._closed or len(queue) >= (16 if control else 48):
                raise StorageUnavailable("writer closed or full")
            queue.append(work)
            self._cv.notify()
        return work.future

    def close(self) -> None:
        with self._cv:
            self._closed = True
            self._cv.notify_all()
        self._thread.join()

    def _run(self) -> None:
        try:
            conn = self._open()
        except BaseException as exc:
            self._started.set_exception(exc)
            return
        self._started.set_result(None)
        streak = 0
        try:
            while True:
                with self._cv:
                    while not self._normal and not self._control and not self._closed:
                        self._cv.wait()
                    if not self._normal and not self._control:
                        return
                    if self._control and (streak < 8 or not self._normal):
                        work = self._control.popleft()
                        streak += 1
                    else:
                        work = self._normal.popleft()
                        streak = 0
                # Cancellation before start means no command ran. Once running,
                # Future.cancel() cannot pretend a transaction was rolled back.
                if not work.future.set_running_or_notify_cancel():
                    continue
                try:
                    if time.monotonic() >= work.deadline:
                        raise StorageUnavailable("queued command expired")
                    work.future.set_result(self._execute(conn, work.function, work.deadline))
                except BaseException as exc:
                    work.future.set_exception(exc)
        finally:
            conn.close()
