"""Bounded single-writer queue with reserved control capacity."""
from collections import deque
import asyncio
from concurrent.futures import Future
from dataclasses import dataclass
from threading import Condition, Thread, Lock
from typing import Callable
import time
import math

from ..domain.errors import StorageUnavailable


class Submission:
    """Writer-issued evidence for one command/lease, never exception inference."""
    def __init__(self, writer, command_id, lease):
        self.writer, self.command_id, self.lease = writer, command_id, lease
        self._lock = Lock()
        self.phase, self.future = 'NOT_SUBMITTED', None

    def snapshot(self):
        with self._lock:
            return self.phase, self.future


@dataclass
class Work:
    function: Callable
    future: Future
    deadline: float


class Writer:
    # Failed construction must not discard a possibly started native thread.
    _startup_owners = set()
    _startup_lock = Lock()
    _close_owners = set()
    _close_receipts = {}

    def __init__(self, open_connection: Callable, execute: Callable, *, start=True):
        self._open = open_connection
        self._execute = execute
        self._cv = Condition()
        self._normal: deque[Work] = deque()
        self._control: deque[Work] = deque()
        self._closed = False
        self._started: Future = Future()
        self._thread = Thread(target=self._run, name="controlled-m1-sqlite", daemon=False)
        self.startup = 'NOT_STARTED'
        self._start_returned = False
        self._entry_confirmed = False
        self._start_call_finished = True
        self._close_future = None
        self.stop_confirmed = False
        self.join_confirmed = False
        self._worker_error = None
        if start:
            self.prepare()

    def prepare(self):
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise StorageUnavailable('writer initialization requires a pre-loop host')
        with self._cv:
            if self.startup != 'NOT_STARTED' or self._closed:
                raise StorageUnavailable('writer initialization cannot restart')
            self.startup = 'STARTING'
            self._start_call_finished = False
        with self._startup_lock:
            self._startup_owners.add(self)
        try:
            # Both waits are deliberately outside an event loop. Neither has a
            # public bounded-start guarantee; failures retain this owner.
            self._thread.start()
            with self._cv:
                self._start_returned = True
            self._started.result()
            with self._cv:
                if self._closed or not self._entry_confirmed or self._worker_error is not None:
                    raise StorageUnavailable('writer stopped during initialization')
                self._start_call_finished = True
                self.startup = 'READY'
        except BaseException:
            with self._cv:
                self.startup = 'UNKNOWN'
                self._cv.notify_all()
                # This is project evidence of a finished open attempt, NOT an
                # inference from Thread.start's exception text/type.
                failed_open = (self._start_returned and self._entry_confirmed and
                               self._started.done() and self._started.exception() is not None)
            if failed_open:
                self._thread.join()  # Pre-loop caller only, no instance lock.
                with self._cv:
                    if self.stop_confirmed and self._worker_error is None:
                        self.join_confirmed = True
                        self.startup = 'STOPPED'
                if self.startup == 'STOPPED':
                    with self._startup_lock:
                        self._startup_owners.discard(self)
            raise
        finally:
            with self._cv:
                self._start_call_finished = True
                self._cv.notify_all()
        with self._startup_lock:
            self._startup_owners.remove(self)

    def submission(self, command_id, lease):
        return Submission(self, command_id, lease)

    def submit(self, function: Callable, *, control: bool = False, timeout: float = 5,
               submission=None) -> Future:
        with self._cv:
            if submission is not None:
                with submission._lock:
                    if submission.writer is not self or submission.phase != 'NOT_SUBMITTED':
                        raise StorageUnavailable('invalid writer submission')
                    submission.phase = 'UNKNOWN'
            queue = self._control if control else self._normal
            invalid_timeout = type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0
            if (invalid_timeout or self.startup != 'READY' or not self._start_call_finished or self._closed or
                    len(queue) >= (16 if control else 48)):
                if submission is not None:
                    with submission._lock:
                        submission.phase = 'NOT_ACCEPTED'
                raise StorageUnavailable('command deadline expired' if invalid_timeout else 'writer closed or full')
            work = Work(function, Future(), time.monotonic() + timeout)
            # UNKNOWN is established before the first potentially partial queue
            # mutation. A wrapper raising after append cannot forge rejection.
            queue.append(work)
            if submission is not None:
                with submission._lock:
                    submission.future, submission.phase = work.future, 'ACCEPTED'
            self._cv.notify()
        return work.future

    def close(self) -> None:
        owner, completion = False, None
        try:
            with self._cv:
                if self._close_future is not None:
                    completion = self._close_future
                elif self.startup == 'NOT_STARTED':
                    self._closed = self.stop_confirmed = self.join_confirmed = True
                    self.startup = 'STOPPED'
                    return
                elif self.startup == 'STOPPED':
                    return
                elif self.startup != 'READY' or not self._start_call_finished:
                    self._closed = True
                    self._cv.notify_all()
                    raise StorageUnavailable('writer startup ownership unconfirmed')
                else:
                    completion = Future()
                    with self._startup_lock:
                        self._close_receipts[self] = completion
                    owner = True
                    self._close_future = completion
                    self.startup = 'STOPPING'
                self._closed = True
                self._cv.notify_all()
            if not owner:
                return completion.result()
            with self._startup_lock:
                self._close_owners.add(self)
            self._thread.join()
            with self._cv:
                self.join_confirmed = True
                if not self.stop_confirmed or self._worker_error is not None:
                    raise StorageUnavailable('writer exit ownership unconfirmed')
                self.startup = 'STOPPED'
        except BaseException as error:
            if not owner:
                raise
            with self._cv:
                self.startup = 'UNKNOWN'
            completion.set_exception(error)
            raise
        completion.set_result(None)  # Callbacks run outside the instance lock.
        with self._startup_lock:
            self._close_owners.discard(self)
            self._close_receipts.pop(self, None)

    def _run(self) -> None:
        with self._cv:
            self._entry_confirmed = True
            self._cv.notify_all()
        try:
            self._work()
        except BaseException as error:
            with self._cv:
                self._worker_error = error
                self.startup = 'UNKNOWN'
        finally:
            with self._cv:
                self.stop_confirmed = True
                self._cv.notify_all()

    def _work(self) -> None:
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
