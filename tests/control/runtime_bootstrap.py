"""Private fixture host bootstrap; never imported by production.

Async unittest methods already have a loop. Their synchronous fixture builders
run on this retained host thread, where Database/Engine can use the same public
pre-loop initialization APIs as the real host. This is test infrastructure,
NOT an implementation of bounded Python Thread.start(). Use an external test
process timeout. An uncertain helper retains its thread/Future references.
"""
import asyncio
from concurrent.futures import Future
from functools import wraps
import threading

_owners = set()
_lock = threading.Lock()
_start = threading.Thread.start


def preloop(function):
    @wraps(function)
    def invoke(*args, **kwargs):
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return function(*args, **kwargs)
        result = Future()
        def host():
            try:
                result.set_result(function(*args, **kwargs))
            except BaseException as error:
                result.set_exception(error)
        thread = threading.Thread(target=host, name='fixture-preloop-host', daemon=False)
        owner = (thread, result)
        with _lock:
            _owners.add(owner)
        _start(thread)
        # Waiting here is fixture setup only, not a Runtime API.
        try:
            value = result.result(timeout=15)
        finally:
            if result.done():
                thread.join(3)
                if not thread.is_alive():
                    with _lock:
                        _owners.discard(owner)
        return value
    return invoke


@preloop
def prepared_engine(*args, **kwargs):
    from agent_task_platform.runtime.engine import RuntimeEngine
    engine = RuntimeEngine(*args, **kwargs)
    engine.prepare()
    return engine
