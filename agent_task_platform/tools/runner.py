"""Async parent port for the fixed supervisor. Bounded IPC, explicit cleanup."""
import asyncio
import fcntl
import os
from pathlib import Path
import sys
import time
from uuid import uuid4

from .contracts import ToolCode, ToolError
from .observations import failure
from .process_identity import identity, alive
from .snapshots import open_root
from ..domain.types import canonical_json
from ..runtime.decisions import strict_json, DecisionError


def active_group(pgid):
    for entry in Path('/proc').iterdir():
        if entry.name.isdigit():
            try:
                if os.getpgid(int(entry.name)) == pgid and identity(int(entry.name)):
                    return True
            except ProcessLookupError:
                pass
    return False


class ToolRunner:
    def __init__(self, clock, lifecycle_root):
        self.clock = clock
        self.active = {}
        self.lifecycle_root = Path(lifecycle_root)
        self.lifecycle_root.mkdir(mode=0o700, parents=True, exist_ok=True)

    def _lock_fd(self, attempt):
        # Local lifecycle metadata only. The inherited inode lock closes the
        # spawn-before-handshake crash gap without guessing a process PID.
        return os.open(self.lifecycle_root / attempt, os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)

    async def verify_lifecycle(self, attempt):
        fd = self._lock_fd(attempt)
        try:
            end = time.monotonic() + 2
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    return
                except BlockingIOError:
                    if time.monotonic() >= end:
                        raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
                    await asyncio.sleep(.02)
        finally:
            os.close(fd)

    async def old_cleanup(self, process):
        """Observe exact saved identities, never signal an old PID/PGID.

        Lifeline/pdeath owns termination. Reused IDs are not kill authority.
        Unable to prove empty -> maintenance, no retry and no slot release.
        """
        if not process:
            return
        end = time.monotonic() + 2
        while alive(process['supervisor']) or alive(process['worker']):
            if time.monotonic() >= end:
                raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            await asyncio.sleep(.02)
        if active_group(process['pgid']):
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)

    async def run(self, attempt, request, root, *, cancel, on_ready, boundary):
        key = attempt['attempt_id']
        if key in self.active:
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
        now = self.clock.now()
        end_mono = now.monotonic_us + attempt['deadline_at'] - now.utc_us
        if attempt['origin_epoch'] == request['epoch']:
            end_mono = min(end_mono, attempt['end_monotonic'])
        remaining = max(0, min(5_000_000, end_mono - now.monotonic_us))
        if cancel.is_set() or not remaining:
            return failure(ToolCode.CANCELLED if cancel.is_set() else ToolCode.TIMEOUT), None
        root_fd = open_root(root)
        lifecycle_fd = self._lock_fd(key)
        try:
            fcntl.flock(lifecycle_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(root_fd)
            os.close(lifecycle_fd)
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED) from None
        life_read, life_write = os.pipe2(os.O_CLOEXEC)
        nonce = uuid4().hex
        proc = None
        handshake = None
        packet = None
        started = time.monotonic()
        self.active[key] = None
        try:
            async with asyncio.timeout(remaining / 1_000_000):
                proc = await asyncio.create_subprocess_exec(sys.executable, '-I', '-B',
                    str(Path(__file__).with_name('supervisor.py')), str(root_fd), str(life_read), str(os.getpid()), nonce, str(lifecycle_fd),
                    stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                    pass_fds=(root_fd, life_read, lifecycle_fd), close_fds=True, env={'LANG': 'C.UTF-8'}, cwd='/', limit=32768)
            os.close(lifecycle_fd)
            lifecycle_fd = None
            self.active[key] = proc
            await boundary('tool_after_exec', attempt['task_id'])
            os.close(root_fd)
            root_fd = None
            os.close(life_read)
            life_read = None
            wire = {k: v for k, v in request.items() if k != 'epoch'}
            proc.stdin.write(canonical_json(wire).encode() + b'\n')
            await proc.stdin.drain()
            async def exchange():
                nonlocal handshake, packet
                line = await proc.stdout.readline()
                handshake = strict_json(line.decode(), max_bytes=2048)
                if (set(handshake) != {'kind','nonce','supervisor','worker','pgid'} or
                    handshake['kind'] != 'ready' or handshake['nonce'] != nonce or
                    handshake['supervisor'] != identity(proc.pid) or
                    not alive(handshake['worker']) or handshake['pgid'] != handshake['worker']['pid']):
                    raise ToolError(ToolCode.OUTPUT_INVALID)
                await boundary('tool_before_identity', attempt['task_id'])
                # This writes process identity AND dispatch intent before G.
                await on_ready(handshake)
                await boundary('tool_after_intent', attempt['task_id'])
                if cancel.is_set():
                    return {'error_code': 'TOOL_CANCELLED'}
                if self.clock.now().monotonic_us >= end_mono or time.monotonic() - started >= remaining / 1_000_000:
                    return {'error_code': 'TOOL_TIMEOUT'}
                proc.stdin.write(b'G')
                await proc.stdin.drain()
                await boundary('tool_after_start', attempt['task_id'])
                line = await proc.stdout.readline()
                if not line:
                    return {'error_code': 'TOOL_PROCESS_EXIT'}
                packet = strict_json(line.decode(), max_bytes=32768, max_nodes=1024)
                if (set(packet) != {'kind','nonce','clean','error_code','body'} or packet['kind'] != 'result' or
                    packet['nonce'] != nonce or packet['clean'] is not True):
                    raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
                # stderr is bounded by trusted supervisor; no raw error is stored.
                await proc.wait()
                return packet
            work = asyncio.create_task(exchange())
            timer = asyncio.create_task(self.clock.sleep_until(end_mono))
            cancelled = asyncio.create_task(cancel.wait())
            wall_timer = asyncio.create_task(asyncio.sleep(max(0, remaining / 1_000_000 - (time.monotonic() - started))))
            try:
                await asyncio.wait((work, timer, cancelled, wall_timer), return_when=asyncio.FIRST_COMPLETED)
                if cancel.is_set():
                    result = failure(ToolCode.CANCELLED)
                elif timer.done() or wall_timer.done() or self.clock.now().monotonic_us >= end_mono:
                    result = failure(ToolCode.TIMEOUT)
                else:
                    returned = work.result()
                    if returned['error_code']:
                        if returned['error_code'] not in {c.value for c in ToolCode}:
                            raise ToolError(ToolCode.OUTPUT_INVALID)
                        result = failure(returned['error_code'])
                    else:
                        result = strict_json(returned['body'], max_bytes=8192, max_nodes=1024)
                return result, handshake
            finally:
                for pending in (work, timer, cancelled, wall_timer):
                    if not pending.done():
                        pending.cancel()
                await asyncio.gather(work, timer, cancelled, wall_timer, return_exceptions=True)
        except asyncio.TimeoutError:
            return failure(ToolCode.TIMEOUT), handshake
        except (DecisionError, UnicodeError, ValueError, BrokenPipeError):
            return failure(ToolCode.OUTPUT_INVALID), handshake
        finally:
            # Closing the sole lifeline writer makes API cancellation/death a
            # supervisor-owned cleanup event, even when the API cannot run code.
            os.close(life_write)
            if lifecycle_fd is not None:
                os.close(lifecycle_fd)
            if root_fd is not None:
                os.close(root_fd)
            if life_read is not None:
                os.close(life_read)
            if proc:
                if proc.stdin and not proc.stdin.is_closing():
                    proc.stdin.close()
                try:
                    await asyncio.wait_for(proc.wait(), 2)
                except asyncio.TimeoutError:
                    # Kill only this still-owned direct child; worker pdeath is
                    # registered and identity rechecked before any file access.
                    proc.kill()
                    await proc.wait()
                if handshake:
                    await self.old_cleanup(handshake)
                elif proc.returncode is None:
                    raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
            await self.verify_lifecycle(key)
            self.active.pop(key, None)

    def assert_clean(self, task_attempts):
        if any(a in self.active for a in task_attempts):
            raise ToolError(ToolCode.CLEANUP_UNCONFIRMED)
