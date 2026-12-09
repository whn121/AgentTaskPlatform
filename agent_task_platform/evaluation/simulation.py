"""Explicit process boundary for control regression; NEVER a Linux proof.

Real Runner, repository, JSON, snapshot and cleanup logic; synthetic Popen,
pidfd, identities and pipe peer. Works across fixture-owned event loops. No
tool entry, supervisor, process signal or OS child is executed.
"""
import asyncio
from contextlib import ExitStack
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from agent_task_platform.tools import runner
from agent_task_platform.tools.observations import read_observation
from agent_task_platform.tools.snapshots import read_raw


class SimulatedTools:
    def __init__(self):
        self.stack = ExitStack()
        self.processes, self.handles = {}, {}

    def __enter__(self):
        processes, handles = self.processes, self.handles
        close_fd = runner.os.close
        add_reader = asyncio.SelectorEventLoop.add_reader
        remove_reader = asyncio.SelectorEventLoop.remove_reader
        def create(argv, **kwargs):
            pid = 900000 + len(processes)
            proc = SimpleNamespace(pid=pid, returncode=None)
            state = dict(root=runner.os.dup(int(argv[4])), nonce=argv[7],
                         proc=proc, request=None, result=None)
            probe = Path(argv[3]).name == 'tool_probe_supervisor.py'
            if probe and argv[-1] != 'hang':
                raise AssertionError('unsupported simulated probe: ' + argv[-1])
            state['hang'] = probe
            processes[pid] = state
            def close_root():
                if state['root'] is not None:
                    close_fd(state['root'])
                    state['root'] = None
            for name in ('stdin', 'stdout', 'stderr'):
                stream = Mock(closed=False)
                def close(stream=stream):
                    stream.closed = True
                    close_root()
                stream.close.side_effect = close
                setattr(proc, name, stream)
            self.stack.callback(close_root)
            return proc
        def pidfd(pid, flags):
            handle = 990000 + len(handles)
            handles[handle] = pid
            return handle
        def close(fd):
            if fd not in handles:
                close_fd(fd)
        def add(loop, fd, callback, *args):
            if fd in handles:
                loop.call_soon(callback, *args)
            else:
                add_reader(loop, fd, callback, *args)
        def remove(loop, fd):
            return True if fd in handles else remove_reader(loop, fd)
        def waitid(kind, fd, flags):
            if kind != runner.os.P_PIDFD or flags != runner.os.WEXITED:
                raise AssertionError('unexpected simulated reap')
            return SimpleNamespace(si_pid=handles[fd], si_code=runner.os.CLD_EXITED, si_status=0)
        def identity(pid):
            return dict(pid=pid, start='synthetic', boot='synthetic')
        def alive(expected):
            state = processes.get(expected['pid'])
            return state is not None and state['proc'].returncode is None
        async def connect(owned):
            state = processes[owned.pid]
            def write(data):
                if data == b'G':
                    request = state['request']
                    raw = read_raw(state['root'], request['path'], expected=request['entry'])
                    state['result'] = read_observation(request['tool_name'], request['args'], raw, request['entry'])
                else:
                    state['request'] = json.loads(data.decode())
            owned.stdin = SimpleNamespace(write=write, drain=AsyncMock())
            received = []
            async def readline():
                if not received:
                    received.append(True)
                    value = dict(kind='ready', nonce=state['nonce'], supervisor=identity(owned.pid),
                                 worker=identity(owned.pid), pgid=owned.pid)
                else:
                    if state['hang']:
                        await asyncio.Future()  # Peer stays silent until owned cancellation.
                    if state['result'] is None:
                        raise AssertionError('result before execution grant')
                    value = dict(kind='result', nonce=state['nonce'], clean=True,
                                 error_code=None, body=json.dumps(state['result']))
                return json.dumps(value).encode() + b'\n'
            owned.stdout = SimpleNamespace(readline=readline)
        for target, name, value in (
            (runner.subprocess, 'Popen', create), (runner.os, 'pidfd_open', pidfd),
            (runner.os, 'close', close), (runner.os, 'waitid', waitid),
            (asyncio.SelectorEventLoop, 'add_reader', add),
            (asyncio.SelectorEventLoop, 'remove_reader', remove),
            (runner, 'identity', identity), (runner, 'alive', alive),
            (runner, 'active_group', lambda pgid: False),
            (runner._SupervisorProcess, 'connect', connect)):
            self.stack.enter_context(patch.object(target, name, value))
        for name in ('kill', 'killpg'):
            self.stack.enter_context(patch.object(runner.os, name,
                side_effect=AssertionError('real signals forbidden in simulated regression')))
        return self

    def __exit__(self, *error):
        return self.stack.__exit__(*error)
