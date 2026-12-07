"""Root, fixed-entry lifecycle broker. Only UID 997 may use the control socket.

One isolated task at a time: the shared Agent UID must never overlap another run
or its evaluator. No arbitrary executable, path, UID, environment or signal RPC.
"""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import select
import signal
import socket
import struct
import subprocess
import time

from . import layout
from .cgroup import Cgroup, CGROUP_ROOT
from .protocol import IsolationError, exact, receive, run_key, send
from ..domain.types import content_hash


def persist(key, state):
    target = layout.JOURNAL / (run_key(key) + '.json')
    temp = target.with_suffix('.tmp')
    fd = os.open(temp, os.O_CREAT | os.O_TRUNC | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    try:
        os.write(fd, json.dumps(state, sort_keys=True).encode())
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(temp, target)
    directory = os.open(layout.JOURNAL, os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def saved(key):
    path = layout.JOURNAL / (run_key(key) + '.json')
    return json.loads(path.read_bytes()) if path.exists() else None


def launch_lock(key):
    return os.open(layout.JOURNAL / (run_key(key) + '.launch.lock'),
                   os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)


def confirm_launch_ended(key, timeout=3):
    fd = launch_lock(key)
    try:
        end = time.monotonic() + timeout
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return
            except BlockingIOError:
                if time.monotonic() >= end:
                    raise IsolationError('PREEXEC_GATE_DRAINING')
                time.sleep(.01)
    finally:
        os.close(fd)


def launch(role, group):
    parent, child = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    read_fd, write_fd = os.pipe2(os.O_CLOEXEC)
    lock_fd = launch_lock(group.path.name)
    fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    proc = None
    try:
        os.set_inheritable(child.fileno(), True)
        proc = subprocess.Popen(['/usr/bin/python3', '-I', '-B', '/opt/atp/broker/gate.py', role,
            str(group.path), str(child.fileno()), str(write_fd), str(lock_fd), str(os.getpid())],
            pass_fds=(child.fileno(), write_fd, lock_fd),
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            close_fds=True, cwd='/', env={'LANG': 'C.UTF-8'}, start_new_session=True)
        os.close(write_fd)
        write_fd = None
        if not select.select([read_fd], [], [], 3)[0] or os.read(read_fd, 1) != b'R':
            raise IsolationError('IDENTITY_GATE_FAILED')
        # Verify kernel state rather than an Agent-reported identity.
        status = dict(line.split(':', 1) for line in Path(f'/proc/{proc.pid}/status').read_text().splitlines() if ':' in line)
        uid, gid = (995, 988) if role == 'agent' else (994, 987)
        membership = Path(f'/proc/{proc.pid}/cgroup').read_text().strip()
        if (status['Uid'].split() != [str(uid)] * 4 or status['Gid'].split() != [str(gid)] * 4 or
            status['Groups'].split() or status['NoNewPrivs'].strip() != '1' or
            any(int(status[field].strip(), 16) != 0
                for field in ('CapEff', 'CapPrm', 'CapInh', 'CapBnd', 'CapAmb')) or
            membership != '0::/atp-isolated/' + group.path.name):
            raise IsolationError('KERNEL_IDENTITY_CHECK_FAILED')
        parent.settimeout(3)
        return proc, parent
    except BaseException:
        parent.close()
        if proc:
            proc.kill()  # Still-owned direct root gate; never an old journal PID.
        # Even failed exec/handshake may have left children.
        group.drain()
        if proc:
            proc.wait(timeout=3)
        raise
    finally:
        child.close()
        os.close(lock_fd)
        os.close(read_fd)
        if write_fd is not None:
            os.close(write_fd)


def confirm_empty(state):
    group = Cgroup(state['run'])
    if state['state'] not in ('drained', 'scored'):
        raise IsolationError('EVALUATOR_BEFORE_DRAIN_REJECTED')
    if group.path.exists():
        if not group.empty():
            raise IsolationError('EVALUATOR_BEFORE_DRAIN_REJECTED')
    elif not state.get('removed'):
        raise IsolationError('MISSING_CGROUP_PROOF')


def cleanup(state):
    key = state['run']
    if state['state'] in ('drained', 'scored'):
        confirm_empty(state)
        return state
    state['state'] = 'draining'
    persist(key, state)
    confirm_launch_ended(key)
    group = Cgroup(key)
    # No directory was ever created only if durable state says creating. Missing
    # group after a launch is not evidence of cleanup, including after reboot.
    proof = group.drain()
    state.update(state='drained', cleanup=proof)
    persist(key, state)
    return state


def evaluate(state, report):
    confirm_empty(state)  # No launch side effect may precede this kernel check.
    if state['state'] == 'scored':
        if state['result']['report_hash'] != content_hash(report):
            raise IsolationError('EVALUATION_REPORT_CHANGED')
        return state['result']
    layout.validate()
    layout.probes()
    key = hashlib.sha256(('evaluator:' + state['run']).encode()).hexdigest()
    group = Cgroup(key)
    group.create()
    proc = channel = None
    try:
        confirm_empty(state)
        proc, channel = launch('evaluator', group)
        send(channel, dict(run=state['run'], report=report))
        result = receive(channel)
        exact(result, ('version', 'run', 'report_hash', 'status', 'evaluator_uid'))
        if (result['version'] != 'isolation-receipt-v1' or result['run'] != state['run'] or
            result['report_hash'] != content_hash(report) or result['status'] != 'not_scored' or
            type(result['evaluator_uid']) is not int or result['evaluator_uid'] != 994):
            raise IsolationError('EVALUATOR_RESULT_REJECTED')
    finally:
        if channel:
            channel.close()
        confirm_launch_ended(key)
        group.drain()
        if proc:
            proc.wait(timeout=3)
        group.remove()
    state.update(state='scored', result=result)
    persist(state['run'], state)
    agent_group = Cgroup(state['run'])
    agent_group.remove()  # Only after a fresh procs/events emptiness check.
    state['removed'] = True
    persist(state['run'], state)
    return result


def recover():
    # Discover unjournaled evaluator/creating groups too. Never start service
    # until ALL previous cgroups have been proved empty.
    for path in layout.JOURNAL.glob('*.launch.lock'):
        confirm_launch_ended(path.name.removesuffix('.launch.lock'))
    for path in CGROUP_ROOT.iterdir():
        if path.is_dir():
            group = Cgroup(path.name)
            group.drain()
    for path in layout.JOURNAL.glob('*.json'):
        state = saved(path.stem)
        cleanup(state)


def session(conn):
    uid = struct.unpack('3i', conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))[1]
    if uid != 997:
        raise IsolationError('CONTROL_PEER_REJECTED')
    conn.settimeout(.2)
    state = proc = channel = None
    end_monotonic_ns = None
    try:
        while True:
            if proc:
                proc.poll()  # Reap main child; never treated as a cleanup proof.
            if state and state['state'] == 'running' and (time.time_ns() // 1000 >= state['deadline_at_us'] or
                end_monotonic_ns is not None and time.monotonic_ns() >= end_monotonic_ns):
                cleanup(state)
            try:
                request = receive(conn)
            except socket.timeout:
                continue
            except EOFError:
                break
            digest = layout.validate()
            if type(request) is not dict or type(request.get('op')) is not str:
                raise IsolationError('IPC_SCHEMA_REJECTED')
            op = request['op']
            if op == 'check':
                exact(request, ('op',))
                send(conn, dict(ok=True, digest=digest, probes=layout.probes()))
            elif op == 'open':
                exact(request, ('op', 'run', 'deadline_at_us', 'digest'))
                key = run_key(request['run'])
                if state is not None or request['digest'] != digest:
                    raise IsolationError('RUN_BINDING_REJECTED')
                deadline = request['deadline_at_us']
                if type(deadline) is not int:
                    raise IsolationError('RUN_DEADLINE_REJECTED')
                layout.probes()
                old = saved(key)
                if old:
                    if old['digest'] != digest or old['deadline_at_us'] != deadline:
                        raise IsolationError('RUN_BINDING_REJECTED')
                    state = old
                    cleanup(state)
                    send(conn, dict(ok=True, state=state['state'], run=key))
                    continue
                if deadline <= time.time_ns() // 1000:
                    raise IsolationError('RUN_DEADLINE_REJECTED')
                end_monotonic_ns = time.monotonic_ns() + max(0, deadline * 1000 - time.time_ns())
                state = dict(run=key, state='creating', digest=digest, deadline_at_us=deadline)
                persist(key, state)
                group = Cgroup(key)
                group.create()
                state['state'] = 'starting'
                persist(key, state)
                if time.monotonic_ns() >= end_monotonic_ns:
                    raise IsolationError('RUN_DEADLINE_REJECTED')
                proc, channel = launch('agent', group)
                state.update(state='running', agent_pid=proc.pid)
                persist(key, state)
                send(conn, dict(ok=True, state='running', run=key, agent_pid=proc.pid), (channel.fileno(),))
                channel.close()
                channel = None
            elif op == 'drain':
                exact(request, ('op',))
                if state is None:
                    raise IsolationError('NO_RUN')
                cleanup(state)
                if proc:
                    proc.wait(timeout=3)
                send(conn, dict(ok=True, state=state['state'], cleanup=state['cleanup']))
            elif op == 'evaluate':
                exact(request, ('op', 'report'))
                if state is None:
                    raise IsolationError('NO_RUN')
                send(conn, dict(ok=True, result=evaluate(state, request['report'])))
            else:
                raise IsolationError('IPC_OPERATION_REJECTED')
    finally:
        if channel:
            channel.close()
        if state:
            cleanup(state)
        if proc:
            proc.wait(timeout=3)


def main():
    if os.getuid() != 0:
        raise IsolationError('ROOT_BROKER_REQUIRED')
    os.umask(0o077)
    def terminate(*_):
        raise SystemExit(0)  # session finally drains; SIGKILL needs restart recovery.
    signal.signal(signal.SIGTERM, terminate)
    signal.signal(signal.SIGINT, terminate)
    layout.validate()
    lock = os.open(layout.JOURNAL / 'broker.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if not CGROUP_ROOT.exists():
        CGROUP_ROOT.mkdir(mode=0o755)
        os.chmod(CGROUP_ROOT, 0o755)
    if layout.metadata(CGROUP_ROOT) != dict(uid=0, gid=0, mode=0o755, directory=True):
        raise IsolationError('CGROUP_ROOT_PERMISSIONS_CHANGED')
    available = set((CGROUP_ROOT / 'cgroup.controllers').read_text().split())
    if not {'memory', 'pids'} <= available:
        raise IsolationError('ADMIN_MUST_ENABLE_MEMORY_PIDS_CONTROLLERS')
    (CGROUP_ROOT / 'cgroup.subtree_control').write_text('+memory +pids')
    recover()
    layout.probes()
    if layout.SOCKET.exists():
        if not layout.SOCKET.is_socket():
            raise IsolationError('UNSAFE_SOCKET_PATH')
        layout.SOCKET.unlink()
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as server:
        server.bind(str(layout.SOCKET))
        os.chown(layout.SOCKET, 0, 989)
        os.chmod(layout.SOCKET, 0o660)
        server.listen(2)
        while True:
            conn, _ = server.accept()
            with conn:
                try:
                    session(conn)
                except Exception:
                    # No raw data/errors from a private evaluator cross the socket.
                    try:
                        send(conn, dict(ok=False, error='ISOLATION_REJECTED'))
                    except OSError:
                        pass
                    # Incomplete cleanup blocks the ENTIRE broker on next recover.
                    recover()


if __name__ == '__main__':
    main()
