"""Independent trusted exec supervisor: lifeline EOF, deadline and process reaping.

No DB/root path/credentials. Only snapshot directory FD + bounded request. The
worker cannot fork/exec by contract; same-group test descendants are reclaimed.
Not a cgroup, namespace, seccomp policy or adversarial plugin sandbox.
"""
import json
import os
from pathlib import Path
import selectors
import resource
import signal
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from agent_task_platform.tools.process_identity import identity, parent_death, subreaper

stopping = False
WORKER_ENTRY = Path(__file__).with_name('worker.py')


def stop_signal(*_):
    global stopping
    stopping = True


def group_members(pgid):
    """Live members only; a deliberately retained zombie is not live work."""
    members = []
    for p in Path('/proc').iterdir():
        if not p.name.isdigit():
            continue
        try:
            if os.getpgid(int(p.name)) == pgid:
                status = (p / 'stat').read_text()
                state = status[status.rindex(')') + 2:].split()[0]
                if state not in ('Z', 'X', 'x'):
                    members.append(int(p.name))
        except (FileNotFoundError, ProcessLookupError):
            pass
    return members


class WorkerLifecycle:
    """Sole reaper of the session leader; never use Popen.poll()/wait() early.

    This single-threaded supervisor keeps SIGCHLD at its default disposition.
    A running or unreaped leader reserves its PID/PGID across group signals.
    /proc is only an emptiness observation, never the authority to signal.
    """
    def __init__(self, process):
        self.process = process
        self.pid = process.pid
        self.cleanup_started = False
        self.clean = False
        self.reaped = False
        self.signalling_finished = False

    def observe_exit(self):
        if self.reaped or self.process.returncode is not None:
            raise ChildProcessError('worker leader is no longer retained')
        result = os.waitid(os.P_PID, self.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
        if result is None or result.si_pid == 0:
            return None
        if result.si_pid != self.pid:
            raise ChildProcessError('unexpected worker identity')
        return result.si_status if result.si_code == os.CLD_EXITED else -result.si_status

    def reap(self):
        # Only cleanup calls this, after it has finished ALL group signalling.
        if not self.signalling_finished:
            raise RuntimeError('cannot release leader before final group signal')
        pid, status = os.waitpid(self.pid, 0)
        if pid != self.pid:
            raise ChildProcessError('unexpected worker reap')
        self.process.returncode = os.waitstatus_to_exitcode(status)
        self.reaped = True
        # Adopted descendants can be reaped now: no later signal uses the PGID.
        try:
            while os.waitpid(-1, os.WNOHANG)[0]:
                pass
        except ChildProcessError:
            pass


def cleanup(worker):
    if worker.cleanup_started:
        return worker.clean  # Even a failed attempt must never reuse an old PGID.
    worker.cleanup_started = True
    try:
        for sig, wait in ((signal.SIGTERM, .2), (signal.SIGKILL, 1.3)):
            # waitid proves we still own an unreaped child, even if it exited.
            # No other path in this supervisor is allowed to reap that leader.
            worker.observe_exit()
            try:
                os.killpg(worker.pid, sig)
            except ProcessLookupError:
                pass
            end = time.monotonic() + wait
            while time.monotonic() < end:
                exited = worker.observe_exit()
                if exited is not None and not group_members(worker.pid):
                    worker.signalling_finished = True
                    worker.reap()
                    worker.clean = True
                    return True
                time.sleep(.01)
        # The leader remains retained on failure. Reentry is a no-signal refusal.
        return False
    except OSError:
        # ECHILD includes unexpected early reaping: do not signal/retry by number.
        return False


def send(value):
    raw = json.dumps(value, separators=(',', ':')).encode() + b'\n'
    try:
        os.write(1, raw)
    except BrokenPipeError:
        pass


def main():
    global stopping
    root_fd, lifeline, parent_pid = map(int, sys.argv[1:4])
    nonce = sys.argv[4]
    lifecycle_fd = int(sys.argv[5])
    signal.signal(signal.SIGTERM, stop_signal)
    parent_death(parent_pid, signal.SIGTERM)
    subreaper()
    resource.setrlimit(resource.RLIMIT_CORE, (0,0))
    resource.setrlimit(resource.RLIMIT_AS, (256*1024*1024,256*1024*1024))
    resource.setrlimit(resource.RLIMIT_NOFILE, (64,64))
    request = sys.stdin.buffer.readline(65537)
    if not request.endswith(b'\n') or len(request) > 65536:
        return
    if signal.getsignal(signal.SIGCHLD) != signal.SIG_DFL:
        raise RuntimeError('worker retention requires default SIGCHLD disposition')
    if not hasattr(os, 'waitid') or not hasattr(os, 'WNOWAIT'):
        raise RuntimeError('non-reaping worker exit observation required')
    # Fixed executable and fixed trusted entry. No PYTHONPATH, HOME, proxy,
    # model credentials or arbitrary script selected by request.
    worker = subprocess.Popen([sys.executable, '-I', '-B', str(WORKER_ENTRY),
                               str(root_fd), str(os.getpid())], stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, close_fds=True, pass_fds=(root_fd,lifecycle_fd),
        env={'LANG': 'C.UTF-8'}, cwd='/', start_new_session=True)
    lifecycle = WorkerLifecycle(worker)
    selector = None
    output, errors = bytearray(), bytearray()
    dispatched = False
    code = None
    # Hard wall ceiling remains active even if API event loop/Clock is stuck.
    deadline = time.monotonic() + 5.0
    try:
        os.close(root_fd)
        send({'kind': 'ready', 'nonce': nonce, 'supervisor': identity(os.getpid()),
              'worker': identity(worker.pid), 'pgid': worker.pid})
        selector = selectors.DefaultSelector()
        selector.register(lifeline, selectors.EVENT_READ, 'lifeline')
        selector.register(0, selectors.EVENT_READ, 'control')
        selector.register(worker.stdout, selectors.EVENT_READ, 'out')
        selector.register(worker.stderr, selectors.EVENT_READ, 'err')
        while True:
            if stopping:
                code = 'TOOL_INTERRUPTED'
                break
            if time.monotonic() >= deadline:
                code = 'TOOL_TIMEOUT'
                break
            for key, _ in selector.select(.02):
                data = os.read(key.fd, 4096)
                if key.data == 'lifeline':
                    if not data:
                        code = 'TOOL_INTERRUPTED'
                elif key.data == 'control':
                    if not data or data != b'G' or dispatched:
                        code = 'TOOL_CANCELLED'
                    else:
                        dispatched = True
                        worker.stdin.write(request)
                        worker.stdin.close()
                elif key.data in ('out', 'err'):
                    if not data:
                        selector.unregister(key.fileobj)
                    else:
                        target = output if key.data == 'out' else errors
                        target.extend(data)
                        if len(target) > (8192 if key.data == 'out' else 1024):
                            code = 'TOOL_OUTPUT_LIMIT'
            if code:
                break
            exitcode = lifecycle.observe_exit()
            if exitcode is not None:
                if exitcode != 0:
                    code = 'TOOL_PROCESS_EXIT'
                # Drain the finite pipe after exit without waiting for EOF from
                # a descendant. cleanup closes any same-group inherited writers.
                for stream, target, limit in ((worker.stdout, output, 8192), (worker.stderr, errors, 1024)):
                    os.set_blocking(stream.fileno(), False)
                    try:
                        tail = os.read(stream.fileno(), limit + 1)
                        target.extend(tail)
                    except BlockingIOError:
                        pass
                    if len(target) > limit:
                        code = 'TOOL_OUTPUT_LIMIT'
                break
    finally:
        clean = cleanup(lifecycle)
        if selector is not None:
            selector.close()
        for stream in (worker.stdin, worker.stdout, worker.stderr):
            if stream and not stream.closed:
                stream.close()
        os.close(lifeline)
    body = None
    if not code:
        try:
            body = output.decode('utf-8')
        except UnicodeError:
            code = 'TOOL_OUTPUT_INVALID'
    send({'kind': 'result', 'nonce': nonce, 'clean': clean, 'error_code': code, 'body': body})


if __name__ == '__main__':
    main()
