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
    members = []
    for p in Path('/proc').iterdir():
        if not p.name.isdigit():
            continue
        try:
            if os.getpgid(int(p.name)) == pgid:
                members.append(int(p.name))
        except ProcessLookupError:
            pass
    return members


def cleanup(worker):
    pgid = worker.pid
    for sig, wait in ((signal.SIGTERM, .2), (signal.SIGKILL, 1.3)):
        try:
            os.killpg(pgid, sig)
        except ProcessLookupError:
            pass
        end = time.monotonic() + wait
        while time.monotonic() < end:
            worker.poll()
            try:
                while os.waitpid(-1, os.WNOHANG)[0]:
                    pass
            except ChildProcessError:
                pass
            if not group_members(pgid):
                worker.wait()
                return True
            time.sleep(.01)
    return not group_members(pgid)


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
    # Fixed executable and fixed trusted entry. No PYTHONPATH, HOME, proxy,
    # model credentials or arbitrary script selected by request.
    worker = subprocess.Popen([sys.executable, '-I', '-B', str(WORKER_ENTRY),
                               str(root_fd), str(os.getpid())], stdin=subprocess.PIPE,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, close_fds=True, pass_fds=(root_fd,lifecycle_fd),
        env={'LANG': 'C.UTF-8'}, cwd='/', start_new_session=True)
    os.close(root_fd)
    send({'kind': 'ready', 'nonce': nonce, 'supervisor': identity(os.getpid()),
          'worker': identity(worker.pid), 'pgid': worker.pid})
    selector = selectors.DefaultSelector()
    selector.register(lifeline, selectors.EVENT_READ, 'lifeline')
    selector.register(0, selectors.EVENT_READ, 'control')
    selector.register(worker.stdout, selectors.EVENT_READ, 'out')
    selector.register(worker.stderr, selectors.EVENT_READ, 'err')
    output, errors = bytearray(), bytearray()
    dispatched = False
    code = None
    # Hard wall ceiling remains active even if API event loop/Clock is stuck.
    deadline = time.monotonic() + 5.0
    try:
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
            if worker.poll() is not None:
                if worker.returncode != 0:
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
        clean = cleanup(worker)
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
