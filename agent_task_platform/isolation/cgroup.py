"""Root-owned cgroup v2; main PID/PGID is never a cleanup proof."""
import os
from pathlib import Path
import time
import stat

from .protocol import IsolationError, run_key

CGROUP_ROOT = Path('/sys/fs/cgroup/atp-isolated')


class Cgroup:
    def __init__(self, key, root=CGROUP_ROOT):
        self.path = Path(root) / run_key(key)

    def create(self):
        # Exclusive mkdir is also the durable no-double-launch boundary.
        self.path.mkdir(mode=0o755)
        os.chmod(self.path, 0o755)  # Broker umask is 077; set the pinned mode explicitly.
        self.validate()
        for name in ('cgroup.procs', 'cgroup.events', 'cgroup.kill'):
            if not (self.path / name).is_file():
                raise IsolationError('CGROUP_V2_REQUIRED')
        # Bound fork/resource exhaustion without changing task accounting.
        (self.path / 'pids.max').write_text('64')
        (self.path / 'memory.max').write_text(str(512 * 1024 * 1024))

    def validate(self):
        for path in (self.path.parent, self.path):
            s = path.lstat()
            if not stat.S_ISDIR(s.st_mode) or (s.st_uid, s.st_gid, stat.S_IMODE(s.st_mode)) != (0, 0, 0o755):
                raise IsolationError('CGROUP_PERMISSIONS_CHANGED')
        for path in self.path.iterdir():
            s = path.lstat()
            if s.st_uid != 0 or s.st_mode & 0o022 or stat.S_ISLNK(s.st_mode):
                raise IsolationError('CGROUP_DELEGATION_REJECTED')

    def empty(self):
        self.validate()
        # An inaccessible/missing file is UNKNOWN, never empty.
        if any(p.is_dir() for p in self.path.iterdir()):
            raise IsolationError('UNEXPECTED_CGROUP_DESCENDANT')
        procs = (self.path / 'cgroup.procs').read_text().split()
        events = dict(line.split() for line in (self.path / 'cgroup.events').read_text().splitlines())
        return not procs and events.get('populated') == '0'

    def drain(self, timeout=2.0):
        # cgroup.kill reaches descendants even if they setsid()/ignore SIGTERM.
        if not self.empty():
            (self.path / 'cgroup.kill').write_text('1')
        end = time.monotonic() + timeout
        while not self.empty():
            if time.monotonic() >= end:
                raise IsolationError('CGROUP_DRAINING')
            time.sleep(.01)
        return dict(cgroup=str(self.path), procs=[], populated=0)

    def remove(self):
        if not self.empty():
            raise IsolationError('CGROUP_DRAINING')
        os.rmdir(self.path)
