"""Linux local lifecycle identity helpers. No blind kill of persisted PIDs."""
import ctypes
import os
from pathlib import Path
import signal


def identity(pid):
    try:
        stat = Path(f'/proc/{int(pid)}/stat').read_text()
        rest = stat[stat.rindex(')') + 2:].split()
        if rest[0] == 'Z':
            return None
        return {'pid': int(pid), 'start': rest[19],
                'boot': Path('/proc/sys/kernel/random/boot_id').read_text().strip()}
    except (OSError, ValueError, IndexError):
        return None


def alive(expected):
    return expected is not None and identity(expected['pid']) == expected


def parent_death(expected_parent, death_signal=signal.SIGKILL):
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(1, int(death_signal), 0, 0, 0) != 0:
        raise RuntimeError('parent-death registration failed')
    if os.getppid() != expected_parent:
        os._exit(71)


def subreaper():
    if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) != 0:
        raise RuntimeError('subreaper registration failed')
