"""Fixed root-only exec gate. Join BEFORE dropping UID and executing Agent code."""
import ctypes
import os
from pathlib import Path
import resource
import signal
import sys


def clear_bounding_set(libc):
    # CAP_SETPCAP is needed here, before setresuid. Do not silently skip a
    # denied drop or guess a compiled-in capability count on a newer kernel.
    last = int(Path('/proc/sys/kernel/cap_last_cap').read_text().strip())
    if not 0 <= last <= 1024:
        raise SystemExit('unsupported capability range')
    for capability in range(last + 1):
        if libc.prctl(24, capability, 0, 0, 0) != 0:  # PR_CAPBSET_DROP
            raise SystemExit('capability bounding set cleanup failed')
        if libc.prctl(23, capability, 0, 0, 0) != 0:  # PR_CAPBSET_READ
            raise SystemExit('capability bounding set verification failed')
    if libc.prctl(47, 4, 0, 0, 0) != 0:  # PR_CAP_AMBIENT, CLEAR_ALL
        raise SystemExit('ambient capability cleanup failed')
    if libc.prctl(8, 0, 0, 0, 0) != 0:  # PR_SET_KEEPCAPS = false
        raise SystemExit('keepcaps cleanup failed')


def clear_capabilities(libc):
    class Header(ctypes.Structure):
        _fields_ = [('version', ctypes.c_uint32), ('pid', ctypes.c_int)]

    class Data(ctypes.Structure):
        _fields_ = [('effective', ctypes.c_uint32), ('permitted', ctypes.c_uint32),
                    ('inheritable', ctypes.c_uint32)]

    header = Header(0x20080522, 0)  # _LINUX_CAPABILITY_VERSION_3, self
    data = (Data * 2)()  # All 64 effective/permitted/inheritable bits cleared.
    if libc.capset(ctypes.byref(header), ctypes.byref(data)) != 0:
        raise SystemExit('capability cleanup failed')


def verify_identity(uid, gid, path):
    status = {}
    for line in Path('/proc/self/status').read_text().splitlines():
        name, value = line.split(':', 1)
        if name in status:
            raise SystemExit('duplicate kernel status field')
        status[name] = value.split()
    try:
        valid = (os.getresuid() == (uid,) * 3 and os.getresgid() == (gid,) * 3 and
                 os.getgroups() == [] and status['Uid'] == [str(uid)] * 4 and
                 status['Gid'] == [str(gid)] * 4 and status['Groups'] == [] and
                 status['NoNewPrivs'] == ['1'] and
                 all(len(status[key]) == 1 and int(status[key][0], 16) == 0
                     for key in ('CapEff', 'CapPrm', 'CapInh', 'CapBnd', 'CapAmb')) and
                 Path('/proc/self/cgroup').read_text().strip() == '0::/atp-isolated/' + path.name)
    except (KeyError, ValueError):
        valid = False
    if not valid:
        raise SystemExit('kernel identity verification failed')


def main():
    role, group, channel, ready, launch_lock, parent_pid = sys.argv[1:]
    channel, ready, launch_lock, parent_pid = map(int, (channel, ready, launch_lock, parent_pid))
    if os.geteuid() != 0 or role not in ('agent', 'evaluator'):
        raise SystemExit(1)
    path = Path(group)
    if (path.parent != Path('/sys/fs/cgroup/atp-isolated') or len(path.name) != 64 or
        any(c not in '0123456789abcdef' for c in path.name)):
        raise SystemExit(1)
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(1, signal.SIGKILL, 0, 0, 0) or os.getppid() != parent_pid:
        raise SystemExit(1)
    # The inherited flock covers root-gate execution BEFORE cgroup membership.
    # Exec closes it only after the kernel has already joined this process.
    os.set_inheritable(launch_lock, False)
    (path / 'cgroup.procs').write_text(str(os.getpid()))
    uid, gid = (995, 988) if role == 'agent' else (994, 987)
    clear_bounding_set(libc)
    os.setgroups([])
    os.setresgid(gid, gid, gid)
    os.setresuid(uid, uid, uid)
    # Linux clears pdeathsig on credential changes. Register and recheck again.
    if libc.prctl(1, signal.SIGKILL, 0, 0, 0) or os.getppid() != parent_pid:
        raise SystemExit(1)
    # no_new_privs prevents setuid/file-capability gains. Non-dumpable protects
    # this gate; exec may reset dumpability, so it is not a lasting ptrace policy.
    if libc.prctl(38, 1, 0, 0, 0) or libc.prctl(4, 0, 0, 0, 0):
        raise SystemExit(1)
    clear_capabilities(libc)
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    resource.setrlimit(resource.RLIMIT_NOFILE, (64, 64))
    os.umask(0o077)
    os.chdir('/opt/atp/public' if role == 'agent' else '/opt/atp/private')
    verify_identity(uid, gid, path)
    os.write(ready, b'R')
    os.close(ready)
    entry = '/opt/atp/code/agent_task_platform/isolation/agent.py' if role == 'agent' else '/opt/atp/private/score.py'
    os.execve('/usr/bin/python3', ['/usr/bin/python3', '-I', '-B', entry, str(channel)], {'LANG': 'C.UTF-8'})


if __name__ == '__main__':
    main()
