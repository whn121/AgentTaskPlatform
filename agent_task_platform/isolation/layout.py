"""Fixed deployment and root-pinned metadata. No caller-selected filesystem paths."""
import errno
import hashlib
import json
import os
from pathlib import Path
import pwd
import stat
import subprocess

from .protocol import IsolationError

BASE = Path('/opt/atp')
CODE = BASE / 'code'
PUBLIC = BASE / 'public'
PRIVATE = BASE / 'private'
SCORER = PRIVATE / 'score.py'
ANSWER = PRIVATE / 'answer.json'
CONTROL = Path('/var/lib/atp/control')
DATABASE = CONTROL / 'tasks.db'
JOURNAL = Path('/var/lib/atp/broker')
SOCKET = Path('/run/atp/broker.sock')
MANIFEST = BASE / 'deployment.json'
INSTALL_STATE = BASE / 'install-state.json'
IDENTITIES = {'atp-control': (997, 989), 'atp-agent': (995, 988), 'atp-evaluator': (994, 987)}


def identities():
    for name, (uid, gid) in IDENTITIES.items():
        entry = pwd.getpwnam(name)
        if (entry.pw_uid, entry.pw_gid) != (uid, gid) or os.getgrouplist(name, gid) != [gid]:
            raise IsolationError('IDENTITY_CONFIGURATION_CHANGED')


def metadata(path, *, digest=False):
    s = path.lstat()
    if stat.S_ISLNK(s.st_mode) or not (stat.S_ISREG(s.st_mode) or stat.S_ISDIR(s.st_mode)):
        raise IsolationError('UNSAFE_DEPLOYMENT_FILE')
    if stat.S_ISREG(s.st_mode) and s.st_nlink != 1:
        raise IsolationError('DEPLOYMENT_HARDLINK_REJECTED')
    if any('posix_acl' in a for a in os.listxattr(path, follow_symlinks=False)):
        raise IsolationError('DEPLOYMENT_ACL_REJECTED')
    result = dict(uid=s.st_uid, gid=s.st_gid, mode=stat.S_IMODE(s.st_mode), directory=path.is_dir())
    if digest and path.is_file():
        if path == ANSWER:
            # Pin metadata without reading answer content during any selftest.
            result['identity'] = [s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns]
        else:
            result['sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
    return result


def immutable_paths():
    return sorted({BASE, *(p for p in BASE.rglob('*') if p not in (MANIFEST, INSTALL_STATE))})


def installation_state(*, installing=False):
    # Separate from the immutable manifest: only the installer commits ready,
    # after validation/probes. Missing, interrupted or failed installs cannot run.
    if metadata(INSTALL_STATE) != dict(uid=0, gid=0, mode=0o400, directory=False):
        raise IsolationError('UNTRUSTED_INSTALL_STATE')
    expected = dict(version='atp-install-v1', phase='validating' if installing else 'ready')
    if json.loads(INSTALL_STATE.read_bytes()) != expected:
        raise IsolationError('INSTALLATION_NOT_READY')


def validate_cgroup_delegation():
    # Reject alternate writable migration destinations: otherwise a process
    # could move itself out of its assigned cgroup before forking.
    root = Path('/sys/fs/cgroup')
    count = 0
    for pattern in ('cgroup.procs', 'cgroup.threads'):
        for path in root.rglob(pattern):
            count += 1
            if count > 20000:
                raise IsolationError('CGROUP_HIERARCHY_LIMIT')
            s = path.lstat()
            if (s.st_uid == 995 and s.st_mode & 0o200 or s.st_gid == 988 and s.st_mode & 0o020 or s.st_mode & 0o002
                or any('posix_acl' in a for a in os.listxattr(path, follow_symlinks=False))):
                raise IsolationError('AGENT_CGROUP_ESCAPE_PERMISSION')


def validate(*, _installation=False):
    installation_state(installing=_installation)
    identities()
    validate_cgroup_delegation()
    for path in (Path('/'), Path('/opt'), Path('/var'), Path('/var/lib'), Path('/var/lib/atp'), Path('/run'), Path('/run/atp'), BASE, JOURNAL):
        m = metadata(path)
        if m['uid'] != 0 or m['mode'] & 0o022:
            raise IsolationError('UNTRUSTED_DEPLOYMENT_ANCESTOR')
    for path, gid, mode in ((Path('/var/lib/atp'), 0, 0o755), (Path('/run/atp'), 989, 0o750), (JOURNAL, 0, 0o700)):
        if metadata(path) != dict(uid=0, gid=gid, mode=mode, directory=True):
            raise IsolationError('DEPLOYMENT_DIRECTORY_PERMISSIONS_CHANGED')
    if metadata(MANIFEST) != dict(uid=0, gid=0, mode=0o400, directory=False):
        raise IsolationError('UNTRUSTED_DEPLOYMENT_MANIFEST')
    raw = MANIFEST.read_bytes()
    expected = json.loads(raw)
    actual = {str(p): metadata(p, digest=True) for p in immutable_paths()}
    if expected != actual:
        raise IsolationError('DEPLOYMENT_CHANGED')
    for p, mode in ((CONTROL, 0o700), (DATABASE, 0o600)):
        if metadata(p) != dict(uid=997, gid=989, mode=mode, directory=p == CONTROL):
            raise IsolationError('CONTROL_STATE_PERMISSIONS_CHANGED')
    for suffix in ('-wal', '-shm'):
        p = Path(str(DATABASE) + suffix)
        if p.exists() and metadata(p) != dict(uid=997, gid=989, mode=0o600, directory=False):
            raise IsolationError('CONTROL_SIDECAR_PERMISSIONS_CHANGED')
    return hashlib.sha256(raw).hexdigest()


def probes():
    """Actually open(2) after setpriv; never read or print answer bytes."""
    program = ('import errno,json,os,sys; '
               'p=sys.argv[1]; '
               '\ntry:\n f=os.open(p,os.O_RDONLY|os.O_NOFOLLOW); os.read(f,1) if p.startswith("/opt/atp/public/") else None; os.close(f); print(0)'
               '\nexcept OSError as e: print(e.errno)')
    results = {}
    targets = [('agent_public', 995, 988, PUBLIC / 'release/case.json', 0),
               ('agent_answer', 995, 988, ANSWER, errno.EACCES),
               ('agent_scorer', 995, 988, SCORER, errno.EACCES),
               ('agent_database', 995, 988, DATABASE, errno.EACCES),
               ('evaluator_answer', 994, 987, ANSWER, 0),
               ('evaluator_scorer', 994, 987, SCORER, 0),
               ('evaluator_database', 994, 987, DATABASE, errno.EACCES)]
    for label, uid, gid, path, expected in targets:
        result = subprocess.run(['/usr/bin/setpriv', f'--reuid={uid}', f'--regid={gid}', '--clear-groups',
            '--no-new-privs', '--bounding-set=-all', '/usr/bin/python3', '-I', '-B', '-c', program, str(path)],
            cwd='/', env={'LANG': 'C.UTF-8'}, capture_output=True, timeout=3, check=True)
        if result.stdout.strip() != str(expected).encode() or result.stderr:
            raise IsolationError('ACCESS_PROBE_FAILED:' + label)
        results[label] = dict(errno=expected, result='Permission denied' if expected else 'open succeeded')
    if SOCKET.exists():
        program = ('import socket,sys\ns=socket.socket(socket.AF_UNIX,socket.SOCK_SEQPACKET)'
                   '\ntry:\n s.connect(sys.argv[1]); print(0)\nexcept OSError as e: print(e.errno)')
        result = subprocess.run(['/usr/bin/setpriv', '--reuid=995', '--regid=988', '--clear-groups',
            '--no-new-privs', '--bounding-set=-all', '/usr/bin/python3', '-I', '-B', '-c', program, str(SOCKET)],
            cwd='/', env={'LANG': 'C.UTF-8'}, capture_output=True, timeout=3, check=True)
        if result.stdout.strip() != b'13' or result.stderr:
            raise IsolationError('ACCESS_PROBE_FAILED:agent_broker_socket')
        results['agent_broker_socket'] = dict(errno=13, result='Permission denied')
    return results
