"""Standalone, fail-closed Phase 6.1.2 upgrade; standard library only.

Default invocation is read-only:
  /usr/bin/python3 -I -B scripts/upgrade_phase612.py --dry-run --audit-record PATH

For eventual administrator use, review/copy this script to UPGRADER first.
Only that root-owned copy can use --apply. This task does NOT authorize running
it. No workspace code is imported, including the fresh-install installer.

The independent, administrator-reviewed audit JSON must be root:root, 0600,
under root-owned non-writable ancestors, with this exact schema:
  {"source": {"kind": "pre-upgrade-old-manifest-comparison",
              "description": "<exact AUDIT_SOURCE description below>"},
   "manifest_sha256": "4a1eeeee...", "files": {
    "agent_task_platform/isolation/adapter.py": "<audited OLD SHA256>",
    "agent_task_platform/models/contracts.py": "<audited OLD SHA256>",
    "agent_task_platform/runtime/engine.py": "<audited OLD SHA256>"}}
Use the full OLD_MANIFEST_SHA256 below, not the abbreviated example. Missing
audit values are never inferred from the files being checked.
scripts/upgrade_phase612.audit.json is the workspace review record. Its content
is checked against the administrator-supplied old pins below; it still needs a
root-owned trusted-location copy before deployment preflight can accept it.
User-namespace ownership translation is never used to authorize a deployment.

--recover inspects a retained transaction, and --recover --apply rolls it back.
Pending recovery never resumes forward or commits a partially applied release.
Every terminal record is checked against the actual deployment. Backups
and transaction records are retained at TRANSACTION, outside /opt/atp. A previous
transaction must be archived by an administrator before another upgrade; this
tool never deletes its evidence. v1 transactions require manual review; v2
does not reinterpret them. Anonymous staging requires Linux O_TMPFILE/linkat.
See docs/PHASE612_UPGRADE_RECOVERY.md for metadata and maintenance limits. No --force, alternate target, or pin override.

Operate in an exclusive host maintenance window with launchers stopped. /proc
inspection fails closed on insufficient visibility, and runs repeatedly across
the validating barrier. It cannot stop a privileged external launcher racing it.
Only layout.validate() is invoked: no probes, host acceptance script, model API,
SQLite connection, migrations, journal/lock modification, or cgroup writes.
"""

import argparse
import ast
import copy
import base64
import ctypes
import array
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
import uuid


OWNER_UID = 0
OWNER_GID = 0
UPGRADER = Path('/usr/local/libexec/atp-upgrade-phase612.py')
SOURCE = Path('/home/whn/AgentTaskPlatform')
BASE = Path('/opt/atp')
CODE = BASE / 'code'
MANIFEST = BASE / 'deployment.json'
STATE = BASE / 'install-state.json'
ANSWER = BASE / 'private/answer.json'
DATABASE = Path('/var/lib/atp/control/tasks.db')
TRANSACTION = Path('/opt/atp-phase612-upgrade')
RECORD = TRANSACTION / 'transaction.json'
OLD_MANIFEST_SHA256 = '4a1eeeee9b9f546a68f3627a28186b75a71fbc6996ec32b4a34f4a9558546e9a'
# Independent audit values supplied by the administrator from the PRE-UPGRADE
# comparison of old deployment.json against workspace PINNED_SHA256. These are
# transcribed constants, never recalculated from current workspace/target files.
AUDITED_OLD_SHA256 = {
    'agent_task_platform/isolation/adapter.py': 'c51a611c77e2dccb69a14cfa760a743610c29769c7a74e4451362de29079bb18',
    'agent_task_platform/models/contracts.py': 'a0c47fc8988115587b26904911c933ecd96be1ffd5cea0962a31d1f4d491a78a',
    'agent_task_platform/runtime/engine.py': '62e24e3208a82d5c4ac571ae67c4e77de40725ac754c9c1f97e848d89e039fe2',
}
AUDIT_SOURCE = {
    'kind': 'pre-upgrade-old-manifest-comparison',
    'description': '升级前对旧 deployment.json 与工作区 PINNED_SHA256 的只读对比记录；由用户提供，旧哈希原样抄录，未从当前文件重新计算。',
}
# Copied from the reviewed current installer. Never execute the installer, or
# accept pins solely from mutable workspace data.
PINNED_SHA256 = {
    'agent_task_platform/isolation/adapter.py': 'cf9f6655867e40bea86f700654ef3e40e8571472452ebc827d5187cb435f6f3d',
    'agent_task_platform/models/contracts.py': 'a7ab66d15a5d4626c9fc35340c4f2b6c4627502cc0fa555d8c34d2f24c12074d',
    'agent_task_platform/runtime/engine.py': 'c7c861b29e070d041e0e26e420be7a599656e50845227c49f8158576ffb28c75',
    'agent_task_platform/isolation/session.py': '8fbe73073180a9fe0201de00b78c155160426be859afaeaefd287c191b052821',
}
OLD_FILES = tuple(PINNED_SHA256)[:3]
NEW_FILE = tuple(PINNED_SHA256)[3]
TARGETS = tuple(CODE / name for name in PINNED_SHA256) + (MANIFEST, STATE)
TEMPS = {target: target.with_name('.phase612-' + target.name + '.tmp') for target in TARGETS}
BACKUPS = {TRANSACTION / ('old-' + str(i) + '.py') for i in range(3)} | {
    TRANSACTION / 'old-deployment.json', TRANSACTION / 'old-install-state.json',
    TRANSACTION / 'new-deployment.json',
}
READY = dict(version='atp-install-v1', phase='ready')
VALIDATING = dict(version='atp-install-v1', phase='validating')
FILE_META = dict(uid=OWNER_UID, gid=OWNER_GID, mode=0o444, directory=False)
ADMIN_META = dict(uid=OWNER_UID, gid=OWNER_GID, mode=0o400, directory=False)
# The administrator explicitly requested 0600 for the independent audit input.
# Deployment manifests, install-state and retained backups remain 0400.
AUDIT_META = dict(uid=OWNER_UID, gid=OWNER_GID, mode=0o600, directory=False)
PHASES = {'preparing', 'prepared', 'updating', 'commit-intent', 'committed',
          'rolling-back', 'rollback-ready', 'rolled-back', 'aborted'}
TRANSITIONS = {
    'preparing': {'preparing', 'prepared', 'aborted'},
    'prepared': {'updating', 'rolling-back'},
    'updating': {'updating', 'commit-intent', 'rolling-back'},
    'commit-intent': {'commit-intent', 'committed', 'rolling-back'},
    'rolling-back': {'rolling-back', 'rollback-ready'},
    'rollback-ready': {'rollback-ready', 'rolled-back'},
    'committed': set(), 'rolled-back': set(), 'aborted': set(),
}
MAINTENANCE = None
FINAL_PHASES = {'committed', 'rolled-back', 'aborted'}
LIMIT = 16 * 1024 * 1024


class Refusal(RuntimeError):
    def __init__(self, message, *, details=None):
        super().__init__(message)
        self.details = details


def require(condition, message):
    if not condition:
        raise Refusal(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':')).encode()


def decoded(data):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, 'duplicate JSON key')
            result[key] = value
        return result
    return json.loads(data, object_pairs_hook=unique)


def open_read(path, *, directory=False):
    """No-follow every component; sources are data, never Python imports."""
    require(path.is_absolute() and '..' not in path.parts, 'unsafe input path')
    fd = os.open('/', os.O_RDONLY | os.O_DIRECTORY)
    try:
        if path == Path('/'):
            return os.dup(fd)
        for part in path.parts[1:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        return os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_NOATIME |
                       (os.O_DIRECTORY if directory else 0), dir_fd=fd)
    finally:
        os.close(fd)


def read_bytes(path):
    # This guard is deliberate defense in depth; metadata() is the only operation
    # permitted on the answer, even when snapshotting the complete manifest.
    require(path != ANSWER, 'answer content access forbidden')
    with os.fdopen(open_read(path), 'rb') as stream:
        before = os.fstat(stream.fileno())
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1 and before.st_size <= LIMIT,
                'expected bounded single-link regular file: ' + str(path))
        data = stream.read(LIMIT + 1)
        after = os.fstat(stream.fileno())
        require(len(data) == before.st_size and
                (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) ==
                (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns),
                'file changed while reading: ' + str(path))
        return data


def metadata(path, *, digest=False):
    s = path.lstat()
    directory = stat.S_ISDIR(s.st_mode)
    require(directory or stat.S_ISREG(s.st_mode), 'symlink/special file rejected: ' + str(path))
    if directory:
        fd = directory_fd(path)
        try:
            observed = os.fstat(fd)
            require((s.st_dev, s.st_ino) == (observed.st_dev, observed.st_ino),
                    'directory replaced before attribute check: ' + str(path))
            s = observed
        finally:
            os.close(fd)
    require(directory or s.st_nlink == 1, 'hardlink rejected: ' + str(path))
    require(directory or not any('posix_acl' in name for name in os.listxattr(path, follow_symlinks=False)),
            'ACL rejected: ' + str(path))
    result = dict(uid=s.st_uid, gid=s.st_gid, mode=stat.S_IMODE(s.st_mode), directory=directory)
    if digest and not directory:
        if path == ANSWER:
            result['identity'] = [s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns]
        else:
            result['sha256'] = sha(read_bytes(path))
    return result


def directory_fd(path):
    """Pin every component no-follow; directories have no restorable xattrs.

    Do not use file_image(): directories have neither file hashes nor a
    single-link/restoration contract. Keep their existing owner/mode contract.
    """
    fd = open_read(path, directory=True)
    try:
        before = os.fstat(fd)
        require(stat.S_ISDIR(before.st_mode), 'expected no-follow directory: ' + str(path))
        require(not os.listxattr(fd), 'directory xattrs rejected: ' + str(path))
        filesystem_flags(fd, directory=True)
        after = os.fstat(fd)
        named = path.lstat()
        require(before == after and (after.st_dev, after.st_ino) == (named.st_dev, named.st_ino),
                'directory changed during attribute check: ' + str(path))
        return fd
    except OSError as exc:
        os.close(fd)
        raise Refusal('directory attributes unavailable: ' + str(path)) from exc
    except BaseException:
        os.close(fd)
        raise


def directory_entries(path):
    # Never enumerate via a pathname that could now refer to a symlink.
    fd = directory_fd(path)
    try:
        before = os.fstat(fd)
        names = sorted(os.listdir(fd))
        pinned, named = os.fstat(fd), path.lstat()
        require(before == pinned and (pinned.st_dev, pinned.st_ino) == (named.st_dev, named.st_ino),
                'directory replaced during enumeration: ' + str(path))
        return [path / name for name in names]
    finally:
        os.close(fd)


def ownership_context():
    """Diagnostics only: never translate namespace owners or relax trust checks."""
    result = dict(uid=os.getuid(), euid=os.geteuid(), gid=os.getgid(), egid=os.getegid())
    for name in ('uid_map', 'gid_map'):
        try:
            result[name] = Path('/proc/self', name).read_text().strip()
        except OSError:
            result[name] = 'unavailable'
    return result


def trusted_ancestors(path):
    for parent in reversed(path.parents):
        m = metadata(parent)
        checks = dict(directory=m['directory'], uid=m['uid'] == 0, gid=m['gid'] == 0,
                      no_group_or_other_write=(m['mode'] & 0o022) == 0)
        if not all(checks.values()):
            raise Refusal('untrusted ancestor: ' + str(parent), details=dict(
                path=str(parent), observed=m,
                expected=dict(directory=True, uid=OWNER_UID, gid=OWNER_GID, forbidden_mode_bits='0022'),
                failed_checks=[name for name, passed in checks.items() if not passed],
                ownership_context=ownership_context(),
                note='Ownership is checked in the executing namespace. If host stat differs, rerun read-only checks from the host namespace; translated or overflow IDs are never accepted.'))


def exact_metadata(path, expected):
    require(metadata(path) == expected, 'unexpected owner/mode/type: ' + str(path))


def source_payloads():
    tree = ast.parse(read_bytes(SOURCE / 'scripts/install_isolation.py'))
    assignments = [n.value for n in tree.body if isinstance(n, ast.Assign) and
                   any(isinstance(t, ast.Name) and t.id == 'PINNED_SHA256' for t in n.targets)]
    require(len(assignments) == 1, 'installer pins missing/ambiguous')
    pins = ast.literal_eval(assignments[0])
    result = {}
    for name, expected in PINNED_SHA256.items():
        require(pins.get(name) == expected, 'installer/reviewed upgrade pin mismatch: ' + name)
        data = read_bytes(SOURCE / name)
        require(sha(data) == expected, 'source SHA256 mismatch: ' + name)
        compile(data, name, 'exec', dont_inherit=True)  # compile only, never exec
        result[name] = data
    return result


def audit_values(value):
    require(type(value) is dict and set(value) == {'source', 'manifest_sha256', 'files'}, 'invalid audit schema')
    require(value['source'] == AUDIT_SOURCE, 'audit must identify the pre-upgrade old manifest comparison source')
    require(value['manifest_sha256'] == OLD_MANIFEST_SHA256, 'audit manifest SHA256 mismatch')
    require(type(value['files']) is dict and set(value['files']) == set(OLD_FILES), 'audit needs three old files')
    for digest in value['files'].values():
        require(isinstance(digest, str) and re.fullmatch('[0-9a-f]{64}', digest), 'invalid audited SHA256')
    require(value['files'] == AUDITED_OLD_SHA256, 'audit old hashes differ from administrator-supplied reviewed values')
    return value


def load_audit(path):
    require(path is not None, '--audit-record is required; old hashes must come from independent audit')
    trusted_ancestors(path)
    exact_metadata(path, AUDIT_META)
    return audit_values(decoded(read_bytes(path)))


def snapshot():
    """Match layout's complete immutable tree without following directory links."""
    result = {}
    def visit(path):
        m = metadata(path, digest=True)
        result[str(path)] = m
        if m['directory']:
            for child in directory_entries(path):
                if child not in (MANIFEST, STATE):
                    visit(child)
    visit(BASE)
    return result


def plan_manifest(raw, audit):
    require(sha(raw) == OLD_MANIFEST_SHA256, 'old manifest SHA256 mismatch')
    old = decoded(raw)
    require(type(old) is dict, 'invalid old manifest')
    for name in OLD_FILES:
        require(old.get(str(CODE / name)) == dict(FILE_META, sha256=audit['files'][name]),
                'old manifest disagrees with independent audit: ' + name)
    require(str(CODE / NEW_FILE) not in old, 'session.py must be absent in old deployment')
    for target in TARGETS:
        for parent in target.parents:
            if parent == BASE:
                expected = dict(uid=OWNER_UID, gid=OWNER_GID, mode=0o755, directory=True)
            elif BASE in parent.parents:
                expected = dict(uid=OWNER_UID, gid=OWNER_GID, mode=0o555, directory=True)
            else:
                continue
            require(old.get(str(parent)) == expected, 'unexpected target directory in manifest: ' + str(parent))
    new = copy.deepcopy(old)
    for name, digest in PINNED_SHA256.items():
        new[str(CODE / name)] = dict(FILE_META, sha256=digest)
    # All other entries, including every directory and the private answer's
    # dev/inode/size/timestamps identity, are retained verbatim.
    return old, new


def validate_layout(expected_digest, *, installing=False):
    program = """
import sys
sys.path.insert(0, '/opt/atp/code')
from agent_task_platform.isolation import layout
print(layout.validate(_installation=(sys.argv[1] == 'validating')))
"""
    result = subprocess.run(['/usr/bin/python3', '-I', '-B', '-c', program,
                             'validating' if installing else 'ready'], cwd='/',
                            env={'LANG': 'C.UTF-8'}, capture_output=True, timeout=120, check=False)
    # Never forward raw child diagnostics or deployment content.
    require(result.returncode == 0 and result.stdout.strip() == expected_digest.encode() and not result.stderr,
            'deployed layout.validate() failed')


def namespace_identity(name):
    s = Path('/proc/self/ns', name).stat()
    return [s.st_dev, s.st_ino]


def load_maintenance(path):
    require(path is not None, '--maintenance-record required; independently attest host maintenance')
    trusted_ancestors(path)
    exact_metadata(path, AUDIT_META)
    value = decoded(read_bytes(path))
    require(type(value) is dict and set(value) == {
        'version', 'boot_id', 'pid_namespace', 'mount_namespace', 'services_stopped',
        'restart_inhibited', 'host_process_visibility_confirmed', 'description'}, 'invalid maintenance schema')
    require(value['version'] == 'atp-maintenance-v1' and
            all(value[k] is True for k in ('services_stopped', 'restart_inhibited', 'host_process_visibility_confirmed')) and
            isinstance(value['description'], str) and bool(value['description'].strip()),
            'administrator must attest services stopped, restart exclusion and host visibility')
    return value


def maintenance_check():
    require(MAINTENANCE is not None, 'host maintenance attestation missing')
    require(MAINTENANCE['boot_id'] == Path('/proc/sys/kernel/random/boot_id').read_text().strip() and
            MAINTENANCE['pid_namespace'] == namespace_identity('pid') and
            MAINTENANCE['mount_namespace'] == namespace_identity('mnt'),
            'maintenance record belongs to another boot/namespace')
    for name in ('uid_map', 'gid_map'):
        require(Path('/proc/self', name).read_text().split() == ['0', '0', '4294967295'],
                'initial host user namespace required')
    require(namespace_identity('pid') == [Path('/proc/1/ns/pid').stat().st_dev,
                                         Path('/proc/1/ns/pid').stat().st_ino], 'PID namespace mismatch')
    # /proc alone cannot prove global host visibility. The independent record
    # must be prepared in a verified host context, never inferred from this scan.


def quiescent():
    """Read-only host-wide task/fd/maps scan, including aliases and mmap-only DB users.

    Any unreadable live task is a refusal, not evidence of inactivity. No SQLite
    open/PRAGMA, flock on Broker locks, or control-state writes are performed.
    """
    maintenance_check()
    require(os.getuid() == os.geteuid() == 0, 'root visibility required for complete /proc inspection')
    mounts = Path('/proc/self/mountinfo').read_text().splitlines()
    proc_mount = [line.split() for line in mounts if len(line.split()) > 6 and line.split()[4] == '/proc']
    require(len(proc_mount) == 1 and ' - proc ' in ' '.join(proc_mount[0]) and
            not any('hidepid=' in word and 'hidepid=0' not in word for word in proc_mount[0]),
            'unrestricted host /proc mount required')
    db_inodes = set()
    db_paths = {str(DATABASE) + suffix for suffix in ('', '-wal', '-shm', '-journal')}
    for name in db_paths:
        try:
            s = Path(name).lstat()
        except FileNotFoundError:
            require(name != str(DATABASE), 'SQLite database missing')
            continue
        require(stat.S_ISREG(s.st_mode) and s.st_nlink == 1, 'unsafe SQLite file')
        db_inodes.add((s.st_dev, s.st_ino))
    tokens = (b'/opt/atp/', b'agent_task_platform.isolation', b'atp-broker', b'atp-agent', b'atp-evaluator')
    broker_sockets = set()
    for line in Path('/proc/net/unix').read_text().splitlines()[1:]:
        fields = line.split()
        if len(fields) >= 8 and fields[7].startswith('/run/atp/'):
            broker_sockets.add('socket:[' + fields[6] + ']')
    for process in Path('/proc').iterdir():
        if not process.name.isdecimal() or int(process.name) == os.getpid():
            continue
        try:
            command = (process / 'cmdline').read_bytes()
            require(not any(token in command for token in tokens), 'active ATP process: PID ' + process.name)
            # Kernel threads/zombies may have no cwd/exe. Other live processes
            # must expose them, even when they used a relative Python entrypoint.
            if command:
                for name in ('cwd', 'exe'):
                    link = os.readlink(process / name)
                    require(link != str(BASE) and not link.startswith(str(BASE) + '/'),
                            'active deployment process: PID ' + process.name)
            for task in (process / 'task').iterdir():
                status = (task / 'status').read_text()
                uids = next(line.split()[1:] for line in status.splitlines() if line.startswith('Uid:'))
                require(not {997, 995, 994}.intersection(map(int, uids)),
                        'active Control/Agent/Evaluator identity: PID ' + process.name)
                for fd in (task / 'fd').iterdir():
                    try:
                        link = os.readlink(fd)
                        s = fd.stat()
                    except FileNotFoundError:
                        continue  # FD closed, or task exited.
                    require((s.st_dev, s.st_ino) not in db_inodes and
                            link.removesuffix(' (deleted)') not in db_paths,
                            'active SQLite opener: PID ' + process.name)
                    require(not link.startswith((str(BASE) + '/', '/var/lib/atp/', '/run/atp/')) and
                            link not in broker_sockets, 'active ATP FD/socket: PID ' + process.name)
                for line in (task / 'maps').read_text().splitlines():
                    fields = line.split(None, 5)
                    device = fields[3].split(':')
                    key = (os.makedev(int(device[0], 16), int(device[1], 16)), int(fields[4]))
                    require(key not in db_inodes and (len(fields) < 6 or
                            fields[5].removesuffix(' (deleted)') not in db_paths and
                            not fields[5].startswith(str(BASE) + '/')),
                            'active database/deployment mapping: PID ' + process.name)
        except (FileNotFoundError, ProcessLookupError):
            # Only ignore a task which actually disappeared. A live process with
            # inaccessible/incomplete proc entries must fail closed.
            require(not process.exists(), 'incomplete /proc inspection: PID ' + process.name)


def preflight(audit):
    trusted_ancestors(BASE)
    exact_metadata(MANIFEST, ADMIN_META)
    exact_metadata(STATE, ADMIN_META)
    raw = read_bytes(MANIFEST)
    old, new = plan_manifest(raw, audit)
    require(snapshot() == old, 'old complete deployment tree differs from pinned manifest')
    state = read_bytes(STATE)
    require(decoded(state) == READY, 'old install-state is not exactly ready')
    # Nothing from the deployment is imported until its entire tree and audit
    # pins have been checked independently in this stdlib-only process.
    validate_layout(OLD_MANIFEST_SHA256)
    quiescent()
    return raw, state, old, new


def sync_directory(path):
    fd = directory_fd(path)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def deployment_write_guard():
    trusted_ancestors(BASE)
    exact_metadata(BASE, dict(uid=OWNER_UID, gid=OWNER_GID, mode=0o755, directory=True))
    parents = {p for target in TARGETS for p in target.parents if BASE in p.parents}
    for parent in parents:
        exact_metadata(parent, dict(uid=OWNER_UID, gid=OWNER_GID, mode=0o555, directory=True))


def file_image(path):
    """Restorable regular-file attributes plus identity; reads do not change atime.

    ACLs and non-user xattrs are refused, not silently stripped. ctime, inode,
    birth time, filesystem flags and directory timestamps are NOT restorable.
    """
    m = metadata(path)
    require(not m['directory'], 'expected regular transaction file')
    fd = open_read(path)
    try:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1 and before.st_size <= LIMIT,
                'unsafe transaction file')
        filesystem_flags(fd)
        attrs = os.listxattr(fd)
        require(all(name.startswith('user.') for name in attrs),
                'unsupported xattr/ACL; refuse upgrade: ' + str(path))
        xattrs = {name: base64.b64encode(os.getxattr(fd, name)).decode() for name in sorted(attrs)}
        data = b''
        while len(data) <= LIMIT:
            part = os.read(fd, min(65536, LIMIT + 1 - len(data)))
            if not part:
                break
            data += part
        after = os.fstat(fd)
        require(before == after and len(data) == before.st_size and
                (before.st_dev, before.st_ino) == (path.lstat().st_dev, path.lstat().st_ino),
                'file changed while capturing transaction image')
        return dict(m, device=before.st_dev, inode=before.st_ino, size=before.st_size,
                    atime_ns=before.st_atime_ns, mtime_ns=before.st_mtime_ns,
                    sha256=sha(data), xattrs=xattrs)
    finally:
        os.close(fd)


def filesystem_flags(fd, *, directory=False):
    # Immutable/append/compression/project inheritance/etc. are not reproduced.
    # The extents implementation bit is not a user-restorable attribute.
    flags = array.array('L', [0])
    fcntl.ioctl(fd, 0x80086601, flags, True)  # Linux FS_IOC_GETFLAGS
    # Directory htree indexing, like extents, is an implementation detail,
    # not a security/restoration attribute. No other directory flag is allowed.
    supported = 0x00080000 | (0x00001000 if directory else 0)
    require(flags[0] & ~supported == 0, 'unsupported filesystem inode flags')


def image_matches(path, expected):
    return os.path.lexists(path) and file_image(path) == expected


def provenance(image):
    # atime is observational: importing/layout.validate() may advance it even
    # under an exclusive service window. It is saved/restored on replacement,
    # but cannot serve as an ownership token. All identity/content/security
    # attributes (including mtime and xattrs) remain exact. Named temps still
    # require the complete recorded image, including atime, before deletion.
    return {k: v for k, v in image.items() if k != 'atime_ns'} if image is not None else None


def same_target(left, right):
    return provenance(left) == provenance(right)


def stable_attributes(image):
    return provenance(restored_attributes(image))


def restored_attributes(image):
    return {k: v for k, v in image.items() if k not in ('device', 'inode')}


def parent_fd(path):
    """Pin a no-follow parent for link/rename/unlink; ancestors must stay exclusive."""
    return directory_fd(path.parent)


def anonymous_file(parent, data, mode, original=None):
    require(len(data) <= LIMIT, 'transaction/staging file exceeds bounded size; preserve evidence')
    # Linux O_TMPFILE: a crash during creation/write leaves no named file to
    # guess about or clean. Unsupported filesystems fail before target mutation.
    directory = directory_fd(parent)
    try:
        fd = os.open('.', os.O_TMPFILE | os.O_RDWR | os.O_NOATIME | os.O_NOFOLLOW,
                     0o600, dir_fd=directory)
    finally:
        os.close(directory)
    try:
        os.fchown(fd, OWNER_UID, OWNER_GID)
        with os.fdopen(os.dup(fd), 'wb') as stream:
            stream.write(data)
            stream.flush()
        if original is not None:
            for name, value in original['xattrs'].items():
                os.setxattr(fd, name, base64.b64decode(value, validate=True))
            os.utime(fd, ns=(original['atime_ns'], original['mtime_ns']))
        os.fchmod(fd, mode)
        os.fsync(fd)
        s = os.fstat(fd)
        require(stat.S_ISREG(s.st_mode) and s.st_nlink == 0 and s.st_uid == OWNER_UID and s.st_gid == OWNER_GID and
                stat.S_IMODE(s.st_mode) == mode and s.st_size == len(data), 'invalid anonymous file')
        filesystem_flags(fd)
        require(all(n.startswith('user.') for n in os.listxattr(fd)), 'unsupported staging xattr')
        # pread avoids changing the file offset; O_NOATIME also applies here.
        # Opening O_TMPFILE with O_NOATIME is required to preserve old atime.
        require(sha(os.pread(fd, LIMIT + 1, 0)) == sha(data), 'anonymous content mismatch')
        if original is not None:
            os.utime(fd, ns=(original['atime_ns'], original['mtime_ns']))
        os.fsync(fd)
        s = os.fstat(fd)
        image = dict(uid=s.st_uid, gid=s.st_gid, mode=stat.S_IMODE(s.st_mode), directory=False,
                     device=s.st_dev, inode=s.st_ino, size=s.st_size,
                     atime_ns=s.st_atime_ns, mtime_ns=s.st_mtime_ns, sha256=sha(data),
                     xattrs={n: base64.b64encode(os.getxattr(fd, n)).decode() for n in sorted(os.listxattr(fd))})
        if original is not None:
            require(restored_attributes(image) == restored_attributes(original), 'attribute restore mismatch')
        return fd, image
    except BaseException:
        os.close(fd)
        raise


def publish_anonymous(fd, destination):
    # linkat publishes a complete anonymous inode without overwriting anything.
    # Linux documents /proc/self/fd + AT_SYMLINK_FOLLOW for O_TMPFILE linking;
    # the source is our still-open anonymous descriptor, never caller input.
    directory = parent_fd(destination)
    try:
        libc = ctypes.CDLL(None, use_errno=True)
        linkat = libc.linkat
        linkat.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_int]
        linkat.restype = ctypes.c_int
        source = os.fsencode('/proc/self/fd/' + str(fd))
        if linkat(-100, source, directory, os.fsencode(destination.name), 0x400) != 0:
            number = ctypes.get_errno()
            raise OSError(number, os.strerror(number))
        os.fsync(directory)
    finally:
        os.close(directory)


def write_exclusive(path, data, mode, *, record=None):
    require(path in BACKUPS, 'backup outside allowlist')
    if os.path.lexists(path):
        raise FileExistsError(str(path))
    require(record is not None and record['phase'] == 'preparing', 'backup requires preparing transaction')
    exact_metadata(TRANSACTION, dict(uid=OWNER_UID, gid=OWNER_GID, mode=0o700, directory=True))
    fd, image = anonymous_file(path.parent, data, mode)
    try:
        # A crash may leave a receipt without a file, never an unowned backup.
        save_backup(record, path, image)
        publish_anonymous(fd, path)
        require(image_matches(path, image), 'backup publication mismatch')
    finally:
        os.close(fd)


def journal_path(sequence):
    return RECORD if sequence == 0 else TRANSACTION / ('record-%08d.json' % sequence)


def save_record(record, phase):
    require(phase in PHASES, 'unknown transaction state')
    missing = None
    if record['sequence'] >= 0:
        require(phase in TRANSITIONS[record['phase']], 'forbidden transaction transition')
        if record['phase'] == 'preparing':
            missing = inspect_preparing(record)
            if phase == 'prepared':
                # Partial backups cannot authorize deployment mutation: verify
                # the full set, then recheck the real deployment once again.
                verified_backups(record)
                inspect_preparing(record)
        else:
            _, old, new, current, temps = inspect_transaction(record)
            check_phase(record, phase, old, new, current, temps)
    else:
        require(record['sequence'] == -1 and phase == record['phase'] == 'preparing',
                'invalid initial transaction state')
        # No journal exists yet: inspect_transaction/load_record cannot apply.
        inspect_preparing(record, initial=True)
    if phase in {'rollback-ready', 'rolled-back'}:
        # Matching images/absence prove visibility, not persistence of a prior
        # rename/unlink whose fsync failed. After full inspection, synchronize
        # every target/temp parent even when recovery skipped those operations.
        # No phase record may be published if any directory fsync fails.
        for parent in sorted({target.parent for target in TARGETS}):
            sync_directory(parent)
    candidate = copy.deepcopy(record)
    candidate.update(phase=phase, sequence=record['sequence'] + 1,
                     previous_sha256=sha(encoded(record)) if record['sequence'] >= 0 else None)
    if phase == 'aborted':
        candidate['aborted_missing_backups'] = missing
    append_record(record, candidate)


def append_record(record, candidate):
    """Publication only; callers check the old disk state before proposing data.

    No inspection/save recursion. Check append invariants even for internally
    constructed candidates before creating an anonymous journal inode.
    """
    validate_record(candidate)
    if record['sequence'] >= 0:
        validate_successor(record, candidate)
    fd, _ = anonymous_file(TRANSACTION, encoded(candidate), 0o400)
    try:
        publish_anonymous(fd, journal_path(candidate['sequence']))
    finally:
        os.close(fd)
    # If publication/fsync fails, caller stops. Recovery loads visible history,
    # which may include an unsynced link; explicit terminal recovery must fsync
    # the transaction directory before confirming durability.
    record.clear()
    record.update(candidate)


def validate_image(image):
    require(type(image) is dict and set(image) == {
        'uid', 'gid', 'mode', 'directory', 'device', 'inode', 'size',
        'atime_ns', 'mtime_ns', 'sha256', 'xattrs'}, 'invalid file image schema')
    require(image['directory'] is False and
            all(type(image[k]) is int and image[k] >= 0 for k in
                ('uid', 'gid', 'mode', 'device', 'inode', 'size')) and
            all(type(image[k]) is int for k in ('atime_ns', 'mtime_ns')) and image['size'] <= LIMIT and
            re.fullmatch('[0-9a-f]{64}', image['sha256']) is not None, 'invalid file image attributes')
    require(type(image['xattrs']) is dict and all(isinstance(k, str) and k.startswith('user.') and
            isinstance(v, str) for k, v in image['xattrs'].items()), 'invalid image xattrs')
    for value in image['xattrs'].values():
        base64.b64decode(value, validate=True)


def validate_record(record):
    require(type(record) is dict and set(record) == {
        'version', 'phase', 'sequence', 'previous_sha256', 'transaction_id', 'audit',
        'old_state_sha256', 'new_manifest_sha256', 'originals', 'artifacts', 'backup_receipts',
        'aborted_missing_backups'},
        'invalid transaction schema; legacy records require manual review')
    require(record['version'] == 'atp-phase612-v2' and record['phase'] in PHASES,
            'unknown transaction version/state; manual review required')
    require(type(record['sequence']) is int and 0 <= record['sequence'] < 100_000_000, 'invalid journal sequence')
    require(isinstance(record['transaction_id'], str) and re.fullmatch('[0-9a-f]{32}', record['transaction_id']),
            'invalid transaction identity')
    audit_values(record['audit'])
    require(type(record['originals']) is dict and set(record['originals']) == {str(p) for p in TARGETS},
            'invalid original target set')
    require(record['originals'][str(CODE / NEW_FILE)] is None, 'new target was not originally absent')
    for target, image in record['originals'].items():
        if target != str(CODE / NEW_FILE):
            validate_image(image)
    require(type(record['backup_receipts']) is dict and
            set(record['backup_receipts']) <= {str(p) for p in BACKUPS}, 'invalid backup registry')
    for image in record['backup_receipts'].values():
        validate_image(image)
        require({k: image[k] for k in ADMIN_META} == ADMIN_META and not image['xattrs'],
                'invalid backup receipt attributes')
    missing = record['aborted_missing_backups']
    if record['phase'] == 'aborted':
        require(type(missing) is list and all(type(name) is str for name in missing) and
                missing == sorted(set(missing)) and set(missing) <= {p.name for p in BACKUPS},
                'aborted must explicitly record missing backups')
    else:
        require(missing is None, 'missing-backup evidence outside aborted')
    require(type(record['artifacts']) is list, 'invalid artifact registry')
    for artifact in record['artifacts']:
        require(type(artifact) is dict and set(artifact) == {'transaction_id', 'target', 'image', 'purpose'},
                'invalid artifact receipt')
        require(artifact['transaction_id'] == record['transaction_id'] and
                artifact['target'] in record['originals'] and artifact['purpose'] in {'forward', 'rollback'},
                'artifact does not belong to this transaction')
        validate_image(artifact['image'])
    for key in ('old_state_sha256', 'new_manifest_sha256'):
        require(isinstance(record[key], str) and re.fullmatch('[0-9a-f]{64}', record[key]), 'invalid transaction digest')


def validate_successor(previous, current):
    require(current['sequence'] == previous['sequence'] + 1 and
            current['previous_sha256'] == sha(encoded(previous)) and
            current['phase'] in TRANSITIONS[previous['phase']], 'invalid journal hash chain/transition')
    immutable = set(current) - {'phase', 'sequence', 'previous_sha256', 'artifacts', 'backup_receipts',
                               'aborted_missing_backups'}
    require(all(current[k] == previous[k] for k in immutable) and
            current['artifacts'][:len(previous['artifacts'])] == previous['artifacts'] and
            all(current['backup_receipts'].get(k) == v for k, v in previous['backup_receipts'].items()),
            'transaction identity/originals/receipt prefix changed')
    require(current['aborted_missing_backups'] == previous['aborted_missing_backups'] or
            previous['phase'] == 'preparing' and current['phase'] == 'aborted',
            'aborted missing-backup evidence changed')
    artifacts_added = len(current['artifacts']) - len(previous['artifacts'])
    backups_added = len(current['backup_receipts']) - len(previous['backup_receipts'])
    require(artifacts_added in (0, 1) and backups_added in (0, 1) and
            artifacts_added + backups_added <= 1, 'invalid receipt append')
    if artifacts_added:
        require(current['phase'] == previous['phase'] and current['phase'] in
                {'updating', 'commit-intent', 'rolling-back', 'rollback-ready'}, 'artifact outside writable phase')
    if backups_added:
        require(current['phase'] == previous['phase'] == 'preparing', 'backup outside preparing')


def load_record():
    """Validate the visible chain; reading it does not confirm its durability."""
    trusted_ancestors(TRANSACTION)
    exact_metadata(TRANSACTION, dict(uid=OWNER_UID, gid=OWNER_GID, mode=0o700, directory=True))
    paths = {p for p in directory_entries(TRANSACTION) if p == RECORD or re.fullmatch(r'record-[0-9]{8}\.json', p.name)}
    require(RECORD in paths, 'missing transaction history')
    previous = None
    for sequence in range(len(paths)):
        path = journal_path(sequence)
        require(path in paths, 'transaction history gap')
        exact_metadata(path, ADMIN_META)
        current = decoded(read_bytes(path))
        validate_record(current)
        require(current['sequence'] == sequence and current['previous_sha256'] ==
                (sha(encoded(previous)) if previous else None), 'invalid journal hash chain')
        if previous:
            validate_successor(previous, current)
        else:
            require(current['phase'] == 'preparing' and not current['artifacts'] and
                    not current['backup_receipts'], 'invalid initial transaction')
        previous = current
    require(all(p in paths or p in BACKUPS for p in directory_entries(TRANSACTION)),
            'unknown transaction-directory content; preserve for review')
    return previous


def backup_name(name):
    return TRANSACTION / ('old-' + str(OLD_FILES.index(name)) + '.py')


def backup_digests(record):
    expected = {TRANSACTION / 'old-deployment.json': OLD_MANIFEST_SHA256,
                TRANSACTION / 'old-install-state.json': record['old_state_sha256'],
                TRANSACTION / 'new-deployment.json': record['new_manifest_sha256']}
    expected.update({backup_name(name): record['audit']['files'][name] for name in OLD_FILES})
    return expected


def verify_backup_files(record, *, complete):
    """Missing files are allowed ONLY for preparing/aborted, never inferred valid.

    Every named backup must have its pre-publication inode receipt. Receipts
    whose anonymous inode was never published are retained as crash evidence.
    """
    data = {}
    missing = []
    for path, digest in backup_digests(record).items():
        receipt = record['backup_receipts'].get(str(path))
        if receipt is not None:
            require(receipt['sha256'] == digest, 'backup receipt hash mismatch: ' + path.name)
        if not os.path.lexists(path):
            missing.append(path.name)
            continue
        require(receipt is not None, 'unregistered backup; preserve preparing evidence: ' + path.name)
        exact_metadata(path, ADMIN_META)
        require(same_target(file_image(path), receipt), 'backup identity/attributes changed: ' + path.name)
        data[path] = read_bytes(path)
        require(sha(data[path]) == digest, 'backup hash mismatch: ' + path.name)
        require(same_target(file_image(path), receipt), 'backup changed during verification: ' + path.name)
    require(not complete or not missing, 'incomplete backup set: ' + ', '.join(sorted(missing)))
    return data, sorted(missing)


def inspect_preparing(record, *, initial=False):
    """Read-only exception to full inspection: backups may still be partial.

    Before the first record there is no chain to inspect. Thereafter check the
    whole old chain, original deployment/identities, every temp (none allowed),
    and every existing backup; never demand unpublished/missing backup files.
    Also used on every aborted verification, without creating or cleaning data.
    """
    trusted_ancestors(TRANSACTION)
    exact_metadata(TRANSACTION, dict(uid=OWNER_UID, gid=OWNER_GID, mode=0o700, directory=True))
    require(record['phase'] in {'preparing', 'aborted'} and not record['artifacts'],
            'preparation cannot contain deployment artifacts')
    if initial:
        require(not directory_entries(TRANSACTION) and not record['backup_receipts'],
                'initial transaction directory must be empty')
    else:
        require(load_record() == record, 'transaction journal changed')
    deployment_write_guard()
    _, state, _, new = preflight(record['audit'])
    require(sha(state) == record['old_state_sha256'] and sha(encoded(new)) == record['new_manifest_sha256'],
            'preparation plan/state changed')
    require(all(same_target(file_image(p) if os.path.lexists(p) else None, record['originals'][str(p)])
                for p in TARGETS), 'preparation target changed')
    # preflight's exact snapshot rejects every named temp and every unknown
    # deployment entry; load_record rejects unknown transaction-directory names.
    return verify_backup_files(record, complete=False)[1]


def save_backup(record, path, image):
    inspect_preparing(record)
    require(str(path) not in record['backup_receipts'] and not os.path.lexists(path),
            'backup already registered/published')
    require(image['sha256'] == backup_digests(record)[path], 'backup outside reviewed plan')
    candidate = copy.deepcopy(record)
    candidate['backup_receipts'][str(path)] = image
    candidate.update(sequence=record['sequence'] + 1, previous_sha256=sha(encoded(record)))
    append_record(record, candidate)


def verified_backups(record):
    data, _ = verify_backup_files(record, complete=True)
    old, new = plan_manifest(data[TRANSACTION / 'old-deployment.json'], record['audit'])
    require(decoded(data[TRANSACTION / 'old-install-state.json']) == READY, 'backup state is not ready')
    require(data[TRANSACTION / 'new-deployment.json'] == encoded(new), 'invalid planned full manifest')
    for target, content in [(CODE / n, data[backup_name(n)]) for n in OLD_FILES] + [
            (MANIFEST, data[TRANSACTION / 'old-deployment.json']),
            (STATE, data[TRANSACTION / 'old-install-state.json'])]:
        image = record['originals'][str(target)]
        require(image['sha256'] == sha(content) and {k: image[k] for k in ADMIN_META} ==
                (FILE_META if target not in (MANIFEST, STATE) else ADMIN_META), 'original image mismatch')
    return data, old, new


def artifact_allowed(record, artifact):
    target = Path(artifact['target'])
    image = artifact['image']
    if artifact['purpose'] == 'rollback':
        original = record['originals'][str(target)]
        return original is not None and restored_attributes(image) == restored_attributes(original)
    expected = PINNED_SHA256.get(str(target.relative_to(CODE))) if CODE in target.parents else None
    if target == MANIFEST:
        expected = record['new_manifest_sha256']
    expected_meta = ADMIN_META if target in (STATE, MANIFEST) else FILE_META
    if {k: image[k] for k in expected_meta} != expected_meta or image['xattrs']:
        return False
    if target == STATE:
        return image['sha256'] in {sha(encoded(VALIDATING)), sha(encoded(READY))}
    return image['sha256'] == expected


def inspect_transaction(record):
    """ALL targets, ALL temps and unchanged tree checked before ANY recovery write.

    Allowed target states: exact original inode/image, a registered forward
    image, a registered restored image, or original absence of the new file.
    Identical bytes on an unregistered inode are deliberately UNKNOWN.
    """
    # Full backup inspection is meaningful only after preparing completed.
    # It reads the chain directly and never calls a journal-writing function.
    require(record['phase'] in PHASES - {'preparing', 'aborted'}, 'phase requires preparation inspection')
    require(load_record() == record, 'transaction journal changed')
    deployment_write_guard()
    data, old, new = verified_backups(record)
    for artifact in record['artifacts']:
        require(artifact_allowed(record, artifact), 'invalid planned artifact')
    current = {}
    for target in TARGETS:
        if not os.path.lexists(target):
            require(target == CODE / NEW_FILE, 'required transaction target missing')
            current[str(target)] = None
            continue
        image = file_image(target)
        allowed = [record['originals'][str(target)]] + [a['image'] for a in record['artifacts']
                                                       if a['target'] == str(target)]
        require(any(same_target(image, candidate) for candidate in allowed), 'unknown target; recovery makes NO writes: ' + str(target))
        current[str(target)] = image
    temps = []
    for target, temp in TEMPS.items():
        if os.path.lexists(temp):
            image = file_image(temp)
            require(any(a['target'] == str(target) and a['image'] == image for a in record['artifacts']),
                    'unknown temporary file; recovery makes NO writes: ' + str(temp))
            temps.append((temp, image))
    # Check the entire remaining tree too, before importing deployed validation.
    actual = snapshot_without_temps()
    for target in TARGETS:
        actual.pop(str(target), None)
    untouched = {k: v for k, v in old.items() if k not in {str(p) for p in TARGETS}}
    require(actual == untouched, 'untouched deployment tree changed; recovery makes NO writes')
    check_phase(record, record['phase'], old, new, current, temps)
    return data, old, new, current, temps


def check_phase(record, phase, old, new, current, temps):
    """Check both the old phase and a proposed destination against real disk."""
    tree = snapshot_without_temps()
    state = decoded(read_bytes(STATE))
    require(state in (READY, VALIDATING), 'unrecognized install-state')
    if phase == 'prepared':
        require(all(same_target(current[k], record['originals'][k]) for k in current) and not temps and not record['artifacts'],
                'prepared deployment does not match originals')
    if phase in {'commit-intent', 'committed'}:
        require(tree == new, 'commit phase requires the complete new deployment')
    if phase in {'rollback-ready', 'rolled-back'}:
        require(tree == old, 'rollback publication requires the complete old deployment')
        require(all(current[str(p)] is None if p == CODE / NEW_FILE else
                    stable_attributes(current[str(p)]) == stable_attributes(record['originals'][str(p)])
                    for p in TARGETS if p != STATE), 'restored file attributes mismatch')
    if phase in {'updating', 'rolling-back'} and state == READY:
        require(tree in (old, new), 'ready cannot accompany a mixed deployment')
    if phase in {'committed', 'rolled-back'}:
        require(state == READY, 'terminal deployment is not ready')
        require(not temps, 'terminal transaction has pending temporary files')
    if phase == 'rolled-back':
        require(stable_attributes(current[str(STATE)]) == stable_attributes(record['originals'][str(STATE)]),
                'rolled-back state attributes differ')


def snapshot_without_temps():
    # Only exact known temp paths are excluded here; inspect_transaction validates
    # every existing one independently. No arbitrary hidden-file exclusion.
    result = {}
    def visit(path):
        result[str(path)] = metadata(path, digest=True)
        if result[str(path)]['directory']:
            for child in directory_entries(path):
                if child not in (MANIFEST, STATE) and child not in TEMPS.values():
                    visit(child)
    visit(BASE)
    return result


def clean_temps(record):
    _, _, _, _, temps = inspect_transaction(record)
    # Batch verified above, then recheck immediately before each unlink.
    for temp, image in temps:
        directory = parent_fd(temp)
        try:
            require(image_matches(temp, image), 'temporary file changed before unlink')
            os.unlink(temp.name, dir_fd=directory)
            os.fsync(directory)
        finally:
            os.close(directory)


def replace(record, target, data, *, purpose='forward', original=None):
    require(target in TEMPS, 'write destination outside six-file allowlist')
    _, _, _, current, temps = inspect_transaction(record)
    require(not temps, 'registered temporary file pending; inspect recovery first')
    mode = 0o400 if target in (STATE, MANIFEST) else 0o444
    fd, image = anonymous_file(target.parent, data, mode, original)
    try:
        artifact = dict(transaction_id=record['transaction_id'], target=str(target), image=image, purpose=purpose)
        require(artifact_allowed(record, artifact), 'replacement outside reviewed plan')
        # Register the exact anonymous inode durably BEFORE it gets a pathname.
        pending = copy.deepcopy(record)
        pending['artifacts'].append(artifact)
        # Check the prior disk snapshot before appending this proposed receipt.
        save_artifact(record, pending)
        require(same_target(file_image(target) if os.path.lexists(target) else None, current[str(target)]),
                'target changed before staging')
        publish_anonymous(fd, TEMPS[target])
        require(image_matches(TEMPS[target], image), 'temporary image mismatch')
        directory = parent_fd(target)
        try:
            require(same_target(file_image(target) if os.path.lexists(target) else None, current[str(target)]),
                    'target changed before replace')
            os.replace(TEMPS[target].name, target.name, src_dir_fd=directory, dst_dir_fd=directory)
            os.fsync(directory)
        finally:
            os.close(directory)
        require(same_target(file_image(target), image), 'replacement image mismatch')
    finally:
        os.close(fd)


def save_artifact(record, pending):
    # Inspect the OLD registry/deployment, not the proposed receipt. Otherwise a
    # new receipt could retroactively authorize an unknown target or temp inode.
    inspect_transaction(record)
    validate_record(pending)
    require(len(pending['artifacts']) == len(record['artifacts']) + 1 and
            pending == dict(record, artifacts=record['artifacts'] + [pending['artifacts'][-1]]),
            'artifact append changed transaction identity/prefix')
    artifact = pending['artifacts'][-1]
    require(artifact_allowed(record, artifact), 'artifact outside reviewed plan')
    phase, target = record['phase'], Path(artifact['target'])
    require(phase == 'updating' and artifact['purpose'] == 'forward' or
            phase == 'commit-intent' and artifact['purpose'] == 'forward' and target == STATE and
            artifact['image']['sha256'] == sha(encoded(READY)) or
            phase == 'rolling-back' and (artifact['purpose'] == 'rollback' or
                target == STATE and artifact['image']['sha256'] == sha(encoded(VALIDATING))) or
            phase == 'rollback-ready' and artifact['purpose'] == 'rollback' and target == STATE,
            'artifact not allowed in current phase')
    candidate = copy.deepcopy(pending)
    candidate.update(sequence=record['sequence'] + 1, previous_sha256=sha(encoded(record)))
    append_record(record, candidate)


def verify_terminal(record):
    """Read-only deployment/evidence verification, not a persistence barrier."""
    if record['phase'] == 'aborted':
        missing = inspect_preparing(record)
        require(missing == record['aborted_missing_backups'], 'aborted backup coverage changed')
        return
    _, old, new, current, temps = inspect_transaction(record)
    require(not temps, 'terminal transaction has pending temporary files')
    committed = record['phase'] == 'committed'
    require(snapshot() == (new if committed else old), 'terminal record/deployment mismatch')
    require(decoded(read_bytes(STATE)) == READY, 'terminal deployment is not ready')
    if not committed:
        require(all(current[str(p)] is None if p == CODE / NEW_FILE else
                    stable_attributes(current[str(p)]) == stable_attributes(record['originals'][str(p)])
                    for p in TARGETS), 'rolled-back attributes differ')
    validate_layout(record['new_manifest_sha256'] if committed else OLD_MANIFEST_SHA256)
    quiescent()


def rollback(record):
    # No automatic cleanup, state invalidation or journal write before this ALL
    # target preflight. Unknown contents preserve every other target unchanged.
    data, old, _, _, _ = inspect_transaction(record)
    quiescent()
    if record['phase'] != 'rolling-back':
        require(record['phase'] in {'prepared', 'updating', 'commit-intent'}, 'not a rollback state')
        save_record(record, 'rolling-back')
    clean_temps(record)
    if sha(read_bytes(STATE)) != sha(encoded(VALIDATING)):
        replace(record, STATE, encoded(VALIDATING))
    for name in OLD_FILES:
        quiescent()
        target = CODE / name
        original = record['originals'][str(target)]
        if stable_attributes(file_image(target)) != stable_attributes(original):
            replace(record, target, data[backup_name(name)], purpose='rollback', original=original)
    session = CODE / NEW_FILE
    if os.path.lexists(session):
        inspect_transaction(record)  # recheck ALL targets before deletion too
        image = file_image(session)
        require(any(a['target'] == str(session) and a['purpose'] == 'forward' and same_target(a['image'], image)
                    for a in record['artifacts']), 'new file not installed by this transaction')
        directory = parent_fd(session)
        try:
            require(same_target(file_image(session), image), 'new file changed before deletion')
            os.unlink(session.name, dir_fd=directory)
            os.fsync(directory)
        finally:
            os.close(directory)
    original = record['originals'][str(MANIFEST)]
    if stable_attributes(file_image(MANIFEST)) != stable_attributes(original):
        replace(record, MANIFEST, data[TRANSACTION / 'old-deployment.json'], purpose='rollback', original=original)
    require(snapshot() == old, 'restored complete tree differs; retain validating')
    validate_layout(OLD_MANIFEST_SHA256, installing=True)
    quiescent()
    save_record(record, 'rollback-ready')
    finish_rollback(record)


def finish_rollback(record):
    data, old, _, current, _ = inspect_transaction(record)
    require(snapshot_without_temps() == old, 'rollback-ready tree mismatch')
    for target in TARGETS:
        if target not in (STATE, CODE / NEW_FILE):
            require(stable_attributes(current[str(target)]) ==
                    stable_attributes(record['originals'][str(target)]), 'rollback-ready attributes mismatch')
    require(not os.path.lexists(CODE / NEW_FILE), 'rollback-ready new file present')
    clean_temps(record)
    state = decoded(read_bytes(STATE))
    require(state in (READY, VALIDATING), 'unknown rollback-ready state')
    validate_layout(OLD_MANIFEST_SHA256, installing=(state == VALIDATING))
    quiescent()
    original = record['originals'][str(STATE)]
    if stable_attributes(file_image(STATE)) != stable_attributes(original):
        replace(record, STATE, data[TRANSACTION / 'old-install-state.json'], purpose='rollback', original=original)
    save_record(record, 'rolled-back')
    verify_terminal(record)


def prepare(audit, raw, state, new):
    require(not os.path.lexists(TRANSACTION), 'transaction exists; preserve and inspect recovery')
    originals = {str(p): file_image(p) if os.path.lexists(p) else None for p in TARGETS}
    TRANSACTION.mkdir(mode=0o700)
    os.chown(TRANSACTION, OWNER_UID, OWNER_GID)
    os.chmod(TRANSACTION, 0o700)
    sync_directory(TRANSACTION)
    sync_directory(TRANSACTION.parent)
    record = dict(version='atp-phase612-v2', phase='preparing', sequence=-1, previous_sha256=None,
                  transaction_id=uuid.uuid4().hex, audit=audit, originals=originals, artifacts=[],
                  backup_receipts={}, aborted_missing_backups=None,
                  old_state_sha256=sha(state), new_manifest_sha256=sha(encoded(new)))
    save_record(record, 'preparing')
    for name in OLD_FILES:
        data = read_bytes(CODE / name)
        require(sha(data) == audit['files'][name], 'old file changed before backup')
        write_exclusive(backup_name(name), data, 0o400, record=record)
    write_exclusive(TRANSACTION / 'old-deployment.json', raw, 0o400, record=record)
    write_exclusive(TRANSACTION / 'old-install-state.json', state, 0o400, record=record)
    write_exclusive(TRANSACTION / 'new-deployment.json', encoded(new), 0o400, record=record)
    verified_backups(record)
    save_record(record, 'prepared')
    return record


def apply_upgrade(payloads, audit):
    raw, state, old, new = preflight(audit)
    record = prepare(audit, raw, state, new)
    try:
        require(snapshot() == old and read_bytes(STATE) == state and read_bytes(MANIFEST) == raw,
                'deployment changed during backup')
        inspect_transaction(record)
        quiescent()
        save_record(record, 'updating')
        replace(record, STATE, encoded(VALIDATING))
        for name in PINNED_SHA256:
            quiescent()
            replace(record, CODE / name, payloads[name])
        replace(record, MANIFEST, encoded(new))
        require(snapshot() == new, 'updated tree differs from complete planned manifest')
        validate_layout(sha(encoded(new)), installing=True)
        quiescent()
        save_record(record, 'commit-intent')
        replace(record, STATE, encoded(READY))
        save_record(record, 'committed')
        verify_terminal(record)
    except BaseException:
        # No speculative rollback or best-effort overwrite after an uncertain
        # publication/fsync. Disk history is authoritative on explicit recovery.
        raise Refusal('upgrade interrupted; preserve evidence and maintenance exclusion; inspect --recover') from None


def backup_coverage(missing):
    return 'partial; missing: ' + ', '.join(missing) if missing else 'complete verified set'


def recover(*, apply, audit_path):
    if not os.path.lexists(RECORD):
        # O_TMPFILE leaves no partial named record. Never invent a transaction
        # or delete/overwrite unexplained preparation files.
        trusted_ancestors(TRANSACTION)
        exact_metadata(TRANSACTION, dict(uid=OWNER_UID, gid=OWNER_GID, mode=0o700, directory=True))
        require(not directory_entries(TRANSACTION), 'unknown pre-record content; manual review required')
        preflight(load_audit(audit_path))
        return 'empty pre-record transaction; old deployment verified; preserve directory for review', False
    record = load_record()
    if record['phase'] in FINAL_PHASES:
        verify_terminal(record)
        coverage = ('; backup coverage ' + backup_coverage(record['aborted_missing_backups'])
                    if record['phase'] == 'aborted' else '')
        detail = 'visible terminal ' + record['phase'] + '; actual deployment verified' + coverage
        if apply:
            # A previous link may be visible even though its directory fsync
            # failed. Confirm the validated chain without appending/replacing.
            sync_directory(TRANSACTION)
            return detail + '; durability confirmed by transaction directory fsync; no files replaced or records appended', True
        return detail + '; durability not confirmed (read-only); no writes', False
    if record['phase'] == 'preparing':
        missing = inspect_preparing(record)
        if apply:
            save_record(record, 'aborted')
            missing = record['aborted_missing_backups']
        return ('preparation interrupted; original deployment unchanged; backup coverage ' +
                backup_coverage(missing) + '; partial backups retained; no deployment writes'), apply
    inspect_transaction(record)
    quiescent()
    if apply:
        if record['phase'] == 'rollback-ready':
            finish_rollback(record)
        else:
            rollback(record)
        return 'old deployment and supported attributes restored; ready published last', True
    return 'pending ' + record['phase'] + '; ALL targets/temps/backups verified; explicit rollback required', False


def mutation_entry():
    require(os.getuid() == os.geteuid() == 0, 'administrator root required')
    require(sys.flags.isolated and sys.dont_write_bytecode, 'use /usr/bin/python3 -I -B')
    require(Path(__file__) == UPGRADER, 'never apply from workspace; review/copy to ' + str(UPGRADER))
    trusted_ancestors(UPGRADER)
    exact_metadata(UPGRADER, ADMIN_META)


def interrupted(number, frame):
    raise InterruptedError('termination signal')


def main(argv=None):
    global MAINTENANCE
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--dry-run', action='store_true', help='read-only checks (default)')
    mode.add_argument('--apply', action='store_true', help='explicit mutation; reviewed installed copy only')
    parser.add_argument('--recover', action='store_true', help='inspect transaction; with --apply, roll back')
    parser.add_argument('--audit-record', type=lambda s: Path(s).absolute(), help='independent root-owned old-file audit JSON')
    parser.add_argument('--maintenance-record', type=lambda s: Path(s).absolute(),
                        help='trusted host maintenance attestation; see upgrade recovery documentation')
    args = parser.parse_args(argv)
    result = dict(mode='apply' if args.apply else 'dry-run', recovery=args.recover, writes=False)
    lock = None
    try:
        require(sys.flags.isolated and sys.dont_write_bytecode, 'use /usr/bin/python3 -I -B')
        payloads = None
        if not args.recover:
            payloads = source_payloads()
            result['source_sha256'] = {name: sha(data) for name, data in payloads.items()}
            if args.audit_record is not None:
                # A content check is useful even in a restricted namespace, but
                # does NOT authorize deployment use. load_audit() still enforces
                # root ownership, mode and every ancestor after this check.
                try:
                    audit_raw = read_bytes(args.audit_record)
                except OSError as exc:
                    raise Refusal('audit record cannot be read: ' + str(args.audit_record), details=dict(
                        operation='read-only audit open', path=str(args.audit_record), errno=exc.errno,
                        ownership_context=ownership_context())) from None
                audit = audit_values(decoded(audit_raw))
                result['audit_record'] = dict(path=str(args.audit_record), sha256=sha(audit_raw),
                                            content_verified=True, source=audit['source'], trust_verified=False)
        if args.apply:
            mutation_entry()
            os.umask(0o077)
            for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
                signal.signal(number, interrupted)
        MAINTENANCE = load_maintenance(args.maintenance_record)
        maintenance_check()
        # Lock the existing trusted /opt directory itself. No Broker lock, new
        # lock file, or deployment inode is touched, and there is no unlink race.
        trusted_ancestors(BASE)
        lock = os.open(BASE.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.recover:
            result['writes'] = args.apply  # On failure, conservatively report possible writes.
            result['detail'], result['writes'] = recover(apply=args.apply, audit_path=args.audit_record)
        else:
            require(not os.path.lexists(TRANSACTION), 'retained transaction exists; inspect --recover first')
            audit = load_audit(args.audit_record)
            result['audit_record']['trust_verified'] = True
            if args.apply:
                result['writes'] = True
                apply_upgrade(payloads, audit)
                result['detail'] = 'committed ready after full layout validation; backups retained'
            else:
                _, _, _, new = preflight(audit)
                result['planned_manifest_sha256'] = sha(encoded(new))
                result['detail'] = 'all preconditions passed; no files created or changed'
        result['ok'] = True
    except (Exception, KeyboardInterrupt) as exc:
        result['ok'] = False
        result['error_type'] = type(exc).__name__
        result['error'] = str(exc) if isinstance(exc, Refusal) else 'check failed; no raw deployment diagnostics emitted'
        if isinstance(exc, Refusal) and exc.details is not None:
            result['diagnostics'] = exc.details
    finally:
        if lock is not None:
            os.close(lock)
    print(json.dumps(result, sort_keys=True))
    return 0 if result['ok'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
