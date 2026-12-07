"""Standalone administrator-reviewed bootstrap; standard library only.

NEVER run this workspace file as root. Review and copy it to INSTALLER first,
then invoke /usr/bin/python3 -I -B /usr/local/libexec/atp-install.py.
SOURCE is untrusted input data, never an import/search path. The explicit
allowlist is a review boundary, not a proof that the approved code is safe.
"""
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys

INSTALLER = Path('/usr/local/libexec/atp-install.py')
SOURCE = Path('/home/whn/AgentTaskPlatform')
BASE = Path('/opt/atp')
STATE_ROOT = Path('/var/lib/atp')
RUN_ROOT = Path('/run/atp')
STATE = BASE / 'install-state.json'
CODE = BASE / 'code'
PUBLIC = BASE / 'public'
PRIVATE = BASE / 'private'

# Exact files, never rglob/suffix discovery. Changes require administrator review.
CODE_FILES = (
    'agent_task_platform/__init__.py',
    'agent_task_platform/budget/__init__.py',
    'agent_task_platform/budget/pricing.py',
    'agent_task_platform/budget/service.py',
    'agent_task_platform/clock.py',
    'agent_task_platform/domain/__init__.py',
    'agent_task_platform/domain/errors.py',
    'agent_task_platform/domain/state.py',
    'agent_task_platform/domain/types.py',
    'agent_task_platform/investigation/__init__.py',
    'agent_task_platform/investigation/case_bundle.py',
    'agent_task_platform/investigation/context.py',
    'agent_task_platform/investigation/context_repository.py',
    'agent_task_platform/investigation/contracts.py',
    'agent_task_platform/investigation/execution_contracts.py',
    'agent_task_platform/investigation/execution_repository.py',
    'agent_task_platform/investigation/execution_state.py',
    'agent_task_platform/investigation/query.py',
    'agent_task_platform/investigation/report_builder.py',
    'agent_task_platform/investigation/report_contracts.py',
    'agent_task_platform/investigation/report_repository.py',
    'agent_task_platform/investigation/report_sources.py',
    'agent_task_platform/investigation/report_validator.py',
    'agent_task_platform/investigation/repository.py',
    'agent_task_platform/investigation/state.py',
    'agent_task_platform/isolation/__init__.py',
    'agent_task_platform/isolation/adapter.py',
    'agent_task_platform/isolation/agent.py',
    'agent_task_platform/isolation/broker.py',
    'agent_task_platform/isolation/cgroup.py',
    'agent_task_platform/isolation/client.py',
    'agent_task_platform/isolation/layout.py',
    'agent_task_platform/isolation/protocol.py',
    'agent_task_platform/isolation/session.py',
    'agent_task_platform/models/__init__.py',
    'agent_task_platform/models/contracts.py',
    'agent_task_platform/models/gateway.py',
    'agent_task_platform/models/scripted.py',
    'agent_task_platform/persistence/__init__.py',
    'agent_task_platform/persistence/commands.py',
    'agent_task_platform/persistence/database.py',
    'agent_task_platform/persistence/migrations/001_control.sql',
    'agent_task_platform/persistence/migrations/002_runtime.sql',
    'agent_task_platform/persistence/migrations/003_runtime_loop.sql',
    'agent_task_platform/persistence/migrations/004_tools_evidence.sql',
    'agent_task_platform/persistence/migrations/005_investigation.sql',
    'agent_task_platform/persistence/migrations/006_evidence_context.sql',
    'agent_task_platform/persistence/migrations/007_investigation_execution.sql',
    'agent_task_platform/persistence/migrations/008_final_report_gate.sql',
    'agent_task_platform/persistence/repositories.py',
    'agent_task_platform/persistence/writer.py',
    'agent_task_platform/runtime/__init__.py',
    'agent_task_platform/runtime/checkpoints.py',
    'agent_task_platform/runtime/context.py',
    'agent_task_platform/runtime/decisions.py',
    'agent_task_platform/runtime/engine.py',
    'agent_task_platform/runtime/investigation_checkpoints.py',
    'agent_task_platform/runtime/io.py',
    'agent_task_platform/runtime/repository.py',
    'agent_task_platform/runtime/storage.py',
    'agent_task_platform/runtime/tool_checkpoints.py',
    'agent_task_platform/tools/__init__.py',
    'agent_task_platform/tools/context.py',
    'agent_task_platform/tools/contracts.py',
    'agent_task_platform/tools/observations.py',
    'agent_task_platform/tools/process_identity.py',
    'agent_task_platform/tools/repository.py',
    'agent_task_platform/tools/runner.py',
    'agent_task_platform/tools/service.py',
    'agent_task_platform/tools/snapshots.py',
    'agent_task_platform/tools/state.py',
    'agent_task_platform/tools/supervisor.py',
    'agent_task_platform/tools/worker.py',
)
PUBLIC_FILES = (
    'config/config_01.json',
    'config/config_02.json',
    'observations/run_01.json',
    'observations/run_02.json',
    'observations/run_03.json',
    'observations/run_04.json',
    'release/case.json',
    'release/semantics.md',
)
ADMIN_FILES = ('verify_isolation_host.py', 'isolation_control_probe.py')

# Content pins belong to this reviewed bootstrap, never to the source tree.
PINNED_SHA256 = {
    'agent_task_platform/__init__.py': '9132a464215b53a323891be5c97364fa60e7f7c939424eaa64c677b39767c4bd',
    'agent_task_platform/budget/__init__.py': '8567903b3a7344b4a5b5c1a9c28775f2e5e1ed5a05ebdbd8a58f20baca018dfd',
    'agent_task_platform/budget/pricing.py': 'bd513f4b7286f49e46f5a3ee1b93c8c9eb4adf951fee643cc0ae902ffea74ae2',
    'agent_task_platform/budget/service.py': 'a5700dc0f768ee81b349b2af59f8d722ea0e62a4edcd6c108e761604f8f8c341',
    'agent_task_platform/clock.py': '8b11eb35b898e7de9ff0417f4e55cd367e11770de916bb45fe029cac89def41a',
    'agent_task_platform/domain/__init__.py': '9b4c97b77da1bb95e3a0f23bffdee2f166dd5585bb793b99744f82fe1bf7f76e',
    'agent_task_platform/domain/errors.py': '1cbfa5a43572d105bc57c0905ade41fcd6763eb6ade15a357c93b0e7443a6f19',
    'agent_task_platform/domain/state.py': '71d6d7442804242ab9a19b8c5230e342c3950eeae549770c9c2b718f69f60abe',
    'agent_task_platform/domain/types.py': '1e146db79bd2562c0527a5b5ab2fab2b2a8a5b9d24062ee263535e49991d944a',
    'agent_task_platform/investigation/__init__.py': '86029c8151d523f84e07cd45d5e87afdfdeb8cb8cbdeca90c86f0a91d958610c',
    'agent_task_platform/investigation/case_bundle.py': '1bab7f1e794b80ce4148f91563eb7069bd439bc0ec257fb80002436ed8ebec33',
    'agent_task_platform/investigation/context.py': '1599d142f53725cc1c78ee1c35baa1cc50fbe3a999e28a27991891f75ca8198f',
    'agent_task_platform/investigation/context_repository.py': '589e15ef7cce705200ac245fd75b5b9765755087d30d28350f4b16776244bada',
    'agent_task_platform/investigation/contracts.py': '0cbd34dd5fd833ddb0d19a9920b8a00dbf34758be3a842386b738ed49645143e',
    'agent_task_platform/investigation/execution_contracts.py': '90e70830edbdd82167c85bab9f9dab73ce93f9067fccbffa62efaab1c65b3146',
    'agent_task_platform/investigation/execution_repository.py': 'bcd82d0a6ee4e783336137f6198da0159fad26afced964c0a713977ec8d0f92b',
    'agent_task_platform/investigation/execution_state.py': 'd3ba31b42364c737aa730c1abd02a3ef0092e0d29110352cc806e9a9f0dfed90',
    'agent_task_platform/investigation/query.py': 'd4608c4658bc796775278389804f4e4deced496223fbb75bd035b7383b80f08f',
    'agent_task_platform/investigation/report_builder.py': '8ba428f9a70e88f6e4f62f3a1ff135b386f7e91789e5b50151b6b848fa67a8b8',
    'agent_task_platform/investigation/report_contracts.py': 'e3372560bd5b8790fa9a5016e9331fbd77461b761681698df3a15c06f1959c28',
    'agent_task_platform/investigation/report_repository.py': 'c3deba13b8a5b059e80d3312e64933dcc36b4c8ea095b446afc781c6ef05c155',
    'agent_task_platform/investigation/report_sources.py': '02662fd4f2e9d0e50ae499e215b24f09e457d8aad1e07658ee377dbf19284675',
    'agent_task_platform/investigation/report_validator.py': 'b71840cea6f4a3a653c7f8981c0a1fa87efecd0b48685fe9a123af78944135f7',
    'agent_task_platform/investigation/repository.py': '173a1ee4438f1e87b05ecf21b8bd4aaf2a3618cdd4f42c0cee30e712a19e4d3d',
    'agent_task_platform/investigation/state.py': 'd3a119e918c93e75f85c2564d68f4aba3d92cffadb46d04dbff04954c71f3c49',
    'agent_task_platform/isolation/__init__.py': '0595a50c09ab56bf6e08917b1a8338a5bd49e703a5dbfe3880961c6b64273019',
    'agent_task_platform/isolation/adapter.py': 'cf9f6655867e40bea86f700654ef3e40e8571472452ebc827d5187cb435f6f3d',
    'agent_task_platform/isolation/agent.py': '303a5d75a875542e7b82f308a2fa3980ae0856e7e53db779bfc79bb800c0a476',
    'agent_task_platform/isolation/broker.py': '6d717b3af37588713657e47d98080ead0b5b7c90430836e832e2df72909429fe',
    'agent_task_platform/isolation/cgroup.py': '05321fb6a1695d8a67a6a61507a8e436ec806f1d3d50d9b2484f6de8a866df2e',
    'agent_task_platform/isolation/client.py': '732416b36ba598bd537c3b9a92b5dbb11cef9e7cfc374c1ed5fca2cc07720277',
    'agent_task_platform/isolation/layout.py': '88bd8039d2860a6022013f25f2671798ed920eba8509e24fc8cb259396a05b41',
    'agent_task_platform/isolation/protocol.py': '1e8ae08eea900caa117d4f08419f21ceb4762a68ad59e1dc98ae2be6e306d27b',
    'agent_task_platform/isolation/session.py': '8fbe73073180a9fe0201de00b78c155160426be859afaeaefd287c191b052821',
    'agent_task_platform/models/__init__.py': 'a6c03a2e6d8105978c49d30150d5ac683d586756044500fdf3523bb3e7bfa6f9',
    'agent_task_platform/models/contracts.py': 'a7ab66d15a5d4626c9fc35340c4f2b6c4627502cc0fa555d8c34d2f24c12074d',
    'agent_task_platform/models/gateway.py': 'f24bf80e9adb4442de35b73065eb52775ed1a78e7535493c7b16c69c332b5877',
    'agent_task_platform/models/scripted.py': '5bef38ae6d8b3a0002d947c737238a43a9f4fc7d79242394c2d36901b0b16f49',
    'agent_task_platform/persistence/__init__.py': '8d62b8cce0fe2792464de43cb1d608eb742d75defe3000e3887e11f3e9ae03f6',
    'agent_task_platform/persistence/commands.py': '44fa918342955395dac5d1bf29cc4886b902ed03eb527d5ce21a789eaad04288',
    'agent_task_platform/persistence/database.py': 'eda16cfd7839aad673d71465b9ab227f4a426585f9f450181dd830ee2e831cff',
    'agent_task_platform/persistence/migrations/001_control.sql': '9b97bb592ee9a359360e39abd561e0e20254b10bc3e8eb7f689383215b364143',
    'agent_task_platform/persistence/migrations/002_runtime.sql': '459692137d875ed488ec9afe3a2a439979c908187443012e87c25cae09fe08af',
    'agent_task_platform/persistence/migrations/003_runtime_loop.sql': '1fda17201c4170682a9b8f5c5c9a6eb2b23e78d7fdfeaa9db4f9c64dd4e1ccfe',
    'agent_task_platform/persistence/migrations/004_tools_evidence.sql': '32a21f6fbb12dec7654f3ff9dd399bd71e67cd5cf6c4a3013cf49fab7b772e86',
    'agent_task_platform/persistence/migrations/005_investigation.sql': '9a72c18852f5fd3c0f341deeae4fdbfca981656032c2f13dca84d0bceedafe51',
    'agent_task_platform/persistence/migrations/006_evidence_context.sql': 'a50b31de8edb30f4843b780d33ea83b491f4245c74ed417c25e47b58a23ae85a',
    'agent_task_platform/persistence/migrations/007_investigation_execution.sql': '4e358e77579888df5918eb02f2b032c675c36701d342ae4dfa4727086e4432d8',
    'agent_task_platform/persistence/migrations/008_final_report_gate.sql': 'c2675fac632cd9b1e94d40c84ad6ada24bb283c83735d3650e5f8d580502afa8',
    'agent_task_platform/persistence/repositories.py': 'b70ca26f7131d8421545ed5b6a5e251bd38770dea3bfd5dcbde0cfa5ffe64c3b',
    'agent_task_platform/persistence/writer.py': 'a99855024b16925af7049b73c432636b44c75d138e6976ae6dc03c281b28c7a1',
    'agent_task_platform/runtime/__init__.py': 'c02edc71dfe19759425a5dccdb7cda559678209a8479001c56085fa8d920a2dd',
    'agent_task_platform/runtime/checkpoints.py': '3c61e8729a7246109890811d046173ab6f3d548b898bda722193ff3e64af0d52',
    'agent_task_platform/runtime/context.py': '2dcad648f80c704c26a6d4eb113b4a7e740ff93122dc6f7de9a9bfdd1ff0e0d8',
    'agent_task_platform/runtime/decisions.py': '28666f0a54aa4d6619d8a8d9377f1ef3e8df8ce7fa2f5386f66d901a4b198b5c',
    'agent_task_platform/runtime/engine.py': 'c7c861b29e070d041e0e26e420be7a599656e50845227c49f8158576ffb28c75',
    'agent_task_platform/runtime/investigation_checkpoints.py': '7b3bf81740e7707ad2ec7d603b942d1575c7eb08949c0a04258116a464dbb2ab',
    'agent_task_platform/runtime/io.py': '150b907cfc69e153adcc29b08c458b9551123ffdf00e5f6240e5c5bb521e451f',
    'agent_task_platform/runtime/repository.py': 'b0327144b3f98a915ed029a736cf9fd0fe2abefc8ac456e21ac959a3c8bc2970',
    'agent_task_platform/runtime/storage.py': '4da82f4551919c4b17cca79bb897d593b54fa021cadaa55515317c57d5cf5854',
    'agent_task_platform/runtime/tool_checkpoints.py': '956a413921e899edb4dee848c5022d395d1926d6f4aac24adc2fe6b624c14744',
    'agent_task_platform/tools/__init__.py': '7593efd1c155d1af523108702941fc720fc5cd4378d7becdbe10ea26c3282fa3',
    'agent_task_platform/tools/context.py': '1489baac3350de14522dbcd5dbdb5a0797175d70f30770059ef46d0d90a8336a',
    'agent_task_platform/tools/contracts.py': 'abd490513877caf1f294bb77b1f299cfd6e0e69577e823e03553a95adec2ce9b',
    'agent_task_platform/tools/observations.py': '700b2b0d410f6bc9a549bab019bc2a0eb8d716d52b4119ff5307396104d97c9f',
    'agent_task_platform/tools/process_identity.py': '683663dac82878dc97b989880de549cfd6694bd4c1b0923eb601957fa9e8658b',
    'agent_task_platform/tools/repository.py': 'cf681cfdcf52d1e38a3ca14fe53d82f53e2374eb2776d4984b09d9988c59fadb',
    'agent_task_platform/tools/runner.py': 'ee54e1bc99925be14598722a224a877cc57bb125891c9b5c08d6bb89b792160a',
    'agent_task_platform/tools/service.py': '8f8499b5af6a5a2de123e922a463d0f3e5c2a1b092896fc38e8bae68ad09f1eb',
    'agent_task_platform/tools/snapshots.py': '3c34dd37ff8290d356340459ce25b1678360ea2cc984f5dcd66764167a3d4179',
    'agent_task_platform/tools/state.py': '750ab22d3ea7bea66af381922958dee730bd2f4bae4dc4de263fc3f64058796c',
    'agent_task_platform/tools/supervisor.py': 'aa4c13b7ce9b29e80c2be5c39f873400da93c6496d31da62a99a244bfc0bc251',
    'agent_task_platform/tools/worker.py': '6976b39839b19bcdd97edd50db0c95942d17a0989328413d9563f01a4a25fefe',
    'agent_task_platform/isolation/gate.py': 'e98b31d8a3e3451f3522b1aae0552661bde5e55b8a94eae06d366e4e16064f6f',
    'agent_task_platform/isolation/scorer.py': '8f14ac2313b7ae87e31f4cd8b425f5f3b21c2aa0edbc3b9c0a55bda6a099d9a0',
    'scripts/verify_isolation_host.py': '43b7a7a1d93c6f35d37a5ec5ce55228136f8f60a54d05ec3a0548d0ec9896f15',
    'scripts/isolation_control_probe.py': '4434d739ff3db08050ecdb24f7ed0f84296dba55feee2755142b58da74337904',
}

# Only these freshly copied root-owned modules run during deployment validation.
VERIFY = """
import json, os, sys
sys.path.insert(0, '/opt/atp/code')
from agent_task_platform.isolation import layout
from agent_task_platform.investigation.case_bundle import CaseBundle
bundle = CaseBundle.load(layout.PUBLIC)
if set(bundle.snapshot_files) != set(json.loads(sys.argv[1])):
    raise SystemExit('public allowlist mismatch')
manifest = {str(p): layout.metadata(p, digest=True) for p in layout.immutable_paths()}
fd = os.open(layout.MANIFEST, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o400)
with os.fdopen(fd, 'w') as stream:
    json.dump(manifest, stream, sort_keys=True, separators=(',', ':'))
    stream.flush()
    os.fsync(stream.fileno())
digest = layout.validate(_installation=True)
result = layout.probes()
print(json.dumps(dict(deployment_digest=digest, probes=result), sort_keys=True))
"""
ENTRY = """import sys
sys.path.insert(0, '/opt/atp/code')
from agent_task_platform.isolation.broker import main
main()
"""


def trusted(path, *, directory=False):
    s = path.lstat()
    kind = stat.S_ISDIR if directory else stat.S_ISREG
    if (not kind(s.st_mode) or s.st_uid != 0 or s.st_mode & 0o022 or
        not directory and s.st_nlink != 1 or
        any('posix_acl' in a for a in os.listxattr(path, follow_symlinks=False))):
        raise RuntimeError('untrusted bootstrap path: ' + str(path))


def preflight():
    if os.getuid() != 0 or os.geteuid() != 0:
        raise RuntimeError('administrator root required')
    if not sys.flags.isolated or not sys.dont_write_bytecode:
        raise RuntimeError('use /usr/bin/python3 -I -B with the reviewed root-owned installer')
    if Path(__file__) != INSTALLER:
        raise RuntimeError('never execute the workspace installer as root; use ' + str(INSTALLER))
    trusted(INSTALLER)
    for path in INSTALLER.parents:
        trusted(path, directory=True)
    for target in (BASE, STATE_ROOT, RUN_ROOT):
        for path in target.parents:
            trusted(path, directory=True)
        # lexists also rejects dangling symlinks. No deletion, overwrite or resume.
        if os.path.lexists(target):
            raise RuntimeError('fresh deployment required; preserve and inspect existing ' + str(target))


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def directory(path, uid=0, gid=0, mode=0o755):
    path.mkdir(mode=mode)
    os.chown(path, uid, gid)
    os.chmod(path, mode)
    sync_directory(path)
    sync_directory(path.parent)


def write_file(target, data, gid=0, mode=0o444, *, uid=0):
    fd = os.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'wb') as stream:
        os.fchown(stream.fileno(), uid, gid)
        stream.write(data)
        stream.flush()
        os.fchmod(stream.fileno(), mode)
        os.fsync(stream.fileno())
    sync_directory(target.parent)


def source_bytes(relative):
    """Read data via pinned directory FDs; reject symlinks in every component."""
    path = SOURCE / relative
    if not relative.parts or relative.is_absolute() or any(p in ('.', '..') for p in relative.parts):
        raise RuntimeError('invalid allowlist path')
    fd = os.open('/', os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in path.parts[1:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        file_fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
        with os.fdopen(file_fd, 'rb') as stream:
            before = os.fstat(stream.fileno())
            if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or before.st_size > 16 * 1024 * 1024:
                raise RuntimeError('source must be a bounded regular single-link file')
            data = stream.read(16 * 1024 * 1024 + 1)
            after = os.fstat(stream.fileno())
            if (len(data) != before.st_size or
                (before.st_size, before.st_mtime_ns, before.st_ctime_ns) !=
                (after.st_size, after.st_mtime_ns, after.st_ctime_ns)):
                raise RuntimeError('source changed during copy')
            return data
    finally:
        os.close(fd)


def copy(relative, target, gid=0, mode=0o444):
    data = source_bytes(Path(relative))
    if Path(relative).suffix in ('.py', '.sql'):
        if hashlib.sha256(data).hexdigest() != PINNED_SHA256.get(relative):
            raise RuntimeError('deployment code differs from reviewed bootstrap: ' + relative)
    # Deployment destinations are all under newly created root-owned BASE.
    for parent in reversed(target.parents):
        if BASE in parent.parents and not parent.exists():
            directory(parent, mode=0o555)
    write_file(target, data, gid, mode)


def install_state(phase, **details):
    temp = BASE / '.install-state.tmp'
    write_file(temp, json.dumps(dict(version='atp-install-v1', phase=phase, **details), sort_keys=True).encode(), mode=0o400)
    os.replace(temp, STATE)
    sync_directory(BASE)


def populate():
    # No project import in this process, including before the initial copy.
    directory(STATE_ROOT)
    # Keep Control out until all root writes into its directory are complete.
    directory(STATE_ROOT / 'control', mode=0o700)
    directory(STATE_ROOT / 'broker', mode=0o700)
    directory(RUN_ROOT, 0, 989, 0o750)
    directory(CODE, mode=0o555)
    directory(PUBLIC, mode=0o555)
    directory(PRIVATE, gid=987, mode=0o750)
    directory(BASE / 'broker', mode=0o700)
    directory(BASE / 'admin', mode=0o700)
    for name in CODE_FILES:
        copy(name, CODE / name)
    for name in PUBLIC_FILES:
        copy('tests/fixtures/investigation/case_001/public/' + name, PUBLIC / name)
    copy('tests/fixtures/investigation/case_001/private/answer.json', PRIVATE / 'answer.json', 987, 0o440)
    copy('agent_task_platform/isolation/scorer.py', PRIVATE / 'score.py', 987, 0o440)
    copy('agent_task_platform/isolation/gate.py', BASE / 'broker/gate.py', mode=0o400)
    for name in ADMIN_FILES:
        copy('scripts/' + name, BASE / 'admin' / name, mode=0o400)
    write_file(BASE / 'broker/entry.py', ENTRY.encode(), mode=0o400)
    write_file(STATE_ROOT / 'control/tasks.db', b'', 989, 0o600, uid=997)
    os.chown(STATE_ROOT / 'control', 997, 989)
    sync_directory(STATE_ROOT / 'control')


def main():
    preflight()
    os.umask(0o077)
    # Existence without a ready marker is also an incomplete deployment.
    # Never remove any roots on failure; interrupted installs need manual review.
    directory(BASE, mode=0o700)
    stage = 'copying'
    try:
        install_state('copying')
        populate()
        os.chmod(BASE, 0o755)
        stage = 'validating'
        install_state('validating')
        result = subprocess.run(['/usr/bin/python3', '-I', '-B', '-c', VERIFY, json.dumps(PUBLIC_FILES)],
            cwd='/', env={'LANG': 'C.UTF-8'}, capture_output=True, timeout=120, check=True, text=True)
        sync_directory(BASE)
        stage = 'committing'
        install_state('ready')
    except BaseException as exc:
        # Also invalidate the manifest's BASE mode if a failure occurs during
        # ready publication. Do not copy raw child diagnostics/private data.
        try:
            os.chmod(BASE, 0o700)
            sync_directory(BASE)
        except BaseException:
            pass
        try:
            install_state('failed', stage=stage, error=type(exc).__name__)
        except BaseException:
            pass
        raise SystemExit('installation incomplete; preserve all three roots; inspect install-state.json and follow docs/PHASE5_ISOLATION.md recovery') from None
    print(result.stdout.strip())


if __name__ == '__main__':
    main()
