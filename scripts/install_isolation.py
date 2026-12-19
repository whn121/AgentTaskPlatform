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
    'agent_task_platform/diagnostics/__init__.py',
    'agent_task_platform/diagnostics/collect.py',
    'agent_task_platform/diagnostics/config.py',
    'agent_task_platform/diagnostics/records.py',
    'agent_task_platform/diagnostics/report.py',
    'agent_task_platform/diagnostics/report_numbers.py',
    'agent_task_platform/diagnostics/scope.py',
    'agent_task_platform/domain/__init__.py',
    'agent_task_platform/domain/errors.py',
    'agent_task_platform/domain/state.py',
    'agent_task_platform/domain/types.py',
    'agent_task_platform/evaluation/__init__.py',
    'agent_task_platform/evaluation/cases.py',
    'agent_task_platform/evaluation/comparison.py',
    'agent_task_platform/evaluation/heldout.py',
    'agent_task_platform/evaluation/local_check.py',
    'agent_task_platform/evaluation/local_model.py',
    'agent_task_platform/evaluation/reference.py',
    'agent_task_platform/evaluation/run.py',
    'agent_task_platform/evaluation/scoring.py',
    'agent_task_platform/evaluation/simulation.py',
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
    'agent_task_platform/models/decision_schema.py',
    'agent_task_platform/models/gateway.py',
    'agent_task_platform/models/http.py',
    'agent_task_platform/models/openai.py',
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
    'agent_task_platform/product/__init__.py',
    'agent_task_platform/product/__main__.py',
    'agent_task_platform/product/api.py',
    'agent_task_platform/product/bootstrap.py',
    'agent_task_platform/product/config.py',
    'agent_task_platform/product/host.py',
    'agent_task_platform/product/maintenance.py',
    'agent_task_platform/product/server.py',
    'agent_task_platform/runtime/__init__.py',
    'agent_task_platform/runtime/checkpoints.py',
    'agent_task_platform/runtime/context.py',
    'agent_task_platform/runtime/decisions.py',
    'agent_task_platform/runtime/diagnostic_checkpoints.py',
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

# Frozen candidate content pins; never recomputed from SOURCE at install time.
# Independent administrator review/copy to the trusted INSTALLER is required.
# These digests assert byte identity, not administrator approval or code safety.
PINNED_SHA256 = {
    'agent_task_platform/__init__.py': '9132a464215b53a323891be5c97364fa60e7f7c939424eaa64c677b39767c4bd',
    'agent_task_platform/budget/__init__.py': '8567903b3a7344b4a5b5c1a9c28775f2e5e1ed5a05ebdbd8a58f20baca018dfd',
    'agent_task_platform/budget/pricing.py': '177d55cfb61336b30529a75baff915007d54a69588d1cac8bf24714192493670',
    'agent_task_platform/budget/service.py': 'fb7652e693a83ceaf793983daeada5f703e7ba33254be8a693f33a16c8f58ffa',
    'agent_task_platform/clock.py': '8b11eb35b898e7de9ff0417f4e55cd367e11770de916bb45fe029cac89def41a',
    'agent_task_platform/diagnostics/__init__.py': '351352c353e28710d1bc17fdd89d20c46247078b23c388b8afa211d4f9873a64',
    'agent_task_platform/diagnostics/collect.py': 'ae170063f5224b56446ef21baee5e83265065f7685e75cbc86ea17feaa1c97e5',
    'agent_task_platform/diagnostics/config.py': 'd924054b6595dc86fafac690328a228eec419345a811f6d919d7dcd43e0f0293',
    'agent_task_platform/diagnostics/records.py': 'f55df8bbbd9a51814248cf53ba8a2f0fb99700b0478a5bcd83c3d4690fa1afba',
    'agent_task_platform/diagnostics/report.py': '9ab19025dcbddbcb7d9f7d2fd7d89e77488f6ec2ba6130ad25efe7d7c61697a8',
    'agent_task_platform/diagnostics/report_numbers.py': '8793a392414383cd8b11490ca685bf0ab9bace8d76959e3a3ce4af13f25683f6',
    'agent_task_platform/diagnostics/scope.py': 'ac32bb900ddbb0ef8f43e3d94598aecb3aa3d6a8c34cb13751836f8740d18457',
    'agent_task_platform/domain/__init__.py': '9b4c97b77da1bb95e3a0f23bffdee2f166dd5585bb793b99744f82fe1bf7f76e',
    'agent_task_platform/domain/errors.py': '1cbfa5a43572d105bc57c0905ade41fcd6763eb6ade15a357c93b0e7443a6f19',
    'agent_task_platform/domain/state.py': '71d6d7442804242ab9a19b8c5230e342c3950eeae549770c9c2b718f69f60abe',
    'agent_task_platform/domain/types.py': 'b6cf56b34003508c843d16abed70e1194f45fe4dfb270dcb940e3ffcc9b68c48',
    'agent_task_platform/evaluation/__init__.py': '1df2d89cc79c4c2377fe488f3885c7989a111a73ffca41c49d847fab75563486',
    'agent_task_platform/evaluation/cases.py': 'e6099579cc117ac75e7c4e37b4163ecdded6b442b59ea7438e452216f89a3f2a',
    'agent_task_platform/evaluation/comparison.py': 'a9a67ba959b042c803295d99ebc8465af5f58c3f4d821eb34bf9d364ca10bd1f',
    'agent_task_platform/evaluation/heldout.py': 'fce39ef7744f2afa17c3ad18be5379fde7793a42a69f74c9929b92184489e6c8',
    'agent_task_platform/evaluation/local_check.py': '4271d32b37a612cef8cc3c1f24e3523711cf8fa3145d149df521f74628ada66c',
    'agent_task_platform/evaluation/local_model.py': '6902c629ae49b88e5586d0d981a58c1a50ef6f687a4166e286f55409df1a58e0',
    'agent_task_platform/evaluation/reference.py': '5c2c336da2889fdf5c77607a989de97cb5b70acf5dacadd143ecb9679a29bd7c',
    'agent_task_platform/evaluation/run.py': '7ead8f9a605703f2d7019a72a76f1bf133026ac7f3d7e107ef26d19f98892cd1',
    'agent_task_platform/evaluation/scoring.py': 'a0b51b151f9dcc74ced17322de54825161d77eeaef9ed855676d7792c92b5e41',
    'agent_task_platform/evaluation/simulation.py': '41cfda20e9c942b1bea9997540d643d35650ae5acda18d0f4f63a715e0a6f0ca',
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
    'agent_task_platform/isolation/session.py': '868706eef024cca8ba1636e094494a8fc7c6c9a67b746dfe302d76f6275e0eca',
    'agent_task_platform/models/__init__.py': 'a6c03a2e6d8105978c49d30150d5ac683d586756044500fdf3523bb3e7bfa6f9',
    'agent_task_platform/models/contracts.py': '8ea0dcabca5541bea6e4c5746bee6fa96910317d92fe9e7595db6dadb3c29b59',
    'agent_task_platform/models/decision_schema.py': '986de56e9d7cd569f7f7b09d9c57aa5a636e13aa7b92e1b06215454d1b905478',
    'agent_task_platform/models/gateway.py': '6ef64f9a1f668c2c41f76f64a0cf02e11226345f0c8ac724e12e783ebaef35f6',
    'agent_task_platform/models/http.py': '70787734ccb500d1ead40dc146c9467a259cbf48a68676c07a59fceb9767c9c2',
    'agent_task_platform/models/openai.py': '9cdeaeb3a727bcc7b7df4442281d6adac1aa49be2b9a94944f6106120849a7ec',
    'agent_task_platform/models/scripted.py': '5bef38ae6d8b3a0002d947c737238a43a9f4fc7d79242394c2d36901b0b16f49',
    'agent_task_platform/persistence/__init__.py': '8d62b8cce0fe2792464de43cb1d608eb742d75defe3000e3887e11f3e9ae03f6',
    'agent_task_platform/persistence/commands.py': '44fa918342955395dac5d1bf29cc4886b902ed03eb527d5ce21a789eaad04288',
    'agent_task_platform/persistence/database.py': '85be7e7abc13b3646e5fd5aa5fcbcc9ec6b1c850261275a27254630f4737dfd4',
    'agent_task_platform/persistence/migrations/001_control.sql': '9b97bb592ee9a359360e39abd561e0e20254b10bc3e8eb7f689383215b364143',
    'agent_task_platform/persistence/migrations/002_runtime.sql': '459692137d875ed488ec9afe3a2a439979c908187443012e87c25cae09fe08af',
    'agent_task_platform/persistence/migrations/003_runtime_loop.sql': '1fda17201c4170682a9b8f5c5c9a6eb2b23e78d7fdfeaa9db4f9c64dd4e1ccfe',
    'agent_task_platform/persistence/migrations/004_tools_evidence.sql': '32a21f6fbb12dec7654f3ff9dd399bd71e67cd5cf6c4a3013cf49fab7b772e86',
    'agent_task_platform/persistence/migrations/005_investigation.sql': '9a72c18852f5fd3c0f341deeae4fdbfca981656032c2f13dca84d0bceedafe51',
    'agent_task_platform/persistence/migrations/006_evidence_context.sql': 'a50b31de8edb30f4843b780d33ea83b491f4245c74ed417c25e47b58a23ae85a',
    'agent_task_platform/persistence/migrations/007_investigation_execution.sql': '4e358e77579888df5918eb02f2b032c675c36701d342ae4dfa4727086e4432d8',
    'agent_task_platform/persistence/migrations/008_final_report_gate.sql': 'c2675fac632cd9b1e94d40c84ad6ada24bb283c83735d3650e5f8d580502afa8',
    'agent_task_platform/persistence/repositories.py': '1eb7745787a437680df2e67f81ec6f69b3ca44a3cd45db1dc9819bcfd5edfd69',
    'agent_task_platform/persistence/writer.py': 'f8ef24d0b3c757a20253b9ae84d35307d48d5f312c2fd015582e7226223943f7',
    'agent_task_platform/product/__init__.py': '642dad1c4ff5645a43a1f2f2f1786139b199ecc397e91f5e1bc0f10b2d1cdca8',
    'agent_task_platform/product/__main__.py': 'b5a61b469d11e235944a1142cfc5b50303bb7a5748f1be7387d052a906431ac7',
    'agent_task_platform/product/api.py': '90c078187b2c92db7982d284d22c52a0e37a678e09e4a96a946004f300dd22b5',
    'agent_task_platform/product/bootstrap.py': 'f15f2fc8bc2ddae8de2ec7468d5c16ce0d1b12891177e7aef9369d0f4dba9f7b',
    'agent_task_platform/product/config.py': '8d7b81781e727a5f37c5f92584a82ed8599a023d7c07687cc487802c0d30c5c6',
    'agent_task_platform/product/host.py': '64f8a132da82b8131e577c2f889a2167c6ae77a3495129f9adcf77e39b376b01',
    'agent_task_platform/product/maintenance.py': '9b3acda04ac5c5543a3a8849d87c96e1e973803829df6049e49550dfc9069e61',
    'agent_task_platform/product/server.py': 'dcc0e394bf228f32005aa19d79a9475c29dd788acb4ed420add522a970f2a9a0',
    'agent_task_platform/runtime/__init__.py': 'c02edc71dfe19759425a5dccdb7cda559678209a8479001c56085fa8d920a2dd',
    'agent_task_platform/runtime/checkpoints.py': '3c61e8729a7246109890811d046173ab6f3d548b898bda722193ff3e64af0d52',
    'agent_task_platform/runtime/context.py': '373a52b08b32d6d97114d49a830904beac1823e4139112e4213820cc814989d5',
    'agent_task_platform/runtime/decisions.py': '76491d0592f2557474cb6901ae0a13913e2c323882f81bceb68b27bc1c111561',
    'agent_task_platform/runtime/diagnostic_checkpoints.py': '5a71cbe539599b7157ae2646598f8e7f5c645b0a3e9bcbe1b0f19d992db333f9',
    'agent_task_platform/runtime/engine.py': '95a56b73f66d05a9a782b0cc04cef860654e7e9925f9af94d10a0e38f1fe14e3',
    'agent_task_platform/runtime/investigation_checkpoints.py': '7b3bf81740e7707ad2ec7d603b942d1575c7eb08949c0a04258116a464dbb2ab',
    'agent_task_platform/runtime/io.py': '5908f45b7dbd7df4c04a58e6a7aa53e44f6bb570d10175825cf1a43b090d9ee9',
    'agent_task_platform/runtime/repository.py': '894cd6e0c1e803bfeed5f68a9ec439f6b37abb51c54f6595e741af9f1fdc292d',
    'agent_task_platform/runtime/storage.py': '9cd8efae78b2e5649ffd5ac275c1e1792171e750fe19e483b92455a5e26c8266',
    'agent_task_platform/runtime/tool_checkpoints.py': '328f5454ce62085224e3f7c03a968c5ed41fcb8282c6214e9fe17944316663fc',
    'agent_task_platform/tools/__init__.py': '7593efd1c155d1af523108702941fc720fc5cd4378d7becdbe10ea26c3282fa3',
    'agent_task_platform/tools/context.py': 'b3935ff722ec75f717118ec5b8e613ef2e5ecc261cd4fad6b2f31b0ee51a8167',
    'agent_task_platform/tools/contracts.py': '66535e0587a53a332dfe46a31bec8561e1e03cfc4d40b540e48691ebd6fe83e1',
    'agent_task_platform/tools/observations.py': '3036724f0ff52cc3345fb52384c3bce59cc53cbe5f99f041a5b7b68fd7ace4a1',
    'agent_task_platform/tools/process_identity.py': '683663dac82878dc97b989880de549cfd6694bd4c1b0923eb601957fa9e8658b',
    'agent_task_platform/tools/repository.py': 'c2b201f011012e08a4a29cf6ec4120a0de08fe187669450f376c4b9c1b52d59b',
    'agent_task_platform/tools/runner.py': 'e08ea3edccf1901c7e9d1c2983de90ea7b67baec0d19fe58b6b5ed31d3743065',
    'agent_task_platform/tools/service.py': 'e4e347cf0e2b0ef6dc6de80d129339715dc5039a2cbe0f1dc73b459435aeae82',
    'agent_task_platform/tools/snapshots.py': 'c47006cd182dfb0101ed1cad973bbb3a71d77e16b148339bd1ec1c09e8890e79',
    'agent_task_platform/tools/state.py': 'b03d6bc89d587834c8d83d74db2d7ba1a786d79b5d5aa30704ed935ba111c8e1',
    'agent_task_platform/tools/supervisor.py': '5eac528461288e37eb33c8c295690a28c58f05b8ba9b05c7cb3dfdcb75513372',
    'agent_task_platform/tools/worker.py': '6976b39839b19bcdd97edd50db0c95942d17a0989328413d9563f01a4a25fefe',
    'agent_task_platform/isolation/gate.py': 'e98b31d8a3e3451f3522b1aae0552661bde5e55b8a94eae06d366e4e16064f6f',
    'agent_task_platform/isolation/scorer.py': '8f14ac2313b7ae87e31f4cd8b425f5f3b21c2aa0edbc3b9c0a55bda6a099d9a0',
    'scripts/verify_isolation_host.py': '43b7a7a1d93c6f35d37a5ec5ce55228136f8f60a54d05ec3a0548d0ec9896f15',
    'scripts/isolation_control_probe.py': 'c35b63d06423ce112574f5c572ea4f6ceef36ed24ba60fead9048c3b97d9ac7b',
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
