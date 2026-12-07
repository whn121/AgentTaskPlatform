"""Nonprivileged gate fault injection; these do not prove kernel isolation."""
from contextlib import ExitStack
import ctypes
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from agent_task_platform.isolation import broker, gate
from agent_task_platform.isolation.protocol import IsolationError

KEY = 'a' * 64
GROUP = Path('/sys/fs/cgroup/atp-isolated') / KEY


def kernel_status(uid=995, gid=988, **changes):
    fields = dict(Uid=' '.join([str(uid)] * 4), Gid=' '.join([str(gid)] * 4),
                  Groups='', NoNewPrivs='1', CapEff='0', CapPrm='0', CapInh='0', CapBnd='0', CapAmb='0')
    fields.update(changes)
    return '\n'.join(k + ':\t' + v for k, v in fields.items()) + '\n'


class GateTests(unittest.TestCase):
    def test_every_kernel_capability_is_dropped_and_read_back(self):
        libc = Mock()
        libc.prctl.return_value = 0
        with patch.object(Path, 'read_text', return_value='40\n'):
            gate.clear_bounding_set(libc)
        calls = [c.args for c in libc.prctl.call_args_list]
        self.assertEqual(calls, [call for cap in range(41)
                                for call in ((24, cap, 0, 0, 0), (23, cap, 0, 0, 0))] +
                         [(47, 4, 0, 0, 0), (8, 0, 0, 0, 0)])

    def test_bounding_cleanup_rejects_drop_read_ambient_and_keepcaps_failures(self):
        for failure, result in ((24, -1), (23, 1), (23, -1), (47, -1), (8, -1)):
            with self.subTest(operation=failure, result=result):
                libc = Mock()
                libc.prctl.side_effect = lambda op, *args: result if op == failure else 0
                with patch.object(Path, 'read_text', return_value='1'), self.assertRaises(SystemExit):
                    gate.clear_bounding_set(libc)

    def test_unknown_kernel_capability_range_fails_closed(self):
        for value in ('-1', '1025', 'not-an-integer'):
            libc = Mock()
            with self.subTest(value=value), patch.object(Path, 'read_text', return_value=value):
                with self.assertRaises((SystemExit, ValueError)):
                    gate.clear_bounding_set(libc)
            libc.prctl.assert_not_called()

    def test_capset_explicitly_clears_all_64_bits_of_each_set(self):
        observed = []
        def capset(header, data):
            observed.append((header._obj.version, header._obj.pid))
            observed.append(ctypes.string_at(data, 24))
            return 0
        libc = Mock(capset=capset)
        gate.clear_capabilities(libc)
        self.assertEqual(observed[0], (0x20080522, 0))
        self.assertEqual(observed[1], b'\0' * 24)

    def test_capset_error_fails_closed(self):
        with self.assertRaises(SystemExit):
            gate.clear_capabilities(Mock(capset=Mock(return_value=-1)))

    def verify(self, *, status=None, membership=None, uid=995, gid=988, resuid=None, resgid=None, groups=None):
        def read(path):
            if str(path) == '/proc/self/status':
                return kernel_status(uid, gid) if status is None else status
            if str(path) == '/proc/self/cgroup':
                return '0::/atp-isolated/' + KEY + '\n' if membership is None else membership
            raise AssertionError(path)
        with patch.object(Path, 'read_text', read), \
             patch.object(gate.os, 'getresuid', return_value=(uid,) * 3 if resuid is None else resuid), \
             patch.object(gate.os, 'getresgid', return_value=(gid,) * 3 if resgid is None else resgid), \
             patch.object(gate.os, 'getgroups', return_value=[] if groups is None else groups):
            gate.verify_identity(uid, gid, GROUP)

    def test_both_roles_require_verified_kernel_identity(self):
        self.verify()
        self.verify(uid=994, gid=987)

    def test_every_identity_field_and_capability_set_fails_closed(self):
        for name, value in (('Uid', '995 995 0 995'), ('Gid', '988 988 988 0'),
                            ('Groups', '988'), ('NoNewPrivs', '0'),
                            *((name, '1') for name in ('CapEff', 'CapPrm', 'CapInh', 'CapBnd', 'CapAmb'))):
            with self.subTest(field=name), self.assertRaises(SystemExit):
                self.verify(status=kernel_status(**{name: value}))

    def test_missing_malformed_duplicate_fields_fail_closed(self):
        variants = [kernel_status().replace('CapBnd:\t0\n', ''), kernel_status(CapEff='broken'),
                    kernel_status(CapPrm='0 0'), kernel_status() + 'Uid:\t995 995 995 995\n']
        for status in variants:
            with self.subTest(status=status), self.assertRaises(SystemExit):
                self.verify(status=status)

    def test_os_identity_and_membership_must_match(self):
        variants = [dict(resuid=(995, 995, 0)), dict(resgid=(988, 988, 0)), dict(groups=[988]),
                    dict(membership='0::/atp-isolated/' + 'b' * 64), dict(membership='0::/'),
                    dict(membership='0::/atp-isolated/' + KEY + '\n1:other:/')]
        for kwargs in variants:
            with self.subTest(kwargs=kwargs), self.assertRaises(SystemExit):
                self.verify(**kwargs)

    def run_main(self, *, role='agent', failure=None, prctl_results=None):
        events = []
        with ExitStack() as stack:
            stack.enter_context(patch.object(gate.sys, 'argv', ['gate', role, str(GROUP), '10', '11', '12', '123']))
            libc = Mock(prctl=Mock(return_value=0, side_effect=prctl_results))
            stack.enter_context(patch.object(gate.ctypes, 'CDLL', return_value=libc))
            stack.enter_context(patch.object(gate.os, 'geteuid', return_value=0))
            stack.enter_context(patch.object(gate.os, 'getppid', return_value=123))
            def operation(name):
                def invoke(*args, **kwargs):
                    events.append((name, args))
                    if name == failure:
                        raise OSError('injected failure')
                return invoke
            for name in ('set_inheritable', 'setgroups', 'setresgid', 'setresuid', 'umask', 'chdir', 'write', 'close', 'execve'):
                stack.enter_context(patch.object(gate.os, name, side_effect=operation(name)))
            for name in ('clear_bounding_set', 'clear_capabilities', 'verify_identity'):
                stack.enter_context(patch.object(gate, name, side_effect=operation(name)))
            stack.enter_context(patch.object(Path, 'write_text', side_effect=operation('join')))
            stack.enter_context(patch.object(gate.resource, 'setrlimit', side_effect=operation('rlimit')))
            try:
                gate.main()
            except (OSError, SystemExit):
                if failure is None and prctl_results is None:
                    raise
        return events

    def test_order_and_fixed_exec_for_each_role(self):
        for role, uid, gid in (('agent', 995, 988), ('evaluator', 994, 987)):
            with self.subTest(role=role):
                events = self.run_main(role=role)
                names = [e[0] for e in events]
                ordered = ['join', 'clear_bounding_set', 'setgroups', 'setresgid', 'setresuid',
                           'clear_capabilities', 'verify_identity', 'write', 'execve']
                self.assertEqual(sorted(ordered, key=names.index), ordered)
                self.assertIn(('setgroups', ([],)), events)
                self.assertIn(('setresuid', (uid, uid, uid)), events)
                self.assertIn(('setresgid', (gid, gid, gid)), events)
                self.assertIn(('write', (11, b'R')), events)
                argv = events[-1][1]
                self.assertEqual(argv[0], '/usr/bin/python3')
                self.assertEqual(argv[1][:3], ['/usr/bin/python3', '-I', '-B'])
                self.assertEqual(argv[2], {'LANG': 'C.UTF-8'})

    def test_cleanup_or_verification_failure_never_signals_ready_or_executes(self):
        for role in ('agent', 'evaluator'):
            for operation in ('join', 'clear_bounding_set', 'setgroups', 'setresgid', 'setresuid',
                              'clear_capabilities', 'rlimit', 'verify_identity'):
                with self.subTest(role=role, operation=operation):
                    names = [e[0] for e in self.run_main(role=role, failure=operation)]
                    self.assertNotIn('write', names)
                    self.assertNotIn('execve', names)

    def test_pdeathsig_nonewprivs_and_nondumpable_failures_block_exec(self):
        for values in ((-1,), (0, -1), (0, 0, -1), (0, 0, 0, -1)):
            with self.subTest(values=values):
                names = [e[0] for e in self.run_main(prctl_results=values)]
                self.assertNotIn('write', names)
                self.assertNotIn('execve', names)

    def test_broker_independently_rechecks_all_capability_sets_and_drains_on_failure(self):
        for role, uid, gid in (('agent', 995, 988), ('evaluator', 994, 987)):
            for field in ('CapEff', 'CapPrm', 'CapInh', 'CapBnd', 'CapAmb', None):
                with self.subTest(role=role, field=field), TemporaryDirectory() as root, \
                     patch.object(broker.layout, 'JOURNAL', Path(root)):
                    status = kernel_status(uid, gid, **({field: '1'} if field else {}))
                    group, proc = Mock(path=GROUP), Mock(pid=123456)
                    def read(path):
                        if str(path).endswith('/status'):
                            return status
                        if str(path).endswith('/cgroup'):
                            return '0::/atp-isolated/' + KEY
                        raise AssertionError(path)
                    with patch.object(broker.subprocess, 'Popen', return_value=proc), \
                         patch.object(broker.select, 'select', side_effect=lambda r, w, e, t: (r, [], [])), \
                         patch.object(broker.os, 'read', return_value=b'R'), patch.object(Path, 'read_text', read):
                        if field:
                            with self.assertRaisesRegex(IsolationError, 'KERNEL_IDENTITY'):
                                broker.launch(role, group)
                            proc.kill.assert_called_once()
                            group.drain.assert_called_once()
                        else:
                            actual, channel = broker.launch(role, group)
                            channel.close()
                            self.assertIs(actual, proc)
                            group.drain.assert_not_called()
