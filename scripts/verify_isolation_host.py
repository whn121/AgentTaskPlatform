"""Actual privileged acceptance, not a mock. Refuses missing prerequisites.

Run manually as administrator after reviewing/installing the fixed deployment.
Uses only open(2) on private answers, never reads/prints their contents.
Owns its broker instance; refuses to interfere with an existing broker socket.
"""
import ctypes
import hashlib
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import time
import unittest
import uuid
from unittest.mock import patch

if os.getuid() != 0:
    raise SystemExit('NOT RUN: administrator root required; no UID/cgroup results claimed')
if not Path('/opt/atp/deployment.json').exists():
    raise SystemExit('NOT RUN: fixed /opt/atp deployment required')
sys.path.insert(0, '/opt/atp/code')
from agent_task_platform.isolation import layout, broker
from agent_task_platform.isolation.cgroup import Cgroup, CGROUP_ROOT
from agent_task_platform.isolation.protocol import IsolationError

CONTROL_PAYLOAD = Path(__file__).with_name('isolation_control_probe.py').read_text()


def control(scenario, task=None, **kwargs):
    command = ['/usr/bin/setpriv', '--reuid=997', '--regid=989', '--clear-groups',
        '--no-new-privs', '--bounding-set=-all', '/usr/bin/python3', '-I', '-B', '-c', CONTROL_PAYLOAD, scenario]
    if task is not None:
        command.append(task)
    return subprocess.Popen(command,
        cwd='/', env={'LANG': 'C.UTF-8'}, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, **kwargs)


def wait_for(predicate, seconds=5):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if predicate():
            return
        time.sleep(.02)
    raise AssertionError('host verification timed out')


class HostIsolationTests(unittest.TestCase):
    @classmethod
    def start_broker(cls):
        cls.service = subprocess.Popen(['/usr/bin/python3', '-I', '-B', '/opt/atp/broker/entry.py'],
            cwd='/', env={'LANG': 'C.UTF-8'}, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        wait_for(lambda: layout.SOCKET.exists() or cls.service.poll() is not None)
        if cls.service.poll() is not None:
            raise AssertionError('broker failed prerequisite/selftest: ' + cls.service.stderr.read().decode()[-2000:])

    @classmethod
    def stop_broker(cls):
        if cls.service.poll() is None:
            cls.service.terminate()
            cls.service.wait(timeout=3)
        cls.service.stderr.close()
        if layout.SOCKET.exists():
            layout.SOCKET.unlink()

    @classmethod
    def setUpClass(cls):
        if layout.SOCKET.exists():
            raise AssertionError('existing broker socket; stop it manually before host verification')
        layout.validate()
        cls.start_broker()

    @classmethod
    def tearDownClass(cls):
        cls.stop_broker()
        broker.recover()

    def assert_control_success(self, scenario, task=None):
        proc = control(scenario, task)
        out, err = proc.communicate(timeout=35)
        self.assertEqual(proc.returncode, 0, err[-3000:])
        return [json.loads(line) for line in out.splitlines()]

    def test_01_real_access_probes(self):
        result = layout.probes()
        self.assertEqual(result['agent_public']['errno'], 0)
        self.assertEqual(result['agent_answer']['errno'], 13)
        self.assertEqual(result['agent_scorer']['errno'], 13)
        self.assertEqual(result['agent_database']['errno'], 13)
        self.assertEqual(result['evaluator_answer']['errno'], 0)
        print(json.dumps(dict(access_probes=result)), flush=True)

    def test_02_runtime_uid_tool_evidence_report_and_evaluator(self):
        result = self.assert_control_success('normal')[-1]
        state = broker.saved(result['run'])
        self.assertEqual(state['state'], 'scored')
        self.assertTrue(state['removed'])
        self.assertFalse(Cgroup(result['run']).path.exists())
        self.assertEqual(result['control_uid'], 997)
        self.assertEqual(result['evaluation']['evaluator_uid'], 994)

    def test_03_cancel_whole_runtime(self):
        result = self.assert_control_success('cancel')
        self.assertTrue(result[-1]['cleaned'])
        self.assertTrue(Cgroup(result[0]['run']).empty())

    def test_04_ipc_authority_injection_rejected(self):
        self.assertTrue(self.assert_control_success('bad_ipc')[-1]['rejected'])

    def test_05_control_crash_triggers_cgroup_drain(self):
        proc = control('crash')
        try:
            self.assertTrue(select.select([proc.stdout], [], [], 10)[0])
            started = json.loads(proc.stdout.readline())
            group = Cgroup(started['run'])
            self.assertFalse(group.empty())
            proc.kill()
            proc.wait(timeout=3)
            wait_for(group.empty)
            wait_for(lambda: broker.saved(started['run'])['state'] == 'drained')
            self.assertTrue(self.assert_control_success('recover', started['task'])[-1]['no_replay'])
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=3)
            proc.stdout.close()
            proc.stderr.close()

    def test_06_broker_crash_and_durable_recovery(self):
        proc = control('broker_crash')
        try:
            self.assertTrue(select.select([proc.stdout], [], [], 10)[0])
            started = json.loads(proc.stdout.readline())
            group = Cgroup(started['run'])
            self.service.kill()
            self.service.wait(timeout=3)
            self.service.stderr.close()
            # SIGKILL of broker does not itself prove cleanup. Its restart must
            # drain the saved group before listening or permitting evaluation.
            if layout.SOCKET.exists():
                layout.SOCKET.unlink()
            self.start_broker()
            wait_for(group.empty)
            self.assertEqual(broker.saved(started['run'])['state'], 'drained')
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=3)
            proc.stdout.close()
            proc.stderr.close()
        self.assertTrue(self.assert_control_success('recover', started['task'])[-1]['no_replay'])

    def test_07_descendants_inherit_cgroup_even_after_setsid(self):
        key = hashlib.sha256(uuid.uuid4().bytes).hexdigest()
        group = Cgroup(key)
        group.create()
        read_fd, write_fd = os.pipe()
        parent = os.fork()
        if parent == 0:
            try:
                os.close(read_fd)
                (group.path / 'cgroup.procs').write_text(str(os.getpid()))
                os.setgroups([])
                os.setresgid(988, 988, 988)
                os.setresuid(995, 995, 995)
                ctypes.CDLL(None).prctl(38, 1, 0, 0, 0)
                child = os.fork()
                if child == 0:
                    os.setsid()
                    os.write(write_fd, str(os.getpid()).encode())
                    os.close(write_fd)
                    signal.signal(signal.SIGTERM, signal.SIG_IGN)
                    while True:
                        signal.pause()
                os.close(write_fd)
                while True:
                    signal.pause()
            finally:
                os._exit(1)
        os.close(write_fd)
        try:
            self.assertTrue(select.select([read_fd], [], [], 3)[0])
            child = int(os.read(read_fd, 64))
            self.assertEqual(Path(f'/proc/{child}/cgroup').read_text(), f'0::/atp-isolated/{key}\n')
            self.assertIn(str(child), (group.path / 'cgroup.procs').read_text().split())
            # Main process exits first; setsid descendant must remain visible.
            os.kill(parent, signal.SIGKILL)
            os.waitpid(parent, 0)
            self.assertFalse(group.empty())
            proof = group.drain()
            self.assertEqual(proof['procs'], [])
            group.drain()  # Real repeated cleanup.
            group.remove()
            self.assertFalse(group.path.exists())
        finally:
            os.close(read_fd)
            if group.path.exists():
                group.drain()
                group.remove()
            try:
                os.waitpid(parent, 0)
            except ChildProcessError:
                pass

    def test_08_real_nonempty_group_blocks_evaluator(self):
        # The running control fixture owns a real populated Agent cgroup.
        proc = control('crash')
        try:
            self.assertTrue(select.select([proc.stdout], [], [], 10)[0])
            started = json.loads(proc.stdout.readline())
            state = broker.saved(started['run'])
            with self.assertRaisesRegex(IsolationError, 'BEFORE_DRAIN'):
                broker.evaluate(state, {})
            forged = dict(state, state='drained')
            with self.assertRaisesRegex(IsolationError, 'BEFORE_DRAIN'):
                broker.evaluate(forged, {})
        finally:
            proc.kill()
            proc.wait(timeout=3)
            proc.stdout.close()
            proc.stderr.close()
            wait_for(lambda: Cgroup(started['run']).empty())
        self.assertTrue(self.assert_control_success('recover', started['task'])[-1]['no_replay'])

    def test_09_deployment_permission_drift_rejected(self):
        before = layout.SCORER.stat().st_mode & 0o777
        journals = sorted(layout.JOURNAL.glob('*.json'))
        try:
            os.chmod(layout.SCORER, 0o444)
            with self.assertRaisesRegex(IsolationError, 'DEPLOYMENT_CHANGED'):
                layout.validate()
            proc = control('normal')
            out, err = proc.communicate(timeout=10)
            self.assertNotEqual(proc.returncode, 0)
            self.assertEqual(sorted(layout.JOURNAL.glob('*.json')), journals)
        finally:
            os.chmod(layout.SCORER, before)
        layout.validate()

    def test_10_deployment_owner_drift_rejected(self):
        try:
            os.chown(layout.SCORER, 995, 988)
            with self.assertRaises(IsolationError):
                layout.validate()
        finally:
            os.chown(layout.SCORER, 0, 987)
        layout.validate()

    def test_11_control_db_permission_drift_rejected(self):
        try:
            os.chmod(layout.DATABASE, 0o604)
            with self.assertRaisesRegex(IsolationError, 'STATE_PERMISSIONS'):
                layout.validate()
        finally:
            os.chmod(layout.DATABASE, 0o600)
        layout.validate()

    def test_12_cgroup_drain_failure_blocks_evaluation(self):
        # Fault injection is labelled: file access and populated checks above
        # are real; unkillable kernel tasks cannot be safely fabricated here.
        key = hashlib.sha256(uuid.uuid4().bytes).hexdigest()
        group = Cgroup(key)
        group.create()
        state = dict(run=key, state='running')
        try:
            with patch.object(Cgroup, 'drain', side_effect=IsolationError('injected kernel failure')):
                with self.assertRaises(IsolationError):
                    broker.cleanup(state)
            self.assertEqual(broker.saved(key)['state'], 'draining')
            with self.assertRaisesRegex(IsolationError, 'BEFORE_DRAIN'):
                broker.evaluate(state, {})
            broker.cleanup(state)
            self.assertTrue(group.empty())
        finally:
            # Keep the emptied journaled group for repeat-proof verification.
            group.drain()


if __name__ == '__main__':
    unittest.main(verbosity=2)
