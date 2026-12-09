"""Run migrated control contracts with an explicit simulated tool boundary.

No recovery tests that kill child processes are included. Crash entry bootstrap
and original barriers are exercised in-process with released stdin instead.
"""
import asyncio
from contextlib import redirect_stdout
import importlib
import io
from pathlib import Path
import runpy
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from runtime_simulation import SimulatedTools


MODULES = (
    'test_runtime_loop', 'test_runtime_control', 'test_runtime_continuations',
    'test_runtime_loop_transactions', 'test_runtime_loop_integrity',
    'test_investigation_loop', 'test_final_report_gate',
    'test_evidence_query', 'test_evidence_context', 'test_investigation_persistence',
    'test_tools_transactions', 'test_tools_integrity',
)


class SimulationBoundary:
    def setUp(self):
        super().setUp()
        self.enterContext(SimulatedTools())


class CrashEntryContractTests(unittest.TestCase):
    def check_entry(self, filename, phase, barrier):
        from investigation_loop_support import InvestigationLoopControl
        from final_report_support import ReportControl
        from agent_task_platform.runtime.engine import RuntimeEngine
        owners = []
        def engine(*args, **kwargs):
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                pass
            else:
                self.fail('crash child constructed Engine on a running loop')
            owner = RuntimeEngine(*args, **kwargs)
            owners.append(owner)
            return owner
        with TemporaryDirectory() as root, SimulatedTools():
            control = (ReportControl(root) if filename.startswith('final_report')
                       else InvestigationLoopControl(root))
            control.export(Path(root) / 'loop-registry.json')
            asyncio.run(control.close_loop())
            output = io.StringIO()
            stdin = io.TextIOWrapper(io.BytesIO(b''))
            with patch.object(sys, 'argv', [filename, root, phase]), patch.object(sys, 'stdin', stdin):
                with patch('agent_task_platform.runtime.engine.RuntimeEngine', side_effect=engine):
                    with redirect_stdout(output):
                        with self.assertRaisesRegex(RuntimeError, 'barrier released without kill'):
                            runpy.run_path(str(Path(__file__).with_name(filename)), run_name='__main__')
            self.assertIn('"barrier": "' + barrier + '"', output.getvalue())
            self.assertEqual(len(owners), 1)
            self.assertEqual(owners[0].state, 'closed')
            self.assertFalse(owners[0].tools.runner.creator.thread.is_alive())
            self.assertTrue(owners[0].io._closed)

    def test_investigation_child_preserves_saved_result_barrier_after_preloop_bootstrap(self):
        self.check_entry('investigation_loop_crash_child.py', 'saved_result', 'saved_result')

    def test_final_report_child_preserves_after_result_barrier_after_preloop_bootstrap(self):
        self.check_entry('final_report_crash_child.py', 'after_result', 'after_result')


def load_tests(loader, standard_tests, pattern):
    suite = unittest.TestSuite([standard_tests])
    for name in MODULES:
        module = importlib.import_module(name)
        for value in vars(module).values():
            if (isinstance(value, type) and issubclass(value, unittest.TestCase)
                    and value.__module__ == name):
                simulated = type('Simulated_' + value.__name__, (SimulationBoundary, value),
                                 {'__module__': __name__})
                suite.addTests(loader.loadTestsFromTestCase(simulated))
    return suite
