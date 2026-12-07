"""Seven real process-kill windows, ten independent databases each.

This drives persistence primitives explicitly; it is not a full Runtime loop test.
"""
import json
from pathlib import Path
import selectors
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from agent_task_platform.domain.errors import InvalidState
from agent_task_platform.domain.types import ExecutionStatus as S
from runtime_support import Control, PLAN, REPORT


class CrashRecoveryTests(unittest.TestCase):
    def run_window(self, boundary):
        for repeat in range(10):
            with self.subTest(boundary=boundary, repeat=repeat), TemporaryDirectory() as root:
                child = subprocess.Popen([sys.executable, "-B", "tests/control/runtime_crash_child.py", root, boundary],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    env=__import__('os').environ | {"PYTHONPATH": str(Path.cwd())})
                try:
                    with selectors.DefaultSelector() as selector:
                        selector.register(child.stdout, selectors.EVENT_READ)
                        self.assertTrue(selector.select(10), "crash barrier did not arrive")
                    line = child.stdout.readline().decode().strip()
                    if line != "at-boundary":
                        child.kill()
                        _, stderr = child.communicate(timeout=5)
                        self.fail("crash barrier missing: " + stderr.decode())
                    child.kill()
                    child.communicate(timeout=5)  # Old DB lock/epoch is gone before reopen.
                    self.assertLess(child.returncode, 0)
                    c = Control(root, reopen=True)
                    try:
                        capture = Path(root) / "capture.jsonl"
                        original = [json.loads(s) for s in capture.read_text().splitlines()] if capture.exists() else []
                        expected_before = 0 if boundary in ("RC-01", "RC-02", "RC-03") else (2 if boundary == "RC-07" else 1)
                        self.assertEqual(len(original), expected_before)
                        view = c.runtime.recovery_view(c.task, "p")
                        if boundary in ("RC-03", "RC-04"):
                            self.assertEqual(view["action"], "fail_unknown")
                            c.runtime.fail_unknown("recover-fail", c.task, "p", expected_version=c.version)
                            self.assertEqual(c.tasks.get(c.task, "p").execution_status, S.FAILED)
                            with self.assertRaises(InvalidState):
                                c.prepare("no-retry", "no-retry")
                            self.assertIsNone(c.runtime.budget.cost_summary(c.task, "p")["total_amount"])
                            self.assertEqual(len(capture.read_text().splitlines()) if capture.exists() else 0, expected_before)
                        elif boundary == "RC-07":
                            self.assertEqual(view["action"], "terminal")
                            self.assertEqual(view["status"], "completed")
                            self.assertEqual(c.tasks.slots()[0]["state"], "draining")
                        else:
                            c.runtime.recover_owner("recover-owner", c.task, "p", expected_version=c.version)
                            if boundary == "RC-01":
                                attempt = c.prepare().result["attempt_id"]
                            else:
                                attempt = view["checkpoint"]["call"]["attempt_id"]
                            if boundary in ("RC-01", "RC-02"):
                                self.assertEqual(c.runtime.recovery_view(c.task, "p")["action"], "resume_reserved")
                                c.grant(attempt)
                                response = c.deliver_fake(attempt, PLAN, capture)
                                c.runtime.store_result("result:" + attempt, attempt, "p", counter=c.counter, response=response)
                            if boundary != "RC-06":
                                c.accept(attempt)
                            # Re-consuming the original plan only reads the prior effect.
                            c.accept(attempt, "duplicate-plan-accept")
                            report = c.prepare("prepare-report", "report-call").result["attempt_id"]
                            c.grant(report)
                            response = c.deliver_fake(report, REPORT, capture)
                            c.runtime.store_result("result:" + report, report, "p", counter=c.counter, response=response)
                            c.accept(report)
                            self.assertEqual(c.tasks.get(c.task, "p").execution_status, S.COMPLETED)
                            observed = [json.loads(s)["attempt"] for s in capture.read_text().splitlines()]
                            self.assertEqual(len(observed), 2)
                            self.assertEqual(len(set(observed)), 2)
                        self.assertEqual(c.tasks.check_invariants(), [])
                        with c.db.read() as conn:
                            self.assertLessEqual(conn.execute("SELECT COUNT(*) FROM plans").fetchone()[0], 1)
                            self.assertLessEqual(conn.execute("SELECT COUNT(*) FROM reports").fetchone()[0], 1)
                    finally:
                        c.db.close()
                finally:
                    if child.poll() is None:
                        child.kill()
                        child.communicate(timeout=5)

    def test_rc01_before_prepare_transaction(self):
        self.run_window("RC-01")

    def test_rc02_reserved_before_dispatch(self):
        self.run_window("RC-02")

    def test_rc03_intent_before_model_receipt(self):
        self.run_window("RC-03")

    def test_rc04_model_return_before_result_commit(self):
        self.run_window("RC-04")

    def test_rc05_result_commit_before_decision(self):
        self.run_window("RC-05")

    def test_rc06_plan_accepted_before_successor(self):
        self.run_window("RC-06")

    def test_rc07_terminal_commit_before_reply(self):
        self.run_window("RC-07")
