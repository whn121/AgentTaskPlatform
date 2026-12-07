"""Private crash probe. Parent kills ONLY after receiving the named barrier."""
import sys
from pathlib import Path
from runtime_support import Control, PLAN, REPORT


def barrier():
    print("at-boundary", flush=True)
    sys.stdin.readline()  # Parent owns the pipe; never held by business/model code.
    raise RuntimeError("parent should terminate child at barrier")


root, boundary = sys.argv[1:]
c = Control(root)
capture = Path(root) / "capture.jsonl"
if boundary == "RC-01":
    def fault(phase, command):
        if phase == "before_begin" and command == "prepare-plan":
            barrier()
    c.db.fault_hook = fault
attempt = c.prepare().result["attempt_id"]
if boundary == "RC-02":
    barrier()
c.grant(attempt)
if boundary == "RC-03":
    barrier()
response = c.deliver_fake(attempt, PLAN, capture)
if boundary == "RC-04":
    barrier()
c.runtime.store_result("result:" + attempt, attempt, "p", counter=c.counter, response=response)
if boundary == "RC-05":
    barrier()
c.accept(attempt)
if boundary == "RC-06":
    barrier()
report_attempt = c.prepare("prepare-report", "report-call").result["attempt_id"]
c.grant(report_attempt)
response = c.deliver_fake(report_attempt, REPORT, capture)
c.runtime.store_result("result:" + report_attempt, report_attempt, "p", counter=c.counter, response=response)
c.accept(report_attempt)
if boundary == "RC-07":
    barrier()
raise RuntimeError("unknown crash boundary")
