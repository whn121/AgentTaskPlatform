import asyncio
import json
import os
from pathlib import Path
import signal
import threading
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from agent_task_platform.clock import SystemClock
from agent_task_platform.tools.process_identity import identity, alive
from agent_task_platform.tools.runner import active_group
from tool_support import ToolControl


def probe_launch(mode, *, first_only=False):
    # Runner now creates through its retained creator thread, not an asyncio
    # subprocess transport. Keep the private probe at that actual boundary.
    from agent_task_platform.tools import runner
    original=runner.subprocess.Popen
    count=0
    lock=threading.Lock()
    def launch(args,**kwargs):
        nonlocal count
        values=list(args)
        with lock:
            if len(values)>3 and Path(values[3]).name=='supervisor.py':
                count+=1
                if not first_only or count==1:
                    values[3]=str(Path('tests/control/tool_probe_supervisor.py').absolute())
                    values.append(mode)
        return original(values,**kwargs)
    return patch.object(runner.subprocess,'Popen',side_effect=launch)


async def drive(c, op):
    try:
        async with asyncio.timeout(20):
            while not op.done():
                current=c.engine.tools.repo.current(c.task,'p') if c.scalar('SELECT COUNT(*) FROM runtime_configs') else None
                if current and current['action']['next_eligible_at']:
                    delay=current['action']['next_eligible_at']-c.clock.now().utc_us
                    if delay>0 and hasattr(c.clock,'advance'):c.clock.advance(delay)
                await asyncio.sleep(.005)
            return await op
    finally:
        if not op.done():await c.engine.shutdown()


class ToolProcessTests(unittest.IsolatedAsyncioTestCase):
    async def test_deadline_before_dispatch_and_after_intent_never_starts_expired_worker(self):
        for boundary in ('tool_before_identity','tool_after_intent'):
            with self.subTest(boundary=boundary),TemporaryDirectory() as root:
                c=None;expired=False;started=0
                async def hook(name,task):
                    nonlocal expired,started
                    if name==boundary and not expired:
                        expired=True;c.clock.advance(5_000_000)
                    if name=='tool_after_start':started+=1
                c=ToolControl(root,hook=hook)
                try:
                    result=await drive(c,asyncio.create_task(c.run()))
                    self.assertEqual(result.execution_status,'completed')
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),4)
                    self.assertEqual(c.scalar("SELECT COUNT(*) FROM tool_attempts WHERE error_code='TOOL_TIMEOUT'"),1)
                    self.assertEqual(started,3)
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),5)
                    self.assertEqual(c.repo.tasks.check_invariants(),[])
                finally:await c.close()

    async def test_persistent_three_attempt_ceiling_for_tool_process_errors(self):
        with TemporaryDirectory() as root:
            c=ToolControl(root)
            try:
                with probe_launch('exit'):
                    result=await drive(c,asyncio.create_task(c.run()))
                self.assertEqual(result.execution_status,'failed')
                self.assertEqual(c.scalar('SELECT error_code FROM tasks'),'TOOL_ATTEMPTS_EXHAUSTED')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),3)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),0)
                self.assertEqual(c.scalar('SELECT SUM(amount) FROM tool_budget_ledger'),3)
                self.assertEqual(c.repo.tasks.check_invariants(),[])
            finally:await c.close()

    async def test_abnormal_worker_exit_retries_new_attempt_then_succeeds(self):
        with TemporaryDirectory() as root:
            c=ToolControl(root)
            try:
                with probe_launch('exit',first_only=True):
                    result=await drive(c,asyncio.create_task(c.run()))
                self.assertEqual(result.execution_status,'completed')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),4)
                self.assertEqual(c.scalar("SELECT COUNT(*) FROM tool_attempts WHERE error_code='TOOL_PROCESS_EXIT'"),1)
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),5)
                self.assertEqual(c.repo.tasks.check_invariants(),[])
            finally:await c.close()

    async def test_malformed_and_fabricated_output_produce_no_evidence(self):
        for mode in ('malformed','forge','flood','invalid_utf8'):
            with self.subTest(mode=mode),TemporaryDirectory() as root:
                c=ToolControl(root)
                try:
                    with probe_launch(mode):result=await drive(c,asyncio.create_task(c.run()))
                    self.assertEqual(result.execution_status,'failed')
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),0)
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),1)
                    self.assertIn(c.scalar('SELECT error_code FROM tasks'),('TOOL_OUTPUT_INVALID','TOOL_OUTPUT_LIMIT'))
                    self.assertEqual(c.repo.tasks.check_invariants(),[])
                    self.assertFalse(c.engine.tools.runner.active)
                finally:await c.close()

    async def test_whitelist_environment_does_not_inherit_synthetic_model_credentials(self):
        with TemporaryDirectory() as root:
            c=ToolControl(root)
            try:
                with patch.dict(os.environ,{'MODEL_API_KEY':'synthetic_do_not_inherit','ACCESS_TOKEN':'synthetic_token'}),probe_launch('environment'):
                    self.assertEqual((await c.run()).execution_status,'completed')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),5)
            finally:await c.close()

    async def test_actual_worker_resource_limits(self):
        with TemporaryDirectory() as root:
            c=ToolControl(root)
            try:
                with probe_launch('limits'):
                    self.assertEqual((await c.run()).execution_status,'completed')
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),5)
            finally:await c.close()

    async def test_timeout_kills_term_ignoring_worker_and_same_group_descendant(self):
        for repeat in range(10):
            with self.subTest(repeat=repeat),TemporaryDirectory() as root:
                c=None
                seen=[]
                async def hook(name,task):
                    if name=='tool_after_start' and not seen:
                        current=c.engine.tools.repo.current(task,'p')
                        process=json.loads(current['process']['identity_json']);seen.append(process)
                        # Wait for the private probe's descendant to exist. No
                        # arbitrary sleep determines the fault ordering.
                        async with asyncio.timeout(3):
                            while not any(p.name.isdigit() and int(p.name)!=process['pgid'] and
                                self._same_group(p,process['pgid']) for p in Path('/proc').iterdir()):
                                await asyncio.sleep(.005)
                        c.clock.advance(5_000_000)
                        seen[0]['observed_deadline_wall']=time.monotonic()
                    if name=='tool_after_return' and len(seen)==1 and 'cleanup_elapsed' not in seen[0]:
                        seen[0]['cleanup_elapsed']=time.monotonic()-seen[0]['observed_deadline_wall']
                c=ToolControl(root,hook=hook)
                try:
                    with probe_launch('descendant',first_only=True):
                        result=await drive(c,asyncio.create_task(c.run()))
                    self.assertEqual(result.execution_status,'completed')
                    self.assertEqual(c.scalar("SELECT COUNT(*) FROM tool_attempts WHERE error_code='TOOL_TIMEOUT'"),1)
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),4)
                    self.assertFalse(alive(seen[0]['worker']))
                    self.assertFalse(active_group(seen[0]['pgid']))
                    self.assertLessEqual(seen[0]['cleanup_elapsed'],2)
                    self.assertEqual(c.repo.tasks.check_invariants(),[])
                finally:await c.close()

    @staticmethod
    def _same_group(path,pgid):
        try:return os.getpgid(int(path.name))==pgid and identity(int(path.name)) is not None
        except ProcessLookupError:return False

    async def test_tool_cancel_wallclock_and_no_early_slot_release(self):
        for repeat in range(10):
            with self.subTest(repeat=repeat),TemporaryDirectory() as root:
                c=None;when=None;process=None
                async def hook(name,task):
                    nonlocal when,process
                    if name=='tool_after_start':
                        process=json.loads(c.engine.tools.repo.current(task,'p')['process']['identity_json'])
                        when=time.monotonic()
                        c.repo.tasks.request_cancel('cancel',task,'p')
                    if name=='before_cleanup':
                        self.assertEqual(c.repo.tasks.slots()[0]['state'],'draining')
                        self.assertFalse(active_group(process['pgid']))
                c=ToolControl(root,clock=SystemClock(),hook=hook)
                try:
                    with probe_launch('hang'):
                        result=await asyncio.wait_for(c.run(),10)
                    self.assertEqual(result.execution_status,'cancelled')
                    self.assertLessEqual(time.monotonic()-when,5)
                    self.assertEqual(c.scalar('SELECT COUNT(*) FROM evidence'),0)
                    self.assertFalse(alive(process['worker']))
                    self.assertFalse(c.engine.tools.runner.active)
                    self.assertEqual(c.repo.tasks.check_invariants(),[])
                finally:await c.close()

    async def test_supervisor_death_stops_worker_and_safe_retry(self):
        c=None;process=None;count=0
        async def hook(name,task):
            nonlocal process,count
            if name=='tool_after_start':
                count+=1
                if count==1:
                    process=json.loads(c.engine.tools.repo.current(task,'p')['process']['identity_json'])
                    os.kill(process['supervisor']['pid'],signal.SIGKILL)
        with TemporaryDirectory() as root:
            c=ToolControl(root,hook=hook)
            try:
                with probe_launch('hang',first_only=True):
                    result=await drive(c,asyncio.create_task(c.run()))
                self.assertEqual(result.execution_status,'completed')
                self.assertFalse(alive(process['worker']))
                self.assertEqual(c.scalar('SELECT COUNT(*) FROM tool_attempts'),4)
                self.assertEqual(c.repo.tasks.check_invariants(),[])
            finally:await c.close()

    async def test_original_five_second_wall_timeout_then_readonly_retry_ten_times(self):
        for repeat in range(10):
            with self.subTest(repeat=repeat),TemporaryDirectory() as root:
                c=None;deadline=None;elapsed=None
                async def hook(name,task):
                    nonlocal deadline,elapsed
                    if name=='tool_after_start' and deadline is None:
                        current=c.engine.tools.repo.current(task,'p')
                        deadline=current['attempt']['end_monotonic']/1_000_000
                    if name=='tool_after_return' and elapsed is None:
                        elapsed=time.monotonic()-deadline
                c=ToolControl(root,clock=SystemClock(),hook=hook)
                try:
                    started=c.clock.now()
                    with probe_launch('hang',first_only=True):
                        result=await asyncio.wait_for(c.run(),15)
                    stopped=c.clock.now()
                    skew=(stopped.utc_us-started.utc_us)-(stopped.monotonic_us-started.monotonic_us)
                    error=c.scalar('SELECT error_code FROM tasks')
                    self.assertEqual(result.execution_status,'completed',
                                     f'terminal_error={error!r}, clock_delta_us={skew}, timeout_lateness_s={elapsed}')
                    self.assertEqual(c.scalar("SELECT COUNT(*) FROM tool_attempts WHERE error_code='TOOL_TIMEOUT'"),1)
                    self.assertGreaterEqual(elapsed,0)
                    self.assertLessEqual(elapsed,2)
                    self.assertEqual(c.repo.tasks.check_invariants(),[])
                finally:await c.close()
