"""Private report harness; never imported by production code or snapshot tools."""
from investigation_loop_support import InvestigationLoopControl


class ReportControl(InvestigationLoopControl):
    def __init__(self,root,*,manual=True,hook=None,**kw):
        self.report_manual=manual
        async def boundary(name,task):
            if hook:
                import inspect
                value=hook(name,task)
                if inspect.isawaitable(value):await value
            if manual and name=='investigation_awaiting_report':
                self.engine._stop.set()
        super().__init__(root,final_report_gate=True,hook=boundary,**kw)

    def gate(self):
        from agent_task_platform.investigation.report_repository import FinalReportRepository
        return FinalReportRepository(self.db)

    def generate(self,command='generate',revision=3):
        return self.gate().generate(command,self.task,'p',expected_revision=revision)

    def candidate(self):
        from agent_task_platform.investigation.report_builder import build
        from agent_task_platform.investigation.report_sources import sources
        with self.db.read() as conn:return build(sources(conn,self.task,'p')).payload

    def stage(self,body,command='stage',revision=3):
        return self.gate().stage(command,self.task,'p',body,expected_revision=revision)

    def submit(self,candidate,command='report-submit',revision=3):
        return self.gate().submit(command,self.task,'p',candidate,expected_revision=revision)
