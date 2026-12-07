"""Final-report-v1: typed source observations, never a semantic truth certificate."""
from dataclasses import dataclass
import json

from ..domain.errors import InvalidInput
from ..domain.types import canonical_json,integer,identifier
from ..runtime.decisions import strict_json,DecisionError
from .contracts import shape,key,digest,text,sequence


PROTOCOL='final-report-v1'
GATE='final-report-gate-v1'
UNCERTAINTIES=['semantic_review_not_performed','field_equality_does_not_establish_causality',
               'support_and_counter_links_are_unreviewed_proposals','no_confirmed_root_cause']


class ReportInvalid(InvalidInput):
    def __init__(self,code):
        self.code=code
        super().__init__(code)


@dataclass(frozen=True,init=False)
class FinalReport:
    _encoded:str

    def __init__(self,payload):
        try:
            encoded=canonical_json(payload)
            obj=strict_json(encoded,max_bytes=65536,max_depth=12,max_nodes=8192)
            shape(obj,'protocol task_id project_id investigation_revision snapshot_hash scope evidence facts claim_proposals hypotheses conflicts unresolved_questions conclusion uncertainty')
            if obj['protocol']!=PROTOCOL:raise ReportInvalid('REPORT_PROTOCOL_INVALID')
            identifier(obj['task_id'],'task');identifier(obj['project_id'],'project')
            integer(obj['investigation_revision'],'investigation revision',minimum=1);digest(obj['snapshot_hash'])
            shape(obj['scope'],'prompt case_id snapshot_id time_window')
            text(obj['scope']['prompt']);digest(obj['scope']['case_id']);digest(obj['scope']['snapshot_id'])
            if obj['scope']['time_window'] is not None:
                window=sequence(obj['scope']['time_window'],2)
                if len(window)!=2:raise ReportInvalid('REPORT_SCOPE_INVALID')
                for v in window:integer(v,'time window')
                if window[0]>window[1]:raise ReportInvalid('REPORT_SCOPE_INVALID')
            for citation in sequence(obj['evidence'],256):
                shape(citation,'evidence_id project_id snapshot_id source_path source_hash view_hash start_line end_line start_byte end_byte content origin')
                for name in ('evidence_id','snapshot_id','source_hash','view_hash'):digest(citation[name])
                identifier(citation['project_id'],'evidence project');text(citation['source_path'],maximum=240)
                for name in ('start_line','end_line'):integer(citation[name],name,minimum=1)
                for name in ('start_byte','end_byte'):integer(citation[name],name)
                if type(citation['content']) is not str:raise ReportInvalid('REPORT_EVIDENCE_CONTENT_INVALID')
            for fact in sequence(obj['facts'],32):
                shape(fact,'claim_id kind pointer value evidence_refs source_scope semantic_status')
                key(fact['claim_id'])
                if fact['kind']!='source_field_observation' or fact['semantic_status']!='not_reviewed':
                    raise ReportInvalid('REPORT_FACT_PROMOTION_FORBIDDEN')
                text(fact['pointer'],maximum=256)
                if type(fact['value']) not in (str,int,bool):raise ReportInvalid('REPORT_FACT_TYPE_INVALID')
                for ref in sequence(fact['evidence_refs'],16):digest(ref)
                shape(fact['source_scope'],'build_id config_id run_id request_id')
                for v in fact['source_scope'].values():
                    if v is not None:key(v)
            for item in sequence(obj['claim_proposals'],32):
                shape(item,'proposal field_check semantic_status')
                from .contracts import claim
                claim(item['proposal'])
                if item['field_check'] not in ('pass','fail','unknown') or item['semantic_status']!='not_reviewed':
                    raise ReportInvalid('REPORT_CLAIM_STATUS_INVALID')
            for item in sequence(obj['hypotheses'],8):
                shape(item,'proposal evidence_status semantic_status')
                from .contracts import hypothesis
                hypothesis(item['proposal'])
                if item['evidence_status'] not in ('pending_verification','support_links_recorded','counter_links_recorded','mixed_links_recorded') or item['semantic_status']!='not_reviewed':
                    raise ReportInvalid('REPORT_HYPOTHESIS_PROMOTION_FORBIDDEN')
            for item in sequence(obj['conflicts'],8):
                shape(item,'proposal status semantic_status')
                from .contracts import conflict
                conflict(item['proposal'])
                if item['status']!='unresolved_candidate' or item['semantic_status']!='not_reviewed':raise ReportInvalid('REPORT_CONFLICT_INVALID')
            for gap in sequence(obj['unresolved_questions'],128):text(gap)
            shape(obj['conclusion'],'kind investigation_outcome confirmed_root_causes semantic_review')
            conclusion=obj['conclusion']
            if (conclusion['kind'] not in ('insufficient_evidence','undetermined') or
                conclusion['investigation_outcome']!='insufficient_evidence' or conclusion['confirmed_root_causes']!=[] or
                conclusion['semantic_review']!='not_performed'):
                raise ReportInvalid('REPORT_ROOT_CAUSE_CONFIRMATION_FORBIDDEN')
            if obj['uncertainty']!=UNCERTAINTIES:raise ReportInvalid('REPORT_UNCERTAINTY_REQUIRED')
            object.__setattr__(self,'_encoded',encoded)
        except ReportInvalid:raise
        except (InvalidInput,DecisionError,KeyError,TypeError,ValueError) as exc:
            raise ReportInvalid('REPORT_SCHEMA_INVALID') from exc

    @property
    def payload(self):return json.loads(self._encoded)

    def dumps(self):return self._encoded


def hypothesis_status(proposal):
    if proposal['support_refs'] and proposal['counter_refs']:return 'mixed_links_recorded'
    if proposal['support_refs']:return 'support_links_recorded'
    if proposal['counter_refs']:return 'counter_links_recorded'
    return 'pending_verification'
