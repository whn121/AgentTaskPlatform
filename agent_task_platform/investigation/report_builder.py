"""System generator: project verified source fields; retain all unreviewed proposals."""
from .report_contracts import FinalReport,PROTOCOL,UNCERTAINTIES,hypothesis_status
from .report_sources import unresolved,conclusion_kind


def build(source):
    proposal=source['proposal']
    facts=[dict(claim_id=c['claim_id'],kind='source_field_observation',pointer=c['pointer'],value=c['value'],
                evidence_refs=[c['evidence_id']],source_scope=c['scope'],semantic_status='not_reviewed')
           for c in proposal['claims'] if source['checks'][c['claim_id']].result=='pass']
    # There is intentionally no prose "fact": model text remains a proposal.
    return FinalReport(dict(protocol=PROTOCOL,task_id=source['task']['task_id'],project_id=source['task']['project_id'],
        investigation_revision=source['revision'],snapshot_hash=source['snapshot']['payload_hash'],scope=source['scope'],
        evidence=list(source['citations'].values()),facts=facts,
        claim_proposals=[dict(proposal=c,field_check=source['checks'][c['claim_id']].result,semantic_status='not_reviewed') for c in proposal['claims']],
        hypotheses=[dict(proposal=h,evidence_status=hypothesis_status(h),semantic_status='not_reviewed') for h in proposal['hypotheses']],
        conflicts=[dict(proposal=c,status='unresolved_candidate',semantic_status='not_reviewed') for c in proposal['conflicts']],
        unresolved_questions=unresolved(source),
        conclusion=dict(kind=conclusion_kind(source),investigation_outcome='insufficient_evidence',confirmed_root_causes=[],semantic_review='not_performed'),
        uncertainty=UNCERTAINTIES))
