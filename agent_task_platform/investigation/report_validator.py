"""Independent deterministic gate. Does not call the generator or any model judge."""
from ..domain.types import content_hash
from .report_contracts import FinalReport,ReportInvalid,GATE
from .report_sources import sources,unresolved,conclusion_kind


def validate(conn,task_id,project_id,payload):
    report=FinalReport(payload).payload
    source=sources(conn,task_id,project_id)
    if report['task_id']!=task_id or report['project_id']!=project_id or report['scope']!=source['scope']:
        raise ReportInvalid('REPORT_SCOPE_MISMATCH')
    if report['investigation_revision']!=source['revision'] or report['snapshot_hash']!=source['snapshot']['payload_hash']:
        raise ReportInvalid('REPORT_STALE_REVISION')
    proposal=source['proposal'];citations=source['citations']
    supplied={c['evidence_id']:c for c in report['evidence']}
    if len(supplied)!=len(report['evidence']) or set(supplied)!=set(citations):raise ReportInvalid('REPORT_EVIDENCE_SET_INVALID')
    for identity,expected_citation in citations.items():
        actual=supplied[identity]
        if actual['source_hash']!=expected_citation['source_hash'] or actual['view_hash']!=expected_citation['view_hash']:
            raise ReportInvalid('REPORT_EVIDENCE_HASH_MISMATCH')
        if any(actual[k]!=expected_citation[k] for k in ('start_line','end_line','start_byte','end_byte')):
            raise ReportInvalid('REPORT_EVIDENCE_RANGE_MISMATCH')
        if actual!=expected_citation:raise ReportInvalid('REPORT_EVIDENCE_SOURCE_MISMATCH')
    facts={v['claim_id']:v for v in report['facts']}
    if len(facts)!=len(report['facts']):raise ReportInvalid('REPORT_DUPLICATE_CLAIM')
    expected={v['claim_id']:v for v in proposal['claims'] if source['checks'][v['claim_id']].result=='pass'}
    if set(facts)!=set(expected):raise ReportInvalid('REPORT_FACT_COVERAGE_MISMATCH')
    for identity,claim in expected.items():
        fact=facts[identity]
        if fact['evidence_refs']!=[claim['evidence_id']]:raise ReportInvalid('REPORT_CLAIM_EVIDENCE_RELATION_INVALID')
        if any(ref not in citations for ref in fact['evidence_refs']):raise ReportInvalid('REPORT_EVIDENCE_NOT_ACQUIRED')
        if (fact['pointer']!=claim['pointer'] or type(fact['value']) is not type(claim['value']) or fact['value']!=claim['value'] or fact['source_scope']!=claim['scope']):
            raise ReportInvalid('REPORT_FIELD_RELATION_INVALID')
    claims={v['proposal']['claim_id']:v for v in report['claim_proposals']}
    if len(claims)!=len(report['claim_proposals']) or set(claims)!={c['claim_id'] for c in proposal['claims']}:
        raise ReportInvalid('REPORT_CLAIM_COVERAGE_MISMATCH')
    for c in proposal['claims']:
        entry=claims[c['claim_id']]
        if entry['proposal']!=c or entry['field_check']!=source['checks'][c['claim_id']].result:
            raise ReportInvalid('REPORT_CLAIM_PROPOSAL_MISMATCH')
    hypotheses={v['proposal']['hypothesis_id']:v for v in report['hypotheses']}
    if len(hypotheses)!=len(report['hypotheses']) or set(hypotheses)!={h['hypothesis_id'] for h in proposal['hypotheses']}:
        raise ReportInvalid('REPORT_HYPOTHESIS_COVERAGE_MISMATCH')
    for h in proposal['hypotheses']:
        entry=hypotheses[h['hypothesis_id']];p=entry['proposal']
        if p['support_refs']!=h['support_refs'] or p['counter_refs']!=h['counter_refs']:
            raise ReportInvalid('REPORT_SUPPORT_COUNTER_RELATION_INVALID')
        if p['unverified_premises']!=h['unverified_premises'] or p['next_validation']!=h['next_validation']:
            raise ReportInvalid('REPORT_HYPOTHESIS_VALIDATION_INCOMPLETE')
        if p!=h:raise ReportInvalid('REPORT_HYPOTHESIS_PROPOSAL_MISMATCH')
        support,counter=bool(h['support_refs']),bool(h['counter_refs'])
        status='mixed_links_recorded' if support and counter else 'support_links_recorded' if support else 'counter_links_recorded' if counter else 'pending_verification'
        if entry['evidence_status']!=status:raise ReportInvalid('REPORT_SUPPORT_STATUS_INVALID')
        if any(ref not in citations for ref in h['support_refs']+h['counter_refs']):raise ReportInvalid('REPORT_EVIDENCE_NOT_ACQUIRED')
    conflicts={v['proposal']['conflict_id']:v for v in report['conflicts']}
    if len(conflicts)!=len(report['conflicts']) or set(conflicts)!={c['conflict_id'] for c in proposal['conflicts']}:
        raise ReportInvalid('REPORT_CONFLICT_COVERAGE_MISMATCH')
    for c in proposal['conflicts']:
        if conflicts[c['conflict_id']]['proposal']!=c:raise ReportInvalid('REPORT_CONFLICT_RELATION_INVALID')
    if report['unresolved_questions']!=unresolved(source):raise ReportInvalid('REPORT_UNRESOLVED_QUESTIONS_OMITTED')
    if report['conclusion']['kind']!=conclusion_kind(source):raise ReportInvalid('REPORT_CONCLUSION_UNCERTAINTY_MISMATCH')
    # Full original references are separately projected in the staged candidate.
    return dict(validator=GATE,valid=True,semantic_review='not_performed',causal_confirmation=False,
                investigation_revision=source['revision'],snapshot_hash=source['snapshot']['payload_hash'],
                report_hash=content_hash(report),evidence_count=len(citations),source_context_version=source['context_version'],
                citations_hash=content_hash(list(citations.values()))),source
