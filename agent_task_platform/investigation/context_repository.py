"""Persisted context selection, refetch and reservation binding. Never dispatches."""
from dataclasses import asdict
import hashlib
import json

from ..domain.errors import BudgetExceeded, Conflict, InvalidInput, InvalidState, NotFound
from ..domain.types import canonical_json, content_hash, integer
from ..models.contracts import ModelProfile
from ..persistence.repositories import get_task, live_task, event
from ..runtime.checkpoints import CheckpointError
from ..runtime.context import restore_input
from ..runtime.storage import config, guard_owner
from ..tools.contracts import REGISTRY
from .context import candidates, encoded, view, POLICY
from .contracts import digest
from .query import EvidenceQueryRepository, owned, original


def packet(request):
    try:
        value=json.loads(request['messages'][1]['content'])
        if type(value) is not dict:raise CheckpointError('invalid evidence context data')
        result=value.get('evidence_context')
        if result is not None and (type(result) is not dict or result.get('version')!=POLICY):
            raise CheckpointError('unknown evidence context protocol')
        return result
    except (ValueError,TypeError,KeyError,IndexError) as exc:
        raise CheckpointError('invalid evidence context packet') from exc


def profile_guard(conn,task_id,profile,counter):
    if not isinstance(profile,ModelProfile):raise InvalidInput('frozen model profile required')
    cfg=config(conn,task_id);body=json.loads(cfg['body_json'])
    if body.get('investigation_protocol')!='investigation-v1' or body['profile']!=asdict(profile) or body['counter_fingerprint']!=counter.fingerprint:
        raise Conflict('context profile/counter mismatch')
    return cfg


def budget_snapshot(conn,task_id):
    return {r['resource']:dict(limit=r['limit_amount'],settled=r['settled_amount'],reserved=r['outstanding_reserved'],breached=r['breached'])
            for r in conn.execute('SELECT * FROM budget_balances WHERE task_id=? ORDER BY resource',(task_id,))}


def affordability(balances,profile,tokens,size):
    cost=profile.price.upper_bound(tokens,1024) if profile.price else None
    amounts=dict(model_attempts=1,input_tokens=tokens,input_bytes=size,output_tokens=1024,output_bytes=8192,cost_nano_usd=cost)
    for resource,amount in amounts.items():
        b=balances[resource]
        if b['breached']:return False
        if b['limit'] is not None and (amount is None or b['settled']+b['reserved']+amount>b['limit']):return False
    return True


class EvidenceContextRepository:
    def __init__(self,db):
        self.db=db
        self.queries=EvidenceQueryRepository(db)

    def preview(self,task_id,project_id,query_id,*,parent_id=None,reload_refs=()):
        """Pure deterministic candidates; trusted caller registers FakeTokenCounter fixtures.

        No counter/character heuristic is used here. create() measures complete
        requests with the already-frozen counter; preview grants no send authority.
        """
        digest(query_id)
        if type(reload_refs) is not tuple or len(reload_refs)>32 or len(set(reload_refs))!=len(reload_refs):
            raise InvalidInput('bounded immutable refetch references required')
        for ref in reload_refs:digest(ref)
        with self.db.read() as conn:
            task,policy,tool,bundle=owned(conn,task_id,project_id)
            query,items,hits=self.queries._load(conn,task_id,query_id)
            if query['revision']!=policy['head_revision'] or query['state_hash']!=policy['head_hash']:
                raise Conflict('query predates current investigation revision; request a new query')
            if parent_id is not None:
                parent=self._restore(conn,task_id,project_id,parent_id)
                if parent['body']['query_id']!=query_id:raise InvalidInput('refetch must use the parent frozen query')
                if not set(reload_refs)<={v['evidence_id'] for v in parent['mapping']}:
                    raise InvalidInput('refetch reference not in parent mapping')
            elif reload_refs:raise InvalidInput('refetch requires a parent selection')
            version=conn.execute('SELECT COALESCE(MAX(selection_version),0)+1 FROM evidence_context_selections WHERE task_id=?',(task_id,)).fetchone()[0]
            revision=json.loads(conn.execute('SELECT payload_json FROM investigation_revisions WHERE task_id=? AND revision=?',(task_id,policy['head_revision'])).fetchone()[0])
            if content_hash(revision)!=policy['head_hash']:raise CheckpointError('investigation state mismatch')
            plan=conn.execute('SELECT body_json FROM plans WHERE task_id=? ORDER BY plan_version DESC LIMIT 1',(task_id,)).fetchone()
            inp=json.loads(conn.execute('SELECT input_json FROM task_inputs WHERE task_id=?',(task_id,)).fetchone()[0])
            complete=[r[0] for r in conn.execute("SELECT b.step_label FROM tool_batches b WHERE b.task_id=? AND NOT EXISTS(SELECT 1 FROM tool_actions a WHERE a.decision_id=b.decision_id AND a.state!='completed') ORDER BY b.plan_version,b.step_label",(task_id,))]
            base=dict(scope=inp['prompt'],authorized_snapshot=tool['snapshot_id'],authorized_time_window=inp['time_window'],
                budget_limits=inp['budget'],deadline_at_us=task['deadline_at'],accepted_plan_proposal=json.loads(plan[0]) if plan else None,
                investigation_proposals=revision,focus=query['focus'],completed_steps=complete,tool_schemas=REGISTRY.definitions(),
                query_coverage={k:query[k] for k in ('filters','scanned_count','matched_count','metadata_unknown_count','scope','scan_complete','source_coverage')})
            if conn.execute('SELECT 1 FROM investigation_execution WHERE task_id=?',(task_id,)).fetchone():
                from .execution_state import feedback
                base['investigation_execution']=feedback(conn,task_id)
            relevant=sorted((v for v in items if v['disposition']=='matched' or v['roles'] or v['evidence_id'] in reload_refs),key=lambda v:v['rank'])
            entries=[]
            for item in relevant:
                row,artifact=original(conn,task_id,project_id,item['evidence_id'],bundle)
                entries.append((row,artifact,item['metadata'],item['roles'],item['disposition']!='matched'))
            options=candidates(base,entries,selection_version=version,query_id=query_id,parent_id=parent_id,reload_refs=reload_refs)
            return dict(selection_version=version,task_version=task['task_version'],query=query,options=options,
                        budget=budget_snapshot(conn,task_id),investigation_revision=policy['head_revision'],state_hash=policy['head_hash'],
                        plan_hash=content_hash(json.loads(plan[0])) if plan else None)

    def create(self,command_id,task_id,project_id,query_id,*,profile,counter,parent_id=None,reload_refs=()):
        if not isinstance(profile,ModelProfile):raise InvalidInput('model profile required')
        args=dict(task=task_id,project=project_id,query=query_id,parent=parent_id,reload=list(reload_refs),profile=asdict(profile),counter=counter.fingerprint)
        # Replay reads the original selection, even if current budgets/state changed.
        with self.db.read() as conn:
            get_task(conn,task_id,project_id)
            previous=conn.execute('SELECT result_json,input_hash FROM command_results WHERE command_id=?',(command_id,)).fetchone()
            if previous:
                expected=content_hash(dict(kind='create_evidence_context',payload=args))
                if previous['input_hash']!=expected:raise Conflict('command_id reused for different selection')
                selection=json.loads(previous['result_json'])['selection_id']
                self._restore(conn,task_id,project_id,selection)
                from ..persistence.commands import CommandReceipt
                return CommandReceipt(command_id,json.loads(previous['result_json']),True)
            profile_guard(conn,task_id,profile,counter)
        prepared=self.preview(task_id,project_id,query_id,parent_id=parent_id,reload_refs=reload_refs)
        limit=min(profile.input_soft_limit,profile.window_tokens-1024-profile.safety_tokens)
        if limit<=0:raise InvalidInput('CONTEXT_BUDGET_EXCEEDED')
        measured=[];chosen=None;pre_hash=None
        for index,candidate in enumerate(prepared['options']):
            if index==0:pre_hash=candidate.request_hash
            size=len(candidate.request_json.encode())
            if size>65536:
                measured.append(dict(mode=candidate.mode,request_hash=candidate.request_hash,bytes=size,tokens=None,reason='serialization_limit'))
                continue
            tokens=counter.count_input(candidate.request)
            integer(tokens,'counted context tokens')
            within=tokens<=limit
            affordable=affordability(prepared['budget'],profile,tokens,size)
            measured.append(dict(mode=candidate.mode,request_hash=candidate.request_hash,bytes=size,tokens=tokens,
                                 reason='fits' if within and affordable else 'window' if not within else 'ledger_budget'))
            if index==0 and tokens*5>=limit*4:
                # Threshold triggers local organization; it does not raise I.
                continue
            if within and affordable:
                chosen=(candidate,tokens,size)
                break
        if chosen is None:
            if any(m['reason']=='ledger_budget' for m in measured):raise BudgetExceeded('context exceeds remaining persistent budget')
            raise InvalidInput('CONTEXT_BUDGET_EXCEEDED')
        selected,tokens,size=chosen
        mapping=selected.mapping
        body=dict(version=POLICY,selection_version=prepared['selection_version'],query_id=query_id,
            investigation_revision=prepared['investigation_revision'],state_hash=prepared['state_hash'],
            source_plan_hash=prepared['plan_hash'],
            parent_id=parent_id,reload_refs=list(reload_refs),policy='deterministic-prefix-index-v1',mode=selected.mode,
            pre_hash=pre_hash,post_hash=selected.request_hash,
            mapping_hash=hashlib.sha256(selected.mapping_json.encode()).hexdigest(),
            input_tokens=tokens,input_bytes=size,input_limit=limit,compression_threshold_numerator=4,compression_threshold_denominator=5,
            counter_fingerprint=counter.fingerprint,measurement_count=len(measured),
            measurements_hash=hashlib.sha256(encoded(measured)).hexdigest(),source_coverage='not_asserted')
        selection_id=content_hash(dict(task=task_id,request_hash=selected.request_hash,mapping_hash=body['mapping_hash']))
        def operation(conn):
            task,policy,_,bundle=owned(conn,task_id,project_id)
            live_task(self.db,task);cfg=guard_owner(self.db,conn,task);profile_guard(conn,task_id,profile,counter)
            if task['task_version']!=prepared['task_version']:raise Conflict('task advanced during context compilation')
            if policy['head_revision']!=prepared['investigation_revision'] or policy['head_hash']!=prepared['state_hash']:
                raise Conflict('investigation advanced during context compilation')
            current=conn.execute('SELECT COALESCE(MAX(selection_version),0)+1 FROM evidence_context_selections WHERE task_id=?',(task_id,)).fetchone()[0]
            if current!=prepared['selection_version']:raise Conflict('context selection CAS failed')
            if not affordability(budget_snapshot(conn,task_id),profile,tokens,size):raise BudgetExceeded('remaining budget changed')
            for item in mapping:original(conn,task_id,project_id,item['evidence_id'],bundle)
            conn.execute('INSERT INTO evidence_context_selections VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                (selection_id,task_id,prepared['selection_version'],query_id,prepared['investigation_revision'],selected.request_json,
                 selected.request_hash,canonical_json(body),content_hash(body),counter.fingerprint,cfg['config_hash'],command_id))
            for item in mapping:
                conn.execute('INSERT INTO evidence_context_views VALUES(?,?,?,?,?,?)',(selection_id,task_id,item['evidence_id'],item['visibility'],canonical_json(item),content_hash(item)))
            for index,measurement in enumerate(measured):
                conn.execute('INSERT INTO evidence_context_measurements VALUES(?,?,?,?,?)',
                    (selection_id,task_id,index,canonical_json(measurement),content_hash(measurement)))
            for ref in reload_refs:
                event(self.db,conn,task_id,'evidence_refetched',dict(selection_id=selection_id,evidence_id=ref))
            event(self.db,conn,task_id,'evidence_context_saved',dict(selection_id=selection_id,selection_version=prepared['selection_version'],
                  request_hash=selected.request_hash,pre_hash=body['pre_hash'],mode=selected.mode))
            return dict(selection_id=selection_id,selection_version=prepared['selection_version'],request_hash=selected.request_hash)
        return self.db.command(command_id,'create_evidence_context',args,operation)

    def _restore(self,conn,task_id,project_id,selection_id):
        try:
            return self._restore_checked(conn,task_id,project_id,selection_id)
        except CheckpointError:
            raise
        except (ValueError,TypeError,KeyError,IndexError,AttributeError) as exc:
            raise CheckpointError('invalid persisted evidence context') from exc

    def _restore_checked(self,conn,task_id,project_id,selection_id):
        digest(selection_id)
        _,policy,_,bundle=owned(conn,task_id,project_id)
        row=conn.execute('SELECT * FROM evidence_context_selections WHERE task_id=? AND selection_id=?',(task_id,selection_id)).fetchone()
        if not row:raise NotFound('context selection not owned by task')
        body=json.loads(row['body_json']);request=json.loads(row['request_json'])
        if body.get('version')!=POLICY or body.get('policy')!='deterministic-prefix-index-v1':
            raise CheckpointError('unsupported evidence context policy/version')
        if content_hash(body)!=row['body_hash'] or content_hash(request)!=row['request_hash'] or body['post_hash']!=row['request_hash']:
            raise CheckpointError('persisted context hash mismatch')
        if content_hash(dict(task=task_id,request_hash=row['request_hash'],mapping_hash=body['mapping_hash']))!=selection_id:
            raise CheckpointError('context selection identity mismatch')
        records=conn.execute('SELECT * FROM evidence_context_views WHERE task_id=? AND selection_id=?',(task_id,selection_id)).fetchall()
        mappings={r['evidence_id']:json.loads(r['payload_json']) for r in records}
        for r in records:
            if content_hash(mappings[r['evidence_id']])!=r['payload_hash'] or mappings[r['evidence_id']]['visibility']!=r['visibility']:
                raise CheckpointError('context projection mapping changed')
        p=packet(request)
        if (p['selection_version']!=row['selection_version'] or p['query_id']!=row['query_id'] or p['parent_id']!=body['parent_id'] or
            body['selection_version']!=row['selection_version'] or body['investigation_revision']!=row['investigation_revision']):
            raise CheckpointError('context selection references disagree')
        views=p['views'];visible={v['evidence_id']:v for v in views}
        if len(visible)!=len(views) or set(visible)!={k for k,v in mappings.items() if v['visibility']!='omitted'}:
            raise CheckpointError('context visibility membership mismatch')
        query,items,_=self.queries._load(conn,task_id,row['query_id'])
        query_items={v['evidence_id']:v for v in items}
        for eid,item in mappings.items():
            source,artifact=original(conn,task_id,project_id,eid,bundle)
            frozen=query_items.get(eid)
            if not frozen or item['roles']!=frozen['roles'] or item['reloaded']!=(eid in body['reload_refs']):
                raise CheckpointError('context protection roles changed')
            if item['mandatory']!=(bool(frozen['roles']) or item['reloaded']):
                raise CheckpointError('context required evidence flag changed')
            expected=view(source,artifact,frozen['metadata'],frozen['roles'],'index_only' if item['visibility']=='omitted' else item['visibility'])
            expected['outside_query_filter']=frozen['disposition']!='matched'
            if item['source']!=expected['source'] or item['outside_query_filter']!=expected['outside_query_filter']:
                raise CheckpointError('context source metadata changed')
            s=item['source']
            if any(s[k]!=source[v] for k,v in (('source_hash','source_hash'),('view_hash','view_hash'),('path','source_path'),('start_line','start_line'),('end_line','end_line'),('start_byte','start_byte'),('end_byte','end_byte'))):
                raise CheckpointError('context source locator mismatch')
            if item['mandatory'] and item['visibility']!='full_excerpt':raise CheckpointError('required evidence was compressed away')
            if eid in visible:
                v=visible[eid]
                if content_hash(v)!=item['projection_hash'] or v!=expected:
                    raise CheckpointError('context projection mismatch')
                if v['visibility']=='full_excerpt' and v.get('content')!=source['content']:raise CheckpointError('context original content mismatch')
                if v['visibility']=='summary':
                    summary=v['derived_summary'];quote=summary['quote']
                    if not source['content'].startswith(quote) or summary['parent_evidence_id']!=eid or summary['complete'] is not False or hashlib.sha256(quote.encode()).hexdigest()!=summary['quote_hash']:
                        raise CheckpointError('invalid derived summary mapping')
        # Mapping order is the original model order plus ordered omitted suffix.
        if query['revision']!=row['investigation_revision'] or query['state_hash']!=body['state_hash']:
            raise CheckpointError('context investigation source mismatch')
        order={v['evidence_id']:v['rank'] for v in items}
        ordered=sorted(mappings.values(),key=lambda m:order[m['evidence_id']])
        from .context import encoded
        if hashlib.sha256(encoded(ordered)).hexdigest()!=body['mapping_hash']:
            raise CheckpointError('context mapping hash mismatch')
        measures=conn.execute('SELECT * FROM evidence_context_measurements WHERE task_id=? AND selection_id=? ORDER BY measurement_index',(task_id,selection_id)).fetchall()
        values=[json.loads(r['payload_json']) for r in measures]
        if (len(values)!=body['measurement_count'] or hashlib.sha256(encoded(values)).hexdigest()!=body['measurements_hash'] or
            any(content_hash(v)!=r['payload_hash'] for v,r in zip(values,measures))):
            raise CheckpointError('context budget measurements changed')
        cfg=config(conn,task_id)
        if row['config_hash']!=cfg['config_hash'] or row['counter_fingerprint']!=json.loads(cfg['body_json'])['counter_fingerprint']:
            raise CheckpointError('context model configuration changed')
        return dict(body=body,request=request,mapping=ordered,selection_id=selection_id)

    def restore(self,task_id,project_id,selection_id):
        with self.db.read() as conn:
            get_task(conn,task_id,project_id)
            saved=self._restore(conn,task_id,project_id,selection_id)
            return dict(**saved,model_input=restore_input(saved['request']))

    def refetch(self,command_id,task_id,project_id,selection_id,evidence_id):
        digest(evidence_id)
        def operation(conn):
            get_task(conn,task_id,project_id)
            saved=self._restore(conn,task_id,project_id,selection_id)
            if evidence_id not in {v['evidence_id'] for v in saved['mapping']}:raise NotFound('evidence absent from selection mapping')
            row,_=original(conn,task_id,project_id,evidence_id)
            event(self.db,conn,task_id,'evidence_refetched',dict(selection_id=selection_id,evidence_id=evidence_id,view_hash=row['view_hash']))
            return dict(evidence_id=evidence_id,**json.loads(row['payload_json']))
        return self.db.command(command_id,'refetch_task_evidence',dict(task=task_id,project=project_id,selection=selection_id,evidence=evidence_id),operation)

    def rehydrate(self,command_id,task_id,project_id,parent_id,refs,*,profile,counter):
        saved=self.restore(task_id,project_id,parent_id)
        return self.create(command_id,task_id,project_id,saved['body']['query_id'],profile=profile,counter=counter,
                           parent_id=parent_id,reload_refs=refs)


def bind(conn,task_id,context_version,request):
    """Called in the existing attempt/reservation transaction, never separately."""
    p=packet(request)
    if p is None:return False
    task=conn.execute('SELECT project_id FROM tasks WHERE task_id=?',(task_id,)).fetchone()
    row=conn.execute('SELECT selection_id FROM evidence_context_selections WHERE task_id=? AND selection_version=?',(task_id,p['selection_version'])).fetchone()
    if not row:raise CheckpointError('evidence context was not persisted before reservation')
    repo=EvidenceContextRepository(None)
    saved=repo._restore(conn,task_id,task['project_id'],row[0])
    current=conn.execute('SELECT head_revision FROM investigation_tasks WHERE task_id=?',(task_id,)).fetchone()
    if not current or current[0]!=saved['body']['investigation_revision']:
        raise CheckpointError('cannot dispatch a stale investigation context')
    plan=conn.execute('SELECT body_json FROM plans WHERE task_id=? ORDER BY plan_version DESC LIMIT 1',(task_id,)).fetchone()
    if saved['body']['source_plan_hash']!=(content_hash(json.loads(plan[0])) if plan else None):
        raise CheckpointError('cannot dispatch context from a stale plan')
    baseline=saved['request']
    if (set(request)!=set(baseline) or request['messages'][:len(baseline['messages'])]!=baseline['messages'] or
        any(request[k]!=baseline[k] for k in ('max_output_tokens','max_output_bytes','deadline_at_us'))):
        raise CheckpointError('request differs from persisted evidence context')
    inv=conn.execute('SELECT * FROM runtime_invocations WHERE task_id=? AND context_version=?',(task_id,context_version)).fetchone()
    if len(request['messages'])!=len(baseline['messages']):
        if not inv or inv['input_revision']!=1:raise CheckpointError('unbound context message suffix')
        correction=conn.execute("SELECT 1 FROM runtime_continuations WHERE task_id=? AND round_seq=? AND kind='correction' AND context_hash=?",
                                (task_id,inv['round_seq'],content_hash(request))).fetchone()
        if not correction:raise CheckpointError('unbound correction context')
    conn.execute('INSERT INTO evidence_context_bindings VALUES(?,?,?,?)',(task_id,context_version,row[0],content_hash(request)))
    for v in p['views']:
        if v['visibility']=='full_excerpt':
            conn.execute('INSERT INTO context_evidence VALUES(?,?,?,?,?)',(task_id,context_version,v['evidence_id'],'full_excerpt',v['source']['view_hash']))
    return True


def validate_binding(conn,task_id,context_version,request):
    row=conn.execute('SELECT * FROM evidence_context_bindings WHERE task_id=? AND context_version=?',(task_id,context_version)).fetchone()
    if packet(request) is None:
        if row:raise CheckpointError('context binding without evidence context')
        return
    if not row or content_hash(request)!=row['request_hash']:raise CheckpointError('missing or changed evidence context binding')
    project=conn.execute('SELECT project_id FROM tasks WHERE task_id=?',(task_id,)).fetchone()[0]
    saved=EvidenceContextRepository(None)._restore(conn,task_id,project,row['selection_id'])
    if (set(request)!=set(saved['request']) or request['messages'][:len(saved['request']['messages'])]!=saved['request']['messages'] or
        any(request[k]!=saved['request'][k] for k in ('max_output_tokens','max_output_bytes','deadline_at_us'))):
        raise CheckpointError('bound context request changed')
