"""Bounded task-evidence queries. No corpus search, embeddings or source-file I/O."""
from dataclasses import dataclass
import hashlib
import json

from ..domain.errors import Conflict, InvalidInput, InvalidState, NotFound
from ..domain.types import canonical_json, content_hash, identifier, integer
from ..persistence.repositories import get_task, live_task, event
from ..runtime.checkpoints import CheckpointError
from ..runtime.decisions import strict_json, DecisionError
from ..runtime.storage import guard_owner
from .case_bundle import CaseBundle, MANIFEST, validate_scope
from .contracts import digest, key, shape, text


POLICY = 'evidence-order-v1'
MAX_SCAN = 512


@dataclass(frozen=True)
class EvidenceFilter:
    project_id: str
    snapshot_id: str
    build_id: str | None = None
    config_id: str | None = None
    run_id: str | None = None
    request_id: str | None = None
    time_start_us: int | None = None
    time_end_us: int | None = None
    clock_domain: str | None = None

    def __post_init__(self):
        identifier(self.project_id, 'project'); digest(self.snapshot_id)
        for name in ('build_id','config_id','run_id','request_id','clock_domain'):
            if getattr(self,name) is not None:
                key(getattr(self,name))
        values=(self.time_start_us,self.time_end_us,self.clock_domain)
        if any(v is not None for v in values):
            if any(v is None for v in values):
                raise InvalidInput('time filter requires range and clock domain')
            integer(self.time_start_us,'time start');integer(self.time_end_us,'time end')
            if self.time_start_us>self.time_end_us:
                raise InvalidInput('reversed evidence time window')

    @property
    def payload(self):
        from dataclasses import asdict
        return asdict(self)


@dataclass(frozen=True)
class InvestigationFocus:
    question_terms: tuple[str,...] = ()
    hypothesis_ids: tuple[str,...] = ()
    conflict_ids: tuple[str,...] = ()
    required_refs: tuple[str,...] = ()
    counter_refs: tuple[str,...] = ()

    def __post_init__(self):
        for name,maximum,validator in (('question_terms',8,lambda v:text(v,maximum=128)),
                ('hypothesis_ids',8,key),('conflict_ids',8,key),('required_refs',32,digest),('counter_refs',32,digest)):
            value=getattr(self,name)
            if type(value) is not tuple or len(value)>maximum:
                raise InvalidInput('focus must use bounded immutable tuples')
            for item in value:validator(item)
            if len(set(value))!=len(value):raise InvalidInput('duplicate focus item')

    @property
    def payload(self):
        from dataclasses import asdict
        return json.loads(canonical_json(asdict(self)))


def owned(conn,task_id,project_id):
    task=get_task(conn,task_id,project_id)
    cfg=conn.execute('SELECT body_json FROM runtime_configs WHERE task_id=?',(task_id,)).fetchone()
    policy=conn.execute('SELECT * FROM investigation_tasks WHERE task_id=?',(task_id,)).fetchone()
    tool=conn.execute('SELECT * FROM task_tool_policy WHERE task_id=?',(task_id,)).fetchone()
    if not cfg or not policy or not tool or json.loads(cfg[0]).get('investigation_protocol')!='investigation-v1':
        raise InvalidState('investigation-v1 is required')
    case=conn.execute('SELECT manifest_json FROM investigation_cases WHERE case_id=?',(policy['case_id'],)).fetchone()
    bundle=CaseBundle(json.loads(case[0]))
    if bundle.case_id!=policy['case_id']:
        raise CheckpointError('case hash mismatch')
    snapshot=conn.execute('SELECT * FROM snapshots WHERE snapshot_id=? AND project_id=?',(tool['snapshot_id'],project_id)).fetchone()
    if not snapshot or content_hash(json.loads(snapshot['manifest_json']))!=snapshot['manifest_hash'] or json.loads(snapshot['manifest_json'])['files']!=bundle.snapshot_entries:
        raise CheckpointError('case/snapshot integrity mismatch')
    return task,policy,tool,bundle


def original(conn,task_id,project_id,evidence_id,bundle=None):
    """Revalidate acquired original content and every source locator column."""
    if bundle is None:_,_,_,bundle=owned(conn,task_id,project_id)
    row=conn.execute('SELECT e.* FROM task_evidence a JOIN evidence e USING(evidence_id) '
        'JOIN task_tool_policy p ON p.task_id=a.task_id AND p.project_id=e.project_id AND p.snapshot_id=e.snapshot_id '
        'WHERE a.task_id=? AND e.project_id=? AND e.evidence_id=?',(task_id,project_id,evidence_id)).fetchone()
    if not row:raise NotFound('evidence not acquired by this task')
    try:
        payload=json.loads(row['payload_json'])
        if payload.get('version')!='evidence-v1' or content_hash(payload)!=evidence_id or hashlib.sha256(row['content'].encode()).hexdigest()!=row['view_hash']:
            raise CheckpointError('evidence content/hash mismatch')
        for field in ('project_id','snapshot_id','source_kind','source_hash','view_hash','start_line','end_line','start_byte','end_byte','content','policy_version'):
            if payload[field]!=row[field]:raise CheckpointError('evidence locator mismatch')
        if payload['path']!=row['source_path'] or len(row['content'].encode())!=row['end_byte']-row['start_byte']:
            raise CheckpointError('evidence range mismatch')
        artifact=bundle.payload['artifacts'].get(row['source_path'])
        if row['source_path']==MANIFEST:
            artifact=dict(bundle.snapshot_entries[MANIFEST],scope=dict.fromkeys(('build_id','config_id','run_id','request_id')),origin='semantics')
        if not artifact or artifact['hash']!=row['source_hash'] or artifact['kind']!=row['source_kind']:
            raise CheckpointError('evidence source not in case')
        return dict(row),artifact
    except (ValueError,TypeError,KeyError) as exc:
        raise CheckpointError('invalid persisted evidence') from exc


def metadata(row,artifact,manifest):
    result=dict(artifact['scope'],event_time_us=None,clock_domain=None,origin=artifact['origin'])
    try:
        record=strict_json(row['content'],max_bytes=8192,max_depth=8,max_nodes=2048)
    except DecisionError:
        record=None
    if type(record) is dict and row['source_kind'] in ('log','experiment'):
        for name in ('build_id','config_id','run_id','request_id'):
            if record.get(name) is not None:
                key(record[name])
                if result[name] is not None and result[name]!=record[name]:
                    raise CheckpointError('SOURCE_ASSOCIATION_CONFLICT')
                result[name]=record[name]
        if result['request_id'] is not None:
            request=next((r for r in manifest['requests'] if r['request_id']==result['request_id']),None)
            if not request:raise CheckpointError('SOURCE_ASSOCIATION_CONFLICT')
            if result['run_id'] is not None and result['run_id']!=request['run_id']:
                raise CheckpointError('SOURCE_ASSOCIATION_CONFLICT')
            result['run_id']=request['run_id']
        if result['run_id'] is not None:
            run=next((r for r in manifest['runs'] if r['run_id']==result['run_id']),None)
            if not run:raise CheckpointError('SOURCE_ASSOCIATION_CONFLICT')
            for name in ('build_id','config_id'):
                if result[name] is not None and result[name]!=run[name]:raise CheckpointError('SOURCE_ASSOCIATION_CONFLICT')
                result[name]=run[name]
        # UTC log timestamp and explicit clock-domain observations are separate.
        if row['source_kind']=='log' and 'timestamp_us' in record:
            integer(record['timestamp_us'],'event timestamp')
            result.update(event_time_us=record['timestamp_us'],clock_domain='utc')
        elif record.get('origin') in ('synthetic_simulation','local_loopback') and 'value_us' in record and 'clock_domain' in record:
            integer(record['value_us'],'event timestamp');key(record['clock_domain'])
            if record['origin']!=artifact['origin']:raise CheckpointError('SOURCE_ASSOCIATION_CONFLICT')
            result.update(event_time_us=record['value_us'],clock_domain=record['clock_domain'])
    validate_scope(manifest,{k:result[k] for k in ('build_id','config_id','run_id','request_id')})
    return result


def roles_for(proposal,focus,acquired):
    roles={ref:{'required'} for ref in focus.required_refs}
    def add(ref,role):roles.setdefault(ref,set()).add(role)
    for ref in focus.counter_refs:add(ref,'counter')
    hypotheses={h['hypothesis_id']:h for h in proposal['hypotheses']}
    conflicts={c['conflict_id']:c for c in proposal['conflicts']}
    if not set(focus.hypothesis_ids)<=hypotheses.keys() or not set(focus.conflict_ids)<=conflicts.keys():
        raise InvalidInput('focus refers to unknown investigation state')
    chosen_h=set(focus.hypothesis_ids) or hypotheses.keys()
    for identity,h in hypotheses.items():
        # Counterevidence from ANY unresolved hypothesis remains mandatory.
        for ref in h['counter_refs']:add(ref,'counter')
        if identity in chosen_h:
            for ref in h['support_refs']:add(ref,'support')
    claims={c['claim_id']:c for c in proposal['claims']}
    for identity in (set(focus.conflict_ids) or conflicts.keys()):
        for claim_id in conflicts[identity]['claim_ids']:add(claims[claim_id]['evidence_id'],'conflict')
    if not set(roles)<=set(acquired):raise InvalidInput('required evidence has not been acquired')
    return {ref:sorted(value) for ref,value in roles.items()}


def match(meta,filters):
    unknown=False
    for name in ('build_id','config_id','run_id','request_id'):
        value=filters.get(name)
        if value is not None:
            if meta[name] is None:unknown=True
            elif meta[name]!=value:return 'filtered'
    if filters['time_start_us'] is not None:
        if meta['event_time_us'] is None or meta['clock_domain'] is None:unknown=True
        elif meta['clock_domain']!=filters['clock_domain'] or not filters['time_start_us']<=meta['event_time_us']<=filters['time_end_us']:
            return 'filtered'
    return 'metadata_unknown' if unknown else 'matched'


def rank(evidence_id,content,roles,terms):
    kinds=set(roles)
    hits=sum(term.casefold() in content.casefold() for term in terms)
    return [int(not kinds),int('counter' not in kinds),int('conflict' not in kinds),
            int('support' not in kinds),-hits,evidence_id]


class EvidenceQueryRepository:
    def __init__(self,db):self.db=db

    def search(self,command_id,task_id,project_id,filters,*,focus=InvestigationFocus(),page_size=20):
        if not isinstance(filters,EvidenceFilter) or not isinstance(focus,InvestigationFocus):raise InvalidInput('typed evidence query required')
        integer(page_size,'page size',minimum=1)
        if page_size>100:raise InvalidInput('query page limit')
        payload=dict(task=task_id,project=project_id,filters=filters.payload,focus=focus.payload,page_size=page_size)
        def operation(conn):
            task,policy,tool,bundle=owned(conn,task_id,project_id)
            live_task(self.db,task);guard_owner(self.db,conn,task)
            if filters.project_id!=project_id or filters.snapshot_id!=tool['snapshot_id']:
                raise InvalidInput('query scope outside task authorization')
            ids=[r[0] for r in conn.execute('SELECT evidence_id FROM task_evidence WHERE task_id=? ORDER BY evidence_id LIMIT ?', (task_id,MAX_SCAN+1))]
            if len(ids)>MAX_SCAN:raise InvalidInput('EVIDENCE_QUERY_SCAN_LIMIT')
            revision=conn.execute('SELECT payload_json FROM investigation_revisions WHERE task_id=? AND revision=?',(task_id,policy['head_revision'])).fetchone()
            proposal=json.loads(revision[0])
            if content_hash(proposal)!=policy['head_hash']:raise CheckpointError('investigation head mismatch')
            roles=roles_for(proposal,focus,ids)
            items=[]
            for eid in ids:
                row,artifact=original(conn,task_id,project_id,eid,bundle)
                meta=metadata(row,artifact,bundle.payload)
                disposition=match(meta,filters.payload)
                order=rank(eid,row['content'],roles.get(eid,[]),focus.question_terms)
                items.append(dict(evidence_id=eid,metadata=meta,disposition=disposition,roles=roles.get(eid,[]),rank=order,
                    source_path=row['source_path'],source_hash=row['source_hash'],view_hash=row['view_hash'],
                    start_line=row['start_line'],end_line=row['end_line'],start_byte=row['start_byte'],end_byte=row['end_byte']))
            matched=sorted((v for v in items if v['disposition']=='matched'),key=lambda v:v['rank'])
            result_hash=content_hash([v['evidence_id'] for v in matched])
            query_id=content_hash(dict(payload,revision=policy['head_revision'],state_hash=policy['head_hash'],corpus_hash=content_hash(ids)))
            body=dict(version='task-evidence-query-v1',**payload,query_id=query_id,policy=POLICY,
                      revision=policy['head_revision'],state_hash=policy['head_hash'],corpus_hash=content_hash(ids),
                      scanned_count=len(ids),matched_count=len(matched),metadata_unknown_count=sum(v['disposition']=='metadata_unknown' for v in items),
                      result_hash=result_hash,scope='task_acquired_evidence_only',scan_complete=True,source_coverage='not_asserted')
            encoded=canonical_json(body)
            old=conn.execute('SELECT body_json FROM evidence_queries WHERE query_id=?',(query_id,)).fetchone()
            if not old:
                conn.execute('INSERT INTO evidence_queries VALUES(?,?,?,?,?,?)',(query_id,task_id,policy['head_revision'],encoded,content_hash(body),command_id))
                positions={v['evidence_id']:i for i,v in enumerate(matched)}
                for item in items:
                    conn.execute('INSERT INTO evidence_query_items VALUES(?,?,?,?,?,?)',(query_id,task_id,item['evidence_id'],positions.get(item['evidence_id']),canonical_json(item),content_hash(item)))
            elif old[0]!=encoded:raise Conflict('query identity changed')
            page=self._page(conn,task_id,query_id,0)
            event(self.db,conn,task_id,'evidence_query_completed',dict(query_id=query_id,scanned=len(ids),matched=len(matched),source_coverage='not_asserted'))
            return page
        return self.db.command(command_id,'query_task_evidence',payload,operation)

    def _load(self,conn,task_id,query_id):
        row=conn.execute('SELECT * FROM evidence_queries WHERE query_id=? AND task_id=?',(query_id,task_id)).fetchone()
        if not row:raise NotFound('query not owned by task')
        body=json.loads(row['body_json'])
        if content_hash(body)!=row['body_hash']:raise CheckpointError('query hash mismatch')
        project=conn.execute('SELECT project_id FROM tasks WHERE task_id=?',(task_id,)).fetchone()
        if body['task']!=task_id or body['project']!=project[0] or row['investigation_revision']!=body['revision']:
            raise CheckpointError('query task/revision association mismatch')
        identity={k:body[k] for k in ('task','project','filters','focus','page_size')}
        identity.update(revision=body['revision'],state_hash=body['state_hash'],corpus_hash=body['corpus_hash'])
        if content_hash(identity)!=query_id or body['query_id']!=query_id or body['policy']!=POLICY:
            raise CheckpointError('query identity/version mismatch')
        records=conn.execute('SELECT * FROM evidence_query_items WHERE query_id=? ORDER BY evidence_id',(query_id,)).fetchall()
        items=[json.loads(r['payload_json']) for r in records]
        if len(items)!=body['scanned_count'] or content_hash([v['evidence_id'] for v in items])!=body['corpus_hash']:
            raise CheckpointError('query scan membership mismatch')
        revision=conn.execute('SELECT payload_json,payload_hash FROM investigation_revisions WHERE task_id=? AND revision=?',(task_id,body['revision'])).fetchone()
        if not revision or revision['payload_hash']!=body['state_hash'] or content_hash(json.loads(revision[0]))!=body['state_hash']:
            raise CheckpointError('query investigation source changed')
        focus=InvestigationFocus(**{k:tuple(v) for k,v in body['focus'].items()})
        expected_roles=roles_for(json.loads(revision[0]),focus,[v['evidence_id'] for v in items])
        for item,record in zip(items,records):
            if content_hash(item)!=record['payload_hash'] or item['evidence_id']!=record['evidence_id']:
                raise CheckpointError('query item hash mismatch')
            if item['roles']!=expected_roles.get(item['evidence_id'],[]):raise CheckpointError('query protection roles changed')
        hits=sorted((v for v in items if v['disposition']=='matched'),key=lambda v:v['rank'])
        if content_hash([v['evidence_id'] for v in hits])!=body['result_hash'] or len(hits)!=body['matched_count']:
            raise CheckpointError('query ordering mismatch')
        positions={item['evidence_id']:n for n,item in enumerate(hits)}
        if any(r['hit_position']!=positions.get(r['evidence_id']) for r in records):raise CheckpointError('query hit positions mismatch')
        return body,items,hits

    def _page(self,conn,task_id,query_id,offset):
        body,items,hits=self._load(conn,task_id,query_id)
        size=body['page_size']
        if offset<0 or (offset>=len(hits) and offset!=0):raise InvalidInput('invalid query cursor')
        selected=hits[offset:offset+size]
        next_offset=offset+len(selected)
        cursor=dict(query_id=query_id,offset=next_offset,result_hash=body['result_hash']) if next_offset<len(hits) else None
        def result(selected):
            next_offset=offset+len(selected)
            cursor=dict(query_id=query_id,offset=next_offset,result_hash=body['result_hash']) if next_offset<len(hits) else None
            return dict(query_id=query_id,items=selected,coverage=dict(scope=body['scope'],scan_complete=True,source_coverage='not_asserted',
                scanned_count=body['scanned_count'],matched_count=len(hits),metadata_unknown_count=body['metadata_unknown_count'],
                scan_first=items[0]['evidence_id'] if items else None,scan_last=items[-1]['evidence_id'] if items else None,
                filters=body['filters'],offset=offset,returned=len(selected),complete=cursor is None,truncated=cursor is not None,
                returned_all_results=offset==0 and cursor is None,page_max_bytes=32768,next_cursor=cursor))
        page=result(selected)
        while len(json.dumps(page,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode())>32768:
            if len(selected)<=1:raise InvalidInput('EVIDENCE_QUERY_PAGE_LIMIT')
            selected=selected[:-1];page=result(selected)
        encoded=canonical_json(page)
        old=conn.execute('SELECT payload_json FROM evidence_query_pages WHERE query_id=? AND page_offset=?',(query_id,offset)).fetchone()
        if old and old[0]!=encoded:raise CheckpointError('immutable query page changed')
        if not old:conn.execute('INSERT INTO evidence_query_pages VALUES(?,?,?,?,?)',(query_id,task_id,offset,encoded,content_hash(page)))
        return page

    def page(self,command_id,task_id,project_id,cursor):
        shape(cursor,'query_id offset result_hash');digest(cursor['query_id']);digest(cursor['result_hash']);integer(cursor['offset'],'page offset')
        def operation(conn):
            get_task(conn,task_id,project_id)
            body,_,_=self._load(conn,task_id,cursor['query_id'])
            if body['result_hash']!=cursor['result_hash']:raise InvalidInput('cursor/query mismatch')
            return self._page(conn,task_id,cursor['query_id'],cursor['offset'])
        return self.db.command(command_id,'page_task_evidence',dict(task=task_id,project=project_id,cursor=cursor),operation)

    def inspect(self,task_id,project_id,query_id):
        """Frozen scan coverage, including filtered/unknown records and exact ranges."""
        with self.db.read() as conn:
            get_task(conn,task_id,project_id)
            body,items,_=self._load(conn,task_id,query_id)
            return dict(query=body,scanned_items=items)
