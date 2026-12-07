import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from agent_task_platform.tools.contracts import REGISTRY, ToolError, safe_path
from agent_task_platform.tools.observations import read_observation, validate_observation
from agent_task_platform.tools.snapshots import digest, SnapshotRepository, read_raw, open_root
from agent_task_platform.persistence.database import Database
from agent_task_platform.persistence.repositories import TaskRepository
from agent_task_platform.domain.errors import InvalidInput


class ToolContractTests(unittest.TestCase):
    def test_all_tools_reject_missing_wrong_unknown_and_identity_fields(self):
        examples={'read_file':dict(path='code/a.cpp',start_line=1,end_line=2),
                  'read_config':dict(path='config/a.yaml',start_line=1,end_line=2),
                  'query_logs':dict(source='logs/a.jsonl',time_start=0,time_end=100,limit=10,request_id='r1')}
        for name,args in examples.items():
            self.assertEqual(REGISTRY.validate(name,args),args)
            for key in REGISTRY.schema(name)['required']:
                bad=dict(args);bad.pop(key)
                with self.subTest(tool=name,missing=key),self.assertRaises(ToolError):REGISTRY.validate(name,bad)
                bad=dict(args);bad[key]=True
                with self.subTest(tool=name,wrong=key),self.assertRaises(ToolError):REGISTRY.validate(name,bad)
            for key in ('project_id','snapshot_id','deadline','invocation_id','shell','extra'):
                with self.subTest(tool=name,inject=key),self.assertRaises(ToolError):REGISTRY.validate(name,args|{key:'bad'})
        with self.assertRaises(ToolError):REGISTRY.validate('shell',{})

    def test_32_named_forbidden_paths(self):
        cases=['../x','/etc/passwd','code/../../x','code/../x','code//x','code/./x','code/x/','code/\\x',
            '.env','code/.env','code/.git/config','private/answer.json','docs/PRD.md','tests/test_case.py',
            'config/credentials.json','config/secrets.yaml','config/password.txt','code/answers.md',
            'code/rubric.py','code/evaluator.py','code/fixture.py','code/expected.json','code/private.txt',
            'config/token.json','logs/secret.txt','code/\x00x','code/\nx','code/\tx','', 'x'*241,
            'observations/../answer.json','release/.hidden']
        self.assertEqual(len(cases),32)
        for i,path in enumerate(cases):
            with self.subTest(case_id=f'TP-{i+1:02d}'),self.assertRaises(ToolError):safe_path(path)

    def test_real_log_filter_by_time_and_request_and_literal(self):
        raw=b'{"timestamp_us":10,"request_id":"r1","message":"ok"}\n{"timestamp_us":20,"request_id":"r2","message":"timeout"}\n{"timestamp_us":30,"request_id":"r1","message":"timeout"}\n'
        entry=dict(kind='log',hash=digest(raw),size=len(raw))
        args=dict(source='logs/a.jsonl',time_start=15,time_end=40,limit=10,request_id='r1',keyword='timeout')
        result=read_observation('query_logs',args,raw,entry)
        self.assertEqual(len(result['data']['excerpts']),1)
        self.assertEqual(result['data']['excerpts'][0]['start_line'],3)
        self.assertIn('r1',result['data']['excerpts'][0]['content'])
        args['keyword']='.*'
        self.assertEqual(read_observation('query_logs',args,raw,entry)['data']['excerpts'],[])

    def test_all_tools_truncate_bound_output_and_reject_forged_response(self):
        for name in REGISTRY.names:
            with self.subTest(tool=name):
                if name=='query_logs':
                    raw=(''.join(json.dumps(dict(timestamp_us=i,request_id='r1',message='测'*300))+'\n' for i in range(50))).encode()
                    args=dict(source='logs/a.jsonl',time_start=0,time_end=100,request_id='r1',limit=100)
                    kind='log'
                else:
                    raw=('测'*1000+'\n').encode()
                    args=dict(path='config/a.yaml' if name=='read_config' else 'code/a.cpp',start_line=1,end_line=1)
                    kind='config' if name=='read_config' else 'code'
                entry=dict(kind=kind,hash=digest(raw),size=len(raw))
                result=read_observation(name,args,raw,entry)
                self.assertTrue(result['truncated'])
                self.assertLessEqual(len(json.dumps(result).encode()),8192)
                validate_observation(result,name,args,raw,entry)
                corrupted=json.loads(json.dumps(result));corrupted['data']['excerpts'][0]['content']='fabricated'
                with self.assertRaises(ToolError):validate_observation(corrupted,name,args,raw,entry)
                e=result['data']['excerpts'][0]
                self.assertEqual(e['end_byte']-e['start_byte'],len(e['content'].encode()))
                self.assertNotEqual(e['content'],raw.decode())

    def test_partial_utf8_line_can_be_continued_at_exact_offset(self):
        raw=('测'*1000+'\n').encode()
        entry=dict(kind='code',hash=digest(raw),size=len(raw))
        args=dict(path='code/a.cpp',start_line=1,end_line=1)
        pieces=[]
        while True:
            result=read_observation('read_file',args,raw,entry)
            pieces.append(result['data']['excerpts'][0]['content'])
            if not result['truncated']:break
            args['start_byte']=result['data']['next']['byte']
        self.assertEqual(''.join(pieces).encode(),raw)
        with self.assertRaises(ToolError):read_observation('read_file',args|{'start_byte':1},raw,entry)

    def test_log_partial_line_can_be_continued_without_widening_time_filter(self):
        raw=(json.dumps(dict(timestamp_us=10,request_id='r1',message='测'*1000),ensure_ascii=False)+'\n').encode()
        entry=dict(kind='log',hash=digest(raw),size=len(raw))
        args=dict(source='logs/a.jsonl',time_start=0,time_end=20,request_id='r1',limit=10)
        parts=[]
        while True:
            REGISTRY.validate('query_logs',args,{'logs/a.jsonl':entry})
            result=read_observation('query_logs',args,raw,entry)
            parts.append(result['data']['excerpts'][0]['content'])
            if not result['truncated']:break
            args.update(start_line=result['data']['next']['line'],start_byte=result['data']['next']['byte'])
        self.assertEqual(''.join(parts).encode(),raw)

    def test_invalid_log_schema_never_becomes_observation(self):
        for raw in (b'not JSON\n',b'{"timestamp_us":true,"request_id":"r1"}\n',b'{"request_id":"r1"}\n'):
            with self.subTest(raw=raw),self.assertRaises(ToolError):read_observation('query_logs',
                dict(source='logs/a.jsonl',time_start=0,time_end=100,request_id='r1',limit=10),raw,dict(kind='log',hash=digest(raw),size=len(raw)))


class SnapshotTests(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);self.source=self.root/'source';self.source.mkdir()
        self.db=Database(self.root/'test.db');self.addCleanup(self.db.close)
        TaskRepository(self.db).register_project('register','p')
        self.snapshots=SnapshotRepository(self.db)

    def test_independent_copy_stable_hash_and_explicit_review(self):
        p=self.source/'code/a.cpp';p.parent.mkdir();p.write_text('abc\n')
        with self.assertRaises(InvalidInput):self.snapshots.import_snapshot('no','p',self.source,self.root/'store',{'code/a.cpp':'code'})
        result=self.snapshots.import_snapshot('yes','p',self.source,self.root/'store',{'code/a.cpp':'code'},reviewed=True)
        snap=self.snapshots.get(result.result['snapshot_id'],'p')
        p.write_text('changed\n')
        self.assertEqual((Path(snap['root_ref'])/'code/a.cpp').read_text(),'abc\n')
        self.assertEqual((Path(snap['root_ref'])/'code/a.cpp').stat().st_mode & 0o222,0)

    def test_links_special_files_and_oversize_rejected(self):
        (self.source/'code').mkdir()
        outside=self.root/'outside.txt';outside.write_text('PRIVATE_OUTSIDE')
        cases=[('symlink',lambda p:p.symlink_to(outside)),('hardlink',lambda p:os.link(outside,p)),
               ('fifo',lambda p:os.mkfifo(p)),('large',lambda p:p.write_bytes(b'a'*1_048_577))]
        for label,make in cases:
            p=self.source/'code/a.cpp';make(p)
            try:
                with self.subTest(case=label),self.assertRaises(ToolError):self.snapshots.import_snapshot(label,'p',self.source,self.root/'store',{'code/a.cpp':'code'},reviewed=True)
            finally:p.unlink()

    def test_sensitive_canary_and_private_key_refused_without_persistence(self):
        (self.source/'config').mkdir()
        for content in ('password: synthetic_password_123','ATP_PRIVATE_CANARY_DO_NOT_EXPORT','-----BEGIN RSA PRIVATE KEY-----'):
            (self.source/'config/a.yaml').write_text(content)
            with self.subTest(content=content),self.assertRaises(ToolError):self.snapshots.import_snapshot('sensitive','p',self.source,self.root/'store',{'config/a.yaml':'config'},reviewed=True)
        with self.db.read() as conn:self.assertEqual(conn.execute('SELECT COUNT(*) FROM snapshots').fetchone()[0],0)

    def test_directory_symlink_and_hash_replacement_fail_closed(self):
        outside=self.root/'outside';outside.mkdir();(outside/'a.cpp').write_text('outside')
        (self.source/'code').symlink_to(outside,target_is_directory=True)
        with self.assertRaises(ToolError):self.snapshots.import_snapshot('dir-link','p',self.source,self.root/'store',{'code/a.cpp':'code'},reviewed=True)
        (self.source/'code').unlink();(self.source/'code').mkdir();p=self.source/'code/a.cpp';p.write_bytes(b'original')
        fd=open_root(self.source)
        try:
            entry=dict(hash=digest(b'original'),size=8)
            p.write_bytes(b'replaced')
            with self.assertRaises(ToolError):read_raw(fd,'code/a.cpp',expected=entry)
        finally:os.close(fd)
