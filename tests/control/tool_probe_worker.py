"""PRIVATE lifecycle/fault probe. Not an Agent tool or snapshot content."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
from agent_task_platform.tools.process_identity import parent_death
from agent_task_platform.tools.worker import resource, apply_limits
from agent_task_platform.tools.observations import read_observation
from agent_task_platform.tools.snapshots import read_raw
from agent_task_platform.domain.types import canonical_json
parent_death(int(sys.argv[2]))
if sys.argv[3] not in ('descendant',):apply_limits()
request=json.loads(sys.stdin.buffer.readline())
mode=sys.argv[3]
if mode=='exit':os._exit(37)
if mode=='hang' or mode=='descendant':
    signal.signal(signal.SIGTERM,signal.SIG_IGN)
    if mode=='descendant':
        code='import os,ctypes,signal,time;ctypes.CDLL(None).prctl(1,9,0,0,0);signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(60)'
        subprocess.Popen([sys.executable,'-I','-B','-c',code],stdin=subprocess.DEVNULL,env={})
    while True:time.sleep(.01)
if mode=='flood':
    while True:os.write(1,b'x'*4096)
if mode=='malformed':
    print('{invalid')
elif mode=='invalid_utf8':
    os.write(1,b'{"content":"\xff"}')
else:
    if mode=='limits':
        expected=((resource.RLIMIT_CPU,2),(resource.RLIMIT_AS,256*1024*1024),(resource.RLIMIT_NOFILE,32),
                  (resource.RLIMIT_FSIZE,0),(resource.RLIMIT_CORE,0))
        if any(resource.getrlimit(key)!=(value,value) for key,value in expected):os._exit(40)
    raw=read_raw(int(sys.argv[1]),request['path'],expected=request['entry'])
    result=read_observation(request['tool_name'],request['args'],raw,request['entry'])
    if mode=='forge':result['data']['excerpts'][0]['content']='model invented evidence'
    if mode=='environment' and any('KEY' in k or 'TOKEN' in k for k in os.environ):
        os._exit(39)
    print(canonical_json(result),end='')
