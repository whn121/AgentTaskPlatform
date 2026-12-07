"""PRIVATE test launcher. Never registered or selected by a model request."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[2]))
from agent_task_platform.tools import supervisor
mode=sys.argv.pop()
original=supervisor.subprocess.Popen

def probe(args,**kwargs):
    args=list(args)
    args[3]=str(Path(__file__).with_name('tool_probe_worker.py'))
    args.append(mode)
    return original(args,**kwargs)

supervisor.subprocess.Popen=probe
supervisor.main()
