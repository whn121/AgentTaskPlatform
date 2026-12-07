"""Private API-process kill probe; tools remain fixed exec subprocesses."""
import asyncio
import json
from pathlib import Path
import sys
from tool_support import ToolControl
from test_tools_processes import probe_launch

async def main():
    root,boundary=sys.argv[1:]
    seen=0
    async def hook(name,task):
        nonlocal seen
        if name=='tool_after_commit':seen+=1
        selected=(name==boundary and (name!='tool_after_commit' or seen==1))
        if boundary=='before_tool_handshake' and name=='tool_after_prepare':
            selected=True
        if selected:
            if boundary=='tool_after_start':
                process=json.loads(c.engine.tools.repo.current(task,'p')['process']['identity_json'])
                # Private hang probe has consumed the request and installed
                # pdeath/TERM handling before entering nanosleep. Merely sending
                # G is not evidence that the worker was still executing.
                async with asyncio.timeout(3):
                    while True:
                        try:
                            waiting=Path(f"/proc/{process['worker']['pid']}/wchan").read_text().strip()
                        except OSError:
                            raise AssertionError('worker exited before kill barrier') from None
                        if waiting=='hrtimer_nanosleep':break
                        await asyncio.sleep(.005)
            print('at-boundary',flush=True)
            await asyncio.Future()
    c=ToolControl(root,hook=hook)
    if boundary=='tool_after_start':
        with probe_launch('hang',first_only=True):await c.run()
    else:
        await c.run()
    raise RuntimeError('missing crash barrier')

if __name__=='__main__':asyncio.run(main())
