"""Private real-kill probe exercising the actual Runtime loop."""
import asyncio
import json
import os
from pathlib import Path
import sys

from loop_support import LoopControl


async def main():
    root, target = sys.argv[1:]
    async def hook(name, task):
        if name == target:
            print('at-boundary', flush=True)
            await asyncio.Future()
    c = LoopControl(root, hook=hook)
    original = c.fake.complete
    async def observed(request, cancel):
        result = await original(request, cancel)
        # Observer-only; never consulted by Runtime or budget reconciliation.
        with (Path(root) / 'capture.jsonl').open('a') as sink:
            sink.write(json.dumps({'attempt': request.attempt_id, 'action': request.logical_action_id}) + '\n')
            sink.flush()
            os.fsync(sink.fileno())
        return result
    c.fake.complete = observed
    if target == 't1_before_begin':
        def fault(phase, command):
            if phase == 'before_begin':
                # Identify prepare using its deterministic command derivation.
                snapshot = c.repo.snapshot(c.task, 'p')
                cp = snapshot['checkpoint']
                if cp:
                    invocation = c.engine.command(c.task, 'invocation', cp['revision'])
                    if command == c.engine.command(c.task, 'prepare', invocation):
                        print('at-boundary', flush=True)
                        sys.stdin.readline()
                        raise RuntimeError('parent must kill at barrier')
        c.db.fault_hook = fault
    await c.run()
    raise RuntimeError('expected kill barrier did not occur')


if __name__ == '__main__':
    asyncio.run(main())
