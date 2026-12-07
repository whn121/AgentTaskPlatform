"""Offline Agent decision executor. No database, broker socket or private FDs."""
import asyncio
from dataclasses import asdict
from pathlib import Path
import os
import socket
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from agent_task_platform.clock import SystemClock
from agent_task_platform.isolation.protocol import exact, receive, send, IsolationError
from agent_task_platform.models.contracts import AdapterFailure, ModelRequest, ModelResponse, Usage
from agent_task_platform.models.scripted import FakeModel, FakeStep, Fault
from agent_task_platform.runtime.context import restore_input


async def execute(sock):
    if (os.getuid(), os.getgid(), os.getgroups()) != (995, 988, []):
        raise IsolationError('AGENT_IDENTITY_INVALID')
    init = exact(receive(sock), ('op', 'steps'))
    if init['op'] != 'init' or type(init['steps']) is not list or len(init['steps']) > 12:
        raise IsolationError('IPC_SCHEMA_REJECTED')
    steps = []
    for value in init['steps']:
        exact(value, ('fault', 'response', 'delay_us', 'retry_after_us'))
        response = dict(value['response'])
        response['usage'] = Usage(**response['usage'])
        steps.append(FakeStep(Fault(value['fault']), ModelResponse(**response), value['delay_us'], value['retry_after_us']))
    fake = FakeModel(SystemClock(), tuple(steps))
    send(sock, dict(kind='ready', uid=os.getuid(), gid=os.getgid(), groups=os.getgroups()))
    while True:
        packet = exact(receive(sock), ('op', 'request'))
        if packet['op'] != 'complete':
            raise IsolationError('IPC_OPERATION_REJECTED')
        value = dict(packet['request'])
        value['input'] = restore_input(value['input'])
        request = ModelRequest(**value)
        try:
            result = await fake.complete(request, asyncio.Event())
            if not isinstance(result, ModelResponse):
                raise IsolationError('INVALID_FAKE_RESPONSE')
            send(sock, dict(kind='response', attempt=request.attempt_id, response=asdict(result)))
        except AdapterFailure as exc:
            send(sock, dict(kind='failure', attempt=request.attempt_id, failure=asdict(exc.failure)))


if __name__ == '__main__':
    with socket.socket(fileno=int(sys.argv[1])) as channel:
        asyncio.run(execute(channel))
