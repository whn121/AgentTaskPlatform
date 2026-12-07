"""PRIVATE deployment entry: isolation receipt only, NOT a quality evaluator.

The existing repository has a conditional rubric, no executable quality scorer.
This entry intentionally returns not_scored; future scoring replaces this fixed,
root-pinned private program without exposing answers to the Agent.
"""
import os
import socket
import sys

sys.path.insert(0, '/opt/atp/code')
from agent_task_platform.domain.types import content_hash
from agent_task_platform.isolation.protocol import exact, receive, send, run_key


def main():
    if (os.getuid(), os.getgid(), os.getgroups()) != (994, 987, []):
        raise SystemExit(1)
    with socket.socket(fileno=int(sys.argv[1])) as sock:
        packet = exact(receive(sock), ('run', 'report'))
        run_key(packet['run'])
        # open(2) proves actual readability; no answer content is read/output.
        fd = os.open('/opt/atp/private/answer.json', os.O_RDONLY | os.O_NOFOLLOW)
        os.close(fd)
        send(sock, dict(version='isolation-receipt-v1', run=packet['run'], report_hash=content_hash(packet['report']),
                        status='not_scored', evaluator_uid=os.getuid()))


if __name__ == '__main__':
    main()
