"""Lifecycle-only broker double. Does NOT establish UID/cgroup isolation."""
import socket
from unittest.mock import Mock

from agent_task_platform.isolation.protocol import send

POLICY = dict(mode='linux-uid-cgroup-v1', deployment_digest='a' * 64)


class BrokerDouble:
    def __init__(self):
        self.channel, self.agent = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        self.agent.settimeout(2)
        self.run = None
        self.check = Mock(return_value=dict(digest=POLICY['deployment_digest']))
        self.open = Mock(side_effect=self._open)
        self.drain = Mock(side_effect=self.proof)
        self.evaluate = Mock(return_value=dict(status='not_scored'))
        self.close = Mock(side_effect=self.close_handles)
        send(self.agent, dict(kind='ready', uid=995, gid=988, groups=[]))

    def _open(self, run, deadline, digest):
        self.run = run
        return self.channel

    def proof(self):
        return dict(cgroup='/sys/fs/cgroup/atp-isolated/' + self.run, procs=[], populated=0)

    def close_handles(self):
        self.channel.close()
        self.agent.close()
