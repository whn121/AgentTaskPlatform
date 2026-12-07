"""Trusted control-side broker client. Never falls back to local execution."""
import os
import socket
import struct

from . import layout
from .protocol import IsolationError, receive, send


class BrokerClient:
    def __init__(self):
        if (os.getuid(), os.getgid(), os.getgroups()) != (997, 989, []):
            raise IsolationError('CONTROL_IDENTITY_REQUIRED')
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        self.sock.settimeout(10)
        try:
            self.sock.connect(str(layout.SOCKET))
            peer = struct.unpack('3i', self.sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
            if peer[1] != 0:
                raise IsolationError('ROOT_BROKER_PEER_REQUIRED')
        except BaseException:
            self.sock.close()
            raise

    def check(self):
        return self.request(dict(op='check'))

    def request(self, value):
        send(self.sock, value)
        result = receive(self.sock)
        if type(result) is not dict or result.get('ok') is not True:
            raise IsolationError('BROKER_REQUEST_REJECTED')
        return result

    def open(self, key, deadline, digest):
        send(self.sock, dict(op='open', run=key, deadline_at_us=deadline, digest=digest))
        result, fds = receive(self.sock, descriptors=None)
        try:
            if type(result) is not dict or result.get('ok') is not True or result.get('run') != key:
                raise IsolationError('BROKER_RUN_REJECTED')
            if result.get('state') == 'running' and len(fds) == 1:
                return socket.socket(fileno=fds.pop())
            if result.get('state') not in ('drained', 'scored') or fds:
                raise IsolationError('BROKER_RUN_REJECTED')
            return None
        finally:
            for fd in fds:
                os.close(fd)

    def drain(self):
        result = self.request(dict(op='drain'))
        proof = result.get('cleanup')
        if result.get('state') not in ('drained', 'scored') or type(proof) is not dict or proof.get('procs') != [] or proof.get('populated') != 0:
            raise IsolationError('CGROUP_CLEANUP_UNCONFIRMED')
        return proof

    def evaluate(self, report):
        return self.request(dict(op='evaluate', report=report))['result']

    def close(self):
        self.sock.close()  # Broker EOF is an independent cleanup trigger.
