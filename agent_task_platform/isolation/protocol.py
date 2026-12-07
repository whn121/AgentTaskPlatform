"""Length-bounded JSON over inherited AF_UNIX SOCK_SEQPACKET capabilities."""
import array
import json
import re
import socket

from ..runtime.decisions import strict_json

LIMIT = 262144
MODE = 'linux-uid-cgroup-v1'


class IsolationError(RuntimeError):
    pass


def exact(value, keys):
    if type(value) is not dict or set(value) != set(keys):
        raise IsolationError('IPC_SCHEMA_REJECTED')
    return value


def run_key(value):
    if type(value) is not str or not re.fullmatch('[0-9a-f]{64}', value):
        raise IsolationError('INVALID_RUN_KEY')
    return value


def send(sock, value, fds=()):
    raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
    if len(raw) > LIMIT:
        raise IsolationError('IPC_SIZE_REJECTED')
    ancillary = [(socket.SOL_SOCKET, socket.SCM_RIGHTS, array.array('i', fds))] if fds else []
    if sock.sendmsg([raw], ancillary) != len(raw):
        raise IsolationError('IPC_SHORT_SEND')


def receive(sock, *, descriptors=0):
    raw, anc, flags, _ = sock.recvmsg(LIMIT + 1, socket.CMSG_SPACE(8 * 4), socket.MSG_CMSG_CLOEXEC)
    fds = []
    for level, kind, data in anc:
        if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
            values = array.array('i')
            values.frombytes(data[:len(data) - len(data) % values.itemsize])
            fds.extend(values)
    try:
        if not raw:
            raise EOFError()
        if len(raw) > LIMIT or flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC) or (descriptors is not None and len(fds) != descriptors):
            raise IsolationError('IPC_SIZE_OR_FD_REJECTED')
        value = strict_json(raw.decode('utf-8'), max_bytes=LIMIT, max_depth=32, max_nodes=30000)
        return (value, fds) if descriptors is None or descriptors else value
    except BaseException:
        import os
        for fd in fds:
            os.close(fd)
        raise
