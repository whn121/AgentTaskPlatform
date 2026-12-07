import os
import socket
import unittest

from agent_task_platform.isolation.protocol import IsolationError, LIMIT, exact, receive, run_key, send
from agent_task_platform.runtime.decisions import DecisionError


class ProtocolTests(unittest.TestCase):
    def setUp(self):
        self.left, self.right = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        self.addCleanup(self.left.close)
        self.addCleanup(self.right.close)

    def test_packet_roundtrip(self):
        send(self.left, dict(op='complete', text='公开输入'))
        self.assertEqual(receive(self.right), dict(op='complete', text='公开输入'))

    def test_oversized_packet_rejected_before_send(self):
        with self.assertRaises(IsolationError):
            send(self.left, dict(data='a' * LIMIT))

    def test_unknown_authority_fields_rejected(self):
        for field in ('uid', 'gid', 'path', 'command', 'sql', 'task', 'budget', 'deadline'):
            with self.subTest(field=field), self.assertRaises(IsolationError):
                exact(dict(op='drain', **{field: 'injected'}), ('op',))

    def test_nonobject_schema_rejected(self):
        for value in (None, [], 'evaluate', 0):
            with self.subTest(value=value), self.assertRaises(IsolationError):
                exact(value, ('op',))

    def test_duplicate_json_keys_rejected(self):
        self.left.sendmsg([b'{"op":"drain","op":"evaluate"}'])
        with self.assertRaises(DecisionError):
            receive(self.right)

    def test_invalid_utf8_rejected(self):
        self.left.sendmsg([b'\xff'])
        with self.assertRaises(UnicodeError):
            receive(self.right)

    def test_fd_capability_transfer_close_on_exec(self):
        read_fd, write_fd = os.pipe()
        try:
            send(self.left, dict(ok=True), (read_fd,))
            packet, fds = receive(self.right, descriptors=1)
            try:
                self.assertEqual(packet, dict(ok=True))
                self.assertFalse(os.get_inheritable(fds[0]))
                os.write(write_fd, b'x')
                self.assertEqual(os.read(fds[0], 1), b'x')
            finally:
                os.close(fds[0])
        finally:
            os.close(read_fd)
            os.close(write_fd)

    def test_unexpected_fd_is_rejected(self):
        with open('/dev/null') as stream:
            send(self.left, dict(op='drain'), (stream.fileno(),))
            with self.assertRaises(IsolationError):
                receive(self.right)

    def test_socket_eof_is_not_empty_cgroup_proof(self):
        self.left.close()
        with self.assertRaises(EOFError):
            receive(self.right)

    def test_run_keys_reject_path_traversal(self):
        for value in ('../private', '/sys/fs/cgroup', 'A' * 64, 'a' * 65, True):
            with self.subTest(value=value), self.assertRaises(IsolationError):
                run_key(value)
        self.assertEqual(run_key('a' * 64), 'a' * 64)
