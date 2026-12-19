"""Bounded HTTP/1.1 to an operator-pinned endpoint; no runtime DNS threads.

Resolution and TLS context loading happen during explicit pre-loop prepare.
Redirects, proxies and dynamically supplied hosts are deliberately unsupported.
"""
import asyncio
from dataclasses import dataclass
import ipaddress
import socket
import ssl
import struct
import sys
import re
from urllib.parse import urlsplit


class HTTPFailure(Exception):
    pass


@dataclass(frozen=True)
class Response:
    status: int
    headers: dict
    body: bytes


class PreparedHTTP:
    def __init__(self, base_url, *, max_bytes=131072):
        parsed = urlsplit(base_url)
        if (parsed.scheme not in ('https', 'http') or not parsed.hostname or
                parsed.username or parsed.password or parsed.query or parsed.fragment or
                any(ord(char) < 33 or ord(char) > 126 for char in base_url)):
            raise ValueError('invalid configured endpoint')
        if parsed.scheme == 'http':
            try:
                local = ipaddress.ip_address(parsed.hostname).is_loopback
            except ValueError:
                local = parsed.hostname == 'localhost'
            if not local:
                raise ValueError('cleartext HTTP is restricted to loopback')
        self.host, self.port = parsed.hostname, parsed.port or (443 if parsed.scheme == 'https' else 80)
        self.prefix = parsed.path.rstrip('/')
        self.tls = parsed.scheme == 'https'
        self.max_bytes, self.addresses, self.context = max_bytes, None, None

    def prepare(self):
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            pass
        else:
            raise RuntimeError('HTTP endpoint preparation requires pre-loop host')
        if self.addresses is None:
            addresses = socket.getaddrinfo(self.host, self.port, type=socket.SOCK_STREAM)
            if not addresses:
                raise HTTPFailure('endpoint resolution failed')
            for _, _, _, _, address in addresses:
                ip = ipaddress.ip_address(address[0])
                ip = getattr(ip, 'ipv4_mapped', None) or ip
                if (ip.is_link_local or ip.is_multicast or ip.is_unspecified or
                        str(ip) == '169.254.169.254' or
                        (not self.tls and not ip.is_loopback)):
                    raise HTTPFailure('configured endpoint resolves to a forbidden address')
            self.context = ssl.create_default_context() if self.tls else None
            self.addresses = tuple(addresses)

    async def request(self, method, path, *, body=b'', headers=None, timeout=30):
        if self.addresses is None:
            raise HTTPFailure('endpoint not prepared')
        if (method not in ('GET', 'POST') or not path.startswith('/') or
                any(ord(c) < 33 or ord(c) > 126 or c == '#' for c in path) or len(body) > 65536):
            raise HTTPFailure('invalid HTTP request')
        sock, writer = None, None
        try:
            async with asyncio.timeout(timeout):
                loop = asyncio.get_running_loop()
                # Addresses are numeric and already resolved. Passing the
                # connected socket to open_connection cannot initiate DNS.
                # Try only pre-resolved addresses and only before any bytes
                # are sent. This cannot replay a partially processed request.
                for family, kind, proto, _, address in self.addresses:
                    sock = socket.socket(family, kind, proto)
                    sock.setblocking(False)
                    try:
                        await loop.sock_connect(sock, address)
                        break
                    except OSError:
                        sock.close()
                        sock = None
                if sock is None:
                    raise HTTPFailure('endpoint connection failed')
                reader, writer = await asyncio.open_connection(sock=sock, ssl=self.context,
                    server_hostname=self.host if self.tls else None, limit=16384)
                sock = None  # Stream now owns the socket.
                host = f'[{self.host}]' if ':' in self.host else self.host
                fields = {'Host': f'{host}:{self.port}', 'Connection': 'close',
                          'Accept': 'application/json', 'Content-Type': 'application/json',
                          'Content-Length': str(len(body))}
                for key, value in (headers or {}).items():
                    if key.lower() in ('host', 'content-length', 'connection') or any(
                            c in str(key) + str(value) for c in ('\r', '\n')):
                        raise HTTPFailure('invalid configured HTTP header')
                    fields[key] = value
                wire = f'{method} {self.prefix}{path} HTTP/1.1\r\n'
                wire += ''.join(f'{key}: {value}\r\n' for key, value in fields.items()) + '\r\n'
                writer.write(wire.encode('ascii') + body)
                await writer.drain()
                first = await reader.readline()
                if not re.fullmatch(rb'HTTP/1\.[01] [1-5][0-9]{2} [\x20-\x7e]*\r\n', first):
                    raise HTTPFailure('invalid HTTP status')
                parts = first.decode('ascii').split(' ', 2)
                status = int(parts[1])
                response_headers, size = {}, len(first)
                while True:
                    line = await reader.readline()
                    size += len(line)
                    if size > 16384 or not line:
                        raise HTTPFailure('invalid HTTP headers')
                    if line == b'\r\n':
                        break
                    key, separator, value = line.decode('ascii').partition(':')
                    key = key.lower()
                    if (not line.endswith(b'\r\n') or not separator or
                            not re.fullmatch(r"[!#$%&'*+.^_`|~0-9a-z-]+", key) or
                            any(ord(c) < 32 and c != '\t' or ord(c) == 127 for c in value[:-2])):
                        raise HTTPFailure('invalid HTTP headers')
                    if key in response_headers:
                        if key in ('content-length', 'transfer-encoding'):
                            raise HTTPFailure('ambiguous HTTP framing')
                        response_headers[key] += ', ' + value.strip()
                    else:
                        response_headers[key] = value.strip()
                if 'transfer-encoding' in response_headers:
                    if (parts[0] != 'HTTP/1.1' or response_headers['transfer-encoding'].lower() != 'chunked' or
                            'content-length' in response_headers):
                        raise HTTPFailure('unsupported HTTP framing')
                    chunks, total = [], 0
                    while True:
                        line = await reader.readline()
                        size += len(line)
                        if size > 65536 or not line:
                            raise HTTPFailure('HTTP chunk metadata limit')
                        token = line.split(b';', 1)[0].removesuffix(b'\r\n')
                        if not line.endswith(b'\r\n') or not re.fullmatch(rb'[0-9A-Fa-f]+', token):
                            raise HTTPFailure('invalid HTTP chunk length')
                        length = int(token, 16)
                        if length == 0:
                            while True:
                                trailer = await reader.readline()
                                size += len(trailer)
                                if not trailer or size > 65536:
                                    raise HTTPFailure('HTTP trailer limit')
                                if trailer == b'\r\n':
                                    break
                                key, sep, _ = trailer.partition(b':')
                                if (not trailer.endswith(b'\r\n') or not sep or
                                        not re.fullmatch(rb"[!#$%&'*+.^_`|~0-9a-z-]+", key.lower()) or
                                        key.lower() in (b'content-length', b'transfer-encoding')):
                                    raise HTTPFailure('invalid HTTP trailer')
                            raw = b''.join(chunks)
                            break
                        total += length
                        if length < 0 or total > self.max_bytes:
                            raise HTTPFailure('HTTP response limit exceeded')
                        chunks.append(await reader.readexactly(length))
                        if await reader.readexactly(2) != b'\r\n':
                            raise HTTPFailure('invalid HTTP chunk')
                elif 'content-length' in response_headers:
                    if not re.fullmatch(r'[0-9]+', response_headers['content-length']):
                        raise HTTPFailure('invalid HTTP content length')
                    length = int(response_headers['content-length'])
                    if length < 0 or length > self.max_bytes:
                        raise HTTPFailure('HTTP response limit exceeded')
                    raw = await reader.readexactly(length)
                else:
                    chunks, total = [], 0
                    while True:
                        chunk = await reader.read(min(8192, self.max_bytes + 1 - total))
                        if not chunk:
                            break
                        chunks.append(chunk)
                        total += len(chunk)
                        if total > self.max_bytes:
                            raise HTTPFailure('HTTP response limit exceeded')
                    raw = b''.join(chunks)
                return Response(status, response_headers, raw)
        except asyncio.CancelledError:
            # A FIN can mean a client still expects the reply after SHUT_WR.
            # For a cancelled Linux loopback inference, signal an abort instead.
            # This is not proof the remote operation never ran.
            if (writer is not None and not self.tls and sys.platform.startswith('linux') and
                    method == 'POST' and path == '/chat/completions'):
                stream = writer.get_extra_info('socket')
                if stream is not None:
                    try:
                        stream.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
                    except OSError:
                        pass  # Peer already closed or the socket option isn't available.
                    else:
                        writer.transport.abort()
            raise
        except (ValueError, UnicodeError, OSError, asyncio.IncompleteReadError) as exc:
            raise HTTPFailure('HTTP exchange failed') from None
        finally:
            if writer is not None:
                writer.close()
                # Local close owns all socket resources; no detached request
                # or remote-inference retry is manufactured by cancellation.
                try:
                    async with asyncio.timeout(1):
                        await writer.wait_closed()
                except (TimeoutError, OSError):
                    writer.transport.abort()
                except BaseException:
                    writer.transport.abort()
                    raise
            if sock is not None:
                sock.close()
