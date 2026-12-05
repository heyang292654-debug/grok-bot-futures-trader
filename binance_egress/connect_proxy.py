#!/usr/bin/env python3
"""Local-only HTTPS CONNECT proxy for Binance API egress.

Binds 127.0.0.1 only. Accepts CONNECT to an allowlist of Binance hosts
on port 443. Refuses every other method and destination. Intended to be
reached from the trading box through an SSH local forward, never from
the public internet.
"""
from __future__ import annotations

import select
import socket
import socketserver
import sys

LISTEN_HOST = "127.0.0.1"
LISTEN_PORT = 18080
ALLOWED_HOSTS = frozenset(
    {
        "fapi.binance.com",
        "api.binance.com",
        "fstream.binance.com",
        "stream.binance.com",
        "dstream.binance.com",
        "data-fapi.binance.com",
    }
)
ALLOWED_PORT = 443
CONNECT_TIMEOUT = 15
IDLE_TIMEOUT = 180
MAX_HEADER = 8192
HEADER_TIMEOUT = 30


def _send(sock: socket.socket, data: bytes) -> None:
    try:
        sock.sendall(data)
    except OSError:
        pass


def _recv_headers(sock: socket.socket) -> bytes:
    sock.settimeout(HEADER_TIMEOUT)
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(1024)
        if not chunk:
            break
        buf += chunk
        if len(buf) > MAX_HEADER:
            raise ValueError("header too large")
    if b"\r\n\r\n" not in buf:
        raise ValueError("incomplete header")
    header, leftover = buf.split(b"\r\n\r\n", 1)
    if leftover:
        raise ValueError("unexpected body on CONNECT")
    return header


def _relay(a: socket.socket, b: socket.socket) -> None:
    try:
        while True:
            readable, _, _ = select.select([a, b], [], [], IDLE_TIMEOUT)
            if not readable:
                break
            for src in readable:
                dst = b if src is a else a
                data = src.recv(65536)
                if not data:
                    return
                dst.sendall(data)
    except OSError:
        pass
    finally:
        for s in (a, b):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                s.close()
            except OSError:
                pass


class Handler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        sock: socket.socket = self.request
        try:
            header = _recv_headers(sock)
        except Exception:
            _send(sock, b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n")
            return
        first = header.split(b"\r\n", 1)[0].decode("ascii", "replace")
        parts = first.split()
        if len(parts) < 2 or parts[0].upper() != "CONNECT":
            _send(sock, b"HTTP/1.1 405 Method Not Allowed\r\nConnection: close\r\n\r\n")
            return
        target = parts[1]
        if ":" not in target:
            _send(sock, b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n")
            return
        host, port_s = target.rsplit(":", 1)
        host = host.strip().strip("[]").lower()
        try:
            port = int(port_s)
        except ValueError:
            _send(sock, b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n")
            return
        if port != ALLOWED_PORT or host not in ALLOWED_HOSTS:
            sys.stderr.write(f"refused CONNECT {host}:{port}\n")
            _send(sock, b"HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n")
            return
        remote = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        remote.settimeout(CONNECT_TIMEOUT)
        try:
            remote.connect((host, port))
        except OSError as exc:
            sys.stderr.write(f"upstream {host}:{port} failed: {exc}\n")
            _send(sock, b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n")
            try:
                remote.close()
            except OSError:
                pass
            return
        _send(sock, b"HTTP/1.1 200 Connection Established\r\n\r\n")
        sock.settimeout(None)
        remote.settimeout(None)
        _relay(sock, remote)


class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
    address_family = socket.AF_INET


def main() -> int:
    if LISTEN_HOST not in ("127.0.0.1", "localhost", "::1"):
        sys.stderr.write("refusing to bind a non-loopback address\n")
        return 2
    server = Server((LISTEN_HOST, LISTEN_PORT), Handler)
    bound_host, bound_port = server.server_address
    if bound_host not in ("127.0.0.1", "localhost", "::1"):
        sys.stderr.write(f"refusing to stay bound on {bound_host}\n")
        return 2
    sys.stderr.write(f"binance-connect-proxy listening on {bound_host}:{bound_port}\n")
    sys.stderr.flush()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
