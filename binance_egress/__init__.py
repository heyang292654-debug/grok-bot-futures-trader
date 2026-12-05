"""Box-side client for the SSH-forwarded Binance HTTPS CONNECT proxy.

Trading-stack Binance HTTP(S) must go through urlopen() in this module.
If the local proxy is down, the call fails. There is no direct-to-fapi
fallback (that would re-expose the box egress IP to Binance).
"""
from __future__ import annotations

import http.client
import io
import os
import socket
import ssl
import urllib.error
import urllib.parse
import urllib.request

DEFAULT_PROXY_HOST = "127.0.0.1"
DEFAULT_PROXY_PORT = 18080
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


class BinanceEgressDown(OSError):
    """Local Binance egress proxy is unavailable; direct fapi is refused."""


def proxy_addr() -> tuple[str, int]:
    host = (os.environ.get("BINANCE_EGRESS_HOST") or DEFAULT_PROXY_HOST).strip()
    port_raw = os.environ.get("BINANCE_EGRESS_PORT") or str(DEFAULT_PROXY_PORT)
    try:
        port = int(port_raw)
    except ValueError as exc:
        raise BinanceEgressDown(f"invalid BINANCE_EGRESS_PORT {port_raw!r}") from exc
    if host not in ("127.0.0.1", "localhost", "::1"):
        raise BinanceEgressDown(
            f"egress proxy host must be loopback, got {host!r}; refusing"
        )
    if not (0 < port < 65536):
        raise BinanceEgressDown(f"invalid egress proxy port {port}")
    return ("127.0.0.1" if host == "localhost" else host), port


def require_proxy() -> tuple[str, int]:
    host, port = proxy_addr()
    try:
        sock = socket.create_connection((host, port), timeout=3)
    except OSError as exc:
        raise BinanceEgressDown(
            f"Binance egress proxy {host}:{port} is down ({exc}); refusing direct fapi"
        ) from exc
    try:
        sock.close()
    except OSError:
        pass
    return host, port


def _read_connect_header(sock: socket.socket) -> None:
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(1024)
        if not chunk:
            raise BinanceEgressDown("egress proxy closed during CONNECT")
        buf += chunk
        if len(buf) > 8192:
            raise BinanceEgressDown("egress proxy CONNECT response too large")
    header, leftover = buf.split(b"\r\n\r\n", 1)
    if leftover:
        raise BinanceEgressDown("unexpected leftover after CONNECT")
    status_line = header.split(b"\r\n", 1)[0].decode("ascii", "replace")
    parts = status_line.split()
    if len(parts) < 2 or parts[1] != "200":
        raise BinanceEgressDown(f"egress proxy CONNECT failed: {status_line}")


def urlopen(req, timeout: float = 20):
    """Open an HTTPS request to an allowlisted Binance host via the local proxy.

    Returns a file-like object with .read(). Raises urllib.error.HTTPError
    for HTTP status >= 400, or BinanceEgressDown if the tunnel/proxy is down
    or the destination is not allowed. Never connects to Binance directly.
    """
    if not isinstance(req, urllib.request.Request):
        req = urllib.request.Request(req)
    url = req.full_url
    parsed = urllib.parse.urlparse(url)
    host = (parsed.hostname or "").lower()
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    if parsed.scheme != "https" or port != 443:
        raise BinanceEgressDown(
            f"only https:443 is allowed through Binance egress, got {parsed.scheme}:{port}"
        )
    if host not in ALLOWED_HOSTS:
        raise BinanceEgressDown(f"host not in Binance allowlist: {host}")

    ph, pp = require_proxy()
    raw = socket.create_connection((ph, pp), timeout=timeout)
    raw.settimeout(timeout)
    ssock = None
    conn = None
    try:
        raw.sendall(f"CONNECT {host}:443 HTTP/1.1\r\nHost: {host}:443\r\n\r\n".encode("ascii"))
        _read_connect_header(raw)
        ctx = ssl.create_default_context()
        ssock = ctx.wrap_socket(raw, server_hostname=host)
        raw = None
        conn = http.client.HTTPSConnection(host, 443, timeout=timeout, context=ctx)
        conn.sock = ssock
        path = parsed.path or "/"
        if parsed.query:
            path += "?" + parsed.query
        headers = dict(req.header_items())
        if not any(k.lower() == "host" for k in headers):
            headers["Host"] = host
        conn.request(req.get_method(), path, body=req.data, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
        status = resp.status
        reason = resp.reason
        resp_headers = resp.msg
    except BinanceEgressDown:
        raise
    except ssl.SSLError as exc:
        raise BinanceEgressDown(f"TLS through egress proxy failed: {exc}") from exc
    except OSError as exc:
        raise BinanceEgressDown(f"egress proxy I/O failed ({exc}); refusing direct fapi") from exc
    finally:
        if conn is not None:
            try:
                conn.close()
            except OSError:
                pass
        elif ssock is not None:
            try:
                ssock.close()
            except OSError:
                pass
        if raw is not None:
            try:
                raw.close()
            except OSError:
                pass

    if status >= 400:
        raise urllib.error.HTTPError(url, status, reason, resp_headers, io.BytesIO(data))
    return io.BytesIO(data)
