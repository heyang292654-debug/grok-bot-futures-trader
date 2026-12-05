"""Public (unsigned) Binance market-data helpers.

Every request goes through binance_egress.urlopen -> 127.0.0.1:18080 ->
the operator's VPS. If the tunnel is down it raises BinanceEgressDown; it
NEVER connects to Binance directly. No API keys are ever attached here.

Usage from the repository root (or with that directory on PYTHONPATH):
    from binance_egress.public import urlopen, get, get_json, BinanceEgressDown
"""
from __future__ import annotations

import io
import json
import sys
import urllib.error
import urllib.parse
import urllib.request

from . import BinanceEgressDown, urlopen as _tunnel_urlopen

FAPI = "https://fapi.binance.com"
UA = "box-bot-public/1.0"


class _Resp(io.BytesIO):
    status = 200

    def getcode(self):
        return self.status


def urlopen(req, timeout: float = 20, context=None):
    """Drop-in for urllib.request.urlopen (Binance hosts only).

    Returns an object with .status/.read()/context-manager. HTTP >= 400 raises
    urllib.error.HTTPError; tunnel down raises BinanceEgressDown (an OSError).
    `context` is accepted and ignored (TLS is verified inside the tunnel client).
    """
    if not isinstance(req, urllib.request.Request):
        req = urllib.request.Request(req)
    if not req.has_header("User-agent"):
        req.add_header("User-Agent", UA)
    if any(k.lower() == "x-mbx-apikey" for k, _ in req.header_items()):
        raise BinanceEgressDown("public helper refuses requests carrying API keys")
    return _Resp(_tunnel_urlopen(req, timeout=timeout).read())


def _url(path_or_url: str, params=None, base: str = FAPI) -> str:
    url = path_or_url if path_or_url.startswith("https://") else base + path_or_url
    if params:
        url += ("&" if "?" in url else "?") + urllib.parse.urlencode(params)
    return url


def get(path_or_url: str, params=None, timeout: float = 20, base: str = FAPI):
    """Return (status, body_bytes). status 0 + b'egress_down: ...' if tunnel down."""
    try:
        with urlopen(_url(path_or_url, params, base), timeout=timeout) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, (e.read() if e.fp else b"")
    except BinanceEgressDown as e:
        return 0, ("egress_down: " + str(e)).encode()


def get_json(path_or_url: str, params=None, timeout: float = 20, base: str = FAPI):
    """Return parsed JSON; raises HTTPError / BinanceEgressDown on failure."""
    with urlopen(_url(path_or_url, params, base), timeout=timeout) as r:
        return json.loads(r.read())


__all__ = ["urlopen", "get", "get_json", "BinanceEgressDown", "FAPI"]
