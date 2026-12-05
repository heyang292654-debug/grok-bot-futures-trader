#!/usr/bin/env python3
"""Live 2026-11-29 scope restore checks. No network, no secrets."""
from __future__ import annotations

import os
import sys
import urllib.request
from pathlib import Path
from unittest import mock

DIR = Path(__file__).resolve().parent
if str(DIR) not in sys.path:
    sys.path.insert(0, str(DIR))

import watcher


def ok(cond, msg):
    if not cond:
        raise AssertionError(msg)


def test_live_policy_is_deny_mode_not_five_coin():
    ok(
        watcher.SCOPE_PATH == DIR.parent / "trading" / "policies" / "2026-11-29-trade-scope-restored.json",
        watcher.SCOPE_PATH,
    )
    scope = watcher.load_scope()
    ok(scope["ok"] is True, scope)
    ok(scope["mode"] == "allow_except_denied", scope)
    allowed = watcher.load_allowed_symbols()
    ok(allowed == set(), f"deny mode must not expose a positive five-coin set: {allowed}")
    ok(watcher.is_whitelist_symbol("BTCUSDT"), "btc")
    ok(watcher.is_whitelist_symbol("FILUSDT"), "alt")
    ok(watcher.is_whitelist_symbol("NVDAUSDT"), "us equity candidate alerts")
    ok(not watcher.is_whitelist_symbol("XAUUSDT"), "commodity")
    ok(not watcher.is_whitelist_symbol("USDBRLUSDT"), "fx")
    ok(not watcher.is_whitelist_symbol("XIAOMIUSDT"), "xiaomi")
    ok(not watcher.is_whitelist_symbol("HK1888USDT"), "hk1888")
    ok(not watcher.is_whitelist_symbol("HK1810USDT"), "hk1810")
    ok(not watcher.is_whitelist_symbol("BTCDOMUSDT"), "index")
    ok(not watcher.is_whitelist_symbol("OPENAIUSDT"), "preipo")


def test_deepseek_disabled_without_network():
    calls = []

    def boom(*a, **k):
        calls.append(1)
        raise AssertionError("urllib should not be used")

    with mock.patch.object(urllib.request, "urlopen", boom), mock.patch.object(
        urllib.request, "Request", boom
    ):
        os.environ["DEEPSEEK_API_KEY"] = "sk-test-should-not-be-used"
        try:
            r = watcher.deepseek_chat("hello", max_tokens=4)
        finally:
            os.environ.pop("DEEPSEEK_API_KEY", None)
    ok(r.get("error") == "deepseek_disabled", r)
    ok(r.get("ok") is False, r)
    ok(calls == [], f"network attempted: {calls}")


def test_prefilter_enabled_rules_only_no_deepseek():
    called = {}

    def fake_run_prefilter(**kwargs):
        called.update(kwargs)
        return {
            "candidates": {"source": "rules", "items": [], "pool_counts": {"union": 8}},
            "error": None,
            "ds_calls": [],
            "usage": {},
            "reused": False,
            "cursor_updates": {"candidate_call_why": "rules_only"},
        }

    with mock.patch("screener.run_prefilter", fake_run_prefilter):
        r = watcher.run_candidate_prefilter({}, {"date": "2026-11-29", "calls": 0})
    ok(called.get("use_deepseek") is False, called)
    ok(called.get("deepseek_chat") is watcher.deepseek_chat, "stub must be the disabled chat")
    ok("XAUUSDT" in set(called.get("exclude_symbols") or []), called.get("exclude_symbols"))
    ok("HK" in tuple(called.get("exclude_prefixes") or ()), called.get("exclude_prefixes"))
    ok((r.get("candidates") or {}).get("source") == "rules", r)
    ok((r.get("candidates") or {}).get("source") != "disabled", r)
    ok(r.get("ds_calls") == [], r)


def main():
    tests = [
        test_live_policy_is_deny_mode_not_five_coin,
        test_deepseek_disabled_without_network,
        test_prefilter_enabled_rules_only_no_deepseek,
    ]
    failed = 0
    for fn in tests:
        try:
            fn()
            print(f"PASS {fn.__name__}")
        except Exception as e:
            failed += 1
            print(f"FAIL {fn.__name__}: {e}")
    if failed:
        print(f"{failed}/{len(tests)} failed")
        return 1
    print(f"all {len(tests)} tests passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
