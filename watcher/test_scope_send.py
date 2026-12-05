#!/usr/bin/env python3
"""Synthetic send-path scope tests (fast/full/deferred/retry). No network, no secrets.

These do not replace the missing historical 90-test suite; they cover the
unified scope filter and fail-closed whitelist read.
"""
from __future__ import annotations

import json
import os
import sys
import tempfile
import urllib.request
from pathlib import Path
from unittest import mock

DIR = Path(__file__).resolve().parent
if str(DIR) not in sys.path:
    sys.path.insert(0, str(DIR))

import watcher

CATCH_DS = "https://api.deepseek.com"


def ok(cond, msg):
    if not cond:
        raise AssertionError(msg)


def _scope_file(symbols):
    d = tempfile.mkdtemp(prefix="scope_")
    p = Path(d) / "trade-scope.json"
    p.write_text(json.dumps({"allowed_symbols": symbols}) + "\n")
    return p


def _patch_scope(path):
    return mock.patch.object(watcher, "SCOPE_PATH", Path(path))


def _item_level(symbol, lid=None, exceptional=False, event="confirm"):
    lid = lid or f"{symbol.lower()}_x"
    return {
        "key": f"level_hit:{lid}",
        "reason": f"level_hit:{lid}",
        "exceptional": exceptional,
        "material": event == "confirm",
        "level_hit": {"id": lid, "symbol": symbol, "event": event, "reason": f"level_hit:{lid}"},
    }


def _item_watchlist(symbol, exceptional=True):
    return {
        "key": f"watchlist_breakout:{symbol}:15m_vol_breakout",
        "reason": f"watchlist_breakout:{symbol}:15m_vol_breakout",
        "exceptional": exceptional,
        "watchlist_hit": {"symbol": symbol, "trigger": "15m_vol_breakout", "reason": f"watchlist_breakout:{symbol}:15m_vol_breakout"},
    }


def _item_risk(symbol, kind="beyond_sl"):
    if kind == "order_gone":
        return {
            "key": f"order_gone:jz_{symbol}_sl",
            "reason": f"order gone: jz_{symbol}_sl STOP_MARKET {symbol}",
            "exceptional": True,
        }
    return {
        "key": f"pos:{symbol}:LONG:{kind}",
        "reason": f"{symbol} LONG {kind}",
        "exceptional": True,
    }


def test_load_scope_fail_closed():
    missing = load = watcher.load_scope(Path("/tmp/does-not-exist-scope-xyz.json"))
    ok(missing["ok"] is False and missing["symbols"] == set() and missing["error"] == "scope_missing", missing)

    d = tempfile.mkdtemp()
    bad = Path(d) / "bad.json"
    bad.write_text("{not json")
    r = watcher.load_scope(bad)
    ok(r["ok"] is False and r["error"] == "scope_unreadable" and r["symbols"] == set(), r)

    arr = Path(d) / "arr.json"
    arr.write_text("[1,2]\n")
    r = watcher.load_scope(arr)
    ok(r["ok"] is False and r["error"] == "scope_invalid_type", r)

    nofield = Path(d) / "nofield.json"
    nofield.write_text(json.dumps({"version": "x"}) + "\n")
    r = watcher.load_scope(nofield)
    ok(r["ok"] is False and r["error"] == "scope_missing_allowed_symbols", r)
    ok(watcher.load_allowed_symbols(nofield) == set(), "missing field must not default to 5")
    ok(not watcher.is_whitelist_symbol("BTCUSDT", path=nofield), "fail-closed BTC")

    notlist = Path(d) / "notlist.json"
    notlist.write_text(json.dumps({"allowed_symbols": {"BTCUSDT": True}}) + "\n")
    r = watcher.load_scope(notlist)
    ok(r["ok"] is False and r["error"] == "scope_allowed_symbols_not_list", r)

    badent = Path(d) / "badent.json"
    badent.write_text(json.dumps({"allowed_symbols": ["BTCUSDT", 1]}) + "\n")
    r = watcher.load_scope(badent)
    ok(r["ok"] is False and r["error"] == "scope_allowed_symbols_invalid_entry", r)

    empty = Path(d) / "empty.json"
    empty.write_text(json.dumps({"allowed_symbols": []}) + "\n")
    r = watcher.load_scope(empty)
    ok(r["ok"] is True and r["symbols"] == set(), r)
    ok(not watcher.is_whitelist_symbol("BTCUSDT", path=empty), "explicit [] is not default 5")
    with _patch_scope(empty):
        ok(watcher.soft_opportunity_hits([{"symbol": "BTCUSDT"}]) == [], "empty list blocks soft")


def test_classify_by_payload_not_exceptional_flag():
    ok(watcher.classify_wake_event(_item_level("FILUSDT")) == watcher.EVENT_SOFT, "level")
    # legacy watchlist marked exceptional=True still soft
    ok(watcher.classify_wake_event(_item_watchlist("SHELLUSDT", exceptional=True)) == watcher.EVENT_SOFT, "wl")
    ok(watcher.classify_wake_event(_item_risk("MEGAUSDT", "beyond_sl")) == watcher.EVENT_RISK, "sl")
    ok(watcher.classify_wake_event(_item_risk("MEGAUSDT", "partial_fill")) == watcher.EVENT_RISK, "fill")
    ok(watcher.classify_wake_event(_item_risk("MEGAUSDT", "unknown")) == watcher.EVENT_RISK, "unk")
    ok(watcher.classify_wake_event(_item_risk("MEGAUSDT", "closed")) == watcher.EVENT_RISK, "closed")
    ok(watcher.classify_wake_event(_item_risk("MEGAUSDT", "order_gone")) == watcher.EVENT_RISK, "gone")
    # approaching TP / BE are existing-position management, not soft opportunity
    near = {"key": "pos:FILUSDT:LONG:tp1", "reason": "FILUSDT LONG within 0.3R of tp1", "exceptional": False}
    ok(watcher.classify_wake_event(near) == watcher.EVENT_RISK, "near tp")
    be = {"key": "pos:FILUSDT:LONG:be", "reason": "FILUSDT LONG within 0.3R of be", "exceptional": False}
    ok(watcher.classify_wake_event(be) == watcher.EVENT_RISK, "near be")
    # unclassified exceptional with no opportunity payload: fail-open risk
    odd = {"key": "something_custom", "reason": "odd", "exceptional": True}
    ok(watcher.classify_wake_event(odd) == watcher.EVENT_RISK, "fail open")


def test_mixed_batch_does_not_swallow_risk():
    p = _scope_file(["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"])
    items = [
        _item_level("FILUSDT"),
        _item_level("ETHUSDT", event="confirm"),
        _item_risk("MEGAUSDT", "beyond_sl"),
        _item_watchlist("SHELLUSDT", exceptional=True),
        _item_risk("PUMPUSDT", "order_gone"),
        {"key": "pos:FILUSDT:LONG:tp1", "reason": "near tp", "exceptional": False},
    ]
    with _patch_scope(p):
        kept = watcher.filter_scope_wake_items(items)
    keys = [it["key"] for it in kept]
    ok("level_hit:ethusdt_x" in keys or any(it.get("level_hit", {}).get("symbol") == "ETHUSDT" for it in kept), keys)
    ok(any(it["key"].endswith(":beyond_sl") for it in kept), keys)
    ok(any(it["key"].startswith("order_gone:") for it in kept), keys)
    ok(not any((it.get("level_hit") or {}).get("symbol") == "FILUSDT" for it in kept), keys)
    ok(not any((it.get("watchlist_hit") or {}).get("symbol") == "SHELLUSDT" for it in kept), keys)
    ok("pos:FILUSDT:LONG:tp1" in keys, keys)


def test_deferred_out_of_scope_not_resurrected(monkey=None):
    p = _scope_file(["ETHUSDT"])
    cursor = {
        "post_scan_deferred": {
            "level_hit:fil_old": {
                "key": "level_hit:fil_old",
                "reason": "level_hit:fil_old",
                "exceptional": False,
                "queued_at": "2026-11-24T10:00:00+08:00",
                "level_hit": {"id": "fil_old", "symbol": "FILUSDT", "event": "confirm"},
            },
            "pos:MEGAUSDT:LONG:beyond_sl": {
                "key": "pos:MEGAUSDT:LONG:beyond_sl",
                "reason": "MEGAUSDT LONG beyond sl",
                "exceptional": True,
                "queued_at": "2026-11-24T10:00:00+08:00",
            },
        }
    }
    with _patch_scope(p), mock.patch.object(watcher, "in_post_scan_window", return_value=False), mock.patch.object(
        watcher, "prune_post_scan_deferred", side_effect=lambda c, now_dt=None: c.get("post_scan_deferred") or {}
    ), mock.patch.object(watcher, "_in_cooldown", return_value=False):
        wake = watcher.filter_wake_items([], cursor, {}, watcher.now())
    keys = [it["key"] for it in wake]
    ok("pos:MEGAUSDT:LONG:beyond_sl" in keys, keys)
    ok("level_hit:fil_old" not in keys, keys)
    ok("level_hit:fil_old" not in (cursor.get("post_scan_deferred") or {}), cursor)


def test_retry_queue_out_of_scope_not_due():
    p = _scope_file(["ETHUSDT"])
    fil_item = _item_level("FILUSDT", lid="fil_retry", event="confirm")
    eth_item = _item_level("ETHUSDT", lid="eth_retry", event="confirm")
    cursor = {
        "level_wake_retries": {
            "fil_retry|confirm|1|v1": {"item": fil_item, "level_id": "fil_retry", "event": "confirm", "version": "v1"},
            "eth_retry|confirm|1|v1": {"item": eth_item, "level_id": "eth_retry", "event": "confirm", "version": "v1"},
        }
    }
    due = [fil_item, eth_item]
    with _patch_scope(p), mock.patch.object(watcher, "in_post_scan_window", return_value=False), mock.patch.object(
        watcher, "_retry_versions", return_value=({}, True)
    ), mock.patch("level_wake_retry.due_items", return_value=due), mock.patch.object(
        watcher, "_prune_wake_retries", side_effect=lambda c, now_dt=None: c.get("level_wake_retries") or {}
    ), mock.patch.object(watcher, "filter_wake_items", side_effect=lambda items, *a, **k: list(items or [])):
        # prune happens first inside _wake_items_with_due_retries
        merged = watcher._wake_items_with_due_retries([], cursor, {}, watcher.now())
    syms = [(it.get("level_hit") or {}).get("symbol") for it in merged]
    ok("ETHUSDT" in syms, merged)
    ok("FILUSDT" not in syms, merged)
    # prune should have dropped FIL from the stored queue too
    ok("fil_retry|confirm|1|v1" not in (cursor.get("level_wake_retries") or {}), cursor)


def test_apply_fast_and_emit_mixed(tmp_path=None):
    p = _scope_file(["ETHUSDT"])
    td = Path(tempfile.mkdtemp())
    sent = []

    def fake_post(payload):
        sent.append(payload)
        return {"ok": True, "http_status": 200, "error": None}

    hits = [
        {"id": "fil_fast", "symbol": "FILUSDT", "event": "confirm", "material": True, "reason": "level_hit:fil_fast", "zone": [1, 2]},
        {"id": "eth_fast", "symbol": "ETHUSDT", "event": "confirm", "material": True, "reason": "level_hit:eth_fast", "zone": [1, 2]},
    ]
    with _patch_scope(p), mock.patch.object(watcher, "CURSOR_PATH", td / "cursor.json"), mock.patch.object(
        watcher, "STATE_PATH", td / "state.json"
    ), mock.patch.object(watcher, "LOG_PATH", td / "log.jsonl"), mock.patch.object(
        watcher, "HEARTBEAT_PATH", td / "heartbeat"
    ), mock.patch.object(watcher, "webhook_configured", return_value=True), mock.patch.object(
        watcher, "post_webhook", fake_post
    ), mock.patch.object(
        watcher, "apply_level_alert_policy", side_effect=lambda hits, marks, cursor: (hits, {}, [], {})
    ), mock.patch.object(
        watcher, "_filter_repeated_level_items", side_effect=lambda items, *a, **k: items
    ), mock.patch.object(
        watcher, "in_post_scan_window", return_value=False
    ), mock.patch.object(
        watcher, "load_ledger", return_value={}
    ), mock.patch.object(
        watcher, "_due_wake_retries", return_value=[]
    ), mock.patch.object(
        watcher, "_prune_wake_retries", return_value={}
    ), mock.patch.object(
        watcher, "_stamp_level_fingerprints", return_value=None
    ), mock.patch.object(
        watcher, "_apply_wake_retry_result", return_value=None
    ), mock.patch.object(
        watcher, "_items_delivered_by_webhook", side_effect=lambda items, *a, **k: items
    ), mock.patch.object(
        watcher, "_cooldown_items_for_webhook", side_effect=lambda items, *a, **k: items
    ):
        watcher.apply_fast_level_hits(hits, {"ETHUSDT": 1.0, "FILUSDT": 1.0})
    ok(len(sent) == 1, sent)
    reasons = sent[0].get("reasons") or []
    ok(any("eth_fast" in str(r) for r in reasons), reasons)
    ok(not any("fil_fast" in str(r) for r in reasons), reasons)


def test_emit_legacy_watchlist_exceptional_dropped():
    p = _scope_file(["ETHUSDT"])
    td = Path(tempfile.mkdtemp())
    sent = []
    items = [
        _item_watchlist("SHELLUSDT", exceptional=True),
        _item_risk("MEGAUSDT", "unknown"),
    ]
    with _patch_scope(p), mock.patch.object(watcher, "CURSOR_PATH", td / "cursor.json"), mock.patch.object(
        watcher, "STATE_PATH", td / "state.json"
    ), mock.patch.object(watcher, "LOG_PATH", td / "log.jsonl"), mock.patch.object(
        watcher, "HEARTBEAT_PATH", td / "heartbeat"
    ), mock.patch.object(watcher, "webhook_configured", return_value=True), mock.patch.object(
        watcher, "post_webhook", lambda payload: sent.append(payload) or {"ok": True, "http_status": 200, "error": None}
    ), mock.patch.object(watcher, "_stamp_level_fingerprints"), mock.patch.object(
        watcher, "_apply_wake_retry_result"
    ), mock.patch.object(watcher, "_items_delivered_by_webhook", side_effect=lambda items, *a, **k: items), mock.patch.object(
        watcher, "_cooldown_items_for_webhook", side_effect=lambda items, *a, **k: items
    ), mock.patch.object(watcher, "_attach_stable_retry_versions"):
        watcher.emit_wake_items(items, {}, pid=1)
    ok(len(sent) == 1, sent)
    reasons = sent[0]["reasons"]
    ok(any("unknown" in r or "MEGAUSDT" in r for r in reasons), reasons)
    ok(not any("SHELLUSDT" in r or "watchlist_breakout" in r for r in reasons), reasons)


def test_scope_failure_blocks_soft_keeps_risk():
    d = tempfile.mkdtemp()
    bad = Path(d) / "broken.json"
    bad.write_text("{")
    items = [_item_level("ETHUSDT", event="confirm"), _item_risk("MEGAUSDT", "partial_fill")]
    with _patch_scope(bad):
        kept = watcher.filter_scope_wake_items(items)
    ok([it["key"] for it in kept] == ["pos:MEGAUSDT:LONG:partial_fill"], kept)



def test_watchlist_key_only_uses_structured_prefix():
    p = _scope_file(["ETHUSDT", "BTCUSDT"])
    in_scope = {"key": "watchlist_breakout:ETHUSDT:15m_vol_breakout", "reason": "watchlist_breakout:ETHUSDT:15m_vol_breakout", "exceptional": True}
    out_scope = {"key": "watchlist_breakout:NEWUSDT:15m_vol_breakout", "reason": "watchlist_breakout:NEWUSDT:15m_vol_breakout", "exceptional": True}
    intel_in = {"key": "intel:BTCUSDT", "reason": "intel high score: BTCUSDT", "exceptional": False}
    intel_out = {"key": "intel:FILUSDT", "reason": "intel high score: FILUSDT", "exceptional": False}
    bare_level = {"key": "level_hit:fil_old", "reason": "level_hit:fil_old", "exceptional": False}
    with _patch_scope(p):
        kept = watcher.filter_scope_wake_items([in_scope, out_scope, intel_in, intel_out, bare_level])
    keys = [it["key"] for it in kept]
    ok(keys == ["watchlist_breakout:ETHUSDT:15m_vol_breakout", "intel:BTCUSDT"], keys)


def test_out_of_scope_pos_management_kinds_kept():
    """Existing-position management stays, including approaching TP/BE and future kinds."""
    p = _scope_file(["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"])
    items = [
        {"key": "pos:FOOUSDT:LONG:tp1", "reason": "FOOUSDT LONG within 0.3R of tp1", "exceptional": False},
        {"key": "pos:FOOUSDT:SHORT:tp2", "reason": "FOOUSDT SHORT within 0.3R of tp2", "exceptional": False},
        {"key": "pos:FOOUSDT:LONG:be", "reason": "FOOUSDT LONG within 0.3R of be", "exceptional": False},
        {"key": "pos:FOOUSDT:LONG:future_kind", "reason": "FOOUSDT LONG future_kind", "exceptional": False},
        _item_level("FOOUSDT", lid="foo_level", event="confirm"),
    ]
    with _patch_scope(p):
        kept = watcher.filter_scope_wake_items(items)
    keys = [it["key"] for it in kept]
    ok("pos:FOOUSDT:LONG:tp1" in keys, keys)
    ok("pos:FOOUSDT:SHORT:tp2" in keys, keys)
    ok("pos:FOOUSDT:LONG:be" in keys, keys)
    ok("pos:FOOUSDT:LONG:future_kind" in keys, keys)
    ok("level_hit:foo_level" not in keys, keys)
    for it in kept:
        ok(watcher.classify_wake_event(it) == watcher.EVENT_RISK, it)


def test_first_confirm_and_retry_flag_kept_for_whitelist():
    p = _scope_file(["ETHUSDT"])
    first = _item_level("ETHUSDT", lid="eth_c", event="confirm")
    first["material"] = True
    retry = dict(first)
    retry["retry_release"] = True
    with _patch_scope(p):
        kept = watcher.filter_scope_wake_items([first, retry])
    ok(len(kept) == 2, kept)
    ok(kept[0].get("material") is True, kept[0])
    ok(kept[1].get("retry_release") is True, kept[1])


def test_deepseek_urlopen_never_called_with_or_without_key():
    hits = []

    def catch_urlopen(req, *a, **k):
        url = req if isinstance(req, str) else getattr(req, "full_url", None) or getattr(req, "get_full_url", lambda: "")()
        hits.append(str(url))
        raise AssertionError(f"urlopen used: {url}")

    for key in (None, "sk-test-not-for-network"):
        hits.clear()
        if key:
            os.environ["DEEPSEEK_API_KEY"] = key
        else:
            os.environ.pop("DEEPSEEK_API_KEY", None)
        with mock.patch.object(urllib.request, "urlopen", catch_urlopen):
            r = watcher.deepseek_chat("ping", max_tokens=4)
            # Prefilter is live again but must stay offline in this test and
            # must not open DeepSeek. Fail exchange reads immediately.
            with mock.patch.object(
                watcher, "bn_get", side_effect=lambda *a, **k: {"http_error": "offline_test"}
            ):
                pf = watcher.run_candidate_prefilter({}, {})
        ok(r.get("error") == "deepseek_disabled", r)
        ok(hits == [], hits)
        ok((pf.get("ds_calls") or []) == [], pf)
    os.environ.pop("DEEPSEEK_API_KEY", None)



def _deny_scope_file(denied, prefixes=None):
    d = tempfile.mkdtemp(prefix="scope_deny_")
    p = Path(d) / "trade-scope.json"
    body = {"scope_mode": "allow_except_denied", "denied_symbols": denied}
    if prefixes is not None:
        body["denied_prefixes"] = prefixes
    p.write_text(json.dumps(body) + "\n")
    return p


def test_allow_except_denied_keeps_alts_blocks_excluded():
    p = _deny_scope_file(
        ["XAUUSDT", "XIAOMIUSDT", "HK1810USDT"],
        prefixes=["HK"],
    )
    with _patch_scope(p):
        ok(watcher.load_scope(p)["ok"] is True, "deny scope ok")
        ok(watcher.load_scope(p)["mode"] == "allow_except_denied", "mode")
        ok(watcher.is_whitelist_symbol("FILUSDT", path=p), "alt allowed")
        ok(watcher.is_whitelist_symbol("BTCUSDT", path=p), "btc allowed")
        ok(watcher.is_whitelist_symbol("NVDAUSDT", path=p), "us equity candidate allowed for alerts")
        ok(not watcher.is_whitelist_symbol("XAUUSDT", path=p), "commodity denied")
        ok(not watcher.is_whitelist_symbol("XIAOMIUSDT", path=p), "xiaomi denied")
        ok(not watcher.is_whitelist_symbol("HK1888USDT", path=p), "hk prefix denied")
        hits = [
            {"symbol": "FILUSDT", "id": "fil_x", "reason": "level_hit:fil_x"},
            {"symbol": "XAUUSDT", "id": "xau_x", "reason": "level_hit:xau_x"},
            {"symbol": "HK1810USDT", "id": "hk_x", "reason": "level_hit:hk_x"},
            {"symbol": "NVDAUSDT", "id": "nvda_x", "reason": "level_hit:nvda_x"},
        ]
        kept = watcher.soft_opportunity_hits(hits)
        ok([h["symbol"] for h in kept] == ["FILUSDT", "NVDAUSDT"], kept)
        items = [
            _item_level("FILUSDT", lid="fil_c", event="confirm"),
            _item_level("XAUUSDT", lid="xau_c", event="confirm"),
            {"key": "pos:XAUUSDT:LONG:missing_sl", "reason": "XAU missing sl", "exceptional": True},
        ]
        filtered = watcher.filter_scope_wake_items(items)
        keys = [it["key"] for it in filtered]
        ok("level_hit:fil_c" in keys, keys)
        ok("level_hit:xau_c" not in keys, keys)
        ok("pos:XAUUSDT:LONG:missing_sl" in keys, keys)


def test_allow_except_denied_fail_closed():
    d = tempfile.mkdtemp(prefix="scope_deny_bad_")
    missing = Path(d) / "no_denied.json"
    missing.write_text(json.dumps({"scope_mode": "allow_except_denied"}) + "\n")
    r = watcher.load_scope(missing)
    ok(r["ok"] is False and r["error"] == "scope_missing_denied_symbols", r)
    ok(not watcher.scope_allows_soft_symbol("BTCUSDT", path=missing), "fail closed")
    bad = Path(d) / "bad_denied.json"
    bad.write_text(json.dumps({"scope_mode": "allow_except_denied", "denied_symbols": ["XAUUSDT", 1]}) + "\n")
    r = watcher.load_scope(bad)
    ok(r["ok"] is False and r["error"] == "scope_denied_symbols_invalid_entry", r)


def main():
    tests = [
        test_load_scope_fail_closed,
        test_classify_by_payload_not_exceptional_flag,
        test_mixed_batch_does_not_swallow_risk,
        test_deferred_out_of_scope_not_resurrected,
        test_retry_queue_out_of_scope_not_due,
        test_apply_fast_and_emit_mixed,
        test_emit_legacy_watchlist_exceptional_dropped,
        test_scope_failure_blocks_soft_keeps_risk,
        test_watchlist_key_only_uses_structured_prefix,
        test_out_of_scope_pos_management_kinds_kept,
        test_first_confirm_and_retry_flag_kept_for_whitelist,
        test_deepseek_urlopen_never_called_with_or_without_key,
        test_allow_except_denied_keeps_alts_blocks_excluded,
        test_allow_except_denied_fail_closed,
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
