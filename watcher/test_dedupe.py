#!/usr/bin/env python3
"""Unit checks for watcher alert dedupe. No network, no webhook, no secrets."""
from __future__ import annotations

import sys
import json
import tempfile
from datetime import timedelta
from pathlib import Path

DIR = Path(__file__).resolve().parent
if str(DIR) not in sys.path:
    sys.path.insert(0, str(DIR))

import levels
import watcher


def eq(got, expected, msg):
    if got != expected:
        raise AssertionError(f"{msg}: got {got!r} expected {expected!r}")


def ok(cond, msg):
    if not cond:
        raise AssertionError(msg)


def test_plain_text_plan_does_not_crash():
    t = {
        "id": "jz_TEXT",
        "symbol": "INJUSDT",
        "side": "LONG",
        "entry_price": 7.879,
        "sl": 7.68,
        "tp1": 8.177,
        "tranche_plan": "TP1 8.177 / TP2 8.377 / trail after 1R (8.078)",
    }
    eq(watcher.tranche_plan_of(t), {}, "text plan should be ignored")
    r = watcher.r_value(t)
    ok(r is not None and abs(r - abs(7.879 - 7.68)) < 1e-9, f"r_value fallback {r}")
    levels_ = watcher.trade_levels(t)
    names = {L["name"] for L in levels_}
    ok("tp1" in names, f"top-level tp1 should be used, got {levels_}")
    ok("sl" in names, "sl present")
    ok("trigger_1R" in names, "1R fallback present")
    # a TP item stored as a bare string must not crash
    t2 = {
        "id": "jz_BARE",
        "symbol": "BTCUSDT",
        "side": "SHORT",
        "entry": 69474.2,
        "sl": 70590,
        "tranche_plan": {"R": 1116.0, "tp1": "67800", "tp2": "not-a-price", "runner": "trail"},
    }
    levels2 = watcher.trade_levels(t2)
    tp1 = next(L for L in levels2 if L["name"] == "tp1")
    eq(tp1["price"], 67800.0, "bare tp1 string parsed")
    ok(all(L["name"] != "tp2" or L["price"] for L in levels2), "bad tp2 skipped, no crash")


def test_filled_and_breakeven_skipped():
    t = {
        "id": "jz_INJ",
        "symbol": "INJUSDT",
        "side": "LONG",
        "entry_price": 7.879,
        "sl": 7.89,
        "fills": [{"type": "tp1", "qty": 5, "price": 8.181}],
        "tranche_plan": {
            "R": 0.199,
            "sl": 7.89,
            "tp1": {"qty": 5, "price": 8.177, "R": 1.5, "status": "FILLED"},
            "tp2": {"qty": 5, "price": 8.377, "R": 2.5, "status": "NEW"},
            "breakeven_trigger": "mark >= ~8.078 (1R) or TP1 fill -> stop to ~7.89",
            "breakeven_moved_at": "2026-11-13T21:35:00+08:00",
        },
    }
    ok(watcher.stop_at_breakeven(t), "BE flag or sl>=entry")
    lv = {L["name"]: L for L in watcher.trade_levels(t)}
    ok(watcher.tranche_is_done(t, lv["tp1"]), "filled tp1 is done")
    ok(not watcher.tranche_is_done(t, lv["tp2"]), "open tp2 is not done")
    ok(watcher.tranche_is_done(t, lv["trigger_1R"]), "1R skipped after BE")

    # short BE by sl vs entry, no moved_at
    short = {
        "id": "jz_BTC",
        "symbol": "BTCUSDT",
        "side": "SHORT",
        "entry": 69474.2,
        "sl": 69400,
        "tranche_plan": {"R": 1116.0, "tp1": {"price": 67800, "status": "NEW"}, "breakeven_trigger": 68358},
    }
    ok(watcher.stop_at_breakeven(short), "short sl below entry is BE")
    short_open = dict(short, sl=70590)
    ok(not watcher.stop_at_breakeven(short_open), "original short sl is not BE")


def test_zone_enter_once_then_confirm():
    lv = {
        "id": "beat_pullback",
        "symbol": "BEATUSDT",
        "side": "LONG",
        "zone": [0.0849, 0.0858],
        "kind": "pullback",
        "note": "retest",
    }
    marks_in = {"BEATUSDT": 0.0852}
    hits, state, still = levels.zone_alert_hits([lv], marks_in, {}, {}, "t0")
    eq(len(hits), 1, "first enter fires")
    eq(hits[0]["reason"], "level_hit:beat_pullback", "reason prefix")
    eq(hits[0]["event"], "enter", "enter event")
    eq(still, ["beat_pullback"], "still in zone")

    hits2, state2, still2 = levels.zone_alert_hits([lv], marks_in, state, {}, "t1")
    eq(hits2, [], "no re-fire while chopping in zone")
    eq(still2, ["beat_pullback"], "still in zone after chop")

    # 15m close back above the zone = confirmation (even if mark has re-dipped)
    bars = {"BEATUSDT": {"open_time": 100, "close": 0.0860, "high": 0.0862, "low": 0.0850}}
    hits3, state3, _ = levels.zone_alert_hits([lv], marks_in, state2, bars, "t2")
    eq(len(hits3), 1, "15m close-above confirms")
    eq(hits3[0]["event"], "confirm", "confirm event")
    ok(hits3[0]["material"] is True, "confirm is material")
    ok(state3["beat_pullback"]["entered"] is False, "entered cleared after confirm")

    # same candle must not confirm again, and staying inside is not a new entry
    hits4, state4, _ = levels.zone_alert_hits([lv], marks_in, state3, bars, "t3")
    eq(hits4, [], "same 15m candle does not confirm twice or re-enter")

    # after confirm, leave the zone then come back: a fresh entry can fire
    marks_out = {"BEATUSDT": 0.0865}
    hits_out, state_out, still_out = levels.zone_alert_hits([lv], marks_out, state4, bars, "t4")
    eq(hits_out, [], "leaving the zone after confirm is not itself an alert")
    eq(still_out, [], "no longer in zone")
    hits5, _, _ = levels.zone_alert_hits([lv], marks_in, state_out, bars, "t5")
    eq(len(hits5), 1, "re-entry after leaving the zone")
    eq(hits5[0]["event"], "enter", "re-entry is enter")

    # short rejection confirms on close back below
    short_lv = {
        "id": "xrp_short_rej",
        "symbol": "XRPUSDT",
        "side": "SHORT",
        "zone": [1.030, 1.036],
        "kind": "short_rejection",
        "note": "",
    }
    h, st, _ = levels.zone_alert_hits([short_lv], {"XRPUSDT": 1.033}, {}, {}, "s0")
    eq(h[0]["event"], "enter", "short enter")
    bars_dn = {"XRPUSDT": {"open_time": 200, "close": 1.028, "high": 1.035, "low": 1.027}}
    h2, _, _ = levels.zone_alert_hits([short_lv], {"XRPUSDT": 1.029}, st, bars_dn, "s1")
    eq(h2[0]["event"], "confirm", "short confirm on close below")


def test_filter_wake_and_scan_window():
    now_dt = watcher.now()
    ts = now_dt.replace(microsecond=0).isoformat()
    cursor = {"alert_cooldowns": {"pos:INJUSDT:LONG:trigger_1R": ts}}
    items = [
        {"key": "pos:INJUSDT:LONG:trigger_1R", "reason": "INJ near 1R", "exceptional": False, "material": False},
        {"key": "pos:INJUSDT:LONG:tp2", "reason": "INJ near tp2", "exceptional": False, "material": False},
        {
            "key": "level_hit:beat_pullback",
            "reason": "level_hit:beat_pullback",
            "exceptional": False,
            "material": True,
            "level_hit": {"id": "beat_pullback", "symbol": "BTCUSDT"},
        },
    ]
    wake = watcher.filter_wake_items(items, cursor, {}, now_dt)
    keys = [it["key"] for it in wake]
    ok("pos:INJUSDT:LONG:trigger_1R" not in keys, "same key in 45m cooldown dropped")
    ok("pos:INJUSDT:LONG:tp2" in keys, "new key allowed")
    ok("level_hit:beat_pullback" in keys, "material bypasses cooldown")

    # after cooldown expires, the old key can fire again
    old = (now_dt - timedelta(minutes=46)).replace(microsecond=0).isoformat()
    cursor2 = {"alert_cooldowns": {"pos:INJUSDT:LONG:trigger_1R": old}}
    wake2 = watcher.filter_wake_items(items[:1], cursor2, {}, now_dt)
    eq([it["key"] for it in wake2], ["pos:INJUSDT:LONG:trigger_1R"], "expired cooldown allows re-fire")

    scan_ts = (now_dt - timedelta(minutes=3)).replace(microsecond=0).isoformat()
    ledger = {
        "last_full_scan_at": scan_ts,
        "run_log": [{"ts": scan_ts, "type": "webhook_full_run"}],
    }
    soft = [{
        "key": "level_hit:beat_pullback",
        "reason": "level_hit:beat_pullback",
        "exceptional": False,
        "level_hit": {"id": "beat_pullback", "symbol": "BTCUSDT"},
    }]
    hard = [
        {"key": "pos:BTCUSDT:SHORT:beyond_sl", "reason": "BTC beyond sl", "exceptional": True},
        {"key": "watchlist_breakout:NEWUSDT:15m_vol_breakout", "reason": "watchlist_breakout:NEWUSDT:15m_vol_breakout", "exceptional": True},
        {"key": "pos:INJUSDT:LONG:partial_fill", "reason": "INJ partial fill", "exceptional": True},
    ]
    eq(watcher.filter_wake_items(soft, {}, ledger, now_dt), [], "soft alert suppressed 10m after full scan")
    wake3 = watcher.filter_wake_items(soft + hard, {}, ledger, now_dt)
    eq(
        [it["key"] for it in wake3],
        [it["key"] for it in hard],
        "exceptional events pass the post-scan window",
    )

    # scan 11 minutes ago: soft is allowed again
    old_scan = (now_dt - timedelta(minutes=11)).replace(microsecond=0).isoformat()
    ledger_old = {"last_full_scan_at": old_scan}
    wake4 = watcher.filter_wake_items(soft, {}, ledger_old, now_dt)
    eq(len(wake4), 1, "soft alert allowed after post-scan window")

    scan = watcher.latest_full_scan_at(
        {
            "last_full_scan_at": "2026-11-13T23:00:00+08:00",
            "run_log": [
                {"ts": "2026-11-13T23:36:00+08:00", "type": "webhook_full_run"},
                {"ts": "2026-11-13T23:40:00+08:00", "type": "webhook_be_move"},
            ],
        }
    )
    eq(scan.strftime("%H:%M"), "23:36", "run_log full_run beats older last_full_scan_at; be_move ignored")


def _iso(now_dt, minutes=0):
    return (now_dt - timedelta(minutes=minutes)).replace(microsecond=0).isoformat()


def _level_item(lid, mark=1.89, zone=None, material=False):
    zone = zone or [1.88, 1.95]
    reason = f"level_hit:{lid}"
    return {
        "key": reason,
        "reason": reason,
        "exceptional": False,
        "material": material,
        "level_hit": {
            "id": lid,
            "symbol": "EVAAUSDT",
            "kind": "pullback",
            "mark": mark,
            "zone": zone,
            "reason": reason,
        },
    }


class _TempLevels:
    """Point watcher.watch_levels_path() at a temp file; never touch the real one."""

    def __init__(self, rows, now_dt):
        self.rows = rows
        self.now_dt = now_dt
        self._prev = None
        self._tmp = None

    def __enter__(self):
        self._prev = watcher._LEVELS_PATH_OVERRIDE
        self._tmp = tempfile.NamedTemporaryFile(
            prefix="watch_levels_test_", suffix=".json", delete=False, mode="w"
        )
        json.dump(
            {
                "updated_at": self.now_dt.replace(microsecond=0).isoformat(),
                "levels": self.rows,
            },
            self._tmp,
        )
        self._tmp.close()
        watcher._LEVELS_PATH_OVERRIDE = Path(self._tmp.name)
        return Path(self._tmp.name)

    def __exit__(self, *exc):
        watcher._LEVELS_PATH_OVERRIDE = self._prev
        try:
            Path(self._tmp.name).unlink()
        except Exception:
            pass
        return False


def _active_level_row(lid="evaa_pullback2", expires_at=None):
    row = {
        "id": lid,
        "symbol": "EVAAUSDT",
        "side": "LONG",
        "zone": [1.88, 1.95],
        "kind": "pullback",
        "note": "test",
    }
    if expires_at:
        row["expires_at"] = expires_at
    return row


def test_post_scan_deferred_queue_and_release():
    now_dt = watcher.now()
    ledger_in = {"last_full_scan_at": _iso(now_dt, minutes=3)}
    ledger_out = {"last_full_scan_at": _iso(now_dt, minutes=11)}
    item = _level_item("evaa_pullback2", mark=1.890)
    rows = [_active_level_row("evaa_pullback2", expires_at=_iso(now_dt - timedelta(hours=-5)))]

    with _TempLevels(rows, now_dt):
        # 1. Soft alert inside the post-scan window is queued, not woken.
        cursor = {}
        wake = watcher.filter_wake_items([item], cursor, ledger_in, now_dt)
        eq(wake, [], "suppressed-in-window is not woken immediately")
        deferred = cursor.get("post_scan_deferred") or {}
        ok("level_hit:evaa_pullback2" in deferred, "suppressed-in-window gets queued")
        rec = deferred["level_hit:evaa_pullback2"]
        eq(rec["reason"], "level_hit:evaa_pullback2", "queued record keeps reason")
        ok(rec.get("queued_at"), "queued_at is set")
        eq(rec.get("level_hit", {}).get("id"), "evaa_pullback2", "level_hit payload is stored")
        eq(rec.get("level_hit", {}).get("mark"), 1.890, "mark stored on queued payload")

        # Dedupe by key: a second hit updates payload but keeps the first queued_at.
        first_queued = rec["queued_at"]
        item2 = _level_item("evaa_pullback2", mark=1.910)
        wake = watcher.filter_wake_items([item2], cursor, ledger_in, now_dt)
        eq(wake, [], "second in-window hit still queued")
        rec2 = cursor["post_scan_deferred"]["level_hit:evaa_pullback2"]
        eq(rec2["queued_at"], first_queued, "dedupe keeps original queued_at")
        eq(rec2.get("level_hit", {}).get("mark"), 1.910, "dedupe refreshes level_hit payload")
        eq(len(cursor["post_scan_deferred"]), 1, "dedupe by key stores a single record")

        # 2. After the window, a cycle with no new hits releases the queue.
        wake = watcher.filter_wake_items([], cursor, ledger_out, now_dt)
        eq([it["key"] for it in wake], ["level_hit:evaa_pullback2"], "released after window with no new hits")
        ok(wake[0].get("deferred_release") is True, "released item marked deferred_release")
        eq(wake[0].get("level_hit", {}).get("id"), "evaa_pullback2", "release keeps level_hits payload")
        ok(not cursor.get("post_scan_deferred"), "queue emptied after release")

        # 3. Cooldown items are dropped, not queued.
        cursor_cd = {
            "alert_cooldowns": {"level_hit:evaa_pullback2": _iso(now_dt, minutes=1)},
        }
        wake = watcher.filter_wake_items([item], cursor_cd, ledger_in, now_dt)
        eq(wake, [], "cooldown item is not woken")
        ok(
            "level_hit:evaa_pullback2" not in (cursor_cd.get("post_scan_deferred") or {}),
            "cooldown items not queued",
        )

        # 4a. Stale queued items (>60 min) are dropped, even after the window.
        cursor_stale = {
            "post_scan_deferred": {
                "level_hit:evaa_pullback2": {
                    **item,
                    "queued_at": _iso(now_dt, minutes=61),
                }
            }
        }
        wake = watcher.filter_wake_items([], cursor_stale, ledger_out, now_dt)
        eq(wake, [], "stale deferred item is not released")
        ok(not cursor_stale.get("post_scan_deferred"), "stale deferred item is dropped")

        # 4b. Removed level id is dropped (not in the levels file).
        cursor_gone = {
            "post_scan_deferred": {
                "level_hit:already_removed": {
                    **_level_item("already_removed"),
                    "queued_at": _iso(now_dt, minutes=5),
                }
            }
        }
        wake = watcher.filter_wake_items([], cursor_gone, ledger_out, now_dt)
        eq(wake, [], "removed-level item is not released")
        ok(not cursor_gone.get("post_scan_deferred"), "removed-level item is dropped")

    # 4c. Expired level (present in file but expires_at is past) is dropped.
    expired_rows = [_active_level_row("evaa_pullback2", expires_at=_iso(now_dt, minutes=1))]
    with _TempLevels(expired_rows, now_dt):
        cursor_exp = {
            "post_scan_deferred": {
                "level_hit:evaa_pullback2": {
                    **item,
                    "queued_at": _iso(now_dt, minutes=5),
                }
            }
        }
        wake = watcher.filter_wake_items([], cursor_exp, ledger_out, now_dt)
        eq(wake, [], "expired-level item is not released")
        ok(not cursor_exp.get("post_scan_deferred"), "expired-level item is dropped")


def test_stamp_and_reason_text_kept():

    now_dt = watcher.now()
    ts = now_dt.replace(microsecond=0).isoformat()
    items = [{"key": "pos:INJUSDT:LONG:tp2", "reason": "INJUSDT LONG mark 8.2 within 0.3R of tp2 8.377"}]
    out = watcher.stamp_alert_cooldowns({}, items, ts)
    eq(out["pos:INJUSDT:LONG:tp2"], ts, "cooldown stamped by stable key")
    # reason text still carries the mark (payload format unchanged); dedupe uses the key
    ok("within 0.3R of tp2" in items[0]["reason"], "reason wording preserved")



def _ts(now_dt, minutes=0, hours=0):
    return (now_dt - timedelta(minutes=minutes, hours=hours)).replace(microsecond=0).isoformat()


def test_self_change_suppresses_order_gone():
    now_dt = watcher.now()
    sl_old = {
        "kind": "algo",
        "id": "400000111",
        "clientId": "jz_BERA_slbe",
        "symbol": "BERAUSDT",
        "positionSide": "LONG",
        "type": "STOP_MARKET",
        "trigger": 0.1099,
    }
    sl_new = {
        "kind": "algo",
        "id": "400000222",
        "clientId": "jz_BERA_sltr_1794622200304",
        "symbol": "BERAUSDT",
        "positionSide": "LONG",
        "type": "STOP_MARKET",
        "trigger": 0.1185,
    }
    tp = {
        "kind": "algo",
        "id": "400000333",
        "clientId": "jz_BERA_t2",
        "symbol": "BERAUSDT",
        "positionSide": "LONG",
        "type": "TAKE_PROFIT_MARKET",
        "trigger": 0.116,
    }
    pos = [{"symbol": "BERAUSDT", "positionSide": "LONG", "qty": 273.4}]

    # 1) self_changes names the cancelled clientAlgoId within 30 min
    ledger_id = {
        "self_changes": [
            {
                "ts": _ts(now_dt, minutes=5),
                "symbol": "BERAUSDT",
                "order_ids": ["jz_BERA_slbe", "400000111"],
                "action": "replace_sl",
                "positionSide": "LONG",
            }
        ]
    }
    ok(
        not watcher.should_alert_order_gone(sl_old, [sl_new], pos, ledger_id, now_dt),
        "self_changes client/algo id within 30m suppresses order gone",
    )

    # 2) same record 31+ minutes ago no longer covers (and no replacement in this case)
    ledger_old = {
        "self_changes": [
            {
                "ts": _ts(now_dt, minutes=31),
                "symbol": "BERAUSDT",
                "order_ids": ["jz_BERA_slbe"],
                "action": "replace_sl",
                "positionSide": "LONG",
            }
        ]
    }
    # replacement still present -> still suppressed via stop-moved rule
    ok(
        not watcher.should_alert_order_gone(sl_old, [sl_new], pos, ledger_old, now_dt),
        "moved stop with a replacement jz SL is suppressed even if self_changes is stale",
    )
    # no replacement and stale self_changes -> alert
    ok(
        watcher.should_alert_order_gone(sl_old, [], pos, ledger_old, now_dt),
        "stale self_changes plus no replacement still alerts",
    )

    # 3) ids missing: match symbol+positionSide
    ledger_side = {
        "self_changes": [
            {
                "ts": _ts(now_dt, minutes=2),
                "symbol": "BERAUSDT",
                "order_ids": [],
                "action": "replace_sl",
                "positionSide": "LONG",
            }
        ]
    }
    ok(
        not watcher.should_alert_order_gone(sl_old, [], pos, ledger_side, now_dt),
        "self_changes without ids matches symbol+positionSide",
    )

    # 4) 24h prune: 25h-old row is ignored
    ledger_ancient = {
        "self_changes": [
            {
                "ts": _ts(now_dt, hours=25),
                "symbol": "BERAUSDT",
                "order_ids": ["jz_BERA_slbe"],
                "action": "replace_sl",
                "positionSide": "LONG",
            }
        ]
    }
    kept = watcher.self_changes_from_ledger(ledger_ancient, now_dt)
    eq(kept, [], "self_changes older than 24h are pruned in memory")
    ok(
        watcher.should_alert_order_gone(sl_old, [], pos, ledger_ancient, now_dt),
        "pruned 24h-old self_changes does not suppress",
    )

    # 5) stop moved: no self_changes, new jz SL on same symbol/side
    ok(
        not watcher.should_alert_order_gone(sl_old, [sl_new], pos, {}, now_dt),
        "replacement jz stop suppresses order gone (stop was moved)",
    )

    # 6) TP fill: TP gone, stop still there, position still open -> still alert
    ok(
        watcher.should_alert_order_gone(tp, [sl_new], pos, {}, now_dt),
        "remaining stop must not hide a TP fill order-gone",
    )

    # 7) orphan cleanup after the position itself is closed
    inj_tp = {
        "kind": "algo",
        "id": "400000444",
        "clientId": "jz_INJ_t2",
        "symbol": "INJUSDT",
        "positionSide": "LONG",
        "type": "TAKE_PROFIT_MARKET",
        "trigger": 8.377,
    }
    ok(
        not watcher.should_alert_order_gone(inj_tp, [], [], {}, now_dt),
        "order gone after the position is closed is orphan cleanup",
    )

    # 8) unexpected disappear: position open, no replacement, no self_changes
    ok(
        watcher.should_alert_order_gone(sl_old, [], pos, {}, now_dt),
        "unprotected missing stop still alerts",
    )

    # 9) defensive parse: junk self_changes must not crash or suppress
    ledger_junk = {"self_changes": "not-a-list"}
    eq(watcher.self_changes_from_ledger(ledger_junk, now_dt), [], "non-list self_changes ignored")
    ledger_junk2 = {"self_changes": [None, "x", {"ts": "bad", "order_ids": ["jz_BERA_slbe"]}, {"symbol": "BERAUSDT"}]}
    eq(watcher.self_changes_from_ledger(ledger_junk2, now_dt), [], "malformed rows skipped")
    ok(
        watcher.should_alert_order_gone(sl_old, [], pos, ledger_junk2, now_dt),
        "malformed self_changes does not suppress a real missing stop",
    )


def test_unknown_position_own_vs_true():
    now_dt = watcher.now()
    soph = {"symbol": "SOPHUSDT", "positionSide": "LONG", "qty": 33000}
    stranger = {"symbol": "XYZUSDT", "positionSide": "LONG", "qty": 10}

    # in trades (even if open_positions is empty)
    ledger_trades = {
        "trades": [{"id": "jz_SOPH_1", "symbol": "SOPHUSDT", "side": "LONG", "status": "open"}],
        "open_positions": [],
    }
    ok(watcher.is_own_position("SOPHUSDT", "LONG", ledger_trades, [], now_dt), "listed in trades is own")
    owned = watcher.open_trades_from_ledger(ledger_trades)
    eq(len(owned), 1, "open trades include the SOPH trade")

    # only in open_positions, not yet copied to trades (the BERA/SOPH race)
    ledger_op = {
        "trades": [{"id": "jz_BTC", "symbol": "BTCUSDT", "side": "SHORT", "status": "open"}],
        "open_positions": [
            {"id": "jz_SOPH_1", "symbol": "SOPHUSDT", "side": "LONG", "qty": 33000, "sl": 0.001665}
        ],
    }
    ok(
        watcher.is_own_position("SOPHUSDT", "LONG", ledger_op, [], now_dt),
        "open_positions-only new jz entry is own, not unknown",
    )
    merged = watcher.open_trades_from_ledger(ledger_op)
    eq(
        {watcher.trade_key(t.get("symbol"), watcher.side_of_trade(t)) for t in merged},
        {"BTCUSDT|SHORT", "SOPHUSDT|LONG"},
        "open_positions not yet in trades still feed level tracking",
    )
    ok(
        not watcher.is_own_position("XYZUSDT", "LONG", ledger_op, [], now_dt),
        "unrelated symbol is not own via someone else's open_positions",
    )

    # jz-prefixed algo on that symbol/side, ledger otherwise empty
    jz_orders = [
        {
            "kind": "algo",
            "id": "1",
            "clientId": "jz_SOPH_sl",
            "symbol": "SOPHUSDT",
            "positionSide": "LONG",
            "type": "STOP_MARKET",
        }
    ]
    ok(
        watcher.is_own_position("SOPHUSDT", "LONG", {}, jz_orders, now_dt),
        "open jz-prefixed algo marks the position as own",
    )
    jzu_orders = [
        {
            "kind": "algo",
            "id": "2",
            "clientId": "jzu_XYZ_sl",
            "symbol": "XYZUSDT",
            "positionSide": "LONG",
            "type": "STOP_MARKET",
        }
    ]
    ok(
        watcher.is_own_position("XYZUSDT", "LONG", {"user_protection_prefix": "jzu"}, jzu_orders, now_dt),
        "jzu-prefixed protect order also counts as own",
    )

    # recent run_log mentioning the symbol
    ledger_log = {
        "run_log": [
            {
                "ts": _ts(now_dt, minutes=4),
                "type": "full_run",
                "trigger": "hourly",
                "actions": "Opened jz SOPHUSDT LONG 33000 @0.001775",
            }
        ]
    }
    ok(
        watcher.is_own_position("SOPHUSDT", "LONG", ledger_log, [], now_dt),
        "run_log within 30m mentioning the symbol is own",
    )
    ledger_old_log = {
        "run_log": [
            {
                "ts": _ts(now_dt, minutes=45),
                "type": "full_run",
                "actions": "Opened jz SOPHUSDT LONG 33000",
            }
        ]
    }
    ok(
        not watcher.is_own_position("SOPHUSDT", "LONG", ledger_old_log, [], now_dt),
        "run_log older than 30m does not make it own",
    )

    # recent self_changes for the symbol
    ledger_sc = {
        "self_changes": [
            {
                "ts": _ts(now_dt, minutes=1),
                "symbol": "SOPHUSDT",
                "order_ids": ["jz_SOPH_sl"],
                "action": "open",
                "positionSide": "LONG",
            }
        ]
    }
    ok(
        watcher.is_own_position("SOPHUSDT", "LONG", ledger_sc, [], now_dt),
        "self_changes within 30m for the symbol is own",
    )

    # truly unknown: no trades, no open_positions, no jz orders, no recent log
    ok(
        not watcher.is_own_position("XYZUSDT", "LONG", ledger_op, jz_orders, now_dt),
        "stranger position with no matching evidence is unknown",
    )

    # defensive: broken run_log / open_positions must not crash
    ledger_junk = {"trades": "x", "open_positions": None, "run_log": [None, "plain", {"ts": "bad"}]}
    ok(
        not watcher.is_own_position("SOPHUSDT", "LONG", ledger_junk, None, now_dt),
        "malformed ledger is treated as not-own, no crash",
    )
    eq(watcher.open_trades_from_ledger(ledger_junk), [], "malformed open_trades returns empty")
    eq(watcher.open_trades_from_ledger(None), [], "None ledger is empty")


def main():
    tests = [
        test_plain_text_plan_does_not_crash,
        test_filled_and_breakeven_skipped,
        test_zone_enter_once_then_confirm,
        test_filter_wake_and_scan_window,
        test_post_scan_deferred_queue_and_release,
        test_stamp_and_reason_text_kept,
        test_self_change_suppresses_order_gone,
        test_unknown_position_own_vs_true,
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
