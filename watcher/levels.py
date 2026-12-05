#!/usr/bin/env python3
"""Key-level alerts for the read-only watcher.

The trading bot writes watch_levels.json. This module only reads it
and compares mark prices. Never places or changes orders.
"""
from __future__ import annotations

KIND_ZONE = frozenset({"short_rejection", "long_reclaim", "pullback"})
KIND_CROSS_UP = frozenset({"breakout"})
KIND_CROSS_DOWN = frozenset({"breakdown"})
ALL_KINDS = KIND_ZONE | KIND_CROSS_UP | KIND_CROSS_DOWN


def _f(x, default=None):
    try:
        if x is None or x == "":
            return default
        return float(x)
    except (TypeError, ValueError):
        return default


def empty_watch_levels(now_iso: str) -> dict:
    return {"updated_at": now_iso, "levels": []}


def load_watch_levels(path, load_json, parse_iso, now_dt):
    """Return (active_levels, load_error). Expired / malformed entries are skipped."""
    if not path.exists():
        return [], None
    raw = load_json(path, None)
    if raw is None:
        return [], "watch_levels_unreadable"
    if not isinstance(raw, dict):
        return [], "watch_levels_invalid"
    rows = raw.get("levels")
    if rows is None:
        return [], None
    if not isinstance(rows, list):
        return [], "watch_levels_invalid"
    active = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        lid = str(row.get("id") or "").strip()
        sym = str(row.get("symbol") or "").upper().strip()
        if not lid or not sym:
            continue
        expires = row.get("expires_at")
        if expires:
            exp = parse_iso(str(expires))
            if exp is None:
                continue
            if now_dt >= exp:
                continue
        zone = row.get("zone")
        if not (isinstance(zone, (list, tuple)) and len(zone) == 2):
            continue
        lo, hi = _f(zone[0]), _f(zone[1])
        if lo is None or hi is None:
            continue
        if lo > hi:
            lo, hi = hi, lo
        kind = str(row.get("kind") or "pullback").strip()
        if kind not in ALL_KINDS:
            kind = "pullback"
        side = str(row.get("side") or "").upper().strip()
        if side in ("BUY",):
            side = "LONG"
        if side in ("SELL",):
            side = "SHORT"
        if side not in ("LONG", "SHORT", ""):
            side = ""
        active.append(
            {
                "id": lid,
                "symbol": sym,
                "side": side,
                "zone": [lo, hi],
                "kind": kind,
                "note": str(row.get("note") or "")[:200],
                "expires_at": expires,
            }
        )
    return active, None


def has_active_levels(path, load_json, parse_iso, now_dt) -> bool:
    levels, _ = load_watch_levels(path, load_json, parse_iso, now_dt)
    return bool(levels)


def evaluate_hits(levels, marks, prev_marks):
    """Return list of hit dicts.

    Zone kinds (short_rejection, long_reclaim, pullback): mark is inside [lo, hi].
    breakout: mark crosses above zone high (prev <= hi and now > hi).
    breakdown: mark crosses below zone low (prev >= lo and now < lo).
    """
    hits = []
    prev_marks = prev_marks or {}
    for lv in levels:
        sym = lv["symbol"]
        mark = marks.get(sym)
        if mark is None:
            continue
        lo, hi = lv["zone"]
        kind = lv["kind"]
        prev = prev_marks.get(sym)
        hit = False
        if kind in KIND_CROSS_UP:
            if prev is None:
                hit = mark > hi
            else:
                hit = prev <= hi < mark
        elif kind in KIND_CROSS_DOWN:
            if prev is None:
                hit = mark < lo
            else:
                hit = prev >= lo > mark
        else:
            hit = lo <= mark <= hi
        if hit:
            hits.append(
                {
                    "id": lv["id"],
                    "symbol": sym,
                    "side": lv["side"],
                    "kind": kind,
                    "zone": [lo, hi],
                    "mark": mark,
                    "note": lv.get("note") or "",
                    "reason": f"level_hit:{lv['id']}",
                }
            )
    return hits


def _zone_confirm_direction(lv) -> str:
    """Return 'above', 'below', or 'either' for a 15m close confirmation."""
    kind = lv.get("kind") or ""
    side = str(lv.get("side") or "").upper()
    if kind == "short_rejection" or side == "SHORT":
        return "below"
    if kind == "long_reclaim" or side == "LONG":
        return "above"
    return "either"


def _closed_outside(close, lo, hi, direction) -> bool:
    if close is None:
        return False
    if direction == "below":
        return close < lo
    if direction == "above":
        return close > hi
    return close < lo or close > hi


def zone_alert_hits(levels, marks, zone_state, last_closed_15m, now_iso):
    """Fire zone kinds once on entry, then only on a 15m close confirmation.

    Returns (hits, new_zone_state, still_in_zone).
    Confirmation = last closed 15m closes back above (long/reclaim/pullback)
    or back below (short rejection) the zone after we had already entered.
    A confirm is marked material so the caller can bypass the per-key cooldown.
    After a confirm, entered is cleared so a later re-entry can alert again.
    """
    hits = []
    still_in_zone = []
    new_state = {}
    zone_state = zone_state or {}
    last_closed_15m = last_closed_15m or {}
    for lv in levels:
        if lv.get("kind") not in KIND_ZONE:
            continue
        lid = lv["id"]
        if lid in zone_state and isinstance(zone_state[lid], dict):
            st = dict(zone_state[lid])
        else:
            st = {}
        new_state[lid] = st
        sym = lv["symbol"]
        mark = marks.get(sym)
        if mark is None:
            continue
        lo, hi = lv["zone"]
        in_zone = lo <= mark <= hi
        was_in = st.get("in_zone")
        st["in_zone"] = in_zone
        if in_zone:
            still_in_zone.append(lid)

        candle = last_closed_15m.get(sym) or {}
        ot = candle.get("open_time")
        close = candle.get("close")
        confirm = False
        if st.get("entered") and ot and ot != st.get("confirm_candle"):
            direction = _zone_confirm_direction(lv)
            if _closed_outside(close, lo, hi, direction):
                confirm = True

        # Enter only on first sighting in the zone, or a fresh re-entry from outside.
        # Do not re-enter on the same stay after a 15m confirm while still inside.
        if in_zone and not st.get("entered") and was_in is not True:
            hit = {
                "id": lid,
                "symbol": sym,
                "side": lv.get("side") or "",
                "kind": lv["kind"],
                "zone": [lo, hi],
                "mark": mark,
                "note": lv.get("note") or "",
                "reason": f"level_hit:{lid}",
                "event": "enter",
                "material": False,
            }
            hits.append(hit)
            st["entered"] = True
            st["entered_at"] = now_iso
            st["last_event"] = "enter"
        elif confirm:
            hit = {
                "id": lid,
                "symbol": sym,
                "side": lv.get("side") or "",
                "kind": lv["kind"],
                "zone": [lo, hi],
                "mark": mark,
                "note": lv.get("note") or "",
                "reason": f"level_hit:{lid}",
                "event": "confirm",
                "material": True,
                "confirm_bar": ot,
                "confirm_candle": ot,
            }
            hits.append(hit)
            st["confirm_candle"] = ot
            st["confirmed_at"] = now_iso
            st["last_event"] = "confirm"
            st["entered"] = False

    # Keep state for ids we still track; drop ones no longer in the file.
    return hits, new_state, still_in_zone


def marks_from_premium(premium, wanted):
    out = {}
    if not isinstance(premium, list):
        return out
    wanted = set(wanted)
    for p in premium:
        sym = p.get("symbol")
        if sym in wanted:
            px = _f(p.get("markPrice"))
            if px is not None:
                out[sym] = px
    return out
