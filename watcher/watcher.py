#!/usr/bin/env python3
"""Read-only Binance USD-M futures market watcher for 饺子.

Never places, cancels, or modifies orders. Only GET endpoints.
Runtime trading path does not call DeepSeek or require a DeepSeek key.
Broad 4-pool candidate prefilter is rule-based only (no DeepSeek).
Soft opportunity wakes follow the current trade-scope policy (allow
except a denied list since 2026-11-29). Position fill / missing-stop
anomalies stay exceptional for any symbol.
Wakes 饺子 by writing state.json (and an optional webhook) when something
needs attention.
"""
from __future__ import annotations

import errno
import fcntl
import json
import os
import re
import select
import signal
import sys
import time
import traceback
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

DIR = Path(__file__).resolve().parent
REPO_ROOT = DIR.parent
LEDGER_PATH = REPO_ROOT / "trading" / "ledger.json"
SIGNALS_PATH = REPO_ROOT / "intel" / "signals.jsonl"
ENV_PATH = DIR / ".env"
STATE_PATH = DIR / "state.json"
CURSOR_PATH = DIR / "cursor.json"
LOG_PATH = DIR / "log.jsonl"
PID_PATH = DIR / "watcher.pid"
LOCK_PATH = DIR / "watcher.lock"
HEARTBEAT_PATH = DIR / "heartbeat"
LEVELS_PATH = DIR / "watch_levels.json"
WATCHLIST_PATH = REPO_ROOT / "intel" / "watchlist.json"
EXCHANGEINFO_CACHE_PATH = DIR / "exchangeInfo_cache.json"
SCOPE_PATH = REPO_ROOT / "trading" / "policies" / "2026-11-29-trade-scope-restored.json"
# Historical five-coin list from the superseded 2026-11-24 policy. load_scope
# never falls back to this constant; do not treat it as the live universe.
DEFAULT_ALLOWED_SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT")

# Repo root so `import fut` / `import binance_egress` work; watcher dir for siblings.
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(DIR) not in sys.path:
    sys.path.insert(0, str(DIR))

TZ = ZoneInfo("Asia/Shanghai")
INTERVAL_SEC = 300
STALE_AFTER_SEC = 700
NEAR_R = 0.30
MOVE_1H = 0.020
MOVE_15M = 0.012
WAKE_COOLDOWN_SEC = 45 * 60  # per alert key; same key does not re-fire unless material
POST_SCAN_SUPPRESS_SEC = 10 * 60
POST_SCAN_DEFERRED_MAX_SEC = 60 * 60  # drop queued post-scan alerts after 60 minutes
DONE_PLAN_STATUSES = frozenset({"FILLED", "CANCELED", "CANCELLED", "EXPIRED", "REJECTED"})
# Trading-run self-edits recorded in ledger['self_changes']. Watcher reads only.
SELF_CHANGE_WINDOW_SEC = 30 * 60
SELF_CHANGE_KEEP_SEC = 24 * 3600
JZ_CLIENT_PREFIXES = ("jz", "jzu")
DEEPSEEK_URL = "https://api.deepseek.com/chat/completions"
DEEPSEEK_MODEL = "deepseek-chat"

ENV_KEYS = (
    "BINANCE_API_KEY",
    "BINANCE_API_SECRET",
    "DEEPSEEK_API_KEY",
    "WAKE_WEBHOOK_URL",
    "WAKE_WEBHOOK_KEY",
    "WAKE_WEBHOOK_HEADER",
    "WAKE_WEBHOOK_PREFIX",
)

ALLOWED_GET = frozenset(
    {
        "/fapi/v3/account",
        "/fapi/v2/positionRisk",
        "/fapi/v3/positionRisk",
        "/fapi/v1/openOrders",
        "/fapi/v1/openAlgoOrders",
        "/fapi/v1/klines",
        "/fapi/v1/premiumIndex",
        "/fapi/v1/ticker/price",
        "/fapi/v1/ticker/24hr",
        "/fapi/v1/exchangeInfo",
    }
)

_STOP = False
_DRY_RUN_LEVELS = False
_LEVELS_PATH_OVERRIDE = None
_DRY_RUN_NO_POST = False
_WATCHLIST_PATH_OVERRIDE = None


def log_print(msg: str) -> None:
    ts = now_iso()
    sys.stdout.write(f"{ts} {redact(msg)}\n")
    sys.stdout.flush()


def now() -> datetime:
    return datetime.now(TZ)


def now_iso() -> str:
    return now().replace(microsecond=0).isoformat()


def redact(s: object) -> str:
    text = str(s)
    for k in ENV_KEYS:
        v = os.environ.get(k)
        if v and len(v) >= 4:
            text = text.replace(v, "***")
    text = re.sub(r"signature=[A-Fa-f0-9]+", "signature=***", text, flags=re.I)
    text = re.sub(r"sk-[A-Za-z0-9_\-]+", "sk-***", text)
    text = re.sub(r"Bearer\s+\S+", "Bearer ***", text, flags=re.I)
    return text


def load_env_file() -> None:
    if not ENV_PATH.exists():
        return
    for line in ENV_PATH.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k, v = k.strip(), v.strip()
        if not k:
            continue
        try:
            if v[:1] in "\"'":
                v = json.loads(v)
        except Exception:
            if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
                v = v[1:-1]
        if k not in os.environ or not os.environ.get(k):
            os.environ[k] = str(v)


def persist_env() -> int:
    """Write env keys only if a .env already exists in DIR. Never create one."""
    existing: dict[str, str] = {}
    if not ENV_PATH.exists():
        return 0
    if ENV_PATH.exists():
        load_into = {}
        for line in ENV_PATH.read_text().splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k, v = k.strip(), v.strip()
            try:
                if v[:1] in "\"'":
                    v = json.loads(v)
            except Exception:
                if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
                    v = v[1:-1]
            if k:
                load_into[k] = str(v)
        existing = load_into
    n = 0
    for k in ENV_KEYS:
        val = os.environ.get(k)
        if val:
            existing[k] = val
            n += 1
    DIR.mkdir(parents=True, exist_ok=True)
    lines = ["# watcher secrets — chmod 600, do not commit or print\n"]
    for k, v in existing.items():
        lines.append(f"{k}={json.dumps(v, ensure_ascii=False)}\n")
    tmp = ENV_PATH.with_name(".env.tmp")
    tmp.write_text("".join(lines))
    os.chmod(tmp, 0o600)
    tmp.replace(ENV_PATH)
    os.chmod(ENV_PATH, 0o600)
    return n


def parse_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        t = ts.strip()
        if t.endswith("Z"):
            t = t[:-1] + "+00:00"
        dt = datetime.fromisoformat(t)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=TZ)
        return dt.astimezone(TZ)
    except Exception:
        return None


def fnum(x, default=None):
    try:
        if x is None or x == "":
            return default
        return float(x)
    except (TypeError, ValueError):
        return default


def load_json(path: Path, default):
    try:
        if not path.exists():
            return default
        return json.loads(path.read_text())
    except Exception:
        return default


def write_json(path: Path, obj) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n")
    tmp.replace(path)


def append_log(row: dict) -> None:
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    with LOG_PATH.open("a") as f:
        f.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")


def bn_get(path: str, params=None, signed: bool = True):
    """Signed or public GET only. Refuses any other method or path."""
    if path not in ALLOWED_GET:
        raise ValueError(f"blocked path: {path}")
    from fut import req

    return req("GET", path, params, signed)


def is_err(r) -> bool:
    return isinstance(r, dict) and "http_error" in r


def fetch_open_positions():
    r = bn_get("/fapi/v2/positionRisk")
    if is_err(r):
        return None, f"positionRisk HTTP {r.get('http_error')}"
    if not isinstance(r, list):
        return None, "positionRisk unexpected response"
    out = []
    for p in r:
        amt = fnum(p.get("positionAmt"), 0.0) or 0.0
        if amt == 0:
            continue
        side = (p.get("positionSide") or "").upper()
        if side in ("", "BOTH"):
            side = "LONG" if amt > 0 else "SHORT"
        out.append(
            {
                "symbol": p.get("symbol"),
                "positionSide": side,
                "qty": abs(amt),
                "entry": fnum(p.get("entryPrice")),
                "mark": fnum(p.get("markPrice")),
                "uPnL": fnum(p.get("unRealizedProfit")),
                "leverage": p.get("leverage"),
                "marginType": p.get("marginType"),
                "isolatedMargin": fnum(p.get("isolatedMargin")),
                "liquidationPrice": fnum(p.get("liquidationPrice")),
            }
        )
    return out, None


def fetch_open_orders():
    normal = bn_get("/fapi/v1/openOrders")
    if is_err(normal):
        return None, f"openOrders HTTP {normal.get('http_error')}"
    algo = bn_get("/fapi/v1/openAlgoOrders")
    if is_err(algo):
        return None, f"openAlgoOrders HTTP {algo.get('http_error')}"
    out = []
    if isinstance(normal, list):
        for o in normal:
            out.append(
                {
                    "kind": "normal",
                    "id": str(o.get("orderId", "")),
                    "clientId": o.get("clientOrderId") or "",
                    "symbol": o.get("symbol"),
                    "side": o.get("side"),
                    "positionSide": o.get("positionSide"),
                    "type": o.get("type"),
                    "qty": fnum(o.get("origQty")),
                    "trigger": fnum(o.get("stopPrice")),
                    "status": o.get("status"),
                    "closePosition": bool(o.get("closePosition")),
                }
            )
    if isinstance(algo, list):
        for o in algo:
            out.append(
                {
                    "kind": "algo",
                    "id": str(o.get("algoId", "")),
                    "clientId": o.get("clientAlgoId") or "",
                    "symbol": o.get("symbol"),
                    "side": o.get("side"),
                    "positionSide": o.get("positionSide"),
                    "type": o.get("orderType") or o.get("type"),
                    "qty": fnum(o.get("quantity")),
                    "trigger": fnum(o.get("triggerPrice")),
                    "status": o.get("algoStatus"),
                    "closePosition": bool(o.get("closePosition")),
                }
            )
    return out, None


def fetch_klines(symbol: str, interval: str, limit: int = 6):
    r = bn_get(
        "/fapi/v1/klines",
        {"symbol": symbol, "interval": interval, "limit": limit},
        signed=False,
    )
    if is_err(r) or not isinstance(r, list):
        return None
    return r


def compact_klines(klines, n=6) -> str:
    parts = []
    for k in (klines or [])[-n:]:
        try:
            parts.append(f"{k[1]},{k[2]},{k[3]},{k[4]}")
        except Exception:
            continue
    return ";".join(parts)


def candle_move(k) -> tuple[float, int] | None:
    try:
        o, c = float(k[1]), float(k[4])
        if o == 0:
            return None
        return (c - o) / o, int(k[0])
    except Exception:
        return None


def load_ledger():
    return load_json(LEDGER_PATH, {})


def open_trades_from_ledger(ledger: dict) -> list[dict]:
    """Open trades, plus any open_positions not yet copied into trades."""
    trades = []
    seen = set()
    if not isinstance(ledger, dict):
        return trades
    for t in ledger.get("trades") or []:
        if not isinstance(t, dict):
            continue
        if (t.get("status") or "").lower() == "open":
            trades.append(t)
            k = trade_key(t.get("symbol"), side_of_trade(t))
            if k != "|":
                seen.add(k)
    ops = ledger.get("open_positions")
    if isinstance(ops, dict):
        ops = list(ops.values())
    if not isinstance(ops, list):
        ops = []
    for t in ops:
        if not isinstance(t, dict):
            continue
        status = (t.get("status") or "open").lower()
        if status not in ("open", ""):
            continue
        k = trade_key(t.get("symbol"), side_of_trade(t))
        if not k or k == "|" or k in seen:
            continue
        trades.append(t)
        seen.add(k)
    return trades


def trade_key(symbol, side) -> str:
    return f"{symbol}|{(side or '').upper()}"


def side_of_trade(t: dict) -> str:
    s = (t.get("positionSide") or t.get("side") or "").upper()
    if s in ("BUY",):
        return "LONG"
    if s in ("SELL",):
        return "SHORT"
    return s


def trade_entry(t: dict) -> float | None:
    if t.get("entry_price") is not None and t.get("entry_price") != "":
        return fnum(t.get("entry_price"))
    return fnum(t.get("entry"))


_logged_bad_plans: set[str] = set()


def tranche_plan_of(t: dict | None) -> dict:
    """Return tranche_plan as a dict. Plain-text or other types are ignored."""
    if not isinstance(t, dict):
        return {}
    plan = t.get("tranche_plan")
    if plan is None or plan == "":
        return {}
    if isinstance(plan, dict):
        return plan
    tid = str(t.get("id") or t.get("symbol") or "?")
    if tid not in _logged_bad_plans:
        _logged_bad_plans.add(tid)
        log_print(
            f"tranche_plan not a dict for {tid} ({type(plan).__name__}); ignoring plan text"
        )
    return {}


def r_value(t: dict) -> float | None:
    try:
        plan = tranche_plan_of(t)
        r = fnum(plan.get("R"))
        if r and r > 0:
            return r
        entry, sl = trade_entry(t), fnum(t.get("sl") if t.get("sl") is not None else plan.get("sl"))
        if entry is not None and sl is not None and entry != sl:
            return abs(entry - sl)
        return None
    except Exception:
        log_print("r_value parse error: " + redact(traceback.format_exc().splitlines()[-1]))
        return None


def one_r_price(t: dict, R: float | None) -> float | None:
    try:
        plan = tranche_plan_of(t)
        for key in ("trigger_1R", "be_trigger", "breakeven_trigger", "move_stop_at", "move_sl_at"):
            v = fnum(plan.get(key))
            if v:
                return v
            raw = plan.get(key)
            if isinstance(raw, str):
                m = re.search(r"([0-9]+(?:\.[0-9]+)?)", raw.replace(",", ""))
                if m:
                    try:
                        parsed = float(m.group(1))
                        if parsed > 0:
                            return parsed
                    except ValueError:
                        pass
        runner = ""
        if isinstance(plan.get("runner"), dict):
            runner = str(plan["runner"].get("exit") or plan["runner"])
        else:
            runner = str(plan.get("runner") or "")
        m = re.search(r"1R\s*\(([0-9]*\.?[0-9]+)\)", runner)
        if m:
            return float(m.group(1))
        entry = trade_entry(t)
        if entry is None or not R:
            return None
        side = side_of_trade(t)
        if side in ("LONG", "BUY"):
            return entry + R
        if side in ("SHORT", "SELL"):
            return entry - R
        return None
    except Exception:
        log_print("one_r_price parse error: " + redact(traceback.format_exc().splitlines()[-1]))
        return None


def _plan_item_status(item) -> str:
    if isinstance(item, dict):
        return str(item.get("status") or "").upper()
    return ""


def trade_levels(t: dict) -> list[dict]:
    try:
        plan = tranche_plan_of(t)
        R = r_value(t)
        levels = []
        for key in ("tp1", "tp2", "tp3"):
            item = plan.get(key)
            px = None
            status = None
            qty = None
            rr = None
            if isinstance(item, dict):
                px = fnum(item.get("price"))
                status = item.get("status")
                qty = fnum(item.get("qty"))
                rr = fnum(item.get("R"))
            elif item is not None and not isinstance(item, (dict, list)):
                # TP plan saved as a bare number or plain text; do not crash.
                px = fnum(item)
            if px is None:
                px = fnum(t.get(key))
            if px is None:
                continue
            levels.append(
                {
                    "name": key,
                    "kind": "tp",
                    "price": px,
                    "R": rr,
                    "qty": qty,
                    "status": status,
                }
            )
        if t.get("tp") is not None:
            px = fnum(t.get("tp"))
            if px is not None and not any(abs(L["price"] - px) < 1e-12 for L in levels):
                levels.append({"name": "tp", "kind": "tp", "price": px, "R": fnum(t.get("rr"))})
        px1 = one_r_price(t, R)
        if px1 is not None:
            levels.append({"name": "trigger_1R", "kind": "trigger", "price": px1, "R": 1.0})
        sl = fnum(t.get("sl") if t.get("sl") is not None else plan.get("sl"))
        if sl is not None:
            levels.append({"name": "sl", "kind": "sl", "price": sl})
        return levels
    except Exception:
        log_print("trade_levels parse error: " + redact(traceback.format_exc().splitlines()[-1]))
        return []


def stop_at_breakeven(t: dict) -> bool:
    """True if the ledger says the stop was already moved to/beyond entry."""
    plan = tranche_plan_of(t)
    moved = plan.get("breakeven_moved_at") or t.get("breakeven_moved_at")
    if moved:
        return True
    entry = trade_entry(t)
    sl = fnum(t.get("sl") if t.get("sl") is not None else plan.get("sl"))
    if entry is None or sl is None:
        return False
    side = side_of_trade(t)
    if side in ("LONG", "BUY"):
        return sl >= entry * 0.9995
    if side in ("SHORT", "SELL"):
        return sl <= entry * 1.0005
    return False


def tranche_is_done(t: dict, level: dict) -> bool:
    """Skip proximity alerts for a TP already filled/canceled, or 1R after BE."""
    kind = level.get("kind")
    name = str(level.get("name") or "")
    if kind == "tp":
        st = str(level.get("status") or "").upper()
        if st in DONE_PLAN_STATUSES:
            return True
        plan = tranche_plan_of(t)
        item = plan.get(name)
        if _plan_item_status(item) in DONE_PLAN_STATUSES:
            return True
        for f in t.get("fills") or []:
            if isinstance(f, dict) and str(f.get("type") or "").lower() == name.lower():
                return True
        return False
    if kind == "trigger" and name in ("trigger_1R", "be_trigger", "breakeven_trigger"):
        return stop_at_breakeven(t)
    return False


def latest_full_scan_at(ledger: dict | None):
    """Latest full-scan time from last_full_scan_at or a full_run/full_scan run_log row."""
    if not isinstance(ledger, dict):
        return None
    cands = []
    for key in ("last_full_scan_at", "last_full_scan"):
        dt = parse_iso(ledger.get(key))
        if dt is not None:
            cands.append(dt)
    for row in ledger.get("run_log") or []:
        if not isinstance(row, dict):
            continue
        typ = str(row.get("type") or "").lower()
        if "full_scan" in typ or "full_run" in typ:
            dt = parse_iso(row.get("ts"))
            if dt is not None:
                cands.append(dt)
    return max(cands) if cands else None


def _cooldown_ts(entry):
    if isinstance(entry, str):
        return parse_iso(entry)
    if isinstance(entry, dict):
        return parse_iso(entry.get("ts") or entry.get("at"))
    return None


def _wake_item_key(it) -> str | None:
    if not isinstance(it, dict):
        return None
    key = it.get("key") or it.get("reason")
    return key or None


def _iso_from_dt(dt) -> str:
    if isinstance(dt, datetime):
        return dt.replace(microsecond=0).isoformat()
    return now_iso()


def in_post_scan_window(ledger: dict | None, now_dt=None) -> bool:
    now_dt = now_dt or now()
    scan_at = latest_full_scan_at(ledger)
    if scan_at is None:
        return False
    return (now_dt - scan_at).total_seconds() < POST_SCAN_SUPPRESS_SEC


def _deferred_level_id(rec) -> str | None:
    """Watch-level id from a deferred record, if this is a level_hit alert."""
    if not isinstance(rec, dict):
        return None
    lh = rec.get("level_hit")
    if isinstance(lh, dict) and lh.get("id"):
        return str(lh.get("id"))
    if rec.get("level_id"):
        return str(rec.get("level_id"))
    key = _wake_item_key(rec) or ""
    if key.startswith("level_hit:"):
        return key.split(":", 1)[1] or None
    return None


def _load_active_watch_levels(now_dt=None):
    """Return active watch-level dicts, or None if the levels file could not be read."""
    try:
        from levels import load_watch_levels

        levels, err = load_watch_levels(
            watch_levels_path(), load_json, parse_iso, now_dt or now()
        )
        if err:
            return None
        return [lv for lv in (levels or []) if isinstance(lv, dict) and lv.get("id")]
    except Exception:
        return None


def _active_level_ids(now_dt=None):
    """Return the set of currently active (non-expired) watch-level ids.

    None means the levels file could not be read, so callers must not
    prune deferred level hits (avoid dropping alerts on a transient read error).
    An empty set means the file was readable and no levels are active.
    """
    levels = _load_active_watch_levels(now_dt)
    if levels is None:
        return None
    return {lv["id"] for lv in levels if lv.get("id")}


def _symbols_needing_15m_bars(levels, zone_state, fingerprints) -> list:
    """Symbols that need a last-closed 15m bar this cycle.

    Includes currently entered zones (for confirm evaluation) and symbols of
    fingerprints that already have a stamped confirm (so a later fully-outside
    bar can be observed even after entered is cleared). Reuses last_closed_15m_map.
    """
    from levels import KIND_ZONE

    seen: set[str] = set()
    out: list = []

    def add(sym):
        if not sym:
            return
        key = str(sym)
        if key not in seen:
            seen.add(key)
            out.append(sym)

    id_to_symbol = {}
    for lv in levels or []:
        if not isinstance(lv, dict):
            continue
        lid = lv.get("id")
        if lid:
            id_to_symbol[lid] = lv.get("symbol")
        if lv.get("kind") in KIND_ZONE:
            st = (zone_state or {}).get(lid) or {}
            if st.get("entered"):
                add(lv.get("symbol"))
    for lid, rec in (fingerprints or {}).items():
        if not isinstance(rec, dict):
            continue
        if rec.get("confirm_emitted") and rec.get("confirm_bar") is not None:
            add(rec.get("symbol") or id_to_symbol.get(lid))
    return out


def _in_cooldown(cursor: dict, key: str, now_dt, material: bool = False) -> bool:
    if material or not key:
        return False
    cooldowns = (cursor or {}).get("alert_cooldowns") or {}
    ts = _cooldown_ts(cooldowns.get(key))
    if ts is None:
        return False
    return (now_dt - ts).total_seconds() < WAKE_COOLDOWN_SEC


def _compact_level_hit(h):
    if not isinstance(h, dict):
        return None
    out = {
        "id": h.get("id"),
        "symbol": h.get("symbol"),
        "side": h.get("side"),
        "kind": h.get("kind"),
        "mark": h.get("mark"),
        "zone": h.get("zone"),
        "reason": h.get("reason"),
    }
    if h.get("event") is not None:
        out["event"] = h.get("event")
    if h.get("material") is not None:
        out["material"] = h.get("material")
    bar = h.get("confirm_bar", h.get("confirm_candle"))
    if bar is not None:
        out["confirm_bar"] = bar
        out["confirm_candle"] = bar
    return out


def collect_wake_payloads(wake_items):
    """Pull level_hits / watchlist_hits payloads off wake items (incl. deferred)."""
    level_hits = []
    watchlist_hits = []
    seen_l: set[str] = set()
    seen_w: set[str] = set()
    for it in wake_items or []:
        if not isinstance(it, dict):
            continue
        lh = _compact_level_hit(it.get("level_hit"))
        if lh and (lh.get("id") or lh.get("reason")):
            k = lh.get("reason") or f"level_hit:{lh.get('id')}"
            if k not in seen_l:
                seen_l.add(k)
                level_hits.append(lh)
        wh = it.get("watchlist_hit")
        if isinstance(wh, dict):
            k = wh.get("reason") or ""
            if k and k not in seen_w:
                seen_w.add(k)
                watchlist_hits.append(wh)
    return level_hits, watchlist_hits


def prune_post_scan_deferred(cursor: dict, now_dt=None, active_ids=None) -> dict:
    """Drop deferred items older than 60m, or whose level is gone/expired. Dedupe by key."""
    now_dt = now_dt or now()
    raw = (cursor or {}).get("post_scan_deferred") or {}
    if not isinstance(raw, dict):
        raw = {}
    if active_ids is None and any(
        _deferred_level_id(rec) or str(k).startswith("level_hit:")
        for k, rec in raw.items()
    ):
        active_ids = _active_level_ids(now_dt)
    pruned = {}
    for key, rec in raw.items():
        if not key or not isinstance(rec, dict):
            continue
        queued_at = parse_iso(rec.get("queued_at"))
        if queued_at is None or (now_dt - queued_at).total_seconds() > POST_SCAN_DEFERRED_MAX_SEC:
            continue
        lid = _deferred_level_id(rec)
        if lid and active_ids is not None and lid not in active_ids:
            continue
        rec = dict(rec)
        rec["key"] = key
        if not rec.get("reason"):
            rec["reason"] = key
        pruned[key] = rec
    return pruned


def _queue_post_scan_deferred(cursor: dict, item: dict, now_dt) -> None:
    key = _wake_item_key(item)
    if not key:
        return
    deferred = cursor.get("post_scan_deferred")
    if not isinstance(deferred, dict):
        deferred = {}
        cursor["post_scan_deferred"] = deferred
    rec = dict(item)
    rec["key"] = key
    rec["reason"] = rec.get("reason") or key
    if key in deferred and isinstance(deferred[key], dict) and deferred[key].get("queued_at"):
        rec["queued_at"] = deferred[key]["queued_at"]
        # Prefer a fresher level_hit / watchlist_hit payload if provided.
        old = deferred[key]
        merged = dict(old)
        merged.update(rec)
        merged["queued_at"] = old["queued_at"]
        rec = merged
    else:
        rec["queued_at"] = rec.get("queued_at") or _iso_from_dt(now_dt)
    deferred[key] = rec
    cursor["post_scan_deferred"] = deferred


def _store_deferred(cursor: dict, deferred: dict) -> None:
    if deferred:
        cursor["post_scan_deferred"] = deferred
    else:
        cursor.pop("post_scan_deferred", None)


def filter_wake_items(items, cursor: dict, ledger: dict | None, now_dt=None):
    """Drop keys still in the per-key cooldown; queue soft alerts in the post-scan window.

    Material items (e.g. a new 15m confirm) bypass the per-key cooldown.
    Exceptional items (stop/TP fill, price through a stop, new-symbol watchlist
    breakout) bypass the 10-minute post-full-scan suppress.

    Non-exceptional items that would previously have been dropped during the
    post-scan window are stored on cursor["post_scan_deferred"] (keyed by alert
    key, with queued_at and any level_hit / watchlist_hit payload). Per-key
    cooldown drops are not queued. Once the window has passed, previously
    deferred items are returned as wake items (marked deferred_release=True),
    even when `items` is empty. Stale (>60m) and removed/expired level hits
    are dropped from the queue.
    Mutates cursor in place; the caller must persist it.
    """
    now_dt = now_dt or now()
    if cursor is None or not isinstance(cursor, dict):
        cursor = {}
    prune_out_of_scope_soft_queues(cursor)
    in_post_scan = in_post_scan_window(ledger, now_dt)
    cursor["post_scan_deferred"] = prune_post_scan_deferred(cursor, now_dt)
    if not cursor.get("post_scan_deferred"):
        cursor.pop("post_scan_deferred", None)

    items = filter_scope_wake_items(items)
    wake = []
    seen = set()
    for it in items or []:
        if not isinstance(it, dict):
            continue
        key = _wake_item_key(it)
        if not key or key in seen:
            continue
        seen.add(key)
        if _in_cooldown(cursor, key, now_dt, material=bool(it.get("material"))):
            continue
        if in_post_scan and not it.get("exceptional"):
            _queue_post_scan_deferred(cursor, it, now_dt)
            continue
        wake.append(it)

    # After the window, release whatever is still queued and not in cooldown.
    if not in_post_scan:
        still = dict(cursor.get("post_scan_deferred") or {})
        released = []
        for key, rec in list(still.items()):
            if _in_cooldown(cursor, key, now_dt, material=bool(rec.get("material"))):
                still.pop(key, None)
                continue
            if key in seen:
                # A fresh item with the same key is already in `wake`.
                still.pop(key, None)
                continue
            item = dict(rec)
            item["key"] = key
            item["reason"] = rec.get("reason") or key
            item["deferred_release"] = True
            released.append(item)
            still.pop(key, None)
            seen.add(key)
        released = filter_scope_wake_items(released)
        _store_deferred(cursor, still)
        wake = released + wake
    return wake


def items_queued_this_pass(items, cursor: dict) -> bool:
    deferred = (cursor or {}).get("post_scan_deferred") or {}
    if not isinstance(deferred, dict):
        return False
    for it in items or []:
        key = _wake_item_key(it)
        if key and key in deferred:
            return True
    return False


def emit_wake_items(wake_items, cursor: dict, pid=None, state=None, ts=None, log_extra=None) -> dict:
    """Set state urgent, POST the webhook, stamp cooldowns, persist, and log.

    log status is "deferred_release" when any item was released from the
    post-scan queue, otherwise "urgent". Safe to call while the trading
    run lock is held: the wake routine defers itself via runlock.py.
    """
    ts = ts or now_iso()
    if isinstance(cursor, dict):
        prune_out_of_scope_soft_queues(cursor)
    wake_items = filter_scope_wake_items(wake_items)
    if not wake_items:
        if isinstance(cursor, dict):
            cursor["updated_at"] = ts
            write_json(CURSOR_PATH, cursor)
        return state if isinstance(state, dict) else (load_json(STATE_PATH, {}) or {})
    _attach_stable_retry_versions(wake_items)
    state = state if isinstance(state, dict) else (load_json(STATE_PATH, {}) or {})
    reasons_urgent = [it["reason"] for it in wake_items if isinstance(it, dict) and it.get("reason")]
    reasons = list(state.get("reasons") or [])
    for r in reasons_urgent:
        if r not in reasons:
            reasons.insert(0, r)
    state["status"] = "urgent"
    state["reasons"] = reasons
    state["updated_at"] = ts
    state["heartbeat_at"] = ts
    if pid:
        state["pid"] = pid
    level_hits, watchlist_hits = collect_wake_payloads(wake_items)
    if level_hits:
        state["level_hits"] = level_hits
    if watchlist_hits:
        state["watchlist_hits"] = watchlist_hits
    payload = {
        "source": "jiaozi-watcher",
        "status": "urgent",
        "updated_at": ts,
        "reasons": reasons_urgent,
        "positions": state.get("positions") or [],
    }
    if level_hits:
        payload["level_hits"] = level_hits
    if watchlist_hits:
        payload["watchlist_hits"] = watchlist_hits
    webhook_result = None
    if webhook_configured():
        webhook_result = post_webhook(payload)
        state["wake_attempted"] = True
        state["wake_webhook"] = {
            "ok": webhook_result.get("ok"),
            "http_status": webhook_result.get("http_status"),
            "error": webhook_result.get("error"),
        }
    else:
        state["wake_attempted"] = True
        state["wake_webhook"] = {"ok": None, "http_status": None, "error": "not_configured"}
    _stamp_level_fingerprints(
        cursor,
        _items_delivered_by_webhook(wake_items, webhook_result),
        webhook_result,
        last_closed_15m=cursor.get("level_last_closed_15m") or {},
    )
    _apply_wake_retry_result(cursor, wake_items, webhook_result)
    write_json(STATE_PATH, state)
    touch_heartbeat()
    cursor["last_wake_at"] = ts
    cursor["last_wake_reasons"] = reasons_urgent
    cursor["last_status"] = "urgent"
    cursor["alert_cooldowns"] = stamp_alert_cooldowns(
        cursor, _cooldown_items_for_webhook(wake_items, webhook_result), ts
    )
    cursor["updated_at"] = ts
    write_json(CURSOR_PATH, cursor)
    log_status = (
        "deferred_release"
        if any(isinstance(it, dict) and it.get("deferred_release") for it in wake_items)
        else "urgent"
    )
    log_row = {
        "ts": ts,
        "status": log_status,
        "wake": True,
        "webhook_http": None if not webhook_result else webhook_result.get("http_status"),
        "reasons": reasons_urgent[:8],
    }
    if level_hits:
        log_row["level_hits"] = [h.get("id") for h in level_hits]
    if watchlist_hits:
        log_row["watchlist_hits"] = [h.get("reason") for h in watchlist_hits]
    if log_extra:
        log_row.update(log_extra)
    append_log(log_row)
    log_print(
        f"{log_status} wake=True reasons={reasons_urgent[:8]} "
        f"ids={[h.get('id') for h in level_hits]}"
    )
    return state


def flush_deferred_wakes(pid=None) -> list:
    """Release due post-scan deferred items even when this cycle has no new hits.

    No-op (and no cursor write) when both queues are empty and prune did
    not change the retry queue. Prune is compared against the pre-prune
    snapshot and persisted even when every retry is removed and there is
    no wake (so a reboot cannot resurrect expired/maxed/removed records).
    Soft retries are never copied into post_scan_deferred.
    """
    cursor = load_json(CURSOR_PATH, {}) or {}
    before_def = dict(cursor.get("post_scan_deferred") or {})
    before_retry = dict(cursor.get(LEVEL_WAKE_RETRY_KEY) or {})
    ledger = load_ledger()
    wake_items = _wake_items_with_due_retries([], cursor, ledger)
    has_deferred = bool(cursor.get("post_scan_deferred") or {})
    has_retries = bool(cursor.get(LEVEL_WAKE_RETRY_KEY) or {})
    retry_dirty = (cursor.get(LEVEL_WAKE_RETRY_KEY) or {}) != before_retry
    if not wake_items and not has_deferred and not has_retries and not retry_dirty:
        return []
    if wake_items:
        emit_wake_items(wake_items, cursor, pid=pid)
        return wake_items
    after_def = cursor.get("post_scan_deferred") or {}
    after_retry = cursor.get(LEVEL_WAKE_RETRY_KEY) or {}
    if after_def != before_def or after_retry != before_retry:
        cursor["updated_at"] = now_iso()
        write_json(CURSOR_PATH, cursor)
    return []


def stamp_alert_cooldowns(cursor: dict, items, ts: str | None = None) -> dict:
    out = dict((cursor or {}).get("alert_cooldowns") or {})
    ts = ts or now_iso()
    now_dt = parse_iso(ts) or now()
    for it in items or []:
        key = it.get("key") or it.get("reason")
        if key:
            out[key] = ts
    # Drop stamps older than 24h so the cursor stays small.
    pruned = {}
    for k, v in out.items():
        dt = _cooldown_ts(v)
        if dt is None or (now_dt - dt).total_seconds() < 24 * 3600:
            pruned[k] = v
    return pruned


_last_closed_15m_cache: dict = {}


def last_closed_15m_map(symbols) -> dict:
    """Last fully closed 15m bar per symbol. Public klines only. Cached per 15m bucket."""
    out = {}
    bucket = int(now().timestamp()) // 900
    for sym in symbols or []:
        if not sym:
            continue
        prev = _last_closed_15m_cache.get(sym)
        if prev and prev[0] == bucket:
            if prev[1] is not None:
                out[sym] = prev[1]
            continue
        data = None
        try:
            kl = fetch_klines(sym, "15m", 3)
            if kl and len(kl) >= 2:
                bar = kl[-2]
                data = {
                    "open_time": int(bar[0]),
                    "close": float(bar[4]),
                    "high": float(bar[2]),
                    "low": float(bar[3]),
                }
        except Exception:
            data = None
        if data is not None:
            _last_closed_15m_cache[sym] = (bucket, data)
            out[sym] = data
        # On failure, do not cache, so the next minute can retry.
    return out



def _level_repeat_now_ts(now_dt=None) -> float:
    now_dt = now_dt or now()
    try:
        return now_dt.timestamp()
    except Exception:
        return now().timestamp()


def _level_repeat_delivery(webhook_result) -> dict:
    """Map a watcher webhook result to the stampable delivery flags."""
    if webhook_result is None:
        return {
            "http_ok": False,
            "dry_run": bool(_DRY_RUN_NO_POST or _DRY_RUN_LEVELS),
            "failed": True,
            "dedup_skipped": False,
            "prior_success_known": False,
        }
    http = webhook_result.get("http_status")
    return {
        "http_ok": http == 200,
        "dry_run": bool(_DRY_RUN_NO_POST or _DRY_RUN_LEVELS) or http == "dry-run",
        "failed": webhook_result.get("ok") is False,
        "dedup_skipped": http == "dedup-skipped",
        "prior_success_known": False,
    }


def _filter_repeated_level_items(items, cursor: dict, last_closed_15m=None, now_dt=None):
    """Drop same-version zone re-touches before queue/webhook. Never drops queued or exceptional items."""
    from level_repeat_dedupe import filter_items

    now_dt = now_dt or now()
    active = _load_active_watch_levels(now_dt)
    levels_read_ok = active is not None
    deferred = cursor.get("post_scan_deferred") if isinstance(cursor, dict) else None
    queued_keys = set(deferred.keys()) if isinstance(deferred, dict) else set()
    fps = (cursor or {}).get("level_event_fingerprints") or {}
    kept, _suppressed, fps2 = filter_items(
        items or [],
        fps,
        now_ts=_level_repeat_now_ts(now_dt),
        last_closed_15m=last_closed_15m or {},
        active_levels=active,
        already_queued_keys=queued_keys,
        levels_read_ok=levels_read_ok,
    )
    if isinstance(cursor, dict):
        cursor["level_event_fingerprints"] = fps2
    return kept


def _items_safe_to_stamp(items, cursor=None) -> list:
    """Do not let an obsolete enter retry clear an acknowledged confirm.

    A same-batch confirm always wins over an enter of that snapshot. An
    already-stamped confirm only suppresses ``retry_release`` enters; a
    later new-cycle enter after re-arm must still stamp and clear confirm.
    """
    safe = [it for it in (items or []) if isinstance(it, dict)]
    batch_confirm = set()
    for it in safe:
        if _is_confirm_item(it):
            lid = _retry_level_id(it)
            if lid:
                batch_confirm.add((str(lid), _snapshot_retry_version(it)))
    already = _confirmed_fingerprint_keys(cursor)
    out = []
    for it in safe:
        if not _is_confirm_item(it):
            lid = _retry_level_id(it)
            key = (str(lid), _snapshot_retry_version(it)) if lid else None
            if key and key in batch_confirm:
                continue
            if key and it.get("retry_release") and key in already:
                continue
        out.append(it)
    return out

def _drop_confirmed_enter_retries(cursor: dict) -> dict:
    """Retire queued same-version enters after confirm has been acknowledged."""
    if not isinstance(cursor, dict):
        return {}
    confirmed = _confirmed_fingerprint_keys(cursor)
    queue = dict(cursor.get(LEVEL_WAKE_RETRY_KEY) or {})
    if not confirmed or not queue:
        return queue
    for identity in list(queue):
        parts = str(identity).split("|", 3)
        if len(parts) >= 4 and parts[1] == "enter" and (parts[0], parts[3]) in confirmed:
            queue.pop(identity, None)
    cursor[LEVEL_WAKE_RETRY_KEY] = queue
    return queue

def _confirmed_fingerprint_keys(cursor) -> set:
    """(level_id, version) pairs whose confirm has already been acknowledged."""
    keys = set()
    fps = (cursor or {}).get("level_event_fingerprints") if isinstance(cursor, dict) else None
    if not isinstance(fps, dict):
        return keys
    for lid, rec in fps.items():
        if isinstance(rec, dict) and rec.get("confirm_emitted") and rec.get("version") is not None:
            keys.add((str(lid), str(rec.get("version"))))
    return keys

def _stamp_level_fingerprints(cursor: dict, items, webhook_result, last_closed_15m=None, now_dt=None) -> dict:
    """Stamp fingerprints only after a real successful POST. Mutates cursor."""
    from level_repeat_dedupe import evaluate_rearm, stamp_on_delivery

    now_dt = now_dt or now()
    if not isinstance(cursor, dict):
        return cursor
    delivery = _level_repeat_delivery(webhook_result)
    fps = cursor.get("level_event_fingerprints") or {}
    active = _load_active_watch_levels(now_dt)
    levels_read_ok = active is not None
    now_ts = _level_repeat_now_ts(now_dt)
    for it in _items_safe_to_stamp(items, cursor):
        fps = evaluate_rearm(
            fps, it, last_closed_15m or {}, active, now_ts, levels_read_ok=levels_read_ok
        )
        fps = stamp_on_delivery(fps, it, now_ts, delivery, active_levels=active)
        cursor["level_event_fingerprints"] = fps
    _drop_confirmed_enter_retries(cursor)
    return cursor


def _observe_and_store_outside_bars(cursor: dict, last_closed_15m=None, now_dt=None) -> dict:
    """Persist qualifying fully-outside closed bars on no-hit cycles. Mutates cursor."""
    from level_repeat_dedupe import observe_outside_bars

    if not isinstance(cursor, dict):
        return cursor
    now_dt = now_dt or now()
    active = _load_active_watch_levels(now_dt)
    cursor["level_event_fingerprints"] = observe_outside_bars(
        cursor.get("level_event_fingerprints") or {},
        last_closed_15m or {},
        active,
        _level_repeat_now_ts(now_dt),
        levels_read_ok=active is not None,
    )
    return cursor


def _item_delivery_guard_key(item) -> str:
    """Guard key for a wake item, matching _payload_reason_guard_key / _wake_guard."""
    from level_repeat_dedupe import wake_guard_key

    if not isinstance(item, dict):
        return ""
    reason = item.get("reason") or ""
    lh = item.get("level_hit") if isinstance(item.get("level_hit"), dict) else {}
    event = item.get("event") or lh.get("event")
    bar = item.get("confirm_bar", item.get("confirm_candle"))
    if bar is None:
        bar = lh.get("confirm_bar", lh.get("confirm_candle"))
    if event or bar is not None:
        return wake_guard_key(reason, event, bar)
    return reason


def _items_delivered_by_webhook(items, webhook_result) -> list:
    """Return only items whose event identities were actually POSTed.

    A 200 for a remaining subset is not proof that every original wake item
    was delivered. If the result has no delivered identity list, stamp nothing.
    """
    if not isinstance(webhook_result, dict):
        return []
    keys = [k for k in (webhook_result.get("delivered_guard_keys") or []) if k]
    if not keys:
        return []
    keyset = set(keys)
    out = []
    for it in items or []:
        if isinstance(it, dict) and _item_delivery_guard_key(it) in keyset:
            out.append(it)
    return out


LEVEL_WAKE_RETRY_KEY = "level_wake_retries"


def _retry_versions(items=None, now_dt=None):
    """Return ({level_id: version}, levels_read_ok)."""
    from level_repeat_dedupe import item_level_id, level_version

    now_dt = now_dt or now()
    active = _load_active_watch_levels(now_dt)
    versions = {}
    ok = active is not None
    if ok:
        for lv in active:
            lid = lv.get("id")
            if lid:
                versions[str(lid)] = level_version(lv)
    for it in items or []:
        lid = item_level_id(it)
        if lid and str(lid) not in versions:
            versions[str(lid)] = level_version(it, active)
    return versions, ok


def _attach_stable_retry_versions(items, now_dt=None) -> list:
    """Attach versions to a batch using one levels read. Mutates items."""
    now_dt = now_dt or now()
    active = _load_active_watch_levels(now_dt)
    ok = active is not None
    out = []
    for it in items or []:
        if isinstance(it, dict):
            _attach_stable_retry_version(it, active, levels_read_ok=ok)
            out.append(it)
    return out

def _attach_stable_retry_version(item, active_levels=None, levels_read_ok=False) -> dict:
    """Stamp a stable full semantic version once, before POST or enqueue.

    A good active read may fill only missing identity fields (e.g. a legacy
    payload that omitted side). An already stamped version is never replaced.
    If the snapshot is incomplete and cannot be completed, leave version
    unset rather than inventing the current desk version.
    """
    from level_repeat_dedupe import level_version

    if not isinstance(item, dict):
        return item
    existing = _explicit_retry_version(item)
    if existing is not None:
        return item
    version = None
    match = _matching_active_level(item, active_levels) if levels_read_ok else None
    if levels_read_ok and match is not None:
        version = level_version(item, [match])
    elif _item_identity_complete(item):
        version = level_version(item)
    if version is None:
        return item
    item["version"] = version
    lh = item.get("level_hit")
    if isinstance(lh, dict) and lh.get("version") is None:
        lh["version"] = version
    return item

def _matching_active_level(item, active_levels):
    from level_repeat_dedupe import item_level_id

    lid = item_level_id(item) if isinstance(item, dict) else None
    if not lid:
        return None
    rows = active_levels
    if isinstance(active_levels, dict):
        rows = active_levels.values() if not (
            "id" in active_levels or "level_hit" in active_levels
        ) else [active_levels]
    for lv in rows or []:
        if isinstance(lv, dict) and str(lv.get("id") or "") == str(lid):
            return lv
    return None

def _item_identity_complete(item) -> bool:
    """True when id/symbol/side/kind/zone are all present on the payload."""
    if not isinstance(item, dict):
        return False
    inner = item.get("level_hit") if isinstance(item.get("level_hit"), dict) else {}
    payload = dict(inner)
    for key, val in item.items():
        payload.setdefault(key, val)
    if not str(payload.get("id") or "").strip():
        return False
    if not str(payload.get("symbol") or "").strip():
        return False
    if not str(payload.get("side") or "").strip():
        return False
    if not str(payload.get("kind") or "").strip():
        return False
    zone = payload.get("zone")
    if not (isinstance(zone, (list, tuple)) and len(zone) >= 2):
        return False
    try:
        float(zone[0]); float(zone[1])
    except (TypeError, ValueError):
        return False
    return True

def _explicit_retry_version(item) -> str | None:
    """Return a version already traveling with the item, if any."""
    if not isinstance(item, dict):
        return None
    for source in (item, item.get("level_hit")):
        if isinstance(source, dict) and source.get("version") is not None:
            return str(source.get("version"))
    return None

def _snapshot_retry_version(item) -> str:
    """Version of the event as snapshotted on the item, not a later desk file.

    Does not consult the current-active map, so a later config change cannot
    relabel an old event. Prefers an explicit stamped version.
    """
    from level_repeat_dedupe import level_version

    existing = _explicit_retry_version(item)
    if existing is not None:
        return existing
    return level_version(item or {})

def _retry_identity_for(item, versions=None):
    from level_wake_retry import retry_identity

    if not isinstance(item, dict):
        return None
    # Prefer the version that traveled with the item. The optional map is only
    # a fallback for a first-time snapshot that has no version field.
    version = _explicit_retry_version(item)
    if version is None and _item_identity_complete(item):
        # Item-only snapshot; never substitute the current-active map.
        version = _snapshot_retry_version(item)
    return retry_identity(item, version) if version is not None else None


def _prune_wake_retries(cursor: dict, now_dt=None) -> dict:
    """Drop obsolete retry records on a successful levels read. Mutates cursor."""
    from level_wake_retry import prune_obsolete

    if not isinstance(cursor, dict):
        return {}
    now_dt = now_dt or now()
    versions, ok = _retry_versions(now_dt=now_dt)
    queue = prune_obsolete(
        cursor.get(LEVEL_WAKE_RETRY_KEY) or {},
        current_versions=versions if ok else None,
        levels_read_ok=ok,
        now_ts=_level_repeat_now_ts(now_dt),
    )
    cursor[LEVEL_WAKE_RETRY_KEY] = queue
    _drop_confirmed_enter_retries(cursor)
    return cursor.get(LEVEL_WAKE_RETRY_KEY) or {}


def _wake_items_with_due_retries(items, cursor, ledger, now_dt=None) -> list:
    """Prune, apply post-scan/runlock filter, then append due soft retries.

    Used by the fast, full, and idle paths so retries honor the same
    suppression window and are never copied into post_scan_deferred.
    """
    now_dt = now_dt or now()
    _attach_stable_retry_versions(items, now_dt=now_dt)
    _prune_wake_retries(cursor, now_dt=now_dt)
    if isinstance(cursor, dict):
        prune_out_of_scope_soft_queues(cursor)
    wake_items = filter_wake_items(items, cursor, ledger, now_dt)
    merged = _merge_retry_wake_items(
        wake_items, _due_wake_retries(cursor, now_dt=now_dt, ledger=ledger)
    )
    merged = filter_scope_wake_items(merged)
    _attach_stable_retry_versions(merged, now_dt=now_dt)
    return merged

def _due_wake_retries(cursor: dict, now_dt=None, ledger=None) -> list:
    """Original snapshotted enter/confirm items due for a bounded retry.

    Soft retries honor the post-scan suppression window and are not copied
    into post_scan_deferred (the retry queue keeps the original identity).
    An unknown levels read pauses release; it does not wake items as current.
    """
    from level_wake_retry import due_items

    if not isinstance(cursor, dict):
        return []
    now_dt = now_dt or now()
    if in_post_scan_window(ledger if ledger is not None else load_ledger(), now_dt):
        return []
    versions, ok = _retry_versions(now_dt=now_dt)
    due = due_items(
        cursor.get(LEVEL_WAKE_RETRY_KEY) or {},
        _level_repeat_now_ts(now_dt),
        levels_read_ok=ok,
        current_versions=versions if ok else None,
    )
    due = filter_scope_wake_items(due)
    out = []
    for it in due:
        if not isinstance(it, dict):
            continue
        item = dict(it)
        item["retry_release"] = True
        if _explicit_retry_version(item) is None:
            lid = _retry_level_id(item)
            ev = item.get("event") or (item.get("level_hit") or {}).get("event")
            bar = item.get("confirm_bar", (item.get("level_hit") or {}).get("confirm_bar"))
            for rec in (cursor.get(LEVEL_WAKE_RETRY_KEY) or {}).values():
                if not isinstance(rec, dict) or rec.get("version") is None:
                    continue
                if str(rec.get("level_id") or "") != str(lid or ""):
                    continue
                if (rec.get("event") or "") != (ev or ""):
                    continue
                if rec.get("confirm_bar") != bar and ev == "confirm":
                    continue
                item["version"] = str(rec["version"])
                break
        if _explicit_retry_version(item) is None and _item_identity_complete(item):
            item["version"] = _snapshot_retry_version(item)
        out.append(item)
    return out


def _is_confirm_item(item) -> bool:
    from level_repeat_dedupe import item_event

    if not isinstance(item, dict):
        return False
    return item_event(item) == "confirm"

def _retry_level_id(item) -> str | None:
    from level_repeat_dedupe import item_level_id

    if not isinstance(item, dict):
        return None
    return item_level_id(item)

def _merge_retry_wake_items(wake_items, retry_items) -> list:
    """Append due retries after filter/queue.

    Dedup is by delivery-guard key only so same-level enter and confirm can
    coexist in consideration. If a confirm for the same level and snapshot
    version is already in the batch (fresh or retry), a retry-enter is
    withheld this cycle and left on the retry queue until the confirm is
    acknowledged (see _apply_wake_retry_result).
    """
    merged = [it for it in (wake_items or []) if isinstance(it, dict)]
    seen_guard = set()
    confirm_keys = set()
    for it in merged:
        gk = _item_delivery_guard_key(it)
        if gk:
            seen_guard.add(gk)
        if _is_confirm_item(it):
            lid = _retry_level_id(it)
            if lid:
                confirm_keys.add((str(lid), _snapshot_retry_version(it)))
    for it in retry_items or []:
        if not isinstance(it, dict):
            continue
        gk = _item_delivery_guard_key(it)
        if gk and gk in seen_guard:
            continue
        if not _is_confirm_item(it):
            lid = _retry_level_id(it)
            if lid and (str(lid), _snapshot_retry_version(it)) in confirm_keys:
                # Same-version confirm is going out; do not also POST the enter.
                continue
        merged.append(it)
        if gk:
            seen_guard.add(gk)
        if _is_confirm_item(it):
            lid = _retry_level_id(it)
            if lid:
                confirm_keys.add((str(lid), _snapshot_retry_version(it)))
    return merged


def _attempted_wake_items(items, webhook_result) -> list:
    """Items actually included in the POST body (not wake-guard dropped)."""
    if not isinstance(webhook_result, dict):
        return []
    keys = [k for k in (webhook_result.get("attempted_guard_keys") or []) if k]
    if not keys:
        return []
    keyset = set(keys)
    return [it for it in (items or []) if isinstance(it, dict) and _item_delivery_guard_key(it) in keyset]


def _retry_identities_for_items(items, versions) -> list:
    out = []
    for it in items or []:
        ident = _retry_identity_for(it, versions)
        if ident:
            out.append(ident)
    return out



def _classify_webhook_result(webhook_result) -> str:
    """Map watcher webhook results onto the retry helper's attempt classes."""
    from level_wake_retry import classify_attempt

    if not isinstance(webhook_result, dict):
        return classify_attempt(webhook_result)
    http = webhook_result.get("http_status")
    err = webhook_result.get("error")
    if http in ("dedup-skipped", "dry-run") or err == "not_configured":
        return "not_attempted"
    return classify_attempt(webhook_result)


def _apply_wake_retry_result(cursor: dict, wake_items, webhook_result, now_dt=None) -> dict:
    """Enqueue failed/ambiguous first enter/confirm; consume only real 200 identities."""
    from level_wake_retry import apply_attempt_result, is_retryable_item

    if not isinstance(cursor, dict):
        return cursor
    now_dt = now_dt or now()
    _attach_stable_retry_versions(wake_items, now_dt=now_dt)
    attempted = []
    for it in _attempted_wake_items(wake_items, webhook_result):
        item = dict(it)
        if _explicit_retry_version(item) is None:
            continue
        attempted.append(item)
    delivered_items = _items_delivered_by_webhook(wake_items, webhook_result)
    delivered_idents = _retry_identities_for_items(delivered_items, None)
    outcome = _classify_webhook_result(webhook_result)
    hold_items = attempted
    if outcome == "not_attempted":
        # Reschedule already-queued due retries even when the POST was not
        # attempted (dry-run / not configured / guard skip), so they do not
        # busy-loop every cycle.
        hold_items = [it for it in (wake_items or []) if isinstance(it, dict)]
    cursor[LEVEL_WAKE_RETRY_KEY] = apply_attempt_result(
        cursor.get(LEVEL_WAKE_RETRY_KEY) or {},
        hold_items if outcome == "not_attempted" else attempted,
        delivered_identities=delivered_idents,
        outcome=outcome,
        now_ts=_level_repeat_now_ts(now_dt),
        versions=None,
    )
    return cursor


def _cooldown_items_for_webhook(wake_items, webhook_result) -> list:
    """Stamp cooldown for exceptional items as before; zone enter/confirm only after 200."""
    from level_wake_retry import is_retryable_item

    delivered = _items_delivered_by_webhook(wake_items, webhook_result)
    delivered_keys = {_item_delivery_guard_key(it) for it in delivered}
    out = []
    for it in wake_items or []:
        if not isinstance(it, dict):
            continue
        if is_retryable_item(it):
            if _item_delivery_guard_key(it) in delivered_keys:
                out.append(it)
        else:
            out.append(it)
    return out


def _payload_reason_guard_key(reason, payload: dict) -> str:
    """Delivery-guard key that distinguishes enter vs confirm-bar for the same reason."""
    from level_repeat_dedupe import wake_guard_key

    if not isinstance(reason, str):
        return str(reason)
    event = None
    bar = None
    for h in (payload or {}).get("level_hits") or []:
        if not isinstance(h, dict):
            continue
        hreason = h.get("reason") or (f"level_hit:{h.get('id')}" if h.get("id") else "")
        if hreason == reason:
            event = h.get("event")
            bar = h.get("confirm_bar", h.get("confirm_candle"))
            break
    if event or bar is not None:
        return wake_guard_key(reason, event, bar)
    return reason


def apply_level_alert_policy(raw_hits, marks, cursor: dict):
    """Replace continuous in-zone hits with enter-once + 15m-confirm hits.

    Cross kinds (breakout/breakdown) are kept as evaluate_hits returned them.
    """
    from levels import KIND_ZONE, load_watch_levels, zone_alert_hits

    levels, _err = load_watch_levels(watch_levels_path(), load_json, parse_iso, now())
    zone_state = cursor.get("level_zone_state") or {}
    need_bars = _symbols_needing_15m_bars(
        levels,
        zone_state,
        (cursor or {}).get("level_event_fingerprints") or {},
    )
    bars = last_closed_15m_map(need_bars) if need_bars else {}
    zone_hits, new_zone_state, still_in_zone = zone_alert_hits(
        levels, marks or {}, zone_state, bars, now_iso()
    )
    cross_hits = [h for h in (raw_hits or []) if h.get("kind") not in KIND_ZONE]
    return cross_hits + zone_hits, new_zone_state, still_in_zone, bars


def approaching(mark: float, level: float, R: float, side: str, near: float = NEAR_R) -> bool:
    if not R or R <= 0 or mark is None or level is None:
        return False
    if side in ("LONG", "BUY"):
        return mark >= level - near * R
    return mark <= level + near * R


def dist_r(mark, level, R):
    if not R or R <= 0 or mark is None or level is None:
        return None
    return round((level - mark) / R, 4)


# Wake-item class. Soft opportunity is scoped; position-risk is not.
# Prefixes are the constructors this file itself emits — not fuzzy substrings.
# Every pos:<symbol>:<side>:<kind> item is position management (including
# approaching TP/BE and any future kind), never a new soft opportunity.
EVENT_SOFT = "soft_opportunity"
EVENT_RISK = "position_risk"
SOFT_KEY_PREFIXES = ("level_hit:", "watchlist_breakout:", "intel:")


def load_scope(path=None) -> dict:
    """Read and type-check the trade-scope file. Fail-closed for soft opportunity.

    Two modes:
    - allow_except_denied: soft opportunity is allowed unless the symbol is
      in denied_symbols or matches denied_prefixes. This is the live
      2026-11-29 restore. An empty denied list is a valid open-all policy.
    - whitelist (default when scope_mode is absent): ok=True with an empty
      symbol set means the file explicitly disabled new entries
      (allowed_symbols: []).

    Missing, unreadable, or schema-invalid files are ok=False. Never falls
    back to DEFAULT_ALLOWED_SYMBOLS. Position-risk classification does not
    use this result.
    """
    p = Path(path) if path else SCOPE_PATH
    out = {
        "ok": False,
        "symbols": set(),
        "denied": set(),
        "denied_prefixes": (),
        "mode": "whitelist",
        "error": None,
        "path": str(p),
    }
    if not p.exists():
        out["error"] = "scope_missing"
        return out
    try:
        raw = json.loads(p.read_text())
    except Exception:
        out["error"] = "scope_unreadable"
        return out
    if not isinstance(raw, dict):
        out["error"] = "scope_invalid_type"
        return out
    mode = raw.get("scope_mode") or "whitelist"
    if mode == "allow_except_denied":
        denied_raw = raw.get("denied_symbols")
        if not isinstance(denied_raw, list):
            out["error"] = "scope_missing_denied_symbols"
            return out
        denied = set()
        for s in denied_raw:
            if not isinstance(s, str) or not s.strip():
                out["error"] = "scope_denied_symbols_invalid_entry"
                return out
            denied.add(s.strip().upper())
        prefixes = []
        pref_raw = raw.get("denied_prefixes", [])
        if pref_raw is None:
            pref_raw = []
        if not isinstance(pref_raw, list):
            out["error"] = "scope_denied_prefixes_not_list"
            return out
        for s in pref_raw:
            if not isinstance(s, str) or not s.strip():
                out["error"] = "scope_denied_prefixes_invalid_entry"
                return out
            prefixes.append(s.strip().upper())
        out["ok"] = True
        out["mode"] = "allow_except_denied"
        out["denied"] = denied
        out["denied_prefixes"] = tuple(prefixes)
        return out
    if mode != "whitelist":
        out["error"] = "scope_unknown_mode"
        return out
    if "allowed_symbols" not in raw:
        out["error"] = "scope_missing_allowed_symbols"
        return out
    allowed = raw["allowed_symbols"]
    if not isinstance(allowed, list):
        out["error"] = "scope_allowed_symbols_not_list"
        return out
    symbols = set()
    for s in allowed:
        if not isinstance(s, str) or not s.strip():
            out["error"] = "scope_allowed_symbols_invalid_entry"
            return out
        symbols.add(s.strip().upper())
    out["ok"] = True
    out["mode"] = "whitelist"
    out["symbols"] = symbols
    return out


def load_allowed_symbols(path=None):
    """Positive whitelist for whitelist-mode files; empty in deny mode or on error.

    Soft-opportunity checks should use scope_allows_soft_symbol / is_whitelist_symbol,
    which understand allow_except_denied. This helper is not the live universe.
    """
    scope = load_scope(path)
    if not scope["ok"] or scope.get("mode") == "allow_except_denied":
        return set()
    return set(scope["symbols"])


def is_whitelist_symbol(symbol: str | None, path=None) -> bool:
    """True when a symbol is in scope for new soft opportunity (name kept for callers)."""
    return scope_allows_soft_symbol(symbol, path=path)


def _wake_item_key_or_reason(item) -> str:
    if not isinstance(item, dict):
        return ""
    return str(item.get("key") or item.get("reason") or "")


def _structured_symbol_token(token: str | None) -> str | None:
    """Accept only a constructor field that already looks like an exchange symbol."""
    if not token:
        return None
    s = str(token).strip().upper()
    if 3 <= len(s) <= 32 and s.isalnum():
        return s
    return None


def _wake_item_symbol(item) -> str | None:
    if not isinstance(item, dict):
        return None
    for field in ("level_hit", "watchlist_hit"):
        payload = item.get(field)
        if isinstance(payload, dict) and payload.get("symbol"):
            got = _structured_symbol_token(payload["symbol"])
            if got:
                return got
    if item.get("symbol"):
        got = _structured_symbol_token(item["symbol"])
        if got:
            return got
    key = _wake_item_key_or_reason(item)
    if key.startswith("pos:"):
        parts = key.split(":")
        return _structured_symbol_token(parts[1] if len(parts) >= 2 else None)
    if key.startswith("watchlist_breakout:"):
        parts = key.split(":")
        return _structured_symbol_token(parts[1] if len(parts) >= 2 else None)
    if key.startswith("intel:"):
        rest = key[len("intel:"):].split(":", 1)[0]
        return _structured_symbol_token(rest)
    # level_hit:<id> does not encode the symbol; only the payload can identify it.
    return None


def classify_wake_event(item) -> str:
    """Classify a wake item by constructor/payload, not exceptional flags or loose text.

    Legacy watchlist rows may still carry exceptional=True; the watchlist_hit
    payload or watchlist_breakout: key still marks them as soft opportunity.
    Unclassified items fail open as position_risk so a scope bug cannot swallow
    a fill / stop / order-gone / unknown-position / approaching-TP alert.
    All pos: keys are position_risk, including approaching TP/BE and future kinds.
    """
    if not isinstance(item, dict):
        return EVENT_RISK
    if isinstance(item.get("level_hit"), dict):
        return EVENT_SOFT
    if isinstance(item.get("watchlist_hit"), dict):
        return EVENT_SOFT
    key = _wake_item_key_or_reason(item)
    if key.startswith(SOFT_KEY_PREFIXES):
        return EVENT_SOFT
    if key.startswith("order_gone:"):
        return EVENT_RISK
    if key.startswith("pos:"):
        return EVENT_RISK
    return EVENT_RISK


def scope_allows_soft_symbol(symbol: str | None, path=None) -> bool:
    if not symbol:
        return False
    scope = load_scope(path)
    if not scope["ok"]:
        return False
    sym = str(symbol).upper()
    if scope.get("mode") == "allow_except_denied":
        if sym in (scope.get("denied") or set()):
            return False
        for pfx in scope.get("denied_prefixes") or ():
            if pfx and sym.startswith(pfx):
                return False
        return True
    return sym in scope["symbols"]


def filter_scope_wake_items(items, path=None) -> list:
    """Drop out-of-scope / fail-closed soft opportunity; keep all position-risk items."""
    kept = []
    for it in items or []:
        if not isinstance(it, dict):
            continue
        kind = classify_wake_event(it)
        if kind == EVENT_SOFT:
            if not scope_allows_soft_symbol(_wake_item_symbol(it), path=path):
                continue
        kept.append(it)
    return kept


def _retry_record_as_item(rec) -> dict | None:
    if not isinstance(rec, dict):
        return None
    item = rec.get("item")
    if isinstance(item, dict):
        return item
    return rec


def prune_out_of_scope_soft_queues(cursor: dict, path=None) -> dict:
    """Drop deferred / retry soft-opportunity records that must not be resurrected."""
    if not isinstance(cursor, dict):
        return cursor
    deferred = cursor.get("post_scan_deferred")
    if isinstance(deferred, dict):
        new_d = {}
        for k, rec in deferred.items():
            item = rec if isinstance(rec, dict) else {"key": k}
            if not isinstance(item, dict):
                continue
            if "key" not in item and k:
                item = dict(item)
                item["key"] = k
            if classify_wake_event(item) == EVENT_SOFT and not scope_allows_soft_symbol(_wake_item_symbol(item), path=path):
                continue
            new_d[k] = rec
        if new_d:
            cursor["post_scan_deferred"] = new_d
        else:
            cursor.pop("post_scan_deferred", None)
    retries = cursor.get(LEVEL_WAKE_RETRY_KEY)
    if isinstance(retries, dict):
        new_r = {}
        for k, rec in retries.items():
            item = _retry_record_as_item(rec) or {"key": k}
            if classify_wake_event(item) == EVENT_SOFT and not scope_allows_soft_symbol(_wake_item_symbol(item), path=path):
                continue
            new_r[k] = rec
        cursor[LEVEL_WAKE_RETRY_KEY] = new_r
    return cursor


def soft_opportunity_hits(hits):
    """Keep in-scope level (soft) hits. Fail-closed if scope is unusable."""
    out = []
    for h in hits or []:
        if not isinstance(h, dict):
            continue
        if scope_allows_soft_symbol(h.get("symbol")):
            out.append(h)
    return out


def deepseek_chat(prompt: str, max_tokens: int = 80, timeout: int = 20) -> dict:
    # Runtime DS dependency removed (2026-11-24). Never call the API, even if a key is present.
    return {"ok": False, "http_status": None, "text": None, "error": "deepseek_disabled"}



def parse_score(text: str | None) -> tuple[str | None, str | None]:
    if not text:
        return None, None
    m = re.search(r"\{.*\}", text)
    blob = m.group(0) if m else text
    try:
        obj = json.loads(blob)
        score = str(obj.get("score") or "").lower().strip()
        note = obj.get("note") or obj.get("reason") or text
        if score not in ("low", "medium", "high"):
            score = None
        return score, str(note).strip()[:200]
    except Exception:
        return None, text.strip()[:200]


def load_new_signals(cursor_ts: str | None) -> list[dict]:
    if not SIGNALS_PATH.exists():
        return []
    cur = parse_iso(cursor_ts)
    out = []
    seen = set()
    for line in SIGNALS_PATH.read_text().splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except Exception:
            continue
        ts = row.get("ts") or row.get("time") or ""
        dt = parse_iso(ts)
        if cur is not None and dt is not None and dt <= cur:
            continue
        if cur is not None and dt is None:
            # unparsable ts after a cursor exists: skip to be safe
            continue
        key = (ts, row.get("symbol"), row.get("catalyst"), row.get("summary", "")[:80])
        if key in seen:
            continue
        seen.add(key)
        out.append(row)
    return out


def latest_signal_ts() -> str | None:
    last = None
    last_dt = None
    if not SIGNALS_PATH.exists():
        return None
    for line in SIGNALS_PATH.read_text().splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except Exception:
            continue
        ts = row.get("ts") or row.get("time")
        dt = parse_iso(ts)
        if dt is None:
            continue
        if last_dt is None or dt >= last_dt:
            last_dt, last = dt, ts
    return last


def match_trade(trades: list[dict], symbol: str, side: str):
    k = trade_key(symbol, side)
    for t in trades:
        if trade_key(t.get("symbol"), side_of_trade(t)) == k:
            return t
    return None


def order_id_set(orders: list[dict]) -> set[str]:
    s = set()
    for o in orders or []:
        if o.get("id"):
            s.add(f"{o.get('kind')}:{o['id']}")
    return s


def _as_id_list(raw) -> list[str]:
    if raw is None or raw == "":
        return []
    if isinstance(raw, (list, tuple, set)):
        items = raw
    else:
        items = [raw]
    out = []
    for x in items:
        if x is None or x == "":
            continue
        s = str(x).strip()
        if s:
            out.append(s)
    return out


def jz_prefixes(ledger: dict | None = None) -> tuple[str, ...]:
    prefs: list[str] = list(JZ_CLIENT_PREFIXES)
    if isinstance(ledger, dict):
        for key in ("client_order_id_prefix", "user_protection_prefix"):
            v = ledger.get(key)
            if v:
                s = str(v).strip()
                if s and s not in prefs:
                    prefs.append(s)
    return tuple(prefs)


def is_jz_client(client: str | None, ledger: dict | None = None) -> bool:
    c = (client or "").strip()
    if not c:
        return False
    cl = c.lower()
    for p in jz_prefixes(ledger):
        if p and cl.startswith(str(p).lower()):
            return True
    return False


def order_position_side(o: dict | None) -> str:
    if not isinstance(o, dict):
        return ""
    return side_of_trade(o)


def order_identity_ids(o: dict | None) -> set[str]:
    ids: set[str] = set()
    if not isinstance(o, dict):
        return ids
    for k in ("id", "clientId", "clientAlgoId", "clientOrderId", "algoId", "orderId"):
        v = o.get(k)
        if v is not None and str(v).strip():
            ids.add(str(v).strip())
    if o.get("id"):
        ids.add(str(o.get("id")).strip())
        kind = o.get("kind")
        if kind:
            ids.add(f"{kind}:{o.get('id')}")
    return ids


def protect_kind(o: dict | None) -> str:
    """'sl', 'tp', or '' for a protective / exit order."""
    if not isinstance(o, dict):
        return ""
    typ = (o.get("type") or "").upper()
    if "TAKE_PROFIT" in typ:
        return "tp"
    if "TRAILING" in typ or typ.startswith("STOP") or "STOP_LOSS" in typ:
        return "sl"
    cid = (o.get("clientId") or o.get("clientAlgoId") or o.get("clientOrderId") or "")
    cl = str(cid).lower()
    if re.search(r"(?:^|_)(t\d|tp\d*|take)(?:_|$)", cl):
        return "tp"
    if re.search(r"(?:^|_)(sl|slbe|sltr|stop)(?:_|$)", cl):
        return "sl"
    if o.get("closePosition") and "TAKE_PROFIT" not in typ:
        return "sl"
    return ""


def is_protect_order(o: dict | None) -> bool:
    return protect_kind(o) in ("sl", "tp")


def _iter_positions(rows) -> list[dict]:
    if isinstance(rows, dict):
        rows = list(rows.values())
    if not isinstance(rows, list):
        return []
    return [r for r in rows if isinstance(r, dict)]


def position_is_open(symbol, side, positions) -> bool:
    k = trade_key(symbol, side)
    if not k or k == "|":
        return False
    for p in _iter_positions(positions):
        ps = p.get("positionSide") or p.get("side")
        if trade_key(p.get("symbol"), ps) != k:
            continue
        qty = fnum(p.get("qty") if p.get("qty") is not None else p.get("positionAmt"), 0) or 0
        if abs(qty) > 0:
            return True
    return False


def normalize_self_change(row) -> dict | None:
    """Defensive parse of one ledger self_changes row. ts is a datetime or None."""
    if not isinstance(row, dict):
        return None
    ts = parse_iso(row.get("ts") or row.get("time") or row.get("at"))
    symbol = str(row.get("symbol") or "").strip().upper()
    ids = _as_id_list(
        row.get("order_ids") if "order_ids" in row else row.get("orderIds") or row.get("ids")
    )
    side = (row.get("positionSide") or row.get("side") or "").upper()
    if side in ("BUY",):
        side = "LONG"
    elif side in ("SELL",):
        side = "SHORT"
    if side not in ("LONG", "SHORT"):
        side = ""
    action = row.get("action") or row.get("type") or ""
    if not ts and not symbol and not ids:
        return None
    return {
        "ts": ts,
        "symbol": symbol,
        "order_ids": ids,
        "action": action,
        "positionSide": side,
    }


def self_changes_from_ledger(ledger, now_dt=None) -> list[dict]:
    """Parse self_changes and drop rows older than 24h. In-memory only; no write."""
    now_dt = now_dt or now()
    if not isinstance(ledger, dict):
        return []
    raw = ledger.get("self_changes")
    if not isinstance(raw, list):
        return []
    out = []
    for row in raw:
        item = normalize_self_change(row)
        if not item or item.get("ts") is None:
            continue
        age = (now_dt - item["ts"]).total_seconds()
        # Keep a little clock-skew slack; drop ancient or far-future rows.
        if age > SELF_CHANGE_KEEP_SEC or age < -300:
            continue
        out.append(item)
    return out


def self_change_covers_order(order: dict, changes: list, now_dt=None, window: float = SELF_CHANGE_WINDOW_SEC) -> bool:
    """True if a recent self_change names this order's id, or symbol+side when ids are missing."""
    now_dt = now_dt or now()
    if not isinstance(order, dict):
        return False
    ids = order_identity_ids(order)
    sym = (order.get("symbol") or "").upper()
    side = order_position_side(order)
    for ch in changes or []:
        if not isinstance(ch, dict) or ch.get("ts") is None:
            continue
        age = (now_dt - ch["ts"]).total_seconds()
        if age > window or age < -60:
            continue
        ch_ids = {str(x).strip() for x in (ch.get("order_ids") or []) if x}
        if ids and ch_ids and (ids & ch_ids):
            return True
        # Fallback only when ids are missing on the change or on the gone order.
        if not ch_ids or not ids:
            ch_sym = (ch.get("symbol") or "").upper()
            if ch_sym and sym and ch_sym == sym:
                ch_side = ch.get("positionSide") or ""
                if not ch_side or not side or ch_side == side:
                    return True
    return False


def has_replacement_jz_protect(gone: dict, current_orders, ledger: dict | None = None) -> bool:
    """True when a jz/jzu stop (or TP) on the same symbol/side replaced the missing one.

    Only same-kind replacements count, so a remaining stop does not hide a TP fill.
    """
    kind = protect_kind(gone)
    if kind not in ("sl", "tp"):
        return False
    sym = (gone.get("symbol") or "").upper()
    side = order_position_side(gone)
    gone_ids = order_identity_ids(gone)
    for o in current_orders or []:
        if not isinstance(o, dict):
            continue
        if (o.get("symbol") or "").upper() != sym:
            continue
        oside = order_position_side(o)
        if side and oside and oside != side:
            continue
        if not is_jz_client(o.get("clientId") or o.get("clientAlgoId") or "", ledger):
            continue
        if protect_kind(o) != kind:
            continue
        # Must be a different order, not the same id still present (caller already checked).
        if gone_ids and order_identity_ids(o) & gone_ids:
            continue
        return True
    return False


def should_alert_order_gone(
    order: dict,
    current_orders,
    current_positions,
    ledger,
    now_dt=None,
) -> bool:
    """False for self-cancelled / replaced / orphan-cleanup orders; True for unexpected disappears."""
    now_dt = now_dt or now()
    if not isinstance(order, dict):
        return False
    changes = self_changes_from_ledger(ledger, now_dt)
    if self_change_covers_order(order, changes, now_dt):
        return False
    sym = order.get("symbol")
    side = order_position_side(order)
    if not position_is_open(sym, side, current_positions):
        return False
    if has_replacement_jz_protect(order, current_orders, ledger):
        return False
    return True


def _symbol_aliases(symbol: str) -> list[str]:
    sym = (symbol or "").strip().upper()
    if not sym:
        return []
    out = [sym]
    if sym.endswith("USDT") and len(sym) > 4:
        out.append(sym[:-4])
    return out


def _text_mentions_symbol(text: str, symbol: str) -> bool:
    if not text or not symbol:
        return False
    for alias in _symbol_aliases(symbol):
        if len(alias) < 2:
            continue
        if re.search(rf"(?i)\b{re.escape(alias)}\b", text):
            return True
    return False


def symbol_in_recent_run_log(ledger, symbol, now_dt=None, window: float = SELF_CHANGE_WINDOW_SEC) -> bool:
    now_dt = now_dt or now()
    if not isinstance(ledger, dict) or not symbol:
        return False
    sym = (symbol or "").upper()
    for row in ledger.get("run_log") or []:
        if isinstance(row, dict):
            ts = parse_iso(row.get("ts") or row.get("time") or row.get("at"))
            row_sym = str(row.get("symbol") or "").strip().upper()
            text = " ".join(
                str(row.get(k) or "")
                for k in ("trigger", "actions", "action", "note", "notes", "summary", "detail")
            )
        else:
            ts = None
            row_sym = ""
            text = str(row)
        if ts is None:
            continue
        age = (now_dt - ts).total_seconds()
        if age > window or age < -60:
            continue
        if row_sym and row_sym in _symbol_aliases(sym):
            return True
        if _text_mentions_symbol(text, sym):
            return True
    return False


def has_jz_order_on(symbol, side, orders, ledger: dict | None = None) -> bool:
    k = trade_key(symbol, side)
    if not k or k == "|":
        return False
    for o in orders or []:
        if not isinstance(o, dict):
            continue
        if trade_key(o.get("symbol"), order_position_side(o)) != k:
            continue
        client = o.get("clientId") or o.get("clientAlgoId") or o.get("clientOrderId") or ""
        if is_jz_client(client, ledger):
            return True
    return False


def is_own_position(symbol, side, ledger, orders=None, now_dt=None) -> bool:
    """True if this position is a jz/jzu (or just-opened) trade, not a stranger.

    Own if it appears in ledger trades or open_positions, has a jz-prefixed
    open order on that symbol/side, or a run_log/self_changes row for the
    symbol in the last ~30 minutes.
    """
    now_dt = now_dt or now()
    if not symbol:
        return False
    k = trade_key(symbol, side)
    if isinstance(ledger, dict):
        for t in _iter_positions(ledger.get("trades")):
            if trade_key(t.get("symbol"), side_of_trade(t)) == k:
                return True
        for t in _iter_positions(ledger.get("open_positions")):
            if trade_key(t.get("symbol"), side_of_trade(t)) == k:
                return True
        for ch in self_changes_from_ledger(ledger, now_dt):
            age = (now_dt - ch["ts"]).total_seconds()
            if age > SELF_CHANGE_WINDOW_SEC or age < -60:
                continue
            if (ch.get("symbol") or "").upper() != str(symbol).upper():
                continue
            ch_side = ch.get("positionSide") or ""
            side_u = (side or "").upper()
            if side_u in ("BUY",):
                side_u = "LONG"
            elif side_u in ("SELL",):
                side_u = "SHORT"
            if not ch_side or not side_u or ch_side == side_u:
                return True
        if symbol_in_recent_run_log(ledger, symbol, now_dt):
            return True
    if has_jz_order_on(symbol, side, orders, ledger):
        return True
    return False


def webhook_configured() -> bool:
    return bool(os.environ.get("WAKE_WEBHOOK_URL") and os.environ.get("WAKE_WEBHOOK_KEY"))


WAKE_SENT_PATH = DIR / "wake_sent.json"
WAKE_REPOST_GUARD_SEC = 180


def _wake_guard(payload: dict):
    """Hard dedupe at the POST layer (added 2026-11-14 21:10): drop reasons already
    POSTed within WAKE_REPOST_GUARD_SEC by any code path. Returns (payload|None, sent_map)."""
    sent = load_json(WAKE_SENT_PATH, {}) or {}
    nowdt = now()
    fresh = {}
    for k, v in sent.items():
        dt = parse_iso(v) if isinstance(v, str) else None
        if dt and (nowdt - dt).total_seconds() < 3600:
            fresh[k] = v
    reasons = [r for r in (payload.get("reasons") or []) if isinstance(r, str)]
    keep = []
    keep_keys = []
    for r in reasons:
        gk = _payload_reason_guard_key(r, payload)
        dt = parse_iso(fresh[gk]) if gk in fresh else None
        if dt is None and r in fresh:
            # Backward compatible with older reason-only keys, but never
            # let an enter key suppress a later confirm (distinct gk).
            if gk == r:
                dt = parse_iso(fresh[r])
        if dt and (nowdt - dt).total_seconds() < WAKE_REPOST_GUARD_SEC:
            continue
        keep.append(r)
        keep_keys.append(gk)
    if reasons and not keep:
        return None, fresh
    if reasons and len(keep) != len(reasons):
        payload = dict(payload)
        payload["reasons"] = keep
        for fld in ("level_hits", "watchlist_hits"):
            if isinstance(payload.get(fld), list):
                payload[fld] = [h for h in payload[fld] if not isinstance(h, dict) or (h.get("reason") or f"level_hit:{h.get('id')}") in keep or fld == "watchlist_hits" and h.get("reason") in keep]
    return payload, fresh


def post_webhook(payload: dict) -> dict:
    try:
        guarded, sent_map = _wake_guard(payload)
    except Exception:
        guarded, sent_map = payload, None
    if guarded is None:
        log_print("webhook skipped: same reasons POSTed <%ss ago %s" % (WAKE_REPOST_GUARD_SEC, payload.get("reasons")))
        return {
            "ok": True,
            "http_status": "dedup-skipped",
            "delivered_reasons": [],
            "delivered_guard_keys": [],
            "attempted_reasons": [],
            "attempted_guard_keys": [],
        }
    payload = guarded
    res = _post_webhook_raw(payload)
    delivered_reasons = []
    delivered_guard_keys = []
    attempted_reasons = []
    attempted_guard_keys = []
    dry = bool(_DRY_RUN_NO_POST or _DRY_RUN_LEVELS)
    if res.get("http_status") == "dedup-skipped" or dry:
        res = dict(res)
        res["delivered_reasons"] = []
        res["delivered_guard_keys"] = []
        res["attempted_reasons"] = []
        res["attempted_guard_keys"] = []
        return res
    for r in payload.get("reasons") or []:
        if isinstance(r, str):
            attempted_reasons.append(r)
            attempted_guard_keys.append(_payload_reason_guard_key(r, payload))
    if res.get("ok") and res.get("http_status") == 200:
        ts = now_iso()
        delivered_reasons = list(attempted_reasons)
        delivered_guard_keys = list(attempted_guard_keys)
        if sent_map is not None:
            for gk in delivered_guard_keys:
                sent_map[gk] = ts
            try:
                write_json(WAKE_SENT_PATH, sent_map)
            except Exception:
                pass
    res = dict(res)
    res["delivered_reasons"] = delivered_reasons
    res["delivered_guard_keys"] = delivered_guard_keys
    res["attempted_reasons"] = attempted_reasons
    res["attempted_guard_keys"] = attempted_guard_keys
    return res


def _post_webhook_raw(payload: dict) -> dict:
    body = json.dumps(payload, ensure_ascii=False).encode()
    if _DRY_RUN_NO_POST or _DRY_RUN_LEVELS:
        # Log the body only; never log headers (they carry the key).
        # Do not build the request, so the key is never attached.
        log_print("dry-run webhook would POST: " + redact(body.decode()))
        return {"ok": True, "http_status": "dry-run"}
    url = os.environ.get("WAKE_WEBHOOK_URL") or ""
    key = os.environ.get("WAKE_WEBHOOK_KEY") or ""
    header = os.environ.get("WAKE_WEBHOOK_HEADER") or "Authorization"
    if "WAKE_WEBHOOK_PREFIX" in os.environ:
        prefix = os.environ.get("WAKE_WEBHOOK_PREFIX") or ""
        if prefix and not prefix.endswith(" "):
            prefix = prefix + " "
    else:
        prefix = "Bearer " if header.lower() == "authorization" else ""
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            header: f"{prefix}{key}",
            "Content-Type": "application/json",
            "User-Agent": "jiaozi-watcher",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return {"ok": True, "http_status": getattr(resp, "status", 200)}
    except urllib.error.HTTPError as e:
        return {"ok": False, "http_status": e.code, "error": f"HTTP {e.code}"}
    except Exception as e:
        return {"ok": False, "http_status": None, "error": type(e).__name__}


def touch_heartbeat() -> None:
    HEARTBEAT_PATH.write_text(now_iso() + "\n")


def build_state(status, reasons, positions, orders, notes, extra=None, pid=None) -> dict:
    st = {
        "updated_at": now_iso(),
        "heartbeat_at": now_iso(),
        "interval_sec": INTERVAL_SEC,
        "stale_after_sec": STALE_AFTER_SEC,
        "pid": pid or os.getpid(),
        "status": status,
        "reasons": reasons,
        "positions": positions,
        "open_orders": [
            {
                "kind": o.get("kind"),
                "id": o.get("id"),
                "clientId": o.get("clientId"),
                "symbol": o.get("symbol"),
                "type": o.get("type"),
                "trigger": o.get("trigger"),
                "qty": o.get("qty"),
                "status": o.get("status"),
                "closePosition": o.get("closePosition"),
            }
            for o in (orders or [])
        ],
        "deepseek_notes": notes,
        "webhook_configured": webhook_configured(),
    }
    if extra:
        st.update(extra)
    return st


def watch_levels_path() -> Path:
    return _LEVELS_PATH_OVERRIDE or LEVELS_PATH


def ensure_watch_levels_file() -> None:
    path = LEVELS_PATH
    if path.exists():
        return
    write_json(path, {"updated_at": now_iso(), "levels": []})


def bump_deepseek_usage(usage: dict, kind: str = "other") -> dict:
    day = now().date().isoformat()
    if not usage or usage.get("date") != day:
        usage = {"date": day, "calls": 0, "candidate_calls": 0}
    usage["calls"] = int(usage.get("calls") or 0) + 1
    if kind == "candidate":
        usage["candidate_calls"] = int(usage.get("candidate_calls") or 0) + 1
    return usage


def fetch_mark_prices(symbols: list[str]) -> dict:
    wanted = [s for s in (symbols or []) if s]
    if not wanted:
        return {}
    if len(wanted) == 1:
        r = bn_get("/fapi/v1/premiumIndex", {"symbol": wanted[0]}, signed=False)
        if is_err(r) or not isinstance(r, dict):
            return {}
        px = fnum(r.get("markPrice"))
        if px is None:
            return {}
        return {wanted[0]: px}
    r = bn_get("/fapi/v1/premiumIndex", None, signed=False)
    if is_err(r) or not isinstance(r, list):
        return {}
    from levels import marks_from_premium

    return marks_from_premium(r, wanted)


def evaluate_watch_levels_now(cursor: dict | None = None):
    """Return (hits, marks, error). Does not write state or POST."""
    from levels import evaluate_hits, load_watch_levels

    cursor = cursor or {}
    levels, err = load_watch_levels(watch_levels_path(), load_json, parse_iso, now())
    if err and not levels:
        return [], {}, err
    if not levels:
        return [], {}, None
    marks = fetch_mark_prices([lv["symbol"] for lv in levels])
    prev = cursor.get("level_marks") or {}
    hits = evaluate_hits(levels, marks, prev)
    return hits, marks, None


def apply_fast_level_hits(hits, marks, pid=None) -> None:
    """Update cursor marks and zone state always. Wake only on policy + dedupe hits.

    Always runs filter_wake_items so post-scan deferred items can be released
    even when this cycle produced no new hits.
    """
    cursor = load_json(CURSOR_PATH, {}) or {}
    cursor["level_marks"] = {**(cursor.get("level_marks") or {}), **(marks or {})}
    hits, zone_state, _still, level_bars = apply_level_alert_policy(hits, marks, cursor)
    cursor["level_zone_state"] = zone_state
    cursor["level_last_closed_15m"] = level_bars or {}
    _observe_and_store_outside_bars(cursor, level_bars)
    cursor["updated_at"] = now_iso()
    items = []
    seen = set()
    hits = soft_opportunity_hits(hits)
    for h in hits or []:
        r = h.get("reason") or f"level_hit:{h.get('id')}"
        if r in seen:
            continue
        seen.add(r)
        items.append(
            {
                "key": r,
                "reason": r,
                "exceptional": False,
                "material": bool(h.get("material")),
                "level_hit": _compact_level_hit(h),
            }
        )
    ledger = load_ledger()
    items = _filter_repeated_level_items(items, cursor, last_closed_15m=level_bars, now_dt=now())
    cursor["level_last_closed_15m"] = level_bars or {}
    wake_items = _wake_items_with_due_retries(items, cursor, ledger)
    if not wake_items:
        write_json(CURSOR_PATH, cursor)
        try:
            touch_heartbeat()
        except Exception:
            pass
        if items:
            status = "deferred" if items_queued_this_pass(items, cursor) else "suppressed"
            append_log(
                {
                    "ts": now_iso(),
                    "status": status,
                    "level_hits": [h.get("id") for h in hits],
                    "wake": False,
                    "reasons": [it["reason"] for it in items][:8],
                }
            )
            log_print(
                f"level-check hits={len(hits)} wake=False {status} "
                f"ids={[h.get('id') for h in hits]}"
            )
        return
    emit_wake_items(
        wake_items,
        cursor,
        pid=pid,
        log_extra={"level_hits": [h.get("id") for h in (hits or [])]},
    )


def fast_level_check(pid=None) -> None:
    hits, marks, err = evaluate_watch_levels_now(load_json(CURSOR_PATH, {}) or {})
    if err:
        log_print(f"fast level-check {err}")
    if marks or hits:
        apply_fast_level_hits(hits, marks, pid=pid)
    else:
        # Still flush deferred wakes when this minute had no new level hits.
        try:
            flush_deferred_wakes(pid=pid)
        except Exception:
            log_print(
                "deferred flush error: "
                + redact(traceback.format_exc().splitlines()[-1])
            )
        try:
            touch_heartbeat()
        except Exception:
            pass


def watchlist_file_path() -> Path:
    return _WATCHLIST_PATH_OVERRIDE or WATCHLIST_PATH


def evaluate_watchlist_now():
    """Return (hits, watching_count, error). Does not write state or POST."""
    from watchlist import evaluate_coins, listed_usdtm_symbols, load_watchlist

    try:
        coins, err = load_watchlist(watchlist_file_path(), load_json, parse_iso, now())
    except Exception:
        return [], 0, "watchlist_unreadable"
    if err and not coins:
        return [], 0, err
    watching_count = len(coins)
    if not coins:
        return [], 0, None
    listed, lerr = listed_usdtm_symbols(EXCHANGEINFO_CACHE_PATH, load_json)
    now_ms = int(now().timestamp() * 1000)
    hits, skipped, _errors = evaluate_coins(coins, listed, now_ms)
    watching_count = max(0, len(coins) - len(set(skipped or [])))
    return hits, watching_count, lerr


def _watchlist_state_block(watching_count, last_triggers, ts=None) -> dict:
    return {
        "updated_at": ts or now_iso(),
        "watching_count": int(watching_count or 0),
        "last_triggers": list(last_triggers or []),
    }


def apply_fast_watchlist_hits(hits, watching_count, pid=None) -> None:
    """Merge watchlist state. On cooldown-filtered hits, set urgent and maybe webhook."""
    from watchlist import compact_hit, filter_cooldown, merge_last_triggers, stamp_cooldowns

    cursor = load_json(CURSOR_PATH, {}) or {}
    state = load_json(STATE_PATH, {}) or {}
    ts = now_iso()
    kept, _skipped = filter_cooldown(
        hits, cursor.get("watchlist_cooldowns") or {}, parse_iso, now()
    )
    kept = [h for h in (kept or []) if is_whitelist_symbol((h or {}).get("symbol"))]
    prev_wl = state.get("watchlist") if isinstance(state.get("watchlist"), dict) else {}
    last_triggers = list(prev_wl.get("last_triggers") or [])
    if kept:
        last_triggers = merge_last_triggers(last_triggers, kept, ts)
        cursor["watchlist_cooldowns"] = stamp_cooldowns(
            cursor.get("watchlist_cooldowns") or {}, kept, ts
        )
    state["watchlist"] = _watchlist_state_block(watching_count, last_triggers, ts)
    cursor["updated_at"] = ts
    items = []
    seen = set()
    for h in kept or []:
        r = h.get("reason") or f"watchlist_breakout:{h.get('symbol')}:{h.get('trigger')}"
        if r in seen:
            continue
        seen.add(r)
        items.append(
            {
                "key": r,
                "reason": r,
                "exceptional": False,
                "material": False,
                "watchlist_hit": compact_hit(h),
            }
        )
    # Always run the filter so a deferred level hit can be released on the
    # watchlist path, including cycles with no new watchlist hits.
    wake_items = filter_wake_items(items, cursor, load_ledger(), now())
    if not wake_items:
        if pid:
            state["pid"] = pid
        state["heartbeat_at"] = ts
        write_json(STATE_PATH, state)
        write_json(CURSOR_PATH, cursor)
        touch_heartbeat()
        if items:
            status = "deferred" if items_queued_this_pass(items, cursor) else "suppressed"
            append_log(
                {
                    "ts": ts,
                    "status": status,
                    "watchlist_hits": [h.get("reason") for h in kept],
                    "wake": False,
                    "reasons": [it["reason"] for it in items][:8],
                }
            )
            log_print(
                f"watchlist-check hits={len(kept)} wake=False {status} "
                f"reasons={[it['reason'] for it in items]}"
            )
        return
    log_extra = {}
    if kept:
        log_extra["watchlist_hits"] = [h.get("reason") for h in kept]
    emit_wake_items(wake_items, cursor, pid=pid, state=state, ts=ts, log_extra=log_extra or None)


def fast_watchlist_check(pid=None) -> None:
    hits, watching_count, err = evaluate_watchlist_now()
    if err:
        log_print(f"fast watchlist-check {err}")
    if hits or watching_count:
        apply_fast_watchlist_hits(hits, watching_count, pid=pid)
    else:
        # Still stamp the key once if a cycle has not written it yet.
        state = load_json(STATE_PATH, {}) or {}
        if "watchlist" not in state:
            state["watchlist"] = _watchlist_state_block(0, [], now_iso())
            state["heartbeat_at"] = now_iso()
            if pid:
                state["pid"] = pid
            write_json(STATE_PATH, state)
        try:
            flush_deferred_wakes(pid=pid)
        except Exception:
            log_print(
                "deferred flush error: "
                + redact(traceback.format_exc().splitlines()[-1])
            )
        try:
            touch_heartbeat()
        except Exception:
            pass


def run_candidate_prefilter(cursor: dict, ds_usage: dict):
    # Re-enabled 2026-11-29: rule-based 4-pool only. Never call DeepSeek.
    from screener import run_prefilter

    scope = load_scope()
    exclude = set()
    prefixes = ()
    if scope.get("ok") and scope.get("mode") == "allow_except_denied":
        exclude = set(scope.get("denied") or set())
        prefixes = tuple(scope.get("denied_prefixes") or ())
    return run_prefilter(
        bn_get=bn_get,
        is_err=is_err,
        deepseek_chat=deepseek_chat,
        use_deepseek=False,
        exclude_symbols=exclude,
        exclude_prefixes=prefixes,
        signals_path=SIGNALS_PATH,
        exchangeinfo_cache_path=EXCHANGEINFO_CACHE_PATH,
        cursor={**cursor, "deepseek_usage": ds_usage},
        now_iso=now_iso,
        now_dt=now(),
        parse_iso=parse_iso,
        load_json=load_json,
        write_json=write_json,
        log_print=log_print,
        time_time=time.time,
    )


def run_cycle(pid=None) -> dict:
    persist_env()
    cursor = load_json(CURSOR_PATH, {}) or {}
    first_run = not bool(cursor.get("initialized"))
    ledger = load_ledger()
    trades = open_trades_from_ledger(ledger)

    positions, perr = fetch_open_positions()
    orders, oerr = fetch_open_orders()
    read_ok = positions is not None and orders is not None
    reasons_urgent: list[str] = []
    urgent_items: list[dict] = []
    reasons_review: list[str] = []
    notes: list[str] = []
    ds_calls = []
    cycle_zone_state = dict(cursor.get("level_zone_state") or {})

    def add_urgent(
        key: str,
        reason: str,
        exceptional: bool = False,
        material: bool = False,
        level_hit=None,
        watchlist_hit=None,
    ) -> None:
        item = {
            "key": key,
            "reason": reason,
            "exceptional": bool(exceptional),
            "material": bool(material),
        }
        if level_hit:
            item["level_hit"] = level_hit
        if watchlist_hit:
            item["watchlist_hit"] = watchlist_hit
        urgent_items.append(item)
        reasons_urgent.append(reason)


    pos_summary = []
    if not read_ok:
        reasons_review.append(
            "binance_read_failed: " + ", ".join(x for x in (perr, oerr) if x)
        )
        pos_summary = cursor.get("last_positions_summary") or []
    else:
        prev_pos = {trade_key(p["symbol"], p["positionSide"]): p for p in (cursor.get("positions") or [])}
        prev_orders = cursor.get("orders") or []
        prev_ids = order_id_set(prev_orders)

        for p in positions:
            try:
                t = match_trade(trades, p["symbol"], p["positionSide"])
                R = r_value(t) if t else None
                levels = trade_levels(t) if t else []
                mark = p["mark"]
                level_rows = []
                for L in levels:
                    d = dist_r(mark, L["price"], R) if R else None
                    level_rows.append(
                        {
                            "name": L["name"],
                            "kind": L["kind"],
                            "price": L["price"],
                            "dist_R": d,
                            "status": L.get("status"),
                        }
                    )
                    if (
                        t
                        and L["kind"] in ("tp", "trigger")
                        and mark is not None
                        and approaching(mark, L["price"], R or 0, p["positionSide"])
                        and not tranche_is_done(t, L)
                    ):
                        add_urgent(
                            f"pos:{p['symbol']}:{p['positionSide']}:{L['name']}",
                            f"{p['symbol']} {p['positionSide']} mark {mark} within {NEAR_R}R of {L['name']} {L['price']}",
                            exceptional=False,
                        )
                sl_px = None
                if t:
                    sl_px = fnum(
                        t.get("sl") if t.get("sl") is not None else tranche_plan_of(t).get("sl")
                    )
                if sl_px is None:
                    sl_px = next((L["price"] for L in levels if L.get("kind") == "sl"), None)
                if mark is not None and sl_px is not None:
                    side = p["positionSide"]
                    through = (
                        side in ("LONG", "BUY") and mark <= sl_px
                    ) or (
                        side in ("SHORT", "SELL") and mark >= sl_px
                    )
                    if through:
                        add_urgent(
                            f"pos:{p['symbol']}:{side}:beyond_sl",
                            f"{p['symbol']} {side} mark {mark} beyond sl {sl_px}",
                            exceptional=True,
                        )
                in_ledger = t is not None
                own = in_ledger or is_own_position(
                    p["symbol"], p["positionSide"], ledger, orders, now()
                )
                row = {
                    "symbol": p["symbol"],
                    "side": p["positionSide"],
                    "qty": p["qty"],
                    "entry": p["entry"],
                    "mark": mark,
                    "uPnL": p["uPnL"],
                    "R": R,
                    "in_ledger": in_ledger,
                    "is_own": own,
                    "trade_id": (t or {}).get("id"),
                    "levels": level_rows,
                }
                pos_summary.append(row)

                key = trade_key(p["symbol"], p["positionSide"])
                prev = prev_pos.get(key)
                if prev and not first_run:
                    pq, cq = fnum(prev.get("qty"), 0) or 0, p["qty"]
                    if cq + 1e-12 < pq * 0.999 and cq > 0:
                        add_urgent(
                            f"pos:{p['symbol']}:{p['positionSide']}:partial_fill",
                            f"{p['symbol']} {p['positionSide']} partial fill {pq}→{cq}",
                            exceptional=True,
                        )
                    elif cq > pq * 1.001 + 1e-12:
                        reasons_review.append(
                            f"{p['symbol']} {p['positionSide']} qty increased {pq}→{cq}"
                        )
                if not own:
                    seen_unknown = bool(prev) or key in set(cursor.get("known_unknowns") or [])
                    if first_run or not seen_unknown:
                        add_urgent(
                            f"pos:{p['symbol']}:{p['positionSide']}:unknown",
                            f"unknown position {p['symbol']} {p['positionSide']} qty={p['qty']} "
                            "(not in ledger; may need SL/TP)",
                            exceptional=True,
                        )
                    else:
                        reasons_review.append(
                            f"unknown position still open {p['symbol']} {p['positionSide']} qty={p['qty']}"
                        )
            except Exception:
                log_print(
                    "position plan parse error: "
                    + redact(traceback.format_exc().splitlines()[-1])
                )
                reasons_review.append(
                    f"position_plan_error {p.get('symbol')} {p.get('positionSide')}"
                )

        if not first_run:
            now_keys = {trade_key(p["symbol"], p["positionSide"]) for p in positions}
            for key, prev in prev_pos.items():
                if key not in now_keys:
                    add_urgent(
                        f"pos:{prev.get('symbol')}:{prev.get('positionSide')}:closed",
                        f"{prev.get('symbol')} {prev.get('positionSide')} closed or fully exited "
                        f"(qty {prev.get('qty')}→0)",
                        exceptional=True,
                    )
            now_ids = order_id_set(orders)
            for o in prev_orders:
                oid = f"{o.get('kind')}:{o.get('id')}"
                if o.get("id") and oid not in now_ids:
                    if not should_alert_order_gone(o, orders, positions, ledger, now()):
                        continue
                    client = o.get("clientId") or oid
                    add_urgent(
                        f"order_gone:{client}",
                        f"order gone: {client} {o.get('type')} "
                        f"{o.get('symbol')} @{o.get('trigger')}",
                        exceptional=True,
                    )

    # Signals: first run only advances the cursor, does not replay history.
    if first_run:
        new_sigs = []
        sig_cursor_to = latest_signal_ts() or (ledger.get("last_signal_ts") if ledger else None)
    else:
        new_sigs = load_new_signals(cursor.get("last_signal_ts"))
        sig_cursor_to = cursor.get("last_signal_ts")
        if new_sigs:
            # advance to max ts among processed
            dts = [parse_iso(s.get("ts") or s.get("time")) for s in new_sigs]
            dts = [d for d in dts if d]
            if dts:
                sig_cursor_to = max(dts).replace(microsecond=0).isoformat()
            elif new_sigs[-1].get("ts"):
                sig_cursor_to = new_sigs[-1].get("ts")

    if new_sigs:
        reasons_review.append(f"new intel signals: {len(new_sigs)}")
        # No DeepSeek scoring; do not promote intel to urgent. Signals still enter the 4-pool.
        for sig in new_sigs[:8]:
            sym = sig.get("symbol") or "UNKNOWN"
            hint = sig.get("direction_hint") or ""
            notes.append(f"{sym} {hint} score=n/a: deepseek_disabled")

    # BTC/ETH market prefilter
    market_flags = []
    market_done = cursor.get("market_done") or {}
    for sym in ("BTCUSDT", "ETHUSDT"):
        for interval, thresh in (("1h", MOVE_1H), ("15m", MOVE_15M)):
            kl = fetch_klines(sym, interval, 3)
            if not kl:
                reasons_review.append(f"klines_failed {sym} {interval}")
                continue
            # current forming + last closed
            candles = list(kl[-2:]) if len(kl) >= 2 else list(kl)
            for k in candles:
                mv = candle_move(k)
                if not mv:
                    continue
                pct, open_time = mv
                if abs(pct) <= thresh:
                    continue
                flag_key = f"{sym}|{interval}|{open_time}"
                desc = f"{sym} {interval} move {pct*100:.2f}% (threshold {thresh*100:.1f}%)"
                market_flags.append((flag_key, desc, pct, sym, interval, compact_klines(kl, 4)))

    new_market = [m for m in market_flags if m[0] not in market_done]
    if market_flags:
        for _, desc, *_ in market_flags:
            reasons_review.append(desc)
        if new_market:
            # Keep the review flag; do not call DeepSeek for a summary.
            notes.append("market: deepseek_disabled; flags recorded as review only")
            for m in new_market:
                market_done[m[0]] = now_iso()
        # prune old keys (keep last 40)
        if len(market_done) > 40:
            items = sorted(market_done.items(), key=lambda kv: kv[1])
            market_done = dict(items[-40:])

    # Key-level alerts (in-scope soft) + rule-based 4-pool candidate prefilter.
    ds_usage = dict(cursor.get("deepseek_usage") or {})
    for _c in ds_calls:
        ds_usage = bump_deepseek_usage(ds_usage, "other")
    level_hits = []
    level_bars = {}
    level_marks_update = dict(cursor.get("level_marks") or {})
    try:
        ensure_watch_levels_file()
        hits, lv_marks, lv_err = evaluate_watch_levels_now(cursor)
        if lv_err:
            reasons_review.append(lv_err)
        if lv_marks:
            level_marks_update.update(lv_marks)
        hits, zone_state, still_in, level_bars = apply_level_alert_policy(hits, lv_marks, cursor)
        cycle_zone_state = zone_state
        if hits:
            level_hits = soft_opportunity_hits(hits)
            for h in level_hits:
                add_urgent(
                    h.get("reason") or f"level_hit:{h.get('id')}",
                    h.get("reason") or f"level_hit:{h.get('id')}",
                    exceptional=False,
                    material=bool(h.get("material")),
                    level_hit=_compact_level_hit(h),
                )
        for lid in still_in or []:
            if not any(h.get("id") == lid for h in hits):
                reasons_review.append(f"level still in zone: {lid}")
    except Exception:
        reasons_review.append("watch_levels_error")
        log_print("watch_levels error: " + redact(traceback.format_exc().splitlines()[-1]))

    watchlist_hits = []
    watchlist_count = 0
    watchlist_triggers = []
    try:
        from watchlist import filter_cooldown, merge_last_triggers, stamp_cooldowns, compact_hit

        wl_hits, wl_count, wl_err = evaluate_watchlist_now()
        watchlist_count = wl_count
        if wl_err and wl_err not in ("exchangeInfo_unavailable",):
            reasons_review.append(wl_err)
        kept, _ = filter_cooldown(
            wl_hits, cursor.get("watchlist_cooldowns") or {}, parse_iso, now()
        )
        if kept:
            kept = [h for h in kept if is_whitelist_symbol((h or {}).get("symbol"))]
            watchlist_hits = [compact_hit(h) for h in kept]
            watchlist_triggers = kept
            for h in kept:
                add_urgent(
                    h.get("reason") or f"watchlist_breakout:{h.get('symbol')}:{h.get('trigger')}",
                    h.get("reason") or f"watchlist_breakout:{h.get('symbol')}:{h.get('trigger')}",
                    exceptional=False,
                    watchlist_hit=compact_hit(h),
                )
    except Exception:
        reasons_review.append("watchlist_error")
        log_print("watchlist error: " + redact(traceback.format_exc().splitlines()[-1]))

    candidates = None
    candidate_reused = False
    prefilter_cursor = {}
    try:
        pf = run_candidate_prefilter(cursor, ds_usage)
        for c in pf.get("ds_calls") or []:
            ds_calls.append(c)
        if pf.get("usage"):
            ds_usage = pf["usage"]
        prefilter_cursor = pf.get("cursor_updates") or {}
        candidates = pf.get("candidates")
        candidate_reused = bool(pf.get("reused"))
        if not candidates:
            if pf.get("error"):
                reasons_review.append("candidates_failed: " + str(pf.get("error"))[:80])
            prev_state = load_json(STATE_PATH, {}) or {}
            candidates = prev_state.get("candidates") or cursor.get("last_candidates")
    except Exception:
        log_print("prefilter error: " + redact(traceback.format_exc().splitlines()[-1]))
        reasons_review.append("candidates_failed")
        prev_state = load_json(STATE_PATH, {}) or {}
        candidates = prev_state.get("candidates") or cursor.get("last_candidates")

    # Dedup reasons while preserving order
    def uniq(seq):
        seen = set()
        out = []
        for x in seq:
            if x not in seen:
                seen.add(x)
                out.append(x)
        return out

    reasons_urgent = uniq(reasons_urgent)
    reasons_review = uniq(reasons_review)
    # Uniq urgent_items by key, keeping the first (and OR-ing flags).
    uniq_items = []
    seen_keys = set()
    for it in urgent_items:
        k = it.get("key") or it.get("reason")
        if not k or k in seen_keys:
            continue
        seen_keys.add(k)
        uniq_items.append(it)
    urgent_items = uniq_items
    if reasons_urgent:
        status = "urgent"
        reasons = reasons_urgent + [r for r in reasons_review if r not in reasons_urgent]
    elif reasons_review:
        status = "review"
        reasons = reasons_review
    else:
        status = "quiet"
        reasons = []

    webhook_result = None
    # Always run the filter so deferred post-scan items are queued or released
    # even when this cycle produced no new urgent items.
    cursor["level_last_closed_15m"] = level_bars or {}
    _observe_and_store_outside_bars(cursor, level_bars)
    urgent_items = _filter_repeated_level_items(
        urgent_items, cursor, last_closed_15m=level_bars, now_dt=now()
    )
    wake_items = _wake_items_with_due_retries(urgent_items, cursor, ledger)
    should_wake = bool(wake_items)
    wake_reasons = [it["reason"] for it in wake_items]
    wake_keys = {it.get("key") or it.get("reason") for it in wake_items}
    deferred_released = any(it.get("deferred_release") for it in wake_items)
    if should_wake:
        # Deferred releases may not already be in reasons_urgent (no new hit
        # this cycle). Promote the cycle to urgent so state matches the wake.
        status = "urgent"
        for r in wake_reasons:
            if r not in reasons_urgent:
                reasons_urgent.append(r)
        reasons_urgent = uniq(reasons_urgent)
        reasons = reasons_urgent + [r for r in reasons_review if r not in reasons_urgent]
    deferred_level_hits, deferred_wl_hits = collect_wake_payloads(wake_items)
    if should_wake and webhook_configured():
        webhook_payload = {
            "source": "jiaozi-watcher",
            "status": "urgent",
            "updated_at": now_iso(),
            "reasons": wake_reasons,
            "positions": pos_summary,
        }
        wake_level_hits = [
            _compact_level_hit(h)
            for h in level_hits
            if _compact_level_hit(h)
            and (h.get("reason") or f"level_hit:{h.get('id')}") in wake_keys
        ]
        seen_lh = {(h.get("reason") or f"level_hit:{h.get('id')}") for h in wake_level_hits}
        for h in deferred_level_hits:
            k = h.get("reason") or f"level_hit:{h.get('id')}"
            if k not in seen_lh:
                wake_level_hits.append(h)
                seen_lh.add(k)
        if wake_level_hits:
            webhook_payload["level_hits"] = wake_level_hits
        wake_wl = [
            h
            for h in watchlist_hits
            if (h.get("reason") if isinstance(h, dict) else None) in wake_keys
        ]
        seen_wl = {h.get("reason") for h in wake_wl if isinstance(h, dict)}
        for h in deferred_wl_hits:
            k = h.get("reason") if isinstance(h, dict) else None
            if k and k not in seen_wl:
                wake_wl.append(h)
                seen_wl.add(k)
        if wake_wl:
            webhook_payload["watchlist_hits"] = wake_wl
        webhook_result = post_webhook(webhook_payload)
        notes.append(
            f"webhook http={webhook_result.get('http_status')} ok={webhook_result.get('ok')}"
        )
    elif should_wake and not webhook_configured():
        webhook_result = {"ok": None, "http_status": None, "error": "not_configured"}
    if should_wake:
        _stamp_level_fingerprints(
            cursor,
            _items_delivered_by_webhook(wake_items, webhook_result),
            webhook_result,
            last_closed_15m=level_bars or cursor.get("level_last_closed_15m") or {},
        )
        _apply_wake_retry_result(cursor, wake_items, webhook_result)

    prev_wl = (load_json(STATE_PATH, {}) or {}).get("watchlist") or {}
    if not isinstance(prev_wl, dict):
        prev_wl = {}
    if watchlist_triggers:
        from watchlist import merge_last_triggers, stamp_cooldowns
        wl_last = merge_last_triggers(prev_wl.get("last_triggers") or [], watchlist_triggers, now_iso())
    else:
        wl_last = list(prev_wl.get("last_triggers") or [])

    extra = {
        "first_run": first_run,
        "binance_ok": read_ok,
        "new_signals": len(new_sigs),
        "wake_attempted": should_wake,
        "wake_webhook": (
            None
            if webhook_result is None
            else {
                "ok": webhook_result.get("ok"),
                "http_status": webhook_result.get("http_status"),
                "error": webhook_result.get("error"),
            }
        ),
        "deepseek_calls": ds_calls,
        "deepseek_usage": ds_usage,
        "candidates": candidates,
        "level_hits": (
            [
                {
                    "id": h.get("id"),
                    "symbol": h.get("symbol"),
                    "kind": h.get("kind"),
                    "mark": h.get("mark"),
                    "zone": h.get("zone"),
                    "reason": h.get("reason"),
                }
                for h in level_hits
            ]
            + [
                h
                for h in deferred_level_hits
                if (h.get("reason") or f"level_hit:{h.get('id')}")
                not in {
                    (x.get("reason") or f"level_hit:{x.get('id')}")
                    for x in level_hits
                }
            ]
        ),
        "watchlist_hits": watchlist_hits + [
            h
            for h in deferred_wl_hits
            if (h.get("reason") if isinstance(h, dict) else None)
            not in {x.get("reason") for x in watchlist_hits if isinstance(x, dict)}
        ],
        "watchlist": _watchlist_state_block(watchlist_count, wl_last),
    }
    state = build_state(status, reasons, pos_summary, orders if read_ok else [], notes, extra, pid=pid)
    write_json(STATE_PATH, state)
    touch_heartbeat()

    # Update cursor only for successful position reads (so a failed read cannot hide a later close).
    new_cursor = dict(cursor)
    new_cursor["initialized"] = True
    new_cursor["last_status"] = status
    new_cursor["last_signal_ts"] = sig_cursor_to
    new_cursor["market_done"] = market_done
    new_cursor["updated_at"] = now_iso()
    if read_ok:
        new_cursor["positions"] = [
            {
                "symbol": p["symbol"],
                "positionSide": p["positionSide"],
                "qty": p["qty"],
                "entry": p["entry"],
                "mark": p["mark"],
            }
            for p in positions
        ]
        new_cursor["orders"] = orders
        new_cursor["last_positions_summary"] = pos_summary
        unknowns = [
            trade_key(p["symbol"], p["positionSide"])
            for p in positions
            if not is_own_position(p["symbol"], p["positionSide"], ledger, orders, now())
        ]
        new_cursor["known_unknowns"] = unknowns
    if should_wake:
        new_cursor["last_wake_at"] = now_iso()
        new_cursor["last_wake_reasons"] = wake_reasons
        new_cursor["alert_cooldowns"] = stamp_alert_cooldowns(
            cursor, _cooldown_items_for_webhook(wake_items, webhook_result), now_iso()
        )
    new_cursor["level_zone_state"] = cycle_zone_state
    if watchlist_triggers:
        from watchlist import stamp_cooldowns

        new_cursor["watchlist_cooldowns"] = stamp_cooldowns(
            cursor.get("watchlist_cooldowns") or {}, watchlist_triggers, now_iso()
        )
    new_cursor["level_marks"] = level_marks_update
    new_cursor["deepseek_usage"] = ds_usage
    for k, v in prefilter_cursor.items():
        new_cursor[k] = v
    write_json(CURSOR_PATH, new_cursor)

    log_row = {
        "ts": now_iso(),
        "status": "deferred_release" if deferred_released else status,
        "n_reasons": len(reasons),
        "n_pos": len(pos_summary),
        "n_orders": len(orders or []) if read_ok else None,
        "binance_ok": read_ok,
        "new_signals": len(new_sigs),
        "deepseek": [{"why": c["why"], "http": c.get("http_status"), "ok": c.get("ok")} for c in ds_calls],
        "wake": should_wake,
        "webhook_http": None if not webhook_result else webhook_result.get("http_status"),
        "reasons": reasons[:8],
        "candidates_source": None if not isinstance(candidates, dict) else candidates.get("source"),
        "n_candidates": None if not isinstance(candidates, dict) else len(candidates.get("items") or []),
        "candidates_reused": candidate_reused,
        "level_hits": [h.get("id") for h in level_hits],
        "watchlist_hits": [h.get("reason") for h in watchlist_hits],
        "watchlist_watching": watchlist_count,
        "deepseek_usage": ds_usage,
    }
    append_log(log_row)
    n_cand = 0 if not isinstance(candidates, dict) else len(candidates.get("items") or [])
    src = None if not isinstance(candidates, dict) else candidates.get("source")
    log_print(
        f"cycle status={'deferred_release' if deferred_released else status} "
        f"reasons={len(reasons)} pos={len(pos_summary)} "
        f"binance_ok={read_ok} ds={len(ds_calls)} wake={should_wake} "
        f"candidates={n_cand}/{src} reused={candidate_reused} levels={len(level_hits)} "
        f"watchlist={watchlist_count}/{len(watchlist_hits)}"
    )
    return state


def acquire_lock():
    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    fp = open(LOCK_PATH, "w")
    try:
        fcntl.flock(fp, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        fp.close()
        return None
    fp.write(str(os.getpid()))
    fp.flush()
    return fp


def write_pid() -> None:
    # When launched under supervise.sh, watcher.pid is the supervisor
    # (the process stop.sh must kill). Do not overwrite it with the child.
    if os.environ.get("WATCHER_SUPERVISED"):
        return
    PID_PATH.write_text(str(os.getpid()) + "\n")


def _handle_stop(signum, frame):
    global _STOP
    _STOP = True
    log_print(f"got signal {signum}, stopping")


def _sleep_until_wall(end_ts: float) -> str:
    """Block until CLOCK_REALTIME reaches end_ts, or the clock is stepped.

    time.sleep() uses CLOCK_MONOTONIC/hrtimer. On this box the guest is
    frequently snapshotted ("virtual machine fork" in dmesg); pending
    monotonic sleeps then fail to wake on wall time, so heartbeat looks
    stale for 20-40 minutes even though the process is still alive.
    A CLOCK_REALTIME absolute timerfd with TFD_TIMER_CANCEL_ON_SET
    wakes immediately when wall time is past the deadline, or when the
    real-time clock is stepped on restore.
    Returns "ok", "cancel" (clock stepped), "stop", or "fallback".
    """
    if _STOP:
        return "stop"
    if time.time() >= end_ts:
        return "ok"
    fd = None
    try:
        fd = os.timerfd_create(time.CLOCK_REALTIME, flags=os.TFD_CLOEXEC)
        os.timerfd_settime(
            fd,
            flags=os.TFD_TIMER_ABSTIME | os.TFD_TIMER_CANCEL_ON_SET,
            initial=end_ts,
        )
        while not _STOP and time.time() < end_ts:
            try:
                # No select timeout: a monotonic timeout can hang across a
                # VM fork the same way time.sleep does. The timerfd is the
                # only wakeup source, plus EINTR from SIGTERM/SIGINT.
                r, _, _ = select.select([fd], [], [])
            except InterruptedError:
                continue
            except TypeError:
                # Defensive: some builds reject a missing timeout kw.
                r, _, _ = select.select([fd], [], [], None)
            if not r:
                continue
            try:
                os.read(fd, 8)
                return "ok"
            except OSError as e:
                if e.errno in (getattr(errno, "ECANCELED", 125), 125):
                    return "cancel"
                return "ok"
        return "stop" if _STOP else "ok"
    except Exception:
        leftover = end_ts - time.time()
        if leftover > 0 and not _STOP:
            time.sleep(max(0.0, leftover))
        return "fallback"
    finally:
        if fd is not None:
            try:
                os.close(fd)
            except Exception:
                pass


def sleep_interval(seconds: float) -> None:
    """Wait out the interval in wall-clock time, refreshing the heartbeat.

    Survives VM snapshot/restore; never raises on a negative remainder.
    """
    try:
        seconds = max(0.0, float(seconds))
    except (TypeError, ValueError):
        seconds = 0.0
    end = time.time() + seconds
    while not _STOP:
        now = time.time()
        if now >= end:
            return
        # Refresh heartbeat at least every 30s of wall time while running,
        # and immediately after a snapshot resume.
        chunk_end = min(end, now + 30.0)
        try:
            touch_heartbeat()
        except Exception:
            pass
        started = time.time()
        reason = _sleep_until_wall(chunk_end)
        elapsed = time.time() - started
        if reason == "cancel" or elapsed > max(8.0, (chunk_end - started) + 3.0):
            log_print(
                f"wall-clock jump or VM resume ({reason}, {elapsed:.1f}s wall); waking"
            )
            try:
                touch_heartbeat()
            except Exception:
                pass
            if time.time() >= end or elapsed >= 60:
                return "resume"
        if reason == "stop" or _STOP:
            return "stop"
    return "ok"


def idle_between_cycles(seconds: float, pid=None) -> None:
    """Wall-clock wait, 30s heartbeat, and ~1-min checks for levels + watchlist."""
    try:
        seconds = max(0.0, float(seconds))
    except (TypeError, ValueError):
        seconds = 0.0
    end = time.time() + seconds
    last_lv = 0.0
    while not _STOP and time.time() < end:
        now_t = time.time()
        if now_t - last_lv >= 60.0:
            try:
                from levels import has_active_levels

                if has_active_levels(watch_levels_path(), load_json, parse_iso, now()):
                    fast_level_check(pid=pid)
                else:
                    # No active levels this minute, but deferred items may still
                    # need a release (or a prune if their level expired).
                    flush_deferred_wakes(pid=pid)
            except Exception:
                log_print(
                    "fast level-check error: "
                    + redact(traceback.format_exc().splitlines()[-1])
                )
            try:
                from watchlist import has_watching

                if has_watching(watchlist_file_path(), load_json, parse_iso, now()):
                    fast_watchlist_check(pid=pid)
                else:
                    # Stamp an empty watchlist key if a cycle has not written it yet.
                    st = load_json(STATE_PATH, {}) or {}
                    if "watchlist" not in st:
                        st["watchlist"] = _watchlist_state_block(0, [], now_iso())
                        st["heartbeat_at"] = now_iso()
                        if pid:
                            st["pid"] = pid
                        write_json(STATE_PATH, st)
                    flush_deferred_wakes(pid=pid)
            except Exception:
                log_print(
                    "fast watchlist-check error: "
                    + redact(traceback.format_exc().splitlines()[-1])
                )
            last_lv = time.time()
        chunk = min(30.0, end - time.time())
        if chunk <= 0:
            return
        reason = sleep_interval(chunk)
        if reason == "resume":
            return
        if reason == "stop" or _STOP:
            return


def run_loop() -> int:
    lock = acquire_lock()
    if lock is None:
        log_print("another watcher is already running (lock busy)")
        return 2
    write_pid()
    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)
    log_print(f"loop start pid={os.getpid()} interval={INTERVAL_SEC}s supervised={bool(os.environ.get('WATCHER_SUPERVISED'))}")
    try:
        while not _STOP:
            t0 = time.time()
            try:
                try:
                    touch_heartbeat()
                except Exception:
                    pass
                run_cycle(pid=os.getpid())
            except Exception:
                log_print("cycle error: " + redact(traceback.format_exc().splitlines()[-1]))
                try:
                    err_state = build_state(
                        "review",
                        ["watcher_cycle_error"],
                        [],
                        [],
                        [redact(traceback.format_exc().splitlines()[-1])],
                    )
                    write_json(STATE_PATH, err_state)
                    touch_heartbeat()
                    append_log({"ts": now_iso(), "status": "review", "error": "cycle_error"})
                except Exception:
                    pass
            elapsed = time.time() - t0
            try:
                idle_between_cycles(max(5, INTERVAL_SEC - elapsed), pid=os.getpid())
            except Exception:
                log_print("sleep error: " + redact(traceback.format_exc().splitlines()[-1]))
                # Do not die on a sleep bug (this used to crash the whole loop
                # with ValueError: sleep length must be non-negative).
                try:
                    _sleep_until_wall(time.time() + 5)
                except Exception:
                    pass
    finally:
        try:
            lock.close()
        except Exception:
            pass
        log_print("loop exit")
    return 0


def selftest() -> int:
    """One cycle. Does not require or ping DeepSeek. Prints no secrets."""
    load_env_file()
    report = {
        "env_file": str(ENV_PATH),
        "env_mode": oct(ENV_PATH.stat().st_mode & 0o777) if ENV_PATH.exists() else None,
        "binance": {},
        "deepseek_ping": {},
        "cycle": {},
    }
    # Binance
    pos, perr = fetch_open_positions()
    orders, oerr = fetch_open_orders()
    kl = fetch_klines("BTCUSDT", "1h", 2)
    report["binance"] = {
        "positionRisk_ok": pos is not None,
        "positionRisk_error": perr,
        "open_positions": 0 if pos is None else len(pos),
        "openOrders_algo_ok": orders is not None,
        "openOrders_error": oerr,
        "open_orders": 0 if orders is None else len(orders),
        "klines_ok": bool(kl),
    }
    report["deepseek_ping"] = {
        "ok": False,
        "http_status": None,
        "error": "deepseek_disabled",
        "got_text": False,
        "skipped": True,
    }
    state = run_cycle(pid=os.getpid())
    report["cycle"] = {
        "status": state.get("status"),
        "reasons": state.get("reasons"),
        "updated_at": state.get("updated_at"),
        "binance_ok": state.get("binance_ok"),
        "deepseek_calls": state.get("deepseek_calls"),
        "n_positions": len(state.get("positions") or []),
        "n_orders": len(state.get("open_orders") or []),
        "state_path": str(STATE_PATH),
        "state_exists": STATE_PATH.exists(),
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))
    ok = (
        report["binance"]["positionRisk_ok"]
        and report["binance"]["openOrders_algo_ok"]
        and report["binance"]["klines_ok"]
        and report["cycle"]["state_exists"]
    )
    return 0 if ok else 2


def run_dry_run_levels(levels_file: str) -> int:
    """Evaluate a levels file against live marks and log the would-be webhook. No POST."""
    global _DRY_RUN_LEVELS, _LEVELS_PATH_OVERRIDE
    _DRY_RUN_LEVELS = True
    _LEVELS_PATH_OVERRIDE = Path(levels_file)
    ensure_watch_levels_file()
    cursor = load_json(CURSOR_PATH, {}) or {}
    hits, marks, err = evaluate_watch_levels_now(cursor)
    hits, _zone_state, still_in, _bars = apply_level_alert_policy(hits, marks, cursor)
    log_print(
        f"dry-run levels file={levels_file} err={err} "
        f"marks={len(marks)} hits={len(hits)} still_in_zone={still_in}"
    )
    # Print a compact, secret-free summary.
    summary = {
        "file": levels_file,
        "marks": marks,
        "hits": [
            {
                "id": h.get("id"),
                "symbol": h.get("symbol"),
                "kind": h.get("kind"),
                "mark": h.get("mark"),
                "zone": h.get("zone"),
                "reason": h.get("reason"),
            }
            for h in hits
        ],
    }
    items = [
        {
            "key": h.get("reason") or f"level_hit:{h.get('id')}",
            "reason": h.get("reason") or f"level_hit:{h.get('id')}",
            "exceptional": False,
            "material": bool(h.get("material")),
            "level_hit": _compact_level_hit(h),
        }
        for h in hits
    ]
    # In-memory only: do not persist deferred queue changes from a dry run.
    wake_items = filter_wake_items(items, dict(cursor), load_ledger(), now())
    summary["would_wake"] = [it["reason"] for it in wake_items]
    summary["still_in_zone"] = still_in
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if wake_items:
        wake_keys = {it["reason"] for it in wake_items}
        deferred_lh, _ = collect_wake_payloads(wake_items)
        payload_hits = [h for h in summary["hits"] if (h.get("reason") or "") in wake_keys]
        seen = {(h.get("reason") or f"level_hit:{h.get('id')}") for h in payload_hits}
        for h in deferred_lh:
            k = h.get("reason") or f"level_hit:{h.get('id')}"
            if k not in seen:
                payload_hits.append(h)
                seen.add(k)
        payload = {
            "source": "jiaozi-watcher",
            "status": "urgent",
            "updated_at": now_iso(),
            "reasons": [it["reason"] for it in wake_items],
            "positions": [],
            "level_hits": payload_hits,
        }
        post_webhook(payload)
    else:
        log_print("dry-run: no new level wake (nothing would be POSTed)")
    return 0


def run_dry_run_watchlist(watchlist_file: str) -> int:
    """Evaluate a watchlist file against live public data. Print would-be webhook. No POST."""
    global _DRY_RUN_NO_POST, _DRY_RUN_LEVELS, _WATCHLIST_PATH_OVERRIDE
    _DRY_RUN_NO_POST = True
    _DRY_RUN_LEVELS = True
    _WATCHLIST_PATH_OVERRIDE = Path(watchlist_file)
    from watchlist import compact_hit, load_watchlist, synthetic_selfcheck

    ok, synth = synthetic_selfcheck()
    print(json.dumps({"synthetic_selfcheck_ok": ok, "synthetic": synth}, ensure_ascii=False, indent=2))
    coins, err = load_watchlist(_WATCHLIST_PATH_OVERRIDE, load_json, parse_iso, now())
    hits, count, ev_err = evaluate_watchlist_now()
    summary = {
        "file": str(_WATCHLIST_PATH_OVERRIDE),
        "load_error": err,
        "eval_error": ev_err,
        "watching_count": count,
        "coins": [c.get("symbol") for c in coins],
        "hits": [compact_hit(h) for h in hits],
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    log_print(
        f"dry-run watchlist file={watchlist_file} err={err or ev_err} "
        f"watching={count} hits={len(hits)}"
    )
    if hits:
        payload = {
            "source": "jiaozi-watcher",
            "status": "urgent",
            "updated_at": now_iso(),
            "reasons": [h.get("reason") for h in hits],
            "positions": [],
            "watchlist_hits": summary["hits"],
        }
        post_webhook(payload)
    else:
        log_print("dry-run: no watchlist hit (nothing would be POSTed)")
    return 0 if ok else 2


def main(argv: list[str]) -> int:
    DIR.mkdir(parents=True, exist_ok=True)
    load_env_file()
    # Ensure fut sees keys after .env load; import happens lazily in bn_get.
    args = argv[1:]
    global _DRY_RUN_LEVELS, _LEVELS_PATH_OVERRIDE, _DRY_RUN_NO_POST, _WATCHLIST_PATH_OVERRIDE
    if "--dry-run-levels" in args:
        _DRY_RUN_LEVELS = True
        _DRY_RUN_NO_POST = True
    if "--dry-run-watchlist" in args:
        _DRY_RUN_NO_POST = True
        _DRY_RUN_LEVELS = True
    if "--levels-file" in args:
        i = args.index("--levels-file")
        if i + 1 >= len(args):
            print("--levels-file needs a path", file=sys.stderr)
            return 2
        _LEVELS_PATH_OVERRIDE = Path(args[i + 1])
    if "--watchlist-file" in args:
        i = args.index("--watchlist-file")
        if i + 1 >= len(args):
            print("--watchlist-file needs a path", file=sys.stderr)
            return 2
        _WATCHLIST_PATH_OVERRIDE = Path(args[i + 1])
    modes = [
        a
        for a in args
        if a
        in (
            "--once",
            "--loop",
            "--selftest",
            "--status",
            "--dry-run-levels",
            "--dry-run-watchlist",
        )
    ]
    mode = modes[0] if modes else (
        "--dry-run-watchlist"
        if _DRY_RUN_NO_POST and not _LEVELS_PATH_OVERRIDE and "--dry-run-levels" not in args
        else ("--dry-run-levels" if _DRY_RUN_LEVELS else "--once")
    )
    if mode == "--dry-run-levels" and "--once" not in args and "--loop" not in args:
        path = str(_LEVELS_PATH_OVERRIDE or LEVELS_PATH)
        return run_dry_run_levels(path)
    if mode == "--dry-run-watchlist" and "--once" not in args and "--loop" not in args:
        path = str(_WATCHLIST_PATH_OVERRIDE or WATCHLIST_PATH)
        return run_dry_run_watchlist(path)
    if mode == "--once" or (not modes and not _DRY_RUN_LEVELS):
        lock = acquire_lock()
        if lock is None:
            log_print("lock busy; not running overlapping cycle")
            return 1
        try:
            run_cycle(pid=os.getpid())
            return 0
        finally:
            lock.close()
    if mode == "--loop":
        return run_loop()
    if mode == "--selftest":
        return selftest()
    if mode == "--status":
        if STATE_PATH.exists():
            print(STATE_PATH.read_text())
            return 0
        print("no state.json yet")
        return 1
    print(
        "usage: watcher.py [--once|--loop|--selftest|--status|--dry-run-levels|--dry-run-watchlist] "
        "[--levels-file PATH] [--watchlist-file PATH]",
        file=sys.stderr,
    )
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
