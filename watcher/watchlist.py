#!/usr/bin/env python3
"""Watchlist breakout alerts for the read-only watcher.

Reads intel/watchlist.json under the repository root (never writes it).
Uses only public Binance USD-M futures market data — no API keys, no orders.
"""
from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

import binance_egress

DEFAULT_WATCHLIST_PATH = _REPO_ROOT / "intel" / "watchlist.json"
FAPI_BASE = "https://fapi.binance.com"
COOLDOWN_SEC = 60 * 60
AVG_BARS = 20
MIN_AVG_BARS = 5
BREAKOUT_VOL_MULT = 3.0
MOVE_1H_PCT = 0.05
MOVE_1H_VOL_MULT = 2.0
OI_1H_PCT = 0.08
OI_PERIOD = "5m"
OI_LIMIT = 16  # 75 minutes of 5m buckets
KLINE_15M_LIMIT = 24
KLINE_1H_LIMIT = 24
OI_LOOKBACK_MS = 60 * 60 * 1000
OI_SLOP_MS = 10 * 60 * 1000

TRIG_15M = "15m_vol_breakout"
TRIG_1H = "1h_move"
TRIG_OI = "oi_1h"


def _f(x, default=None):
    try:
        if x is None or x == "":
            return default
        return float(x)
    except (TypeError, ValueError):
        return default


def public_get(path: str, params=None, timeout=10):
    """Unsigned GET to fapi.binance.com. Never attaches API keys."""
    qs = urllib.parse.urlencode(params or {})
    url = FAPI_BASE + path + (("?" + qs) if qs else "")
    req = urllib.request.Request(url, headers={"User-Agent": "jiaozi-watcher"})
    try:
        with binance_egress.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return {"http_error": e.code}
    except binance_egress.BinanceEgressDown as e:
        return {"http_error": "egress_down", "body": str(e)[:200]}
    except Exception as e:
        return {"http_error": type(e).__name__}


def is_err(r) -> bool:
    return isinstance(r, dict) and "http_error" in r


def normalize_symbol(raw) -> str:
    sym = str(raw or "").upper().strip()
    if not sym:
        return ""
    # Allow letters/digits only; 情报员 uses e.g. AKEUSDT.
    if not all(c.isalnum() for c in sym):
        return ""
    return sym


def reason_for(symbol: str, trigger: str) -> str:
    return f"watchlist_breakout:{symbol}:{trigger}"


def closed_klines(klines, now_ms: int | None = None):
    """Drop the still-forming last bar (close time in the future)."""
    if not klines:
        return []
    now_ms = int(now_ms if now_ms is not None else time.time() * 1000)
    out = []
    for k in klines:
        try:
            if int(k[6]) <= now_ms:
                out.append(k)
        except (TypeError, ValueError, IndexError):
            continue
    return out


def quote_vol(k):
    try:
        return float(k[7])
    except (TypeError, ValueError, IndexError):
        return None


def bar_close(k):
    try:
        return float(k[4])
    except (TypeError, ValueError, IndexError):
        return None


def bar_open(k):
    try:
        return float(k[1])
    except (TypeError, ValueError, IndexError):
        return None


def mean_quote_vol(bars, exclude_last: bool = True, n: int = AVG_BARS):
    use = list(bars or [])
    if exclude_last and use:
        use = use[:-1]
    use = use[-n:]
    vols = [v for v in (quote_vol(k) for k in use) if v is not None]
    if len(vols) < MIN_AVG_BARS:
        return None
    return sum(vols) / len(vols)


def _range_hi(coin: dict):
    rng = coin.get("range") if isinstance(coin.get("range"), dict) else {}
    return _f((rng or {}).get("hi"))


def _range_lo(coin: dict):
    rng = coin.get("range") if isinstance(coin.get("range"), dict) else {}
    return _f((rng or {}).get("lo"))


def _range_payload(coin: dict):
    return {"lo": _range_lo(coin), "hi": _range_hi(coin)}


def breakout_level(coin: dict):
    """max(range.hi, max_price_since_add) when at least one is present."""
    vals = [v for v in (_range_hi(coin), _f(coin.get("max_price_since_add"))) if v is not None]
    return max(vals) if vals else None


def _pct_change(new, old):
    if new is None or old is None or old == 0:
        return None
    return (new - old) / old


def close_near_ts(klines, ts_ms: int):
    """Close of the bar that was open at ts_ms, else the last bar before it."""
    chosen = None
    for k in klines or []:
        try:
            open_t = int(k[0])
        except (TypeError, ValueError, IndexError):
            continue
        if open_t <= ts_ms:
            chosen = k
        else:
            break
    return bar_close(chosen) if chosen is not None else None


def load_watchlist(path, load_json, parse_iso, now_dt):
    """Return (coins, load_error). Never writes. Missing/empty is not an error."""
    if path is None:
        return [], None
    try:
        exists = path.exists()
    except Exception:
        return [], "watchlist_unreadable"
    if not exists:
        return [], None
    try:
        raw = load_json(path, None)
    except Exception:
        return [], "watchlist_unreadable"
    if raw is None:
        # Distinguishes unreadable JSON from a missing file: load_json returns
        # default on parse errors. Callers may pass a sentinel; if the file
        # exists and default came back, treat as malformed when default is None.
        return [], "watchlist_unreadable"
    if not isinstance(raw, dict):
        return [], "watchlist_invalid"
    rows = raw.get("coins")
    if rows is None:
        return [], None
    if not isinstance(rows, list):
        return [], "watchlist_invalid"

    active = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        try:
            sym = normalize_symbol(row.get("symbol"))
            if not sym:
                continue
            status = str(row.get("status") or "").strip().lower()
            if status != "watching":
                continue
            expires = row.get("expires_at")
            if expires:
                exp = parse_iso(str(expires))
                if exp is not None and now_dt >= exp:
                    continue
            rng = row.get("range") if isinstance(row.get("range"), dict) else {}
            active.append(
                {
                    "symbol": sym,
                    "added_at": row.get("added_at"),
                    "source": row.get("source"),
                    "bias": row.get("bias"),
                    "readiness": row.get("readiness"),
                    "expires_at": expires,
                    "price_at_add": _f(row.get("price_at_add")),
                    "range": {
                        "lo": _f((rng or {}).get("lo")),
                        "hi": _f((rng or {}).get("hi")),
                        "window": (rng or {}).get("window"),
                    },
                    "max_price_since_add": _f(row.get("max_price_since_add")),
                    "avg_15m_quote_vol": _f(row.get("avg_15m_quote_vol")),
                    "avg_1h_quote_vol": _f(row.get("avg_1h_quote_vol")),
                    "status": "watching",
                    "note": str(row.get("note") or "")[:200],
                }
            )
        except Exception:
            continue
    return active, None


def has_watching(path, load_json, parse_iso, now_dt) -> bool:
    try:
        coins, _ = load_watchlist(path, load_json, parse_iso, now_dt)
        return bool(coins)
    except Exception:
        return False


def listed_usdtm_symbols(cache_path, load_json):
    """Read the watcher's exchangeInfo cache; fall back to a public GET."""
    symbols = set()
    cache = None
    try:
        if cache_path is not None:
            cache = load_json(cache_path, None)
    except Exception:
        cache = None
    if isinstance(cache, dict):
        for s in cache.get("symbols") or []:
            if s:
                symbols.add(str(s).upper())
    if symbols:
        return symbols, None
    r = public_get("/fapi/v1/exchangeInfo")
    if is_err(r) or not isinstance(r, dict):
        return set(), "exchangeInfo_unavailable"
    for s in r.get("symbols") or []:
        if (
            s.get("status") == "TRADING"
            and s.get("contractType") == "PERPETUAL"
            and s.get("quoteAsset") == "USDT"
            and s.get("symbol")
        ):
            symbols.add(str(s["symbol"]).upper())
    return symbols, None


def fetch_klines(symbol: str, interval: str, limit: int):
    r = public_get(
        "/fapi/v1/klines",
        {"symbol": symbol, "interval": interval, "limit": int(limit)},
    )
    if is_err(r) or not isinstance(r, list):
        return None
    return r


def fetch_oi_hist(symbol: str):
    r = public_get(
        "/futures/data/openInterestHist",
        {"symbol": symbol, "period": OI_PERIOD, "limit": OI_LIMIT},
    )
    if is_err(r) or not isinstance(r, list):
        return None
    return r


def eval_15m(coin: dict, klines_15m, now_ms: int):
    level = breakout_level(coin)
    if level is None:
        return None
    closed = closed_klines(klines_15m, now_ms)
    if not closed:
        return None
    last = closed[-1]
    close = bar_close(last)
    vol = quote_vol(last)
    if close is None or vol is None:
        return None
    if close <= level:
        return None
    avg = _f(coin.get("avg_15m_quote_vol"))
    if avg is None or avg <= 0:
        avg = mean_quote_vol(closed, exclude_last=True)
    if avg is None or avg <= 0:
        return None
    if vol < BREAKOUT_VOL_MULT * avg:
        return None
    return {
        "symbol": coin["symbol"],
        "trigger": TRIG_15M,
        "close": close,
        "range": _range_payload(coin),
        "vol_multiple": vol / avg,
        "level": level,
        "reason": reason_for(coin["symbol"], TRIG_15M),
    }


def eval_1h(coin: dict, klines_1h, now_ms: int):
    if not klines_1h:
        return None
    closed = closed_klines(klines_1h, now_ms)
    avg = _f(coin.get("avg_1h_quote_vol"))
    if avg is None or avg <= 0:
        avg = mean_quote_vol(closed, exclude_last=True) if closed else None
        # If the only candidate is the forming bar, average over all closed bars.
        if (avg is None or avg <= 0) and closed:
            avg = mean_quote_vol(closed, exclude_last=False)
    if avg is None or avg <= 0:
        return None

    def _check(bar, prev_close=None):
        o, c, vol = bar_open(bar), bar_close(bar), quote_vol(bar)
        if o is None or c is None or vol is None or o == 0:
            return None
        chg_oc = (c - o) / o
        chg_pc = _pct_change(c, prev_close)
        chg = chg_oc
        if chg_pc is not None and chg_pc > chg:
            chg = chg_pc
        if chg < MOVE_1H_PCT:
            return None
        if vol < MOVE_1H_VOL_MULT * avg:
            return None
        return {
            "symbol": coin["symbol"],
            "trigger": TRIG_1H,
            "close": c,
            "range": _range_payload(coin),
            "vol_multiple": vol / avg,
            "price_chg_pct": chg * 100.0,
            "reason": reason_for(coin["symbol"], TRIG_1H),
        }

    # Prefer a mid-hour fire on the forming bar, else the last closed 1h.
    forming = None
    if klines_1h:
        last = klines_1h[-1]
        try:
            if int(last[6]) > now_ms:
                forming = last
        except (TypeError, ValueError, IndexError):
            forming = None
    prev_closed_close = bar_close(closed[-1]) if closed else None
    prev_before_closed = bar_close(closed[-2]) if len(closed) >= 2 else None
    if forming is not None:
        hit = _check(forming, prev_closed_close)
        if hit:
            return hit
    if closed:
        hit = _check(closed[-1], prev_before_closed)
        if hit:
            return hit
    return None


def oi_change_1h(rows, now_ms: int):
    if not rows:
        return None
    cleaned = []
    for r in rows:
        if not isinstance(r, dict):
            continue
        ts = r.get("timestamp")
        oi = _f(r.get("sumOpenInterest"))
        try:
            ts = int(ts)
        except (TypeError, ValueError):
            continue
        if oi is None:
            continue
        cleaned.append((ts, oi))
    if len(cleaned) < 2:
        return None
    cleaned.sort()
    ts1, oi1 = cleaned[-1]
    target = ts1 - OI_LOOKBACK_MS
    best = None
    best_d = None
    for ts, oi in cleaned[:-1]:
        d = abs(ts - target)
        if best_d is None or d < best_d:
            best, best_d = (ts, oi), d
    if best is None or best_d > OI_SLOP_MS or best[1] <= 0:
        return None
    chg = (oi1 - best[1]) / best[1]
    return chg, best[0], best[1], ts1, oi1


def eval_oi(coin: dict, oi_rows, klines_15m, klines_1h, now_ms: int):
    packed = oi_change_1h(oi_rows, now_ms)
    if packed is None:
        return None
    oi_chg, ts0, _oi0, ts1, _oi1 = packed
    if oi_chg < OI_1H_PCT:
        return None
    # Price over the same ~1h window, from 15m klines (fallback: 1h).
    series = list(klines_15m or []) or list(klines_1h or [])
    if not series:
        return None
    px0 = close_near_ts(series, ts0)
    px1 = bar_close(series[-1])
    px_chg = _pct_change(px1, px0)
    if px_chg is None:
        return None
    # "Price moving the same direction" — OI is up, so price must also be up.
    if px_chg <= 0:
        return None
    return {
        "symbol": coin["symbol"],
        "trigger": TRIG_OI,
        "close": px1,
        "range": _range_payload(coin),
        "vol_multiple": None,
        "oi_chg_pct": oi_chg * 100.0,
        "price_chg_pct": px_chg * 100.0,
        "reason": reason_for(coin["symbol"], TRIG_OI),
    }


def _fetch_market(symbol: str) -> dict:
    return {
        "symbol": symbol,
        "k15": fetch_klines(symbol, "15m", KLINE_15M_LIMIT),
        "k1h": fetch_klines(symbol, "1h", KLINE_1H_LIMIT),
        "oi": fetch_oi_hist(symbol),
    }


def evaluate_coins(coins, listed, now_ms: int, market_by_symbol=None):
    """Evaluate watching coins. market_by_symbol may supply already-fetched data.

    Coins not listed on USDT-M futures are skipped. Fetch/eval errors skip
    that coin, never raise.
    """
    hits = []
    skipped_unlisted = []
    errors = []
    to_fetch = []
    ready = {}
    for coin in coins or []:
        sym = coin.get("symbol")
        if not sym:
            continue
        if listed:
            if sym not in listed:
                skipped_unlisted.append(sym)
                continue
        else:
            # Listing set unavailable: only allow names that look like USDT-M.
            if not str(sym).endswith("USDT"):
                skipped_unlisted.append(sym)
                continue
        if market_by_symbol and sym in market_by_symbol:
            ready[sym] = market_by_symbol[sym]
        else:
            to_fetch.append(sym)

    if to_fetch:
        # Cap concurrency to keep API weight polite (3 GETs per coin).
        workers = min(4, len(to_fetch))
        try:
            with ThreadPoolExecutor(max_workers=workers) as ex:
                futs = {ex.submit(_fetch_market, s): s for s in to_fetch}
                for fut in as_completed(futs):
                    sym = futs[fut]
                    try:
                        ready[sym] = fut.result()
                    except Exception as e:
                        errors.append(f"{sym}:{type(e).__name__}")
                        ready[sym] = {"k15": None, "k1h": None, "oi": None}
        except Exception as e:
            errors.append(type(e).__name__)
            for s in to_fetch:
                if s not in ready:
                    try:
                        ready[s] = _fetch_market(s)
                    except Exception as e2:
                        errors.append(f"{s}:{type(e2).__name__}")
                        ready[s] = {"k15": None, "k1h": None, "oi": None}

    for coin in coins or []:
        sym = coin.get("symbol")
        if not sym or sym not in ready:
            continue
        m = ready[sym] or {}
        try:
            h = eval_15m(coin, m.get("k15"), now_ms)
            if h:
                hits.append(h)
        except Exception as e:
            errors.append(f"{sym}:15m:{type(e).__name__}")
        try:
            h = eval_1h(coin, m.get("k1h"), now_ms)
            if h:
                hits.append(h)
        except Exception as e:
            errors.append(f"{sym}:1h:{type(e).__name__}")
        try:
            h = eval_oi(coin, m.get("oi"), m.get("k15"), m.get("k1h"), now_ms)
            if h:
                hits.append(h)
        except Exception as e:
            errors.append(f"{sym}:oi:{type(e).__name__}")
    return hits, skipped_unlisted, errors


def compact_hit(h: dict) -> dict:
    return {
        "symbol": h.get("symbol"),
        "trigger": h.get("trigger"),
        "close": h.get("close"),
        "range": h.get("range"),
        "vol_multiple": h.get("vol_multiple"),
        "oi_chg_pct": h.get("oi_chg_pct"),
        "price_chg_pct": h.get("price_chg_pct"),
        "reason": h.get("reason"),
    }


def filter_cooldown(hits, cooldowns: dict, parse_iso, now_dt, cooldown_sec=COOLDOWN_SEC):
    """Drop hits whose symbol triggered within cooldown_sec. Returns (kept, skipped)."""
    kept, skipped = [], []
    cooldowns = cooldowns or {}
    for h in hits or []:
        sym = h.get("symbol")
        ts = parse_iso(cooldowns.get(sym)) if sym else None
        if ts is not None and (now_dt - ts).total_seconds() < cooldown_sec:
            skipped.append(h)
            continue
        kept.append(h)
    return kept, skipped


def stamp_cooldowns(cooldowns: dict, hits, now_iso: str) -> dict:
    out = dict(cooldowns or {})
    for h in hits or []:
        sym = h.get("symbol")
        if sym:
            out[sym] = now_iso
    return out


def merge_last_triggers(existing, new_hits, now_iso: str, limit: int = 20):
    rows = list(existing or [])
    for h in new_hits or []:
        row = compact_hit(h)
        row["ts"] = now_iso
        rows.append(row)
    if len(rows) > limit:
        rows = rows[-limit:]
    return rows


def synthetic_selfcheck():
    """Offline checks of the three trigger formulas. No network, no POST."""
    now_ms = 1_700_000_000_000
    # 15m bars: 20 quiet ones, then a breakout close above 1.0 with 3x+ vol.
    bars15 = []
    t0 = now_ms - 21 * 15 * 60 * 1000
    for i in range(20):
        o = t0 + i * 15 * 60 * 1000
        bars15.append([o, "0.90", "0.95", "0.89", "0.92", "0", o + 15 * 60 * 1000 - 1, "100000", 0, "0", "0", "0"])
    bo = t0 + 20 * 15 * 60 * 1000
    bars15.append([bo, "0.92", "1.20", "0.92", "1.10", "0", bo + 15 * 60 * 1000 - 1, "400000", 0, "0", "0", "0"])
    # still-forming last bar that must be ignored
    fo = bo + 15 * 60 * 1000
    bars15.append([fo, "1.10", "1.12", "1.09", "1.11", "0", fo + 15 * 60 * 1000 - 1, "50000", 0, "0", "0", "0"])

    coin = {
        "symbol": "FAKEUSDT",
        "range": {"lo": 0.80, "hi": 1.00},
        "max_price_since_add": 1.05,
        "avg_15m_quote_vol": 100000,
        "avg_1h_quote_vol": 400000,
    }
    eval_now = bo + 15 * 60 * 1000  # just after the breakout bar closed
    h15 = eval_15m(coin, bars15, eval_now)
    # 1h: last closed hour +5.5% with 2x vol
    bars1h = []
    h0 = now_ms - 6 * 3600 * 1000
    for i in range(5):
        o = h0 + i * 3600 * 1000
        bars1h.append([o, "100", "101", "99", "100.5", "0", o + 3600 * 1000 - 1, "400000", 0, "0", "0", "0"])
    o = h0 + 5 * 3600 * 1000
    bars1h.append([o, "100", "108", "100", "105.5", "0", o + 3600 * 1000 - 1, "900000", 0, "0", "0", "0"])
    h1 = eval_1h(coin, bars1h, o + 3600 * 1000)
    # OI +10% and price up over the same hour
    oi_rows = []
    base_ts = now_ms - 75 * 60 * 1000
    for i in range(16):
        ts = base_ts + i * 5 * 60 * 1000
        # ramp last 12 buckets (1h) from 100 to 110
        if i < 4:
            oi = 100.0
        else:
            oi = 100.0 + (i - 3) * (10.0 / 12)
        oi_rows.append({"symbol": "FAKEUSDT", "sumOpenInterest": str(oi), "timestamp": ts})
    # 15m prices rising
    px_bars = []
    p0 = now_ms - 5 * 15 * 60 * 1000
    prices = [1.00, 1.01, 1.02, 1.03, 1.05]
    for i, px in enumerate(prices):
        o = p0 + i * 15 * 60 * 1000
        px_bars.append([o, str(px), str(px), str(px), str(px), "0", o + 15 * 60 * 1000 - 1, "1", 0, "0", "0", "0"])
    hoi = eval_oi(coin, oi_rows, px_bars, None, now_ms)

    # Negative cases
    no_break = eval_15m({**coin, "max_price_since_add": 2.0}, bars15, eval_now)
    no_vol = eval_15m({**coin, "avg_15m_quote_vol": 1_000_000}, bars15, eval_now)
    oi_rows_flat = [{"symbol": "FAKEUSDT", "sumOpenInterest": "100", "timestamp": base_ts + i * 5 * 60 * 1000} for i in range(16)]
    no_oi = eval_oi(coin, oi_rows_flat, px_bars, None, now_ms)
    # price down while OI up
    px_down = []
    prices_d = [1.05, 1.04, 1.03, 1.02, 1.00]
    for i, px in enumerate(prices_d):
        o = p0 + i * 15 * 60 * 1000
        px_down.append([o, str(px), str(px), str(px), str(px), "0", o + 15 * 60 * 1000 - 1, "1", 0, "0", "0", "0"])
    oi_up_px_down = eval_oi(coin, oi_rows, px_down, None, now_ms)

    results = {
        "15m_vol_breakout": compact_hit(h15) if h15 else None,
        "1h_move": compact_hit(h1) if h1 else None,
        "oi_1h": compact_hit(hoi) if hoi else None,
        "negatives": {
            "15m_below_level": no_break is None,
            "15m_volume_short": no_vol is None,
            "oi_flat": no_oi is None,
            "oi_up_price_down": oi_up_px_down is None,
        },
    }
    ok = bool(h15 and h1 and hoi) and all(results["negatives"].values())
    return ok, results
