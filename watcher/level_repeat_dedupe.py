"""Pure helpers for pre-webhook level-cycle deduplication.

The module never mutates its inputs.  Callers own persistence and delivery;
these helpers only answer emit questions and build updated fingerprint dicts.
"""

from __future__ import annotations

import copy
import json
from typing import Any, Iterable, Mapping

ZONE_KINDS = frozenset({"short_rejection", "long_reclaim", "pullback"})
CROSS_KINDS = frozenset({"breakout", "breakdown"})

_EXCEPTIONAL_SUFFIXES = (":partial_fill", ":closed", ":beyond_sl", ":unknown")

_RECORD_DEFAULTS = {
    "version": None,
    "enter_emitted": False,
    "confirm_bar": None,
    "confirm_emitted": False,
    "emitted_at": None,
    "rearmed": False,
    "rearm_bar": None,
    "absent": False,
    "absent_since": None,
    "observed_outside_bar": None,
}


# ---------------------------------------------------------------------------
# Small normalization helpers
# ---------------------------------------------------------------------------


def _as_dict(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


def _level_payload(value: Any) -> dict:
    """Return the effective level fields, preferring a nested ``level_hit``."""
    value = _as_dict(value)
    inner = value.get("level_hit")
    if isinstance(inner, dict):
        merged = copy.deepcopy(inner)
        for key, val in value.items():
            merged.setdefault(key, val)
        return merged
    return value


def _norm_symbol(value: Any) -> str:
    return "" if value is None else str(value).strip().upper()


def _norm_side(value: Any) -> str:
    return "" if value is None else str(value).strip().upper()


def _norm_kind(value: Any) -> str:
    return "" if value is None else str(value).strip().lower()


def _coerce_ts(value: Any) -> int | float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return value
    try:
        return int(str(value))
    except (TypeError, ValueError):
        return None


def _bar_time(value: Any) -> int | None:
    if isinstance(value, dict):
        value = value.get("open_time")
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _normalize_zone(zone: Any) -> tuple[float | None, float | None]:
    if isinstance(zone, dict):
        zone = [zone.get("lo", zone.get("low")), zone.get("hi", zone.get("high"))]
    if not isinstance(zone, (list, tuple)) or len(zone) < 2:
        return None, None
    try:
        lo = float(zone[0])
        hi = float(zone[1])
    except (TypeError, ValueError):
        return None, None
    if lo > hi:
        lo, hi = hi, lo
    return lo, hi


def _zone_of(level_or_item: Any) -> tuple[float | None, float | None]:
    return _normalize_zone(_level_payload(level_or_item).get("zone"))


def _active_level_for(active_levels: Any, level_id: Any):
    """Find the matching active level payload by id, without mutating it."""
    if active_levels is None or level_id is None:
        return None
    if isinstance(active_levels, dict):
        if "id" in active_levels or "level_hit" in active_levels:
            if item_level_id(active_levels) == str(level_id):
                return _level_payload(active_levels)
            return None
        for key in (str(level_id), level_id):
            if key in active_levels:
                return _level_payload(active_levels[key])
        return None
    if isinstance(active_levels, (str, bytes)):
        return None
    try:
        iterator = iter(active_levels)
    except TypeError:
        return None
    for entry in iterator:
        if isinstance(entry, dict) and item_level_id(entry) == str(level_id):
            return _level_payload(entry)
    return None


def _completed_level(level: Any, active_levels: Any = None) -> dict:
    """Fill only missing identity fields from a matching active level."""
    payload = copy.deepcopy(_level_payload(level))
    active = _active_level_for(active_levels, item_level_id(level))
    if active is None:
        return payload
    for name in ("id", "symbol", "side", "kind", "zone"):
        if name == "zone":
            lo, hi = _normalize_zone(payload.get("zone"))
            missing = lo is None or hi is None
        else:
            current = payload.get(name)
            missing = current is None or (
                isinstance(current, str) and not current.strip()
            )
        if missing and active.get(name) is not None:
            payload[name] = copy.deepcopy(active.get(name))
    return payload


def _identity_fields(level_or_item: Any) -> dict:
    """Small persistable identity snapshot used by no-hit observation."""
    payload = _level_payload(level_or_item)
    fields: dict = {}
    symbol = _norm_symbol(payload.get("symbol"))
    side = _norm_side(payload.get("side"))
    kind = _norm_kind(payload.get("kind"))
    lo, hi = _normalize_zone(payload.get("zone"))
    if symbol:
        fields["symbol"] = symbol
    if side:
        fields["side"] = side
    if kind:
        fields["kind"] = kind
    if lo is not None and hi is not None:
        fields["zone"] = [lo, hi]
    return fields


# ---------------------------------------------------------------------------
# Item interpretation
# ---------------------------------------------------------------------------


def level_version(level: dict, active_levels: Any = None) -> str:
    """Stable fingerprint of id/symbol/side/kind/normalized zone."""
    payload = _completed_level(level, active_levels)
    lo, hi = _normalize_zone(payload.get("zone"))
    parts = [
        "" if payload.get("id") is None else str(payload.get("id")),
        _norm_symbol(payload.get("symbol")),
        _norm_side(payload.get("side")),
        _norm_kind(payload.get("kind")),
        lo,
        hi,
    ]
    return json.dumps(parts, separators=(",", ":"), sort_keys=True)


def item_event(item: dict) -> str:
    """Best-effort event name for a wake item."""
    for source in (_as_dict(item), _level_payload(item)):
        event = source.get("event")
        if isinstance(event, str) and event.strip():
            return event.strip().lower()
    if item_confirm_bar(item) is not None:
        return "confirm"
    return "enter"


def item_confirm_bar(item: dict):
    """Return the 15m confirm open_time from any accepted location."""
    item = _as_dict(item)
    sources = (item, _level_payload(item))
    for source in sources:
        for name in ("confirm_bar", "confirm_candle"):
            if source.get(name) is not None:
                return _bar_time(source.get(name))
    return None


def item_level_id(item: dict) -> str | None:
    """Return a level id from the level payload or a level_hit:<id> key."""
    item = _as_dict(item)
    payload = _level_payload(item)
    level_id = payload.get("id")
    if level_id is not None and str(level_id) != "":
        return str(level_id)
    for source in (item, payload):
        for name in ("key", "reason"):
            text = source.get(name)
            if isinstance(text, str) and text.startswith("level_hit:"):
                candidate = text.split(":", 1)[1]
                if candidate:
                    return candidate
    return None


def _text_fields(item: dict) -> list[str]:
    item = _as_dict(item)
    payload = _level_payload(item)
    texts: list[str] = []
    for source in (item, payload):
        for name in ("key", "reason"):
            value = source.get(name)
            if isinstance(value, str):
                texts.append(value)
    return texts


def is_exceptional(item: dict) -> bool:
    """Risk/fill/watchlist events that this soft-level filter must never drop."""
    item = _as_dict(item)
    payload = _level_payload(item)
    if bool(item.get("exceptional")) or bool(payload.get("exceptional")):
        return True

    for text in _text_fields(item):
        low = text.strip().lower()
        if low.startswith("watchlist_"):
            return True
        if low.startswith("order_gone:"):
            return True
        if "pos:" in low and low.endswith(_EXCEPTIONAL_SUFFIXES):
            return True
        # Unknown-position tokens are never a soft level repeat.
        if ":unknown" in low or "unknown_pos" in low or "position_unknown" in low:
            return True
    return False


def is_zone_level_item(item: dict) -> bool:
    """True only for level items of a zone kind; cross kinds are excluded."""
    item = _as_dict(item)
    payload = _level_payload(item)
    kind = _norm_kind(payload.get("kind") or item.get("kind"))
    return kind in ZONE_KINDS


# ---------------------------------------------------------------------------
# Bars / direction
# ---------------------------------------------------------------------------


def _norm_direction(direction: Any) -> str:
    value = "" if direction is None else str(direction).strip().lower()
    if value in ("below", "short", "down"):
        return "below"
    if value in ("above", "long", "up"):
        return "above"
    return "either"


def bar_fully_outside(bar, zone, direction: str) -> bool:
    """A bar is fully outside only when its whole high/low range clears the zone."""
    lo, hi = _normalize_zone(zone)
    if lo is None or hi is None or not isinstance(bar, dict):
        return False
    try:
        high = float(bar.get("high"))
        low = float(bar.get("low"))
    except (TypeError, ValueError):
        return False
    direction = _norm_direction(direction)
    below = high < lo
    above = low > hi
    if direction == "below":
        return below
    if direction == "above":
        return above
    return below or above


def confirm_direction(level_or_item) -> str:
    """Return ``below``, ``above``, or ``either`` for a level/item."""
    payload = _level_payload(level_or_item)
    kind = _norm_kind(payload.get("kind"))
    if kind == "short_rejection":
        return "below"
    if kind in ("long_reclaim", "pullback"):
        return "above"
    side = _norm_side(payload.get("side"))
    if side == "SHORT":
        return "below"
    if side == "LONG":
        return "above"
    return "either"


# ---------------------------------------------------------------------------
# Fingerprint primitives
# ---------------------------------------------------------------------------


def _versions_equal(stored: Any, current: Any) -> bool:
    """Accept both the string form and the documented list form."""
    if stored == current:
        return True
    if isinstance(stored, (list, tuple)):
        try:
            return list(stored) == json.loads(current)
        except (TypeError, ValueError, json.JSONDecodeError):
            return False
    return False


def _empty_record(version: Any = None) -> dict:
    record = copy.deepcopy(_RECORD_DEFAULTS)
    record["version"] = version
    return record


def _usable_record(raw: Any) -> dict | None:
    """A record without a version is treated as missing/corrupt."""
    if not isinstance(raw, dict) or raw.get("version") is None:
        return None
    return copy.deepcopy(raw)


def _ensure_shape(record: dict, version: Any = None) -> dict:
    out = _empty_record(version if version is not None else record.get("version"))
    out.update(record)
    if version is not None:
        out["version"] = version
    return out


def _reset_cycle(record: dict, version: Any, rearm_bar: int | None) -> dict:
    out = _empty_record(version)
    # Keep the original history timestamp; only the cycle counters are consumed.
    out["emitted_at"] = record.get("emitted_at")
    out["rearmed"] = True
    out["rearm_bar"] = rearm_bar
    out["absent"] = False
    out["absent_since"] = None
    # Identity stays useful for the next no-hit observation; the observed bar
    # itself is consumed by this re-arm.  Do not carry stale identity across a
    # version change.
    if _versions_equal(record.get("version"), version):
        for name in ("symbol", "side", "kind", "zone"):
            if record.get(name) is not None:
                out[name] = copy.deepcopy(record[name])
    return out


def prune_fingerprints(fingerprints, now_ts, ttl: int = 86400) -> dict:
    """Deep-copy fingerprints, dropping records idle longer than ``ttl``."""
    source = fingerprints if isinstance(fingerprints, dict) else {}
    out: dict = {}
    for level_id, raw in source.items():
        if not isinstance(raw, dict):
            continue
        stamps = [
            _coerce_ts(raw.get("emitted_at")),
            _coerce_ts(raw.get("absent_since")),
        ]
        stamps = [stamp for stamp in stamps if stamp is not None]
        if stamps and (now_ts - max(stamps)) > ttl:
            continue
        out[level_id] = copy.deepcopy(raw)
    return out


def _ids_from_levels(active_levels: Any) -> set[str]:
    if active_levels is None:
        return set()
    if isinstance(active_levels, dict):
        # Accept either a single level dict or an id -> level mapping.
        if "id" in active_levels or "level_hit" in active_levels:
            level_id = item_level_id(active_levels)
            return {level_id} if level_id else set()
        return {str(key) for key in active_levels}
    if isinstance(active_levels, (str, bytes)):
        return {str(active_levels)}
    ids: set[str] = set()
    try:
        iterator = iter(active_levels)
    except TypeError:
        return ids
    for entry in iterator:
        if isinstance(entry, dict):
            level_id = item_level_id(entry)
        else:
            level_id = None if entry is None else str(entry)
        if level_id:
            ids.add(level_id)
    return ids


def track_absence(
    fingerprints,
    active_ids: set,
    levels_read_ok: bool,
    now_ts,
) -> dict:
    """Mark missing ids absent (only on a good read) and re-arm readded ids."""
    source = fingerprints if isinstance(fingerprints, dict) else {}
    out = copy.deepcopy(source)
    if not levels_read_ok or active_ids is None:
        return out

    active = _ids_from_levels(active_ids)
    for level_id, raw in list(out.items()):
        if not isinstance(raw, dict):
            continue
        record = copy.deepcopy(raw)
        if level_id not in active:
            record["absent"] = True
            if record.get("absent_since") is None:
                record["absent_since"] = now_ts
            out[level_id] = record
        else:
            if record.get("absent"):
                out[level_id] = _reset_cycle(
                    record, record.get("version"), None
                )
    return out


# ---------------------------------------------------------------------------
# Re-arm evaluation
# ---------------------------------------------------------------------------


def _pick_bar(value: Any):
    if isinstance(value, dict):
        if "open_time" in value:
            return value
        bars = [bar for bar in value.values() if isinstance(bar, dict)]
        if bars:
            usable = [bar for bar in bars if _bar_time(bar) is not None]
            if usable:
                return max(usable, key=lambda bar: _bar_time(bar))
        return None
    if isinstance(value, (list, tuple)):
        bars = [bar for bar in value if isinstance(bar, dict)]
        usable = [bar for bar in bars if _bar_time(bar) is not None]
        if usable:
            return max(usable, key=lambda bar: _bar_time(bar))
    return None


def _bar_for_symbol(last_closed_15m: Any, symbol: Any):
    """Look up one closed bar by symbol, rejecting a mismatched symbol field."""
    expected = _norm_symbol(symbol)
    if isinstance(last_closed_15m, dict) and "open_time" in last_closed_15m:
        bar = last_closed_15m
        actual = _norm_symbol(bar.get("symbol"))
        if expected and actual and actual != expected:
            return None
        return bar
    if not isinstance(last_closed_15m, dict) or not expected:
        return None
    raw_symbol = str(symbol)
    candidates = [raw_symbol, raw_symbol.upper(), raw_symbol.lower()]
    for candidate in candidates:
        if candidate in last_closed_15m:
            bar = _pick_bar(last_closed_15m[candidate])
            if bar is not None:
                actual = _norm_symbol(bar.get("symbol"))
                if actual and actual != expected:
                    continue
                return bar
    return None


def _last_closed_bar(item: dict, last_closed_15m: Any):
    payload = _level_payload(item)
    return _bar_for_symbol(last_closed_15m, payload.get("symbol"))


def observe_outside_bars(
    fingerprints,
    last_closed_15m,
    active_levels,
    now_ts,
    levels_read_ok=True,
) -> dict:
    """Persist a qualifying later outside bar without consuming the cycle."""
    source = fingerprints if isinstance(fingerprints, dict) else {}
    out = copy.deepcopy(source)
    read_ok = bool(levels_read_ok) and active_levels is not None

    for level_id, raw in list(out.items()):
        record = _usable_record(raw)
        if record is None or not bool(record.get("confirm_emitted")):
            continue
        confirm_bar = _coerce_ts(record.get("confirm_bar"))
        if confirm_bar is None:
            continue

        base = {"id": record.get("id") or level_id}
        for name in ("symbol", "side", "kind", "zone"):
            if record.get(name) is not None:
                base[name] = copy.deepcopy(record[name])
        level = _completed_level(base, active_levels if read_ok else None)
        symbol = _norm_symbol(level.get("symbol"))
        if not symbol:
            continue
        if not _norm_side(level.get("side")) and not _norm_kind(level.get("kind")):
            continue

        bar = _bar_for_symbol(last_closed_15m, symbol)
        if bar is None:
            continue
        bar_time = _bar_time(bar)
        if bar_time is None or bar_time == confirm_bar:
            continue
        rearm_bar = _coerce_ts(record.get("rearm_bar"))
        if bar_time == rearm_bar or bar_time <= confirm_bar:
            continue
        if not bar_fully_outside(bar, _zone_of(level), confirm_direction(level)):
            continue

        existing = _bar_time(record.get("observed_outside_bar"))
        if existing is not None and existing >= bar_time:
            continue
        record["observed_outside_bar"] = bar_time
        out[level_id] = record
    return out


def evaluate_rearm(
    fingerprints,
    item,
    last_closed_15m,
    active_levels,
    now_ts,
    levels_read_ok=True,
) -> dict:
    """Apply version/readd/fully-outside-bar re-arms for this item."""
    source = fingerprints if isinstance(fingerprints, dict) else {}
    out = copy.deepcopy(source)
    level_id = item_level_id(item)
    if not level_id:
        return out

    record = _usable_record(out.get(level_id))
    if record is None:
        return out

    version = level_version(item, active_levels)

    # An absent record is only revived by a successful, known levels read.
    if record.get("absent"):
        if not levels_read_ok or active_levels is None:
            return out
        if level_id in _ids_from_levels(active_levels):
            out[level_id] = _reset_cycle(record, version, None)
        return out

    if not _versions_equal(record.get("version"), version):
        out[level_id] = _reset_cycle(record, version, None)
        return out

    if item_event(item) != "enter" or not record.get("confirm_emitted"):
        return out

    confirm_bar = _coerce_ts(record.get("confirm_bar"))
    if confirm_bar is None:
        return out
    rearm_bar = _coerce_ts(record.get("rearm_bar"))

    # A bar observed on an earlier no-hit cycle remains valid even when the
    # current latest bar has moved back into the zone.
    observed_bar = _bar_time(record.get("observed_outside_bar"))
    if (
        observed_bar is not None
        and observed_bar != confirm_bar
        and observed_bar != rearm_bar
        and observed_bar > confirm_bar
    ):
        out[level_id] = _reset_cycle(record, version, observed_bar)
        return out

    resolved = _completed_level(item, active_levels)
    bar = _last_closed_bar(resolved, last_closed_15m)
    if bar is None:
        return out
    bar_time = _bar_time(bar)
    if bar_time is None:
        return out
    if bar_time == confirm_bar or bar_time == rearm_bar:
        return out
    if bar_time <= confirm_bar:
        return out
    if not bar_fully_outside(bar, _zone_of(resolved), confirm_direction(resolved)):
        return out

    out[level_id] = _reset_cycle(record, version, bar_time)
    return out


# ---------------------------------------------------------------------------
# Emit filtering
# ---------------------------------------------------------------------------


def _queue_keys(item: dict) -> set[str]:
    item = _as_dict(item)
    payload = _level_payload(item)
    keys: set[str] = set()
    for source in (item, payload):
        for name in ("key", "reason"):
            value = source.get(name)
            if isinstance(value, str):
                keys.add(value)
    reason = None
    for source in (item, payload):
        if isinstance(source.get("reason"), str):
            reason = source["reason"]
            break
    if reason is not None:
        keys.add(wake_guard_key(reason, item_event(item), item_confirm_bar(item)))
    return keys


def should_allow_emit(
    item,
    fingerprints,
    *,
    now_ts,
    last_closed_15m,
    active_levels,
    already_queued_keys,
    levels_read_ok=True,
) -> tuple[bool, str]:
    """Return ``(allow, short_reason)`` for one wake item."""
    item = _as_dict(item)
    fingerprints = prune_fingerprints(fingerprints, now_ts)
    queued = set(already_queued_keys or ())

    if is_exceptional(item):
        return True, "exceptional"
    if _queue_keys(item) & queued:
        return True, "already_queued"
    if not is_zone_level_item(item):
        return True, "not_zone_level"

    level_id = item_level_id(item)
    if not level_id:
        return True, "missing_level_id"

    fingerprints = evaluate_rearm(
        fingerprints,
        item,
        last_closed_15m,
        active_levels,
        now_ts,
        levels_read_ok,
    )
    record = _usable_record(fingerprints.get(level_id))
    if record is None:
        record = _empty_record(level_version(item, active_levels))

    event = item_event(item)
    if event == "enter":
        if bool(record.get("enter_emitted")):
            return False, "repeat_enter_same_version"
        return True, "first_enter"

    if event == "confirm":
        confirm_bar = item_confirm_bar(item)
        if confirm_bar is None:
            return False, "confirm_missing_bar"
        if not bool(record.get("enter_emitted")):
            return False, "confirm_without_enter"
        previous_bar = _coerce_ts(record.get("confirm_bar"))
        if bool(record.get("confirm_emitted")):
            if previous_bar == confirm_bar:
                return False, "same_confirm_bar"
            return False, "confirm_after_confirm"
        if previous_bar is not None and previous_bar == confirm_bar:
            return False, "same_confirm_bar"
        return True, "first_confirm"

    return True, "non_enter_confirm_event"


def filter_items(
    items,
    fingerprints,
    *,
    now_ts,
    last_closed_15m,
    active_levels,
    already_queued_keys,
    levels_read_ok,
) -> tuple[list, list, dict]:
    """Split a batch into kept/suppressed and return absence-tracked state."""
    source = fingerprints if isinstance(fingerprints, dict) else {}
    if levels_read_ok and active_levels is not None:
        state = track_absence(source, active_levels, True, now_ts)
    else:
        # A failed/unknown read must not mark ids absent.
        state = copy.deepcopy(source)

    kept: list = []
    suppressed: list = []
    # Decisions within one batch should not double-queue the same cycle.  This
    # local copy is only for filtering; returned state remains unstamped by
    # emits, exactly as the persistence contract requires.
    decision_state = copy.deepcopy(state)
    for item in items or []:
        allow, reason = should_allow_emit(
            item,
            decision_state,
            now_ts=now_ts,
            last_closed_15m=last_closed_15m,
            active_levels=active_levels,
            already_queued_keys=already_queued_keys,
            levels_read_ok=levels_read_ok,
        )
        if allow:
            kept.append(item)
            if (
                reason != "already_queued"
                and not is_exceptional(item)
                and is_zone_level_item(item)
            ):
                decision_state = stamp_on_delivery(
                    decision_state,
                    item,
                    now_ts,
                    {"http_ok": True},
                    active_levels=active_levels,
                )
        else:
            suppressed.append(item)
    return kept, suppressed, state


# ---------------------------------------------------------------------------
# Delivery / stamping
# ---------------------------------------------------------------------------


def delivery_is_successful_stampable(delivery: dict) -> bool:
    """True only for a real, non-dry, non-skipped, successful POST."""
    if not isinstance(delivery, dict):
        return False
    if not bool(delivery.get("http_ok")):
        return False
    if bool(delivery.get("dry_run")):
        return False
    if bool(delivery.get("failed")):
        return False
    if bool(delivery.get("dedup_skipped")):
        return False
    return True


def stamp_on_delivery(fingerprints, item, now_ts, delivery, active_levels=None) -> dict:
    """Return a copy stamped only after a genuinely successful delivery."""
    source = fingerprints if isinstance(fingerprints, dict) else {}
    out = copy.deepcopy(source)
    if not delivery_is_successful_stampable(delivery):
        return out
    if not is_zone_level_item(item) or is_exceptional(item):
        return out

    level_id = item_level_id(item)
    if not level_id:
        return out

    version = level_version(item, active_levels)
    completed = _completed_level(item, active_levels)
    identity = _identity_fields(completed)
    record = _usable_record(out.get(level_id))
    if record is None or not _versions_equal(record.get("version"), version):
        # Version changes start a fresh cycle rather than carrying old counters.
        record = _empty_record(version)
    else:
        record = _ensure_shape(record, version)

    event = item_event(item)
    if event == "enter":
        record["enter_emitted"] = True
        record["version"] = version
        record["emitted_at"] = now_ts
        record["rearmed"] = False
        # A delivered enter starts/consumes a cycle: the old confirmation
        # belongs to the previous cycle and must not block the new one.
        record["confirm_emitted"] = False
        record["confirm_bar"] = None
        record["absent"] = False
        record["absent_since"] = None
        record["observed_outside_bar"] = None
        record.update(identity)
    elif event == "confirm":
        confirm_bar = item_confirm_bar(item)
        if confirm_bar is None:
            return out
        record["confirm_emitted"] = True
        record["confirm_bar"] = confirm_bar
        record["version"] = version
        record["emitted_at"] = now_ts
        record["absent"] = False
        record["absent_since"] = None
        record.update(identity)
    else:
        return out

    out[level_id] = record
    return out


# ---------------------------------------------------------------------------
# Delivery guard key
# ---------------------------------------------------------------------------


def wake_guard_key(reason: str, event: str | None, confirm_bar) -> str:
    """Distinct key per reason + event + confirm bar (enter never collides)."""
    reason_text = "" if reason is None else str(reason)
    event_text = "none" if event is None else str(event).strip().lower()
    bar_time = _bar_time(confirm_bar)
    bar_text = "none" if bar_time is None else str(bar_time)
    return f"{reason_text}|{event_text}|{bar_text}"
