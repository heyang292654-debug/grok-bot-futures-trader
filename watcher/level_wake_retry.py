"""Pure, bounded retry bookkeeping for zone-level enter/confirm wake items.

The module never mutates its inputs, never performs I/O, and never posts a
webhook.  A caller performs HTTP, classifies each attempt with
:func:`classify_attempt`, passes the real HTTP-200 identity set to
:func:`apply_attempt_result`, and persists the returned queue itself.

Identity is ``"{level_id}|{event}|{confirm_bar_or_none}|{version}"``.
The first enqueue snapshots the wake item and version; later failed attempts
only bump counters and backoff and keep that snapshot.

``versions`` for :func:`apply_attempt_result` is the documented per-level map
``{level_id: version_string}``.  The map is only a fallback: a version already
snapshotted on the item (or on an existing queue record) wins, so a desk-file
change cannot relabel an old enter/confirm as a new version.
"""

from __future__ import annotations

import copy
import re
from collections.abc import Mapping
from typing import Any

__all__ = [
    "MAX_ATTEMPTS",
    "MAX_AGE_SEC",
    "MAX_QUEUE_SIZE",
    "BACKOFF_FAILED_SEC",
    "BACKOFF_AMBIGUOUS_SEC",
    "HOLD_NOT_ATTEMPTED_SEC",
    "ZONE_KINDS",
    "is_retryable_item",
    "retry_identity",
    "classify_attempt",
    "apply_attempt_result",
    "prune_obsolete",
    "due_items",
]

MAX_ATTEMPTS = 4  # total POST attempts including the first failed one
MAX_AGE_SEC = 3600
MAX_QUEUE_SIZE = 32
BACKOFF_FAILED_SEC = (120, 480, 1200, 1800)
BACKOFF_AMBIGUOUS_SEC = (180, 600, 1800, 1800)
HOLD_NOT_ATTEMPTED_SEC = 120

ZONE_KINDS = frozenset({"short_rejection", "long_reclaim", "pullback"})

_ENTER = "enter"
_CONFIRM = "confirm"

# Tokens that mean "never retry this item", even if it mentions a level id.
_EXCEPTIONAL_RE = re.compile(
    r"(?:^|[^a-z0-9])(?:"
    r"partial_fill|fill|filled|risk|watchlist|order_gone|"
    r"unknown(?:[_ -]?(?:position|pos))?|position_unknown|pos_unknown|"
    r"beyond_sl|closed"
    r")(?:[^a-z0-9]|$)"
)

_NOT_ATTEMPTED_RE = re.compile(
    r"(?:not[_ -]?configured|dry[_ -]?run|dedup[_ -]?skipped)"
)

_ITEM_MARKERS = frozenset(
    {
        "event",
        "wake_event",
        "event_type",
        "kind",
        "level_kind",
        "level_id",
        "levelId",
        "level_hit",
        "level",
        "bar",
        "confirm_bar",
        "confirm_candle",
    }
)


# ---------------------------------------------------------------------------
# Read-only item normalization
# ---------------------------------------------------------------------------


def _as_mapping(value: Any) -> Mapping:
    return value if isinstance(value, Mapping) else {}


def _nested_sources(item: Any) -> list[Mapping]:
    item = _as_mapping(item)
    found: list[Mapping] = []
    for name in ("level_hit", "level", "zone_level"):
        inner = item.get(name)
        if isinstance(inner, Mapping):
            found.append(inner)
    return found


def _sources(item: Any) -> list[Mapping]:
    item = _as_mapping(item)
    return [item, *_nested_sources(item)]


def _first_text(item: Any, names: tuple[str, ...]) -> str | None:
    for source in _sources(item):
        for name in names:
            value = source.get(name)
            if value is not None and not isinstance(value, (Mapping, list, tuple)):
                text = str(value).strip()
                if text:
                    return text
    return None


def _norm_kind(item: Any) -> str:
    value = _first_text(item, ("kind", "level_kind", "setup"))
    if value is None:
        for source in _sources(item):
            value2 = source.get("type")
            if isinstance(value2, str) and value2.strip():
                value = value2.strip()
                break
    return "" if value is None else value.strip().lower()


def _norm_event_name(raw: Any) -> str | None:
    text = "" if raw is None else str(raw).strip().lower()
    if not text:
        return None
    if text in (_ENTER, _CONFIRM):
        return text
    parts = [part for part in re.split(r"[^a-z0-9]+", text) if part]
    if _CONFIRM in parts:
        return _CONFIRM
    if _ENTER in parts:
        return _ENTER
    return None


def _explicit_event(item: Any) -> tuple[bool, str | None]:
    """Return (event field was present, normalized event or None)."""
    for source in _sources(item):
        for name in ("event", "wake_event", "event_type"):
            value = source.get(name)
            if isinstance(value, str) and value.strip():
                return True, _norm_event_name(value)
    return False, None


def _extract_level_id(item: Any) -> str | None:
    item = _as_mapping(item)
    sources = _sources(item)
    nested = _nested_sources(item)

    # Explicit level-id fields take priority over a generic top-level id.
    for source in sources:
        for name in ("level_id", "levelId", "levelID", "level-id"):
            value = source.get(name)
            if value is not None and not isinstance(value, bool):
                text = str(value).strip()
                if text:
                    return text

    # A scalar ``level`` / ``level_hit`` value can itself be the id.
    for name in ("level", "level_hit"):
        scalar_level = item.get(name)
        if scalar_level is not None and not isinstance(
            scalar_level, (Mapping, list, tuple, bool)
        ):
            text = str(scalar_level).strip()
            if text:
                return text

    # Prefer nested level ids over the wake item's generic ``id``.
    for source in nested:
        value = source.get("id")
        if value is not None and not isinstance(value, bool):
            text = str(value).strip()
            if text:
                return text
    value = item.get("id")
    if value is not None and not isinstance(value, bool):
        text = str(value).strip()
        if text:
            return text

    for source in sources:
        for name in ("key", "reason"):
            text = source.get(name)
            if isinstance(text, str):
                match = re.search(r"(?:^|[:\s])level_hit:([^\s:]+)", text)
                if match:
                    return match.group(1)
    return None


def _bar_time(value: Any) -> int | None:
    if isinstance(value, Mapping):
        value = value.get("open_time")
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def _explicit_confirm_bar(item: Any) -> int | None:
    for source in _sources(item):
        for name in ("confirm_bar", "confirm_candle", "confirm_time"):
            if source.get(name) is not None:
                bar = _bar_time(source.get(name))
                if bar is not None:
                    return bar
    return None


def _extract_confirm_bar(item: Any, event: str | None) -> int | None:
    explicit = _explicit_confirm_bar(item)
    if explicit is not None:
        return explicit
    if event != _CONFIRM:
        return None
    # A confirm event may use the ordinary bar field for its confirm bar.
    for source in _sources(item):
        for name in ("bar", "bar_time", "candle"):
            if source.get(name) is not None:
                bar = _bar_time(source.get(name))
                if bar is not None:
                    return bar
    return None


def _extract_event(item: Any) -> str | None:
    present, event = _explicit_event(item)
    if present:
        return event
    if _explicit_confirm_bar(item) is not None:
        return _CONFIRM
    if _norm_kind(item) in ZONE_KINDS:
        return _ENTER
    return None


def _is_exceptional(item: Any) -> bool:
    item = _as_mapping(item)
    if not item:
        return False

    for source in _sources(item):
        if bool(source.get("exceptional")):
            return True
        for name in (
            "fill",
            "fills",
            "partial_fill",
            "risk",
            "watchlist",
            "order_gone",
            "unknown_position",
            "position_unknown",
        ):
            if name in source and bool(source.get(name)):
                return True

    texts: list[str] = []
    for source in _sources(item):
        for name in (
            "event",
            "wake_event",
            "event_type",
            "kind",
            "level_kind",
            "type",
            "reason",
            "key",
            "status",
            "action",
            "message",
            "text",
        ):
            value = source.get(name)
            if isinstance(value, str) and value.strip():
                texts.append(value.strip().lower())
    return any(_EXCEPTIONAL_RE.search(text) for text in texts)


def is_retryable_item(item: Any) -> bool:
    """True only for a zone-level enter/confirm item with a level id."""
    item = _as_mapping(item)
    if not item or _is_exceptional(item):
        return False

    level_id = _extract_level_id(item)
    if not level_id:
        return False

    event = _extract_event(item)
    if event not in (_ENTER, _CONFIRM):
        return False

    if event == _CONFIRM and _extract_confirm_bar(item, event) is None:
        return False

    present, _ = _explicit_event(item)
    kind = _norm_kind(item)
    # Zone kinds may omit the event field (legacy enter items); an explicit
    # enter/confirm is also accepted when the level id is present.
    return kind in ZONE_KINDS or present


def retry_identity(item: Any, version: str) -> str | None:
    """Stable identity for a retryable item, or None if it is out of scope."""
    if not is_retryable_item(item) or version is None:
        return None
    level_id = _extract_level_id(item)
    event = _extract_event(item)
    if level_id is None or event not in (_ENTER, _CONFIRM):
        return None
    bar = _extract_confirm_bar(item, event) if event == _CONFIRM else None
    bar_text = "none" if bar is None else str(bar)
    return f"{level_id}|{event}|{bar_text}|{str(version)}"


# ---------------------------------------------------------------------------
# Attempt classification
# ---------------------------------------------------------------------------


def _field(result: Any, name: str, default: Any = None) -> Any:
    if isinstance(result, Mapping):
        return result.get(name, default)
    return getattr(result, name, default)


def _any_flag(result: Any, names: tuple[str, ...]) -> bool:
    return any(bool(_field(result, name, False)) for name in names)


def _http_status(result: Any) -> int | None:
    if result is None:
        return None
    for name in ("http_status", "status_code"):
        value = _field(result, name)
        if isinstance(value, int) and not isinstance(value, bool):
            return value
    # ``status`` is a common alias, but only an actual integer counts.
    value = _field(result, "status")
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


def _result_error(result: Any) -> Any:
    for name in ("error", "error_type", "exception", "type", "reason", "message"):
        value = _field(result, name)
        if value not in (None, ""):
            return value
    return None


def classify_attempt(result: Any) -> str:
    """Classify one HTTP attempt result.

    ``delivered`` means a real HTTP 200.  A timeout or any status-less
    transport error is ``ambiguous``: delivery may still have happened.
    """
    if result is None:
        return "not_attempted"

    if _any_flag(
        result,
        (
            "dry_run",
            "dry-run",
            "dryRun",
            "dedup_skipped",
            "dedup-skipped",
            "dedupSkipped",
            "not_configured",
            "not-configured",
            "notConfigured",
        ),
    ):
        return "not_attempted"

    status = _http_status(result)
    if status == 200:
        return "delivered"
    if status is not None:
        return "failed"

    if isinstance(result, Mapping) and not result:
        return "not_attempted"

    # Some callers report a skip condition as text rather than a flag.  Only
    # consult text when there is no integer HTTP status to classify.
    if isinstance(result, str):
        if _NOT_ATTEMPTED_RE.search(result.strip().lower()):
            return "not_attempted"
    for name in (
        "error",
        "error_type",
        "exception",
        "type",
        "reason",
        "message",
        "detail",
        "status",
    ):
        value = _field(result, name)
        if isinstance(value, str) and _NOT_ATTEMPTED_RE.search(value.lower()):
            return "not_attempted"

    # No status: an exception/timeout or any other transport error is
    # ambiguous.  Timeouts are explicitly not proof of non-delivery.
    return "ambiguous"


# ---------------------------------------------------------------------------
# Queue helpers
# ---------------------------------------------------------------------------


def _copy_queue(queue: Any) -> dict:
    if not isinstance(queue, Mapping):
        return {}
    return copy.deepcopy(dict(queue))


def _coerce_ts(value: Any) -> int | float | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        return value
    try:
        return float(str(value).strip())
    except (TypeError, ValueError):
        return None


def _attempts(record: Any) -> int:
    if not isinstance(record, Mapping):
        return 0
    value = record.get("attempts", 0)
    if isinstance(value, bool):
        return 0
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return 0


def _first_failed_at(record: Any) -> int | float | None:
    if not isinstance(record, Mapping):
        return None
    return _coerce_ts(record.get("first_failed_at"))


def _too_old(record: Any, now_ts: int | float) -> bool:
    first = _first_failed_at(record)
    if first is None:
        return False
    return now_ts - first > MAX_AGE_SEC


def _identity_parts(identity: Any) -> tuple[str | None, str | None, str | None]:
    if not isinstance(identity, str):
        return None, None, None
    pieces = identity.split("|", 3)
    if len(pieces) < 3:
        return None, None, None
    level_id = pieces[0] or None
    event = pieces[1] or None
    bar = pieces[2]
    return level_id, event, bar


def _identity_fields(
    identity: Any,
) -> tuple[str | None, str | None, str | None, str | None]:
    """Return (level_id, event, bar, version) from an identity string."""
    if not isinstance(identity, str):
        return None, None, None, None
    pieces = identity.split("|", 3)
    if len(pieces) < 3:
        return None, None, None, None
    level_id = pieces[0] or None
    event = pieces[1] or None
    bar = pieces[2]
    version = pieces[3] if len(pieces) > 3 else None
    return level_id, event, bar, version


def _record_level_id(identity: Any, record: Any) -> str | None:
    if isinstance(record, Mapping):
        value = record.get("level_id")
        if value is not None and not isinstance(value, bool):
            text = str(value).strip()
            if text:
                return text
    parsed, _, _ = _identity_parts(identity)
    return parsed


def _lookup_version(versions: Any, level_id: str) -> tuple[bool, Any]:
    """Return (present, value) for a level id in a versions mapping."""
    if not isinstance(versions, Mapping):
        return False, None
    for key in (level_id, str(level_id)):
        if key in versions:
            return True, versions[key]
    if str(level_id).lstrip("-").isdigit():
        numeric = int(str(level_id))
        if numeric in versions:
            return True, versions[numeric]
    return False, None


def _item_version(item: Any) -> Any:
    for source in _sources(item):
        value = source.get("version")
        if value is not None:
            return value
    return None


def _find_existing_record(
    queue: Any,
    level_id: str,
    event: str,
    confirm_bar: int | None,
) -> tuple[str, Mapping] | None:
    """Find a queued record for the same snapshot, regardless of version."""
    if not isinstance(queue, Mapping):
        return None
    bar_text = "none" if confirm_bar is None else str(confirm_bar)
    for identity, record in queue.items():
        found_level, found_event, found_bar, _ = _identity_fields(identity)
        if (
            found_level == str(level_id)
            and found_event == event
            and found_bar == bar_text
            and isinstance(record, Mapping)
        ):
            return identity, record
    return None


def _version_for(
    item: Any,
    level_id: str,
    versions: Any,
    *,
    event: str | None = None,
    confirm_bar: int | None = None,
    queue: Any = None,
) -> str | None:
    """Version to use, preferring the item snapshot then a queued record.

    The current-active ``versions`` map is only a fallback for a bare item that
    has never been snapshotted.  This keeps an old enter/confirm on its original
    version even after the desk file changes.
    """
    value = _item_version(item)
    if value is not None:
        return str(value)

    if event is not None and queue is not None:
        found = _find_existing_record(queue, level_id, event, confirm_bar)
        if found is not None:
            identity, record = found
            record_version = record.get("version")
            if record_version is None:
                record_version = _identity_fields(identity)[3]
            if record_version is not None:
                return str(record_version)

    present, value = _lookup_version(versions, level_id)
    if not present or value is None:
        return None
    return str(value)


def _iter_attempted(attempted_items: Any):
    """Yield (item, attempt_result_or_None) pairs."""
    if attempted_items is None:
        return
    if isinstance(attempted_items, Mapping):
        if any(marker in attempted_items for marker in _ITEM_MARKERS):
            entries: list[Any] = [attempted_items]
        elif attempted_items and all(
            isinstance(value, Mapping) for value in attempted_items.values()
        ):
            entries = list(attempted_items.values())
        else:
            entries = [attempted_items]
    else:
        try:
            entries = list(attempted_items)
        except TypeError:
            entries = [attempted_items]

    for entry in entries:
        result = None
        item = entry
        if (
            isinstance(entry, (tuple, list))
            and len(entry) == 2
            and isinstance(entry[0], Mapping)
        ):
            item, result = entry
        if isinstance(item, Mapping):
            if result is None:
                for key in ("_attempt_result", "attempt_result", "result"):
                    candidate = item.get(key)
                    if isinstance(candidate, Mapping):
                        result = candidate
                        break
            yield item, result


def _attempt_error(
    item: Any, result: Any, outcome: str
) -> str:
    status = _http_status(result)
    if status is None:
        status = _http_status(item)
    if status is not None:
        return f"HTTP {status}"

    error = _result_error(result)
    if error is None:
        error = _result_error(item)
    if error is not None:
        return str(error)

    if outcome == "failed":
        return "HTTP request failed"
    if outcome == "ambiguous":
        return "transport result without HTTP status (delivery unknown)"
    return str(outcome)


def _backoffs(outcome: str) -> tuple:
    values = (
        BACKOFF_AMBIGUOUS_SEC if outcome == "ambiguous" else BACKOFF_FAILED_SEC
    )
    try:
        return tuple(values)
    except TypeError:
        return (1,)


def _next_attempt_at(outcome: str, attempts: int, now_ts: int | float):
    backoffs = _backoffs(outcome)
    index = max(0, attempts - 1)
    if backoffs:
        delay = backoffs[index] if index < len(backoffs) else backoffs[-1]
    else:
        delay = 1
    next_at = now_ts + delay
    # Never allow an immediate same-cycle retry.
    if next_at <= now_ts:
        next_at = now_ts + 1
    return next_at


def _new_record(
    identity: str,
    item: Mapping,
    version: str,
    level_id: str,
    event: str,
    confirm_bar: int | None,
    outcome: str,
    now_ts: int | float,
    attempt_result: Any,
) -> dict:
    return {
        "identity": identity,
        "item": copy.deepcopy(dict(item)),
        "version": version,
        "level_id": level_id,
        "event": event,
        "confirm_bar": confirm_bar,
        "attempts": 1,
        "first_failed_at": now_ts,
        "next_attempt_at": _next_attempt_at(outcome, 1, now_ts),
        "last_class": outcome,
        "last_error": _attempt_error(item, attempt_result, outcome),
    }


def _bump_record(
    record: Mapping,
    outcome: str,
    now_ts: int | float,
    attempt_result: Any,
) -> dict | None:
    """Return an updated record copy, or None when the bound is exhausted."""
    if _too_old(record, now_ts):
        return None

    attempts = _attempts(record) + 1
    if attempts >= MAX_ATTEMPTS:
        return None

    updated = copy.deepcopy(dict(record))
    updated["attempts"] = attempts
    if _first_failed_at(record) is None:
        updated["first_failed_at"] = now_ts
    updated["next_attempt_at"] = _next_attempt_at(outcome, attempts, now_ts)
    updated["last_class"] = outcome
    updated["last_error"] = _attempt_error(
        record.get("item", {}), attempt_result, outcome
    )
    return updated


def _enforce_capacity(out: dict, protected: Any = ()) -> None:
    """Drop the oldest records (by first failure, then identity) over capacity."""
    if len(out) <= MAX_QUEUE_SIZE:
        return
    keep = set(protected or ())

    def oldest_key(entry: tuple[str, Any]) -> tuple:
        identity, record = entry
        first = _first_failed_at(record)
        # Undated records sort last rather than pretending to be ancient.
        return (first is None, first if first is not None else 0, str(identity))

    candidates = [
        (identity, record)
        for identity, record in out.items()
        if identity not in keep
    ]
    candidates.sort(key=oldest_key)
    for identity, _record in candidates[: len(out) - MAX_QUEUE_SIZE]:
        out.pop(identity, None)


def _retire_confirmed_enters(out: dict, confirmed: set) -> None:
    """Drop queued enter retries matched by a delivered confirm in this batch."""
    if not confirmed:
        return
    for existing_id in list(out):
        level_id, event, _bar, version = _identity_fields(existing_id)
        if (
            event == _ENTER
            and level_id is not None
            and version is not None
            and (level_id, version) in confirmed
        ):
            out.pop(existing_id, None)


def apply_attempt_result(
    queue: Any,
    attempted_items: Any,
    *,
    delivered_identities: Any,
    outcome: str,
    now_ts: int | float,
    versions: Any,
) -> dict:
    """Return a new queue after one batch of attempted wake items.

    ``delivered_identities`` must contain only identities for which the caller
    observed a real HTTP 200.  Those records are consumed (except on
    ``not_attempted``, where nothing is consumed).  On a failed/ambiguous
    outcome every attempted, still-retryable identity not in that set is
    enqueued or bumped.  A 200 for one identity never consumes a sibling.
    """
    out = _copy_queue(queue)
    outcome_text = "" if outcome is None else str(outcome).strip().lower()

    if isinstance(delivered_identities, str):
        delivered = {delivered_identities}
    else:
        delivered = set(delivered_identities or ())

    if outcome_text == "not_attempted":
        # The caller skipped the POST: hold any already-queued attempt in the
        # future without consuming it, bumping it, or enqueueing a new item.
        for item, _attempt_result in _iter_attempted(attempted_items):
            if not is_retryable_item(item):
                continue
            level_id = _extract_level_id(item)
            event = _extract_event(item)
            if level_id is None or event not in (_ENTER, _CONFIRM):
                continue
            confirm_bar = (
                _extract_confirm_bar(item, event) if event == _CONFIRM else None
            )
            if event == _CONFIRM and confirm_bar is None:
                continue

            version = _version_for(
                item,
                level_id,
                versions,
                event=event,
                confirm_bar=confirm_bar,
                queue=out,
            )
            if version is None:
                continue
            identity = retry_identity(item, version)
            existing = out.get(identity) if identity is not None else None
            if not isinstance(existing, Mapping):
                continue

            updated = copy.deepcopy(dict(existing))
            hold_until = now_ts + HOLD_NOT_ATTEMPTED_SEC
            next_at = _coerce_ts(existing.get("next_attempt_at"))
            if next_at is not None and next_at > hold_until:
                hold_until = next_at
            if hold_until <= now_ts:
                hold_until = now_ts + 1
            updated["next_attempt_at"] = hold_until
            out[identity] = updated
        return out

    if outcome_text not in ("delivered", "failed", "ambiguous"):
        return out

    # A delivered confirm will retire same-version enter retries.  Consumed
    # records stay available during the failed-item pass so their snapshotted
    # version still wins over a changed current-active map.
    confirmed = set()
    for identity in delivered:
        level_id, event, _bar, version = _identity_fields(identity)
        if event == _CONFIRM and level_id is not None and version is not None:
            confirmed.add((level_id, version))

    if outcome_text not in ("failed", "ambiguous"):
        for identity in delivered:
            out.pop(identity, None)
        _retire_confirmed_enters(out, confirmed)
        return out

    for item, attempt_result in _iter_attempted(attempted_items):
        if not is_retryable_item(item):
            continue
        level_id = _extract_level_id(item)
        event = _extract_event(item)
        if level_id is None or event not in (_ENTER, _CONFIRM):
            continue
        confirm_bar = (
            _extract_confirm_bar(item, event) if event == _CONFIRM else None
        )
        if event == _CONFIRM and confirm_bar is None:
            continue

        version = _version_for(
            item,
            level_id,
            versions,
            event=event,
            confirm_bar=confirm_bar,
            queue=out,
        )
        if version is None:
            continue
        identity = retry_identity(item, version)
        if identity is None or identity in delivered:
            continue

        existing = out.get(identity)
        if isinstance(existing, Mapping):
            bumped = _bump_record(existing, outcome_text, now_ts, attempt_result)
            if bumped is None:
                out.pop(identity, None)
            else:
                out[identity] = bumped
            continue

        out[identity] = _new_record(
            identity,
            item,
            version,
            level_id,
            event,
            confirm_bar,
            outcome_text,
            now_ts,
            attempt_result,
        )

    for identity in delivered:
        out.pop(identity, None)
    _retire_confirmed_enters(out, confirmed)
    _enforce_capacity(out, delivered)
    return out


def prune_obsolete(
    queue: Any,
    *,
    current_versions: Any,
    levels_read_ok: bool,
    now_ts: int | float,
) -> dict:
    """Drop expired/exhausted records; on a good read also removed/changed ones.

    A failed or unknown read (``levels_read_ok`` false or
    ``current_versions`` None) still expires old/exhausted records but must not
    treat a level as removed or version-changed.  A successful read with an
    empty mapping legitimately drops every remaining record.
    """
    out = _copy_queue(queue)
    unknown_read = (not levels_read_ok) or current_versions is None
    if not unknown_read and not isinstance(current_versions, Mapping):
        current_versions = {}

    for identity, record in list(out.items()):
        if not isinstance(record, Mapping):
            out.pop(identity, None)
            continue

        if _too_old(record, now_ts):
            out.pop(identity, None)
            continue

        if _attempts(record) >= MAX_ATTEMPTS:
            out.pop(identity, None)
            continue

        if unknown_read:
            continue

        level_id = _record_level_id(identity, record)
        if level_id is None:
            out.pop(identity, None)
            continue

        present, current_version = _lookup_version(current_versions, level_id)
        if not present:
            out.pop(identity, None)
            continue

        stored_version = record.get("version")
        if stored_version is None or current_version is None:
            if stored_version is not current_version:
                out.pop(identity, None)
            continue
        if str(stored_version) != str(current_version):
            out.pop(identity, None)

    return out


def due_items(
    queue: Any,
    now_ts: int | float,
    *,
    levels_read_ok: bool = True,
    current_versions: Any = None,
) -> list:
    """Deep-copied snapshot items that are due and still within bounds.

    With no validation arguments this keeps the historical behaviour.  A bad
    levels read returns nothing (without mutating the queue).  On a good read
    with a versions mapping, records for absent levels or changed versions are
    withheld just as :func:`prune_obsolete` would drop them.
    """
    if not isinstance(queue, Mapping):
        return []
    if not levels_read_ok:
        return []

    validate_versions = current_versions is not None
    if validate_versions and not isinstance(current_versions, Mapping):
        current_versions = {}

    sortable: list[tuple[Any, int, Any, str, dict]] = []
    for identity, record in queue.items():
        if not isinstance(record, Mapping):
            continue
        if _attempts(record) >= MAX_ATTEMPTS:
            continue
        if _too_old(record, now_ts):
            continue

        level_id = _record_level_id(identity, record)
        if validate_versions:
            if level_id is None:
                continue
            present, current_version = _lookup_version(
                current_versions, level_id
            )
            if not present:
                continue
            stored_version = record.get("version")
            if stored_version is None or current_version is None:
                if stored_version is not current_version:
                    continue
            elif str(stored_version) != str(current_version):
                continue

        next_at = _coerce_ts(record.get("next_attempt_at"))
        if next_at is None or now_ts < next_at:
            continue

        item = record.get("item")
        if item is None:
            continue

        _found_level, event, _bar, _version = _identity_fields(identity)
        event = record.get("event") or event
        if event == _CONFIRM:
            event_order = 0
        elif event == _ENTER:
            event_order = 1
        else:
            event_order = 2
        sortable.append(
            (
                "" if level_id is None else str(level_id),
                event_order,
                next_at,
                str(identity),
                copy.deepcopy(item),
            )
        )

    sortable.sort(key=lambda entry: entry[:4])
    return [entry[4] for entry in sortable]
