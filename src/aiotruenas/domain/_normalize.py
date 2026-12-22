"""Generic declarative-mapping engine for normalizing TrueNAS API payloads.

Ported from the ``apiparser.py`` module shared (previously duplicated) by
``truenas_ce``'s Home Assistant integration and HACS custom component. Pure,
HA-independent data transformation: takes a raw ``dict``/``list`` payload as
returned by ``TrueNASClient.call()`` and a declarative field-spec table
(``ApiValueSpec``), and produces a normalized ``dict`` keyed by a chosen id
field. Kept separate from ``domain/state.py`` so the (data-driven) mapping
logic can be unit-tested in isolation from any TrueNAS domain knowledge.
"""

from __future__ import annotations

import copy
from collections.abc import Hashable, Mapping
from datetime import UTC, datetime
from logging import getLogger
from typing import Any, TypedDict

_LOGGER = getLogger(__name__)

#: The mapping ``parse_api()`` and its helpers read and fill. Its shape depends
#: on the call: a flat ``{name: value}`` dict for keyless data, or a
#: ``{uid: {name: value}}`` dict for keyed data, whose keys are ``Hashable``
#: (see ``TrueNASState._boot_pool_uid``). One precise ``dict`` type would
#: reject the caller's maps, because ``dict`` is invariant in its key and value.
NormalizedData = dict[Any, Any]


MILLIS_TIMESTAMP_THRESHOLD: int = 100_000_000_000
"""Threshold used to distinguish second-based from millisecond-based Unix timestamps.

Values greater than this are assumed to be in milliseconds and will be divided by 1000
before conversion.
"""

# Sentinel marking a source value that could not be resolved (distinct from None,
# which can be a legitimate value in the API payload).
_MISSING = object()

# String tokens treated as booleans by from_entry_bool.
_BOOL_TRUE_VALUES = {"on", "yes", "up", "true", "1"}
_BOOL_FALSE_VALUES = {"off", "no", "down", "false", "0"}

# Actions supported by fill_vals_proc.
_SUPPORTED_VALS_PROC_ACTIONS = {"combine"}

# Length from_entry cuts text to, unless the caller or the value spec says otherwise.
_MAX_TEXT_LEN = 255


# ---------------------------
#   ApiValueSpec
# ---------------------------
class ApiValueSpec(TypedDict, total=False):
    """Specification for values parsed from the API."""

    name: str
    type: str
    source: str
    default: Any
    default_val: str
    reverse: bool
    convert: str
    max_len: int | None


# ---------------------------
#   utc_from_timestamp
# ---------------------------
def utc_from_timestamp(timestamp: float) -> datetime:
    """Return a UTC time from a timestamp."""
    return datetime.fromtimestamp(timestamp, tz=UTC)


# ---------------------------
#   human_date_to_utc
# ---------------------------
def human_date_to_utc(date_str: Any) -> datetime | None:
    """Parse human-readable date string to UTC datetime.

    Expects format: "Fri Mar 26 00:59:59 2100" (TrueNAS certificate 'until' format).
    Returns UTC datetime object or None if unparsable or not a string (unknown expiry).
    """
    if not isinstance(date_str, str):
        return None
    try:
        return datetime.strptime(date_str, "%a %b %d %H:%M:%S %Y").replace(tzinfo=UTC)
    except (ValueError, AttributeError):
        # A string from the server: repr keeps a newline in it on one log line.
        _LOGGER.debug("Failed to parse certificate date: %r", date_str)
        return None


# ---------------------------
#   _resolve_source
# ---------------------------
def _resolve_source(entry: dict[str, Any] | None, param: str) -> Any:
    """Resolve param (supporting '/'-nested paths) or return _MISSING."""
    if "/" not in param:
        return entry[param] if isinstance(entry, dict) and param in entry else _MISSING

    current: Any = entry
    for tmp_param in param.split("/"):
        if isinstance(current, dict) and tmp_param in current:
            current = current[tmp_param]
        else:
            return _MISSING
    return current


# ---------------------------
#   from_entry
# ---------------------------
def from_entry(
    entry: dict[str, Any] | None,
    param: str,
    default: Any = "",
    max_len: int | None = _MAX_TEXT_LEN,
    round_digits: int | None = None,
) -> Any:
    """Validate and return value from an API dict."""
    ret = _resolve_source(entry, param)
    if ret is _MISSING:
        return default

    if isinstance(ret, float) and round_digits is not None:
        ret = round(ret, round_digits)

    if isinstance(ret, str) and max_len is not None and len(ret) > max_len:
        return ret[:max_len]
    return ret


# ---------------------------
#   _coerce_bool
# ---------------------------
def _coerce_bool(value: Any, default: bool) -> bool:
    """Coerce a resolved value into a bool, falling back to default."""
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in _BOOL_TRUE_VALUES:
            return True
        if normalized in _BOOL_FALSE_VALUES:
            return False

    return value if isinstance(value, bool) else default


# ---------------------------
#   from_entry_bool
# ---------------------------
def from_entry_bool(
    entry: dict[str, Any] | None,
    param: str,
    default: bool = False,
    reverse: bool = False,
) -> bool:
    """Validate and return a bool value from an API dict."""
    ret = _resolve_source(entry, param)
    if ret is _MISSING:
        return default

    ret = _coerce_bool(ret, default)
    return not ret if reverse else ret


# ---------------------------
#   _str_default / _bool_default / _spec_default
# ---------------------------
def _str_default(val: Mapping[str, Any]) -> Any:
    """Return the default for a string-typed value spec.

    List/dict defaults are deep-copied so callers can't mutate the shared
    spec-table object (e.g. ``{"default": []}``) across entries or polls.
    """
    if "default_val" in val and val["default_val"] in val:
        default = val[val["default_val"]]
    else:
        default = val.get("default", "")
    return copy.deepcopy(default) if isinstance(default, (list, dict)) else default


def _bool_default(val: Mapping[str, Any]) -> bool:
    """Return the default for a bool-typed value spec."""
    default = val.get("default", False)
    return not default if val.get("reverse", False) else default


def _spec_default(val: Mapping[str, Any]) -> Any:
    """Return the configured default value for a value spec."""
    if val.get("type", "str") == "bool":
        return _bool_default(val)
    return _str_default(val)


# ---------------------------
#   parse_api
# ---------------------------
def parse_api(
    data: NormalizedData | None = None,
    source: dict[str, Any] | list[Any] | str | None = None,
    key: str | None = None,
    key_secondary: str | None = None,
    key_search: str | None = None,
    vals: list[ApiValueSpec] | None = None,
    val_proc: list[list[dict[str, Any]]] | None = None,
    ensure_vals: list[ApiValueSpec] | None = None,
    only: list[dict[str, Any]] | None = None,
    skip: list[dict[str, Any]] | None = None,
    prune: bool = True,
) -> NormalizedData:
    """Get data from API.

    For keyed/key_search'd data, a uid present in ``data`` from a previous
    call but absent from this (non-empty) ``source`` is dropped: it means
    the underlying object (disk, pool, task, app, interface, ...) no longer
    exists, so keeping it would leave a stale entity behind indefinitely.
    See ``_empty_source_result`` for the None-source (query failed) and
    empty-list-source (nothing left at all) cases.

    ``prune=False`` opts out of that dropping for callers that intentionally
    pass a partial ``source`` covering only a subset of ``data`` (e.g. adding
    a single extra record to an already-populated map) -- otherwise every
    uid outside that subset would be misread as removed and deleted.
    """
    if data is None:
        data = {}
    if isinstance(source, dict):
        source = [source]
    elif not isinstance(source, list):
        # Any non-list, non-dict payload (a string, int, bool, float, ...) is
        # malformed or absent and cannot be iterated below; treat it like a
        # failed query (same as an explicit None) instead of crashing.
        source = None

    if not source:
        return _empty_source_result(data, key, key_search, vals, source is None)

    keymap = generate_keymap(data, key_search)
    seen_uids: set[str] = set()
    for entry in source:
        # Mark the uid as seen (present in the current source) before applying
        # only/skip, so an entry that is still there but filtered out this
        # round is not mistaken for one that was removed from the backend and
        # pruned. get_uid() is a pure lookup (unlike _resolve_entry_uid, which
        # side-effects `data` by pre-creating data[uid]) so this is safe to
        # call even for entries that end up filtered out below.
        seen_uid = get_uid(entry, key, key_secondary, key_search, keymap)
        if seen_uid is not None:
            seen_uids.add(seen_uid)

        if _should_skip_entry(entry, only, skip):
            continue

        uid, matched = _resolve_entry_uid(
            data, entry, key, key_secondary, key_search, keymap
        )
        if not matched:
            continue

        data = _apply_entry(data, entry, uid, vals, ensure_vals, val_proc)

    # A non-empty source consisting entirely of malformed/keyless entries
    # (e.g. [None] or [{}]) yields an empty seen_uids without ever having
    # been recognized as a failed response by the `not source` check above;
    # pruning on that empty set would wipe out every previously cached
    # entry. Only prune when at least one entry actually resolved to a uid.
    if prune and (not (key or key_search) or seen_uids):
        _prune_stale_uids(data, key, key_search, seen_uids)

    return data


# ---------------------------
#   _prune_stale_uids
# ---------------------------
def _prune_stale_uids(
    data: NormalizedData, key: str | None, key_search: str | None, seen_uids: set[str]
) -> None:
    """Drop keyed/key_search'd entries no longer present in the current source."""
    if not (key or key_search):
        return
    for stale_uid in set(data) - seen_uids:
        del data[stale_uid]


# ---------------------------
#   _empty_source_result
# ---------------------------
def _empty_source_result(
    data: NormalizedData,
    key: str | None,
    key_search: str | None,
    vals: list[ApiValueSpec] | None,
    source_was_none: bool,
) -> NormalizedData:
    """Return data for an empty/missing source.

    A keyless/key_search-less result always fills in defaults (non-destructive).
    For keyed data, a ``None`` source (failed/errored query) preserves the
    previous snapshot, while an explicit empty list prunes stale entries.
    """
    if not key and not key_search:
        return fill_defaults(data, vals)
    return data if source_was_none else {}


# ---------------------------
#   _should_skip_entry
# ---------------------------
def _should_skip_entry(
    entry: dict[str, Any],
    only: list[dict[str, Any]] | None,
    skip: list[dict[str, Any]] | None,
) -> bool:
    """Return True if an entry should be excluded by only/skip filters."""
    if only and not matches_only(entry, only):
        return True
    return bool(skip and can_skip(entry, skip))


# ---------------------------
#   _resolve_entry_uid
# ---------------------------
def _resolve_entry_uid(
    data: NormalizedData,
    entry: dict[str, Any],
    key: str | None,
    key_secondary: str | None,
    key_search: str | None,
    keymap: dict[Hashable, str] | None,
) -> tuple[str | None, bool]:
    """Resolve the uid for an entry.

    Returns a (uid, matched) tuple. ``matched`` is False when the entry has a
    key requirement that could not be satisfied and should be skipped.
    """
    if not (key or key_search):
        # Keyless data has no uid to resolve, but a non-dict entry (e.g. None
        # from a malformed non-empty source) must still be rejected here --
        # otherwise _apply_entry() would reset every field to its spec
        # default. A dict entry, even an empty one, is a normal, supported
        # input (equivalent to passing it directly as a dict `source`) and
        # is left to fill_defaults()'s own non-destructive default-filling.
        return None, isinstance(entry, dict)

    uid = get_uid(entry, key, key_secondary, key_search, keymap)
    if uid is None:
        return None, False

    _resolve_target(data, uid)
    return uid, True


# ---------------------------
#   _apply_entry
# ---------------------------
def _apply_entry(
    data: NormalizedData,
    entry: dict[str, Any],
    uid: str | None,
    vals: list[ApiValueSpec] | None,
    ensure_vals: list[ApiValueSpec] | None,
    val_proc: list[list[dict[str, Any]]] | None,
) -> NormalizedData:
    """Apply the vals/ensure_vals/val_proc processors to a single entry."""
    if vals:
        data = fill_vals(data, entry, uid, vals)
    if ensure_vals:
        data = fill_ensure_vals(data, uid, ensure_vals)
    if val_proc:
        data = fill_vals_proc(data, uid, val_proc)
    return data


# ---------------------------
#   get_uid
# ---------------------------
def get_uid(
    entry: Any,
    key: str | None,
    key_secondary: str | None,
    key_search: str | None,
    keymap: dict[Hashable, str] | None,
) -> str | None:
    """Get UID for data list."""
    if not isinstance(entry, dict):
        return None

    uid: str | None = None
    if not key_search:
        if key is not None and key in entry:
            uid = entry[key]
        elif key_secondary is not None:
            uid = entry.get(key_secondary)
    elif keymap and key_search is not None and key_search in entry:
        search_value = entry[key_search]
        # An unhashable search value (e.g. a list) would raise TypeError from
        # keymap.get() below rather than being reported as "no uid" like
        # every other malformed-entry case here.
        if isinstance(search_value, Hashable):
            uid = keymap.get(search_value)

    return uid if isinstance(uid, Hashable) else None


# ---------------------------
#   generate_keymap
# ---------------------------
def generate_keymap(
    data: NormalizedData, key_search: str | None
) -> dict[Hashable, str] | None:
    """Generate keymap.

    ``data``'s values are typed ``Any`` rather than ``dict[str, Any]``: this
    is a general-purpose helper, and a future/unexpected caller could pass a
    non-dict value for some uid, so the entry must be runtime-checked rather
    than trusted from the static type. Entries whose value is not a dict, or
    that lack ``key_search``, are silently ignored and excluded from the
    returned keymap.
    """
    if not key_search:
        return None
    return {
        entry[key_search]: uid
        for uid in data
        if isinstance(entry := data[uid], dict)
        and key_search in entry
        and isinstance(entry[key_search], Hashable)
    }


# ---------------------------
#   matches_only
# ---------------------------
def matches_only(entry: dict[str, Any], only: list[dict[str, Any]]) -> bool:
    """Return True if all variables are matched."""
    if not isinstance(entry, dict):
        return False
    return all(entry.get(val["key"]) == val["value"] for val in only)


# ---------------------------
#   can_skip
# ---------------------------
def can_skip(entry: dict[str, Any], skip: list[dict[str, Any]]) -> bool:
    """Return True if at least one variable matches."""
    if not isinstance(entry, dict):
        return False
    ret = False
    for val in skip:
        if val["name"] in entry and entry[val["name"]] == val["value"]:
            ret = True
            break

        if val["value"] == "" and val["name"] not in entry:
            ret = True
            break

    return ret


# ---------------------------
#   fill_defaults
# ---------------------------
def fill_defaults(
    data: NormalizedData | None, vals: list[ApiValueSpec] | None
) -> NormalizedData:
    """Fill defaults if source is not present."""
    if data is None:
        data = {}
    if not vals:
        return data

    for val in vals:
        name = val["name"]
        if name not in data:
            data[name] = _spec_default(val)

    return data


# ---------------------------
#   _convert_timestamp
# ---------------------------
def _convert_timestamp(target: dict[str, Any], name: str) -> None:
    """Convert an int timestamp stored at target[name] into a UTC datetime.

    Values that cannot be a real timestamp are normalized to None so timestamp
    sensors report "unknown" instead of crashing on a non-datetime state
    (TrueNAS sends scan.end_time = null while a scrub is running, which the
    value spec's default turns into 0).
    """
    value = target.get(name)
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        target[name] = None
        return

    try:
        if value > MILLIS_TIMESTAMP_THRESHOLD:
            value = value / 1000
        target[name] = utc_from_timestamp(value)
    except (OverflowError, OSError, ValueError):
        target[name] = None


# ---------------------------
#   _convert_human_date
# ---------------------------
def _convert_human_date(target: dict[str, Any], name: str) -> None:
    """Convert human-readable date string to UTC datetime or None if unparsable."""
    target[name] = human_date_to_utc(target.get(name))


# ---------------------------
#   _set_val
# ---------------------------
def _set_val(
    target: dict[str, Any], entry: dict[str, Any], val: Mapping[str, Any]
) -> None:
    """Resolve a single value spec into target."""
    name = val["name"]
    source = val.get("source", name)

    if val.get("type", "str") == "bool":
        target[name] = from_entry_bool(
            entry, source, default=_bool_default(val), reverse=val.get("reverse", False)
        )
    else:
        target[name] = from_entry(
            entry,
            source,
            default=_str_default(val),
            max_len=val.get("max_len", _MAX_TEXT_LEN),
        )

    if val.get("convert") == "utc_from_timestamp":
        _convert_timestamp(target, name)
    elif val.get("convert") == "human_date_to_utc":
        _convert_human_date(target, name)


# ---------------------------
#   _resolve_target
# ---------------------------
def _resolve_target(data: NormalizedData, uid: str | None) -> dict[str, Any]:
    """Return the dict at data[uid], (re-)creating it if missing or malformed.

    A caller-supplied ``data`` snapshot could hold a non-dict value for
    ``uid`` (e.g. from a corrupted prior snapshot); ``generate_keymap``
    already tolerates that for its own read path, so the write path taken by
    ``fill_vals``/``fill_ensure_vals``/``fill_vals_proc`` must match instead
    of raising ``TypeError`` on the dict assignment.
    """
    if uid is None:
        return data
    if not isinstance(data.get(uid), dict):
        data[uid] = {}
    return data[uid]


# ---------------------------
#   fill_vals
# ---------------------------
def fill_vals(
    data: NormalizedData,
    entry: dict[str, Any],
    uid: str | None,
    vals: list[ApiValueSpec],
) -> NormalizedData:
    """Fill all data."""
    target = _resolve_target(data, uid)
    for val in vals:
        _set_val(target, entry, val)

    return data


# ---------------------------
#   fill_ensure_vals
# ---------------------------
def fill_ensure_vals(
    data: NormalizedData, uid: str | None, ensure_vals: list[ApiValueSpec]
) -> NormalizedData:
    """Add required keys which are not available in data."""
    target = _resolve_target(data, uid)
    for val in ensure_vals:
        name = val["name"]
        if name not in target:
            target[name] = _spec_default(val)

    return data


# ---------------------------
#   _validate_action / _combine_value / _process_val_sub
# ---------------------------
def _validate_action(action: str, name: str | None) -> str:
    """Validate a vals_proc action, raising for unsupported actions."""
    if action not in _SUPPORTED_VALS_PROC_ACTIONS:
        raise ValueError(
            f"Unsupported action '{action}' in vals_proc for name '{name}'"
        )
    return action


def _combine_value(source: dict[str, Any], val: dict[str, Any], value: Any) -> Any:
    """Append a key's value and/or literal text to the accumulated value."""
    if "key" in val:
        tmp = source.get(val["key"], "unknown")
        value = f"{value}{tmp}" if value else tmp

    if "text" in val:
        tmp = val["text"]
        value = f"{value}{tmp}" if value else tmp

    return value


def _process_val_sub(
    source: dict[str, Any], val_sub: list[dict[str, Any]]
) -> tuple[str | None, Any]:
    """Resolve a single val_proc spec into a (name, value) pair."""
    name: str | None = None
    action: str | None = None
    value: Any = None

    for val in val_sub:
        if "name" in val:
            name = val["name"]
            continue

        if "action" in val:
            action = _validate_action(val["action"], name)
            continue

        if name is None or action is None:
            break

        if action == "combine":
            value = _combine_value(source, val, value)

    return name, value


# ---------------------------
#   fill_vals_proc
# ---------------------------
def fill_vals_proc(
    data: NormalizedData, uid: str | None, vals_proc: list[list[dict[str, Any]]]
) -> NormalizedData:
    """Add custom keys."""
    target = _resolve_target(data, uid)

    for val_sub in vals_proc:
        name, value = _process_val_sub(target, val_sub)
        if name and value is not None:
            target[name] = value

    return data
