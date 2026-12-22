"""Integration tests for TrueNASState against the fake WebSocket server."""

from __future__ import annotations

import asyncio
import copy
import itertools
import logging
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, NamedTuple

import pytest
from fake_server import FakeTrueNASServer

from aiotruenas import TrueNASCallError, TrueNASClient, TrueNASError, TrueNASState
from aiotruenas.domain import state as state_module

API_KEY = "1-valid-key"


def make_client(server: FakeTrueNASServer, **kwargs) -> TrueNASClient:
    kwargs.setdefault("use_tls", False)
    kwargs.setdefault("query_timeout", 2.0)
    return TrueNASClient(server.host, API_KEY, port=server.port, **kwargs)


_ROOT_DATASET = {
    "id": "tank",
    "type": "FILESYSTEM",
    "name": "tank",
    "pool": "tank",
    "mountpoint": "/mnt/tank",
    "used": {"parsed": 400},
    "available": {"parsed": 600},
}

_POOL_TANK = {
    "guid": "111",
    "id": 1,
    "name": "tank",
    "path": "/mnt/tank",
    "status": "ONLINE",
    "healthy": True,
    "is_decrypted": True,
    # Raw pool-level figures count parity (raidz), so they exceed the root
    # dataset's usable 400/600 but still reconcile: allocated + free == size.
    "size": 1500,
    "allocated": 600,
    "free": 900,
    "fragmentation": "12",
    "autotrim": {"parsed": True},
    "scan": {
        "function": "SCRUB",
        "state": "FINISHED",
        "start_time": {"$date": 1700000000000},
        "end_time": {"$date": 1700003600000},
        "total_secs_left": 0,
    },
    "topology": {
        "data": [
            {"stats": {"read_errors": 1, "write_errors": 0, "checksum_errors": 0}}
        ],
    },
}

_BOOT_POOL = {
    "name": "boot-pool",
    "status": "ONLINE",
    "healthy": True,
    "is_decrypted": True,
    "size": 100,
    "allocated": 50,
    "free": 50,
    "fragmentation": "5",
}


async def test_get_dataset_normalizes_pool_dataset_query() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"pool.dataset.query": [_ROOT_DATASET]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_dataset()

    assert result == {
        "tank": {
            "id": "tank",
            "type": "FILESYSTEM",
            "name": "tank",
            "pool": "tank",
            "mountpoint": "/mnt/tank",
            "comments": "",
            "deduplication": False,
            "atime": False,
            "casesensitivity": "unknown",
            "checksum": "unknown",
            "exec": False,
            "sync": "unknown",
            "compression": "unknown",
            "compressratio": "unknown",
            "quota": "unknown",
            "copies": 0,
            "readonly": False,
            "recordsize": 0,
            "encryption_algorithm": "unknown",
            "encryption_key_format": "unknown",
            "encrypted": False,
            "locked": False,
            "used": 400,
            "available": 600,
        }
    }
    assert state.ds["dataset"] == result


async def test_get_dataset_keeps_previous_snapshot_on_malformed_response() -> None:
    """A null/malformed pool.dataset.query response must preserve the
    previous dataset snapshot instead of collapsing it to empty."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"pool.dataset.query": [_ROOT_DATASET]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            first = await state.get_dataset()

            server.responses["pool.dataset.query"] = None
            second = await state.get_dataset()

    assert second == first
    assert second != {}


async def test_get_pool_derives_capacity_from_root_dataset() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_pool()

    tank = result["111"]
    assert tank["name"] == "tank"
    # Root dataset's available/used (600/400) win over pool.query's raw
    # size/allocated/free (1500/600/900) so figures match the WebUI.
    assert tank["available"] == 600
    assert tank["total"] == 1000
    assert tank["size"] == 1000
    assert tank["allocated"] == 400
    assert tank["usage"] == 40
    assert tank["fragmentation"] == 12
    assert tank["read_errors"] == 1
    assert tank["write_errors"] == 0
    assert tank["checksum_errors"] == 0
    assert tank["errors"] == 1
    assert tank["scrub_start"] == datetime.fromtimestamp(1700000000, tz=UTC)
    assert tank["scrub_end"] == datetime.fromtimestamp(1700003600, tz=UTC)
    # No "pause" or "percentage" key in the scan data: both stay at their default.
    assert tank["scrub_pause"] is None
    assert tank["scrub_percentage"] == 0


@pytest.mark.parametrize(
    ("pause", "expected_pause"),
    [
        # Paused scrub: TrueNAS sends the pause time, scan/state stays SCANNING.
        ({"$date": 1700001800000}, datetime.fromtimestamp(1700001800, tz=UTC)),
        # Running scrub: pause is null.
        (None, None),
    ],
    ids=["paused", "running"],
)
async def test_get_pool_parses_scrub_pause_and_percentage(
    pause: dict[str, int] | None, expected_pause: datetime | None
) -> None:
    pool = {
        **_POOL_TANK,
        "scan": {
            "function": "SCRUB",
            "state": "SCANNING",
            "start_time": {"$date": 1700000000000},
            "end_time": None,
            "percentage": 42.5,
            "pause": pause,
            "total_secs_left": 1800,
        },
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [pool],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_pool()

    tank = result["111"]
    assert tank["scrub_state"] == "SCANNING"
    assert tank["scrub_pause"] == expected_pause
    assert tank["scrub_percentage"] == 42.5
    assert tank["scrub_end"] is None


async def test_get_pool_clears_scrub_pause_when_the_scrub_resumes() -> None:
    def pool_with_pause(pause: dict[str, int] | None) -> dict[str, Any]:
        return {
            **_POOL_TANK,
            "scan": {"function": "SCRUB", "state": "SCANNING", "pause": pause},
        }

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [pool_with_pause({"$date": 1700001800000})],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            paused = (await state.get_pool())["111"]["scrub_pause"]

            server.responses["pool.query"] = [pool_with_pause(None)]
            resumed = (await state.get_pool())["111"]["scrub_pause"]

    assert paused == datetime.fromtimestamp(1700001800, tz=UTC)
    # The cached pause time must not survive the refresh after a resume.
    assert resumed is None


async def test_get_pool_merges_boot_pool_without_dropping_regular_pools() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_pool()

    assert set(result) == {"111", "boot-pool"}
    boot = result["boot-pool"]
    assert boot["name"] == "boot-pool"
    # No matching root dataset for the boot-pool: falls back to its own
    # free/size instead of being derived from a dataset.
    assert boot["available"] == 50
    assert boot["total"] == 100
    assert boot["usage"] == 50
    assert boot["fragmentation"] == 5


async def test_get_pool_prunes_pools_absent_from_a_later_query() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_pool()
            assert "111" in state.ds["pool"]

            server.responses["pool.query"] = []
            result = await state.get_pool()

    # The regular pool is gone from a subsequent, now-empty pool.query
    # response; the boot-pool (merged with prune=False) survives regardless.
    assert set(result) == {"boot-pool"}


async def test_get_pool_keeps_previous_snapshot_on_malformed_pool_query() -> None:
    """A null/malformed pool.query response must not be paired with a freshly
    refreshed dataset map -- both the dataset and pool caches stay on their
    previous, mutually-consistent snapshot instead. Both "pool" and "dataset"
    must show up in stale_endpoints: the dataset map was never published this
    poll either, even though pool.dataset.query itself succeeded."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_pool()
            previous_dataset = state.ds["dataset"]
            previous_pool = state.ds["pool"]

            server.responses["pool.query"] = None
            result = await state.get_pool()

    assert result is previous_pool
    assert state.ds["dataset"] is previous_dataset
    assert state.ds["pool"] is previous_pool
    assert {"pool", "dataset"} <= state.stale_endpoints


async def test_get_dataset_clears_dataset_stale_flag_left_by_get_pool() -> None:
    """A direct get_dataset() refresh must clear "dataset" from
    stale_endpoints even after a prior get_pool() call flagged it stale via
    a malformed pool.query response -- and even while 'pool.query' is still
    malformed (deliberately left unrecovered here, unlike the companion
    get_pool()-driven recovery already covered by
    test_get_pool_logs_warning_when_pool_query_is_malformed), to prove the
    clear is unconditional on get_dataset()'s own success rather than
    incidentally riding along with a 'pool.query' recovery. "pool" itself
    must stay stale throughout: get_dataset() only ever owns the "dataset"
    signal, never "pool".

    Regression test for a Sourcery finding on PR #45: get_pool()'s malformed-
    pool.query branch sets _KEY_DATASET_NOT_PUBLISHED (mapped to "dataset")
    failing, but only get_pool() itself ever cleared it again -- get_dataset()
    only ever touched the separate _KEY_DATASET_QUERY key. A caller that
    refreshes datasets directly after such a get_pool() failure (rather than
    calling get_pool() again) would see "dataset" stuck in stale_endpoints
    forever, even though its own pool.dataset.query response was perfectly
    fresh.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_pool()

            server.responses["pool.query"] = None
            await state.get_pool()
            assert {"pool", "dataset"} <= state.stale_endpoints

            fresh_dataset = await state.get_dataset()

    assert "dataset" not in state.stale_endpoints
    assert "pool" in state.stale_endpoints
    assert state.ds["dataset"] is fresh_dataset


async def test_get_dataset_between_pool_query_failures_does_not_repeat_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A get_dataset() call sandwiched between two malformed-pool.query
    get_pool() polls must not cause the "dataset not refreshed" warning to
    re-fire on the second poll -- it must still warn only once, on the
    'pool.query' outage's own first failing transition, matching a real
    aiotruenas consumer's poll order (get_dataset() then get_pool() every
    single cycle).

    Regression test for a bug introduced by an earlier, since-reverted fix
    for the previous test's gap: routing get_dataset()'s clear of
    _KEY_DATASET_NOT_PUBLISHED through _note_fallback_outcome() made
    get_dataset()'s own clear count as a "recovered" transition, so
    get_pool()'s very next malformed poll counted as a brand new "failing"
    transition and re-warned -- once per poll of a persistent outage
    instead of once for the whole outage.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_pool()

                server.responses["pool.query"] = None
                for _ in range(3):
                    await state.get_dataset()
                    await state.get_pool()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [
        r
        for r in state_records
        if r.levelno == logging.WARNING and "dataset" in r.getMessage()
    ]
    assert len(warnings) == 1
    # get_pool() ran last (malformed 'pool.query'), so "dataset" must still
    # be reported here too -- guards against the warning silently vanishing
    # because the flag stopped being set at all, rather than because it is
    # genuinely only warned-about once.
    assert "dataset" in state.stale_endpoints


@pytest.mark.parametrize("malformed_pool_query", [[None], [{}]])
async def test_get_pool_keeps_previous_snapshot_on_unusable_pool_entries(
    malformed_pool_query: list[Any],
) -> None:
    """A non-empty pool.query response containing no usable (guid-bearing)
    entries is just as untrustworthy as a null response: neither the dataset
    nor the pool cache may be updated from it. An empty list ([]) is exempt
    -- that legitimately means "no pools left", not "malformed". Both "pool"
    and "dataset" must show up in stale_endpoints for the same reason as the
    null-response case above."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_pool()
            previous_dataset = state.ds["dataset"]
            previous_pool = state.ds["pool"]

            server.responses["pool.query"] = malformed_pool_query
            result = await state.get_pool()

    assert result is previous_pool
    assert state.ds["dataset"] is previous_dataset
    assert state.ds["pool"] is previous_pool
    assert {"pool", "dataset"} <= state.stale_endpoints


async def test_get_pool_logs_warning_when_pool_query_is_malformed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A malformed ``pool.query`` response must surface a warning and clear
    it again once the endpoint recovers -- otherwise the pool snapshot can
    silently go stale with no trace anywhere. The same warning also mentions
    "dataset": this poll's freshly fetched ``pool.dataset.query`` result is
    discarded along with the malformed ``pool.query`` result (never reaching
    ``self._ds["dataset"]``), so that endpoint must be flagged stale too, not
    just "pool" -- both clear again once ``pool.query`` recovers.

    Runs the malformed response across *several consecutive* polls (rather
    than just one) specifically to catch a regression where the warning
    would otherwise fire on every single poll of a persistent outage
    instead of once per failing transition: ``pool.dataset.query`` keeps
    succeeding throughout, so ``_compute_dataset()``'s own outcome tracking
    would otherwise flip "dataset" back to recovered and then immediately
    back to failed again on every poll if the same key were (mis-)reused
    for both signals.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_pool()

                server.responses["pool.query"] = None
                for _ in range(4):
                    await state.get_pool()

                server.responses["pool.query"] = [_POOL_TANK]
                await state.get_pool()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "pool.query" in warnings[0].getMessage()
    assert "dataset" in warnings[0].getMessage()
    assert len(recoveries) == 1


async def test_get_pool_ignores_error_aggregation_for_unhashable_guid() -> None:
    """A malformed pool entry with an unhashable guid (e.g. a list) must be
    skipped during error aggregation instead of crashing the whole refresh
    with a TypeError from the `uid not in pools` membership check."""
    bad_pool = {**_POOL_TANK, "guid": ["not", "hashable"]}
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK, bad_pool],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_pool()

    assert result["111"]["errors"] == 1


async def test_get_pool_falls_back_to_own_free_size_for_unhashable_path_and_name() -> (
    None
):
    """A pool entry with a valid guid but a malformed (unhashable) path/name
    must not crash capacity derivation with a TypeError from dict.get()."""
    bad_capacity_pool = {
        **_POOL_TANK,
        "guid": "222",
        "path": ["not", "hashable"],
        "name": ["also", "not", "hashable"],
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [bad_capacity_pool],
            "boot.get_state": {},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_pool()

    pool = result["222"]
    # An unhashable path/name can't even be looked up against the dataset
    # maps: falls back to the pool's own free/size instead of crashing.
    assert pool["available"] == 900
    assert pool["total"] == 1500


async def test_get_pool_without_matching_dataset_falls_back_to_own_free_size() -> None:
    pool_no_match = {**_POOL_TANK, "path": "/mnt/other", "name": "other"}
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [pool_no_match],
            "boot.get_state": {},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_pool()

    other = result["111"]
    # No matching root dataset (mountpoint/name mismatch): falls back to the
    # pool's own free/size instead of being derived from a dataset.
    assert other["available"] == 900
    assert other["total"] == 1500
    assert other["allocated"] == 600


@pytest.mark.parametrize("missing_field", ["used", "available"])
async def test_get_pool_capacity_unknown_for_missing_dataset_capacity(
    missing_field: str,
) -> None:
    """A root dataset omitting used or available must not have the missing
    field defaulted to 0 -- that would fabricate a plausible 0%/100% reading
    from the other field alone. The capacity is unknown (None) instead."""
    partial_dataset = {
        key: value for key, value in _ROOT_DATASET.items() if key != missing_field
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [partial_dataset],
            "pool.query": [_POOL_TANK],
            "boot.get_state": {},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_pool()
            datasets = await state.get_dataset()

    tank = result["111"]
    assert {key: tank[key] for key in _POOL_CAPACITY_FIELDS} == _UNKNOWN_CAPACITY
    assert datasets["tank"][missing_field] is None


@pytest.mark.parametrize(
    "bad_fields",
    [
        # One malformed field next to a valid one: a parser that turned the
        # malformed value into 0 would yield a plausible 0%/100% reading here.
        {"used": {"parsed": "not-a-number"}},
        {"available": {"parsed": ["not", "a", "number"]}},
        {
            "used": {"parsed": "not-a-number"},
            "available": {"parsed": ["not", "a", "number"]},
        },
    ],
    ids=["used", "available", "both"],
)
async def test_get_pool_capacity_unknown_for_non_numeric_dataset_capacity(
    bad_fields: dict[str, Any],
) -> None:
    """A malformed (non-numeric) root-dataset available/used value must not
    crash capacity arithmetic with a TypeError, nor silently concatenate
    strings instead of adding numbers -- the capacity is unknown (None)."""
    bad_dataset = {**_ROOT_DATASET, **bad_fields}
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [bad_dataset],
            "pool.query": [_POOL_TANK],
            "boot.get_state": {},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_pool()

    tank = result["111"]
    assert {key: tank[key] for key in _POOL_CAPACITY_FIELDS} == _UNKNOWN_CAPACITY


@pytest.mark.parametrize(
    "bad_fields",
    [
        # Only "free" malformed, with valid size/allocated: a parser that
        # turned it into 0 would yield a plausible 100% reading here.
        {"free": "not-a-number"},
        {"free": "not-a-number", "size": None, "allocated": ["not", "a", "number"]},
    ],
    ids=["free", "all"],
)
async def test_get_pool_capacity_unknown_for_non_numeric_pool_capacity(
    bad_fields: dict[str, Any],
) -> None:
    """A malformed (non-numeric) pool free/size/allocated value must not
    crash the no-matching-dataset capacity fallback -- the capacity is
    unknown (None)."""
    bad_pool = {**_POOL_TANK, "path": "/mnt/other", "name": "other", **bad_fields}
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [bad_pool],
            "boot.get_state": {},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_pool()

    other = result["111"]
    assert {key: other[key] for key in _POOL_CAPACITY_FIELDS} == _UNKNOWN_CAPACITY


_POOL_CAPACITY_FIELDS = ("available", "total", "usage", "size", "allocated", "free")
_UNKNOWN_CAPACITY = dict.fromkeys(_POOL_CAPACITY_FIELDS)
#: Sentinel for _fetch_pool_without_root_dataset(): drop this field entirely.
_MISSING = object()


async def _fetch_pool_without_root_dataset(**pool_fields: Any) -> dict[str, Any]:
    """get_pool() for a single pool with no matching root dataset, so its
    capacity comes from its own free/size/allocated fields."""
    pool = {**_POOL_TANK, "path": "/mnt/other", "name": "other", **pool_fields}
    for key in [key for key, value in pool.items() if value is _MISSING]:
        del pool[key]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [pool],
            "boot.get_state": {},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            result = await TrueNASState(client).get_pool()
    return result["111"]


async def test_get_pool_capacity_unknown_when_truenas_reports_none() -> None:
    """A FAULTED/OFFLINE pool without any capacity fields must read as
    unknown (None), not as a real 0-byte / 0 % reading."""
    pool = await _fetch_pool_without_root_dataset(
        status="FAULTED", free=_MISSING, size=_MISSING, allocated=_MISSING
    )
    assert {key: pool[key] for key in _POOL_CAPACITY_FIELDS} == _UNKNOWN_CAPACITY


@pytest.mark.parametrize(
    "fields",
    [
        {"size": 0, "allocated": 0, "free": 0},
        {"size": None, "allocated": None, "free": None},
        {"size": -100, "allocated": 0, "free": 0},
        # A valid total but no free figure: usage can't be derived either --
        # whether the key is null or absent altogether.
        {"size": 1000, "allocated": 400, "free": None},
        {"size": 1000, "allocated": 400, "free": _MISSING},
        # Negative or impossible figures.
        {"size": 1000, "allocated": 400, "free": -100},
        {"size": 1000, "allocated": 0, "free": 5000},
        {"size": 1000, "allocated": -5, "free": 750},
        {"size": 1000, "allocated": 2000, "free": 500},
    ],
)
async def test_get_pool_capacity_unknown_for_zero_or_missing_total(
    fields: dict[str, Any],
) -> None:
    pool = await _fetch_pool_without_root_dataset(**fields)
    assert {key: pool[key] for key in _POOL_CAPACITY_FIELDS} == _UNKNOWN_CAPACITY


async def test_get_pool_capacity_unknown_for_empty_root_dataset_capacity() -> None:
    empty_dataset = {
        **_ROOT_DATASET,
        "used": {"parsed": 0},
        "available": {"parsed": 0},
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [empty_dataset],
            "pool.query": [_POOL_TANK],
            "boot.get_state": {},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            result = await TrueNASState(client).get_pool()

    tank = result["111"]
    assert {key: tank[key] for key in _POOL_CAPACITY_FIELDS} == _UNKNOWN_CAPACITY


async def test_get_pool_capacity_valid_figures_without_root_dataset() -> None:
    """Valid own free/size figures are reported unchanged; a zero size
    still falls back to allocated + free as before."""
    pool = await _fetch_pool_without_root_dataset(size=1000, allocated=250, free=750)
    assert {key: pool[key] for key in _POOL_CAPACITY_FIELDS} == {
        "available": 750,
        "total": 1000,
        "usage": 25,
        "size": 1000,
        "allocated": 250,
        "free": 750,
    }

    # A zero, negative or missing size still falls back to allocated + free,
    # and size reports that total instead of the raw bogus value.
    for size in (0, -100, _MISSING):
        pool = await _fetch_pool_without_root_dataset(
            size=size, allocated=250, free=750
        )
        assert pool["total"] == 1000
        assert pool["size"] == 1000
        assert pool["usage"] == 25


async def test_get_pool_capacity_normalizes_figures_without_root_dataset() -> None:
    """Numeric strings are parsed to int; a missing allocated is derived."""
    pool = await _fetch_pool_without_root_dataset(
        size="1000", allocated="250", free="750"
    )
    assert pool["size"] == 1000
    assert pool["allocated"] == 250
    assert pool["usage"] == 25

    pool = await _fetch_pool_without_root_dataset(
        size=1000, allocated=_MISSING, free=750
    )
    assert pool["allocated"] == 250
    assert pool["usage"] == 25


@pytest.mark.parametrize("allocated", [100, 400])
async def test_get_pool_capacity_derives_allocated_when_figures_disagree(
    allocated: int,
) -> None:
    """In-range figures that don't reconcile (allocated + free != size,
    short of or over it) report allocated as size - free, consistent with
    available/usage, rather than a contradictory pool.query figure."""
    pool = await _fetch_pool_without_root_dataset(
        size=1000, allocated=allocated, free=650
    )
    assert {key: pool[key] for key in _POOL_CAPACITY_FIELDS} == {
        "available": 650,
        "total": 1000,
        "usage": 35,
        "size": 1000,
        "allocated": 350,
        "free": 650,
    }


async def test_get_pool_capacity_full_pool_is_a_valid_reading() -> None:
    """available == 0 with total > 0 is a real 100 % reading, not unknown."""
    pool = await _fetch_pool_without_root_dataset(size=1000, allocated=1000, free=0)
    assert pool["available"] == 0
    assert pool["usage"] == 100

    full_dataset = {
        **_ROOT_DATASET,
        "used": {"parsed": 1000},
        "available": {"parsed": 0},
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [full_dataset],
            "pool.query": [_POOL_TANK],
            "boot.get_state": {},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            result = await TrueNASState(client).get_pool()

    tank = result["111"]
    assert tank["available"] == 0
    assert tank["total"] == 1000
    assert tank["usage"] == 100


async def test_get_pool_capacity_unknown_for_negative_root_dataset_used() -> None:
    bad_dataset = {
        **_ROOT_DATASET,
        "used": {"parsed": -500},
        "available": {"parsed": 600},
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [bad_dataset],
            "pool.query": [_POOL_TANK],
            "boot.get_state": {},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            result = await TrueNASState(client).get_pool()

    tank = result["111"]
    assert {key: tank[key] for key in _POOL_CAPACITY_FIELDS} == _UNKNOWN_CAPACITY


async def test_get_cloudsync_normalizes_job_status_and_progress() -> None:
    raw_cloudsync = {
        "id": 1,
        "description": "Backup",
        "direction": "PUSH",
        "path": "/mnt/tank/backup",
        "enabled": True,
        "transfer_mode": "COPY",
        "snapshot": False,
        "job": {
            "state": "SUCCESS",
            "time_started": {"$date": 1700000000000},
            "time_finished": {"$date": 1700003600000},
            "progress": {"percent": 100, "description": "done"},
        },
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"cloudsync.query": [raw_cloudsync]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_cloudsync()

    task = result[1]
    assert task["description"] == "Backup"
    assert task["enabled"] is True
    assert task["state"] == "SUCCESS"
    assert task["job_percent"] == 100
    assert task["job_description"] == "done"
    assert task["time_started"] == datetime.fromtimestamp(1700000000, tz=UTC)
    assert state.ds["cloudsync"] == result


async def test_ds_property_starts_empty_for_all_endpoints() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)

    assert state.ds == {
        "pool": {},
        "dataset": {},
        "cloudsync": {},
        "replication": {},
        "rsynctask": {},
        "snapshottask": {},
        "cronjob": {},
        "service": {},
        "vm": {},
        "container": {},
        "app": {},
        "certificate": {},
        "directoryservices": {},
        "interface": {},
        "disk": {},
        "scrub": {},
        "arc": {},
        "ups": {},
        "alerts": {
            "count": 0,
            "messages": [],
            "critical": 0,
            "warning": 0,
            "info": 0,
            "disk_issues": False,
            "uuids": [],
            "notice": 0,
            "error": 0,
            "alert": 0,
            "emergency": 0,
            "unknown": 0,
            "levels": [],
            "highest_level": None,
        },
        "update": {
            "update_available": False,
            "update_state": "IDLE",
            "update_version": "up-to-date",
            "update_date": None,
            "update_profile": None,
            "update_train": None,
            "update_filename": None,
        },
        "smb": {"connections": 0},
        "system_info": {
            "version": "unknown",
            "hostname": "unknown",
            "uptime_seconds": 0,
            "system_serial": "unknown",
            "system_product": "unknown",
            "system_manufacturer": "unknown",
            "physmem": 0,
            "uptimeEpoch": 0,
            "cpu_temperature": None,
            "cpu_usage": 0.0,
            "load_shortterm": 0.0,
            "load_midterm": 0.0,
            "load_longterm": 0.0,
            "cache_size-arc_value": 0.0,
            "memory-free_value": 0.0,
            "memory-total_value": 0.0,
            "memory-usage_percent": 0,
        },
    }


async def test_get_replication_prefers_persistent_state_over_job_state() -> None:
    raw_replication = {
        "id": 1,
        "name": "tank-backup",
        "source_datasets": ["tank"],
        "target_dataset": "backup/tank",
        "recursive": True,
        "enabled": True,
        "direction": "PUSH",
        "transport": "SSH",
        "auto": True,
        "retention_policy": "SOURCE",
        "state": {"state": "FINISHED"},
        "job": {"state": "RUNNING"},
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"replication.query": [raw_replication]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_replication()

    task = result[1]
    assert task["name"] == "tank-backup"
    assert task["state"] == "FINISHED"
    assert "job_state" not in task


async def test_get_replication_falls_back_to_job_state_when_state_missing() -> None:
    raw_replication = {"id": 1, "name": "tank-backup", "job": {"state": "RUNNING"}}
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"replication.query": [raw_replication]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_replication()

    assert result[1]["state"] == "RUNNING"


async def test_get_replication_falls_back_when_state_is_explicit_null() -> None:
    raw_replication = {
        "id": 1,
        "name": "tank-backup",
        "state": {"state": None},
        "job": {"state": "RUNNING"},
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"replication.query": [raw_replication]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_replication()

    assert result[1]["state"] == "RUNNING"


async def test_get_rsync_normalizes_job_status() -> None:
    raw_rsync = {
        "id": 1,
        "path": "/mnt/tank/share",
        "desc": "Nightly sync",
        "remotehost": "backup.example.com",
        "remotemodule": "share",
        "direction": "PUSH",
        "mode": "MODULE",
        "enabled": True,
        "job": {"state": "SUCCESS"},
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"rsynctask.query": [raw_rsync]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_rsync()

    task = result[1]
    assert task["desc"] == "Nightly sync"
    assert task["state"] == "SUCCESS"
    assert state.ds["rsynctask"] == result


async def test_get_snapshottask_normalizes_schedule_and_state() -> None:
    raw_snapshottask = {
        "id": 1,
        "dataset": "tank/data",
        "recursive": True,
        "lifetime_value": 2,
        "lifetime_unit": "WEEK",
        "enabled": True,
        "naming_schema": "auto-%Y%m%d",
        "state": {
            "state": "FINISHED",
            "datetime": {"$date": 1700000000000},
        },
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"pool.snapshottask.query": [raw_snapshottask]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_snapshottask()

    task = result[1]
    assert task["dataset"] == "tank/data"
    assert task["state"] == "FINISHED"
    assert task["datetime"] == datetime.fromtimestamp(1700000000, tz=UTC)


async def test_get_cronjob_derives_display_name_with_fallback_chain() -> None:
    raw_cronjobs = [
        {"id": 1, "description": "Nightly backup", "command": "backup.sh"},
        {"id": 2, "description": "", "command": "cleanup.sh"},
        {"id": 3, "description": ""},
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"cronjob.query": raw_cronjobs},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_cronjob()

    assert result[1]["display_name"] == "Nightly backup"
    assert result[2]["display_name"] == "cleanup.sh"
    assert result[3]["display_name"] == "Cronjob 3"


async def test_get_cronjob_display_name_survives_non_string_fields() -> None:
    raw_cronjobs = [{"id": 1, "description": ["not", "a", "string"], "command": 123}]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"cronjob.query": raw_cronjobs},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_cronjob()

    assert result[1]["display_name"] == "Cronjob 1"


async def test_get_arc_computes_hit_percentages_from_netdata_graphs() -> None:
    means = {
        "demanddatahitpercentage": {"hits": 91.234},
        "demandmetadatahitpercentage": {"hits": 99.5},
        "l2architpercentage": {"hits": 10.0},
    }

    def netdata_graph(params: list) -> Any:
        return [{"aggregations": {"mean": means[params[0]]}}]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"reporting.netdata_graph": netdata_graph},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_arc()

    assert result == {
        "data_hit_percent": 91.23,
        "metadata_hit_percent": 99.5,
        "l2_hit_percent": 10.0,
    }
    assert state.ds["arc"] == result


async def test_get_arc_sets_none_for_missing_graph_data() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"reporting.netdata_graph": None},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_arc()

    assert result == {
        "data_hit_percent": None,
        "metadata_hit_percent": None,
        "l2_hit_percent": None,
    }


async def test_get_ups_discovers_and_normalizes_available_graphs() -> None:
    means = {"upscharge": {"ups1": 80.0}, "upsload": {"ups1": 42.0}}

    def netdata_graph(params: list) -> Any:
        return [{"aggregations": {"mean": means[params[0]]}}]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [
                {"name": "upscharge"},
                {"name": "upsload"},
                {"name": "cpu"},
            ],
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_ups()

    assert result == {"battery_charge": 80.0, "load": 42.0}
    assert state.ds["ups"] == result


async def test_get_ups_returns_empty_when_no_ups_graphs_present() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "cpu"}, {"name": "load"}],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_ups()

    assert result == {}
    assert state.ds["ups"] == {}


async def test_get_ups_keeps_previous_reading_on_failed_discovery() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscharge"}],
            "reporting.netdata_graph": lambda params: [
                {"aggregations": {"mean": {"ups1": 55.0}}}
            ],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_ups()
            previous_ups = state.ds["ups"]

            server.responses["reporting.netdata_graphs"] = None
            result = await state.get_ups()
            stale = state.ups_stale_graphs

    assert result is previous_ups
    assert state.ds["ups"] is previous_ups
    # Discovery itself failed, so nothing was refreshed this poll -- every
    # field still in the (unrefreshed) snapshot is stale, not just left
    # unchanged from before.
    assert stale == frozenset({"upscharge"})


async def test_get_ups_reports_no_stale_graphs_on_first_ever_discovery_failure() -> (
    None
):
    """A failed discovery call on the very first ``get_ups()`` call ever must
    not report any graph as stale -- ``ds["ups"]`` is empty at that point, so
    there is nothing to be stale, unlike the case above where a previous
    snapshot already exists.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"reporting.netdata_graphs": None},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_ups()
            stale = state.ups_stale_graphs

    assert result == {}
    assert stale == frozenset()


async def test_get_service_derives_running_and_known_display_name() -> None:
    raw_services = [
        {
            "id": 1,
            "service": "cifs",
            "name": "unknown",
            "enable": True,
            "state": "RUNNING",
            "pids": [1234],
        },
        {
            "id": 2,
            "service": "ssh",
            "name": "Secure Shell",
            "enable": False,
            "state": "STOPPED",
        },
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"service.query": raw_services},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_service()

    assert result[1]["running"] is True
    assert result[1]["display_name"] == "SMB"
    assert result[1]["pids"] == [1234]
    assert result[2]["running"] is False
    assert result[2]["display_name"] == "Secure Shell"
    assert result[2]["pids"] == []


async def test_get_service_pids_default_is_not_shared_across_entries() -> None:
    raw_services = [
        {
            "id": 1,
            "service": "cifs",
            "name": "unknown",
            "enable": True,
            "state": "RUNNING",
        },
        {
            "id": 2,
            "service": "ssh",
            "name": "Secure Shell",
            "enable": False,
            "state": "STOPPED",
        },
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"service.query": raw_services},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_service()

    assert result[1]["pids"] is not result[2]["pids"]
    result[1]["pids"].append(999)
    assert result[2]["pids"] == []


async def test_get_service_falls_back_to_service_id_for_unknown_service() -> None:
    raw_services = [
        {
            "id": 1,
            "service": "some_new_service",
            "name": "",
            "enable": True,
            "state": "RUNNING",
        }
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"service.query": raw_services},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_service()

    assert result[1]["display_name"] == "some_new_service"


async def test_get_vm_converts_memory_and_derives_running() -> None:
    raw_vms = [
        {
            "id": 1,
            "name": "vm1",
            "type": "KVM",
            "vcpus": 2,
            "memory": 2097152,
            "autostart": True,
            "description": "Debian",
            "status": {"state": "RUNNING"},
        }
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"vm.query": raw_vms},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_vm()

    assert result[1]["cpu"] == 2
    assert result[1]["memory"] == round(2097152 / 1024)
    assert result[1]["running"] is True


async def test_get_vm_treats_null_memory_as_zero() -> None:
    raw_vms = [{"id": 1, "name": "vm1", "memory": None, "status": {"state": "STOPPED"}}]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"vm.query": raw_vms},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_vm()

    assert result[1]["memory"] == 0
    assert result[1]["running"] is False


async def test_get_container_uses_virt_instance_query_below_truenas_26() -> None:
    raw_instances = [
        {
            "id": "ct1",
            "name": "container1",
            "type": "CONTAINER",
            "cpu": "2",
            "memory": 1048576,
            "autostart": True,
            "image": {"description": "Alpine"},
            "status": "RUNNING",
            "aliases": [{"type": "INET", "address": "10.0.0.5"}],
        },
        {"id": "vm1", "name": "not-a-container", "type": "VM"},
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {"version": "TrueNAS-25.10.0"},
            "virt.instance.query": raw_instances,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_container()

    assert list(result) == ["ct1"]
    assert result["ct1"]["cpu"] == 2
    assert result["ct1"]["memory"] == 1
    assert result["ct1"]["running"] is True
    assert result["ct1"]["ip_address"] == "10.0.0.5"


async def test_get_container_v26_uses_container_query_and_caches_version() -> None:
    system_info_calls: list[list] = []

    def system_info(params: list) -> Any:
        system_info_calls.append(params)
        return {"version": "TrueNAS-26.0.0"}

    raw_containers = [
        {
            "id": "lxc1",
            "name": "container1",
            "cpuset": "0-1,4",
            "autostart": True,
            "description": "Debian",
            "status": {"state": "RUNNING"},
        }
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": system_info,
            "container.query": raw_containers,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_container()
            result = await state.get_container()

    assert len(system_info_calls) == 1
    assert result["lxc1"]["type"] == "CONTAINER"
    assert result["lxc1"]["cpu"] == 3
    assert result["lxc1"]["memory"] == 0
    assert result["lxc1"]["ip_address"] == "unknown"
    assert result["lxc1"]["running"] is True


async def test_get_container_v26_matches_real_payload_shape() -> None:
    """Regression test for the full real container.query() shape.

    Verified against a real TrueNAS 26 instance on 2026-09-07 (see the
    comment above ``_CONTAINER_V26_VALS`` in ``_specs.py``): the API's own
    JSON schema and a live query both confirm the entry never carries
    memory, image or IP information anywhere, including nested under
    ``devices`` or ``status`` -- a NIC device carries only
    dtype/type/nic_attach/mac, never an address. This fixture freezes that
    full observed shape (minus identifying values), including a NIC device,
    and the key-set assertion below pins the current output shape against
    accidental changes to ``_CONTAINER_V26_VALS`` / ``_CONTAINER_V26_ENSURE_VALS``.

    Note this only guards ``image`` against a future payload that actually
    populates it (it is read from ``description`` and defaults to
    "unknown" only when that is falsy). ``memory``, ``aliases`` and
    ``ip_address`` are unconditionally overwritten with their constants in
    ``_compute_container_v26`` -- by design, since no such fields exist to
    read -- so this test cannot detect a future TrueNAS release that starts
    populating those; that would require changing ``_compute_container_v26``
    itself to read them.
    """
    raw_containers = [
        {
            "id": 1,
            "uuid": "11111111-2222-3333-4444-555555555555",
            "name": "test-linux",
            "description": "",
            "devices": [
                {
                    "dtype": "NIC",
                    "type": "NIC",
                    "nic_attach": "br0",
                    "mac": "00:00:00:00:00:00",
                },
            ],
            "cpuset": "1",
            "autostart": True,
            "time": "LOCAL",
            "shutdown_timeout": 90,
            "dataset": "tank/.truenas_containers/containers/test-linux",
            "init": "/sbin/init",
            "initdir": None,
            "initenv": {},
            "inituser": None,
            "initgroup": None,
            "idmap": {"type": "DEFAULT"},
            "capabilities_policy": "DEFAULT",
            "capabilities_state": {},
            "default_network": "br0",
            "status": {"state": "RUNNING", "pid": 7463, "domain_state": "RUNNING"},
        }
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {"version": "TrueNAS-26.0.0"},
            "container.query": raw_containers,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_container()

    assert set(result[1]) == {
        "id",
        "name",
        "type",
        "cpu",
        "memory",
        "image",
        "status",
        "autostart",
        "aliases",
        "running",
        "ip_address",
    }
    assert result[1]["type"] == "CONTAINER"
    assert result[1]["cpu"] == 1
    assert result[1]["memory"] == 0
    assert result[1]["image"] == "unknown"
    assert result[1]["ip_address"] == "unknown"
    assert result[1]["running"] is True


async def test_get_container_defaults_to_legacy_api_when_version_undetectable() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": None,
            "virt.instance.query": [],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_container()

    assert result == {}


async def test_detect_version_logs_warning_and_retries_on_non_dict_system_info(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The ``_detect_version()`` half of the malformed-``system.info`` warning
    (reached via ``get_container()``, mirroring ``get_systeminfo()``'s own
    non-dict handling) must also warn once and recover once a valid response
    follows -- this is the symmetric call site the local code-reviewer pass
    flagged as unverified by any log assertion.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": None,
            "virt.instance.query": [],
            "container.query": [],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_container()

                server.responses["system.info"] = {"version": "TrueNAS-26.0.0"}
                await state.get_container()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "malformed" in warnings[0].getMessage().lower()
    assert len(recoveries) == 1


async def test_detect_version_logs_warning_and_retries_on_unparsable_version(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An unparsable ``version`` field in ``system.info`` must warn once
    (not silently cache (0, 0)) and retry detection on the next call, logging
    recovery once the field becomes parsable. Regression test for a
    previously fully silent fallback to (0, 0) that left version-gated
    endpoints like ``get_container()`` on legacy behavior with no signal.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {"version": "not-a-version"},
            "virt.instance.query": [],
            "container.query": [],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_container()

                server.responses["system.info"] = {"version": "TrueNAS-26.0.0"}
                await state.get_container()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "version" in warnings[0].getMessage().lower()
    assert "not-a-version" in warnings[0].getMessage()
    assert len(recoveries) == 1


_VERSION_GATED_METHODS = {"system.info", "virt.instance.query", "container.query"}


def _version_server(system_info: Any) -> FakeTrueNASServer:
    return FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": system_info,
            "virt.instance.query": [],
            "container.query": [],
        },
    )


def _version_gated_calls(server: FakeTrueNASServer) -> list[str]:
    """The requests ``get_container()`` and its version detection made."""
    return [m for m in server.requests if m in _VERSION_GATED_METHODS]


@pytest.mark.parametrize(
    ("version", "expected_query"),
    [
        ((25, 10), "virt.instance.query"),
        ((26, 0), "container.query"),
        ((26, 4), "container.query"),
    ],
)
async def test_set_version_before_first_get_container_skips_detection(
    version: tuple[int, int], expected_query: str
) -> None:
    async with _version_server({"version": "TrueNAS-25.10.0"}) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            state.set_version(version)
            await state.get_container()

    assert _version_gated_calls(server) == [expected_query]


async def test_set_version_after_detection_switches_container_api() -> None:
    """The upgrade case: a cache detected as 25.10 must follow a TrueNAS
    upgrade to 26.0 once the caller reports it."""
    async with _version_server({"version": "TrueNAS-25.10.0"}) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_container()
            state.set_version((26, 0))
            await state.get_container()

    assert _version_gated_calls(server) == [
        "system.info",
        "virt.instance.query",
        "container.query",
    ]


async def test_set_version_none_makes_next_get_container_detect_again() -> None:
    async with _version_server({"version": "TrueNAS-25.10.0"}) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_container()
            server.responses["system.info"] = {"version": "TrueNAS-26.1.0"}
            state.set_version(None)
            await state.get_container()

    assert _version_gated_calls(server) == [
        "system.info",
        "virt.instance.query",
        "system.info",
        "container.query",
    ]
    assert state._version == (26, 1)


@pytest.mark.parametrize("cached", [None, (25, 10)], ids=["empty", "cached"])
@pytest.mark.parametrize(
    "invalid",
    [
        (0, 0),
        (26,),
        (26, 0, 1),
        (-1, 0),
        (26, -1),
        ("26", 0),
        (True, 0),
        (26, True),
        (True, True),
        (26.0, 0),
        "26.0",
        [26, 0],
    ],
    ids=repr,
)
def test_set_version_rejects_invalid_value_and_keeps_cache(
    invalid: Any, cached: tuple[int, int] | None
) -> None:
    state = TrueNASState(TrueNASClient("truenas.local", API_KEY))
    state.set_version(cached)

    with pytest.raises(ValueError, match="version"):
        state.set_version(invalid)

    assert state._version == cached


def test_set_version_stores_a_plain_tuple() -> None:
    class Version(NamedTuple):
        major: int
        minor: int

    state = TrueNASState(TrueNASClient("truenas.local", API_KEY))
    state.set_version(Version(26, 0))

    assert type(state._version) is tuple
    assert state._version == (26, 0)


class _LyingInt(int):
    """An ``int`` whose own conversion and equality disagree with its value."""

    def __int__(self) -> int:
        return 99

    def __eq__(self, other: object) -> bool:
        return False

    __hash__ = int.__hash__


class _LyingTuple(tuple):
    """A tuple whose indexing, iteration and length disagree with its content."""

    def __getitem__(self, index: Any) -> Any:
        return 99

    def __iter__(self) -> Any:
        return iter((99, 99))

    def __len__(self) -> int:
        raise RuntimeError("the length of the subclass must not be asked")


def test_set_version_stores_the_value_not_the_subclass_behaviour() -> None:
    state = TrueNASState(TrueNASClient("truenas.local", API_KEY))
    state.set_version((_LyingInt(26), _LyingInt(0)))

    assert state._version == (26, 0)
    assert [type(part) for part in state._version] == [int, int]


def test_set_version_reads_a_tuple_subclass_from_its_storage() -> None:
    state = TrueNASState(TrueNASClient("truenas.local", API_KEY))
    state.set_version(_LyingTuple((26, 0)))

    assert state._version == (26, 0)


@pytest.mark.parametrize(
    "invalid",
    [
        pytest.param((0, 0), id="unknown-version"),
        pytest.param((-1, 26), id="negative-part"),
    ],
)
def test_set_version_rejects_an_invalid_version_in_disguise(
    invalid: tuple[int, int],
) -> None:
    state = TrueNASState(TrueNASClient("truenas.local", API_KEY))
    state.set_version((26, 0))
    disguised = tuple(_LyingInt(part) for part in invalid)

    with pytest.raises(ValueError, match="version must be"):
        state.set_version(disguised)
    assert state._version == (26, 0)


def _spoofing(reported: type) -> Any:
    """An object that reports ``reported`` as its ``__class__``."""

    class Spoof:
        @property
        def __class__(self) -> Any:
            return reported

    return Spoof()


@pytest.mark.parametrize(
    "invalid",
    [
        pytest.param(_spoofing(tuple), id="value"),
        pytest.param((_spoofing(int), 0), id="first-part"),
        pytest.param((26, _spoofing(int)), id="second-part"),
    ],
)
def test_set_version_rejects_an_object_that_spoofs_its_class(invalid: Any) -> None:
    state = TrueNASState(TrueNASClient("truenas.local", API_KEY))
    state.set_version((26, 0))

    with pytest.raises(ValueError, match="version must be"):
        state.set_version(invalid)
    assert state._version == (26, 0)


class _BrokenRepr:
    def __repr__(self) -> str:
        raise RuntimeError("the repr of the rejected value must not escape")


@pytest.mark.parametrize(
    "invalid",
    [
        pytest.param(_BrokenRepr(), id="value"),
        pytest.param((_BrokenRepr(), 0), id="part"),
    ],
)
def test_set_version_rejects_a_value_whose_repr_raises(invalid: Any) -> None:
    state = TrueNASState(TrueNASClient("truenas.local", API_KEY))
    state.set_version((26, 0))

    with pytest.raises(ValueError, match="version must be") as excinfo:
        state.set_version(invalid)
    assert "unrepresentable" in str(excinfo.value)
    assert state._version == (26, 0)


def _state_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.name == "aiotruenas.domain.state"]


def _recoveries(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r
        for r in _state_records(caplog)
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]


def test_set_version_logs_no_recovery_without_a_failing_state(
    caplog: pytest.LogCaptureFixture,
) -> None:
    state = TrueNASState(TrueNASClient("truenas.local", API_KEY))
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        state.set_version((26, 0))
        state.set_version((26, 0))
        state.set_version(None)

    assert not _state_records(caplog)


async def test_set_version_resolves_failing_version_detection_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A valid version ends a pending failing state of the version detection
    (one "recovered" line, like ``get_systeminfo()``); ``None`` and an
    invalid value leave it."""
    async with _version_server(None) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_container()
                state.set_version(None)
                with pytest.raises(ValueError, match="version"):
                    state.set_version((0, 0))
                assert not _recoveries(caplog)
                assert state._fallback_failing.get("detect_version")

                state.set_version((26, 0))
                state.set_version((26, 0))
                await state.get_container()

    warnings = [r for r in _state_records(caplog) if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert len(_recoveries(caplog)) == 1
    assert not state._fallback_failing.get("detect_version")
    assert _version_gated_calls(server) == [
        "system.info",
        "virt.instance.query",
        "container.query",
    ]


@pytest.mark.parametrize(
    "answer",
    [{"version": "TrueNAS-25.10.0"}, None],
    ids=["valid-answer", "malformed-answer"],
)
async def test_set_version_during_pending_detection_wins_over_the_answer(
    answer: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """``set_version()`` runs while the lazy detection waits for
    ``system.info``: the older answer must neither overwrite the cache nor
    pick the API (nor, if malformed, warn)."""
    release = asyncio.Event()

    async def system_info(params: list) -> Any:
        await release.wait()
        return answer

    async with _version_server(system_info) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                task = asyncio.ensure_future(state.get_container())
                try:
                    await asyncio.wait_for(server.request_seen["system.info"].wait(), 5)
                    state.set_version((26, 0))
                finally:
                    release.set()
                await asyncio.wait_for(task, 5)

    assert _version_gated_calls(server) == ["system.info", "container.query"]
    assert state._version == (26, 0)
    assert not state._fallback_failing.get("detect_version")
    assert not [r for r in _state_records(caplog) if r.levelno >= logging.WARNING]


_SYSTEM_INFO_ERROR = {"error": {"code": -32000, "message": "boom"}}


async def test_set_version_during_pending_detection_survives_a_failing_call(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The ``system.info`` call raises, but ``set_version()`` supplied a
    usable version while it waited: ``get_container()`` must use it instead
    of failing, and the skipped error stays visible at DEBUG."""
    release = asyncio.Event()

    async def system_info(params: list) -> Any:
        await release.wait()
        return _SYSTEM_INFO_ERROR

    async with _version_server(system_info) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                task = asyncio.ensure_future(state.get_container())
                try:
                    await asyncio.wait_for(server.request_seen["system.info"].wait(), 5)
                    state.set_version((26, 0))
                finally:
                    release.set()
                await asyncio.wait_for(task, 5)

    assert _version_gated_calls(server) == ["system.info", "container.query"]
    debug = [r for r in _state_records(caplog) if r.levelno == logging.DEBUG]
    assert any(
        "version set meanwhile" in r.getMessage() and "boom" in r.getMessage()
        for r in debug
    )
    assert not [r for r in _state_records(caplog) if r.levelno >= logging.WARNING]


async def test_set_version_none_during_pending_detection_still_raises_the_error() -> (
    None
):
    """A version set and cleared again while the call waits leaves nothing to
    fall back on, so the error of the ``system.info`` call propagates."""
    release = asyncio.Event()

    async def system_info(params: list) -> Any:
        await release.wait()
        return _SYSTEM_INFO_ERROR

    async with _version_server(system_info) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            task = asyncio.ensure_future(state.get_container())
            try:
                await asyncio.wait_for(server.request_seen["system.info"].wait(), 5)
                state.set_version((26, 0))
                state.set_version(None)
            finally:
                release.set()
            with pytest.raises(TrueNASCallError):
                await asyncio.wait_for(task, 5)

    assert _version_gated_calls(server) == ["system.info"]
    assert state._version is None


async def test_failing_detection_call_still_raises_without_a_version() -> None:
    """With nothing set meanwhile, an error of the ``system.info`` call
    propagates as before, and no API query follows."""
    async with _version_server(_SYSTEM_INFO_ERROR) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with pytest.raises(TrueNASCallError):
                await state.get_container()

    assert _version_gated_calls(server) == ["system.info"]
    assert state._version is None


async def test_set_version_none_during_pending_detection_keeps_the_answer() -> None:
    """Clearing the cache while the detection waits is a no-op: its answer is
    a fresh detection and is cached (documented on ``set_version()``)."""
    release = asyncio.Event()

    async def system_info(params: list) -> Any:
        await release.wait()
        return {"version": "TrueNAS-25.10.0"}

    async with _version_server(system_info) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            task = asyncio.ensure_future(state.get_container())
            try:
                await asyncio.wait_for(server.request_seen["system.info"].wait(), 5)
                state.set_version(None)
            finally:
                release.set()
            await asyncio.wait_for(task, 5)

    assert _version_gated_calls(server) == ["system.info", "virt.instance.query"]
    assert state._version == (25, 10)


_PENDING_SYSTEM_INFO = {
    "version": "TrueNAS-25.10.0",
    "hostname": "truenas",
    "system_manufacturer": "iXsystems",
    "system_product": "TrueNAS Mini",
}


_REJECTED = (0, 0)  # set_version() raises ValueError for it


async def _get_systeminfo_with(
    answer: Any,
    *actions: tuple[int, int] | None,
    before: tuple[int, int] | None = None,
) -> tuple[TrueNASState, dict[str, Any]]:
    """Run ``get_systeminfo()`` while it waits for ``system.info``, calling
    ``set_version()`` with each of ``actions`` meanwhile (``before``, if
    given, is set first, ahead of the call)."""
    release = asyncio.Event()

    async def system_info(params: list) -> Any:
        await release.wait()
        return answer

    async with _version_server(system_info) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            if before is not None:
                state.set_version(before)
            task = asyncio.ensure_future(state.get_systeminfo())
            try:
                await asyncio.wait_for(server.request_seen["system.info"].wait(), 5)
                for version in actions:
                    if version == _REJECTED:
                        with pytest.raises(ValueError):
                            state.set_version(version)
                    else:
                        state.set_version(version)
            finally:
                release.set()
            result = await asyncio.wait_for(task, 5)
    return state, result


async def test_set_version_during_pending_get_systeminfo_wins_over_the_answer(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """``set_version()`` runs while ``get_systeminfo()`` waits for
    ``system.info``: the older answer must not overwrite the version, but
    the rest of it is applied."""
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        state, result = await _get_systeminfo_with(_PENDING_SYSTEM_INFO, (26, 0))

    assert state._version == (26, 0)
    assert result["hostname"] == "truenas"
    assert not state._fallback_failing.get("detect_version")
    assert not [r for r in _state_records(caplog) if r.levelno >= logging.WARNING]
    assert any(
        "Ignoring the 'system.info' version" in r.getMessage()
        for r in _state_records(caplog)
        if r.levelno == logging.DEBUG
    )


async def test_get_systeminfo_replaces_a_version_set_before_the_call() -> None:
    """Only a version set *while* the call waits is protected: one set
    earlier is an older fact than the answer that follows it."""
    async with _version_server(_PENDING_SYSTEM_INFO) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            state.set_version((26, 0))
            await state.get_systeminfo()

    assert state._version == (25, 10)


async def test_set_version_none_during_pending_get_systeminfo_keeps_the_answer() -> (
    None
):
    """Clearing the cache while the call waits asks for a fresh detection,
    and the answer is one (like the lazy detection, documented on
    ``set_version()``)."""
    state, _ = await _get_systeminfo_with(_PENDING_SYSTEM_INFO, None, before=(26, 0))

    assert state._version == (25, 10)


async def test_set_version_then_none_during_pending_get_systeminfo_stays_cleared() -> (
    None
):
    """A version set and cleared again while the call waits still counts as
    a newer word than the answer: the cache stays cleared and the next
    ``get_container()`` detects the version on its own."""
    state, result = await _get_systeminfo_with(_PENDING_SYSTEM_INFO, (26, 0), None)

    assert state._version is None
    assert result["hostname"] == "truenas"


async def test_set_version_then_none_during_pending_get_systeminfo_does_not_warn(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The skipped answer's unparsable ``version`` has nothing left to warn
    about: the caller cleared the cache, and the next detection reports
    on its own."""
    answer = {**_PENDING_SYSTEM_INFO, "version": "unparsable"}
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        state, result = await _get_systeminfo_with(answer, (26, 0), None)

    assert state._version is None
    assert result["hostname"] == "truenas"
    assert not state._fallback_failing.get("detect_version")
    assert not [r for r in _state_records(caplog) if r.levelno >= logging.WARNING]


async def test_rejected_set_version_during_pending_get_systeminfo_keeps_answer() -> (
    None
):
    """A value ``set_version()`` rejects supplies no version, so it must not
    make the pending answer skip its own."""
    state, _ = await _get_systeminfo_with(_PENDING_SYSTEM_INFO, _REJECTED)

    assert state._version == (25, 10)


async def test_last_set_version_during_pending_get_systeminfo_wins() -> None:
    state, _ = await _get_systeminfo_with(_PENDING_SYSTEM_INFO, (26, 0), (26, 1))

    assert state._version == (26, 1)


async def test_set_version_during_pending_get_systeminfo_after_an_earlier_one() -> None:
    """The counter keeps counting: a version set while the call waits is
    detected even if one was set before the call as well."""
    state, _ = await _get_systeminfo_with(_PENDING_SYSTEM_INFO, (26, 1), before=(26, 0))

    assert state._version == (26, 1)


async def test_none_during_pending_get_systeminfo_still_warns_on_unparsable_version(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A plain clear leaves the answer's version in play, so an unparsable
    one is reported as the failed detection it is."""
    answer = {**_PENDING_SYSTEM_INFO, "version": "unparsable"}
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        state, _ = await _get_systeminfo_with(answer, None, before=(26, 0))

    assert state._version is None
    assert state._fallback_failing.get("detect_version")
    assert [r for r in _state_records(caplog) if r.levelno == logging.WARNING]


async def test_get_systeminfo_waiting_for_the_lock_reads_the_version_after_it() -> None:
    """A version set while another ``get_systeminfo()`` holds the lock is
    older than the request of the call that waits for it, so that call's
    answer replaces it."""
    release = asyncio.Event()

    async def system_info(params: list) -> Any:
        await release.wait()
        return _PENDING_SYSTEM_INFO

    async with _version_server(system_info) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            first = asyncio.ensure_future(state.get_systeminfo())
            second = asyncio.ensure_future(state.get_systeminfo())
            try:
                await asyncio.wait_for(server.request_seen["system.info"].wait(), 5)
                state.set_version((26, 0))
            finally:
                release.set()
            await asyncio.wait_for(asyncio.gather(first, second), 5)

    assert state._version == (25, 10)


async def test_get_app_derives_running_and_catalog_update_available() -> None:
    raw_apps = [
        {
            "id": "syncthing",
            "name": "syncthing",
            "version": "1.0.0",
            "custom_app": False,
            "upgrade_available": True,
            "image_updates_available": False,
            "state": "RUNNING",
        }
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"app.query": raw_apps},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_app()

    assert result["syncthing"]["running"] is True
    assert result["syncthing"]["update_available"] is True


async def test_get_app_ignores_image_updates_for_non_custom_apps() -> None:
    raw_apps = [
        {
            "id": "syncthing",
            "custom_app": False,
            "upgrade_available": False,
            "image_updates_available": True,
            "state": "STOPPED",
        }
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"app.query": raw_apps},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_app()

    assert result["syncthing"]["running"] is False
    assert result["syncthing"]["update_available"] is False


async def test_get_app_honors_image_updates_for_custom_apps() -> None:
    raw_apps = [
        {
            "id": "custom1",
            "custom_app": True,
            "upgrade_available": False,
            "image_updates_available": True,
            "state": "RUNNING",
        }
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"app.query": raw_apps},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_app()

    assert result["custom1"]["update_available"] is True


_CHANGELOG_URL = "https://github.com/syncthing/syncthing/releases"


@pytest.mark.parametrize(
    ("raw_app", "expected"),
    [
        ({"metadata": {"changelog_url": _CHANGELOG_URL}}, _CHANGELOG_URL),
        ({}, "unknown"),
        ({"metadata": None}, "unknown"),
        ({"metadata": {}}, "unknown"),
        ({"metadata": {"changelog_url": None}}, "unknown"),
        ({"metadata": {"changelog_url": ""}}, "unknown"),
        ({"metadata": {"changelog_url": 42}}, "unknown"),
        ({"metadata": {"changelog_url": [_CHANGELOG_URL]}}, "unknown"),
        (
            {"metadata": {"changelog_url": _CHANGELOG_URL.ljust(3000, "x")}},
            _CHANGELOG_URL.ljust(3000, "x"),
        ),
    ],
    ids=[
        "set",
        "no-metadata",
        "null-metadata",
        "no-key",
        "null-value",
        "empty-value",
        "number-value",
        "list-value",
        "long-url-kept-whole",
    ],
)
async def test_get_app_changelog_url(raw_app: dict, expected: str) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"app.query": [{"id": "syncthing", **raw_app}]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_app()

    assert result["syncthing"]["changelog_url"] == expected


@pytest.mark.parametrize(
    "later_app",
    [{}, {"metadata": {}}, {"metadata": {"changelog_url": None}}],
    ids=["no-metadata", "no-key", "null-value"],
)
async def test_get_app_drops_changelog_url_that_disappears(later_app: dict) -> None:
    first = {"id": "syncthing", "metadata": {"changelog_url": _CHANGELOG_URL}}
    responses = {"app.query": [first]}
    async with FakeTrueNASServer(valid_api_key=API_KEY, responses=responses) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            before = (await state.get_app())["syncthing"]["changelog_url"]
            server.responses["app.query"] = [{"id": "syncthing", **later_app}]
            after = (await state.get_app())["syncthing"]["changelog_url"]

    assert before == _CHANGELOG_URL
    assert after == "unknown"


async def test_get_certificates_keys_by_name_and_derives_days_until_expiry() -> None:
    raw_certificates = [
        {
            "id": 1,
            "name": "truenas_default",
            "cert_type": "CERTIFICATE",
            "common": "truenas.local",
            "until": "Fri Mar 26 00:59:59 2100",
            "expired": False,
            "renew_days": 10,
        }
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"certificate.query": raw_certificates},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_certificates()

    assert set(result.keys()) == {"truenas_default"}
    cert = result["truenas_default"]
    assert cert["id"] == 1
    assert cert["expired"] is False
    assert isinstance(cert["days_until_expiry"], int)
    assert cert["days_until_expiry"] > 0


async def test_get_certificates_sets_days_until_expiry_none_for_unparsable_until() -> (
    None
):
    raw_certificates = [{"id": 1, "name": "broken", "until": "not-a-date"}]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"certificate.query": raw_certificates},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_certificates()

    assert result["broken"]["days_until_expiry"] is None


async def test_get_certificates_keeps_previous_snapshot_on_malformed_query() -> None:
    raw_certificates = [{"id": 1, "name": "truenas_default", "expired": False}]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"certificate.query": raw_certificates},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_certificates()
            previous = state.ds["certificate"]

            server.responses["certificate.query"] = None
            result = await state.get_certificates()

    assert result is previous
    assert "truenas_default" in result


async def test_get_directoryservices_returns_empty_when_not_configured() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": {"service_type": None, "enable": False},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_directoryservices()

    assert result == {}


async def test_get_directoryservices_merges_config_and_status_and_derives_healthy() -> (
    None
):
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": {
                "id": 1,
                "service_type": "ACTIVEDIRECTORY",
                "enable": True,
                "enable_account_cache": True,
                "enable_dns_updates": True,
                "kerberos_realm": "EXAMPLE.COM",
                "configuration": {"domain": "example.com", "site": "Default-First"},
            },
            "directoryservices.status": {
                "status": "HEALTHY",
                "status_msg": None,
            },
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_directoryservices()

    entry = result[1]
    assert entry["type"] == "ACTIVEDIRECTORY"
    assert entry["domain"] == "example.com"
    assert entry["site"] == "Default-First"
    assert entry["status"] == "HEALTHY"
    assert entry["healthy"] is True


async def test_get_directoryservices_derives_unhealthy_from_faulted_status() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": {
                "id": 1,
                "service_type": "LDAP",
                "enable": True,
            },
            "directoryservices.status": {"status": "FAULTED"},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_directoryservices()

    assert result[1]["healthy"] is False


async def test_get_directoryservices_id_key_ignores_config_id() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": {
                "id": 42,
                "service_type": "LDAP",
                "enable": True,
            },
            "directoryservices.status": {"status": "HEALTHY"},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_directoryservices()

    assert 42 not in result
    assert result[1]["type"] == "LDAP"
    assert result[1]["healthy"] is True


async def test_get_directoryservices_keeps_previous_snapshot_on_malformed_config() -> (
    None
):
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": {
                "id": 1,
                "service_type": "LDAP",
                "enable": True,
            },
            "directoryservices.status": {"status": "HEALTHY"},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_directoryservices()
            previous = state.ds["directoryservices"]

            server.responses["directoryservices.config"] = None
            result = await state.get_directoryservices()

    assert result is previous
    assert result[1]["status"] == "HEALTHY"


async def test_get_directoryservices_keeps_previous_status_on_malformed_response() -> (
    None
):
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": {
                "id": 1,
                "service_type": "LDAP",
                "enable": True,
            },
            "directoryservices.status": {"status": "HEALTHY"},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_directoryservices()

            server.responses["directoryservices.status"] = None
            result = await state.get_directoryservices()

    assert result[1]["status"] == "HEALTHY"
    assert result[1]["healthy"] is True


async def test_get_directoryservices_keeps_previous_status_on_status_missing_key() -> (
    None
):
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": {
                "id": 1,
                "service_type": "LDAP",
                "enable": True,
            },
            "directoryservices.status": {"status": "HEALTHY"},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_directoryservices()

            server.responses["directoryservices.status"] = {}
            result = await state.get_directoryservices()

    assert result[1]["status"] == "HEALTHY"
    assert result[1]["healthy"] is True


@pytest.mark.parametrize("invalid_status", [None, [], ""])
async def test_get_directoryservices_keeps_previous_status_on_invalid_status_value(
    invalid_status: Any,
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": {
                "id": 1,
                "service_type": "LDAP",
                "enable": True,
            },
            "directoryservices.status": {"status": "HEALTHY"},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_directoryservices()

            server.responses["directoryservices.status"] = {"status": invalid_status}
            result = await state.get_directoryservices()

    assert result[1]["status"] == "HEALTHY"
    assert result[1]["healthy"] is True


async def test_get_directoryservices_logs_warning_when_config_is_malformed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A malformed ``directoryservices.config`` response must surface a
    warning and clear it again once the endpoint recovers.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": {
                "id": 1,
                "service_type": "LDAP",
                "enable": True,
            },
            "directoryservices.status": {"status": "HEALTHY"},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_directoryservices()

                server.responses["directoryservices.config"] = None
                await state.get_directoryservices()

                server.responses["directoryservices.config"] = {
                    "id": 1,
                    "service_type": "LDAP",
                    "enable": True,
                }
                await state.get_directoryservices()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "directoryservices.config" in warnings[0].getMessage()
    assert len(recoveries) == 1


async def test_get_directoryservices_logs_warning_when_status_is_malformed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A malformed ``directoryservices.status`` response must surface a
    warning and clear it again once the endpoint recovers -- tracked
    separately from ``directoryservices.config``'s own failing flag.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": {
                "id": 1,
                "service_type": "LDAP",
                "enable": True,
            },
            "directoryservices.status": {"status": "HEALTHY"},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_directoryservices()

                server.responses["directoryservices.status"] = None
                await state.get_directoryservices()

                server.responses["directoryservices.status"] = {"status": "HEALTHY"}
                await state.get_directoryservices()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "directoryservices.status" in warnings[0].getMessage()
    assert len(recoveries) == 1


_DS_LDAP_CONFIG = {"id": 1, "service_type": "LDAP", "enable": True}
#: As TrueNAS 25.10.8 answers an unknown method: -32601, no data/errname.
_DS_CODE_ONLY = {"error": {"code": -32601, "message": "Method does not exist"}}
#: Only the errname says "no such method"; the code is a generic one.
_DS_ERRNAME_ONLY = {
    "error": {
        "code": -32603,
        "message": "Method does not exist",
        "data": {"error": 22, "errname": "ENOMETHOD", "reason": None},
    }
}
_DS_EACCES = {
    "error": {
        "code": -32603,
        "message": "Not authorized",
        "data": {"error": 13, "errname": "EACCES", "reason": None},
    }
}
_DS_NOT_AVAILABLE = "not available on this TrueNAS release"


def _ds_state_records(
    caplog: pytest.LogCaptureFixture, level: int
) -> list[logging.LogRecord]:
    return [
        r
        for r in caplog.records
        if r.name == "aiotruenas.domain.state" and r.levelno == level
    ]


def _ds_state_problems(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    """WARNING/ERROR records of the state module (the client's own connection
    teardown warning is not what these tests are about).
    """
    return [
        r
        for r in caplog.records
        if r.name == "aiotruenas.domain.state" and r.levelno >= logging.WARNING
    ]


@pytest.mark.parametrize("missing", [_DS_CODE_ONLY, _DS_ERRNAME_ONLY])
async def test_get_directoryservices_returns_empty_when_method_is_missing(
    missing: dict[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    """A TrueNAS without ``directoryservices.config`` (reported on 25.04) is
    "not configured": no raise, no warning, and not a stale value.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"directoryservices.config": missing},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                result = await state.get_directoryservices()

    assert result == {}
    assert result is state.ds["directoryservices"]
    assert "directoryservices" not in state.stale_endpoints
    assert not _ds_state_problems(caplog)


async def test_get_directoryservices_debug_log_does_not_echo_remote_text(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The server's message is remote input: no raw newline from it reaches
    the DEBUG line.
    """
    forged = {
        "error": {"code": -32601, "message": "Method does not exist\nFORGED entry"}
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"directoryservices.config": forged}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_directoryservices()

    messages = [
        r.getMessage()
        for r in _ds_state_records(caplog, logging.DEBUG)
        if _DS_NOT_AVAILABLE in r.getMessage()
    ]
    assert len(messages) == 1
    assert "\n" not in messages[0]
    assert "FORGED" not in messages[0]
    assert "-32601" in messages[0]


@pytest.mark.parametrize(
    ("other_error", "code", "errname"),
    [
        (_DS_EACCES, -32603, "EACCES"),
        # Neither -32601 nor an errname: must not count as "method missing".
        ({"error": {"code": -32603, "message": "Internal error"}}, -32603, None),
    ],
)
async def test_get_directoryservices_reraises_other_call_errors(
    other_error: dict[str, Any], code: int, errname: str | None
) -> None:
    """EACCES and friends stay visible, and the previous snapshot survives."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": _DS_LDAP_CONFIG,
            "directoryservices.status": {"status": "HEALTHY"},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_directoryservices()
            previous = state.ds["directoryservices"]
            snapshot = copy.deepcopy(previous)

            server.responses["directoryservices.config"] = other_error
            with pytest.raises(TrueNASCallError) as excinfo:
                await state.get_directoryservices()

    assert excinfo.value.code == code
    assert excinfo.value.errname == errname
    assert state.ds["directoryservices"] is previous
    assert state.ds["directoryservices"] == snapshot
    assert snapshot[1]["healthy"] is True
    assert "directoryservices" not in state.stale_endpoints


@pytest.mark.parametrize("broken_key", ["config", "status"])
async def test_get_directoryservices_method_gone_clears_data_and_failing_flags(
    broken_key: str,
) -> None:
    """Data first, then the method disappears: the map is emptied and a
    failing flag left by a malformed response does not keep it stale.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": _DS_LDAP_CONFIG,
            "directoryservices.status": {"status": "HEALTHY"},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            assert (await state.get_directoryservices())[1]["healthy"] is True

            server.responses[f"directoryservices.{broken_key}"] = None
            await state.get_directoryservices()
            assert "directoryservices" in state.stale_endpoints

            server.responses["directoryservices.config"] = _DS_CODE_ONLY
            result = await state.get_directoryservices()

    assert result == {}
    assert result is state.ds["directoryservices"]
    assert "directoryservices" not in state.stale_endpoints


async def test_get_directoryservices_missing_method_logs_once_but_retries(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """One DEBUG line, no WARNING/ERROR -- yet every poll tries the call."""
    calls: list[str] = []
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": _recording(
                calls, "directoryservices.config", _DS_CODE_ONLY
            )
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_directoryservices()
                await state.get_directoryservices()

    assert calls == ["directoryservices.config"] * 2
    debug = _ds_state_records(caplog, logging.DEBUG)
    assert [r for r in debug if _DS_NOT_AVAILABLE in r.getMessage()]
    assert len(debug) == 1
    assert not _ds_state_problems(caplog)


async def test_get_directoryservices_picks_up_method_after_upgrade(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The "unsupported" state is not remembered: once the method answers it
    is used again, and the DEBUG line re-arms for a later disappearance.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"directoryservices.config": _DS_CODE_ONLY},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                assert await state.get_directoryservices() == {}

                server.responses["directoryservices.config"] = _DS_LDAP_CONFIG
                server.responses["directoryservices.status"] = {"status": "HEALTHY"}
                upgraded = await state.get_directoryservices()
                assert upgraded[1]["type"] == "LDAP"
                assert upgraded[1]["healthy"] is True
                assert "directoryservices" not in state.stale_endpoints

                server.responses["directoryservices.config"] = _DS_CODE_ONLY
                assert await state.get_directoryservices() == {}

    not_available = [
        r
        for r in _ds_state_records(caplog, logging.DEBUG)
        if _DS_NOT_AVAILABLE in r.getMessage()
    ]
    assert len(not_available) == 2


@pytest.mark.parametrize("missing", [_DS_CODE_ONLY, _DS_ERRNAME_ONLY])
async def test_get_directoryservices_missing_status_method_is_raised(
    missing: dict[str, Any],
) -> None:
    """Only ``directoryservices.config`` is optional: with a config in place,
    a missing ``directoryservices.status`` is a real error and the previous
    snapshot stays untouched.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": _DS_LDAP_CONFIG,
            "directoryservices.status": {"status": "HEALTHY"},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_directoryservices()
            previous = state.ds["directoryservices"]
            snapshot = copy.deepcopy(previous)

            server.responses["directoryservices.status"] = missing
            with pytest.raises(TrueNASCallError):
                await state.get_directoryservices()

    assert state.ds["directoryservices"] is previous
    assert state.ds["directoryservices"] == snapshot
    assert "directoryservices" not in state.stale_endpoints


async def test_get_alerts_excludes_dismissed_and_aggregates_by_level() -> None:
    raw_alerts = [
        {
            "uuid": "a1",
            "level": "CRITICAL",
            "klass": "PoolStatus",
            "title": "Pool degraded",
            "formatted": "Pool tank is degraded",
            "dismissed": False,
        },
        {
            "uuid": "a2",
            "level": "WARNING",
            "klass": "CertificateExpiry",
            "title": "Certificate expiring",
            "formatted": "Certificate expiring soon",
            "dismissed": False,
        },
        {
            "uuid": "a3",
            "level": "INFO",
            "klass": "Update",
            "title": "Update available",
            "formatted": "An update is available",
            "dismissed": True,
        },
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"alert.list": raw_alerts},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_alerts()

    assert result["count"] == 2
    assert result["critical"] == 1
    assert result["warning"] == 1
    assert result["info"] == 0
    assert result["uuids"] == ["a1", "a2"]
    assert result["messages"] == ["Pool tank is degraded", "Certificate expiring soon"]
    assert result["disk_issues"] is True


async def test_get_alerts_disk_issues_false_without_disk_pool_or_smart_match() -> None:
    raw_alerts = [
        {
            "uuid": "a1",
            "level": "INFO",
            "klass": "Update",
            "title": "Update available",
            "formatted": "An update is available",
            "dismissed": False,
        }
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"alert.list": raw_alerts},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_alerts()

    assert result["disk_issues"] is False


async def test_get_alerts_disk_issues_true_for_title_or_klass_cross_matches() -> None:
    raw_alerts = [
        {
            "uuid": "a1",
            "level": "WARNING",
            "klass": "SmartTest",
            "title": "Something failed",
            "formatted": "SMART self-test failed",
            "dismissed": False,
        },
        {
            "uuid": "a2",
            "level": "WARNING",
            "klass": "Hardware",
            "title": "Disk removed",
            "formatted": "Disk was removed",
            "dismissed": False,
        },
    ]
    for alert in raw_alerts:
        async with FakeTrueNASServer(
            valid_api_key=API_KEY,
            responses={"alert.list": [alert]},
        ) as server:
            async with make_client(server) as client:
                await client.connect()
                state = TrueNASState(client)
                result = await state.get_alerts()

        assert result["disk_issues"] is True


def _disk_alert(
    uuid: str, *, klass: str, title: str, level: str | None = "WARNING"
) -> dict[str, Any]:
    """Build one active ``alert.list`` entry; ``level=None`` leaves the key out."""
    alert: dict[str, Any] = {
        "uuid": uuid,
        "klass": klass,
        "title": title,
        "formatted": f"{title} ({uuid})",
        "dismissed": False,
    }
    if level is not None:
        alert["level"] = level
    return alert


_POOL_UPGRADED = {
    "klass": "PoolUpgraded",
    "title": "New Feature Flags Are Available for Pool",
}
_POOL_NOT_HEALTHY = {"klass": "VolumeStatus", "title": "Pool Status Is Not Healthy"}
_SMART_FAILED_SELFTEST = {"klass": "SMARTFailedSelfTest", "title": "Failed Selftest"}


async def test_get_alerts_pool_upgraded_notice_is_no_disk_issue() -> None:
    """kayl-codes/homeassistant-truenas#267: one NOTICE per pool after an upgrade."""
    raw_alerts = [
        _disk_alert("u1", level="NOTICE", **_POOL_UPGRADED),
        _disk_alert("u2", level="NOTICE", **_POOL_UPGRADED),
    ]

    result = await _fetch_alerts(raw_alerts)

    assert result["disk_issues"] is False
    # Only the flag changes: the alert still counts everywhere else.
    assert result["count"] == 2
    assert result["notice"] == 2
    assert result["levels"] == ["NOTICE", "NOTICE"]
    assert result["highest_level"] == "NOTICE"
    assert result["uuids"] == ["u1", "u2"]
    assert result["messages"] == [
        f"{_POOL_UPGRADED['title']} (u1)",
        f"{_POOL_UPGRADED['title']} (u2)",
    ]


@pytest.mark.parametrize(
    ("level", "reported_level"),
    [
        ("WARNING", "WARNING"),
        ("CRITICAL", "CRITICAL"),
        # Missing or unrecognized: the class exemption still applies, even
        # though such a level alone would not hide a disk alert.
        (None, "UNKNOWN"),
        ("BOGUS", "UNKNOWN"),
    ],
)
async def test_get_alerts_pool_upgraded_is_no_disk_issue_at_any_level(
    level: str | None, reported_level: str
) -> None:
    """The class is exempt by name, not only through its NOTICE level."""
    raw_alerts = [_disk_alert("u1", level=level, **_POOL_UPGRADED)]

    result = await _fetch_alerts(raw_alerts)

    assert result["disk_issues"] is False
    assert result["levels"] == [reported_level]
    assert result[reported_level.lower()] == 1
    assert result["highest_level"] == reported_level


@pytest.mark.parametrize("level", ["INFO", "NOTICE"])
@pytest.mark.parametrize(
    ("klass", "title"),
    [
        ("ZpoolCapacityNotice", "Pool Space Usage Is Above 85%"),
        ("Hardware", "Disk replaced"),
        ("Update", "SMART data refreshed"),
    ],
)
async def test_get_alerts_info_and_notice_never_flag_disk_issues(
    level: str, klass: str, title: str
) -> None:
    result = await _fetch_alerts(
        [_disk_alert("u1", klass=klass, title=title, level=level)]
    )

    assert result["disk_issues"] is False
    assert result["count"] == 1
    assert result[level.lower()] == 1
    assert result["levels"] == [level]
    assert result["highest_level"] == level


@pytest.mark.parametrize(
    "level", ["WARNING", "ERROR", "CRITICAL", "ALERT", "EMERGENCY"]
)
async def test_get_alerts_degraded_pool_flags_disk_issues_from_warning_up(
    level: str,
) -> None:
    result = await _fetch_alerts([_disk_alert("u1", level=level, **_POOL_NOT_HEALTHY)])

    assert result["disk_issues"] is True
    assert result["highest_level"] == level


async def test_get_alerts_smart_failure_flags_disk_issues() -> None:
    result = await _fetch_alerts([_disk_alert("u1", **_SMART_FAILED_SELFTEST)])

    assert result["disk_issues"] is True


@pytest.mark.parametrize("level", [None, "BOGUS", "notice", 3, ["NOTICE"]])
async def test_get_alerts_unknown_level_still_flags_disk_issues(level: Any) -> None:
    """An unrecognized level must not hide a possible disk problem."""
    alert = _disk_alert("u1", level=None, **_POOL_NOT_HEALTHY)
    if level is not None:
        alert["level"] = level

    result = await _fetch_alerts([alert])

    assert result["disk_issues"] is True
    assert result["unknown"] == 1
    assert result["levels"] == ["UNKNOWN"]
    assert result["highest_level"] == "UNKNOWN"


async def test_get_alerts_pool_upgraded_next_to_real_disk_alert_flags_disk_issues() -> (
    None
):
    raw_alerts = [
        _disk_alert("u1", level="NOTICE", **_POOL_UPGRADED),
        _disk_alert("u2", **_SMART_FAILED_SELFTEST),
    ]

    result = await _fetch_alerts(raw_alerts)

    assert result["disk_issues"] is True
    assert result["count"] == 2
    assert result["levels"] == ["NOTICE", "WARNING"]


async def test_get_alerts_keeps_previous_state_on_malformed_response() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"alert.list": [{"uuid": "a1", "level": "CRITICAL"}]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_alerts()
            previous_alerts = state.ds["alerts"]

            server.responses["alert.list"] = None
            result = await state.get_alerts()

    assert result is previous_alerts
    assert state.ds["alerts"] is previous_alerts


@pytest.mark.parametrize("malformed_alert_list", [[None], [{}]])
async def test_get_alerts_keeps_previous_state_on_unusable_entries(
    malformed_alert_list: list[Any],
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"alert.list": [{"uuid": "a1", "level": "CRITICAL"}]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_alerts()
            previous_alerts = state.ds["alerts"]

            server.responses["alert.list"] = malformed_alert_list
            result = await state.get_alerts()

    assert result is previous_alerts
    assert state.ds["alerts"] is previous_alerts


async def test_get_alerts_logs_warning_across_both_failure_modes(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Both ``alert.list`` failure branches -- a non-list response and a
    list with no usable entries -- share one failing/recovered key, so
    switching between them must not double-warn, and a single recovery
    must clear the flag regardless of which failure mode was active last.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"alert.list": [{"uuid": "a1", "level": "CRITICAL"}]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_alerts()

                server.responses["alert.list"] = None
                await state.get_alerts()

                server.responses["alert.list"] = [{}]
                await state.get_alerts()

                server.responses["alert.list"] = [{"uuid": "a1", "level": "CRITICAL"}]
                await state.get_alerts()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "alert.list" in warnings[0].getMessage()
    assert len(recoveries) == 1


_ALL_ALERT_LEVELS = (
    "INFO",
    "NOTICE",
    "WARNING",
    "ERROR",
    "CRITICAL",
    "ALERT",
    "EMERGENCY",
)
_ALERT_COUNTER_KEYS = (*(level.lower() for level in _ALL_ALERT_LEVELS), "unknown")
_NEW_ALERT_KEYS = (
    "notice",
    "error",
    "alert",
    "emergency",
    "unknown",
    "levels",
    "highest_level",
)


async def _fetch_alerts(raw_alerts: Any) -> dict[str, Any]:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"alert.list": raw_alerts},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            return await TrueNASState(client).get_alerts()


async def test_get_alerts_counts_every_truenas_level() -> None:
    raw_alerts = [
        {"uuid": f"u{i}", "level": level, "formatted": level}
        for i, level in enumerate(_ALL_ALERT_LEVELS)
    ]
    # A second CRITICAL plus a dismissed EMERGENCY, which must not count.
    raw_alerts.extend(
        [
            {"uuid": "c2", "level": "CRITICAL", "formatted": "c2"},
            {"uuid": "d1", "level": "EMERGENCY", "formatted": "d1", "dismissed": True},
        ]
    )

    result = await _fetch_alerts(raw_alerts)

    assert result["count"] == 8
    expected = {level.lower(): 1 for level in _ALL_ALERT_LEVELS} | {
        "critical": 2,
        "unknown": 0,
    }
    assert {key: result[key] for key in expected} == expected
    assert result["highest_level"] == "EMERGENCY"


@pytest.mark.parametrize(
    ("levels", "expected_highest"),
    [
        # Every adjacent pair in both orders pins the full severity order.
        *(
            (pair, higher)
            for lower, higher in itertools.pairwise(_ALL_ALERT_LEVELS)
            for pair in ([lower, higher], [higher, lower])
        ),
        # Lexicographic max() would pick WARNING here.
        (["WARNING", "ERROR", "NOTICE"], "ERROR"),
    ],
)
async def test_get_alerts_highest_level_follows_truenas_severity_order(
    levels: list[str], expected_highest: str
) -> None:
    raw_alerts = [{"uuid": f"u{i}", "level": lvl} for i, lvl in enumerate(levels)]

    result = await _fetch_alerts(raw_alerts)

    assert result["highest_level"] == expected_highest


async def test_get_alerts_highest_level_none_without_active_alerts() -> None:
    result = await _fetch_alerts([])
    assert result["count"] == 0
    assert result["highest_level"] is None
    assert result["levels"] == []

    only_dismissed = [{"uuid": "a1", "level": "EMERGENCY", "dismissed": True}]
    result = await _fetch_alerts(only_dismissed)
    assert result["count"] == 0
    assert result["emergency"] == 0
    assert result["highest_level"] is None
    assert result["levels"] == []


async def test_get_alerts_unknown_or_missing_level_never_outranks_known() -> None:
    raw_alerts = [
        {"uuid": "a1", "level": "BOGUS", "formatted": "bogus"},
        {"uuid": "a2", "formatted": "missing"},
        {"uuid": "a3", "level": ["CRITICAL"], "formatted": "unhashable"},
        # Matching is exact, as for the pre-existing counters.
        {"uuid": "a4", "level": "critical", "formatted": "lower-case"},
        {"uuid": "a5", "level": "INFO", "formatted": "info"},
    ]

    result = await _fetch_alerts(raw_alerts)

    assert result["count"] == 5
    assert result["levels"] == ["UNKNOWN"] * 4 + ["INFO"]
    assert result["highest_level"] == "INFO"
    expected = dict.fromkeys(_ALERT_COUNTER_KEYS, 0) | {"info": 1, "unknown": 4}
    assert {key: result[key] for key in expected} == expected


async def test_get_alerts_highest_level_unknown_when_no_known_level() -> None:
    result = await _fetch_alerts([{"uuid": "a1", "level": "bogus"}])

    assert result["count"] == 1
    assert result["levels"] == ["UNKNOWN"]
    assert result["highest_level"] == "UNKNOWN"
    assert result["unknown"] == 1


async def test_get_alerts_level_counters_sum_to_count() -> None:
    raw_alerts = [
        {"uuid": "a1", "level": "INFO"},
        {"uuid": "a2", "level": "WARNING"},
        {"uuid": "a3", "level": "WARNING"},
        {"uuid": "a4", "level": "ERROR"},
        {"uuid": "a5", "level": "CRITICAL"},
        {"uuid": "a6", "level": "EMERGENCY"},
        {"uuid": "a7", "level": "BOGUS"},
        {"uuid": "a8", "level": "ALERT", "dismissed": True},
    ]

    result = await _fetch_alerts(raw_alerts)

    assert result["count"] == 7
    assert result["unknown"] == 1
    assert result["alert"] == 0
    assert sum(result[key] for key in _ALERT_COUNTER_KEYS) == result["count"]


async def test_get_alerts_levels_index_aligned_with_messages_and_uuids() -> None:
    raw_alerts = [
        {"uuid": "a1", "level": "WARNING", "formatted": "first"},
        {
            "uuid": "a2",
            "level": "CRITICAL",
            "formatted": "dismissed",
            "dismissed": True,
        },
        {"level": "ERROR", "formatted": "no uuid"},
        {"uuid": "a3", "level": "NOTICE"},
        {"uuid": "a4", "level": "EMERGENCY", "formatted": "last"},
    ]

    result = await _fetch_alerts(raw_alerts)

    assert result["uuids"] == ["a1", "a3", "a4"]
    assert result["messages"] == ["first", "Unknown alert", "last"]
    assert result["levels"] == ["WARNING", "NOTICE", "EMERGENCY"]
    assert result["count"] == len(result["levels"])


async def test_get_alerts_new_keys_present_on_fallback_paths() -> None:
    """Before any successful poll the malformed/unusable fallback returns the
    initial default, which must already carry the new keys; after a
    successful poll the fallback keeps the previous level data.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"alert.list": None},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)

            initial = await state.get_alerts()
            server.responses["alert.list"] = [{}]
            unusable = await state.get_alerts()

            server.responses["alert.list"] = [{"uuid": "a1", "level": "ERROR"}]
            await state.get_alerts()
            server.responses["alert.list"] = None
            kept = await state.get_alerts()

    for result in (initial, unusable, kept):
        assert sum(result[key] for key in _ALERT_COUNTER_KEYS) == result["count"]
    for result in (initial, unusable):
        assert all(key in result for key in _NEW_ALERT_KEYS)
        assert result["highest_level"] is None
        assert result["levels"] == []
    assert kept["error"] == 1
    assert kept["levels"] == ["ERROR"]
    assert kept["highest_level"] == "ERROR"


@pytest.fixture(autouse=True)
def fresh_alert_level_warnings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolate the process-wide "already warned" set per test, so no test's
    log assertions depend on which unknown levels earlier tests used."""
    monkeypatch.setattr(state_module, "_WARNED_ALERT_LEVELS", set())


def _alert_level_warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == "aiotruenas.domain.state"
        and r.levelno == logging.WARNING
        and "Unrecognized TrueNAS alert level" in r.getMessage()
    ]


async def test_get_alerts_warns_once_per_unrecognized_level(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"alert.list": [{"uuid": "a1", "level": "SEVERE"}]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_alerts()
                await state.get_alerts()
                server.responses["alert.list"] = [
                    {"uuid": "a1", "level": "SEVERE"},
                    {"uuid": "a2", "level": "SEVERE"},
                    {"uuid": "a3", "level": ["unhashable"]},
                ]
                result = await state.get_alerts()

    warnings = _alert_level_warnings(caplog)
    assert len(warnings) == 2
    assert "'SEVERE'" in warnings[0]
    assert "please report" in warnings[0]
    assert "['unhashable']" in warnings[1]
    # Repeats are still visible at DEBUG level, just not as WARNING.
    assert any(
        r.levelno == logging.DEBUG and "'SEVERE'" in r.getMessage()
        for r in caplog.records
    )
    # The mapping itself is unchanged.
    assert result["levels"] == ["UNKNOWN"] * 3
    assert result["unknown"] == 3


async def test_get_alerts_known_levels_log_no_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    raw_alerts = [
        {"uuid": f"u{i}", "level": level} for i, level in enumerate(_ALL_ALERT_LEVELS)
    ]
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        await _fetch_alerts(raw_alerts)

    # Neither a WARNING (of any wording) nor the DEBUG repeat line.
    assert not [
        r
        for r in caplog.records
        if r.name == "aiotruenas.domain.state"
        and (r.levelno >= logging.WARNING or "Unrecognized" in r.getMessage())
    ]


async def test_get_alerts_truncates_huge_unrecognized_level(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A huge malformed level can't bloat the warned-set or the log line."""
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        await _fetch_alerts([{"uuid": "u1", "level": "X" * 5000}])

    (warning,) = _alert_level_warnings(caplog)
    assert "X" * 5000 not in warning
    assert repr("X" * 5000)[: state_module._ALERT_LEVEL_REPR_MAX] in warning


async def test_get_alerts_warns_for_levels_sharing_a_long_prefix(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Dedup uses the full value, not the truncated log representation."""
    prefix = "X" * 500
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        await _fetch_alerts(
            [
                {"uuid": "u1", "level": f"{prefix}A"},
                {"uuid": "u2", "level": f"{prefix}B"},
            ]
        )

    assert len(_alert_level_warnings(caplog)) == 2


async def test_get_alerts_warns_for_levels_with_colliding_hash(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Dedup can't merge distinct levels whose built-in hash() collides."""
    monkeypatch.setattr(state_module, "hash", lambda _value: 0, raising=False)
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        await _fetch_alerts(
            [{"uuid": "u1", "level": "BOGUS_A"}, {"uuid": "u2", "level": "BOGUS_B"}]
        )

    assert len(_alert_level_warnings(caplog)) == 2


def test_alert_level_survives_unrepresentable_nesting(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A level nested too deeply for repr() is UNKNOWN, not a RecursionError."""

    class DeeplyNested:
        # Stands in for a value nested past the interpreter's recursion
        # limit; how deep that is varies by Python version and stack size.
        def __repr__(self) -> str:
            raise RecursionError

    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        result = state_module._alert_level({"uuid": "u1", "level": DeeplyNested()})

    assert result == state_module._ALERT_LEVEL_UNKNOWN
    warnings = _alert_level_warnings(caplog)
    assert len(warnings) == 1
    assert "<deeply nested DeeplyNested>" in warnings[0]


async def test_get_alerts_caps_distinct_level_warnings(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Beyond the cap, new unrecognized levels only log at DEBUG."""
    monkeypatch.setattr(state_module, "_WARNED_ALERT_LEVELS_MAX", 2)
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        result = await _fetch_alerts(
            [{"uuid": f"u{i}", "level": f"BOGUS{i}"} for i in range(3)]
        )

    assert len(_alert_level_warnings(caplog)) == 2
    assert len(state_module._WARNED_ALERT_LEVELS) == 2
    assert result["unknown"] == 3
    # Reaching the cap is announced once, so suppression isn't silent ...
    capped = [r for r in caplog.records if "DEBUG level only" in r.getMessage()]
    assert len(capped) == 1
    assert capped[0].levelno == logging.WARNING
    # ... and the value beyond the cap still shows up at DEBUG.
    assert any(
        r.levelno == logging.DEBUG and "'BOGUS2'" in r.getMessage()
        for r in caplog.records
    )


async def test_get_ups_keeps_previous_reading_when_discovery_raises() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscharge"}],
            "reporting.netdata_graph": lambda params: [
                {"aggregations": {"mean": {"ups1": 55.0}}}
            ],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_ups()
            previous_ups = state.ds["ups"]

            server.responses["reporting.netdata_graphs"] = {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            }
            result = await state.get_ups()
            stale = state.ups_stale_graphs

    assert result is previous_ups
    assert state.ds["ups"] is previous_ups
    # Discovery itself failed, so nothing was refreshed this poll -- every
    # field still in the (unrefreshed) snapshot is stale, not just left
    # unchanged from before.
    assert stale == frozenset({"upscharge"})


async def test_get_ups_logs_warning_when_graph_discovery_raises(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A raising ``reporting.netdata_graphs`` discovery call must surface a
    warning and clear it again once the endpoint recovers.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscharge"}],
            "reporting.netdata_graph": lambda params: [
                {"aggregations": {"mean": {"ups1": 55.0}}}
            ],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_ups()

                server.responses["reporting.netdata_graphs"] = {
                    "error": {
                        "code": -32603,
                        "message": "Internal error",
                        "data": {"error": 1, "errname": "EFAULT", "reason": None},
                    }
                }
                await state.get_ups()

                server.responses["reporting.netdata_graphs"] = [{"name": "upscharge"}]
                await state.get_ups()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "UPS" in warnings[0].getMessage()
    assert len(recoveries) == 1


async def test_get_ups_logs_warning_when_graph_discovery_returns_malformed_response(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A non-list (but non-raising) ``reporting.netdata_graphs`` response
    must surface a warning and clear it again once the endpoint recovers,
    just like a raised error -- regression test for the Pattern B bug where
    ``get_ups()`` used to declare "recovered" before validating the
    response's shape.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscharge"}],
            "reporting.netdata_graph": lambda params: [
                {"aggregations": {"mean": {"ups1": 55.0}}}
            ],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_ups()

                server.responses["reporting.netdata_graphs"] = {"not": "a list"}
                await state.get_ups()

                server.responses["reporting.netdata_graphs"] = [{"name": "upscharge"}]
                await state.get_ups()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "malformed" in warnings[0].getMessage().lower()
    assert len(recoveries) == 1


async def test_get_ups_keeps_other_readings_when_one_graph_query_raises() -> None:
    """A raising per-graph ``reporting.netdata_graph`` call must not abort the
    whole method -- the other, unaffected UPS graphs still resolve.

    Regression test: this call used to be unguarded, unlike the discovery
    call three lines above it and every other netdata-graph loop in this
    module -- a ``TrueNASError`` here used to propagate out of ``get_ups()``.
    """

    def netdata_graph(params: list) -> Any:
        if params[0] == "upscharge":
            return {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            }
        return [{"aggregations": {"mean": {"ups1": 42.0}}}]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [
                {"name": "upscharge"},
                {"name": "upsload"},
            ],
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_ups()

    assert result == {"load": 42.0}
    assert "battery_charge" not in result
    # First-ever call: upscharge's field never had a prior value, so it must
    # not be reported as stale either -- it's absent, not outdated.
    assert state.ups_stale_graphs == frozenset()


async def test_get_ups_logs_warning_when_graph_query_raises(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A raising per-graph ``reporting.netdata_graph`` call must surface a
    warning and clear it again once that graph recovers.
    """

    def failing_netdata_graph(params: list) -> Any:
        if params[0] == "upscharge":
            return {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            }
        return [{"aggregations": {"mean": {"ups1": 42.0}}}]

    def recovered_netdata_graph(params: list) -> Any:
        return [{"aggregations": {"mean": {"ups1": 55.0}}}]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscharge"}],
            "reporting.netdata_graph": failing_netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_ups()

                server.responses["reporting.netdata_graph"] = recovered_netdata_graph
                await state.get_ups()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "upscharge" in warnings[0].getMessage()
    assert len(recoveries) == 1


async def test_get_ups_treats_unusable_graph_as_failure_not_recovery() -> None:
    """A *successful* ``reporting.netdata_graph`` call whose payload carries no
    usable reading must be recorded as failing, not as recovered.

    Regression test: the fix for the raising case above originally called
    ``_note_fallback_outcome(..., failed=False, ...)`` unconditionally right
    after the RPC call succeeded, before checking whether ``_ups_value()``
    could actually extract a reading -- unlike ``_refresh_systemstat_graphs()``
    and ``_refresh_interface_throughput()``, which both gate the failed/
    recovered decision on the *parsed* result. A malformed-but-200-OK payload
    used to silently clear a stuck failing flag and silently drop the
    reading with no warning.
    """

    def netdata_graph(params: list) -> Any:
        if params[0] == "upscharge":
            return [{"aggregations": {}}]  # no "mean" -- unusable
        return [{"aggregations": {"mean": {"ups1": 42.0}}}]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [
                {"name": "upscharge"},
                {"name": "upsload"},
            ],
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_ups()

    assert result == {"load": 42.0}
    assert "battery_charge" not in result
    # The result dict alone can't distinguish "recorded as failing" from
    # "recorded as recovered" -- both omit the unusable graph from `result`
    # the same way. Assert the actual fallback-tracking state directly so
    # this test would have caught the original bug (unconditional
    # failed=False right after a successful RPC call, before the value was
    # validated).
    assert state._fallback_failing.get("ups_graph:upscharge") is True
    assert "ups_graph:upsload" not in state._fallback_failing
    # This is the very first get_ups() call ever, so upscharge's field never
    # had a prior value to be stale -- ups_stale_graphs must NOT name it, or
    # it would name a field that's entirely absent from `result`/`ds["ups"]`
    # rather than merely outdated (see the analogous raising-branch test
    # above for the same guarantee on the other failure path).
    assert state.ups_stale_graphs == frozenset()


async def test_get_ups_logs_debug_when_graph_structurally_empty(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A recognized-but-structurally-empty UPS netdata graph response (the
    shape reported in kayl-codes/homeassistant-truenas#142: a listed entry
    carrying both "name" and "identifier", with empty "data"/"aggregations")
    must not warn -- some UPS/NUT drivers simply never report a given
    metric for a particular device, and TrueNAS's own reporting UI shows no
    value for it either. Only a DEBUG trace is logged, and no failing flag
    is set for that graph.
    """
    graph_data = [
        {
            "name": "upscurrent",
            "identifier": "upscurrent",
            "data": [],
            "aggregations": {"min": {}, "mean": {}, "max": {}},
        }
    ]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscurrent"}],
            "reporting.netdata_graph": graph_data,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                result = await state.get_ups()

    assert result == {}
    assert "ups_graph:upscurrent" not in state._fallback_failing
    # A field that never had a prior successful reading is not stale --
    # it's simply absent, same as an outright failure with no prior value.
    assert state.ups_stale_graphs == frozenset()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    assert not [r for r in state_records if r.levelno == logging.WARNING]
    debug_traces = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "no usable reading" in r.getMessage().lower()
    ]
    assert len(debug_traces) == 1


async def test_get_ups_clears_flag_after_failure_then_structurally_empty_reading() -> (
    None
):
    """A prior *real* netdata-graph-query failure (RPC error) must not stay
    stuck ``True`` once a later poll gets a recognized-but-empty reading --
    otherwise a second genuine failure after that would go unwarned forever,
    mirroring the analogous disk-temp regression test.
    """

    def always_failing_graph(params: list) -> Any:
        return {
            "error": {
                "code": -32603,
                "message": "Internal error",
                "data": {"error": 1, "errname": "EFAULT", "reason": None},
            }
        }

    empty_graph_data = [
        {
            "name": "upscurrent",
            "identifier": "upscurrent",
            "data": [],
            "aggregations": {"min": {}, "mean": {}, "max": {}},
        }
    ]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscurrent"}],
            "reporting.netdata_graph": always_failing_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_ups()
            assert state._fallback_failing.get("ups_graph:upscurrent") is True

            server.responses["reporting.netdata_graph"] = empty_graph_data
            await state.get_ups()

    assert "ups_graph:upscurrent" not in state._fallback_failing


async def test_get_ups_empty_top_level_list_logs_debug_not_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An empty top-level list from ``reporting.netdata_graph`` is the same
    "no samples this window" shape as a recognized-but-empty entry (see
    kayl-codes/homeassistant-truenas#142) -- DEBUG only, no failing flag."""

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscurrent"}],
            "reporting.netdata_graph": [],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                result = await state.get_ups()

    assert result == {}
    assert "ups_graph:upscurrent" not in state._fallback_failing
    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    assert not [r for r in state_records if r.levelno == logging.WARNING]


async def test_get_ups_non_list_graph_response_still_warns(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A non-list (but non-raising) ``reporting.netdata_graph`` response is a
    genuinely malformed payload, not an empty sampling window -- it must
    still follow the real-failure path (WARNING once, failing flag set),
    unchanged by the #142 empty-window handling."""

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscurrent"}],
            "reporting.netdata_graph": None,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_ups()

    assert state._fallback_failing.get("ups_graph:upscurrent") is True
    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "upscurrent" in warnings[0].getMessage()


async def test_get_ups_garbage_first_entry_treated_as_malformed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """``_ups_value()`` only ever inspects ``graph_data[0]``; the
    recognizability check must be scoped the same way. A response whose
    first entry is unparseable is malformed *as far as value extraction is
    concerned*, even if a later entry happens to look well-formed -- it must
    warn, not be silently downgraded to DEBUG with the failing flag cleared.
    """

    def garbage_first(params: list) -> Any:
        return ["garbage", {"name": "upscurrent", "identifier": "upscurrent"}]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscurrent"}],
            "reporting.netdata_graph": garbage_first,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_ups()

    assert state._fallback_failing.get("ups_graph:upscurrent") is True
    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "Malformed" in warnings[0].getMessage()


async def test_get_ups_keeps_previous_value_when_graph_turns_structurally_empty(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A UPS graph with a real prior reading that later starts returning a
    recognized-but-structurally-empty response (kayl-codes/homeassistant-
    truenas#142) must keep its previous value, surface it via
    ``ups_stale_graphs``, and *not* warn or set a failing flag -- the
    "previously worked, now silent" transition the #142 fix centers on.
    """

    def working_graph(params: list) -> Any:
        return [{"aggregations": {"mean": {"ups1": 1.4}}}]

    empty_graph = [
        {
            "name": "upscurrent",
            "identifier": "upscurrent",
            "data": [],
            "aggregations": {"min": {}, "mean": {}, "max": {}},
        }
    ]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscurrent"}],
            "reporting.netdata_graph": working_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            first = await state.get_ups()
            assert first == {"current": 1.4}

            server.responses["reporting.netdata_graph"] = empty_graph
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                second = await state.get_ups()
            second_stale = state.ups_stale_graphs

    assert second == {"current": 1.4}
    assert second_stale == frozenset({"upscurrent"})
    assert "ups_graph:upscurrent" not in state._fallback_failing
    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    assert not [r for r in state_records if r.levelno == logging.WARNING]


async def test_get_ups_keeps_previous_graph_reading_when_it_later_fails() -> None:
    """A UPS graph that succeeded on a prior poll but fails outright, or
    returns an unusable reading, on a later one must keep its previous
    value, not have it wiped from the result -- and both cases must be
    reported via ``ups_stale_graphs``.

    Regression test (Sourcery, PR #29): ``get_ups()`` used to build the
    ``ups`` dict from scratch each call and unconditionally overwrite
    ``self._ds["ups"]`` with it -- a graph omitted this poll (RPC failure or
    an unusable payload) silently erased its previously cached reading,
    unlike every sibling netdata-graph loop in this module, which leaves a
    failed field at its previous value.

    Also covers two related ``ups_stale_graphs`` guarantees documented on
    the property itself: a subsequent failed *discovery* call widens the
    stale set to every field still present in the snapshot -- not just the
    ones already flagged stale before that call -- and a fully successful
    poll afterwards resets the stale set back to empty.
    """

    def working_netdata_graph(params: list) -> Any:
        return [{"aggregations": {"mean": {"ups1": 42.0}}}]

    def upscharge_fails_upsload_unusable(params: list) -> Any:
        if params[0] == "upscharge":
            return {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            }
        if params[0] == "upsload":
            return [{"aggregations": {}}]
        return [{"aggregations": {"mean": {"ups1": 55.0}}}]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [
                {"name": "upscharge"},
                {"name": "upsload"},
                {"name": "upsvoltage"},
            ],
            "reporting.netdata_graph": working_netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            first = await state.get_ups()
            assert first == {
                "battery_charge": 42.0,
                "load": 42.0,
                "voltage": 42.0,
            }
            assert state.ups_stale_graphs == frozenset()

            server.responses["reporting.netdata_graph"] = (
                upscharge_fails_upsload_unusable
            )
            second = await state.get_ups()
            second_stale = state.ups_stale_graphs
            assert second == {
                "battery_charge": 42.0,
                "load": 42.0,
                "voltage": 55.0,
            }
            assert second_stale == frozenset({"upscharge", "upsload"})

            # Discovery itself fails next -- every field still in the
            # (unrefreshed) snapshot must become stale, not just upscharge
            # and upsload, which were already flagged before this call.
            server.responses["reporting.netdata_graphs"] = None
            third = await state.get_ups()
            third_stale = state.ups_stale_graphs
            assert third == second
            assert third_stale == frozenset({"upscharge", "upsload", "upsvoltage"})

            # A fully successful poll afterwards must reset the stale set
            # back to empty, not leave any graph stuck as stale forever.
            server.responses["reporting.netdata_graphs"] = [
                {"name": "upscharge"},
                {"name": "upsload"},
                {"name": "upsvoltage"},
            ]
            server.responses["reporting.netdata_graph"] = working_netdata_graph
            fourth = await state.get_ups()
            fourth_stale = state.ups_stale_graphs

    assert fourth == {
        "battery_charge": 42.0,
        "load": 42.0,
        "voltage": 42.0,
    }
    assert fourth_stale == frozenset()


async def test_get_ups_drops_reading_when_graph_no_longer_discovered() -> None:
    """A UPS graph that succeeded on a prior poll but is no longer discovered
    at all on a later one must be dropped from the result, not kept forever.

    Regression test: the seeding step that restores previous values in
    ``get_ups()`` is restricted to graphs still present in this poll's
    ``available`` set specifically so a removed UPS (or a graph it stops
    exposing) doesn't leave a stale reading around indefinitely -- unlike a
    graph that merely fails while still discovered (see
    ``test_get_ups_keeps_previous_graph_reading_when_it_later_fails``), which
    does keep its previous value.
    """

    def working_netdata_graph(params: list) -> Any:
        return [{"aggregations": {"mean": {"ups1": 42.0}}}]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [
                {"name": "upscharge"},
                {"name": "upsload"},
            ],
            "reporting.netdata_graph": working_netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            first = await state.get_ups()
            assert first == {"battery_charge": 42.0, "load": 42.0}

            # upsload is no longer exposed at all this poll (UPS unplugged,
            # or netdata briefly stops reporting it) -- unlike a graph that
            # is still discovered but fails to query.
            server.responses["reporting.netdata_graphs"] = [{"name": "upscharge"}]
            second = await state.get_ups()
            second_stale = state.ups_stale_graphs

    assert second == {"battery_charge": 42.0}
    # upscharge is the only graph still discovered and it succeeded, so
    # nothing is stale -- upsload's disappearance drops it outright rather
    # than reporting it as a stale field that no longer exists.
    assert second_stale == frozenset()


async def test_get_ups_logs_warning_when_graph_response_malformed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A successful but malformed per-graph response (a non-empty list whose
    entry carries no recognizable "identifier"/"name" -- distinct from the
    recognized-but-empty #142 shape, which only logs DEBUG) must surface a
    warning and clear it again once that graph starts returning a usable
    reading.
    """

    def unusable_netdata_graph(params: list) -> Any:
        return [{"aggregations": {}}]

    def recovered_netdata_graph(params: list) -> Any:
        return [{"aggregations": {"mean": {"ups1": 55.0}}}]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscharge"}],
            "reporting.netdata_graph": unusable_netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_ups()

                server.responses["reporting.netdata_graph"] = recovered_netdata_graph
                await state.get_ups()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "upscharge" in warnings[0].getMessage()
    assert len(recoveries) == 1


async def test_get_ups_clears_stale_graph_flag_when_graph_disappears() -> None:
    """A UPS graph that stops being discovered must have its failing flag
    cleared, not left stuck -- it isn't queried at all once it's no longer
    discovered, so nothing will ever call ``_note_fallback_outcome`` for it
    again to clear it.

    Regression test: without clearing, a graph that fails, then disappears
    from discovery (UPS unplugged, or netdata briefly stops exposing it),
    then reappears and fails again, would silently skip the second warning --
    ``_note_fallback_outcome`` only warns on the failing *transition*, and
    the stale ``True`` from before it disappeared would make that look like
    an already-known failure.
    """

    def netdata_graph(params: list) -> Any:
        return {
            "error": {
                "code": -32603,
                "message": "Internal error",
                "data": {"error": 1, "errname": "EFAULT", "reason": None},
            }
        }

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscharge"}],
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_ups()
            assert state._fallback_failing.get("ups_graph:upscharge") is True

            # The UPS (or just this graph) is gone this poll -- discovery no
            # longer reports it at all.
            server.responses["reporting.netdata_graphs"] = []
            result = await state.get_ups()

    assert result == {}
    assert "ups_graph:upscharge" not in state._fallback_failing
    assert state.ups_stale_graphs == frozenset()


async def test_get_ups_fetches_graphs_concurrently() -> None:
    """Regression test mirroring
    ``test_get_systemstats_fetches_graphs_concurrently()``: all UPS netdata
    graphs must be requested concurrently (via ``asyncio.gather``), so one
    slow/unresponsive graph does not delay the others from even starting.
    """
    expected_graphs = {
        "upscharge",
        "upsruntime",
        "upsload",
        "upsvoltage",
        "upscurrent",
        "upsfrequency",
        "upstemperature",
    }
    started: set[str] = set()
    all_started = asyncio.Event()

    async def fake_call(method: str, params: Any = None, **kwargs: Any) -> Any:
        if method == "reporting.netdata_graphs":
            return [{"name": name} for name in expected_graphs]
        assert method == "reporting.netdata_graph"
        started.add(params[0])
        if started == expected_graphs:
            all_started.set()
        else:
            # If graphs were fetched one at a time, this call would already
            # hold the (implicit) turn while the others haven't started
            # yet, so waiting here for the rest to start would deadlock and
            # fail the test on timeout instead of hanging forever.
            await asyncio.wait_for(all_started.wait(), timeout=2)
        return [{"aggregations": {"mean": {params[0]: 1.0}}}]

    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            client.call = fake_call  # type: ignore[method-assign]
            await state.get_ups()

    assert started == expected_graphs


async def test_get_interface_normalizes_and_derives_link_up() -> None:
    raw_interfaces = [
        {
            "id": "eno1",
            "name": "eno1",
            "description": "",
            "mtu": 1500,
            "state": {
                "link_state": "LINK_STATE_UP",
                "active_media_type": "Ethernet",
                "active_media_subtype": "1000baseT Full-duplex",
                "link_address": "aa:bb:cc:dd:ee:ff",
            },
        },
        {
            "id": "eno2",
            "name": "eno2",
            "state": {"link_state": "LINK_STATE_DOWN"},
        },
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"interface.query": raw_interfaces},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_interface()

    assert result["eno1"] == {
        "id": "eno1",
        "name": "eno1",
        "description": "",
        "mtu": 1500,
        "link_state": "LINK_STATE_UP",
        "active_media_type": "Ethernet",
        "active_media_subtype": "1000baseT Full-duplex",
        "link_address": "aa:bb:cc:dd:ee:ff",
        "rx": 0,
        "tx": 0,
        "link_up": True,
    }
    assert result["eno2"]["link_up"] is False
    assert state.ds["interface"] == result


async def test_get_scrub_normalizes_pool_scrub_query() -> None:
    raw_scrubs = [{"id": 1, "pool_name": "tank", "enabled": True}]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"pool.scrub.query": raw_scrubs},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_scrub()

    assert result == {1: {"id": 1, "pool_name": "tank", "enabled": True}}
    assert state.ds["scrub"] == result


async def test_get_smb_counts_sessions_from_list_response() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"smb.status": [{}, {}, {}]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_smb()

    assert result == {"connections": 3}
    assert state.ds["smb"] == result


async def test_get_smb_counts_sessions_from_dict_response() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"smb.status": {"sessions": [{}, {}]}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_smb()

    assert result == {"connections": 2}


async def test_get_smb_keeps_previous_count_on_malformed_response() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"smb.status": [{}, {}]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_smb()

            server.responses["smb.status"] = None
            result = await state.get_smb()

    assert result == {"connections": 2}


async def test_get_smb_keeps_previous_count_when_query_raises() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"smb.status": [{}, {}]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_smb()

            server.responses["smb.status"] = {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            }
            result = await state.get_smb()

    assert result == {"connections": 2}


async def test_get_smb_logs_warning_when_status_query_raises(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A raising ``smb.status`` call must surface a warning and clear it
    again once the endpoint recovers.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"smb.status": [{}, {}]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_smb()

                server.responses["smb.status"] = {
                    "error": {
                        "code": -32603,
                        "message": "Internal error",
                        "data": {"error": 1, "errname": "EFAULT", "reason": None},
                    }
                }
                await state.get_smb()

                server.responses["smb.status"] = [{}, {}]
                await state.get_smb()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "SMB" in warnings[0].getMessage()
    assert len(recoveries) == 1


def _smb_error(errname: str) -> dict[str, Any]:
    return {
        "error": {
            "code": -32603,
            "message": "Not authorized",
            "data": {"error": 13, "errname": errname, "reason": None},
        }
    }


def _recording(calls: list[str], name: str, result: Any) -> Any:
    def respond(_params: list) -> Any:
        calls.append(name)
        return result

    return respond


async def test_get_smb_enables_private_methods_before_status() -> None:
    calls: list[str] = []
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "core.set_options": _recording(calls, "set_options", {}),
            "smb.status": _recording(calls, "smb.status", [{}]),
        },
    ) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
            await state.get_smb()
            await state.get_smb()

    # The option is sent once per connection, before the first smb.status.
    assert calls == ["set_options", "smb.status", "smb.status"]


async def test_get_smb_stops_querying_after_eacces(
    caplog: pytest.LogCaptureFixture,
) -> None:
    calls: list[str] = []
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "core.set_options": {},
            "smb.status": _recording(calls, "smb.status", [{}, {}]),
        },
    ) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
            await state.get_smb()

            server.responses["smb.status"] = _recording(
                calls, "smb.status", _smb_error("EACCES")
            )
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                first = await state.get_smb()
                second = await state.get_smb()

    assert calls == ["smb.status", "smb.status"]
    assert first == second == {"connections": 2}
    assert "smb" in state.stale_endpoints
    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    assert [r.levelno for r in state_records] == [logging.INFO]
    assert "FULL_ADMIN" in state_records[0].getMessage()


async def test_get_smb_eacces_on_first_call_keeps_initial_count() -> None:
    calls: list[str] = []
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "core.set_options": {},
            "smb.status": _recording(calls, "smb.status", _smb_error("EACCES")),
        },
    ) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
            first = await state.get_smb()
            second = await state.get_smb()

    assert calls == ["smb.status"]
    assert first == second == {"connections": 0}
    assert "smb" in state.stale_endpoints


async def test_get_smb_keeps_querying_after_other_call_errors() -> None:
    calls: list[str] = []
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "core.set_options": {},
            "smb.status": _recording(calls, "smb.status", _smb_error("EPERM")),
        },
    ) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
            await state.get_smb()
            await state.get_smb()

            server.responses["smb.status"] = [{}]
            result = await state.get_smb()

    assert calls == ["smb.status", "smb.status"]
    assert result == {"connections": 1}


async def test_get_smb_logs_warning_when_status_query_returns_malformed_response(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A response matching neither accepted ``smb.status`` shape (a list, or
    a dict with a ``sessions`` list) must surface a warning and clear it
    again once the endpoint recovers, just like a raised error -- regression
    test for the Pattern B bug where ``get_smb()`` used to declare
    "recovered" before validating the response's shape.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"smb.status": [{}, {}]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_smb()

                server.responses["smb.status"] = {"unexpected": "shape"}
                await state.get_smb()

                server.responses["smb.status"] = [{}, {}]
                await state.get_smb()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "malformed" in warnings[0].getMessage().lower()
    assert len(recoveries) == 1


async def test_get_update_reports_available_update_with_manifest_fields() -> None:
    raw_status = {
        "status": {
            "state": "AVAILABLE",
            "new_version": {
                "version": "25.10.0",
                "manifest": {
                    "date": "2026-01-01",
                    "profile": "GENERAL",
                    "train": "TrueNAS-25.10-STABLE",
                    "filename": "x.update",
                },
            },
        }
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"update.status": raw_status},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_update()

    assert result == {
        "update_available": True,
        "update_state": "AVAILABLE",
        "update_version": "25.10.0",
        "update_date": "2026-01-01",
        "update_profile": "GENERAL",
        "update_train": "TrueNAS-25.10-STABLE",
        "update_filename": "x.update",
    }
    assert state.ds["update"] == result


async def test_get_update_resets_to_no_update_pending_without_new_version() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"update.status": {"status": {"state": "IDLE"}}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_update()

    assert result == {
        "update_available": False,
        "update_state": "IDLE",
        "update_version": "up-to-date",
        "update_date": None,
        "update_profile": None,
        "update_train": None,
        "update_filename": None,
    }


async def test_get_update_resets_to_no_update_pending_on_malformed_response() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"update.status": None},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_update()

    assert result["update_available"] is False
    assert result["update_state"] == "IDLE"


@pytest.mark.parametrize("status", ["bogus", ["x"], 1])
async def test_get_update_resets_to_no_update_pending_on_non_dict_status(
    status: object,
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"update.status": {"status": status}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_update()

    assert result["update_available"] is False
    assert result["update_state"] == "IDLE"
    assert result["update_version"] == "up-to-date"


@pytest.mark.parametrize(
    "response",
    [
        None,
        {"status": None},
        {"status": "bogus"},
        {"status": {"new_version": "bogus"}},
        {"status": {"new_version": ["x"]}},
        {"status": {"new_version": 0}},
    ],
)
async def test_get_update_warns_once_on_unusable_response_and_logs_recovery(
    response: object, caplog: pytest.LogCaptureFixture
) -> None:
    """An unusable reply still resets to "no update pending", but is warned about
    once per outage (not on every poll) and the recovery is logged at debug.
    """
    good = {"status": {"new_version": {"version": "25.10.1", "manifest": {}}}}
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"update.status": response}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                first = await state.get_update()
                await state.get_update()
                server.responses["update.status"] = good
                recovered = await state.get_update()
                # A new outage after the recovery warns again.
                server.responses["update.status"] = response
                await state.get_update()

    assert first["update_available"] is False
    assert recovered["update_available"] is True
    records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in records if r.levelno == logging.WARNING]
    assert len(warnings) == 2
    assert all("update.status" in w.getMessage() for w in warnings)
    recoveries = [
        r
        for r in records
        if r.levelno == logging.DEBUG
        and "'update.status' response recovered" in r.getMessage()
    ]
    assert len(recoveries) == 1


async def test_get_update_warning_carries_the_offending_reply(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"update.status": {"status": "bogus-marker"}}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.WARNING, logger="aiotruenas.domain.state"):
                await state.get_update()

    warnings = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    assert len(warnings) == 1
    assert "'bogus-marker'" in warnings[0].getMessage()


@pytest.mark.parametrize(
    "response",
    [
        {"status": {"state": "IDLE"}},
        {"status": {"new_version": None}},
        {"status": {"new_version": {"version": "25.10.1"}}},
    ],
)
async def test_get_update_does_not_warn_on_a_well_formed_response(
    response: object, caplog: pytest.LogCaptureFixture
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"update.status": response}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.WARNING, logger="aiotruenas.domain.state"):
                await state.get_update()

    assert not [
        r
        for r in caplog.records
        if r.name == "aiotruenas.domain.state" and r.levelno >= logging.WARNING
    ]
    assert not [r for r in caplog.records if "recovered" in r.getMessage()]


@pytest.mark.parametrize("service", [["a"], {"a": 1}, None, 5])
async def test_get_service_survives_a_non_string_service_id(service: object) -> None:
    """An unhashable ``service`` must not raise TypeError in the display-name lookup."""
    raw_services = [
        {"id": 1, "service": service, "name": "", "state": "RUNNING"},
        {"id": 2, "service": "cifs", "name": "", "state": "STOPPED"},
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"service.query": raw_services}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_service()

    assert result[1]["display_name"] == "unknown"
    assert result[2]["display_name"] == "SMB"


_DISK_SDA = {
    "name": "sda",
    "devname": "sda",
    "serial": "S1",
    "size": "1TB",
    "identifier": "{serial}S1",
}

_DISK_SDB = {
    "name": "sdb",
    "devname": "sdb",
    "serial": "S2",
    "size": "1TB",
    "identifier": "{serial}S2",
}


async def test_get_disk_normalizes_and_applies_netdata_temperature() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [
                {
                    "name": "disktemp",
                    "title": "Disk Temperature",
                    "vertical_label": "Celsius",
                }
            ],
            "reporting.netdata_graph": [
                {"identifier": "{serial}S1", "aggregations": {"mean": {"sda": 35.0}}}
            ],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_disk()

    assert result["{serial}S1"]["temperature"] == 35.0
    assert state.ds["disk"] == result


async def test_get_disk_does_not_treat_empty_netdata_graph_reading_as_failure() -> None:
    """A discovered disk-temp graph whose query succeeds but yields no usable
    reading (e.g. an empty aggregation window) must *not* be recorded as
    failing, and the ``disk.temperatures`` fallback must still populate the
    temperature.

    TrueNAS's netdata backend legitimately has nothing to report for a disk
    right after a service restart, or for slower collectors (observed with
    NVMe SMART-temp probes) whose sampling cadence can miss this library's
    60-second query window -- warning on every such poll was pure log noise
    given the fallback already covers it (kayl-codes/homeassistant-truenas#139).
    This supersedes the opposite behavior this test previously asserted.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [
                {
                    "name": "disktemp",
                    "title": "Disk Temperature",
                    "vertical_label": "Celsius",
                }
            ],
            "reporting.netdata_graph": [],
            "disk.temperatures": {"sda": 42.5},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_disk()

    assert result["{serial}S1"]["temperature"] == 42.5
    assert "disk_temp_netdata" not in state._fallback_failing


async def test_get_disk_logs_debug_when_netdata_graph_returns_no_usable_reading(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An RPC-succeeded-but-empty netdata reading (empty samples/aggregations
    for every disk) must not warn -- it's expected right after a TrueNAS
    netdata service restart or for slower collectors (observed with NVMe
    SMART-temp probes), and the ``disk.temperatures`` fallback already
    covers it -- see kayl-codes/homeassistant-truenas#139. Only a DEBUG
    trace is logged, and any leftover failing flag is silently cleared (a
    no-op here since none was set) rather than warned as a recovery, since
    this isn't treated as a failing transition.

    Uses the exact payload shape from the linked issue (a listed entry per
    disk, with empty ``data``/``aggregations`` rather than an empty
    top-level list) so this stays a regression test for that report
    specifically, not just for the simpler no-entries case covered above.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [
                {
                    "name": "disktemp",
                    "title": "Disk Temperature",
                    "vertical_label": "Celsius",
                }
            ],
            "reporting.netdata_graph": [
                {
                    "name": "disktemp",
                    "identifier": "{serial}S1",
                    "data": [],
                    "aggregations": {"min": {}, "mean": {}, "max": {}},
                    "legend": ["time", "temperature_value"],
                }
            ],
            "disk.temperatures": {"sda": 42.5},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                result = await state.get_disk()

    assert result["{serial}S1"]["temperature"] == 42.5
    assert "disk_temp_netdata" not in state._fallback_failing

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    netdata_warnings = [r for r in state_records if r.levelno == logging.WARNING]
    netdata_debug_traces = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "no usable reading" in r.getMessage().lower()
    ]
    assert not netdata_warnings
    assert len(netdata_debug_traces) == 1


async def test_get_disk_clears_netdata_flag_after_failure_then_empty_reading(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A prior *real* netdata-graph-query failure (RPC error) must not stay
    stuck ``True`` once a later poll gets an RPC-succeeded-but-empty
    reading -- otherwise a second genuine failure after that would go
    unwarned forever, since ``_note_fallback_outcome`` only warns on the
    False -> True transition. Regression test for the stuck-flag bug fixed
    alongside kayl-codes/homeassistant-truenas#139: the empty-reading branch
    now pops the flag (silently, since nothing was actually confirmed
    recovered) instead of leaving it untouched.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [
                {
                    "name": "disktemp",
                    "title": "Disk Temperature",
                    "vertical_label": "Celsius",
                }
            ],
            "reporting.netdata_graph": {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            },
            "disk.temperatures": {"sda": 42.5},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            first = await state.get_disk()
            assert first["{serial}S1"]["temperature"] == 42.5
            assert state._fallback_failing.get("disk_temp_netdata") is True

            caplog.clear()
            server.responses["reporting.netdata_graph"] = [
                {
                    "name": "disktemp",
                    "identifier": "{serial}S1",
                    "data": [],
                    "aggregations": {"min": {}, "mean": {}, "max": {}},
                    "legend": ["time", "temperature_value"],
                }
            ]
            second = await state.get_disk()

    assert second["{serial}S1"]["temperature"] == 42.5
    assert "disk_temp_netdata" not in state._fallback_failing

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    assert not [r for r in state_records if r.levelno == logging.WARNING]
    assert not [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage().lower()
    ]


async def test_get_disk_warns_when_netdata_graph_response_has_no_disk_entries(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A *non-empty* netdata-graph response that contains no recognizable
    per-disk series at all is a malformed payload, not the expected
    "samples not accumulated yet" empty window -- it must follow the
    real-failure path (warn once, set the failing flag) rather than being
    silently demoted to a DEBUG trace. An empty top-level list stays the
    expected-window case (covered separately above).
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [
                {
                    "name": "disktemp",
                    "title": "Disk Temperature",
                    "vertical_label": "Celsius",
                }
            ],
            "reporting.netdata_graph": ["garbage", 42, {"no": "identifier"}],
            "disk.temperatures": {"sda": 42.5},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.WARNING, logger="aiotruenas.domain.state"):
                result = await state.get_disk()

    assert result["{serial}S1"]["temperature"] == 42.5
    assert state._fallback_failing.get("disk_temp_netdata") is True

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    # "no disk entries" is unique to the new malformed-payload branch -- a bare
    # "malformed" substring also matches the two sibling warnings for a
    # non-list graphs/graph_data response, so the test could pass for the
    # wrong reason.
    malformed_warnings = [
        r
        for r in state_records
        if r.levelno == logging.WARNING and "no disk entries" in r.getMessage().lower()
    ]
    assert len(malformed_warnings) == 1


async def test_get_disk_falls_back_to_disk_temperatures_when_no_netdata_graph() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [],
            "disk.temperatures": {"sda": 42.5},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_disk()

    assert result["{serial}S1"]["temperature"] == 42.5


async def test_get_disk_falls_back_when_netdata_query_fails_after_graph_found() -> None:
    """A netdata graph is discovered, but the actual reading query then fails.

    The ``disk.temperatures`` fallback must still run for every disk instead
    of being skipped because of the earlier netdata failure.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [
                {
                    "name": "disktemp",
                    "title": "Disk Temperature",
                    "vertical_label": "Celsius",
                }
            ],
            "reporting.netdata_graph": {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            },
            "disk.temperatures": {"sda": 42.5},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_disk()

    assert result["{serial}S1"]["temperature"] == 42.5


async def test_get_disk_keeps_temperature_none_when_enrichment_fails() -> None:
    """Both the netdata graph discovery and the ``disk.temperatures``
    fallback fail (the latter is simply unconfigured on the fake server, so
    it errors as method-not-found) -- the fallback must still have been
    *attempted*, and the failure correctly attributed to the netdata
    discovery path rather than a generic "unexpected error" bucket.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            },
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_disk()

    assert result["{serial}S1"]["temperature"] is None
    assert state._fallback_failing.get("disk_temp_netdata") is True
    assert "disk_temperature_update_unexpected" not in state._fallback_failing


async def test_get_disk_falls_back_when_netdata_discovery_fails() -> None:
    """Netdata graph *discovery* itself fails (not just the graph query).

    The ``disk.temperatures`` fallback must still run for every disk instead
    of the whole update being skipped because of the earlier discovery
    failure (regression: the discovery call briefly went unwrapped after
    moving the failing/recovered bookkeeping into
    ``_disk_temps_from_netdata()``).
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            },
            "disk.temperatures": {"sda": 42.5},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_disk()

    assert result["{serial}S1"]["temperature"] == 42.5
    assert state._fallback_failing.get("disk_temp_netdata") is True


async def test_get_disk_falls_back_when_netdata_graphs_response_is_malformed() -> None:
    """``reporting.netdata_graphs`` succeeds but returns a non-list payload.

    Must be treated as a real discovery failure (warned, ``disk.temperatures``
    fallback still runs, and retried on the next poll) rather than being
    silently cached as "no disk-temp graph configured" forever.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": {"unexpected": "shape"},
            "disk.temperatures": {"sda": 42.5},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_disk()

    assert result["{serial}S1"]["temperature"] == 42.5
    assert state._fallback_failing.get("disk_temp_netdata") is True
    assert state._disk_temp_graph is None


async def test_get_disk_clears_netdata_flag_once_discovery_finds_no_graph() -> None:
    """A prior discovery failure must not stay stuck once a later discovery
    call succeeds and legitimately finds no disk-temp graph configured.

    Regression test: ``_disk_temps_from_netdata()`` used to return early on
    "no matching graph" without ever calling ``_note_fallback_outcome``,
    so a flag set by an earlier discovery failure would stay ``True``
    forever -- with no corresponding warning ever logged again, since
    ``self._disk_temp_graph`` gets cached as ``""`` and discovery is never
    retried, so nothing else could clear it either.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            },
            "disk.temperatures": {"sda": 42.5},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_disk()
            assert state._fallback_failing.get("disk_temp_netdata") is True

            # Discovery now succeeds, but nothing it reports looks like a
            # disk-temp graph -- a legitimate "no such graph" result.
            server.responses["reporting.netdata_graphs"] = [
                {
                    "name": "unrelated",
                    "title": "Something Else",
                    "vertical_label": "Watts",
                }
            ]
            result = await state.get_disk()

    assert result["{serial}S1"]["temperature"] == 42.5
    assert "disk_temp_netdata" not in state._fallback_failing
    assert state._disk_temp_graph == ""


async def test_get_disk_refreshes_temperature_once_netdata_stops_reporting_it() -> None:
    """A disk that already has a netdata-sourced temperature must still be
    refreshed via the ``disk.temperatures`` fallback once netdata stops
    reporting it on a later poll, instead of keeping the first-poll value
    frozen forever (regression covered by
    kayl-codes/homeassistant-truenas#131).
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [
                {
                    "name": "disktemp",
                    "title": "Disk Temperature",
                    "vertical_label": "Celsius",
                }
            ],
            "reporting.netdata_graph": [
                {"identifier": "{serial}S1", "aggregations": {"mean": {"sda": 35.0}}}
            ],
            "disk.temperatures": {"sda": 40.0},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            first = await state.get_disk()
            assert first["{serial}S1"]["temperature"] == 35.0

            server.responses["reporting.netdata_graph"] = []
            second = await state.get_disk()

    assert second["{serial}S1"]["temperature"] == 40.0


async def test_get_disk_refreshes_disk_netdata_stops_covering_specifically() -> None:
    """netdata continuing to cover *some* disks must not stop the fallback
    from refreshing a disk it stops covering (regression covered by
    kayl-codes/homeassistant-truenas#131): gating the fallback on "netdata
    returned nothing at all" would miss this case, since ``netdata_temps``
    is still non-empty here -- only sdb's entry drops out of the graph.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA, _DISK_SDB],
            "reporting.netdata_graphs": [
                {
                    "name": "disktemp",
                    "title": "Disk Temperature",
                    "vertical_label": "Celsius",
                }
            ],
            "reporting.netdata_graph": [
                {"identifier": "{serial}S1", "aggregations": {"mean": {"sda": 35.0}}},
                {"identifier": "{serial}S2", "aggregations": {"mean": {"sdb": 30.0}}},
            ],
            "disk.temperatures": {"sda": 999.0, "sdb": 45.0},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            first = await state.get_disk()
            assert first["{serial}S1"]["temperature"] == 35.0
            assert first["{serial}S2"]["temperature"] == 30.0

            server.responses["reporting.netdata_graph"] = [
                {"identifier": "{serial}S1", "aggregations": {"mean": {"sda": 36.0}}},
            ]
            second = await state.get_disk()

    assert second["{serial}S1"]["temperature"] == 36.0
    assert second["{serial}S2"]["temperature"] == 45.0


async def test_get_disk_logs_warning_when_fallback_response_is_malformed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Total temperature-enrichment failure (no netdata, malformed
    ``disk.temperatures`` response) must surface a warning -- otherwise a
    disk's temperature can freeze indefinitely with no trace anywhere
    (kayl-codes/homeassistant-truenas#131).
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [],
            "disk.temperatures": "not-a-dict",
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                result = await state.get_disk()

    assert result["{serial}S1"]["temperature"] is None
    warnings = [
        r
        for r in caplog.records
        if r.name == "aiotruenas.domain.state" and r.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    assert "disk.temperatures" in warnings[0].getMessage()


async def test_get_disk_logs_warning_when_fallback_rpc_raises(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A ``disk.temperatures`` RPC error (not just a malformed response) must
    also surface a warning and set the failing flag -- previously it
    propagated out of ``_fallback_disk_temperatures()`` and was swallowed
    silently by ``get_disk()``'s own ``TrueNASError`` handling
    (kayl-codes/homeassistant-truenas#131).
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [],
            "disk.temperatures": {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            },
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                result = await state.get_disk()

    assert result["{serial}S1"]["temperature"] is None
    warnings = [
        r
        for r in caplog.records
        if r.name == "aiotruenas.domain.state" and r.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    assert "disk.temperatures" in warnings[0].getMessage()


async def test_get_disk_treats_null_fallback_result_as_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A ``disk.temperatures`` RPC result of ``None`` is not a dict either,
    so it must warn and set the failing flag just like any other malformed
    response -- and, on a later poll, must not be mistaken for a recovery
    from a still-ongoing failure just because it equals the "no failure"
    sentinel value.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [],
            "disk.temperatures": "not-a-dict",
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                first = await state.get_disk()

                server.responses["disk.temperatures"] = None
                second = await state.get_disk()

    assert first["{serial}S1"]["temperature"] is None
    assert second["{serial}S1"]["temperature"] is None
    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert not recoveries


async def test_get_disk_only_warns_once_across_a_persistent_fallback_outage(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A persistent ``disk.temperatures`` failure must warn once on the
    failing transition, stay quiet on repeat polls, and log recovery at
    debug once it clears -- not re-warn every poll for the outage's
    duration.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [],
            "disk.temperatures": "not-a-dict",
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_disk()
                await state.get_disk()

                server.responses["disk.temperatures"] = {"sda": 41.0}
                recovered = await state.get_disk()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert len(recoveries) == 1
    assert recovered["{serial}S1"]["temperature"] == 41.0


async def test_get_disk_warns_again_after_netdata_alone_clears_the_flag(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A poll where netdata alone covers every disk never calls the
    ``disk.temperatures`` fallback at all, so it must still clear a prior
    failing flag -- otherwise a *later*, independent fallback failure would
    stay permanently unwarned once the flag got stuck ``True``.

    A malformed (non-list) ``reporting.netdata_graph`` response is itself a
    netdata-side failure, distinct from the ``disk.temperatures`` fallback
    failure it triggers -- both warn independently on their own failing
    transition (kayl-codes/aiotruenas PR #29 review), so each failing poll
    below carries two warnings, not one.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [
                {
                    "name": "disktemp",
                    "title": "Disk Temperature",
                    "vertical_label": "Celsius",
                }
            ],
            "reporting.netdata_graph": None,
            "disk.temperatures": "not-a-dict",
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                # netdata reading malformed -> netdata warns + fallback warns
                await state.get_disk()

                server.responses["reporting.netdata_graph"] = [
                    {
                        "identifier": "{serial}S1",
                        "aggregations": {"mean": {"sda": 35.0}},
                    }
                ]
                await state.get_disk()  # netdata covers sda -> both flags clear

                server.responses["reporting.netdata_graph"] = None
                # netdata fails again -> both must warn again
                await state.get_disk()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 4
    assert len(recoveries) == 1


async def test_get_disk_logs_warning_when_temperature_update_raises_unexpectedly(
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unexpected exception from the disk temperature update step --
    outside the fallback's own handled ``TrueNASError`` paths -- must still
    surface a warning and clear it again once the step recovers, instead of
    disappearing silently.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"disk.query": [_DISK_SDA]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)

            async def _raise_update() -> None:
                raise TrueNASError("boom")

            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                monkeypatch.setattr(state, "_update_disk_temperatures", _raise_update)
                await state.get_disk()

                async def _noop_update() -> None:
                    return None

                monkeypatch.setattr(state, "_update_disk_temperatures", _noop_update)
                await state.get_disk()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "disk temperature" in warnings[0].getMessage().lower()
    assert len(recoveries) == 1


async def test_get_systeminfo_normalizes_and_derives_uptime_epoch() -> None:
    raw_system_info = {
        "version": "TrueNAS-25.10.0",
        "hostname": "truenas",
        "uptime_seconds": 3600,
        "system_serial": "SN123",
        "system_product": "TrueNAS Mini",
        "system_manufacturer": "iXsystems",
        "physmem": 16_000_000_000,
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": raw_system_info},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_systeminfo()

    assert result["version"] == "TrueNAS-25.10.0"
    assert result["hostname"] == "truenas"
    assert result["system_serial"] == "SN123"
    assert result["memory-total_value"] == 16_000_000_000
    assert isinstance(result["uptimeEpoch"], int)
    assert result["uptimeEpoch"] > 0
    assert state.ds["system_info"] == result


async def test_get_systeminfo_logs_warning_on_unparsable_version(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """``get_systeminfo()``'s own, independent parse of the same ``version``
    field (shared cached state with ``_detect_version()``, but a separate
    code path) must warn once on an unparsable value and log recovery once a
    subsequent call succeeds -- mirroring ``_detect_version()``'s behavior
    for the same underlying fallback risk.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "version": "garbage",
                "system_manufacturer": "Supermicro",
                "system_product": "X11SPi-TF",
            }
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_systeminfo()

                server.responses["system.info"] = {
                    "version": "TrueNAS-25.10.0",
                    "system_manufacturer": "Supermicro",
                    "system_product": "X11SPi-TF",
                }
                await state.get_systeminfo()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "version" in warnings[0].getMessage().lower()
    assert "garbage" in warnings[0].getMessage()
    assert len(recoveries) == 1


async def test_systeminfo_and_detect_version_agree_on_missing_version_reason(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When the ``version`` key is absent outright (not just unparsable),
    ``get_systeminfo()`` and ``_detect_version()`` (via ``get_container()``)
    must log the same ``reason=`` text for their shared warning, even though
    ``get_systeminfo()`` reads through ``parse_api()``-normalized data (which
    defaults a missing key to the string ``"unknown"``) while
    ``_detect_version()`` reads the raw response directly (where a missing
    key is ``None``). Regression test for a gap the local silent-failure-
    hunter review found: before this fix, ``get_systeminfo()`` logged
    ``reason="unknown"`` and ``_detect_version()`` logged ``reason=None`` for
    the identical underlying failure under the identical shared warning key.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        # Non-empty but missing "version" -- a *fully* empty {} is now its
        # own, separate malformed case (see
        # test_get_systeminfo_logs_warning_on_empty_dict_system_info), which
        # would short-circuit before ever reaching the version check this
        # test exercises.
        responses={"system.info": {"hostname": "truenas"}, "virt.instance.query": []},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_systeminfo()
            systeminfo_warning = next(
                r
                for r in caplog.records
                if r.name == "aiotruenas.domain.state" and r.levelno == logging.WARNING
            )
            caplog.clear()

            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_container()
            detect_version_warning = next(
                r
                for r in caplog.records
                if r.name == "aiotruenas.domain.state" and r.levelno == logging.WARNING
            )

    assert systeminfo_warning.getMessage() == detect_version_warning.getMessage()


async def test_get_systeminfo_does_not_warn_when_version_already_cached(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A later poll's unparsable ``version`` field must not warn -- or
    imply that ``get_container()`` will fall back to legacy behavior -- once
    a version has already been cached from a prior successful poll, since
    that cached value stays valid and continues to gate correctly.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "version": "TrueNAS-26.0.0",
                "system_manufacturer": "Supermicro",
                "system_product": "X11SPi-TF",
            }
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_systeminfo()

                server.responses["system.info"] = {
                    "version": "garbage",
                    "system_manufacturer": "Supermicro",
                    "system_product": "X11SPi-TF",
                }
                await state.get_systeminfo()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    assert not warnings
    assert state._version == (26, 0)


async def test_get_systeminfo_logs_warning_on_non_dict_system_info(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A malformed (non-dict) ``system.info`` response must also warn once,
    not just an unparsable ``version`` field within an otherwise-valid dict --
    otherwise a caller that only ever polls via ``get_systeminfo()`` (never
    ``_detect_version()``/``get_container()``) gets no signal at all that
    ``system.info`` itself is stuck returning a malformed response.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": None},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_systeminfo()

                server.responses["system.info"] = {
                    "version": "TrueNAS-25.10.0",
                    "system_manufacturer": "Supermicro",
                    "system_product": "X11SPi-TF",
                }
                await state.get_systeminfo()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "malformed" in warnings[0].getMessage().lower()
    assert len(recoveries) == 1


async def test_get_systeminfo_warns_on_non_dict_even_with_version_already_cached(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Unlike an unparsable ``version`` field, a malformed (non-dict)
    ``system.info`` response must warn on this failing transition even once
    a version is already cached -- since it also freezes every *other*
    ``system_info`` field (uptime, memory, hostname, ...) on stale data, not
    just version detection. Regression test for a gap the local
    silent-failure-hunter review found: the first fix gated this warning on
    ``self._version is None``, matching the version-field case but silencing
    the far more common in-lifetime failure (version detected once, then
    ``system.info`` starts returning garbage on a later poll).
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "version": "TrueNAS-26.0.0",
                "system_manufacturer": "Supermicro",
                "system_product": "X11SPi-TF",
            }
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_systeminfo()
                assert state._version == (26, 0)

                server.responses["system.info"] = None
                await state.get_systeminfo()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "malformed" in warnings[0].getMessage().lower()
    assert state._version == (26, 0)


async def test_get_systeminfo_logs_warning_on_empty_dict_system_info(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A structurally empty ``{}`` ``system.info`` response must warn and be
    rejected just like a non-dict one -- unlike the five id-keyed endpoints,
    ``system_info`` has no id concept to check individual entries' emptiness
    against, so the top-level dict's own emptiness is the narrowest signal
    available. Matches ``get_smb()``'s equivalent check on its own flat-dict
    shape.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "version": "TrueNAS-25.10.0",
                "system_manufacturer": "Supermicro",
                "system_product": "X11SPi-TF",
            }
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_systeminfo()

                server.responses["system.info"] = {}
                await state.get_systeminfo()

                server.responses["system.info"] = {
                    "version": "TrueNAS-25.10.0",
                    "system_manufacturer": "Supermicro",
                    "system_product": "X11SPi-TF",
                }
                await state.get_systeminfo()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "malformed" in warnings[0].getMessage().lower()
    # Exactly one recovery: the initial successful poll does not log
    # "recovered" (nothing was failing yet), only the second good response
    # after the empty-dict poll does.
    assert len(recoveries) == 1


async def test_get_systeminfo_does_not_warn_on_partial_nonempty_response(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A non-empty ``system.info`` response missing individual fields is not
    malformed -- only a fully empty dict is. Guards against the empty-dict
    check above (``not raw``) accidentally broadening into something that
    also rejects ordinary partial responses (those fall through to
    ``parse_api()``, which resets each missing field to its own normalized
    default instead). Includes a valid ``version`` so the (unrelated)
    missing-version-field warning path isn't also triggered, keeping this
    test focused on the malformed-response check.
    Also includes manufacturer/product so the (also unrelated)
    virtualization-detection warning isn't triggered either.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "hostname": "truenas",
                "version": "TrueNAS-25.10.0",
                "system_manufacturer": "Supermicro",
                "system_product": "X11SPi-TF",
            }
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                result = await state.get_systeminfo()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    assert len(warnings) == 0
    assert result["hostname"] == "truenas"


async def test_get_systeminfo_keeps_previous_total_memory_on_bogus_physmem() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": {"physmem": 16_000_000_000}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            assert state.ds["system_info"]["memory-total_value"] == 16_000_000_000

            server.responses["system.info"] = {"physmem": 0}
            result = await state.get_systeminfo()

    assert result["memory-total_value"] == 16_000_000_000


async def test_get_systeminfo_keeps_previous_total_memory_on_infinite_physmem() -> None:
    """A non-finite physmem must not be cached, since a later usage-percent
    calculation (100 * (total - available) / total) would produce nan for
    an infinite total, and round(nan) (no ndigits) raises ValueError.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": {"physmem": 16_000_000_000}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()

            server.responses["system.info"] = {"physmem": float("inf")}
            result = await state.get_systeminfo()

    assert result["memory-total_value"] == 16_000_000_000


async def test_get_systeminfo_keeps_previous_total_memory_on_oversized_physmem() -> (
    None
):
    """An int too large to convert to float must not raise (OverflowError)."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": {"physmem": 16_000_000_000}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()

            server.responses["system.info"] = {"physmem": 10**400}
            result = await state.get_systeminfo()

    assert result["memory-total_value"] == 16_000_000_000


async def test_get_systeminfo_keeps_uptime_epoch_stable_on_oversized_uptime() -> None:
    """An int too large to convert to float must not raise (OverflowError)."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": {"uptime_seconds": 1000}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            first_epoch = state.ds["system_info"]["uptimeEpoch"]

            server.responses["system.info"] = {"uptime_seconds": 10**400}
            result = await state.get_systeminfo()

    assert result["uptimeEpoch"] == first_epoch


async def test_get_systeminfo_keeps_uptime_epoch_stable_within_tolerance() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": {"uptime_seconds": 1000}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            first_epoch = state.ds["system_info"]["uptimeEpoch"]

            # A few seconds of poll jitter in the reported uptime must not
            # move the derived boot-time epoch.
            server.responses["system.info"] = {"uptime_seconds": 1003}
            await state.get_systeminfo()

    assert state.ds["system_info"]["uptimeEpoch"] == first_epoch


async def test_get_systeminfo_preserves_previous_values_on_malformed_response() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": {"hostname": "truenas", "uptime_seconds": 500}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            previous = state.ds["system_info"]

            server.responses["system.info"] = None
            result = await state.get_systeminfo()

    assert result["hostname"] == "truenas"
    assert result is previous


async def test_get_systeminfo_preserves_previous_values_on_list_response() -> None:
    """A malformed list-shaped ``system.info`` response is rejected outright.

    Unlike a scalar/``None`` response (already caught by ``parse_api()``
    itself), a list of dicts would otherwise be accepted as ordinary
    multi-entry source data and applied to the singleton state entry by
    entry, letting unexpected extra entries silently overwrite cached
    fields.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": {"hostname": "truenas", "uptime_seconds": 500}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            previous = state.ds["system_info"]

            server.responses["system.info"] = [
                {"hostname": "bogus1"},
                {"hostname": "bogus2"},
            ]
            result = await state.get_systeminfo()

    assert result["hostname"] == "truenas"
    assert result is previous


async def test_get_systeminfo_preserves_previous_values_on_empty_dict_response() -> (
    None
):
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": {"hostname": "truenas", "uptime_seconds": 500}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            previous = state.ds["system_info"]

            server.responses["system.info"] = {}
            result = await state.get_systeminfo()

    assert result["hostname"] == "truenas"
    assert result is previous


async def test_get_systeminfo_derives_uptime_epoch_from_zero_uptime() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": {"uptime_seconds": 0}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_systeminfo()

    assert result["uptimeEpoch"] > 0


async def test_get_systemstats_updates_load_cpu_memory_arc_and_cputemp() -> None:
    def netdata_graph(params: list) -> Any:
        graph_name = params[0]
        if graph_name == "load":
            return [
                {
                    "legend": ["shortterm", "midterm", "longterm"],
                    "aggregations": {
                        "mean": {"shortterm": 0.5, "midterm": 0.75, "longterm": 1.0}
                    },
                }
            ]
        if graph_name == "cpu":
            return [{"legend": ["cpu"], "aggregations": {"mean": {"cpu": 12.345}}}]
        if graph_name == "cputemp":
            return [{"aggregations": {"mean": {"core0": 40.0, "core1": 45.5}}}]
        if graph_name == "memory":
            return [
                {
                    "legend": ["available"],
                    "aggregations": {"mean": {"available": 2000.0}},
                }
            ]
        if graph_name == "arcsize":
            return [{"legend": ["size"], "aggregations": {"mean": {"size": 1500.0}}}]
        raise AssertionError(f"unexpected graph {graph_name}")

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {"physmem": 8000.0},
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            result = await state.get_systemstats()

    assert result["load_shortterm"] == 0.5
    assert result["load_midterm"] == 0.75
    assert result["load_longterm"] == 1.0
    assert result["cpu_usage"] == 12.35
    assert result["cpu_temperature"] == 45.5
    assert result["memory-free_value"] == 2000.0
    assert result["memory-total_value"] == 8000.0
    assert result["memory-usage_percent"] == 75
    assert result["cache_size-arc_value"] == 1500.0
    assert state.ds["system_info"] == result


async def test_get_systemstats_skips_cputemp_on_virtual_machine() -> None:
    called_graphs: list[str] = []

    def netdata_graph(params: list) -> Any:
        called_graphs.append(params[0])
        return None

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "system_manufacturer": "QEMU",
                "system_product": "Standard PC",
            },
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            await state.get_systemstats()

    assert "cputemp" not in called_graphs


async def test_get_systeminfo_handles_unhashable_manufacturer() -> None:
    """A malformed list value must not raise (set membership needs hashable)."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "system_manufacturer": ["QEMU"],
                "system_product": ["Standard PC"],
            }
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_systeminfo()

    assert result["system_manufacturer"] == ["QEMU"]


async def test_get_systeminfo_does_not_reset_is_virtual_once_cached() -> None:
    """A later poll's response missing ``system_manufacturer``/``system_product``
    must not overwrite an already-cached ``True`` with the "unknown" default's
    ``False`` -- hardware/hypervisor identity cannot change for the lifetime of
    a running system, so once detected it stays cached, mirroring
    ``_detect_virtual()``'s own "detect once" guard.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "system_manufacturer": "QEMU",
                "system_product": "Standard PC",
            }
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            assert state._is_virtual is True

            server.responses["system.info"] = {}
            await state.get_systeminfo()

    assert state._is_virtual is True


async def test_get_systeminfo_does_not_cache_is_virtual_when_fields_missing() -> None:
    """A first-ever poll whose response is missing both
    ``system_manufacturer`` and ``system_product`` must leave
    ``self._is_virtual`` at ``None`` (not cache the "unknown" default's
    ``False``), so a later poll with real VM identity can still detect it --
    and ``get_systemstats()`` must then correctly skip ``cputemp``. Before
    this fix, this exact case permanently and silently misclassified a VM as
    physical hardware from its very first poll.
    """
    called_graphs: list[str] = []

    def netdata_graph(params: list) -> Any:
        called_graphs.append(params[0])
        return None

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {},
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            assert state._is_virtual is None

            server.responses["system.info"] = {
                "system_manufacturer": "QEMU",
                "system_product": "Standard PC",
            }
            await state.get_systeminfo()
            assert state._is_virtual is True

            await state.get_systemstats()

    assert "cputemp" not in called_graphs


async def test_get_systeminfo_does_not_cache_is_virtual_when_fields_are_null() -> None:
    """A first-ever poll where both fields are *present but null* (e.g. a
    dmidecode-less container) must leave ``self._is_virtual`` at ``None``,
    same as when the fields are missing entirely -- key presence alone is
    not usable detection evidence. A later poll with real VM identity must
    still be able to detect it.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "system_manufacturer": None,
                "system_product": None,
            }
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            assert state._is_virtual is None

            server.responses["system.info"] = {
                "system_manufacturer": "QEMU",
                "system_product": "Standard PC",
            }
            await state.get_systeminfo()
            assert state._is_virtual is True


async def test_get_systemstats_does_not_cache_is_virtual_when_fields_are_null() -> None:
    """Mirrors ``test_get_systeminfo_does_not_cache_is_virtual_when_fields_are_null``
    for ``_detect_virtual()``'s own cached-on-first-use path: a first poll
    with both fields present but null must not permanently mis-cache "not
    virtual" -- a later poll (here, via ``get_systeminfo()``) must still be
    able to detect it and have ``get_systemstats()`` skip ``cputemp``.
    """
    called_graphs: list[str] = []

    def netdata_graph(params: list) -> Any:
        called_graphs.append(params[0])
        return None

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "system_manufacturer": None,
                "system_product": None,
            },
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systemstats()
            assert state._is_virtual is None

            server.responses["system.info"] = {
                "system_manufacturer": "QEMU",
                "system_product": "Standard PC",
            }
            await state.get_systeminfo()
            assert state._is_virtual is True

            called_graphs.clear()
            await state.get_systemstats()

    assert "cputemp" not in called_graphs


async def test_get_systeminfo_does_not_cache_is_virtual_when_fields_are_blank() -> None:
    """A first-ever poll where both fields are *present but blank* (``""``,
    a known dmidecode "not set" sentinel distinct from ``None``/missing) must
    also leave ``self._is_virtual`` at ``None`` -- being a string is not by
    itself usable detection evidence. A later poll with real VM identity must
    still be able to detect it.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "system_manufacturer": "",
                "system_product": "  ",
            }
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            assert state._is_virtual is None

            server.responses["system.info"] = {
                "system_manufacturer": "QEMU",
                "system_product": "Standard PC",
            }
            await state.get_systeminfo()
            assert state._is_virtual is True


async def test_get_systemstats_does_not_cache_is_virtual_fields_blank() -> None:
    """Mirrors ``test_get_systeminfo_does_not_cache_is_virtual_when_fields_are_blank``
    for ``_detect_virtual()``'s own cached-on-first-use path: a first poll
    with both fields present but blank must not permanently mis-cache "not
    virtual" -- a later poll (here, via ``get_systeminfo()``) must still be
    able to detect it and have ``get_systemstats()`` skip ``cputemp``.
    """
    called_graphs: list[str] = []

    def netdata_graph(params: list) -> Any:
        called_graphs.append(params[0])
        return None

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "system_manufacturer": "",
                "system_product": "",
            },
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systemstats()
            assert state._is_virtual is None

            server.responses["system.info"] = {
                "system_manufacturer": "QEMU",
                "system_product": "Standard PC",
            }
            await state.get_systeminfo()
            assert state._is_virtual is True

            called_graphs.clear()
            await state.get_systemstats()

    assert "cputemp" not in called_graphs


async def test_get_systeminfo_detects_virtual_with_whitespace_padded_fields() -> None:
    """A known VM manufacturer/product padded with surrounding whitespace
    (e.g. ``"  QEMU  "``) must still be detected as virtual: the usability
    guard strips before checking for blankness, but the *stripped* value must
    also be what's passed to the exact-match detector -- passing the raw,
    unstripped value would fail the membership check and wrongly cache the
    host as physical.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "system_manufacturer": "  QEMU  ",
                "system_product": "",
            }
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            assert state._is_virtual is True


async def test_get_systeminfo_detects_virtual_with_whitespace_padded_product() -> None:
    """The product is stripped before the exact-match check, like the manufacturer."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "system_manufacturer": "",
                "system_product": "  VirtualBox  ",
            }
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            assert state._is_virtual is True


async def test_get_systeminfo_detects_virtual_with_non_string_manufacturer() -> None:
    """A malformed manufacturer must not raise or hide a VM product."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "system_manufacturer": ["QEMU"],
                "system_product": "Virtual Machine",
            }
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            assert state._is_virtual is True


async def test_get_systeminfo_logs_warning_when_is_virtual_fields_missing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Mirrors ``test_get_systeminfo_logs_warning_on_unparsable_version``:
    a response missing both virtualization-detection fields must warn once
    (while nothing is cached yet) and log recovery once a subsequent poll
    supplies them.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": {"version": "TrueNAS-25.10.0"}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_systeminfo()

                server.responses["system.info"] = {
                    "version": "TrueNAS-25.10.0",
                    "system_manufacturer": "QEMU",
                    "system_product": "Standard PC",
                }
                await state.get_systeminfo()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "virtual" in warnings[0].getMessage().lower()
    assert len(recoveries) == 1


async def test_detect_virtual_recovers_after_partial_response() -> None:
    """``get_systemstats()`` calling ``_detect_virtual()`` first against a
    response missing both fields must not permanently lock in "not virtual"
    either -- a later ``get_systeminfo()`` poll with real VM identity must
    still be able to detect it, and the *next* ``get_systemstats()`` call
    must then skip ``cputemp``. Covers the same regression as
    ``test_get_systeminfo_does_not_cache_is_virtual_when_fields_missing``,
    but entering through ``_detect_virtual()`` instead.
    """
    called_graphs: list[str] = []

    def netdata_graph(params: list) -> Any:
        called_graphs.append(params[0])
        return None

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {},
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systemstats()
            assert state._is_virtual is None
            assert "cputemp" in called_graphs

            called_graphs.clear()
            server.responses["system.info"] = {
                "system_manufacturer": "QEMU",
                "system_product": "Standard PC",
            }
            await state.get_systeminfo()
            assert state._is_virtual is True

            await state.get_systemstats()

    assert "cputemp" not in called_graphs


async def test_get_systemstats_skips_cputemp_on_vm_without_get_systeminfo() -> None:
    called_graphs: list[str] = []

    def netdata_graph(params: list) -> Any:
        called_graphs.append(params[0])
        return None

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "system_manufacturer": "QEMU",
                "system_product": "Standard PC",
            },
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systemstats()

    assert "cputemp" not in called_graphs


async def test_get_systemstats_enriches_interface_throughput() -> None:
    raw_interfaces = [
        {"id": "eno1", "name": "eno1", "state": {"link_state": "LINK_STATE_UP"}}
    ]

    def netdata_graph(params: list) -> Any:
        if params[0] == "interface":
            return [
                {
                    "identifier": "eno1",
                    "legend": ["received", "sent"],
                    "aggregations": {"mean": {"received": 8192.0, "sent": 4096.0}},
                }
            ]
        return None

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {},
            "interface.query": raw_interfaces,
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_interface()
            await state.get_systemstats()

    assert state.ds["interface"]["eno1"]["rx"] == 1000.0
    assert state.ds["interface"]["eno1"]["tx"] == 500.0


async def test_get_systemstats_keeps_previous_throughput_on_malformed_item() -> None:
    raw_interfaces = [
        {"id": "eno1", "name": "eno1", "state": {"link_state": "LINK_STATE_UP"}}
    ]
    call_count = 0

    def netdata_graph(params: list) -> Any:
        nonlocal call_count
        if params[0] != "interface":
            return None
        call_count += 1
        if call_count == 1:
            return [
                {
                    "identifier": "eno1",
                    "legend": ["received", "sent"],
                    "aggregations": {"mean": {"received": 8192.0, "sent": 4096.0}},
                }
            ]
        return [{"identifier": "eno1"}]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {},
            "interface.query": raw_interfaces,
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_interface()
            await state.get_systemstats()
            assert state.ds["interface"]["eno1"]["rx"] == 1000.0

            await state.get_systemstats()

    assert state.ds["interface"]["eno1"]["rx"] == 1000.0
    assert state.ds["interface"]["eno1"]["tx"] == 500.0


async def test_get_systemstats_skips_interface_query_without_prior_get_interface() -> (
    None
):
    called_graphs: list[str] = []

    def netdata_graph(params: list) -> Any:
        called_graphs.append(params[0])
        return None

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": {}, "reporting.netdata_graph": netdata_graph},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systemstats()

    assert "interface" not in called_graphs


async def test_get_systemstats_keeps_previous_value_on_malformed_graph() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {},
            "reporting.netdata_graph": lambda params: [
                {"legend": ["cpu"], "aggregations": {"mean": {"cpu": 20.0}}}
            ],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systemstats()
            assert state.ds["system_info"]["cpu_usage"] == 20.0

            server.responses["reporting.netdata_graph"] = None
            await state.get_systemstats()

    assert state.ds["system_info"]["cpu_usage"] == 20.0


async def test_get_systemstats_keeps_previous_value_when_graph_query_raises() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {},
            "reporting.netdata_graph": lambda params: [
                {"legend": ["cpu"], "aggregations": {"mean": {"cpu": 20.0}}}
            ],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systemstats()
            assert state.ds["system_info"]["cpu_usage"] == 20.0

            server.responses["reporting.netdata_graph"] = {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            }
            await state.get_systemstats()

    assert state.ds["system_info"]["cpu_usage"] == 20.0


async def test_get_systemstats_queries_graphs_when_virtual_detection_fails() -> None:
    """A failed lazy ``system.info`` (virtualization detection) call must not
    abort the rest of ``get_systemstats()`` -- each netdata graph is
    independent and best-effort, matching every other failure mode this
    endpoint already tolerates.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            },
            "reporting.netdata_graph": lambda params: [
                {"legend": ["cpu"], "aggregations": {"mean": {"cpu": 20.0}}}
            ],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_systemstats()

    assert result["cpu_usage"] == 20.0


async def test_get_systemstats_logs_warning_when_virtual_detection_raises(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A raising ``system.info`` call during virtualization detection must
    surface a warning and clear it again once the endpoint recovers -- even
    though a failed detection is never cached (see ``_detect_virtual()``),
    so every poll independently re-attempts it.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            },
            "reporting.netdata_graph": _well_formed_netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_systemstats()

                server.responses["system.info"] = {
                    "system_manufacturer": "Dell Inc.",
                    "system_product": "PowerEdge R730",
                }
                await state.get_systemstats()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "virtualization" in warnings[0].getMessage().lower()
    assert len(recoveries) == 1


async def test_get_systemstats_logs_warning_when_virtual_detection_malformed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A non-dict (but non-raising) ``system.info`` response during
    virtualization detection must surface a warning and clear it again once
    the endpoint recovers, just like a raised error -- regression test for
    the Pattern B bug where ``_detect_virtual()`` used to declare "recovered"
    before validating the response's shape.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": ["not", "a", "dict"],
            "reporting.netdata_graph": _well_formed_netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_systemstats()

                server.responses["system.info"] = {
                    "system_manufacturer": "Dell Inc.",
                    "system_product": "PowerEdge R730",
                }
                await state.get_systemstats()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "malformed" in warnings[0].getMessage().lower()
    assert len(recoveries) == 1


async def test_get_systemstats_fetches_graphs_concurrently() -> None:
    """Regression test for a sequential-fetch bug: all systemstats graphs
    must be requested concurrently (via ``asyncio.gather``), so one
    slow/unresponsive graph does not delay the others from even starting --
    see homeassistant-truenas PR #118, which hit exactly this with a
    sequential ``for`` loop.
    """
    expected_graphs = {"load", "cpu", "cputemp", "memory", "arcsize"}
    started: set[str] = set()
    all_started = asyncio.Event()

    async def fake_call(method: str, params: Any = None, **kwargs: Any) -> Any:
        if method == "system.info":
            return {}
        assert method == "reporting.netdata_graph"
        started.add(params[0])
        if started == expected_graphs:
            all_started.set()
        else:
            # If graphs were fetched one at a time, this call would already
            # hold the (implicit) turn while the others haven't started
            # yet, so waiting here for the rest to start would deadlock and
            # fail the test on timeout instead of hanging forever.
            await asyncio.wait_for(all_started.wait(), timeout=2)
        return [{"legend": ["cpu"], "aggregations": {"mean": {"cpu": 1.0}}}]

    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            client.call = fake_call  # type: ignore[method-assign]
            await state.get_systemstats()

    assert started == expected_graphs


async def test_systemstats_stale_graphs_empty_before_first_call() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)

    assert state.systemstats_stale_graphs == frozenset()


async def test_ups_stale_graphs_empty_before_first_call() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)

    assert state.ups_stale_graphs == frozenset()


def _well_formed_netdata_graph(params: list) -> Any:
    """Return a realistic, correctly-shaped response for every systemstats
    graph -- unlike a single shared fixture value, this lets a "full
    success" test actually succeed for every graph rather than only "cpu"
    (whose shape happens to also satisfy ``_netdata_max_mean``, used for
    "cputemp", but not the named-series lookups "load"/"memory"/"arcsize"
    need).
    """
    graph_name = params[0]
    if graph_name == "load":
        return [
            {
                "legend": ["shortterm", "midterm", "longterm"],
                "aggregations": {
                    "mean": {"shortterm": 0.5, "midterm": 0.75, "longterm": 1.0}
                },
            }
        ]
    if graph_name == "memory":
        return [
            {"legend": ["available"], "aggregations": {"mean": {"available": 2000.0}}}
        ]
    if graph_name == "arcsize":
        return [{"legend": ["size"], "aggregations": {"mean": {"size": 1500.0}}}]
    return [{"legend": ["cpu"], "aggregations": {"mean": {"cpu": 20.0}}}]


def _netdata_graph_with_usable_interface_reading(params: list) -> Any:
    """Like ``_well_formed_netdata_graph``, but with a genuinely parseable
    "interface" reading for identifier "eno1" -- the shared fixture has no
    "interface" branch by design (see its own docstring), so tests that need
    a real interface-throughput recovery use this instead.
    """
    if params[0] == "interface":
        return [
            {
                "identifier": "eno1",
                "legend": ["received", "sent"],
                "aggregations": {"mean": {"received": 100.0, "sent": 50.0}},
            }
        ]
    return _well_formed_netdata_graph(params)


async def test_systemstats_stale_graphs_empty_on_full_success() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {},
            "reporting.netdata_graph": _well_formed_netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systemstats()

    assert state.systemstats_stale_graphs == frozenset()


async def test_systemstats_stale_graphs_reports_failed_graph() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {},
            "reporting.netdata_graph": {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            },
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systemstats()

    assert state.systemstats_stale_graphs == frozenset(
        {"load", "cpu", "cputemp", "memory", "arcsize"}
    )


async def test_get_systemstats_logs_warning_for_single_stale_systemstat_graph(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Each systemstats graph tracks its own failing/recovered key (``f"systemstat:
    {graph_name}"``), so a single failing graph must warn without affecting the
    others, and its own recovery must not bleed into a different graph's key.
    """

    def netdata_graph(params: list) -> Any:
        graph_name = params[0]
        if graph_name == "cpu":
            return {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            }
        return _well_formed_netdata_graph(params)

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "system_manufacturer": "Supermicro",
                "system_product": "X11SPi-TF",
            },
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_systemstats()

                server.responses["reporting.netdata_graph"] = _well_formed_netdata_graph
                await state.get_systemstats()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "cpu" in warnings[0].getMessage()
    assert len(recoveries) == 1
    assert "cpu" in recoveries[0].getMessage()


async def test_systemstats_stale_graphs_reports_failed_interface_graph() -> None:
    raw_interfaces = [
        {"id": "eno1", "name": "eno1", "state": {"link_state": "LINK_STATE_UP"}}
    ]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {},
            "interface.query": raw_interfaces,
            "reporting.netdata_graph": lambda params: (
                {
                    "error": {
                        "code": -32603,
                        "message": "Internal error",
                        "data": {"error": 1, "errname": "EFAULT", "reason": None},
                    }
                }
                if params[0] == "interface"
                else [{"legend": ["cpu"], "aggregations": {"mean": {"cpu": 20.0}}}]
            ),
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_interface()
            await state.get_systemstats()

    assert "interface" in state.systemstats_stale_graphs
    assert "cpu" not in state.systemstats_stale_graphs


async def test_get_systemstats_logs_warning_when_interface_throughput_raises(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A raising interface-throughput netdata query must surface a warning
    and clear it again once the endpoint recovers, tracked independently of
    every other systemstats graph's own failing/recovered key.
    """
    raw_interfaces = [
        {"id": "eno1", "name": "eno1", "state": {"link_state": "LINK_STATE_UP"}}
    ]

    def netdata_graph(params: list) -> Any:
        if params[0] == "interface":
            return {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            }
        return _well_formed_netdata_graph(params)

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "system_manufacturer": "Supermicro",
                "system_product": "X11SPi-TF",
            },
            "interface.query": raw_interfaces,
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_interface()
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_systemstats()

                server.responses["reporting.netdata_graph"] = (
                    _netdata_graph_with_usable_interface_reading
                )
                await state.get_systemstats()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "interface throughput" in warnings[0].getMessage().lower()
    assert len(recoveries) == 1


async def test_get_systemstats_logs_warning_when_interface_throughput_unusable(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A non-raising ``interface`` netdata graph response that does not
    resolve to any usable rx/tx reading (e.g. an identifier not matching any
    known interface) must surface a warning, not a false "recovered" --
    regression test for the Pattern B bug where
    ``_refresh_interface_throughput()`` used to declare "recovered" before
    checking whether a reading was actually applied.
    """
    raw_interfaces = [
        {"id": "eno1", "name": "eno1", "state": {"link_state": "LINK_STATE_UP"}}
    ]

    def netdata_graph_with_unmatched_interface(params: list) -> Any:
        if params[0] == "interface":
            return [
                {
                    "identifier": "unknown0",
                    "legend": ["received", "sent"],
                    "aggregations": {"mean": {"received": 100.0, "sent": 50.0}},
                }
            ]
        return _well_formed_netdata_graph(params)

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {
                "system_manufacturer": "Supermicro",
                "system_product": "X11SPi-TF",
            },
            "interface.query": raw_interfaces,
            "reporting.netdata_graph": netdata_graph_with_unmatched_interface,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_interface()
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_systemstats()

                server.responses["reporting.netdata_graph"] = (
                    _netdata_graph_with_usable_interface_reading
                )
                await state.get_systemstats()

    state_records = [r for r in caplog.records if r.name == "aiotruenas.domain.state"]
    warnings = [r for r in state_records if r.levelno == logging.WARNING]
    recoveries = [
        r
        for r in state_records
        if r.levelno == logging.DEBUG and "recovered" in r.getMessage()
    ]
    assert len(warnings) == 1
    assert "no usable reading" in warnings[0].getMessage().lower()
    assert len(recoveries) == 1


async def test_systemstats_stale_graphs_reset_on_next_successful_call() -> None:
    call_count = 0

    def netdata_graph(params: list) -> Any:
        nonlocal call_count
        call_count += 1
        # 5 systemstats graphs (load, cpu, cputemp, memory, arcsize) are
        # queried per get_systemstats() call; fail all of them on the first
        # round, then succeed on the second.
        if call_count <= 5:
            return {
                "error": {
                    "code": -32603,
                    "message": "Internal error",
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            }
        return _well_formed_netdata_graph(params)

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": {}, "reporting.netdata_graph": netdata_graph},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systemstats()
            assert state.systemstats_stale_graphs

            await state.get_systemstats()

    assert state.systemstats_stale_graphs == frozenset()


async def test_systemstats_stale_graphs_reports_malformed_graph_without_rpc_error() -> (
    None
):
    """A graph query that succeeds (no ``TrueNASError``) but returns a
    malformed/empty payload must be reported as stale too -- not just an
    outright RPC failure. Otherwise a caller sees ``systemstats_stale_graphs``
    empty even though e.g. ``cpu_usage`` was silently left at its previous
    value.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {},
            "reporting.netdata_graph": _well_formed_netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systemstats()
            assert state.systemstats_stale_graphs == frozenset()

            server.responses["reporting.netdata_graph"] = lambda params: None
            await state.get_systemstats()

    assert "cpu" in state.systemstats_stale_graphs


async def test_systemstats_stale_graphs_reports_malformed_interface_without_error() -> (
    None
):
    """Mirrors the graph-level case above for the interface throughput
    enrichment: an RPC that succeeds but returns no usable interface entries
    must mark ``"interface"`` stale, not just an outright RPC failure.
    """
    raw_interfaces = [
        {"id": "eno1", "name": "eno1", "state": {"link_state": "LINK_STATE_UP"}}
    ]

    def netdata_graph(params: list) -> Any:
        if params[0] == "interface":
            return []
        return [{"legend": ["cpu"], "aggregations": {"mean": {"cpu": 20.0}}}]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {},
            "interface.query": raw_interfaces,
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_interface()
            await state.get_systemstats()

    assert "interface" in state.systemstats_stale_graphs
    assert "cpu" not in state.systemstats_stale_graphs


async def test_systemstats_stale_graphs_reports_interface_with_no_matching_id() -> None:
    """A graph response with entries is still "no usable reading" if none of
    its identifiers match a known interface, or their throughput is empty --
    both must mark ``"interface"`` stale, not just an empty/failed response.
    """
    raw_interfaces = [
        {"id": "eno1", "name": "eno1", "state": {"link_state": "LINK_STATE_UP"}}
    ]

    def netdata_graph(params: list) -> Any:
        if params[0] == "interface":
            return [
                {
                    "identifier": "unknown0",
                    "legend": ["received", "sent"],
                    "aggregations": {"mean": {"received": 8192.0, "sent": 4096.0}},
                },
                {"identifier": "eno1"},
            ]
        return [{"legend": ["cpu"], "aggregations": {"mean": {"cpu": 20.0}}}]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {},
            "interface.query": raw_interfaces,
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_interface()
            await state.get_systemstats()

    assert "interface" in state.systemstats_stale_graphs
    assert "cpu" not in state.systemstats_stale_graphs
    assert state.ds["interface"]["eno1"]["rx"] == 0


# --- stale_endpoints (endpoint-granular staleness API) -----------------------

_RPC_ERROR = {
    "error": {
        "code": -32603,
        "message": "Internal error",
        "data": {"error": 1, "errname": "EFAULT", "reason": None},
    }
}


async def test_stale_endpoints_empty_before_any_refresh() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)

    assert state.stale_endpoints == frozenset()


async def test_stale_endpoints_reports_smb_then_clears_on_recovery() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"smb.status": [{}, {}]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_smb()
            assert state.stale_endpoints == frozenset()

            server.responses["smb.status"] = None
            await state.get_smb()
            assert "smb" in state.stale_endpoints

            server.responses["smb.status"] = [{}, {}]
            await state.get_smb()
            assert "smb" not in state.stale_endpoints


async def test_stale_endpoints_reports_pool_then_clears_on_recovery() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_pool()
            assert "pool" not in state.stale_endpoints

            server.responses["pool.query"] = None
            await state.get_pool()
            assert "pool" in state.stale_endpoints

            server.responses["pool.query"] = [_POOL_TANK]
            await state.get_pool()
            assert "pool" not in state.stale_endpoints


async def test_stale_endpoints_reports_directoryservices_then_recovers() -> None:
    config = {"id": 1, "service_type": "LDAP", "enable": True}
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "directoryservices.config": config,
            "directoryservices.status": {"status": "HEALTHY"},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_directoryservices()
            assert "directoryservices" not in state.stale_endpoints

            server.responses["directoryservices.config"] = None
            await state.get_directoryservices()
            assert "directoryservices" in state.stale_endpoints

            server.responses["directoryservices.config"] = config
            await state.get_directoryservices()
            assert "directoryservices" not in state.stale_endpoints


async def test_stale_endpoints_reports_alerts_then_recovers() -> None:
    alert = {"uuid": "a1", "level": "CRITICAL", "formatted": "boom"}
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"alert.list": [alert]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_alerts()
            assert "alerts" not in state.stale_endpoints

            server.responses["alert.list"] = None
            await state.get_alerts()
            assert "alerts" in state.stale_endpoints

            server.responses["alert.list"] = [alert]
            await state.get_alerts()
            assert "alerts" not in state.stale_endpoints


async def test_stale_endpoints_reports_ups_on_discovery_failure_then_recovers() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscharge"}],
            "reporting.netdata_graph": lambda params: [
                {"aggregations": {"mean": {"ups1": 55.0}}}
            ],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_ups()
            assert "ups" not in state.stale_endpoints

            server.responses["reporting.netdata_graphs"] = _RPC_ERROR
            await state.get_ups()
            assert "ups" in state.stale_endpoints

            server.responses["reporting.netdata_graphs"] = [{"name": "upscharge"}]
            await state.get_ups()
            assert "ups" not in state.stale_endpoints


async def test_stale_endpoints_reports_ups_via_per_graph_stale_reading() -> None:
    """A discovered UPS graph that stops returning a usable reading keeps its
    previous field value -- ``stale_endpoints`` must flag ``"ups"`` off the
    self-clearing ``ups_stale_graphs`` set, not only off a failed discovery
    call.
    """

    def usable(params: list) -> Any:
        return [{"aggregations": {"mean": {"ups1": 55.0}}}]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscharge"}],
            "reporting.netdata_graph": usable,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_ups()
            assert "ups" not in state.stale_endpoints

            server.responses["reporting.netdata_graph"] = _RPC_ERROR
            await state.get_ups()
            assert state.ups_stale_graphs == frozenset({"upscharge"})
            assert "ups" in state.stale_endpoints

            server.responses["reporting.netdata_graph"] = usable
            await state.get_ups()
            assert "ups" not in state.stale_endpoints


async def test_stale_endpoints_ignores_permanently_failing_ups_graph() -> None:
    """A UPS graph that is discovered but whose ``reporting.netdata_graph``
    query fails on every poll from the very first one -- so it never produces
    a value and stays absent from ``ups_stale_graphs`` -- must NOT pin
    ``"ups"`` into ``stale_endpoints`` forever. The stuck ``ups_graph:<name>``
    fallback key is deliberately a non-endpoint key (a NUT driver that never
    reports "upscurrent" would otherwise make the whole UPS endpoint
    permanently unavailable).
    """
    import aiotruenas.domain.state as state_module

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "reporting.netdata_graphs": [{"name": "upscharge"}],
            "reporting.netdata_graph": _RPC_ERROR,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_ups()
            await state.get_ups()

    graph_key = f"{state_module._UPS_GRAPH_KEY_PREFIX}upscharge"
    assert state._fallback_failing.get(graph_key) is True
    assert state.ups_stale_graphs == frozenset()
    assert "ups" not in state.stale_endpoints
    assert state.stale_endpoints == frozenset()


async def test_stale_endpoints_ignores_disk_temperature_fallback_failure() -> None:
    """A failed disk-temperature enrichment must NOT flag ``"disk"``:
    ``disk.query`` (the primary result) is fresh, and a disk with no temp
    sensor would otherwise pin the whole endpoint stale forever.
    """
    import aiotruenas.domain.state as state_module

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [],
            "disk.temperatures": _RPC_ERROR,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_disk()

    # The enrichment path did fail...
    assert state._fallback_failing.get(state_module._KEY_DISK_TEMP_FALLBACK) is True
    # ...but the endpoint is not reported stale.
    assert "disk" not in state.stale_endpoints
    assert state.stale_endpoints == frozenset()


async def test_stale_endpoints_ignores_systemstats_graph_failure() -> None:
    """Failed systemstats netdata graphs surface only in
    ``systemstats_stale_graphs`` -- they enrich an already-fresh
    ``ds["system_info"]`` and must not flag the endpoint.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {"system_manufacturer": "Supermicro"},
            "reporting.netdata_graph": _RPC_ERROR,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            await state.get_systemstats()

    assert state.systemstats_stale_graphs  # the fine-grained signal fired
    assert "system_info" not in state.stale_endpoints
    assert state.stale_endpoints == frozenset()


async def test_stale_endpoints_ignores_interface_throughput_failure() -> None:
    """A failed interface-throughput enrichment surfaces only in
    ``systemstats_stale_graphs`` (named ``"interface"``), never as a
    ``stale_endpoints`` entry -- ``interface.query`` is the primary result.
    """
    raw_interfaces = [
        {"id": "eno1", "name": "eno1", "state": {"link_state": "LINK_STATE_UP"}}
    ]

    def netdata_graph(params: list) -> Any:
        if params[0] == "interface":
            return _RPC_ERROR
        return [{"legend": ["cpu"], "aggregations": {"mean": {"cpu": 20.0}}}]

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {"system_manufacturer": "Supermicro"},
            "interface.query": raw_interfaces,
            "reporting.netdata_graph": netdata_graph,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_interface()
            await state.get_systemstats()

    assert "interface" in state.systemstats_stale_graphs
    assert "interface" not in state.stale_endpoints


async def test_stale_endpoints_ignores_version_and_virtual_detection_failure() -> None:
    """A ``system.info`` response that is a valid dict but lacks a parseable
    version and manufacturer/product still freshly populates the core
    ``ds["system_info"]`` fields -- the failed capability detection must not
    flag the endpoint (a dmidecode-less container would never recover).
    """
    import aiotruenas.domain.state as state_module

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": {"version": "not-a-version", "hostname": "nas", "physmem": 8}
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()

    assert state._fallback_failing.get(state_module._KEY_DETECT_VERSION) is True
    assert state._fallback_failing.get(state_module._KEY_DETECT_VIRTUAL) is True
    assert state.ds["system_info"]["hostname"] == "nas"
    assert state.stale_endpoints == frozenset()


async def test_stale_endpoints_reports_system_info_on_malformed_response() -> None:
    good_info = {
        "version": "TrueNAS-25.04.0",
        "physmem": 8,
        "system_manufacturer": "Supermicro",
        "system_product": "X11SPi-TF",
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": good_info},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            assert "system_info" not in state.stale_endpoints

            server.responses["system.info"] = None
            await state.get_systeminfo()
            assert "system_info" in state.stale_endpoints

            server.responses["system.info"] = good_info
            await state.get_systeminfo()
            assert "system_info" not in state.stale_endpoints


async def test_stale_endpoints_reports_system_info_on_empty_dict_response() -> None:
    good_info = {
        "version": "TrueNAS-25.04.0",
        "physmem": 8,
        "system_manufacturer": "Supermicro",
        "system_product": "X11SPi-TF",
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"system.info": good_info},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_systeminfo()
            assert "system_info" not in state.stale_endpoints

            server.responses["system.info"] = {}
            await state.get_systeminfo()
            assert "system_info" in state.stale_endpoints

            server.responses["system.info"] = good_info
            await state.get_systeminfo()
            assert "system_info" not in state.stale_endpoints


async def test_stale_endpoints_ignores_detect_version_malformed_system_info() -> None:
    """A malformed ``system.info`` response reached via ``_detect_version()``
    (through ``get_container()``, before ``get_systeminfo()`` has ever run)
    must not flag ``"system_info"`` in ``stale_endpoints`` -- that method
    never refreshes ``ds["system_info"]``, so its own RPC failure says
    nothing about whether that endpoint's data is stale. Regression test for
    a Sourcery finding on PR #44: ``_detect_version()`` previously reused
    ``get_systeminfo()``'s own fallback key for its malformed-response check,
    so this exact sequence falsely marked ``"system_info"`` stale.
    """
    import aiotruenas.domain.state as state_module

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": None,
            "virt.instance.query": [],
            "container.query": [],
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_container()

    assert state._fallback_failing.get(state_module._KEY_DETECT_VERSION) is True
    assert state_module._KEY_SYSTEM_INFO not in state._fallback_failing
    assert "system_info" not in state.stale_endpoints
    assert state.stale_endpoints == frozenset()


async def test_stale_endpoints_reports_dataset_then_recovers() -> None:
    """``pool.dataset.query`` had no fallback tracking at all before -- a
    malformed/failed response silently kept the previous dataset snapshot
    with no signal anywhere. Gap #3 from PR #44's known-gaps list.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"pool.dataset.query": [_ROOT_DATASET]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_dataset()
            assert "dataset" not in state.stale_endpoints

            server.responses["pool.dataset.query"] = None
            await state.get_dataset()
            assert "dataset" in state.stale_endpoints

            server.responses["pool.dataset.query"] = [_ROOT_DATASET]
            await state.get_dataset()
            assert "dataset" not in state.stale_endpoints


async def test_stale_endpoints_reports_pool_for_stale_dataset_capacity() -> None:
    """A pool whose capacity is derived from its root dataset (see
    ``_apply_pool_capacity()``) must flag ``"pool"`` stale when
    ``pool.dataset.query`` falls back to cached data, even though
    ``pool.query`` itself refreshed cleanly -- a field-level fallback
    sourced from a different endpoint's RPC call.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_pool()
            assert "pool" not in state.stale_endpoints

            server.responses["pool.dataset.query"] = None
            await state.get_pool()
            assert "dataset" in state.stale_endpoints
            assert "pool" in state.stale_endpoints
            # pool.query's own fields are unaffected -- only the dependency
            # key fired, not _KEY_POOL_QUERY itself.
            import aiotruenas.domain.state as state_module

            assert state._fallback_failing.get(state_module._KEY_POOL_QUERY) is not True

            server.responses["pool.dataset.query"] = [_ROOT_DATASET]
            await state.get_pool()
            assert "pool" not in state.stale_endpoints
            assert "dataset" not in state.stale_endpoints


async def test_stale_endpoints_ignores_stale_dataset_without_root_dataset() -> None:
    """A stale ``pool.dataset.query`` must not flag ``"pool"`` when no pool
    in this refresh actually has a root dataset to depend on -- e.g. a
    boot-pool-only system. Flagging it anyway would be a false positive:
    the boot-pool's capacity always falls back to its own free/size, never
    to dataset data.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": None,
            "pool.query": [],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_pool()

    assert "dataset" in state.stale_endpoints
    assert "pool" not in state.stale_endpoints


async def test_add_boot_pool_keeps_previous_entry_on_malformed_response() -> None:
    """A malformed/empty ``boot.get_state()`` response must not silently
    drop the boot-pool from ``ds["pool"]`` -- the previously cached entry is
    carried over instead, and ``"pool"`` is reported stale. Gap #2 from PR
    #44's known-gaps list: this call site previously had no
    ``_note_fallback_outcome()`` call at all, and dropped the entity
    outright rather than keeping the last known snapshot like every other
    primary RPC result in this module.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_pool()
            assert "boot-pool" in state.ds["pool"]
            previous_boot = state.ds["pool"]["boot-pool"]
            assert "pool" not in state.stale_endpoints

            server.responses["boot.get_state"] = None
            result = await state.get_pool()
            assert "boot-pool" in result
            assert result["boot-pool"] == previous_boot
            assert "pool" in state.stale_endpoints

            server.responses["boot.get_state"] = _BOOT_POOL
            await state.get_pool()
            assert "pool" not in state.stale_endpoints


async def test_add_boot_pool_treats_unhashable_guid_as_malformed() -> None:
    """A ``boot.get_state()`` response whose (possibly name-derived) ``guid``
    is unhashable (e.g. a list) must be treated the same as a malformed
    response -- carrying over the previous boot-pool entry -- rather than
    being stored in ``self._boot_pool_uid``, which would raise ``TypeError``
    from ``dict.get()`` the next time a carry-over is attempted.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_pool()
            previous_boot = state.ds["pool"]["boot-pool"]

            server.responses["boot.get_state"] = {
                **_BOOT_POOL,
                "name": ["not", "hashable"],
            }
            result = await state.get_pool()
            assert result["boot-pool"] == previous_boot
            assert "pool" in state.stale_endpoints

            # A second consecutive unhashable-guid response must still carry
            # the same previous entry over -- self._boot_pool_uid must not
            # have been corrupted by the first failed attempt.
            result = await state.get_pool()
            assert result["boot-pool"] == previous_boot

            server.responses["boot.get_state"] = _BOOT_POOL
            await state.get_pool()
            assert "pool" not in state.stale_endpoints


async def test_add_boot_pool_treats_none_guid_as_malformed() -> None:
    """A ``boot.get_state()`` response with an explicit ``None`` "name" (and
    thus a ``None``-derived ``guid``) must also be treated as malformed --
    ``isinstance(None, Hashable)`` is ``True``, so a bare hashability check
    alone would accept it, silently drop the boot-pool from ``ds["pool"]``,
    report a false "recovered", and overwrite ``self._boot_pool_uid`` with
    ``None``, permanently breaking every later carry-over attempt.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK],
            "boot.get_state": _BOOT_POOL,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_pool()
            previous_boot = state.ds["pool"]["boot-pool"]

            server.responses["boot.get_state"] = {**_BOOT_POOL, "name": None}
            result = await state.get_pool()
            assert result["boot-pool"] == previous_boot
            assert "pool" in state.stale_endpoints

            server.responses["boot.get_state"] = _BOOT_POOL
            result = await state.get_pool()
            assert result["boot-pool"]["name"] == "boot-pool"
            assert "pool" not in state.stale_endpoints


async def test_add_boot_pool_does_not_flag_pool_stale_without_prior_entry() -> None:
    """A malformed ``boot.get_state()`` response must not flag "pool" stale
    when there is no previously cached boot-pool entry to carry over (e.g.
    ``boot.get_state`` has never once succeeded) -- there is nothing stale
    to report, matching ``stale_endpoints``'s "carried the corresponding
    prior value over" contract and ``ups_stale_graphs``'s precedent that a
    value which has never existed has nothing stale to report. Otherwise a
    persistently failing ``boot.get_state`` would pin "pool" permanently
    stale even while ``pool.query`` itself keeps refreshing cleanly.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [_POOL_TANK],
            "boot.get_state": None,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_pool()
            assert "boot-pool" not in result
            assert "pool" not in state.stale_endpoints

            result = await state.get_pool()
            assert "boot-pool" not in result
            assert "pool" not in state.stale_endpoints

            server.responses["boot.get_state"] = _BOOT_POOL
            result = await state.get_pool()
            assert "boot-pool" in result
            assert "pool" not in state.stale_endpoints


async def test_stale_endpoints_reports_interface_then_recovers() -> None:
    raw_interfaces = [
        {"id": "eno1", "name": "eno1", "state": {"link_state": "LINK_STATE_UP"}}
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"interface.query": raw_interfaces},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_interface()
            assert "interface" not in state.stale_endpoints

            server.responses["interface.query"] = None
            await state.get_interface()
            assert "interface" in state.stale_endpoints

            server.responses["interface.query"] = raw_interfaces
            await state.get_interface()
            assert "interface" not in state.stale_endpoints


async def test_stale_endpoints_reports_scrub_then_recovers() -> None:
    raw_scrubs = [{"id": 1, "pool_name": "tank", "enabled": True}]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"pool.scrub.query": raw_scrubs},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_scrub()
            assert "scrub" not in state.stale_endpoints

            server.responses["pool.scrub.query"] = None
            await state.get_scrub()
            assert "scrub" in state.stale_endpoints

            server.responses["pool.scrub.query"] = raw_scrubs
            await state.get_scrub()
            assert "scrub" not in state.stale_endpoints


async def test_stale_endpoints_reports_service_then_recovers() -> None:
    raw_services = [
        {"id": 1, "service": "cifs", "name": "SMB", "enable": True, "state": "RUNNING"}
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"service.query": raw_services},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_service()
            assert "service" not in state.stale_endpoints

            server.responses["service.query"] = None
            await state.get_service()
            assert "service" in state.stale_endpoints

            server.responses["service.query"] = raw_services
            await state.get_service()
            assert "service" not in state.stale_endpoints


@pytest.mark.parametrize("unusable_service_query", [[None], [{}]])
async def test_stale_endpoints_reports_service_for_unusable_entries(
    unusable_service_query: list[Any],
) -> None:
    """A non-empty ``service.query`` response containing no id-bearing
    entries is just as untrustworthy as ``None``: ``parse_api()`` leaves the
    cached snapshot untouched either way (its pruning guard only fires once
    at least one entry resolves to a uid), so ``_note_primary_query_outcome``
    must flag it too instead of reporting a false "fresh". An empty list
    ([]) is exempt -- that legitimately means "no services left", covered by
    ``test_stale_endpoints_reports_service_then_recovers``.
    """
    raw_services = [
        {"id": 1, "service": "cifs", "name": "SMB", "enable": True, "state": "RUNNING"}
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"service.query": raw_services},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            result = await state.get_service()
            assert "service" not in state.stale_endpoints

            server.responses["service.query"] = unusable_service_query
            result2 = await state.get_service()
            assert result2 == result
            assert "service" in state.stale_endpoints

            server.responses["service.query"] = raw_services
            await state.get_service()
            assert "service" not in state.stale_endpoints


async def test_stale_endpoints_reports_vm_then_recovers() -> None:
    raw_vms = [
        {
            "id": 1,
            "name": "vm1",
            "type": "KVM",
            "vcpus": 2,
            "memory": 2097152,
            "autostart": True,
            "description": "Debian",
            "status": {"state": "RUNNING"},
        }
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"vm.query": raw_vms},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            await state.get_vm()
            assert "vm" not in state.stale_endpoints

            server.responses["vm.query"] = None
            await state.get_vm()
            assert "vm" in state.stale_endpoints

            server.responses["vm.query"] = raw_vms
            await state.get_vm()
            assert "vm" not in state.stale_endpoints


def test_stale_endpoints_fallback_keys_are_classified_exactly_once() -> None:
    """Every ``_KEY_*`` / key-prefix constant must be classified exactly once
    as either an endpoint key or a deliberate non-endpoint (enrichment /
    capability-detection) key -- so a renamed or newly added key can't
    silently fall through ``stale_endpoints`` unnoticed.
    """
    import aiotruenas.domain.state as m

    key_constants = {
        value
        for name, value in vars(m).items()
        if name.startswith("_KEY_") and isinstance(value, str)
    }
    # Runtime-built keys are matched by prefix; introspect every
    # ``*_KEY_PREFIX`` module constant so a newly added one is covered here
    # without editing this test.
    prefix_constants = {
        value
        for name, value in vars(m).items()
        if name.endswith("_KEY_PREFIX") and isinstance(value, str)
    }

    endpoint_keys = set(m._FALLBACK_KEY_ENDPOINTS)
    non_endpoint_keys = set(m._NON_ENDPOINT_FALLBACK_KEYS)
    assert endpoint_keys.isdisjoint(non_endpoint_keys)
    assert endpoint_keys | non_endpoint_keys == key_constants

    # Every runtime-built key prefix is currently a deliberate non-endpoint
    # one -- ``stale_endpoints`` never resolves an endpoint by prefix.
    assert m._NON_ENDPOINT_FALLBACK_KEY_PREFIXES == prefix_constants

    # The resolver returns the mapped endpoint for endpoint keys and None for
    # the deliberate non-endpoint ones (and for an unknown key).
    for key, endpoint in m._FALLBACK_KEY_ENDPOINTS.items():
        assert TrueNASState._fallback_endpoint(key) == endpoint
    for key in m._NON_ENDPOINT_FALLBACK_KEYS:
        assert TrueNASState._fallback_endpoint(key) is None
    for prefix in m._NON_ENDPOINT_FALLBACK_KEY_PREFIXES:
        assert TrueNASState._fallback_endpoint(f"{prefix}example") is None
    assert TrueNASState._fallback_endpoint("no_such_key") is None


async def test_stale_endpoints_mapping_values_are_real_ds_keys() -> None:
    import aiotruenas.domain.state as state_module

    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)

    mapped = set(state_module._FALLBACK_KEY_ENDPOINTS.values())
    assert mapped <= set(state.ds)


# --- remote text in the state layer's log lines --------------------------

_FORGED = "boom\nFORGED entry"


def _state_log_messages(
    caplog: pytest.LogCaptureFixture, level: int, needle: str
) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == "aiotruenas.domain.state"
        and r.levelno == level
        and needle in r.getMessage()
    ]


def _assert_single_escaped_line(message: str) -> None:
    """The remote text is still readable, but as one line: its newline is
    escaped, so it cannot start a forged log entry."""
    assert "\n" not in message
    assert "\\n" in message
    assert "FORGED" in message


@pytest.mark.parametrize(
    ("response", "needle"),
    [
        (
            {
                "error": {
                    "code": -32603,
                    "message": _FORGED,
                    "data": {"error": 1, "errname": "EFAULT", "reason": None},
                }
            },
            "Failed to update SMB connection count",
        ),
        (_FORGED, "Malformed 'smb.status' response"),
    ],
    ids=["error-message", "malformed-string"],
)
async def test_failure_warning_escapes_remote_text(
    response: Any, needle: str, caplog: pytest.LogCaptureFixture
) -> None:
    """The failing-transition WARNING shows the server's error message or a
    malformed string payload as an escaped repr, not as raw lines."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"core.set_options": {}, "smb.status": response},
    ) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_smb()

    messages = _state_log_messages(caplog, logging.WARNING, needle)
    assert len(messages) == 1
    _assert_single_escaped_line(messages[0])


async def test_eacces_info_line_escapes_remote_text(
    caplog: pytest.LogCaptureFixture,
) -> None:
    refused = {
        "error": {
            "code": -32603,
            "message": _FORGED,
            "data": {"error": 13, "errname": "EACCES", "reason": None},
        }
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"core.set_options": {}, "smb.status": refused},
    ) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_smb()

    messages = _state_log_messages(caplog, logging.INFO, "FULL_ADMIN")
    assert len(messages) == 1
    _assert_single_escaped_line(messages[0])


async def test_unrecognized_alert_level_logs_escape_the_alert_uuid(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The alert uuid is remote text too: both the first-seen WARNING and the
    repeat DEBUG line show it escaped."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "alert.list": [
                {"uuid": "a1\nFORGED entry", "level": "SEVERE"},
                {"uuid": "a2\nFORGED entry", "level": "SEVERE"},
            ]
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_alerts()

    first_seen = _state_log_messages(caplog, logging.WARNING, "alert level")
    repeat = _state_log_messages(caplog, logging.DEBUG, "Unrecognized level")
    assert len(first_seen) == len(repeat) == 1
    _assert_single_escaped_line(first_seen[0])
    _assert_single_escaped_line(repeat[0])
    # Still the repr of a string: quoted, not a bare ``str()``.
    assert "(alert 'a1\\nFORGED entry')" in first_seen[0]
    assert "on alert 'a2\\nFORGED entry'," in repeat[0]


@pytest.mark.parametrize(
    "reason",
    [
        _FORGED,
        _FORGED.replace("\n", "\r"),
        _FORGED.replace("\n", "\x1b[2K"),
        ("model", _FORGED),
        {"k": _FORGED},
        TrueNASCallError(_FORGED),
    ],
    ids=["newline", "carriage-return", "escape-sequence", "tuple", "dict", "error"],
)
@pytest.mark.parametrize(
    "template", ["Custom failure: %s", ""], ids=["warning", "generic"]
)
async def test_note_fallback_outcome_logs_any_reason_as_one_escaped_line(
    reason: object, template: str, caplog: pytest.LogCaptureFixture
) -> None:
    """Both branches (a caller's ``warning`` template and the generic
    "Fallback path" line) log the reason by repr, whatever its type."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        state._note_fallback_outcome("k", failed=True, warning=template, reason=reason)

    messages = _state_log_messages(caplog, logging.WARNING, "")
    assert len(messages) == 1
    assert "FORGED" in messages[0]
    assert all(ch not in messages[0] for ch in "\n\r\x1b")


class _BrokenRepr:
    def __repr__(self) -> str:
        raise ValueError("no repr")


class _CountingRepr:
    """Counts how often it is turned into text."""

    def __init__(self) -> None:
        self.count = 0

    def __repr__(self) -> str:
        self.count += 1
        return "'counted'"


def _nested_beyond_the_recursion_limit() -> list[Any]:
    value: list[Any] = []
    for _ in range(sys.getrecursionlimit() * 100):
        value = [value]
    return value


@pytest.mark.parametrize(
    ("make_reason", "placeholder"),
    [
        (_nested_beyond_the_recursion_limit, "<unrepresentable list: RecursionError>"),
        (_BrokenRepr, "<unrepresentable _BrokenRepr: ValueError>"),
    ],
    ids=["too-deeply-nested", "repr-raises"],
)
@pytest.mark.parametrize(
    ("template", "prefix"),
    [("Custom failure: %s", "Custom failure: "), ("", "Fallback path 'k' failed: ")],
    ids=["warning", "generic"],
)
async def test_note_fallback_outcome_survives_a_reason_without_a_repr(
    make_reason: Callable[[], object],
    placeholder: str,
    template: str,
    prefix: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The reason is turned into text here, before logging, so a value whose
    ``repr()`` fails must not abort the refresh that only reports it: the
    failure is still recorded and warned about once, with a placeholder that
    names the type and the error class (never the error's text). Both
    branches (a caller's template and the generic line) share that text."""
    reason = make_reason()
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        for _ in range(2):
            state._note_fallback_outcome(
                "k", failed=True, warning=template, reason=reason
            )

    messages = _state_log_messages(caplog, logging.WARNING, "")
    assert messages == [f"{prefix}{placeholder}"]
    assert state._fallback_failing["k"] is True


def test_unrecognized_alert_level_logs_survive_a_uuid_without_a_repr(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An alert uuid is not a dict key, so it can be a list nested past the
    recursion limit. A ``%r`` argument would lose the record when logging
    formats it; both the WARNING and the repeat DEBUG line must still appear."""
    monkeypatch.setattr(state_module, "_WARNED_ALERT_LEVELS", set())
    alert = {"uuid": _nested_beyond_the_recursion_limit(), "level": "SEVERE"}
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        state_module._alert_level(alert)
        state_module._alert_level(alert)

    first_seen = _state_log_messages(caplog, logging.WARNING, "alert level")
    repeat = _state_log_messages(caplog, logging.DEBUG, "Unrecognized level")
    assert len(first_seen) == len(repeat) == 1
    assert "(alert <unrepresentable list: RecursionError>)" in first_seen[0]
    assert "on alert <unrepresentable list: RecursionError>," in repeat[0]


def test_repeated_unrecognized_alert_level_does_not_format_the_uuid_without_debug(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A repeat is logged on every poll, at DEBUG only. While DEBUG is off, the
    uuid must not be turned into text for a record that is discarded; the first
    occurrence (a WARNING) is emitted, so it is."""
    monkeypatch.setattr(state_module, "_WARNED_ALERT_LEVELS", set())
    calls = _CountingRepr()

    alert = {"uuid": calls, "level": "SEVERE"}
    with caplog.at_level(logging.INFO, logger="aiotruenas.domain.state"):
        state_module._alert_level(alert)
        after_warning = calls.count
        for _ in range(3):
            state_module._alert_level(alert)

    assert after_warning >= 1
    assert calls.count == after_warning


async def test_invalid_temperature_log_formats_the_value_only_when_emitted(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The invalid-temperature line is DEBUG and repeats on every poll: with
    DEBUG off, the server's value is not turned into text."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
    state._ds["disk"] = {"u1": {"name": "sda"}}
    value = _CountingRepr()

    async def call(method: str, params: Any = None, **_: Any) -> Any:
        return {"sda": value}

    monkeypatch.setattr(client, "call", call)
    with caplog.at_level(logging.INFO, logger="aiotruenas.domain.state"):
        await state._fallback_disk_temperatures(["u1"])
    assert value.count == 0

    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        await state._fallback_disk_temperatures(["u1"])
    assert value.count >= 1
    assert _state_log_messages(caplog, logging.DEBUG, "Invalid temperature")


async def test_failure_reason_is_formatted_only_when_the_warning_is_emitted(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """With the logger above WARNING the reason, a server payload, is not
    turned into text; the failure is still recorded."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
    reason = _CountingRepr()
    with caplog.at_level(logging.CRITICAL, logger="aiotruenas.domain.state"):
        state._note_fallback_outcome("k", failed=True, reason=reason)

    assert reason.count == 0
    assert state._fallback_failing["k"] is True

    with caplog.at_level(logging.WARNING, logger="aiotruenas.domain.state"):
        state._note_fallback_outcome("k2", failed=True, reason=reason)

    assert reason.count >= 1
    assert _state_log_messages(caplog, logging.WARNING, "Fallback path 'k2'") == [
        "Fallback path 'k2' failed: 'counted'"
    ]


async def test_smb_refusal_log_survives_an_error_message_without_a_repr(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The error's message is whatever the server sent (``_errors`` does not
    coerce it), so ``%r`` on the error could lose the INFO line."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
    err = TrueNASCallError(_nested_beyond_the_recursion_limit(), errname="EACCES")  # type: ignore[arg-type]
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        assert state._latch_smb_denied(err) is True

    messages = _state_log_messages(caplog, logging.INFO, "was refused")
    assert len(messages) == 1
    assert "(<unrepresentable TrueNASCallError: RecursionError>)" in messages[0]


async def test_directoryservices_unsupported_log_survives_an_errname_without_a_repr(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """``code`` and ``errname`` are taken from the server's error object as
    they are, so one of them can be a list nested past the recursion limit
    while the other matches the check that led here."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
    err = TrueNASCallError(
        "no such method",
        code=-32601,
        errname=_nested_beyond_the_recursion_limit(),  # type: ignore[arg-type]
    )
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        state._note_directoryservices_unsupported(err)

    messages = _state_log_messages(caplog, logging.DEBUG, "is not available")
    assert len(messages) == 1
    assert (
        "(code=-32601, errname=<unrepresentable list: RecursionError>)" in messages[0]
    )


async def test_invalid_temperature_log_survives_a_value_without_a_repr(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A ``disk.temperatures`` value is remote text and not a dict key, so a
    list nested past the recursion limit must not lose the DEBUG line."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
    state._ds["disk"] = {"u1": {"name": "sda"}}

    async def call(method: str, params: Any = None, **_: Any) -> Any:
        return {"sda": _nested_beyond_the_recursion_limit()}

    monkeypatch.setattr(client, "call", call)
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        await state._fallback_disk_temperatures(["u1"])

    messages = _state_log_messages(caplog, logging.DEBUG, "Invalid temperature")
    assert len(messages) == 1
    assert (
        "value <unrepresentable list: RecursionError> for disk uid='u1'"
        in (messages[0])
    )


@pytest.mark.parametrize(
    ("figures", "needle"),
    [
        ({"size": 1000, "allocated": 2000, "free": 500}, "Implausible capacity"),
        ({"size": 1000, "allocated": 100, "free": 650}, "Inconsistent capacity"),
    ],
    ids=["implausible", "inconsistent"],
)
async def test_pool_capacity_debug_lines_escape_the_pool_id(
    figures: dict[str, int], needle: str, caplog: pytest.LogCaptureFixture
) -> None:
    """The pool id comes from the server: its DEBUG capacity lines show it
    escaped."""
    pool = {
        **_POOL_TANK,
        "guid": "111\nFORGED entry",
        "path": "/mnt/other",
        "name": "other",
        **figures,
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.dataset.query": [_ROOT_DATASET],
            "pool.query": [pool],
            "boot.get_state": {},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_pool()

    messages = _state_log_messages(caplog, logging.DEBUG, needle)
    assert len(messages) == 1
    _assert_single_escaped_line(messages[0])


_DISK_NAME = "sda\nFORGED name"
_DISK_UID_A = "{serial}A\nFORGED A"
_DISK_UID_B = "{serial}B\nFORGED B"


@pytest.mark.parametrize(
    ("temperatures", "expected"),
    [
        (
            {"elsewhere": 30.0},
            {
                # One line holding the key and both ids, in any order.
                "Disk mapping collision": [
                    (repr(_DISK_NAME), repr(_DISK_UID_A), repr(_DISK_UID_B))
                ],
                "No matching temperature entry": [
                    (f"uid={_DISK_UID_A!r}",),
                    (f"uid={_DISK_UID_B!r}",),
                ],
            },
        ),
        (
            {_DISK_NAME: "hot"},
            {
                "Invalid temperature value": [
                    ("'hot'", f"uid={_DISK_UID_A!r}"),
                    ("'hot'", f"uid={_DISK_UID_B!r}"),
                ]
            },
        ),
    ],
    ids=["no-entry", "invalid-value"],
)
async def test_disk_debug_lines_escape_server_derived_ids(
    temperatures: dict[str, Any],
    expected: dict[str, list[tuple[str, ...]]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Two disks sharing a name collide in the name map, so ``disk.temperatures``
    decides their temperature: with no entry for them, or a non-numeric one,
    the DEBUG lines show the disk ids (and the colliding key) as one-line reprs.
    The key and each id carry their own marker, so a line that drops one of
    them fails even though another value in it still holds a newline."""
    disks = [
        {
            **_DISK_SDA,
            "name": _DISK_NAME,
            "devname": _DISK_NAME,
            "serial": serial,
            "identifier": uid,
        }
        for serial, uid in (("A", _DISK_UID_A), ("B", _DISK_UID_B))
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": disks,
            "reporting.netdata_graphs": [
                {
                    "name": "disktemp",
                    "title": "Disk Temperature",
                    "vertical_label": "Celsius",
                }
            ],
            "reporting.netdata_graph": [
                {"identifier": "x", "aggregations": {"mean": {_DISK_NAME: 35.0}}}
            ],
            "disk.temperatures": temperatures,
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_disk()

    for needle, fragments in expected.items():
        messages = _state_log_messages(caplog, logging.DEBUG, needle)
        assert messages, needle
        for message in messages:
            _assert_single_escaped_line(message)
        for fragment_group in fragments:
            assert any(
                all(fragment in message for fragment in fragment_group)
                for message in messages
            ), (fragment_group, messages)


# --- graph names go into log lines as arguments, not into the template ----

_PERCENT_GRAPH = "up%dcharge"
_NETDATA_ERROR = {
    "error": {
        "code": -32603,
        "message": "Internal error",
        "data": {"error": 1, "errname": "EFAULT", "reason": None},
    }
}
_NETDATA_READING = [{"identifier": "x", "aggregations": {"mean": {"v": 1.0}}}]


def _graph_messages(
    caplog: pytest.LogCaptureFixture, level: int, needle: str
) -> list[str]:
    """Messages of the state logger; ``getMessage()`` raises on a template
    that does not format."""
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == "aiotruenas.domain.state"
        and r.levelno == level
        and needle in r.getMessage()
    ]


@pytest.mark.parametrize(
    ("response", "level", "expected"),
    [
        (_NETDATA_ERROR, logging.WARNING, "Failed to query 'up%dcharge' UPS"),
        ("garbage", logging.WARNING, "Malformed 'up%dcharge' UPS netdata graph"),
        (_NETDATA_READING, logging.DEBUG, "'up%dcharge' UPS netdata graph query rec"),
    ],
    ids=["failed", "malformed", "recovered"],
)
async def test_ups_graph_log_lines_survive_a_percent_in_the_graph_name(
    response: Any, level: int, expected: str, caplog: pytest.LogCaptureFixture
) -> None:
    """A ``%`` in the graph name must reach the log as text, not break the
    template's deferred formatting."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"reporting.netdata_graph": response}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            # The recovery line only logs after an earlier failure.
            state._fallback_failing[
                f"{state_module._UPS_GRAPH_KEY_PREFIX}{_PERCENT_GRAPH}"
            ] = level == logging.DEBUG
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state._query_ups_graphs([_PERCENT_GRAPH], {})

    assert len(_graph_messages(caplog, level, expected)) == 1


async def test_systemstat_graph_log_lines_survive_a_percent_in_the_graph_name(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The three per-graph lines of the systemstats refresh (failed,
    recovered, no usable reading) each name the graph, ``%`` included."""
    name = "sys%dstat"
    usable = [True]
    monkeypatch.setattr(state_module, "_SYSTEMSTATS_GRAPHS", (name,))
    monkeypatch.setattr(
        state_module, "_SYSTEMSTAT_HANDLERS", {name: lambda _raw, _info: usable[0]}
    )
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"reporting.netdata_graph": _NETDATA_ERROR}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state._refresh_systemstat_graphs({}, {}, is_virtual=False)
                server.responses["reporting.netdata_graph"] = _NETDATA_READING
                await state._refresh_systemstat_graphs({}, {}, is_virtual=False)
                usable[0] = False
                await state._refresh_systemstat_graphs({}, {}, is_virtual=False)

    assert (
        len(_graph_messages(caplog, logging.WARNING, "Failed to update 'sys%dstat'"))
        == 1
    )
    assert (
        len(
            _graph_messages(
                caplog, logging.DEBUG, "'sys%dstat' systemstat graph recovered"
            )
        )
        == 1
    )
    assert (
        len(
            _graph_messages(
                caplog,
                logging.WARNING,
                "'sys%dstat' systemstat graph returned no usable reading",
            )
        )
        == 1
    )


@pytest.mark.parametrize("usable", [False, True], ids=["malformed", "recovered"])
async def test_primary_query_log_lines_survive_a_percent_in_the_method_name(
    usable: bool, caplog: pytest.LogCaptureFixture
) -> None:
    method = "pool%d.query"
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
    state._fallback_failing["k"] = usable
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        state._note_primary_query_outcome("k", [{"id": 1}] if usable else "x", method)

    level = logging.DEBUG if usable else logging.WARNING
    needle = f"{method!r} recovered" if usable else f"Malformed {method!r} response"
    assert len(_graph_messages(caplog, level, needle)) == 1


async def test_ups_graph_without_a_reading_logs_one_escaped_line_and_survives(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The graph payload is server data: a newline in it stays on one log
    line, and a payload nested past the recursion limit keeps its record."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
    forged = [{"name": "upscharge", "identifier": "x\nFORGED entry"}]
    nested = [
        {
            "name": "upscharge",
            "identifier": "x",
            "more": _nested_beyond_the_recursion_limit(),
        }
    ]
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        assert state._apply_ups_graph_result("upscharge", forged) is None
        assert state._apply_ups_graph_result("upscharge", nested) is None

    first, second = _state_log_messages(caplog, logging.DEBUG, "no usable reading")
    _assert_single_escaped_line(first)
    assert "<unrepresentable list: RecursionError>" in second


async def test_disk_temp_graph_without_a_reading_logs_one_escaped_line(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "disk.query": [_DISK_SDA],
            "reporting.netdata_graphs": [{"name": "disktemp"}],
            "reporting.netdata_graph": [{"identifier": "sda\nFORGED entry"}],
            "disk.temperatures": {"sda": 42.5},
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            state = TrueNASState(client)
            with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
                await state.get_disk()

    (message,) = _state_log_messages(caplog, logging.DEBUG, "no usable reading")
    _assert_single_escaped_line(message)


async def test_disk_temp_graph_without_a_reading_survives_a_payload_without_a_repr(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A graph payload nested past the recursion limit cannot be sent as
    JSON, so the client's answers are replaced; the record must survive."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            state = TrueNASState(client)
    state._disk_temp_graph = "disktemp"
    graph = [{"identifier": "sda", "more": _nested_beyond_the_recursion_limit()}]

    async def call(method: str, params: list | None = None, **kwargs: Any) -> Any:
        return graph

    monkeypatch.setattr(client, "call", call)
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.domain.state"):
        assert await state._disk_temps_from_netdata() is None

    (message,) = _state_log_messages(caplog, logging.DEBUG, "no usable reading")
    assert "<unrepresentable list: RecursionError>" in message
