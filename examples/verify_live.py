"""One-off live verification: exercise TrueNASClient against a real TrueNAS instance.

Not part of the library's public surface and not run by CI. Reads connection
details from the environment so it can never accidentally run (or leak
secrets) in CI or another developer's shell:

    TRUENAS_HOST         required, bare hostname/IP (may include ":port",
                         also as "[::1]:8443" for an IPv6 address)
    TRUENAS_API_KEY      required
    TRUENAS_API_USER     optional, the user that owns the key; with it the
                         login uses auth.login_ex, without it the legacy
                         auth.login_with_api_key plus an auth.me lookup
    TRUENAS_VERIFY_SSL   optional, "true"/"false" (default: true)

Usage:
    TRUENAS_HOST=truenas.local TRUENAS_API_KEY=... python examples/verify_live.py
    python examples/verify_live.py --no-verify-ssl

Calls every read-only method from PROMPT.md's "must work end-to-end" list,
both as raw `TrueNASClient.call()` RPCs and again through every
`TrueNASState.get_*()` normalizer, to catch regressions in the domain
normalization layer (`aiotruenas.domain`) against real API response shapes,
not just the mocked fixtures the unit tests use. A method or normalizer
failing (e.g. `directoryservices.*` with no AD/LDAP configured, or
`virt.instance.query` on a system still on the older `vm.query` API) is
reported by name and does not stop the remaining checks -- including a
connection dropped mid-session, since `TrueNASState`'s own methods are
designed to catch and absorb per-call `TrueNASError`s themselves rather
than propagate them (e.g. `get_systemstats()`'s netdata-graph calls, flagged
as "partially stale" below via `TrueNASState.systemstats_stale_graphs`
rather than being silently reported as a fully fresh success). Only a
failure during the *initial* connection/login, before any checks run,
aborts the script outright.

`job=True` (the `core.get_jobs` polling convenience) is deliberately NOT
exercised here: it only makes sense on a call whose result is a freshly
created job id (an action call like `pool.scrub.scrub(name, "START")`).
Triggering a write/action job just to test polling is out of scope for a
read-only spike, so this remains an untested gap against a real instance —
see `_check_job_polling` below.
"""

from __future__ import annotations

import argparse
import asyncio
import ipaddress
import os
import re
import sys
from collections.abc import Awaitable, Callable

from aiotruenas import TrueNASClient, TrueNASState
from aiotruenas.exceptions import TrueNASError

#: Read-only methods from PROMPT.md's "must work end-to-end" RPC list (the
#: coordinator's integration-test method list), in that order. Some are
#: expected to legitimately fail or return empty on a system without the
#: relevant feature configured (e.g. `directoryservices.*` with no AD/LDAP,
#: `virt.instance.query` if the older `vm.query` API is in use) — see
#: `_run()`, which surfaces per-method failures without aborting the rest.
_METHODS = [
    "system.info",
    "interface.query",
    "update.status",
    "service.query",
    "pool.query",
    "boot.get_state",
    "pool.dataset.query",
    "disk.query",
    "vm.query",
    "virt.instance.query",
    "directoryservices.config",
    "directoryservices.status",
    "alert.list",
    "certificate.query",
    "smb.status",
    "cloudsync.query",
    "replication.query",
    "rsynctask.query",
    "pool.snapshottask.query",
    "pool.scrub.query",
    "app.query",
    "cronjob.query",
]


def _env_flag(name: str, *, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    verify_group = parser.add_mutually_exclusive_group()
    verify_group.add_argument(
        "--verify-ssl", dest="verify_ssl", action="store_true", default=None
    )
    verify_group.add_argument(
        "--no-verify-ssl", dest="verify_ssl", action="store_false"
    )
    return parser.parse_args(argv)


def _summarize(result: object) -> str:
    if isinstance(result, list):
        return f"{len(result)} entries"
    if isinstance(result, dict):
        keys = list(result.keys())[:8]
        return f"dict with {len(result)} keys, e.g. {keys}"
    return repr(result)


async def _check_domain_state(client: TrueNASClient) -> None:
    """Exercise every `TrueNASState.get_*()` normalizer against the live client.

    Ordered so `get_interface()` runs before `get_systemstats()`: the latter
    enriches `ds["interface"]` with rx/tx as a side effect, but only if
    `get_interface()` has already populated it (nothing to attribute
    throughput to otherwise) — see `TrueNASState.get_systemstats()`'s
    docstring.
    """
    state = TrueNASState(client)
    calls: list[tuple[str, Callable[[], Awaitable[object]]]] = [
        ("get_systeminfo", state.get_systeminfo),
        ("get_interface", state.get_interface),
        ("get_disk", state.get_disk),
        ("get_dataset", state.get_dataset),
        ("get_pool", state.get_pool),
        ("get_cloudsync", state.get_cloudsync),
        ("get_replication", state.get_replication),
        ("get_rsync", state.get_rsync),
        ("get_snapshottask", state.get_snapshottask),
        ("get_cronjob", state.get_cronjob),
        ("get_service", state.get_service),
        ("get_vm", state.get_vm),
        ("get_container", state.get_container),
        ("get_app", state.get_app),
        ("get_certificates", state.get_certificates),
        ("get_directoryservices", state.get_directoryservices),
        ("get_alerts", state.get_alerts),
        ("get_scrub", state.get_scrub),
        ("get_smb", state.get_smb),
        ("get_update", state.get_update),
        ("get_arc", state.get_arc),
        ("get_ups", state.get_ups),
        ("get_systemstats", state.get_systemstats),
    ]

    # Methods that expose a *_stale_graphs property signaling a partially
    # stale (not failed) result -- see get_systemstats()/get_ups()'s
    # docstrings. Checked generically so a future method with the same
    # pattern doesn't need another special case here.
    stale_graphs_properties = {
        "get_systemstats": "systemstats_stale_graphs",
        "get_ups": "ups_stale_graphs",
    }

    print("\nTrueNASState (domain normalization layer):")
    failed = []
    for name, call in calls:
        try:
            result = await call()
        except Exception as exc:  # broad: probing normalizers for real-shape bugs
            failed.append(name)
            print(f"  {name}(): FAILED ({type(exc).__name__}): {exc}")
        else:
            stale_attr = stale_graphs_properties.get(name)
            stale = getattr(state, stale_attr) if stale_attr else None
            if stale:
                summary = _summarize(result)
                print(
                    f"  {name}(): OK (partially stale: {', '.join(sorted(stale))}) "
                    f"-> {summary}"
                )
            else:
                print(f"  {name}(): OK -> {_summarize(result)}")

    if failed:
        print(
            f"\n{len(failed)}/{len(calls)} TrueNASState methods failed: "
            f"{', '.join(failed)}"
        )
    else:
        print(f"\nall {len(calls)} TrueNASState methods OK")


async def _check_subscriptions(client: TrueNASClient) -> None:
    """Subscribe to ``app.stats`` and drain any queued events."""
    try:
        sub_id, _ = await client.subscribe("app.stats")
    except TrueNASError as exc:
        print(f"  subscribe(app.stats): FAILED ({type(exc).__name__}): {exc}")
        return
    try:
        events = await client.get_subscription_events(sub_id, event_timeout=2.0)
        print(f"  subscribe(app.stats): OK -> {len(events)} event(s) received")
    except TrueNASError as exc:
        print(f"  get_subscription_events: FAILED ({type(exc).__name__}): {exc}")
    finally:
        try:
            await client.unsubscribe(sub_id)
        except TrueNASError as exc:
            print(f"  unsubscribe: FAILED ({type(exc).__name__}): {exc}")


async def _check_job_polling(client: TrueNASClient) -> None:
    """Passively inspect recent jobs via `core.get_jobs`.

    Does not exercise `job=True` itself: that requires a call whose *result*
    is a fresh job id, which only real action/trigger calls produce. No
    already-completed job can be "replayed" through `job=True` without
    triggering a new one, so this is a documented gap, not a test.
    """
    try:
        jobs = await client.call(
            "core.get_jobs", [[], {"order_by": ["-id"], "limit": 5}]
        )
    except TrueNASError as exc:
        print(f"  core.get_jobs: FAILED ({type(exc).__name__}): {exc}")
        return
    print(f"  core.get_jobs: OK -> {_summarize(jobs)}")
    if jobs:
        latest = jobs[0]
        print(
            f"    most recent job: id={latest.get('id')} "
            f"method={latest.get('method')} state={latest.get('state')}"
        )
    print(
        "  job=True remains UNTESTED against a real instance: it needs a "
        "fresh job id from an action call (e.g. pool.scrub.scrub(..., "
        "'START')), and triggering one just to test polling is out of scope "
        "for this read-only spike."
    )


def _split_host_port(value: str) -> tuple[str, int | None]:
    """Split ``host:port`` and ``[ipv6]:port`` into host and port.

    ``TrueNASClient`` takes the port as its own argument and rejects a host
    with brackets around an IPv6 address plus a port. A bare IPv6 address
    (``::1``) has no port and is returned as it is, and so is a value with
    brackets around anything but an IPv6 address (``[nas]:8443``), so that the
    client turns it away. A zone id is passed on as it is (``[fe80::1%eth0]:8443``),
    and so is a port that is not one to five ASCII digits; the client or the
    connection rejects what is wrong with them.
    """
    if match := re.fullmatch(r"\[([^\]]+)\]:([0-9]{1,5})", value):
        try:
            ipaddress.IPv6Address(match[1])
        except ValueError:
            # Brackets around anything else: leave the value to the client
            # (_url_host), which rejects it.
            return value, None
        return match[1], int(match[2])
    if match := re.fullmatch(r"([^:\[\]]+):([0-9]{1,5})", value):
        return match[1], int(match[2])
    return value, None


async def _run(
    host: str, api_key: str, *, verify_ssl: bool, username: str | None
) -> None:
    endpoint = host
    host, port = _split_host_port(host)
    async with TrueNASClient(
        host, api_key, verify_ssl=verify_ssl, username=username, port=port
    ) as client:
        login = "auth.login_ex" if username else "auth.login_with_api_key"
        print(
            f"connected and logged in to {endpoint!r} via {login} "
            f"(verify_ssl={verify_ssl}, key owner={client.username!r})"
        )
        failed = []
        for method in _METHODS:
            try:
                result = await client.call(method)
            except TrueNASError as exc:
                failed.append(method)
                print(f"  {method}: FAILED ({type(exc).__name__}): {exc}")
            else:
                print(f"  {method}: OK -> {_summarize(result)}")

        await _check_job_polling(client)
        await _check_subscriptions(client)
        await _check_domain_state(client)

        if failed:
            print(
                f"\n{len(failed)}/{len(_METHODS)} methods failed: {', '.join(failed)}"
            )
        else:
            print(f"\nall {len(_METHODS)} methods OK")


def main(argv: list[str]) -> None:
    args = _parse_args(argv)

    host = os.environ.get("TRUENAS_HOST")
    api_key = os.environ.get("TRUENAS_API_KEY")
    if not host or not api_key:
        print(
            "TRUENAS_HOST and/or TRUENAS_API_KEY not set; skipping live "
            "verification (this is expected in CI and for developers without "
            "a real TrueNAS instance)."
        )
        return

    verify_ssl = (
        _env_flag("TRUENAS_VERIFY_SSL", default=True)
        if args.verify_ssl is None
        else args.verify_ssl
    )

    try:
        asyncio.run(
            _run(
                host,
                api_key,
                verify_ssl=verify_ssl,
                username=os.environ.get("TRUENAS_API_USER") or None,
            )
        )
    except TrueNASError as exc:
        print(f"FAILED with {type(exc).__name__}: {exc}", file=sys.stderr)
        raise


if __name__ == "__main__":
    main(sys.argv[1:])
