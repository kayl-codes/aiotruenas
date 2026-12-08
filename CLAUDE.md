# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Overview

`aiotruenas` is a standalone, asyncio-native Python client library for the TrueNAS **JSON-RPC 2.0**
WebSocket API (`ws(s)://<host>/api/current`, TrueNAS 25.04+). It has **zero dependency on Home
Assistant** — it is meant to be usable as a general-purpose package on its own, and will later be
consumed by the `truenas_ce` Home Assistant custom integration (`kayl-codes/homeassistant-truenas`)
as a replacement for that repo's synchronous, thread-based `TrueNASAPI` client. That integration step
is out of scope here; nothing in this repo may `import homeassistant.*`.

Full requirements, protocol decisions, and the behavioral parity checklist (error taxonomy, RPC
method list, etc.) for the initial implementation are specified in [PROMPT.md](PROMPT.md) — read it
before making architectural changes.

## Status

The initial client (per PROMPT.md) is implemented: `TrueNASClient`, the exception hierarchy, error
classification, job polling, a fake-server test suite, and CI are all in place. Not yet done: real-world
verification against a live TrueNAS instance, and the later, separate step of integrating this package
into the `truenas_ce` Home Assistant custom integration.

## Commands

Mirrors `kayl-codes/homeassistant-truenas`'s CI pattern ([.github/workflows/ci.yml](.github/workflows/ci.yml)):

```bash
ruff check .            # lint (rules E, F, W, I, UP, ASYNC, FURB, PERF, PIE, PLE, PLW, RET, RSE; py313, line-length 88)
ruff format --check .   # formatting check; drop --check to auto-format
pytest                  # unit tests against a fake websockets server (tests/fake_server.py)
```

- Python target: **3.13** (`requires-python = ">=3.13"`).
- Single runtime dependency: `websockets>=15.0.1`. Dev deps (`pytest`, `pytest-asyncio`, `ruff`,
  `trustme`) are in `pyproject.toml`'s `[project.optional-dependencies].dev`; install with
  `pip install -e ".[dev]"`.
- `pre-commit` is configured ([.pre-commit-config.yaml](.pre-commit-config.yaml)) with the same ruff
  hooks as CI.
- Code review (local review agents included) checks every diff against
  [.github/review-checklist.md](.github/review-checklist.md).

## Architecture (see PROMPT.md for full detail)

- **`TrueNASClient`**: the sole public entry point. Asyncio-native, no threads, no `RLock` — a
  single `asyncio.Lock` serializes sends and guards the shared state on the shared WebSocket
  connection; a background read loop receives without holding it and routes replies to the
  waiting calls. Public shape:
  ```python
  async with TrueNASClient(host, api_key, verify_ssl=True) as client:
      result = await client.call("system.info")
  ```
  `connect()` raises typed exceptions on failure (no `return None, check .error` pattern like the
  synchronous HA-side client). `call(method, params, *, timeout=None, job=False, close_on_timeout=True)`
  is the generic RPC surface; a call timeout closes the shared connection unless
  `close_on_timeout=False`. `TrueNASState` (dict-based, cached, best-effort fallbacks) and `TrueNASSystem`
  (typed frozen dataclasses from `models.py`, stateless, raises instead of falling back; system
  info, interfaces, stats) sit on top of it.
- **Exception hierarchy**: `TrueNASError` base with subclasses for the error taxonomy carried over
  from the sync client's `ERR_*` constants (cert verification, wrong scheme/port, TLS/WS negotiation
  failures, DNS failure, connection refused, handshake timeout, invalid API key, proxy/SSO
  interception, method not found, timeout, malformed result, connection lost mid-login/mid-query,
  unknown fallback) — see PROMPT.md for the full list and rationale.
- **Reconnect**: retry once after a 5s delay specifically on WebSocket handshake timeout (TrueNAS may
  briefly hold a connection slot open after a clean disconnect).
- **Auth**: API-key login. With the optional `username` (owner of the key), `auth.login_ex` with
  mechanism `API_KEY_PLAIN` (supported beyond TrueNAS 27; a failed login is a normal result with
  `response_type` `AUTH_ERR`/`EXPIRED`/..., not a JSON-RPC error). Without it, the deprecated
  `auth.login_with_api_key` (`[api_key]`, removal planned for TrueNAS 27/28), then `auth.me` to
  learn the owner (`TrueNASClient.username`), so later reconnects use `auth.login_ex`; `ENOMETHOD`
  on the legacy login raises `TrueNASAuthenticationError` asking for the username. Never log a
  login payload, it carries the key. websockets' DEBUG frame log shows each text frame's first 48
  and last 24 characters by default (all of it with `WEBSOCKETS_MAX_LOG_SIZE=0`), so two layers
  keep the key out:
  the client's connections log through `websockets.client.aiotruenas` (a child of
  `websockets.client`, created on the first connect), whose `_HideLoginFrames`
  filter replaces any logged `auth.login*` frame by a placeholder, for every log size; and both
  login requests go out as `_secret_frame`s (params padded with whitespace, at most 2048 each
  side: TrueNAS closes an anonymous connection that sends more than 8 kB). Full SCRAM-SHA-512 /
  channel binding auth is explicitly **out of scope** for this step — a possible later addition, not required
  for TrueNAS 25.04+.
- **Version cache** (`TrueNASState`): `get_systeminfo()` and the lazy detection in `get_container()`
  fill the TrueNAS version, which picks the container query API; `state.set_version((major, minor))`
  sets it from outside and `None` clears it. Both paths await `system.info`, and neither may
  overwrite a version that was set while it waited. `set_version()` bumps `_version_generation` for
  every valid version it takes (not for `None`); `get_systeminfo()` compares the counter after its
  await and skips only the answer's version, and the lazy detection checks whether the cache is
  still empty (a version set meanwhile wins, and then a failing `system.info` call is only logged
  at DEBUG). On purpose, a cache that is only cleared while they wait still takes the answer, and
  so does the lazy detection after a set and a clear (see the `set_version()` docstring). Keep these
  rules when touching either path.
- **Server and caller text**: text from the server goes into log lines only as a repr
  (`LazyRepr(value)` with `%s`; a plain `str` may use `%r`), and exception messages that quote a
  server value use `log_repr(value)` (both in `_logtext.py`). For a JSON-RPC `error`,
  `error_for_log()` and `build_call_error()` in `_errors.py` do this; `build_call_error()` keeps a
  string it uses as the exception's text (the `error` itself, else the first non-empty one of
  `data.reason` and `message`) unquoted. `str()` of a `websockets` `ConnectionClosed`, which
  `TrueNASConnectionClosedError` takes over, carries the server's close reason unquoted too.
  `TrueNASClient.__init__` rejects an empty host and a host with a scheme, a path or a control
  character; `_url_host()` brackets an IPv6 literal and checks its zone id, and rejects a space or
  one of `[]#?@` in any other host. The rules for log lines, with their reasons, are in
  [.github/review-checklist.md](.github/review-checklist.md).

## Non-goals (see PROMPT.md for full rationale)

- No `homeassistant.*` imports.
- Typed models are added per domain only when a consumer needs them (currently system info,
  network interfaces, system stats); `TrueNASState`'s dict API stays unchanged for existing
  consumers.
- No verbatim code from `truenas/api_client` (LGPL-3.0) — protocol understanding only, reimplemented
  independently to keep this repo Apache-2.0.
- No SCRAM-SHA-512 implementation in this step (see Architecture above).
