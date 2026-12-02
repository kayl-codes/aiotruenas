# Changelog

All notable changes to this project are documented here. Release notes with more detail are
published on the [GitHub releases page](https://github.com/kayl-codes/aiotruenas/releases).

## [Unreleased]

### Added

- `TrueNASClient(..., username=...)` and the read-only `TrueNASClient.username` property
  (kayl-codes/homeassistant-truenas#242). With a username, the login uses `auth.login_ex` with
  mechanism `API_KEY_PLAIN`, which TrueNAS keeps supporting beyond v27. Its `response_type` is
  checked: `AUTH_ERR`, `EXPIRED` and `OTP_REQUIRED` raise `TrueNASAuthenticationError`, `REDIRECT`
  raises `TrueNASConnectionError`, anything else unexpected raises `TrueNASMalformedResponseError`.
- `TrueNASState.set_version((major, minor))` sets the cached TrueNAS version that
  `get_container()` uses to choose between `container.query` (26.0+) and `virt.instance.query`
  (kayl-codes/homeassistant-truenas#222). A caller that learns of a TrueNAS upgrade without calling
  `get_systeminfo()` can pass the new version instead of restarting; `set_version(None)` clears the
  cache so the next `get_container()` detects it again. It raises `ValueError`, and leaves the
  cache as it was, for anything but a `(major, minor)` tuple of non-negative `int` other than
  `(0, 0)`. A valid version also resolves a pending version-detection warning. The `system.info`
  answer of a lazy version detection that was already waiting never overwrites a version set
  meanwhile; `get_systeminfo()` still replaces it with the fresh server answer.

### Changed

- Without a username, the client still logs in with `auth.login_with_api_key` (deprecated in
  TrueNAS 26, removal planned for 27 or 28), then asks `auth.me` for the key's owner. `username`
  returns it, and every later reconnect of that client uses `auth.login_ex`. If `auth.me` fails or
  has no `pw_name`, the login still counts and the reason is logged at DEBUG. A timeout or a lost
  connection during `auth.me` fails `connect()`, like the private-methods option does.
- If a TrueNAS release no longer offers `auth.login_with_api_key` (`ENOMETHOD`), a login without
  username raises `TrueNASAuthenticationError` that asks for the username, so callers can start a
  reauthentication that collects it.

### Fixed

- The API key no longer appears in websockets' DEBUG frame log. That log shows the first 48 and
  the last 24 characters of each text frame, which exposed the last characters of the key on
  the `auth.login_with_api_key` frame. Both login requests now pad their params with whitespace,
  which is insignificant in JSON, so no character of the key falls into the logged head or tail,
  whatever the key's length. The padding follows `WEBSOCKETS_MAX_LOG_SIZE` but stops at 32768
  characters. With a value of 0 or less, or above 32768, the padding cannot (reliably) hide
  the key, so the login logs one warning (without the key) that `websockets` DEBUG logging may
  show it.
- An error reply with `"id": null` during `connect()` (JSON-RPC 2.0 sends it when the server
  cannot tell which request failed) no longer ends as a timeout. Only one request is in flight
  there, so the reply counts as its answer and raises `TrueNASCallError` at once. The login
  treats it like any other error reply, so a "method not found" on `auth.login_with_api_key`
  still raises `TrueNASAuthenticationError` (asking for the username). For `auth.me` and
  `core.set_options` it is handled like any other error reply too: logged, the login stays.
  Notifications and replies of other requests are still skipped.
- `TrueNASState.get_directoryservices()` no longer raises on a TrueNAS release that does not have
  `directoryservices.config` (reported on 25.04, kayl-codes/homeassistant-truenas#196). It returns
  an empty map like "no directory service configured", keeps `"directoryservices"` out of
  `stale_endpoints` and logs the first occurrence once at DEBUG. The call is still tried on every
  poll, so an upgrade is picked up without reconnecting. A directory service configured on such a
  release is not reported. Other call errors, and a missing `directoryservices.status` once the
  config exists, are still raised. A real server answers an unknown method with JSON-RPC `-32601`
  and no `errname`, so the check accepts both.

## [1.9.0] - 2026-11-03

### Added

- `TrueNASClient.enable_private_methods()` (kayl-codes/homeassistant-truenas#220): sends
  `core.set_options({"private_methods": True})` on the current connection and again right after
  the login of every later (re)connect, since TrueNAS keeps the option per connection. Without it,
  TrueNAS logs "Private method ... called on a connection without private_methods enabled" to
  `middlewared.log` for every private call, even with a `FULL_ADMIN` key. A server that rejects the
  option, or answers without a result, is logged (once as a warning), not raised. A timeout or a
  lost connection raises like `call()`, and fails `connect()` when it happens there. Concurrent
  calls wait for the request in flight, so none returns before the option is in effect.

### Changed

- `TrueNASState.get_smb()` enables private methods before calling `smb.status`, so polling the SMB
  connection count no longer fills `middlewared.log` with warnings. If TrueNAS refuses
  `smb.status` with `EACCES` (an API key without `FULL_ADMIN`), it logs that once at INFO, keeps
  the previous count, reports `smb` in `stale_endpoints` and stops querying for the lifetime of
  the `TrueNASState` object. Other errors
  keep the previous behaviour (warning, previous count, retried on the next call).

## [1.8.0] - 2026-10-28

### Added

- `TrueNASSystem.get_system_stats(partial=True)` (#68): a graph that fails on its own (TrueNAS
  rejects the call, or the response has the wrong shape) no longer fails the whole call. Its
  fields are `None` and the error is reported in the new `SystemStats.failed_graphs` (graph name
  → error, read-only). Connection, timeout and authentication errors are still raised. The
  default (`partial=False`) is unchanged and `failed_graphs` is then always empty.

## [1.7.0] - 2026-10-25

### Added

- `TrueNASSystem` (#53): a stateless reader that returns immutable, fully typed dataclasses
  (`aiotruenas.models`) instead of dicts:
  - `get_system_id()` → `str` (`system.global.id`)
  - `get_system_info()` → `SystemInfo` (`system.info`), incl. `boot_time` as a UTC `datetime`
    and the 1/5/15-minute load averages
  - `get_network_interfaces()` → `dict[str, NetworkInterface]` (`interface.query`)
  - `get_system_stats()` → `SystemStats` (netdata graphs: CPU usage and temperature, available
    memory and usage percent, ARC size, per-interface rx/tx in kilobits/s)
- Fields TrueNAS does not deliver are `None`, never a placeholder; values keep TrueNAS's units.
  RPC failures and malformed responses are raised, not swallowed. The only tolerated error is an
  unknown `cputemp` graph (errname `ENOENT`, live-verified on TrueNAS 25.10), which leaves just
  `cpu_temperature` as `None` (#56).
- `TrueNASState.get_pool()` parses a pool's scrub pause time as `scrub_pause` (UTC `datetime`
  from `scan.pause`, `None` when the scrub is not paused) and its progress as `scrub_percentage`
  (`scan.percentage`, raw percent as TrueNAS reports it, `0` without scan data). A paused scrub keeps
  `scrub_state` at `SCANNING`, so `scrub_pause` is what tells paused from running.
- `mypy` in the dev dependencies, with strict checking for the new modules.

### Fixed

- **Cancelled calls no longer leak:** a cancelled `call()`, for example inside a cancelled
  `asyncio.gather()`, used to leave its pending future registered until a reply arrived, possibly
  forever (#54). The same held for unserializable `params` and unexpected `send()` errors; those
  are now raised with nothing left behind, and the connection stays usable (#59).
- **Cancelled `close()` propagates:** cancelling `close()` no longer swallows the caller's
  cancellation. The connection is still torn down, so pending calls fail instead of hanging, and
  a cancel during the close handshake aborts the socket instead of leaving it open (#60).
- **Cancelled `connect()` closes its socket:** a cancel during login no longer leaves an
  untracked socket open (#61).
- **`connect()` during `close()`:** a `connect()` queued behind `close()`, or behind a call that
  timed out or failed to send, now opens a fresh connection. Before, it could report the closing
  one as connected, or a late teardown could destroy the new one. Pending calls fail with
  `TrueNASConnectionClosedError(phase="disconnect")`, and replies, notifications and teardowns
  of an old connection no longer touch a newer one (#62).
- **`subscribe()` / `unsubscribe()` stay on their own connection:** `subscribe()` raises
  `TrueNASConnectionClosedError` if its connection closes before it returns, instead of handing
  out a queue that is never fed. `unsubscribe()` only sends `core.unsubscribe` for a subscription
  of the current connection. A request the server rejects keeps the subscription tracked so it
  can be retried, and any other outcome ends it locally (#62).
- **First subscription event:** a notification the server sends right after its
  `core.subscribe` reply is now queued instead of dropped (#63).

### Unchanged

- `TrueNASState` keeps its dict-based API. Its only change is the two new `get_pool()` keys
  above, so existing consumers need no changes.
