# Changelog

All notable changes to this project are documented here. Release notes with more detail are
published on the [GitHub releases page](https://github.com/kayl-codes/aiotruenas/releases).

## [1.11.1] - 2026-12-22

### Added

- `TrueNASTemporaryDnsError`, a `TrueNASConnectionError` subclass for a DNS resolver outage
  (`EAI_AGAIN`, a temporary failure). Such a failure used to raise `TrueNASUnknownError`; the
  host name may well be valid, so callers can retry. It is exported from `aiotruenas` and
  `aiotruenas.exceptions`. `EAI_NONAME` and `EAI_NODATA` still raise `TrueNASHostUnknownError`.

### Fixed

- `TrueNASState.get_alerts()` no longer sets `disk_issues` for a healthy system that only has
  notices (kayl-codes/homeassistant-truenas#267). After an upgrade to TrueNAS 27, each pool gets
  a `PoolUpgraded` alert (level `NOTICE`, "new ZFS feature flags are available"), which matched
  the `pool` heuristic. Alerts of level `INFO` and `NOTICE`, and the `PoolUpgraded` class at any
  level, no longer set `disk_issues`; from `WARNING` up the existing heuristic applies. An alert with a missing
  or unknown level still counts, so a possible problem is not hidden. Only `disk_issues` changes:
  `count`, `messages`, `levels`, `highest_level` and the per-level counters are as before.
  Because of the level rule, the `ZpoolCapacityNotice` alert (pool above 85 % full, `NOTICE`, as
  defined in the TrueNAS middleware's `alert/source/zpool_capacity.py`) no longer sets
  `disk_issues` either; its 90 % (`WARNING`) and 95 % (`CRITICAL`) counterparts still do.
- A binary websocket frame with invalid UTF-8 is now skipped like any other undecodable frame
  instead of ending the read loop and closing the connection with an "unexpected error".
- `TrueNASState.get_update()` logs one WARNING per outage when `update.status` returns an
  unusable reply (not a dict, or a `status` / `new_version` of the wrong shape), and one DEBUG
  line on recovery. The result is unchanged: it still resets to "no update pending".
- `TrueNASState.get_service()` no longer raises `TypeError` for a service entry whose `service`
  field is not a string; its display name becomes `"unknown"`.
- A call made after the connection was lost (TrueNAS closed the socket, or a call failed or timed
  out and closed it) raises `TrueNASConnectionClosedError` with `phase="call"`, instead of the bare
  `TrueNASConnectionError("not connected; ...")`. A client that was never connected, or that was
  closed by `close()`, still gets the bare error. Existing `except TrueNASConnectionError` code
  is unaffected; `aiotruenas.system` still treats the error as a symptom of a sibling call's close.

### Changed

- The log line "TrueNAS websocket connection closed" is no longer a WARNING for every close: it is
  INFO for a clean close by TrueNAS (code 1000, or 1001 "going away"), DEBUG when the client
  detached the connection itself (`close()`, or a failed call or timeout that closed it). Any
  other close, including an abrupt one without a close frame, stays a WARNING.
- Internal typing: `mypy src` is clean (49 errors before). No behaviour change beyond the fixes above.

## [1.11.0] - 2026-12-08

### Added

- `TrueNASState.get_app()` returns `changelog_url`, taken from `metadata.changelog_url` of
  `app.query` (kayl-codes/homeassistant-truenas#258). It is `"unknown"` for an app without one
  (no `metadata`, no key, `null`, an empty string or a value that is no string). The library does
  not validate the URL. Unlike other text fields it is not cut off after 255 characters.
- `TrueNASClient.call(..., close_on_timeout=False)` keeps the shared connection when this call
  times out, instead of closing it and failing every other pending call and subscription
  (kayl-codes/homeassistant-truenas#257). With `job=True` it also covers the `core.get_jobs` polls.
  The default stays `True`.

### Fixed

- With `call(..., job=True)`, an error from a `core.get_jobs` poll (timeout, lost connection,
  error reply) now names the job: the message starts with `polling job <id> failed:`. The
  exception type and its attributes are unchanged.
- A JSON-RPC error reply with `"id": null` that arrives after the login is now logged as a warning
  instead of being dropped without a trace. No call is failed by it, as the reply names none.

## [1.10.0] - 2026-12-02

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
  meanwhile, and an error of that call (logged at DEBUG) does not fail `get_container()` then.
  `get_systeminfo()` keeps it too: a version set while its `system.info` call waited is not
  overwritten by that older answer (the rest of the answer is applied as usual).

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

- `TrueNASClient` now accepts an IPv6 literal without brackets (`"::1"`, `"fe80::1%eth0"`). It used to
  put the host into the URL as it was, so `connect()` failed with `InvalidURI`, and with a `port` the
  address and the port ran together (`::1:8443`). The client now brackets an IPv6 literal in the URL;
  a host that already has brackets, a hostname and an IPv4 address are unchanged, and `host` in log
  lines stays as the caller gave it. A zone id may be any printable ASCII text except spaces and
  `[]#?@/:%` (`eth0`, `br-lan`, `eth0.100`, `a+b`); an empty one, or one with such a character or a
  non-ASCII one, raises `ValueError` in the constructor instead of failing later in `connect()`.
  An empty host and a hostname or IPv4 address with a space or one of `[]#?@` (`nas.local?x`,
  `user:key@evil.example`, `[fe80::1]%eth0`, `[::1]:8443`, also with a fullwidth look-alike such as
  `＠`) raise `ValueError` too: they used to pass the constructor and then fail in `connect()` or,
  with `@`, connect to another host. The message does not repeat the host, which may carry a key.
- `TrueNASState` no longer writes server-supplied free text raw into its log, so a newline or
  control character in it can no longer start a forged log entry. These now show it as a
  `repr`: the reason in the WARNING that announces a failing endpoint (`Failed to update ...`,
  `Malformed ... response`: a server error message or payload), the INFO line for a refused
  `smb.status`, the alert `uuid` in the unrecognized-alert-level lines, the pool id in the pool
  capacity DEBUG lines, and the disk name and id in the disk-mapping and disk-temperature DEBUG
  lines (including the line for a non-numeric `disk.temperatures` value). Log text changes only
  in form: an error now reads `TrueNASCallError('...')` and a string is quoted. A reason that
  cannot be turned into text (a payload nested deeper than the recursion limit) shows as
  `<unrepresentable list: RecursionError>` instead of aborting the refresh that reports it. The
  same placeholder replaces a server value that cannot be turned into text in the alert-level
  lines (the alert `uuid`), the invalid-temperature line, the refused-`smb.status` line and the
  missing-`directoryservices.config` line, so none of them loses its log record. Those values
  are turned into text only when logging emits the record, so a disabled log level costs nothing.
- The same hardening for the rest of the library's log lines that carry server text. `TrueNASClient`
  now logs the `auth.me` error, the rejected `core.set_options` call and the websocket close
  reason as a `repr`, and `TrueNASSystem` does the same for a failed netdata graph (the "also
  failed", "failed" and "not available on server" DEBUG lines) and for the entries the
  `interface.query` warning lists. `TrueNASState`'s two "no usable reading" DEBUG lines (the UPS
  and the disk-temperature netdata graph) now log the payload the same way. The certificate-date
  DEBUG line of the domain normalizer quotes the date. Log text changes only in form: an error reads `TrueNASCallError('...')` and a
  string is quoted (the `auth.me` and `core.set_options` lines show the error's `reason`, else
  its `message`, cut to 500 characters, taken straight from the server's error object: its
  other fields, such as a `trace`, stay out of the log, and a malformed error cannot abort the
  login while an exception is being built from it). A value
  that cannot be turned into text shows as `<unrepresentable list: RecursionError>` and keeps its
  log record, and a DEBUG line that is not emitted costs no traversal of the value. This is hardening, not a reproduced bug. Exception
  texts (`TrueNASMalformedResponseError` messages) are not log arguments; the next two entries
  cover them.
- `TrueNASClient` now raises `ValueError` for a `host` that contains a control character (a
  newline, a tab, an escape, a line separator, ...), as it already does for a host with a scheme
  or a path. The host is written into several log lines, so a newline in it started a forged log
  entry. Ordinary hostnames and IP addresses are not affected; an IPv6 literal still goes in
  brackets (`[::1]`), as before. This is hardening for a value the caller supplies, not a reproduced
  bug.
- Exception messages that quote a server value no longer build the quote with a bare `repr()`.
  A value nested past the recursion limit made `repr()` raise `RecursionError` before the
  intended exception existed, so the caller got a `RecursionError` instead of a
  `TrueNASMalformedResponseError`. The messages of `get_system_id()`, `get_system_info()`,
  `get_network_interfaces()`, the netdata graph checks, the `job=True` job id, the `core.subscribe`
  subscription id and the `REDIRECT` login now show `<unrepresentable list: RecursionError>` in
  that case, and read as before otherwise. A JSON-RPC `error` that is not an object (a list, a
  number, ...), and an `error` object whose `message` or `data.reason` is not a string (this
  includes a failed job's `error`), reach `TrueNASCallError` the same way instead of as the raw
  value; a string keeps its text, and an empty or zero `error` still counts as no error. This is
  hardening, not a reproduced bug: on Python 3.14.7 `json.loads` stops
  parsing a reply nested about 16,900 levels deep, before `repr()` fails at about 20,600.
- `TrueNASState`'s per-graph log lines (the UPS and system-stats netdata graphs) now pass the
  graph name as a logging argument instead of building it into the message template. A `%` in
  a name would have made the deferred formatting fail, so the record was dropped (with a
  logging-error traceback on stderr). Today the names are fixed constants without a `%`, so this
  is hardening and no log text changes. The same goes for the RPC method name in the "Malformed
  ... response" line of the list endpoints.
- The API key no longer appears in websockets' DEBUG frame log. That log shows, by default, the
  first 48 and the last 24 characters of each text frame (all of it with
  `WEBSOCKETS_MAX_LOG_SIZE=0`), which exposed the last characters of the key on the
  `auth.login_with_api_key` frame. The client's
  connections now log through the logger `websockets.client.aiotruenas`, a child of
  `websockets.client`: level and handlers set on `websockets` or `websockets.client` still apply,
  but a logging filter on `websockets.client` or a match on that logger's name no longer sees
  them. While `websockets.client` or a logger above it is disabled, the client's logger drops
  its records too, so they reach no handler (a disabled logger does not silence its children by
  itself). A login request, whatever `WEBSOCKETS_MAX_LOG_SIZE` is, shows as
  `TEXT '<login request hidden>'`, and
  that includes a `call()` of a login method. Both login requests also pad their params with
  whitespace (insignificant in JSON), at most 2048 characters on each side, because TrueNAS closes
  a connection that has not logged in yet when it sends more than 8 kB (seen live: close code
  1007 for a login frame of 65 kB).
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
- The websocket close reason in the WARNING `TrueNAS websocket connection closed` is no longer
  read through `ConnectionClosed.code` and `.reason`, which websockets has deprecated since 13.1
  and which raised a `DeprecationWarning` (an error under `-W error`) on every close. The client
  reads the received close frame (`ConnectionClosed.rcvd`) instead. The log text does not change:
  `ABNORMAL_CLOSURE` when the connection ended without a close frame, a close code with a name by
  that name, any other code by the reason the server gave, else the exception text.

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
