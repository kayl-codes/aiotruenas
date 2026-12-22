# aiotruenas

Asyncio-native Python client for the TrueNAS **JSON-RPC 2.0** WebSocket API
(`ws(s)://<host>/api/current`, TrueNAS 25.04+).

No dependency on Home Assistant or any other framework — usable as a standalone library.

## Installation

```bash
pip install .
```

## Usage

```python
import asyncio

from aiotruenas import TrueNASClient


async def main() -> None:
    async with TrueNASClient("truenas.local", "1-abcdef...") as client:
        info = await client.call("system.info")
        print(info)

        sub_id, _ = await client.subscribe("app.stats")
        try:
            events = await client.get_subscription_events(sub_id, event_timeout=5.0)
            print(events)
        finally:
            await client.unsubscribe(sub_id)


asyncio.run(main())
```

`host` is a bare hostname or IP address, without scheme or path (`truenas.local`, `192.168.1.1`);
an IPv6 literal (`fe80::1%eth0`) works with or without brackets. `TrueNASClient` raises `ValueError` for a host
with a scheme or path, for one with a control character (a newline, a tab, ...), because the host
appears in log lines, for an empty host and for a hostname or IPv4 address with a space or one of `[]#?@` (it would name another host in the URL; `[::1]:8443` is one too: the port goes in `port`),
and for an IPv6 zone id that is empty or has a space, a non-ASCII character or one of `[]#?@/:%`.

`call()` is a generic RPC surface — pass any TrueNAS JSON-RPC method name and its `params`
(list or dict). Long-running operations that return a job id (scrub, replication, dataset
lock/unlock, ...) can be polled automatically with `job=True`:

```python
await client.call("pool.scrub.scrub", ["tank", "START"], job=True)
```

If a poll of the job fails (timeout, lost connection, error reply), the exception keeps its type
and its message starts with `polling job <id> failed:`, so you can look the job up later. The job
may still be running on the server.

Connection and protocol failures are raised as typed exceptions (see `aiotruenas.exceptions`)
rather than returned as an error code/string, so callers can `except TrueNASAuthenticationError`,
`except TrueNASConnectionError`, etc.

A DNS resolver outage (a temporary failure) raises `TrueNASTemporaryDnsError`, a
`TrueNASConnectionError` subclass, so the caller can retry; a host name that does not resolve raises
`TrueNASHostUnknownError`.

### Login

Pass the TrueNAS user that owns the API key as `username` to log in with `auth.login_ex`
(mechanism `API_KEY_PLAIN`), the login TrueNAS keeps supporting beyond v27:

```python
async with TrueNASClient(
    "truenas.local", "1-abcdef...", username="ha-reader"
) as client:
    ...
```

Without `username`, the client logs in with `auth.login_with_api_key`, which TrueNAS 26 deprecates
and plans to remove in 27 or 28, and then asks `auth.me` for the key's owner. `client.username`
returns that owner (or the username you passed), and later reconnects of the same client use
`auth.login_ex`. Store it and pass it next time. If `auth.me` answers with an error or without
`pw_name`, the login still counts and `client.username` stays `None` (logged at DEBUG); a timeout
or a lost connection during `auth.me` fails `connect()`.

Login failures raise `TrueNASAuthenticationError`: a wrong key or username (`AUTH_ERR`), an expired
key (`EXPIRED`), a demanded one-time password (`OTP_REQUIRED`), and a login without `username` on a TrueNAS release that no longer offers
`auth.login_with_api_key` (the message asks for the username). A `REDIRECT` (standby controller of
an HA system) raises `TrueNASConnectionError`, and an unknown `response_type` raises
`TrueNASMalformedResponseError`. A JSON-RPC error reply to the login call itself (for example
`EINVAL` for a missing field) is not an authentication result: it raises `TrueNASCallError`, like
any other call. A failed login is never treated as a success.

During `connect()` only one request is in flight. A JSON-RPC error reply with `"id": null` (the
server sends it when it cannot tell which request failed) therefore counts as the answer to that
request instead of ending as a timeout, and is treated like any other error reply to it: a failed
login raises at once, while an error for `auth.me` or `core.set_options` after the login is only
logged and `connect()` goes on. Notifications and replies to other requests are still skipped.

After the login several calls can be pending, so such a reply cannot be assigned to one of them. It
is logged as a warning and dropped: the call it was meant for ends with its timeout, which closes
the connection unless that call uses `close_on_timeout=False`.

### Logging

The client does not log with the `websockets` default logger. Its connections log through
`websockets.client.aiotruenas`, a child of `websockets.client`, so level and handlers you set on
`websockets` or `websockets.client` still apply. A logging filter on `websockets.client`, or a
match on the logger's name, no longer sees these records. While `websockets.client` or a logger
above it is disabled, the client's logger drops its records too.

At DEBUG, websockets logs every frame, but by default each text frame only with its first 48 and
last 24 characters (`WEBSOCKETS_MAX_LOG_SIZE` changes these lengths, `0` shows all of it). A login
request is never shown, whatever the size: it appears as `TEXT '<login request hidden>'`, also for
a `call()` of a login method. The filter goes by the text: any frame with `auth.login` in its first
256 bytes is hidden, login request or not. Every other request and reply is logged as websockets
does it, so a password or token you pass to `call()`, or one the server returns, can appear in the
DEBUG log.

Text that comes from the server (an error message, a payload, a disk name or an alert id) goes into
the library's own log lines as a `repr`, so a newline or control character in it cannot start a
forged log entry: a string reads `'...'` and an error `TrueNASCallError('...')`. A value that cannot
be turned into text shows as a placeholder naming its type and the error, for example
`<unrepresentable list: RecursionError>`, and keeps its log record.
Exception messages that quote a server value (a malformed job id, the `urls` of a `REDIRECT` login)
read the same way. A JSON-RPC `error` that is not an object (a list, a number, ...) raises
`TrueNASCallError` with the value as text; a string keeps its text. For an `error` object the text
is the first non-empty one of `data.reason` and `message` (a default text without either), and a
string stays as it is. An empty or zero `error` (`null`, `0`, `""`, `[]`, `{}`) counts as no error.
Such a string kept as it is is not quoted, and neither is the server's close reason, which the text
of a `TrueNASConnectionClosedError` can carry.

### Connection lifecycle

- `close()` ends the connection at once: pending calls fail with `TrueNASConnectionClosedError`
  (`phase="disconnect"`), and every subscription queue ends. A call that fails to send closes the
  connection the same way, and so does one that times out, unless it passed `close_on_timeout=False`
  (see below).
- A call made after the connection was lost (not by `close()`) raises `TrueNASConnectionClosedError`
  with `phase="call"`; a client that was never connected, or was closed by `close()`, raises
  `TrueNASConnectionError` ("not connected").
- `connect()` then opens a new connection, also when it waited for a `close()` still in progress.
  Subscriptions do not carry over to the new connection: subscribe again.
- `call(..., close_on_timeout=False)` keeps the connection when that call times out: only it raises
  `TrueNASCallTimeoutError`, other pending calls and subscriptions go on. Use it for slow,
  non-essential requests on a shared connection. The server may still carry the request out.
  A server that answers the keepalive ping but no requests keeps `connected` true this way, until
  a call with the default times out or you call `close()`. With `job=True` the setting also applies
  to the `core.get_jobs` polls; those use the client's query timeout, not `timeout`.
- `subscribe()` raises `TrueNASConnectionClosedError` if its connection closes before it returns.
  Notifications the server sends right after its `core.subscribe` reply are already in the queue.
- `unsubscribe()` sends `core.unsubscribe` only for a subscription of the current connection. For a
  subscription that already ended with its connection, it returns without a request.
- `enable_private_methods()` sends `core.set_options({"private_methods": True})`, and `connect()`
  sends it again after every login. Without it, TrueNAS still runs private methods such as
  `smb.status` (with a key that has the role), but logs a warning to `middlewared.log` for each call.
  A server that rejects the option, or answers without a result, is logged, not raised. A timeout
  or a lost connection raises like `call()`, and fails `connect()` when it happens there.
  Concurrent calls wait for the request in flight.

### Normalized domain state

`TrueNASState` wraps a `TrueNASClient` and exposes one `async def get_<endpoint>()` method per
supported TrueNAS RPC endpoint. Each method queries the endpoint, normalizes the raw payload into
a stable dict-keyed-by-id shape, and caches the result on `state.ds[<endpoint>]`:

```python
from aiotruenas import TrueNASClient, TrueNASState

async with TrueNASClient("truenas.local", "1-abcdef...") as client:
    state = TrueNASState(client)
    pools = await state.get_pool()
    print(pools)
    print(state.ds["pool"])  # same data, cached
```

Supported endpoints so far: `get_pool()`, `get_dataset()`, `get_cloudsync()`, `get_replication()`,
`get_rsync()`, `get_snapshottask()`, `get_cronjob()`, `get_arc()`, `get_ups()`, `get_service()`,
`get_vm()`, `get_container()`, `get_app()`, `get_certificates()`, `get_directoryservices()`,
`get_alerts()`, `get_interface()`, `get_disk()`, `get_scrub()`, `get_smb()`, `get_update()`,
`get_systeminfo()`, `get_systemstats()`. This covers the full endpoint set migrated from consumer
integrations' own normalization code — see [MIGRATION_PLAN.md](MIGRATION_PLAN.md) for details and
history.

`get_app()` includes `changelog_url`, the app's `metadata.changelog_url`. It is `"unknown"` for an
app without a non-empty string there. The value is not validated as a URL, so check its scheme
before linking to it. Unlike other text fields it is not cut off after 255 characters.

`get_container()` chooses `container.query` (TrueNAS 26.0+) or `virt.instance.query` from the
TrueNAS version, which `TrueNASState` caches. The cache survives reconnects of the client, so after
a TrueNAS upgrade it stays stale until `get_systeminfo()` runs again or `set_version()` replaces it.
A caller that does not call `get_systeminfo()` can update it with `state.set_version((26, 0))`;
`state.set_version(None)` clears it, so the next `get_container()` detects the version again, unless
a `get_systeminfo()` call that was already waiting for `system.info` answers first: its version is
cached then. Apart from `None`, anything but a
`(major, minor)` tuple of non-negative `int` (`bool` excluded) other than `(0, 0)` raises
`ValueError` and leaves the cache as it was. A version set while `get_systeminfo()` waits for
`system.info` takes precedence over that older answer: the call applies the rest of the answer but
not its version.

`get_arc()`/`get_ups()`/`get_alerts()`/`get_smb()`/`get_update()`/`get_systeminfo()` are the
exception to the dict-keyed-by-id shape above: they have no natural object id and instead return a
flat dict of scalar/aggregate readings (e.g. `{"battery_charge": 80.0, ...}`,
`{"count": 2, "critical": 1, ...}` for alerts, or `{"connections": 3}` for `get_smb()`).
`get_smb()` queries the private method `smb.status`, which needs an API key with the `FULL_ADMIN`
role; it enables private methods on the client first. If TrueNAS refuses the call with `EACCES`, it
logs that once at INFO and stops querying for the lifetime of the `TrueNASState` object; the
count then stays at its last value (or the initial `0`) and `"smb"` stays in `stale_endpoints`.
`get_update()` does not carry a cached value over: a reply that is not a dict, or whose `status` or
`new_version` has the wrong shape, resets it to "no update pending" (like a reply without a new
version) and logs one WARNING per outage, so `"update"` is not in `stale_endpoints`; a recovered
reply is logged at DEBUG.
`get_alerts()` sets `disk_issues` with a substring match on the alert's class and title
(`disk`, `pool`, `smart`). Alerts of level `INFO` or `NOTICE`, and the `PoolUpgraded` class
at any level, never set it; an alert with a missing or unknown level still does. `count`,
`messages` and the level fields include these alerts.
`get_systemstats()` enriches that same flat `ds["system_info"]` dict (CPU/load/memory/ARC-size)
and, as a side effect, `ds["interface"][id]["rx"/"tx"]` (interface throughput) rather than
returning its own endpoint. Its underlying netdata graph queries are best-effort: a failed graph
leaves its field(s) at the previous value instead of failing the whole call. Check
`state.systemstats_stale_graphs` after calling it to see which graphs (if any) failed on the most
recent refresh, so a caller can distinguish a partially stale result from a fully fresh one.
`get_ups()`'s per-graph netdata queries follow the same best-effort/partial-staleness contract —
check `state.ups_stale_graphs` after calling it. One difference: a UPS graph that has never once
produced a reading has no field in the result at all, so a failure on it is not reflected in
`ups_stale_graphs` either — there's no previous value to call stale. An empty
`ups_stale_graphs` therefore means "no field is outdated", not "nothing failed", unlike
`systemstats_stale_graphs`, whose fields are always present from the start.

Several other `get_*` methods return the previous cached snapshot (logging once) instead of raising
when their *primary* RPC result cannot be freshly fetched: `get_smb()` and `get_ups()` swallow an
actual RPC error this way, and `get_smb()`, `get_pool()`, `get_directoryservices()`, `get_alerts()`,
`get_systeminfo()`, `get_ups()`, `get_dataset()`, `get_interface()`, `get_scrub()`, `get_service()`,
`get_vm()` all swallow a malformed/unusable payload — `get_systeminfo()` treats a structurally-empty
`{}` `system.info` response as malformed too, not just a non-dict one (like `get_smb()` also rejects
`{}` on its own flat-dict shape, though as a side effect of requiring a `sessions` list rather than
an explicit emptiness check). A non-empty response missing individual fields is not malformed —
those fields are instead reset to their own normalized defaults (e.g. `"unknown"`/`0`), not carried
over from the previous snapshot the way a malformed response's fields are. `get_directoryservices()`
and `get_ups()` are narrower still: on a partial failure (the status call, or a single graph) they
still refresh every other field from the fresh response and only carry over the one piece that
failed, rather than leaving the whole cached snapshot untouched. `get_directoryservices()` also
treats a TrueNAS release without `directoryservices.config` (reported missing on 25.04; the 25.04
API docs do not list it, 25.10 does) as "no directory service": it returns `{}`, does not list
`"directoryservices"` in `stale_endpoints` (unsupported is not a stale value) and logs once at
DEBUG. It still tries the call on every poll, so an upgrade needs no reconnect. A directory service
configured on such a release is not reported. Any other call error is raised, and so is a missing
`directoryservices.status` once the config exists. `_add_boot_pool()` (part of `get_pool()`) follows
the same carry-over pattern for a malformed/empty `boot.get_state()` response,
when a previously cached boot-pool entry actually exists to carry over into `ds["pool"]` instead of
silently dropping it; a response with nothing to carry over (`boot.get_state` has never once
succeeded) is not reported as stale — there is no previous value to call stale, and permanently
pinning `"pool"` for a `boot.get_state` call that never once works would falsely mark every pool
entity unavailable even while `pool.query` itself stays fresh.
`state.stale_endpoints` is a `frozenset` of the `ds` endpoint names currently in that
fell-back-to-cache state; the reachable names are `"pool"`, `"dataset"`, `"ups"`, `"system_info"`,
`"directoryservices"`, `"alerts"`, `"smb"`, `"interface"`, `"scrub"`, `"service"`, `"vm"`. It is the
coarse counterpart to the per-graph `*_stale_graphs` sets, meant for a consumer that marks an
endpoint's entities unavailable when its data source stops being freshly reachable. It is a one-way
signal — a name in the set really is stale, but a primary `get_*` that fails by *raising* is not
listed (the caller sees that itself). `"dataset"` has one known exception to that one-way
guarantee: a malformed `pool.query` response always (re-)flags `"dataset"` too, even if a direct
`get_dataset()` call already republished a fully fresh dataset map earlier in the very same refresh
cycle — a consumer that calls both every cycle (e.g. a coordinator's poll loop) would see
`"dataset"` reported stale for the whole `pool.query` outage regardless, even though the data it
points at is in fact current. This is a deliberate over-report, not a fixed defect: distinguishing
the two cases would need its own cross-call tracking for a signal no current consumer reads yet.

`"pool"` also covers a field-level dependency, not just `pool.query` itself: pool capacity
(available/total/usage/size/allocated) is derived from the pool's root dataset, so when
`pool.dataset.query` falls back to cached data, `"pool"` is reported stale too for any pool that
actually has a root dataset to depend on — even if `pool.query` refreshed cleanly. A boot-pool-only
refresh (no root dataset at all) never triggers this.

Only a stale *primary* result (or, for `"pool"`, the dataset dependency above) counts. Best-effort
enrichment on top of a fresh primary result is deliberately excluded — disk temperatures (`"disk"`
never appears; `disk.query` raises on a real failure, which the caller already sees), interface
*throughput* specifically (`get_systemstats()`'s netdata enrichment of `rx`/`tx` onto an
already-fresh `ds["interface"]` — distinct from `interface.query` itself, which now *is* covered),
the CPU/load/memory/ARC-size netdata graphs (they only enrich an already-fresh `ds["system_info"]`),
a single failing `get_ups()` per-graph query while discovery still succeeds, and the internal
TrueNAS-version / virtualization detection. Mapping those to an endpoint would pin it — and every
entity derived from it — to a permanent stale state on hardware that simply never reports the
optional metric (a disk with no temperature sensor, a dmidecode-less container). Their staleness
stays visible through `systemstats_stale_graphs` / `ups_stale_graphs` only. `"ups"` is still
reported when the graph *discovery* call fails outright or when `ups_stale_graphs` is non-empty
(that set is self-clearing, so it can't stick). `"arc"` is likewise absent: `get_arc()` raises on a
failed graph query (and writes `None`, not a stale value, for a malformed-but-non-raising one), so
there is no silent fallback to report.

### Typed system models

`TrueNASSystem` wraps a `TrueNASClient` and returns immutable, fully typed dataclasses
(`aiotruenas.models`) for system info, network interfaces and current stats. It is stateless: every
call queries TrueNAS afresh, there is no cache and no fallback to previous values.

```python
from aiotruenas import TrueNASClient, TrueNASSystem

async with TrueNASClient("truenas.local", "1-abcdef...") as client:
    system = TrueNASSystem(client)
    system_id = await system.get_system_id()  # str, "system.global.id"
    info = await system.get_system_info()  # SystemInfo
    interfaces = await system.get_network_interfaces()  # dict[str, NetworkInterface]
    stats = await system.get_system_stats(info)  # SystemStats
    if (eno1 := stats.interfaces.get("eno1")) is not None:
        print(info.boot_time, stats.cpu_usage_percent, eno1.rx_kbps)
```

| Method | RPC | Returns |
|---|---|---|
| `get_system_id()` | `system.global.id` | `str` |
| `get_system_info()` | `system.info` | `SystemInfo`: hostname, version, manufacturer, product, serial, `physical_memory` (bytes), `boot_time` (UTC `datetime`), `uptime_seconds`, `load_1m`/`load_5m`/`load_15m`, `is_virtual` |
| `get_network_interfaces()` | `interface.query` | `dict[id, NetworkInterface]`: name, description, mtu, `link_state`, `link_up`, media type/subtype, link address |
| `get_system_stats(system_info=None, *, partial=False)` | `reporting.netdata_graph` (`cpu`, `cputemp`, `memory`, `arcsize`, `interface`) | `SystemStats`: `cpu_usage_percent`, `cpu_temperature` (°C), `memory_available` (bytes), `memory_usage_percent`, `arc_size` (bytes), `interfaces` (read-only `Mapping[id, InterfaceTraffic]` with `rx_kbps`/`tx_kbps` in kilobits/s) |

Passing the `SystemInfo` to `get_system_stats()` enables `memory_usage_percent` (needs the physical
memory size) and skips the `cputemp` graph on a virtual machine.

Semantics:

- A field TrueNAS does not deliver (missing, `null`, blank, wrong type) is `None` — never a
  placeholder like `0`, `"unknown"` or `False`.
- Values keep TrueNAS's own units (bytes, seconds, kilobits/s, %, °C); no unit conversion.
- RPC failures propagate as the usual `TrueNASError` subclasses; a response with the wrong
  shape (e.g. a netdata graph item with neither a `legend` list nor `aggregations.mean`, or an
  `interface` item without
  `identifier`) raises `TrueNASMalformedResponseError`. Nothing is swallowed (opt-in
  `partial=True` reports per-graph failures instead, see below). The one exception: if TrueNAS does not know the optional `cputemp` graph at all (JSON-RPC error with
  errname `ENOENT`), only `cpu_temperature` is `None`; any other error for it is raised.
- A missing netdata chart is not an error on the TrueNAS side: on hardware without a temperature
  sensor, or when netdata cannot deliver a chart, TrueNAS returns the graph without series, so the
  field is `None`. A `None` reading therefore does not distinguish "not supported" from "netdata
  had no data".
- `get_system_stats(partial=True)` reports a graph that fails on its own (a JSON-RPC error for
  that graph call, or a response of the wrong shape) in `SystemStats.failed_graphs` (graph name →
  error) and leaves that graph's fields `None` instead of failing the whole call. Connection,
  timeout and authentication errors are raised in both modes. The default stays strict.
- When several graph calls fail at once, the root cause (e.g. the call timeout) is raised rather
  than the connection-closed / "not connected" errors it triggers in the other graph calls.

## Status

Early development. Generic `call()` RPC surface plus a growing set of normalized `TrueNASState`
endpoints and the typed `TrueNASSystem` models. See [PROMPT.md](PROMPT.md) for
the full design brief and [CLAUDE.md](CLAUDE.md) for repo guidance.

## License

Apache-2.0, see [LICENSE](LICENSE).
