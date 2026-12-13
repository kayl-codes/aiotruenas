# Review checklist — aiotruenas

The local review agents check every diff against these rules before a push.

Asyncio-native client library for the TrueNAS JSON-RPC 2.0 WebSocket API (TrueNAS 25.04+), Python ≥ 3.13,
single runtime dependency `websockets`. `CLAUDE.md` and `PROMPT.md` in the repo root describe the architecture
and are the reference for these rules; the README's "Semantics" and stale-data paragraphs are the public contract.

## Code review focus

- Start each review comment with a one-sentence summary of the suggested fix.
- Focus on correctness: logic errors, unhandled edge cases, race conditions, resource leaks, silent failures
  (swallowed exceptions, fallbacks that hide stale or missing data).
- Do **not** comment on formatting, import order or line length — ruff (`ruff check` + `ruff format`, line length
  88, rule sets E, F, W, I, UP, ASYNC, FURB, PERF, PIE, PLE, PLW, RET, RSE) enforces those in CI.

## Project rules to check

- **No framework coupling:** nothing may import `homeassistant.*`. No verbatim code from `truenas/api_client` or the
  TrueNAS middleware (LGPL-3.0) — protocol understanding only.
- **Complexity:** cognitive complexity ≤ 15 per function (SonarQube S3776); no duplicated string literals — extract
  constants (S1192).
- **Error contract per layer:** for operational failures (connection, auth, RPC, request timeout, malformed
  response) `TrueNASClient` and `TrueNASSystem` raise typed `TrueNASError` subclasses and never fall back to
  previous values. Documented caller-input errors stay standard exceptions (e.g. `ValueError` for an invalid host,
  `KeyError` for an unknown subscription, the `json.dumps` error for unserializable `params`), and a caller-requested
  wait that simply expires (`get_subscription_events(event_timeout=...)` returning `[]`) is not a failure; neither
  is a violation. "Malformed" means the response as a whole or a required field has the wrong shape; a documented,
  logged skip of single unusable list entries (e.g. interfaces without a usable `id` in `get_network_interfaces()`)
  is not. `TrueNASState` may fall back to its cached snapshot, but every new fallback must be
  reflected in its stale signal (`stale_endpoints`, `systemstats_stale_graphs`, `ups_stale_graphs`) or the README
  must say why not. Flag a fallback that changes neither.
- **Tolerances match verified error shapes:** an error that is deliberately tolerated must be matched as narrowly as
  the evidence allows (e.g. `TrueNASCallError` with a specific `errname`, as for an unknown `cputemp` graph:
  `ENOENT`), never a whole exception class. The evidence (live run or TrueNAS source, with version) belongs in the
  PR. Flag a broad `except`/`isinstance` tolerance without it. This rule is about suppressing an error while
  presenting a fresh result; a `TrueNASState` cache fallback that catches `TrueNASError` and reports the endpoint
  as stale follows the state-layer contract above and is not a violation. Neither is the opt-in partial mode:
  `get_system_stats(partial=True)` catching a single graph's `TrueNASCallError` or `TrueNASMalformedResponseError`
  is no tolerance and no breach of the error contract above: when the call returns, every such error is reported
  in `SystemStats.failed_graphs` (that graph's fields `None`, or an empty `interfaces` mapping for the `interface`
  graph; never previous values). A connection, timeout or auth error still raises, and then the whole call fails
  without a result, including any per-graph errors alongside it. The tolerated `cputemp` `ENOENT` above is the
  one graph error that is neither raised nor reported. Flag a partial-mode change that drops an error from
  `failed_graphs`, tolerates another error the way `cputemp` `ENOENT` is, or catches more than those two classes
  (`_PER_GRAPH_ERRORS` in `system.py`).
- **Cancellation:** `asyncio.CancelledError` (and any non-`TrueNASError` `BaseException` from
  `gather(..., return_exceptions=True)`) is re-raised, never swallowed or converted. Where the client awaits one
  of its own background tasks (the read loop in `close()`), it may suppress that task's own `CancelledError`, but
  only when the awaiting task is not itself being cancelled (`asyncio.current_task().cancelling()`), so the
  caller's cancellation still propagates. State a call registers for itself (its `_pending_calls` entry) is
  removed on **every** exit path — success, error, cancellation, and an error raised before the wait starts (e.g. while building or sending the
  request) — whether by `finally` or by a phase-specific handler. Caller-owned state is not per-call: a cancelled
  read from a subscription must not remove that subscription — it stays until `unsubscribe()` or connection
  teardown.
- **Shared connection:** one `asyncio.Lock` serializes sends and guards the shared state (`_pending_calls`,
  `_subscriptions`, connection close); the background `_read_loop` receives without holding it. Flag a change
  that holds the lock across `recv()` or across waiting for a response on an established connection — that blocks
  every other call. Connection setup is the exception: `connect()` holds the lock through the login handshake on
  purpose (no call can run before login, and concurrent `connect()`s must not race). A failure
  or cancel while holding it must not leave the lock held or the connection unusable for the next call.
- **Reconnect and subscriptions:** check that `_pending_calls`, `_subscriptions` and option state stay consistent
  across a reconnect, parallel `connect()` or call invocations and replies from an old session, and that no reply
  from the old connection reaches a call on the new one. Evidence: RS-007 (15 findings).
- **Malformed responses:** check that a reply with a wrong type, an unhashable, missing or placeholder value (`None`,
  `""`, `"N/A"`) raises `TrueNASMalformedResponseError` rather than `TypeError`/`KeyError` or silently wrong data.
  Evidence: RS-009 (30 findings).
- **Numeric edge values:** check that `bool` (a subclass of `int`), NaN, inf, huge ints, negatives and overflow are
  rejected or handled deliberately. Evidence: RS-010 (16 findings).
- **Pool and dataset capacity:** check that missing, contradictory or impossible fields (used > size, zero sums)
  yield `None` or an error, not 0 or a plausible value. Evidence: RS-013 (7 findings).
- **Alert-level warnings:** check that deduplication of unknown levels is unambiguous, bounded in size, thread-safe
  and robust against deeply nested or unhashable values. Evidence: RS-014 (10 findings).
- **Host and URL:** check that host, IPv6 zone (`%`), port and special characters are validated and escaped when the
  URL is built, and that credentials or sensitive parts reach neither URL error texts nor logs. Evidence: RS-015
  (4 findings).
- **Netdata and system statistics:** check that graph series, averages, aliases (e.g. interface names) and stale data
  points are read correctly and assigned to the right field, also with an empty or reordered legend. Evidence: RS-016
  (15 findings).
- **`set_version` and version detection:** check that `set_version`, detection and refresh behave correctly under
  races, errors and a non-`str` type, without leaving half-set state. Evidence: RS-017 (7 findings).
- **Type annotations and models:** check that annotations and return types match what is actually returned (`None`
  cases, `Sequence` instead of `list`), and that result models are immutable (`frozen`, tuples instead of lists).
  Evidence: RS-012 (7 findings).
- **Package metadata:** check that version, classifiers, `py.typed` and the package file set match the release.
  Evidence: RS-002 (5 findings).
- **`verify_live` example script:** check that the script reports failure and success correctly via exit code and
  output, and never treats an internal error (own exception, missing reply) as OK. Evidence: RS-018 (9 findings).
- **State follows confirmation:** state that records a request as done (e.g.
  `_private_methods_ws`, the connection the option was sent on) is set only after the
  awaited confirmation has returned, never before the `await`. State that only records
  what the caller asked for (e.g. `_private_methods`, which later `connect()` calls
  read) is not covered. For an idempotent request (a setting such as
  `core.set_options`) that times out, loses the connection or is cancelled, the state
  still says "not done", so the next attempt sends it again. (A documented, logged
  server rejection may count as done, as for `enable_private_methods()`.) A
  non-idempotent or state-removing request (starting a scrub, `unsubscribe()`) may
  already have taken effect on the server, so the client does not resend it on its
  own; that operation's documented handling decides. Flag a done-state change placed
  before the request it depends on.
- **Server and caller text in log lines:** text that came from the server (an error message, a close reason, a payload, a
  name or id in a reply) reaches a `_LOGGER` call only as a repr, so a newline or control character in it cannot
  start a forged log entry. A value that is not a plain `str` (an error, a list or dict, anything nested) goes in as
  `LazyRepr(value)` (`aiotruenas._logtext`) with a `%s` placeholder: it is turned into text only when the record is
  emitted, and a value whose `repr()` fails (nested past the recursion limit, a `__repr__` that raises) shows as
  `<unrepresentable T: ErrClass>` instead of costing the record. A `str` from the server may use `%r` directly.
  Flag a server value passed raw to a `%s` placeholder, a nested server value inside a `%r` argument, an eager
  `repr()` / f-string built before the call (it also runs for a disabled level), and server text built into the
  message template instead of passed as an argument. An exception message that carries server text reaches the
  log too when the exception is logged (`_LOGGER.exception`, `exc_info=`), as the traceback's last line: build
  such a message with the server value as `log_repr(value)` (`aiotruenas._logtext`), never raw and never a bare
  `!r`: `log_repr` is `repr()` that swallows an `Exception`, so a value whose `repr()` fails (nested past the
  recursion limit) cannot replace the intended exception with a `RecursionError`. An exception that
  is only raised and never logged by the library is not a log line. A value the caller supplies counts too when it
  reaches a log call, such as the `host` in the `TrueNAS %s: ...` lines: it is not server text, but a newline in
  it forges a log entry the same way. Log it as `%r`, or reject control characters where it enters
  (`TrueNASClient.__init__`); flag a caller value logged raw.
- **Docs follow behaviour:** a change to what a public method raises, tolerates or returns updates its docstring,
  the README contract text, `CHANGELOG.md` (`[Unreleased]`) and, where affected, `CLAUDE.md` in the same PR.

## Tests

- **A test must fail without the fix (mutation probe):** for every bug fix, state in the PR which line was reverted
  or replaced and which test failed. A tolerance is pinned from both sides: the tolerated case passes and a
  near-miss (other `errname`, missing `data`, a non-optional graph) still raises.
- **Pin a config value where the tool reads it:** a test that reads a config or workflow file asserts the value at
  a position the consuming tool takes it from, not anywhere in the file or step. In a GitHub workflow that depends on
  the value: an action input sits in the `with:` block of the step that runs the action, an environment variable in
  an `env:` that step sees (its own, its job's or the workflow's). The same text in a comment, in another step or in
  the wrong block keeps the test green while the tool gets nothing. The mutation probe for such a test also moves
  the value to such a wrong place and sees the test fail.
- **Cancel and timeout tests prove the phase:** a test for cancellation while awaiting the response must wait for
  fresh evidence that **this** request reached the fake server (e.g. `FakeTrueNASServer.request_seen` for a method
  no earlier step of the test called, or cleared before the call) **and** that its `send()` returned (the server
  can see the request while `send()` still drains; acquiring `client._lock` after that proves the call released
  it), not for a sleep. The fake server must withhold the response (e.g. `drop_response_for`), so the call is
  still pending when the cancel or timeout hits. A test for cancellation during send must actually block in
  `send`. A response-timeout test asserts the same evidence (the request reached the server, the lock is free)
  and, after acquiring the lock, that the call is still pending (its task not done, its `_pending_calls` entry
  present), so that a timeout firing in `send()` would fail it. Flag sleep-based timing and tests that would also
  pass if the cancel or timeout landed in a different phase.
- **Prove a waiter waits:** to show that a second caller waits for a lock (or an event),
  hold it in the test and take the signal that the second caller reached it (e.g. a
  lock subclass that sets an `asyncio.Event` in `acquire()`). Then check that the
  second caller is not done, release the lock and check the result. No sleep stands
  in for "it is waiting by now".
- **Real timeouts leave margin:** when a real timeout fires in a test, it is long enough
  for the test to finish its phase checks before it fires (lock taken and released,
  call still pending), not just long enough for the happy path on a fast machine.
- **Shorten only the timeout under test:** when several requests share one timeout
  (`_query_timeout` covers both `_login` and the option request after it), only the
  request under test runs with the short value. Earlier requests get a generous one,
  e.g. by shortening it in a wrapper after they finish. Otherwise a slow login on a
  CI runner fails the test with the wrong method in the error.
- **Bounded waits for server events:** wait for fake-server evidence
  (`request_seen[...]`) with `asyncio.wait_for(event.wait(), <seconds>)`. Do not check
  `is_set()` once after the action: the server task may not have run yet. The event
  stays set once a method was seen, so it must be fresh evidence for **this** request:
  a method no earlier step of the test called, or an event cleared right before the
  action while no earlier request for that method is still in flight (a late one
  sets the same event). Otherwise the wait returns at once and the test passes even
  if the request never reached the server.
- **Order is part of the contract:** when the spec requires requests in a given order
  (e.g. `core.set_options` right after the login, before any other call), a test checks
  the order of the requests the fake server received (`FakeTrueNASServer.requests`),
  not just that each one arrived.
- **Fake responses match the real server:** fake-server payloads for a new or changed RPC follow the shape TrueNAS
  actually sends (live run or middleware source), including the "no data" shapes (e.g. a netdata graph item with
  `legend: ["time"]` and empty aggregations), not just the happy path.
- **One possibly-raising call per `pytest.raises` block** (SonarQube S5778).

## Accepted decisions — do not flag

Decided with a reason in the thread. Do not report as a finding unless the reason no longer holds.

- **SH-447:** `dictConfig` on `websockets.client.aiotruenas` does not remove the login filter. Probed on Python 3.14:
  `logging.config` removes handlers, not filters, and `_websockets_logger()` re-attaches the filter on every
  `connect()` (idempotent).
