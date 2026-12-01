"""Integration tests for TrueNASClient against the fake WebSocket server."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import socket
import ssl
from collections.abc import Callable

import pytest
import trustme
from fake_server import NO_RESULT, FakeTrueNASServer, RawEnvelope
from websockets.asyncio.client import ClientConnection
from websockets.frames import Frame, Opcode
from websockets.protocol import State

from aiotruenas import (
    TrueNASAuthenticationError,
    TrueNASCallError,
    TrueNASCallTimeoutError,
    TrueNASCertificateVerificationError,
    TrueNASClient,
    TrueNASConnectionClosedError,
    TrueNASConnectionError,
    TrueNASConnectionRefusedError,
    TrueNASHandshakeTimeoutError,
    TrueNASMalformedResponseError,
)
from aiotruenas.client import (
    _frame_log_is_safe,
    _is_unaddressed_error,
    _secret_frame,
    _warn_unsafe_frame_log,
)

API_KEY = "1-valid-key"
OWNER = "ha-reader"
# A key made only of characters that occur in none of the log lines the leak
# tests inspect: finding any single one of them there is a (partial) leak.
RARE_KEY_CHARS = "~^`$#@!"


def _key_chars_in(key: str, texts: list[str]) -> set[str]:
    """The characters of ``key`` that occur anywhere in ``texts``."""
    return {c for c in key if any(c in text for text in texts)}


def make_client(server: FakeTrueNASServer, **kwargs) -> TrueNASClient:
    kwargs.setdefault("use_tls", False)
    kwargs.setdefault("query_timeout", 2.0)
    return TrueNASClient(server.host, API_KEY, port=server.port, **kwargs)


async def test_connect_and_login_success() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server)
        assert not client.connected
        await client.connect()
        try:
            assert client.connected
        finally:
            await client.close()
        assert not client.connected


async def test_connect_invalid_api_key() -> None:
    async with FakeTrueNASServer(valid_api_key="1-some-other-key") as server:
        client = make_client(server)
        with pytest.raises(TrueNASAuthenticationError):
            await client.connect()
        assert not client.connected


async def test_login_with_username_uses_login_ex() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY, api_key_owner=OWNER) as server:
        client = make_client(server, username=OWNER)
        await client.enable_private_methods()
        await client.connect()
        try:
            assert client.connected
            assert client.username == OWNER
            assert server.requests == ["auth.login_ex", "core.set_options"]
            assert server.login_ex_data == [
                {"mechanism": "API_KEY_PLAIN", "username": OWNER, "api_key": API_KEY}
            ]
        finally:
            await client.close()


@pytest.mark.parametrize(
    "key", [RARE_KEY_CHARS * 12, RARE_KEY_CHARS], ids=["long", "short"]
)
@pytest.mark.parametrize("username", [OWNER, None], ids=["login_ex", "legacy"])
async def test_login_does_not_leak_the_key_into_debug_logs(
    monkeypatch, caplog, key: str, username: str | None
) -> None:
    """websockets logs each frame's head and tail at DEBUG: neither may
    carry any part of the API key, on either login path and for any key length.
    """
    # The default size, whatever WEBSOCKETS_MAX_LOG_SIZE says in this process.
    monkeypatch.setattr(Frame, "MAX_LOG_SIZE", 75)
    async with FakeTrueNASServer(valid_api_key=key, api_key_owner=OWNER) as server:
        client = TrueNASClient(
            server.host, key, use_tls=False, port=server.port, username=username
        )
        with caplog.at_level(logging.DEBUG):
            await client.connect()
            await client.close()

    messages = [r.getMessage() for r in caplog.records]
    # The login frame was logged (so the check below can fail).
    sent = [
        m for m in messages if m.startswith("> TEXT") and '"method": "auth.log' in m
    ]
    assert sent
    # ... and it was padded: the elided tail is whitespace, not params.
    assert all(" " * 20 in m for m in sent)
    # Not one character of the key (prefix and tail included) was logged.
    assert not _key_chars_in(key, messages)


@pytest.mark.parametrize(
    "params",
    [[], ["k"], ["k", {"a": 1}], ['a"b\\c-ü€']],
    ids=["empty", "one", "several", "escapes"],
)
def test_secret_frame_is_valid_json_with_the_params_intact(params: list) -> None:
    frame = _secret_frame(7, "auth.login_with_api_key", params)
    assert json.loads(frame) == {
        "jsonrpc": "2.0",
        "id": 7,
        "method": "auth.login_with_api_key",
        "params": params,
    }


def test_secret_frame_rejects_params_that_are_not_a_list() -> None:
    with pytest.raises(TypeError):
        _secret_frame(1, "m", {"a": 1})  # type: ignore[arg-type]


def test_secret_frame_padding_is_capped_for_a_huge_log_size(monkeypatch) -> None:
    """WEBSOCKETS_MAX_LOG_SIZE must not decide how much memory a login frame takes."""
    monkeypatch.setattr(Frame, "MAX_LOG_SIZE", 10**9)
    frame = _secret_frame(1, "auth.login_with_api_key", ["k"])
    assert len(frame) < 2 * 32768 + 200
    assert json.loads(frame)["params"] == ["k"]


@pytest.mark.parametrize(
    ("log_size", "safe"),
    [(-1, False), (0, False), (1, True), (75, True), (32768, True), (32769, False)],
)
def test_frame_log_is_safe_only_inside_the_range_padding_covers(
    monkeypatch, log_size: int, safe: bool
) -> None:
    monkeypatch.setattr(Frame, "MAX_LOG_SIZE", log_size)
    assert _frame_log_is_safe() is safe


@pytest.mark.parametrize("log_size", [1, 3, 5, 6, 7, 75, 3000, 16425, 32768])
@pytest.mark.parametrize("method", ["auth.login_with_api_key", "auth.login_ex"])
def test_secret_frame_hides_the_key_in_the_real_websockets_frame_log(
    monkeypatch, log_size: int, method: str
) -> None:
    """Every log size ``_frame_log_is_safe`` accepts really hides the key: this
    runs websockets' own ``Frame.__str__``, not a model of it.
    """
    monkeypatch.setattr(Frame, "MAX_LOG_SIZE", log_size)
    assert _frame_log_is_safe()
    key = RARE_KEY_CHARS * 12
    frame = _secret_frame(1, method, [key])
    logged = str(Frame(Opcode.TEXT, frame.encode()))
    assert not _key_chars_in(key, [logged])


@pytest.fixture(autouse=True)
def _clear_unsafe_frame_log_warnings():
    """The warning is cached per log size for the process: isolate the tests."""
    _warn_unsafe_frame_log.cache_clear()
    yield
    _warn_unsafe_frame_log.cache_clear()


def _log_size_warnings(caplog) -> list[logging.LogRecord]:
    return [r for r in caplog.records if "WEBSOCKETS_MAX_LOG_SIZE" in r.getMessage()]


@pytest.mark.parametrize("username", [None, OWNER], ids=["legacy", "login_ex"])
async def test_login_warns_once_per_unsafe_log_size_without_the_key(
    monkeypatch, caplog, username: str | None
) -> None:
    """The login still works; the operator hears of each unsafe size once, and
    nothing logged at any level carries the key.
    """
    key = RARE_KEY_CHARS * 2
    async with FakeTrueNASServer(valid_api_key=key, api_key_owner=OWNER) as server:
        client = TrueNASClient(
            server.host, key, use_tls=False, port=server.port, username=username
        )
        with caplog.at_level(logging.DEBUG, logger="aiotruenas"):
            for log_size in (0, 10**9, 0):
                monkeypatch.setattr(Frame, "MAX_LOG_SIZE", log_size)
                await client.connect()
                await client.close()
    warnings = _log_size_warnings(caplog)
    assert [r.args[0] for r in warnings] == [0, 10**9]
    assert not _key_chars_in(key, [r.getMessage() for r in caplog.records])


async def test_login_does_not_warn_with_a_safe_log_size(monkeypatch, caplog) -> None:
    monkeypatch.setattr(Frame, "MAX_LOG_SIZE", 75)
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server)
        with caplog.at_level(logging.WARNING, logger="aiotruenas"):
            await client.connect()
            await client.close()
    assert not _log_size_warnings(caplog)


async def test_login_without_username_learns_it_from_auth_me() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY, api_key_owner=OWNER) as server:
        client = make_client(server)
        assert client.username is None
        await client.enable_private_methods()
        await client.connect()
        try:
            assert client.username == OWNER
            assert server.requests == [
                "auth.login_with_api_key",
                "auth.me",
                "core.set_options",
            ]
        finally:
            await client.close()


async def test_empty_username_counts_as_unknown() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY, api_key_owner=OWNER) as server:
        async with make_client(server, username="") as client:
            assert server.requests == ["auth.login_with_api_key", "auth.me"]
            assert client.username == OWNER


async def test_reconnect_after_learned_username_uses_login_ex() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY, api_key_owner=OWNER) as server:
        client = make_client(server)
        await client.connect()
        await client.close()
        server.requests.clear()

        await client.connect()
        try:
            assert server.requests == ["auth.login_ex"]
            assert server.login_ex_data[-1]["username"] == OWNER
        finally:
            await client.close()


@pytest.mark.parametrize(
    ("owner", "response_type", "match"),
    [
        ("someone-else", None, "rejected the API key or the username"),
        (OWNER, "EXPIRED", "expired"),
        (OWNER, "OTP_REQUIRED", "one-time password"),
    ],
)
async def test_login_ex_failure_raises_authentication_error(
    owner: str, response_type: str | None, match: str
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        api_key_owner=owner,
        login_ex_response_type=response_type,
    ) as server:
        client = make_client(server, username=OWNER)
        with pytest.raises(TrueNASAuthenticationError, match=match) as exc_info:
            await client.connect()
        assert API_KEY not in str(exc_info.value)
        assert not client.connected
        # No quiet fallback to the deprecated login.
        assert server.requests == ["auth.login_ex"]


async def test_login_ex_redirect_raises_connection_error() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, api_key_owner=OWNER, login_ex_response_type="REDIRECT"
    ) as server:
        client = make_client(server, username=OWNER)
        with pytest.raises(TrueNASConnectionError, match="another controller") as e:
            await client.connect()
        assert "10.0.0.2" in str(e.value)
        assert not isinstance(e.value, TrueNASAuthenticationError)
        assert not client.connected
        assert server.requests == ["auth.login_ex"]


@pytest.mark.parametrize(
    "result",
    [
        {"response_type": "SOMETHING_NEW"},
        {"response_type": ["SUCCESS"]},
        {},
        True,
    ],
)
async def test_login_ex_unexpected_result_is_never_success(result: object) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server, username=OWNER)
        _answer_requests_with(client, {"result": result})
        with pytest.raises(TrueNASMalformedResponseError):
            await client.connect()
        assert not client.connected


def _answer_requests_with(client: TrueNASClient, reply: dict) -> None:
    """Answer every request ``connect()`` sends before its reader with ``reply``."""

    async def fake_request(ws, method, params, *, what, secret=False):
        return {"jsonrpc": "2.0", "id": 1, **reply}

    client._request_before_reader = fake_request  # type: ignore[method-assign]


#: What TrueNAS 25.10.8 answers when ``login_data`` lacks the username.
_LOGIN_EX_NO_USERNAME_ERROR = {
    "code": -32602,
    "message": "Invalid params",
    "data": {
        "errname": "EINVAL",
        "reason": "login_data.API_KEY_PLAIN.username: Field required",
    },
}


async def test_login_ex_rpc_error_is_a_call_error() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server, username=OWNER)
        _answer_requests_with(client, {"error": _LOGIN_EX_NO_USERNAME_ERROR})
        with pytest.raises(TrueNASCallError, match="username: Field required") as e:
            await client.connect()
        assert e.value.errname == "EINVAL"
        assert not isinstance(e.value, TrueNASAuthenticationError)


@pytest.mark.parametrize("username", [OWNER, None])
async def test_login_error_reply_with_null_id_fails_fast(username: str | None) -> None:
    """An error reply with ``id: null`` ends the login at once, not as a timeout."""
    method = "auth.login_ex" if username else "auth.login_with_api_key"
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, api_key_owner=OWNER, null_id_error_for={method}
    ) as server:
        # A timeout of 30 s would make a skipped reply a very slow failure.
        client = make_client(server, username=username, query_timeout=30)
        async with asyncio.timeout(5):
            with pytest.raises(TrueNASCallError, match="Invalid Request") as e:
                await client.connect()
        assert e.value.code == -32600
        assert API_KEY not in str(e.value)
        assert not client.connected


@pytest.mark.parametrize(
    "message",
    [
        {"jsonrpc": "2.0", "id": None, "result": True},
        {"jsonrpc": "2.0", "error": {"code": -32600, "message": "no id"}},
        {"jsonrpc": "2.0", "id": None, "method": "x", "error": {"code": 1}},
        {"jsonrpc": "2.0", "id": None, "error": None},
        {"jsonrpc": "2.0", "id": None, "error": {}},
        {"jsonrpc": "2.0", "id": 99, "error": {"code": 1, "message": "other"}},
    ],
)
def test_reply_without_a_null_id_error_is_not_unaddressed(message: dict) -> None:
    assert not _is_unaddressed_error(message)


def test_error_reply_with_a_null_id_is_unaddressed() -> None:
    assert _is_unaddressed_error({"id": None, "error": {"code": -32600}})


@pytest.mark.parametrize("username", [OWNER, None])
async def test_login_skips_frames_that_are_not_its_reply(username: str | None) -> None:
    """Notifications, non-objects and a null-id error with a method come first."""
    frames = [
        "null",
        "42",
        "[]",
        json.dumps({"jsonrpc": "2.0", "method": "collection_update", "params": {}}),
        json.dumps({"jsonrpc": "2.0", "id": None, "method": "x", "error": {"code": 1}}),
    ]
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, api_key_owner=OWNER, frames_before_login_reply=frames
    ) as server:
        client = make_client(server, username=username)
        await client.connect()
        try:
            assert client.connected
            assert client.username == OWNER
        finally:
            await client.close()


async def test_auth_me_error_reply_with_null_id_keeps_the_login(caplog) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, api_key_owner=OWNER, null_id_error_for={"auth.me"}
    ) as server:
        client = make_client(server)
        with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
            await client.connect()
            try:
                assert client.connected
                assert client.username is None
            finally:
                await client.close()
    records = [r for r in caplog.records if "owner via auth.me" in r.getMessage()]
    assert [r.levelno for r in records] == [logging.DEBUG]
    assert "Invalid Request" in records[0].getMessage()


async def test_private_methods_option_error_reply_with_null_id_is_not_fatal(
    caplog,
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, null_id_error_for={"core.set_options"}
    ) as server:
        client = make_client(server)
        client._private_methods = True  # as enable_private_methods() leaves it
        with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
            await client.connect()
            try:
                assert client.connected
            finally:
                await client.close()
    failures = [
        r for r in caplog.records if "could not enable private methods" in r.message
    ]
    assert [r.levelno for r in failures] == [logging.WARNING]
    # The server's error text, not the "has no result" branch of a reply that
    # lost its ``error``.
    assert "Invalid Request" in failures[0].getMessage()


def test_fake_login_ex_rejects_missing_username() -> None:
    """Pins the fake server to the live 25.10.8 behaviour used above."""
    server = FakeTrueNASServer(valid_api_key=API_KEY)
    reply = server._login_ex_reply([{"mechanism": "API_KEY_PLAIN", "api_key": API_KEY}])
    data = _LOGIN_EX_NO_USERNAME_ERROR["data"]
    assert reply["error"]["code"] == _LOGIN_EX_NO_USERNAME_ERROR["code"]
    assert reply["error"]["data"]["errname"] == data["errname"]
    assert reply["error"]["data"]["reason"] == data["reason"]


@pytest.mark.parametrize(
    ("auth_me", "reason"),
    [
        ({"error": {"code": -32001, "message": "Not authorized"}}, "Not authorized"),
        ({"pw_uid": 950}, "no pw_name"),
        ({"pw_name": ""}, "no pw_name"),
        (None, "no pw_name"),
    ],
)
async def test_failed_auth_me_keeps_the_login(
    auth_me: object, reason: str, caplog
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"auth.me": auth_me}
    ) as server:
        client = make_client(server)
        with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
            await client.connect()
            try:
                assert client.connected
                assert client.username is None
            finally:
                await client.close()

            # Still unknown: the next login takes the legacy path again.
            server.requests.clear()
            await client.connect()
            try:
                assert server.requests == ["auth.login_with_api_key", "auth.me"]
            finally:
                await client.close()

    records = [r for r in caplog.records if "owner via auth.me" in r.getMessage()]
    assert [r.levelno for r in records] == [logging.DEBUG, logging.DEBUG]
    assert all(reason in r.getMessage() for r in records)
    assert all(API_KEY not in r.getMessage() for r in caplog.records)


async def test_auth_me_timeout_fails_connect(monkeypatch: pytest.MonkeyPatch) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, api_key_owner=OWNER, drop_response_for={"auth.me"}
    ) as server:
        # Login gets a generous timeout; only auth.me runs with the short one.
        client = make_client(server, query_timeout=10.0)
        login_legacy = client._login_legacy

        async def login_then_shorten(ws):
            await login_legacy(ws)
            client._query_timeout = 0.2

        monkeypatch.setattr(client, "_login_legacy", login_then_shorten)
        with pytest.raises(TrueNASCallTimeoutError, match="auth.me response"):
            await client.connect()
        # The request went out: the timeout hit the reply wait, not the send.
        assert server.requests == ["auth.login_with_api_key", "auth.me"]
        assert not client.connected
        assert client.username is None
        await asyncio.wait_for(client._lock.acquire(), 5)
        client._lock.release()

        server.drop_response_for.clear()
        client._query_timeout = 2.0
        async with asyncio.timeout(5), client:
            assert client.username == OWNER


async def test_connect_cancelled_during_auth_me(monkeypatch) -> None:
    opened = _record_client_sockets(monkeypatch)
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, api_key_owner=OWNER, drop_response_for={"auth.me"}
    ) as server:
        client = make_client(server)
        # Cancel only once connect() waits for the auth.me reply (its second
        # reply wait, after the login's), not while it still sends.
        waits: list[int] = []
        waiting_for_auth_me = asyncio.Event()
        real_await_response = client._await_response

        async def tracking_await_response(ws, rpc_id):
            waits.append(rpc_id)
            if len(waits) == 2:
                waiting_for_auth_me.set()
            return await real_await_response(ws, rpc_id)

        monkeypatch.setattr(client, "_await_response", tracking_await_response)
        connect_task = asyncio.ensure_future(client.connect())
        await asyncio.wait_for(waiting_for_auth_me.wait(), 5)
        await asyncio.wait_for(server.request_seen["auth.me"].wait(), 5)

        connect_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(connect_task, 5)
        await asyncio.wait_for(opened[0].wait_closed(), 5)
        assert not client.connected
        assert client.username is None

        server.drop_response_for.clear()
        async with asyncio.timeout(5), client:
            assert client.username == OWNER


async def test_learned_username_survives_a_failed_option_request() -> None:
    """auth.me answered, so the owner is known even if connect() fails later."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, api_key_owner=OWNER, close_on_method={"core.set_options"}
    ) as server:
        client = make_client(server)
        await client.enable_private_methods()
        with pytest.raises(TrueNASConnectionClosedError):
            await client.connect()
        assert client.username == OWNER

        server.close_on_method.clear()
        server.responses["core.set_options"] = None
        server.requests.clear()
        async with client:
            assert server.requests == ["auth.login_ex", "core.set_options"]


async def test_connection_lost_during_auth_me_fails_connect() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, close_on_method={"auth.me"}
    ) as server:
        client = make_client(server)
        with pytest.raises(TrueNASConnectionClosedError) as exc_info:
            await client.connect()
        assert exc_info.value.phase == "login"
        assert not client.connected
        assert client.username is None


async def test_removed_legacy_login_asks_for_username() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, legacy_login_removed=True
    ) as server:
        client = make_client(server)
        with pytest.raises(TrueNASAuthenticationError, match="username") as exc_info:
            await client.connect()
        assert isinstance(exc_info.value.__cause__, TrueNASCallError)
        assert exc_info.value.__cause__.code == -32601
        assert not client.connected
        assert server.requests == ["auth.login_with_api_key"]


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        # What TrueNAS 25.10.8 sends: the JSON-RPC code, no data.
        (
            {"code": -32601, "message": "Method does not exist"},
            TrueNASAuthenticationError,
        ),
        # The middleware's errname alone (other code) counts as well.
        (
            {"code": -32000, "message": "x", "data": {"errname": "ENOMETHOD"}},
            TrueNASAuthenticationError,
        ),
        # Near miss: neither marker, so the error stays a plain call error.
        (
            {"code": -32000, "message": "boom", "data": {"errname": "EFAULT"}},
            TrueNASCallError,
        ),
    ],
)
async def test_legacy_login_method_not_found_markers(
    error: dict, expected: type[Exception]
) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server)
        _answer_requests_with(client, {"error": error})
        with pytest.raises(expected) as exc_info:
            await client.connect()
        assert type(exc_info.value) is expected
        assert not client.connected


async def test_removed_legacy_login_is_not_needed_with_username() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, api_key_owner=OWNER, legacy_login_removed=True
    ) as server:
        async with make_client(server, username=OWNER) as client:
            assert client.connected
        assert server.requests == ["auth.login_ex"]


async def test_connection_refused() -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()  # nothing listens on this port anymore

    client = TrueNASClient("127.0.0.1", API_KEY, use_tls=False, port=port)
    with pytest.raises(TrueNASConnectionRefusedError):
        await client.connect()


async def test_tls_certificate_verification_failure() -> None:
    ca = trustme.CA()
    server_cert = ca.issue_cert("127.0.0.1")
    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_cert.configure_cert(ssl_context)

    async with FakeTrueNASServer(
        valid_api_key=API_KEY, ssl_context=ssl_context
    ) as server:
        # Deliberately do NOT trust the test CA: the client uses the default
        # (system) trust store, so this self-signed cert must be rejected.
        client = TrueNASClient(server.host, API_KEY, use_tls=True, port=server.port)
        with pytest.raises(TrueNASCertificateVerificationError):
            await client.connect()


async def test_verify_ssl_false_logs_warning_by_default(caplog) -> None:
    ca = trustme.CA()
    server_cert = ca.issue_cert("127.0.0.1")
    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_cert.configure_cert(ssl_context)

    async with FakeTrueNASServer(
        valid_api_key=API_KEY, ssl_context=ssl_context
    ) as server:
        client = TrueNASClient(
            server.host, API_KEY, use_tls=True, verify_ssl=False, port=server.port
        )
        with caplog.at_level(logging.DEBUG):
            await client.connect()
        await client.close()

    warnings = [
        record
        for record in caplog.records
        if record.name == "aiotruenas.client"
        and "verify_ssl=False" in record.getMessage()
    ]
    assert len(warnings) == 1
    assert warnings[0].levelno == logging.WARNING


async def test_verify_ssl_false_quiet_connect_logs_debug(caplog) -> None:
    ca = trustme.CA()
    server_cert = ca.issue_cert("127.0.0.1")
    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_cert.configure_cert(ssl_context)

    async with FakeTrueNASServer(
        valid_api_key=API_KEY, ssl_context=ssl_context
    ) as server:
        client = TrueNASClient(
            server.host, API_KEY, use_tls=True, verify_ssl=False, port=server.port
        )
        with caplog.at_level(logging.DEBUG):
            await client.connect(quiet=True)
        await client.close()

    matching = [
        record
        for record in caplog.records
        if record.name == "aiotruenas.client"
        and "verify_ssl=False" in record.getMessage()
    ]
    assert len(matching) == 1
    assert matching[0].levelno == logging.DEBUG


async def test_handshake_timeout_retries_once_then_raises(monkeypatch) -> None:
    calls = []

    async def fake_connect(url, **kwargs):
        calls.append(url)
        raise TimeoutError("simulated handshake timeout")

    sleeps = []

    async def fake_sleep(delay):
        sleeps.append(delay)

    monkeypatch.setattr("aiotruenas.client.connect", fake_connect)
    monkeypatch.setattr("aiotruenas.client.asyncio.sleep", fake_sleep)

    client = TrueNASClient("127.0.0.1", API_KEY, use_tls=False, port=12345)
    with pytest.raises(TrueNASHandshakeTimeoutError):
        await client.connect()

    assert len(calls) == 2
    assert sleeps == [5.0]


async def test_call_timeout_disconnects_client() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, drop_response_for={"system.info"}
    ) as server:
        async with make_client(server, query_timeout=0.2) as client:
            await client.connect()
            with pytest.raises(TrueNASCallTimeoutError):
                await client.call("system.info")
        assert not client.connected


async def test_call_send_failure_does_not_deadlock(monkeypatch) -> None:
    """Regression test: a failed ``send()`` must not try to reacquire
    ``self._lock`` while the outer ``call()`` lock is still held (that
    double-acquire on a non-reentrant asyncio.Lock deadlocks the task)."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()

            async def failing_send(self, message, text=None) -> None:
                raise ConnectionResetError("send failed")

            monkeypatch.setattr(type(client._ws), "send", failing_send)

            pending_call = client.call("system.info")
            with pytest.raises(TrueNASConnectionClosedError) as exc_info:
                await asyncio.wait_for(pending_call, timeout=5)
            assert exc_info.value.phase == "call"


async def test_connection_lost_mid_query() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, close_on_method={"system.info"}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            with pytest.raises(TrueNASConnectionClosedError) as exc_info:
                await client.call("system.info")
            assert exc_info.value.phase == "disconnect"
        assert not client.connected


async def test_connection_lost_mid_login() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, close_before_login_response=True
    ) as server:
        client = make_client(server)
        with pytest.raises(TrueNASConnectionClosedError) as exc_info:
            await client.connect()
        assert exc_info.value.phase == "login"


def _record_client_sockets(monkeypatch) -> list[ClientConnection]:
    """Record every client websocket ``connect()`` opens."""
    opened: list[ClientConnection] = []
    real_open = TrueNASClient._open_websocket

    async def recording_open(self, *, quiet: bool = False) -> ClientConnection:
        ws = await real_open(self, quiet=quiet)
        opened.append(ws)
        return ws

    monkeypatch.setattr(TrueNASClient, "_open_websocket", recording_open)
    return opened


async def test_connect_cancelled_mid_login_closes_the_socket(monkeypatch) -> None:
    opened = _record_client_sockets(monkeypatch)
    async with FakeTrueNASServer(valid_api_key=API_KEY, hang_login=True) as server:
        client = make_client(server)
        connect_task = asyncio.ensure_future(client.connect())
        async with asyncio.timeout(5):
            await server.request_seen["auth.login_with_api_key"].wait()

        connect_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            async with asyncio.timeout(5):
                await connect_task
        async with asyncio.timeout(5):
            await opened[0].wait_closed()
        assert not client.connected
        assert not client._lock.locked()

        server.hang_login = False
        async with client:
            await client.connect()
            assert client.connected


async def test_connect_cancelled_while_closing_after_failed_login(
    monkeypatch,
) -> None:
    opened = _record_client_sockets(monkeypatch)
    close_entered = asyncio.Event()

    async def hanging_close(self, *args, **kwargs) -> None:
        close_entered.set()
        await asyncio.Event().wait()

    # Only client connections: the server side keeps its real close().
    monkeypatch.setattr(ClientConnection, "close", hanging_close)
    async with FakeTrueNASServer(valid_api_key="another-key") as server:
        client = make_client(server)
        connect_task = asyncio.ensure_future(client.connect())
        async with asyncio.timeout(5):
            await close_entered.wait()

        connect_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            async with asyncio.timeout(5):
                await connect_task
        async with asyncio.timeout(5):
            await opened[0].wait_closed()
        assert not client.connected


async def test_reconnect_after_disconnect() -> None:
    server = FakeTrueNASServer(valid_api_key=API_KEY, close_on_method={"system.info"})
    async with server:
        client = make_client(server)
        await client.connect()
        with pytest.raises(TrueNASConnectionClosedError):
            await client.call("system.info")
        assert not client.connected

        await client.connect()
        assert client.connected
        await client.close()


async def test_malformed_response_raises() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"system.info": NO_RESULT}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            with pytest.raises(TrueNASMalformedResponseError):
                await client.call("system.info")


async def test_call_error_from_server() -> None:
    error = {
        "code": -32000,
        "message": "Call error",
        "data": {"error": 22, "errname": "EINVAL", "reason": "Invalid dataset name"},
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"pool.dataset.query": {"error": error}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            with pytest.raises(TrueNASCallError) as exc_info:
                await client.call("pool.dataset.query")
            assert exc_info.value.reason == "Invalid dataset name"


async def test_call_not_connected_raises() -> None:
    client = TrueNASClient("127.0.0.1", API_KEY, use_tls=False, port=1)
    with pytest.raises(TrueNASConnectionError):
        await client.call("system.info")


async def test_call_params_normalization_dict_and_scalar() -> None:
    seen_params = []

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "pool.scrub.scrub": lambda params: seen_params.append(params) or True
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            await client.call("pool.scrub.scrub", {"name": "tank", "action": "START"})

    assert seen_params == [[{"name": "tank", "action": "START"}]]


async def test_job_polling_waits_for_terminal_state(monkeypatch) -> None:
    async def fake_sleep(_delay):
        return

    monkeypatch.setattr("aiotruenas.client.asyncio.sleep", fake_sleep)

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"pool.scrub.scrub": 42},
        job_states={
            42: [
                {"id": 42, "state": "RUNNING"},
                {"id": 42, "state": "SUCCESS", "result": "scrub started"},
            ]
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            result = await client.call("pool.scrub.scrub", ["tank", "START"], job=True)

    assert result == "scrub started"


async def test_job_polling_raises_on_failed_job(monkeypatch) -> None:
    async def fake_sleep(_delay):
        return

    monkeypatch.setattr("aiotruenas.client.asyncio.sleep", fake_sleep)

    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"replication.run": 7},
        job_states={7: [{"id": 7, "state": "FAILED", "error": "replication failed"}]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            with pytest.raises(TrueNASCallError, match="replication failed"):
                await client.call("replication.run", [1], job=True)


# --- Table-driven round-trip coverage for the RPC method catalog ----------

_QUERY_METHODS: dict[str, tuple[list | dict | None, object]] = {
    "system.info": (None, {"version": "TrueNAS-25.04.0"}),
    "interface.query": (None, [{"name": "eth0"}]),
    "update.status": (None, {"status": "AVAILABLE"}),
    "service.query": (None, [{"service": "cifs", "state": "RUNNING"}]),
    "pool.query": (None, [{"name": "tank"}]),
    "boot.get_state": (None, {"name": "boot-pool"}),
    "pool.dataset.query": (None, [{"name": "tank/data"}]),
    "disk.query": (None, [{"name": "sda"}]),
    "vm.query": (None, [{"name": "vm1"}]),
    "virt.instance.query": (None, [{"name": "ct1"}]),
    "directoryservices.config": (None, {"enable": False}),
    "directoryservices.status": (None, {"type": None, "status": "DISABLED"}),
    "alert.list": (None, [{"uuid": "abc"}]),
    "certificate.query": (None, [{"name": "cert1"}]),
    "smb.status": (None, {"sessions": []}),
    "cloudsync.query": (None, [{"id": 1}]),
    "replication.query": (None, [{"id": 1}]),
    "rsynctask.query": (None, [{"id": 1}]),
    "pool.snapshottask.query": (None, [{"id": 1}]),
    "pool.scrub.query": (None, [{"id": 1}]),
    "app.query": (None, [{"name": "app1"}]),
    "cronjob.query": (None, [{"id": 1}]),
    "core.get_jobs": ([[["id", "=", 1]]], [{"id": 1, "state": "SUCCESS"}]),
    "pool.scrub.scrub": (["tank", "START"], True),
    "alert.dismiss": (["abc"], None),
    "pool.dataset.unlock": (["tank/data", {"datasets": []}], {"unlocked": []}),
    "cronjob.run": ([1], None),
    "service.start": (["cifs"], True),
    "service.stop": (["cifs"], True),
    "service.restart": (["cifs"], True),
    "vm.start": ([1], None),
    "vm.stop": ([1], None),
    "app.start": (["app1"], None),
    "app.stop": (["app1"], None),
    "system.reboot": (None, None),
    "system.shutdown": (None, None),
}


@pytest.mark.parametrize(("method", "params_and_result"), list(_QUERY_METHODS.items()))
async def test_rpc_method_round_trip(method, params_and_result) -> None:
    params, expected = params_and_result
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={method: expected}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            result = await client.call(method, params)
            assert client.connected
    assert result == expected


async def test_async_context_manager() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"system.info": {"version": "TrueNAS-25.04.0"}}
    ) as server:
        async with make_client(server) as client:
            assert client.connected
            result = await client.call("system.info")
            assert result == {"version": "TrueNAS-25.04.0"}
        assert not client.connected


async def test_unknown_method_raises_call_error() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            with pytest.raises(TrueNASCallError):
                await client.call("does.not.exist")


# --- Regression tests for review findings ----------------------------------


async def test_falsy_empty_error_is_treated_as_success() -> None:
    """An empty ``"error": {}`` envelope field must not be treated as a real error."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={
            "system.info": RawEnvelope(
                {"error": {}, "result": {"version": "should-not-raise"}}
            )
        },
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            result = await client.call("system.info")
    assert result == {"version": "should-not-raise"}


async def test_explicit_small_call_timeout_is_not_replaced_by_default() -> None:
    """A falsy explicit ``timeout=`` (here: 0) must be honored, not `or`-ed away.

    Regression test: ``timeout or self._query_timeout`` would silently fall
    back to the (here: much larger) default for any falsy explicit value.
    Bounded by an outer 2s deadline so a regression fails fast instead of
    hanging for the full 30s default.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, drop_response_for={"system.info"}
    ) as server:
        async with make_client(server, query_timeout=30.0) as client:
            await client.connect()
            async with asyncio.timeout(2.0):
                with pytest.raises(TrueNASCallTimeoutError):
                    await client.call("system.info", timeout=0)


async def test_concurrent_connect_calls_do_not_race() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await asyncio.gather(client.connect(), client.connect())
            assert client.connected


async def test_close_while_call_in_flight_does_not_raise_attribute_error() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, drop_response_for={"system.info"}
    ) as server:
        async with make_client(server, query_timeout=0.2) as client:
            await client.connect()

            call_task = asyncio.ensure_future(client.call("system.info"))
            close_task = asyncio.ensure_future(client.close())

            with pytest.raises(
                TrueNASConnectionClosedError, match="closed by the client"
            ) as exc_info:
                await call_task
            assert exc_info.value.phase == "disconnect"
            await close_task
            assert not client.connected


async def _inert_read_loop(_ws: ClientConnection) -> None:
    """Stand-in reader that never ends and never tears anything down."""
    await asyncio.Event().wait()


async def test_close_cancelled_by_caller_propagates_and_tears_down(
    monkeypatch,
) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server)
        # Only close() itself can tear down: this reader neither ends on the
        # socket close nor runs any cleanup.
        monkeypatch.setattr(client, "_read_loop", _inert_read_loop)
        async with client:
            await client.connect()
            reader = client._reader_task
            call_task = asyncio.ensure_future(client.call("system.info"))
            await server.request_seen["system.info"].wait()
            real_ws_close = client._ws.close
            ws_closed = asyncio.Event()

            async def recording_close() -> None:
                await real_ws_close()
                ws_closed.set()

            monkeypatch.setattr(client._ws, "close", recording_close)
            close_task = asyncio.ensure_future(client.close())
            await ws_closed.wait()

            close_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await close_task
            # The cancel reached close() while it awaited the reader.
            assert reader.cancelled()
            async with asyncio.timeout(5):
                with pytest.raises(TrueNASConnectionClosedError):
                    await call_task
            assert client._pending_calls == {}
            assert not client.connected


async def test_close_tolerates_an_already_cancelled_reader(monkeypatch) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server)
        monkeypatch.setattr(client, "_read_loop", _inert_read_loop)
        async with client:
            await client.connect()
            client._reader_task.cancel()

            await client.close()
            assert not client.connected


async def test_close_cancelled_before_the_lock_leaves_the_connection_intact() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"system.info": {"hostname": "nas"}}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            ws = client._ws
            async with client._lock:
                close_task = asyncio.ensure_future(client.close())
                await asyncio.sleep(0)
                # close() is queued on the lock, not finished or unstarted.
                assert not close_task.done()
                assert len(client._lock._waiters or ()) == 1
                close_task.cancel()
                # Bounded: a close() that tears down here would wait for the
                # lock this test holds.
                with pytest.raises(asyncio.CancelledError):
                    async with asyncio.timeout(5):
                        await close_task

            assert client._ws is ws
            assert ws.state is State.OPEN
            assert await client.call("system.info") == {"hostname": "nas"}


async def test_close_cancelled_during_the_handshake_aborts_the_socket(
    monkeypatch,
) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            ws = client._ws
            reader = client._reader_task
            close_entered = asyncio.Event()

            async def hanging_close() -> None:
                close_entered.set()
                await asyncio.Event().wait()

            monkeypatch.setattr(ws, "close", hanging_close)
            close_task = asyncio.ensure_future(client.close())
            await close_entered.wait()

            close_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                async with asyncio.timeout(5):
                    await close_task
            assert ws.transport.is_closing()
            async with asyncio.timeout(5):
                await asyncio.wait([reader])
            assert not client.connected


async def test_close_cancelled_during_the_handshake_fails_pending_calls(
    monkeypatch,
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, drop_response_for={"system.info"}
    ) as server:
        client = make_client(server)
        # Only close() itself can resolve the call: this reader never tears down.
        monkeypatch.setattr(client, "_read_loop", _inert_read_loop)
        async with client:
            await client.connect()
            reader = client._reader_task
            call_task = asyncio.ensure_future(client.call("system.info"))
            await server.request_seen["system.info"].wait()
            close_entered = asyncio.Event()
            release = asyncio.Event()

            async def hanging_close() -> None:
                close_entered.set()
                # Released at the end, so a failing run cannot hang the
                # context manager's own close().
                await release.wait()

            monkeypatch.setattr(client._ws, "close", hanging_close)
            close_task = asyncio.ensure_future(client.close())
            await close_entered.wait()
            try:
                # Detached before the handshake: the call has already failed
                # and the client is disconnected while ws.close() still hangs.
                with pytest.raises(TrueNASConnectionClosedError, match="by the client"):
                    async with asyncio.timeout(5):
                        await call_task
                assert client._pending_calls == {}
                assert not client.connected

                close_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    async with asyncio.timeout(5):
                        await close_task
            finally:
                release.set()
            assert reader.cancelled()
            assert not client.connected


def _gate_ws_close(monkeypatch, ws: ClientConnection) -> tuple[asyncio.Event, ...]:
    """Hold ``ws.close()`` until the returned gate is set."""
    entered = asyncio.Event()
    gate = asyncio.Event()
    real_close = ws.close

    async def gated_close() -> None:
        entered.set()
        await gate.wait()
        await real_close()

    monkeypatch.setattr(ws, "close", gated_close)
    return entered, gate


async def test_connect_during_close_opens_a_fresh_connection(monkeypatch) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"system.info": {"hostname": "nas"}}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            _, sub_queue = await client.subscribe("app.stats")
            old_ws = client._ws
            old_reader = client._reader_task
            entered, gate = _gate_ws_close(monkeypatch, old_ws)
            close_task = asyncio.ensure_future(client.close())
            try:
                async with asyncio.timeout(5):
                    await entered.wait()
                # close() holds the lock in its handshake and has already
                # detached the connection; connect() queues behind it.
                assert not client.connected
                assert sub_queue.get_nowait() is client._QUEUE_TERMINATOR
                connect_task = asyncio.ensure_future(client.connect())
                await asyncio.sleep(0)
                assert not connect_task.done()
                assert len(client._lock._waiters or ()) == 1
            finally:
                gate.set()

            async with asyncio.timeout(5):
                await connect_task
                await close_task
            # The old reader has torn down (close() awaited it) without
            # touching the new connection.
            assert old_reader.done()
            assert client.connected
            assert client._ws is not old_ws
            assert client._ws.state is State.OPEN
            assert await client.call("system.info") == {"hostname": "nas"}


async def test_connect_after_a_call_timeout_opens_a_fresh_connection(
    monkeypatch,
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        drop_response_for={"system.info"},
        responses={"system.version": "25.04"},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            _, sub_queue = await client.subscribe("app.stats")
            old_ws = client._ws
            old_reader = client._reader_task
            other_call = asyncio.ensure_future(client.call("system.info"))
            entered, gate = _gate_ws_close(monkeypatch, old_ws)
            call_task = asyncio.ensure_future(client.call("system.info", timeout=0.2))
            try:
                # The timed-out call closes its connection under the lock and
                # takes the other call and the subscription down with it.
                async with asyncio.timeout(5):
                    await entered.wait()
                # Both requests reached the server; only the response wait
                # has a timeout.
                assert server.request_seen["system.info"].is_set()
                assert not client.connected
                with pytest.raises(
                    TrueNASConnectionClosedError, match="timed out"
                ) as exc_info:
                    async with asyncio.timeout(5):
                        await other_call
                assert exc_info.value.phase == "disconnect"
                assert sub_queue.get_nowait() is client._QUEUE_TERMINATOR
                connect_task = asyncio.ensure_future(client.connect())
                await asyncio.sleep(0)
                assert not connect_task.done()
                assert len(client._lock._waiters or ()) == 1
            finally:
                gate.set()

            with pytest.raises(TrueNASCallTimeoutError):
                async with asyncio.timeout(5):
                    await call_task
            async with asyncio.timeout(5):
                await connect_task
                await asyncio.wait([old_reader])
            # The old reader has ended without touching the new connection.
            assert client.connected
            assert client._ws is not old_ws
            assert client._ws.state is State.OPEN
            assert await client.call("system.version") == "25.04"


async def test_call_cancelled_while_closing_after_timeout_releases_the_socket(
    monkeypatch,
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, drop_response_for={"system.info"}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            ws = client._ws
            reader = client._reader_task
            close_entered = asyncio.Event()
            release = asyncio.Event()

            async def hanging_close() -> None:
                close_entered.set()
                await release.wait()

            monkeypatch.setattr(ws, "close", hanging_close)
            call_task = asyncio.ensure_future(client.call("system.info", timeout=0.2))
            try:
                async with asyncio.timeout(5):
                    await close_entered.wait()
                # The request reached the server; only the response wait has
                # a timeout.
                assert server.request_seen["system.info"].is_set()
                call_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    async with asyncio.timeout(5):
                        await call_task
                # Nobody tracks the detached socket: the cancelled close must
                # still drop it and stop its reader.
                assert ws.transport.is_closing()
                async with asyncio.timeout(5):
                    await asyncio.wait([reader])
            finally:
                release.set()
            assert not client.connected


async def test_call_cancelled_while_waiting_to_close_after_timeout_detaches(
    monkeypatch,
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        drop_response_for={"system.info", "system.version"},
        responses={"system.hostname": "nas"},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            _, sub_queue = await client.subscribe("app.stats")
            ws = client._ws
            reader = client._reader_task
            close_reached = asyncio.Event()
            real_close = client._close_failed_call_connection

            async def signalling_close(*args) -> None:
                close_reached.set()
                await real_close(*args)

            monkeypatch.setattr(
                client, "_close_failed_call_connection", signalling_close
            )
            other_call = asyncio.ensure_future(client.call("system.version"))
            # Long enough for the lock to be taken first, even on a slow runner.
            call_task = asyncio.ensure_future(client.call("system.info", timeout=1.0))
            async with asyncio.timeout(5):
                await server.request_seen["system.version"].wait()
                await server.request_seen["system.info"].wait()
                # Another operation holds the lock when the call times out.
                await client._lock.acquire()
            try:
                async with asyncio.timeout(5):
                    await close_reached.wait()
                assert len(client._lock._waiters or ()) == 1
                call_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    async with asyncio.timeout(5):
                        await call_task
                # The cancel must not leave the timed-out connection current.
                assert not client.connected
                with pytest.raises(
                    TrueNASConnectionClosedError, match="timed out"
                ) as exc_info:
                    async with asyncio.timeout(5):
                        await other_call
                assert exc_info.value.phase == "disconnect"
                assert sub_queue.get_nowait() is client._QUEUE_TERMINATOR
                assert ws.transport.is_closing()
                assert reader.cancelling()
            finally:
                client._lock.release()

            # The stopped reader's teardown needed the lock; it leaves the
            # detached state alone, and a fresh connection works.
            async with asyncio.timeout(5):
                await asyncio.wait([reader])
                await client.connect()
            assert client._ws is not ws
            assert await client.call("system.hostname") == "nas"


async def test_send_failure_detaches_the_connection(monkeypatch) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, drop_response_for={"system.info"}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            _, sub_queue = await client.subscribe("app.stats")
            pending_call = asyncio.ensure_future(client.call("system.info"))
            await server.request_seen["system.info"].wait()
            old_ws = client._ws

            async def failing_send(_message: str) -> None:
                raise OSError("send broke")

            monkeypatch.setattr(old_ws, "send", failing_send)
            with pytest.raises(TrueNASConnectionClosedError, match="send broke") as exc:
                await client.call("system.version")
            assert exc.value.phase == "call"

            assert not client.connected
            with pytest.raises(
                TrueNASConnectionClosedError, match="send broke"
            ) as exc_info:
                async with asyncio.timeout(5):
                    await pending_call
            assert exc_info.value.phase == "disconnect"
            assert sub_queue.get_nowait() is client._QUEUE_TERMINATOR
            assert client._pending_calls == {}
            await client.connect()
            assert client._ws is not old_ws


async def test_failed_call_closes_only_its_own_connection() -> None:
    # call()'s timeout and error paths re-take the lock before closing; by
    # then a reconnect may have replaced the connection the call ran on.
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"system.version": "25.04"}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            old_ws = client._ws
            await client.close()
            await client.connect()
            new_ws = client._ws

            async with client._lock:
                await client._close_websocket_locked(old_ws, "old call failed")
            assert new_ws.state is State.OPEN
            assert await client.call("system.version") == "25.04"

            # Cancelled while waiting for the lock, the close detaches without
            # it, which must equally leave the newer connection alone.
            async with client._lock:
                close_task = asyncio.ensure_future(
                    client._close_failed_call_connection(old_ws, "old call failed")
                )
                await asyncio.sleep(0)
                assert len(client._lock._waiters or ()) == 1
                close_task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    async with asyncio.timeout(5):
                        await close_task
                assert client._ws is new_ws
            assert new_ws.state is State.OPEN
            assert await client.call("system.version") == "25.04"


async def test_old_connection_cannot_feed_new_subscriptions() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            old_ws = client._ws
            await client.close()
            await client.connect()
            sub_id, queue = await client.subscribe("app.stats")
            messages = [
                {"jsonrpc": "2.0", "id": sub_id, "params": {}},
                {
                    "jsonrpc": "2.0",
                    "method": "collection_update",
                    "collection": "app.stats",
                    "params": {"collection": "app.stats"},
                },
            ]

            # Control: from the current connection, both messages arrive.
            for message in messages:
                await client._route_message(client._ws, message)
            assert queue.qsize() == 2

            # Late messages the old connection's reader still routes.
            for message in messages:
                await client._route_message(old_ws, message)
            assert queue.qsize() == 2


async def test_subscribe_raises_if_the_connection_is_replaced_meanwhile(
    monkeypatch,
) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            real_call = client._call_on_connection

            async def call_then_reconnect(method, params, **kwargs):
                result = await real_call(method, params, **kwargs)
                # A reconnect, not just a close: the client is connected
                # again, but not on the connection the subscription ran on.
                await client.close()
                await client.connect()
                return result

            monkeypatch.setattr(client, "_call_on_connection", call_then_reconnect)
            with pytest.raises(
                TrueNASConnectionClosedError, match="subscribing"
            ) as exc_info:
                await client.subscribe("app.stats")
            assert exc_info.value.phase == "call"
            assert client.connected
            assert client._subscriptions == {}
            assert client._subscription_events == {}


def _is_subscribe_reply(candidate: dict) -> bool:
    return str(candidate.get("result", "")).startswith("sub-")


async def test_subscribe_queues_a_notification_sent_right_after_the_reply(
    monkeypatch,
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, notify_after_subscribe={"app.stats"}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            real_route = client._route_message

            async def route_reply_and_notification_together(ws, candidate):
                if not _is_subscribe_reply(candidate):
                    await real_route(ws, candidate)
                    return
                # Both frames already received: the reader routes them back to
                # back, before subscribe() can resume with the reply.
                notification = client._parse_message(await ws.recv())
                await real_route(ws, candidate)
                await real_route(ws, notification)

            monkeypatch.setattr(
                client, "_route_message", route_reply_and_notification_together
            )
            async with asyncio.timeout(5):
                sub_id, queue = await client.subscribe("app.stats")
            assert await client.is_subscribed(sub_id)
            assert queue.qsize() == 1
            assert queue.get_nowait().get("fields") == [{"initial": True}]


async def test_subscribe_cancelled_after_the_reply_untracks_the_subscription(
    monkeypatch,
) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            real_route = client._route_message
            subscribe_task: asyncio.Future | None = None

            async def route_then_cancel_subscribe(ws, candidate):
                await real_route(ws, candidate)
                if _is_subscribe_reply(candidate):
                    # Before subscribe() resumes with the routed reply.
                    subscribe_task.cancel()

            monkeypatch.setattr(client, "_route_message", route_then_cancel_subscribe)
            subscribe_task = asyncio.ensure_future(client.subscribe("app.stats"))
            with pytest.raises(asyncio.CancelledError):
                async with asyncio.timeout(5):
                    await subscribe_task
            assert client._subscriptions == {}
            assert client._subscription_events == {}
            assert client._reply_hooks == {}
            assert client.connected


async def test_cancelled_call_drops_its_reply_hook() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        drop_response_for={"system.info"},
        responses={"system.version": "25.04"},
    ) as server:
        async with make_client(server, query_timeout=30.0) as client:
            await client.connect()
            replies: list[dict] = []
            call_task = asyncio.ensure_future(
                client._call_on_connection("system.info", None, on_reply=replies.append)
            )
            await asyncio.wait_for(server.request_seen["system.info"].wait(), 2)
            # Taking the lock proves send() returned: the call awaits its reply.
            async with asyncio.timeout(2), client._lock:
                pass
            assert len(client._reply_hooks) == 1
            call_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await call_task
            assert client._reply_hooks == {}
            assert await client.call("system.version") == "25.04"
            assert not replies


async def test_old_connection_cannot_complete_new_calls() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            old_ws = client._ws
            await client.close()
            await client.connect()
            future = asyncio.get_running_loop().create_future()
            client._pending_calls[999] = future

            # A late reply the old connection's reader still routes.
            await client._route_message(
                old_ws, {"jsonrpc": "2.0", "id": 999, "result": "stale"}
            )
            assert not future.done()
            assert client._pending_calls[999] is future

            # Control: the current connection completes the call.
            await client._route_message(
                client._ws, {"jsonrpc": "2.0", "id": 999, "result": "fresh"}
            )
            assert future.result()["result"] == "fresh"


async def test_subscribe_behind_a_reconnect_registers_on_the_new_connection(
    monkeypatch,
) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            old_ws = client._ws
            entered, gate = _gate_ws_close(monkeypatch, old_ws)
            close_task = asyncio.ensure_future(client.close())
            try:
                async with asyncio.timeout(5):
                    await entered.wait()
                # close() holds the lock. connect() queues first, then
                # subscribe(): its core.subscribe runs on the new connection.
                connect_task = asyncio.ensure_future(client.connect())
                await asyncio.sleep(0)
                subscribe_task = asyncio.ensure_future(client.subscribe("app.stats"))
                await asyncio.sleep(0)
                assert len(client._lock._waiters or ()) == 2
            finally:
                gate.set()

            async with asyncio.timeout(5):
                await close_task
                await connect_task
                sub_id, queue = await subscribe_task
            assert client._ws is not old_ws
            assert await client.is_subscribed(sub_id)
            await server.send_subscription_event(
                sub_id, {"fields": [{"app_name": "app-1"}]}
            )
            async with asyncio.timeout(5):
                event = await queue.get()
            assert event is not client._QUEUE_TERMINATOR


async def test_unsubscribe_of_an_ended_subscription_sends_nothing() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            old_id, _ = await client.subscribe("app.stats")
            await client.close()
            await client.connect()
            new_id, new_queue = await client.subscribe("app.stats")

            await client.unsubscribe(old_id)

            assert not server.request_seen["core.unsubscribe"].is_set()
            assert await client.is_subscribed(new_id)
            assert new_queue.empty()

            # Without a connection, nothing is tracked and nothing is sent.
            await client.close()
            await client.unsubscribe(new_id)
            assert not server.request_seen["core.unsubscribe"].is_set()


async def test_unsubscribe_does_not_touch_a_newer_connection(monkeypatch) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, old_queue = await client.subscribe("app.stats")
            real_call = client._call_on_connection
            new_queue: asyncio.Queue = asyncio.Queue()

            async def reconnect_then_call(method, params, **kwargs):
                await client.close()
                await client.connect()
                # The server hands out the same id on the new connection.
                async with client._lock:
                    client._subscriptions[sub_id] = new_queue
                    client._subscription_events[sub_id] = "app.stats"
                return await real_call(method, params, **kwargs)

            monkeypatch.setattr(client, "_call_on_connection", reconnect_then_call)
            with pytest.raises(
                TrueNASConnectionClosedError, match="core.unsubscribe"
            ) as exc_info:
                await client.unsubscribe(sub_id)
            assert exc_info.value.phase == "call"
            assert not server.request_seen["core.unsubscribe"].is_set()
            # The old subscription ended with its connection; the new one
            # with the same id stays.
            assert old_queue.get_nowait() is client._QUEUE_TERMINATOR
            assert client._subscriptions == {sub_id: new_queue}
            assert new_queue.empty()


async def test_unsubscribe_answered_before_a_reconnect_keeps_the_new_subscription(
    monkeypatch,
) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, old_queue = await client.subscribe("app.stats")
            real_call = client._call_on_connection
            new_queue: asyncio.Queue = asyncio.Queue()

            async def call_then_reconnect(method, params, **kwargs):
                result = await real_call(method, params, **kwargs)
                await client.close()
                await client.connect()
                # The server hands out the same id on the new connection.
                async with client._lock:
                    client._subscriptions[sub_id] = new_queue
                    client._subscription_events[sub_id] = "app.stats"
                return result

            monkeypatch.setattr(client, "_call_on_connection", call_then_reconnect)
            await client.unsubscribe(sub_id)
            assert server.request_seen["core.unsubscribe"].is_set()
            assert old_queue.get_nowait() is client._QUEUE_TERMINATOR
            assert client._subscriptions == {sub_id: new_queue}
            assert new_queue.empty()


async def test_unsubscribe_rejected_by_the_server_can_be_retried(monkeypatch) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, queue = await client.subscribe("app.stats")
            real_handler = server._handle_unsubscribe

            async def reject(ws, rpc_id, params):
                await ws.send(
                    json.dumps(
                        {
                            "jsonrpc": "2.0",
                            "id": rpc_id,
                            "error": {"code": -32000, "message": "busy"},
                        }
                    )
                )

            monkeypatch.setattr(server, "_handle_unsubscribe", reject)
            with pytest.raises(TrueNASCallError, match="busy"):
                await client.unsubscribe(sub_id)
            # Still tracked and not ended: the server kept the subscription.
            assert await client.is_subscribed(sub_id)
            assert queue.empty()

            monkeypatch.setattr(server, "_handle_unsubscribe", real_handler)
            await client.unsubscribe(sub_id)
            assert not await client.is_subscribed(sub_id)
            assert queue.get_nowait() is client._QUEUE_TERMINATOR


async def test_unsubscribe_timeout_ends_the_subscription(monkeypatch) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server, query_timeout=0.2) as client:
            await client.connect()
            sub_id, queue = await client.subscribe("app.stats")

            async def never_answer(ws, rpc_id, params):
                return None

            monkeypatch.setattr(server, "_handle_unsubscribe", never_answer)
            with pytest.raises(TrueNASCallTimeoutError):
                await client.unsubscribe(sub_id)
            assert server.request_seen["core.unsubscribe"].is_set()
            # The timeout closed the connection, which ended the subscription.
            assert not client.connected
            assert not await client.is_subscribed(sub_id)
            assert queue.get_nowait() is client._QUEUE_TERMINATOR


async def test_unsubscribe_cancelled_after_sending_ends_the_subscription(
    monkeypatch,
) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server, query_timeout=30) as client:
            await client.connect()
            sub_id, queue = await client.subscribe("app.stats")

            async def drop_then_never_answer(ws, rpc_id, params):
                server._subscriptions.pop(params[0], None)

            monkeypatch.setattr(server, "_handle_unsubscribe", drop_then_never_answer)
            task = asyncio.ensure_future(client.unsubscribe(sub_id))
            async with asyncio.timeout(5):
                await server.request_seen["core.unsubscribe"].wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                async with asyncio.timeout(5):
                    await task
            # The server may have dropped it: the subscription ends locally,
            # and the connection stays up.
            assert client.connected
            assert not await client.is_subscribed(sub_id)
            assert queue.get_nowait() is client._QUEUE_TERMINATOR


async def test_call_bound_to_a_closed_connection_raises_closed_error() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            old_ws = client._ws
            await client.close()

            # Bound to the closed connection: closed, not "not connected".
            with pytest.raises(
                TrueNASConnectionClosedError,
                match="connection closed before 'system.info' was sent",
            ) as exc_info:
                await client._call_on_connection(
                    "system.info", None, expected_ws=old_ws
                )
            assert exc_info.value.phase == "call"

            # Control: an unbound call reports the missing connection.
            with pytest.raises(TrueNASConnectionError, match="not connected"):
                await client._call_on_connection("system.info", None)


async def test_close_in_cancel_cleanup_tolerates_a_cancelled_reader(
    monkeypatch,
) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server)
        monkeypatch.setattr(client, "_read_loop", _inert_read_loop)
        async with client:
            await client.connect()
            reader = client._reader_task
            waiting = asyncio.Event()

            async def cleanup_after_cancel() -> int:
                with contextlib.suppress(asyncio.CancelledError):
                    waiting.set()
                    await asyncio.Event().wait()
                # Caught but not uncancelled: the count stays at 1. The reader
                # is cancelled on its own, so close() sees its CancelledError.
                # The re-raise side is pinned by
                # test_close_cancelled_by_caller_propagates_and_tears_down.
                reader.cancel()
                await client.close()
                return asyncio.current_task().cancelling()

            cleanup = asyncio.ensure_future(cleanup_after_cancel())
            await waiting.wait()
            cleanup.cancel()

            async with asyncio.timeout(5):
                assert await cleanup == 1
            assert reader.cancelled()
            assert not client.connected


async def test_job_polling_rejects_bool_job_id() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"service.start": True}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            with pytest.raises(TrueNASMalformedResponseError):
                await client.call("service.start", ["cifs"], job=True)


async def test_job_polling_gives_up_on_job_that_never_appears(monkeypatch) -> None:
    async def fake_sleep(_delay):
        return

    monkeypatch.setattr("aiotruenas.client.asyncio.sleep", fake_sleep)

    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"pool.scrub.scrub": 999}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            with pytest.raises(TrueNASMalformedResponseError):
                await client.call("pool.scrub.scrub", ["tank", "START"], job=True)


async def test_subscribe_returns_subscription_id_and_queue() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, queue = await client.subscribe("app.stats")
            assert isinstance(sub_id, str)
            assert sub_id.startswith("sub-app.stats-")
            assert isinstance(queue, asyncio.Queue)


async def test_subscribe_raises_on_non_string_subscription_id(monkeypatch) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()

            async def fake_call(method, params, **kwargs):
                return {"result": 123}, client._ws

            monkeypatch.setattr(client, "_call_on_connection", fake_call)
            with pytest.raises(TrueNASMalformedResponseError) as excinfo:
                await client.subscribe("app.stats")
            assert "core.subscribe" in str(excinfo.value)


async def test_subscribe_delivers_notifications() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, queue = await client.subscribe("app.stats")
            await server.send_subscription_event(
                sub_id, {"fields": [{"app_name": "test-app", "stats": {}}]}
            )
            payload = await asyncio.wait_for(queue.get(), timeout=2.0)
            assert payload.get("collection") == "app.stats"
            assert payload.get("fields") == [{"app_name": "test-app", "stats": {}}]


async def test_subscribe_routes_only_matching_subscription() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_a, queue_a = await client.subscribe("app.stats")
            sub_b, queue_b = await client.subscribe("pool.query")

            await server.send_subscription_event(
                sub_a, {"fields": [{"app_name": "app-1"}]}
            )
            payload_a = await asyncio.wait_for(queue_a.get(), timeout=2.0)
            assert payload_a.get("collection") == "app.stats"

            await server.send_subscription_event(
                sub_b, {"fields": [{"pool": "pool-1"}]}
            )
            payload_b = await asyncio.wait_for(queue_b.get(), timeout=2.0)
            assert payload_b.get("collection") == "pool.query"


async def test_subscribe_ignores_similar_prefixed_event_names() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, queue = await client.subscribe("app.stats")

            await server.send_subscription_event(
                sub_id,
                {"fields": [{"app_name": "app-1"}]},
                collection_override="app.stats_extra",
            )
            future = queue.get()
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(future, timeout=0.2)


async def test_subscribe_routes_by_collection_prefix() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, queue = await client.subscribe('app.stats:{"interval": 60}')

            await server.send_subscription_event(
                sub_id,
                {"fields": [{"app_name": "app-1"}]},
            )
            payload = await asyncio.wait_for(queue.get(), timeout=2.0)
            assert payload.get("collection") == 'app.stats:{"interval": 60}'


async def test_subscribe_routes_jsonrpc_collection_update_notification() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, queue = await client.subscribe('app.stats:{"interval": 60}')

            await server.send_subscription_event(
                sub_id,
                {"fields": [{"app_name": "app-1"}]},
                jsonrpc_notification=True,
            )
            payload = await asyncio.wait_for(queue.get(), timeout=2.0)
            assert payload.get("method") == "collection_update"
            params = payload.get("params", {})
            assert params.get("collection") == 'app.stats:{"interval": 60}'
            assert params.get("fields") == [{"app_name": "app-1"}]


async def test_subscribe_routes_jsonrpc_notification_by_params_prefix() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, queue = await client.subscribe("app.stats")

            await server.send_subscription_event(
                sub_id,
                {"fields": [{"app_name": "app-1"}]},
                jsonrpc_notification=True,
                collection_override="app.stats:other",
            )
            payload = await asyncio.wait_for(queue.get(), timeout=2.0)
            assert payload.get("method") == "collection_update"
            params = payload.get("params", {})
            assert params.get("collection") == "app.stats:other"


async def test_subscription_collection_update_not_delivered_twice() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, queue = await client.subscribe("app.stats")

            # collection_update with matching top-level ``collection`` and
            # ``params.collection`` should only reach the queue once.
            payload = json.dumps(
                {
                    "jsonrpc": "2.0",
                    "method": "collection_update",
                    "collection": "app.stats",
                    "params": {
                        "msg": "added",
                        "collection": "app.stats",
                        "id": sub_id,
                        "fields": [{"app_name": "app-1"}],
                    },
                }
            )
            await server._connection.send(payload)

            event = await asyncio.wait_for(queue.get(), timeout=2.0)
            assert event.get("params", {}).get("fields") == [{"app_name": "app-1"}]
            future = queue.get()
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(future, timeout=0.2)


async def test_subscribe_ignores_different_parameterized_event() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, queue = await client.subscribe('app.stats:{"interval": 60}')

            await server.send_subscription_event(
                sub_id,
                {"fields": [{"app_name": "app-1"}]},
                collection_override='app.stats:{"interval": 30}',
            )
            future = queue.get()
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(future, timeout=0.2)


async def test_subscribe_removed_on_unsubscribe() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, queue = await client.subscribe("app.stats")
            await client.unsubscribe(sub_id)

            await server.send_subscription_event(
                sub_id, {"fields": [{"app_name": "app-1"}]}
            )
            envelope = await asyncio.wait_for(queue.get(), timeout=0.5)
            assert envelope is TrueNASClient._QUEUE_TERMINATOR
            future = queue.get()
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(future, timeout=0.5)


async def test_unsubscribe_calls_api() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, queue = await client.subscribe("app.stats")
            await client.unsubscribe(sub_id)


async def test_is_subscribed_tracks_active_subscriptions() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            assert not await client.is_subscribed("sub-1")
            sub_id, _ = await client.subscribe("app.stats")
            assert await client.is_subscribed(sub_id)
            await client.unsubscribe(sub_id)
            assert not await client.is_subscribed(sub_id)


async def test_get_subscription_events_reads_from_queue() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, queue = await client.subscribe("app.stats")
            await server.send_subscription_event(
                sub_id,
                {"fields": [{"app_name": "test"}]},
            )
            events = await client.get_subscription_events(sub_id, event_timeout=2.0)
            assert len(events) == 1
            assert events[0].get("fields") == [{"app_name": "test"}]


async def test_get_subscription_events_timeout() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, queue = await client.subscribe("app.stats")
            events = await client.get_subscription_events(sub_id, event_timeout=0.1)
            assert events == []


async def test_get_subscription_events_no_timeout_drains_queue() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            sub_id, queue = await client.subscribe("app.stats")
            queue.put_nowait({"fields": [{"app_name": "first"}]})
            queue.put_nowait({"fields": [{"app_name": "second"}]})
            events = await client.get_subscription_events(sub_id, event_timeout=None)
            assert len(events) == 2
            assert events[0].get("fields") == [{"app_name": "first"}]
            assert events[1].get("fields") == [{"app_name": "second"}]


async def test_get_subscription_events_unknown_subscription() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()
            with pytest.raises(KeyError) as exc_info:
                await client.get_subscription_events("nonexistent")

            # Assert that the error message preserves useful diagnostic detail
            message = str(exc_info.value)
            assert "nonexistent" in message
            assert "subscription" in message


async def test_subscriptions_cleared_on_disconnect() -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            sub_id, queue = await client.subscribe("app.stats")
            assert await client._get_subscription_queue(sub_id) is queue
            assert await client.is_subscribed(sub_id)
        assert not client.connected
        assert await client._get_subscription_queue(sub_id) is None
        assert not await client.is_subscribed(sub_id)


async def test_subscriptions_cleared_after_server_disconnect() -> None:
    """Unhelpful server-side close should leave no stale subscription state."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server)
        await client.connect()
        sub_id, _ = await client.subscribe("app.stats")
        assert client.connected
        assert await client._get_subscription_queue(sub_id) is not None

        await server.close_connection()
        await asyncio.sleep(0.1)

        assert not client.connected
        assert client._ws is None
        assert await client._get_subscription_queue(sub_id) is None
        assert not await client.is_subscribed(sub_id)


async def test_cancel_while_awaiting_response_does_not_leak_pending_future() -> None:
    """A cancelled call must unregister its future even if TrueNAS never replies.

    Otherwise each cancellation (e.g. of a gather() over several calls) leaves
    an entry in ``_pending_calls`` for as long as the connection stays open.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        drop_response_for={"system.info"},
        responses={"system.version": "25.04"},
    ) as server:
        async with make_client(server, query_timeout=30.0) as client:
            await client.connect()
            call_task = asyncio.ensure_future(client.call("system.info"))
            # Cancel only once the request is on the server, i.e. while the
            # call is awaiting its (never coming) response.
            await asyncio.wait_for(server.request_seen["system.info"].wait(), 2)
            # The server can see the request while send() is still draining;
            # the call holds the lock until send() returns, so taking it here
            # proves the call has moved on to awaiting its response.
            async with asyncio.timeout(2), client._lock:
                pass
            assert len(client._pending_calls) == 1
            call_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await call_task
            assert client._pending_calls == {}
            # The connection stays usable for later calls.
            assert await client.call("system.version") == "25.04"
            assert client.connected


def _circular_params() -> dict:
    params: dict = {}
    params["self"] = params
    return params


@pytest.mark.parametrize(
    ("params", "error"),
    [
        pytest.param({"value": object()}, TypeError, id="not-serializable"),
        pytest.param(_circular_params(), ValueError, id="circular"),
    ],
)
async def test_unserializable_params_do_not_leak_pending_future(
    params: dict, error: type[Exception]
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"system.version": "25.04"}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            with pytest.raises(error):
                await client.call("system.info", params)
            assert client._pending_calls == {}
            assert not client._lock.locked()
            assert client.connected
            assert await client.call("system.version") == "25.04"
            # Frames arrive in order, so the failed call never reached the wire.
            assert not server.request_seen["system.info"].is_set()


async def test_unexpected_send_error_does_not_leak_pending_future(monkeypatch) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"system.version": "25.04"}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            real_send = client._ws.send

            async def failing_send(message: str) -> None:
                raise RuntimeError("unexpected send failure")

            monkeypatch.setattr(client._ws, "send", failing_send)
            with pytest.raises(RuntimeError, match="unexpected send failure"):
                await client.call("system.info")
            assert client._pending_calls == {}
            monkeypatch.setattr(client._ws, "send", real_send)
            assert await client.call("system.version") == "25.04"


async def test_cancel_during_send_does_not_leak_pending_future(monkeypatch) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"system.version": "25.04"}
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            real_send = client._ws.send
            send_started = asyncio.Event()

            async def hanging_send(message: str) -> None:
                send_started.set()
                await asyncio.Event().wait()

            monkeypatch.setattr(client._ws, "send", hanging_send)
            call_task = asyncio.ensure_future(client.call("system.info"))
            await asyncio.wait_for(send_started.wait(), 2)
            assert len(client._pending_calls) == 1
            call_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await call_task
            assert client._pending_calls == {}
            assert not client._lock.locked()
            monkeypatch.setattr(client._ws, "send", real_send)
            assert await client.call("system.version") == "25.04"


# --- Private methods (core.set_options) -------------------------------------

_PRIVATE_METHODS_PARAMS = [{"private_methods": True}]
_SET_OPTIONS_RESULT = {
    "legacy_jobs": True,
    "private_methods": True,
    "py_exceptions": False,
}


def _recording_set_options(sent: list[list]) -> Callable[[list], dict]:
    def respond(params: list) -> dict:
        sent.append(params)
        return _SET_OPTIONS_RESULT

    return respond


class _WaitSignalingLock(asyncio.Lock):
    """Sets ``waiting`` when a caller has to wait for the lock."""

    def __init__(self) -> None:
        super().__init__()
        self.waiting = asyncio.Event()

    async def acquire(self) -> bool:
        if self.locked():
            self.waiting.set()
        return await super().acquire()


async def test_enable_private_methods_sends_option_once_per_connection() -> None:
    sent: list[list] = []
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"core.set_options": _recording_set_options(sent)},
    ) as server:
        async with make_client(server) as client:
            await client.enable_private_methods()
            await client.enable_private_methods()

    assert sent == [_PRIVATE_METHODS_PARAMS]


async def test_enable_private_methods_before_connect_sends_after_login() -> None:
    sent: list[list] = []
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"core.set_options": _recording_set_options(sent)},
    ) as server:
        client = make_client(server)
        await client.enable_private_methods()
        assert not sent

        await client.connect()
        try:
            assert sent == [_PRIVATE_METHODS_PARAMS]
            assert server.requests == [
                "auth.login_with_api_key",
                "auth.me",
                "core.set_options",
            ]
            # Already sent by connect(): no second request on this connection.
            await client.enable_private_methods()
            assert sent == [_PRIVATE_METHODS_PARAMS]
        finally:
            await client.close()


async def test_private_methods_option_is_resent_after_reconnect() -> None:
    sent: list[list] = []
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"core.set_options": _recording_set_options(sent)},
        close_on_method={"system.info"},
    ) as server:
        client = make_client(server)
        await client.connect()
        await client.enable_private_methods()
        with pytest.raises(TrueNASConnectionClosedError):
            await client.call("system.info")
        assert not client.connected

        await client.connect()
        try:
            assert client.connected
            assert sent == [_PRIVATE_METHODS_PARAMS, _PRIVATE_METHODS_PARAMS]
        finally:
            await client.close()


async def test_rejected_private_methods_option_is_not_fatal(caplog) -> None:
    """A server that rejects core.set_options (here: unknown method) leaves
    the client usable, logs one warning, and does not fail a reconnect.
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"system.version": "25.10"}
    ) as server:
        client = make_client(server)
        with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
            await client.connect()
            await client.enable_private_methods()
            assert await client.call("system.version") == "25.10"

            await client.close()
            await client.connect()
            try:
                assert client.connected
                assert await client.call("system.version") == "25.10"
            finally:
                await client.close()

    failures = [
        r for r in caplog.records if "could not enable private methods" in r.message
    ]
    assert [r.levelno for r in failures] == [logging.WARNING, logging.DEBUG]


async def test_connect_fails_if_connection_drops_while_sending_option() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, close_on_method={"core.set_options"}
    ) as server:
        client = make_client(server)
        await client.enable_private_methods()
        with pytest.raises(TrueNASConnectionClosedError) as exc_info:
            await client.connect()
        assert exc_info.value.phase == "login"
        assert not client.connected


async def test_enable_private_methods_timeout_raises() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, drop_response_for={"core.set_options"}
    ) as server:
        # Long enough that the phase checks below finish before the
        # reply-wait timeout fires, even on a slow runner.
        client = make_client(server, query_timeout=3.0)
        await client.connect()
        try:
            task = asyncio.create_task(client.enable_private_methods())
            await server.request_seen["core.set_options"].wait()
            # The send returned (lock released) and the call waits for its reply.
            async with client._lock:
                pass
            assert not task.done()
            assert len(client._pending_calls) == 1
            with pytest.raises(TrueNASCallTimeoutError, match="core.set_options"):
                await asyncio.wait_for(task, 10)
            assert not client.connected
        finally:
            await client.close()


async def test_connect_fails_if_private_methods_option_times_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, drop_response_for={"core.set_options"}
    ) as server:
        # Login gets a generous timeout; only the option request after it
        # runs with the short one, so a slow login cannot fail the test.
        client = make_client(server, query_timeout=10.0)
        login = client._login

        async def login_then_shorten(ws):
            await login(ws)
            client._query_timeout = 0.2

        monkeypatch.setattr(client, "_login", login_then_shorten)
        await client.enable_private_methods()
        with pytest.raises(TrueNASCallTimeoutError, match="core.set_options"):
            await client.connect()
        await asyncio.wait_for(server.request_seen["core.set_options"].wait(), 2)
        assert not client.connected


async def test_cancelled_enable_private_methods_is_retried() -> None:
    """A cancel before the reply must not mark the connection as done, or
    the option would never be sent on it.
    """
    sent: list[list] = []
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, drop_response_for={"core.set_options"}
    ) as server:
        async with make_client(server) as client:
            task = asyncio.ensure_future(client.enable_private_methods())
            await asyncio.wait_for(server.request_seen["core.set_options"].wait(), 2)
            # send() returned once the lock is free: the cancel below hits the
            # wait for the reply, not the send.
            async with client._lock:
                pass
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

            server.drop_response_for.clear()
            server.responses["core.set_options"] = _recording_set_options(sent)
            await client.enable_private_methods()
            assert client.connected

    assert sent == [_PRIVATE_METHODS_PARAMS]


async def test_concurrent_enable_private_methods_waits_for_request_in_flight() -> None:
    """A second caller must not return, and go on to call a private method,
    while the option is still unconfirmed, nor send it again once confirmed.
    """
    sent: list[list] = []
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, drop_response_for={"core.set_options"}
    ) as server:
        async with make_client(server) as client:
            lock = client._private_methods_lock = _WaitSignalingLock()
            first = asyncio.ensure_future(client.enable_private_methods())
            await asyncio.wait_for(server.request_seen["core.set_options"].wait(), 2)
            second = asyncio.ensure_future(client.enable_private_methods())
            # The second caller waits for the lock the first one holds.
            await asyncio.wait_for(lock.waiting.wait(), 2)
            assert not second.done()

            server.drop_response_for.clear()
            server.responses["core.set_options"] = _recording_set_options(sent)
            (rpc_id,) = client._pending_calls
            await server.send_reply(rpc_id, _SET_OPTIONS_RESULT)
            await asyncio.wait_for(asyncio.gather(first, second), 2)

    assert sent == []


async def test_concurrent_enable_private_methods_retries_after_cancel() -> None:
    """If the request in flight is cancelled, the waiting caller sends it."""
    sent: list[list] = []
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, drop_response_for={"core.set_options"}
    ) as server:
        async with make_client(server) as client:
            lock = client._private_methods_lock = _WaitSignalingLock()
            first = asyncio.ensure_future(client.enable_private_methods())
            await asyncio.wait_for(server.request_seen["core.set_options"].wait(), 2)
            second = asyncio.ensure_future(client.enable_private_methods())
            # The second caller waits for the lock the first one holds.
            await asyncio.wait_for(lock.waiting.wait(), 2)
            assert not second.done()

            server.drop_response_for.clear()
            server.responses["core.set_options"] = _recording_set_options(sent)
            # The first caller holds client._lock until its send() returns (the
            # second waits on the private-methods lock): the cancel below hits
            # the wait for the reply, not the send.
            async with client._lock:
                pass
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
            await asyncio.wait_for(second, 2)
            assert client.connected

    assert sent == [_PRIVATE_METHODS_PARAMS]


async def test_private_methods_option_without_result_is_not_fatal(caplog) -> None:
    """A core.set_options reply with neither result nor error is logged like a
    rejection, both from enable_private_methods() and from connect().
    """
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"core.set_options": NO_RESULT, "system.version": "25.10"},
    ) as server:
        client = make_client(server)
        with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
            await client.connect()
            await client.enable_private_methods()

            await client.close()
            await client.connect()
            try:
                assert client.connected
                assert await client.call("system.version") == "25.10"
            finally:
                await client.close()

    failures = [
        r for r in caplog.records if "could not enable private methods" in r.message
    ]
    assert [r.levelno for r in failures] == [logging.WARNING, logging.DEBUG]
    assert all("has no result" in r.message for r in failures)
