"""Integration tests for TrueNASClient against the fake WebSocket server."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import socket
import ssl
import sys
import traceback
import warnings
from collections.abc import Callable
from typing import cast

import pytest
import trustme
from fake_server import NO_RESULT, FakeTrueNASServer, RawEnvelope
from websockets.asyncio.client import ClientConnection
from websockets.exceptions import ConnectionClosedError, ConnectionClosedOK
from websockets.frames import Close, CloseCode, Frame, Opcode
from websockets.protocol import State
from websockets.uri import parse_uri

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
from aiotruenas._logtext import LazyRepr
from aiotruenas.client import (
    _FRAME_PADDING_CAP,
    _LOGIN_FRAME_HEAD,
    _LOGIN_FRAME_PLACEHOLDER,
    _check_login_ex_result,
    _close_detail,
    _HideLoginFrames,
    _is_unaddressed_error,
    _secret_frame,
    _url_host,
    _websockets_logger,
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


# websockets logs the frames of the client's connections under this name.
CLIENT_FRAME_LOGGER = "websockets.client.aiotruenas"
# Sizes inside the range ``_secret_frame``'s padding covers (1 to 2048) and
# outside it: 0 or less makes websockets log the whole frame, a huge one outgrows
# the padding.
LOG_SIZES = [-1, 0, 1, 75, 2048, 2049, 50_000]


def _client_frame_log(caplog) -> list[str]:
    """What websockets logged for the client's own connections."""
    return [r.getMessage() for r in caplog.records if r.name == CLIENT_FRAME_LOGGER]


@pytest.mark.parametrize("log_size", LOG_SIZES)
@pytest.mark.parametrize(
    "key", [RARE_KEY_CHARS * 12, RARE_KEY_CHARS], ids=["long", "short"]
)
@pytest.mark.parametrize("username", [OWNER, None], ids=["login_ex", "legacy"])
async def test_login_does_not_leak_the_key_into_debug_logs(
    monkeypatch, caplog, key: str, username: str | None, log_size: int
) -> None:
    """websockets logs each frame's head and tail at DEBUG, and everything of it
    for a log size of 0: no part of the API key may reach the log, on either
    login path, for any key length and any WEBSOCKETS_MAX_LOG_SIZE.
    """
    monkeypatch.setattr(Frame, "MAX_LOG_SIZE", log_size)
    async with FakeTrueNASServer(valid_api_key=key, api_key_owner=OWNER) as server:
        client = TrueNASClient(
            server.host, key, use_tls=False, port=server.port, username=username
        )
        with caplog.at_level(logging.DEBUG):
            await client.connect()
            # The login went through: no connection error, no warning.
            logged_in = [r for r in caplog.records if r.levelno >= logging.WARNING]
            await client.close()

    assert not logged_in
    messages = _client_frame_log(caplog)
    # The login frame was logged (so the check below can fail), hidden.
    assert f"> {_LOGIN_FRAME_PLACEHOLDER}" in messages
    # Not one character of the key (prefix and tail included) was logged.
    assert not _key_chars_in(key, messages)
    # The whole log of the process, but the fake server's side of it, which
    # websockets logs unfiltered: nothing of the key either, at any log size
    # the padding covers.
    if 1 <= log_size <= _FRAME_PADDING_CAP:
        everything = [r.getMessage() for r in caplog.records]
        assert not _key_chars_in(key, everything)


async def test_other_frames_are_still_logged(caplog) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"system.info": {}}
    ) as server:
        client = make_client(server)
        # websockets decides at connect time whether it logs frames at all.
        with caplog.at_level(logging.DEBUG):
            await client.connect()
            try:
                await client.call("system.info")
            finally:
                await client.close()
    sent = [m for m in _client_frame_log(caplog) if m.startswith("> TEXT")]
    assert any('"method": "system.info"' in m for m in sent)
    # Only login frames are replaced (only ``auth.login*`` carries the key).
    assert f"> {_LOGIN_FRAME_PLACEHOLDER}" in _client_frame_log(caplog)
    assert sent.count(f"> {_LOGIN_FRAME_PLACEHOLDER}") == 1


@pytest.mark.parametrize("log_size", [0, 75, 10**9])
async def test_call_with_a_login_method_does_not_leak_the_key(
    monkeypatch, caplog, log_size: int
) -> None:
    """The filter covers every frame of the connection, not only the login in
    ``connect()``.
    """
    monkeypatch.setattr(Frame, "MAX_LOG_SIZE", log_size)
    key = RARE_KEY_CHARS * 12
    async with FakeTrueNASServer(valid_api_key=key, api_key_owner=OWNER) as server:
        client = TrueNASClient(server.host, key, use_tls=False, port=server.port)
        with caplog.at_level(logging.DEBUG):
            await client.connect()
            try:
                caplog.clear()  # only the frames of the call below
                await client.call("auth.login_with_api_key", [key])
            finally:
                await client.close()
    messages = _client_frame_log(caplog)
    assert f"> {_LOGIN_FRAME_PLACEHOLDER}" in messages
    assert not _key_chars_in(key, messages)


def _frame_record(*args: object) -> logging.LogRecord:
    return logging.LogRecord("n", logging.DEBUG, __file__, 1, "> %s", args, None)


def test_hide_login_frames_replaces_only_login_frames() -> None:
    login = Frame(Opcode.TEXT, _secret_frame(1, "auth.login_ex", ["k"]).encode())
    other = Frame(
        Opcode.TEXT,
        b'{"jsonrpc": "2.0", "id": 2, "method": "system.info", "params": []}',
    )
    hidden, shown = _frame_record(login), _frame_record(other)
    assert _HideLoginFrames().filter(hidden)
    assert _HideLoginFrames().filter(shown)
    assert hidden.getMessage() == f"> {_LOGIN_FRAME_PLACEHOLDER}"
    assert shown.getMessage() == f"> {other}"


@pytest.mark.parametrize("wrap", [bytes, bytearray, memoryview])
def test_hide_login_frames_reads_any_bytes_like_frame_data(wrap) -> None:
    data = _secret_frame(1, "auth.login_ex", ["k"]).encode()
    record = _frame_record(Frame(Opcode.TEXT, wrap(data)))
    assert _HideLoginFrames().filter(record)
    assert record.getMessage() == f"> {_LOGIN_FRAME_PLACEHOLDER}"


def test_hide_login_frames_hides_a_frame_it_cannot_read_instead_of_raising() -> None:
    record = _frame_record(Frame(Opcode.TEXT, 12345))  # type: ignore[arg-type]
    assert _HideLoginFrames().filter(record)
    assert record.getMessage() == f"> {_LOGIN_FRAME_PLACEHOLDER}"


@pytest.mark.parametrize(
    ("text", "hidden"),
    [
        ('TEXT \'{"method": "auth.login_ex"...\'', True),
        ('TEXT \'{"method": "system.info"}\'', False),
    ],
)
def test_hide_login_frames_also_checks_an_already_formatted_frame(
    text: str, hidden: bool
) -> None:
    record = _frame_record(text)
    assert _HideLoginFrames().filter(record)
    assert (record.getMessage() == f"> {_LOGIN_FRAME_PLACEHOLDER}") is hidden


@pytest.mark.parametrize("method", ["auth.login_with_api_key", "auth.login_ex"])
def test_login_frame_carries_its_method_within_the_filter_window(
    monkeypatch, method: str
) -> None:
    """The filter only looks at the first bytes of a frame: the padded login
    request must keep its method inside that window, whatever the padding.
    """
    monkeypatch.setattr(Frame, "MAX_LOG_SIZE", 10**9)  # the widest padding
    frame = Frame(Opcode.TEXT, _secret_frame(1, method, ["k" * 64]).encode())
    assert method.encode() in frame.data[:_LOGIN_FRAME_HEAD]
    record = _frame_record(frame)
    assert _HideLoginFrames().filter(record)
    assert record.getMessage() == f"> {_LOGIN_FRAME_PLACEHOLDER}"


def test_hide_login_frames_keeps_records_without_frames() -> None:
    plain = logging.LogRecord("n", logging.DEBUG, __file__, 1, "a %s", ("b",), None)
    keyed = logging.LogRecord(
        "n", logging.DEBUG, __file__, 1, "%(a)s", ({"a": 1},), None
    )
    assert _HideLoginFrames().filter(plain)
    assert _HideLoginFrames().filter(keyed)
    assert (plain.getMessage(), keyed.getMessage()) == ("a b", "1")


@pytest.mark.parametrize("disabled_ancestor", ["websockets.client", "websockets", ""])
def test_client_logger_drops_records_while_an_ancestor_is_disabled(
    disabled_ancestor: str,
) -> None:
    # Logger.disabled does not reach children: an application that silenced
    # websockets.client (or any logger above it, the root included) must not see
    # this child's records either, neither on the child's own handlers nor on the
    # ancestors' ones. That holds when it silences the ancestor after the
    # connection opened too, and the records return once it is enabled again.
    ancestor = logging.getLogger(disabled_ancestor)
    child = _websockets_logger()
    seen_by_child: list[str] = []
    seen_by_ancestor: list[str] = []

    class Collect(logging.Handler):
        def __init__(self, seen: list[str]) -> None:
            super().__init__()
            self.seen = seen

        def emit(self, record: logging.LogRecord) -> None:
            self.seen.append(record.getMessage())

    handlers = [(child, Collect(seen_by_child)), (ancestor, Collect(seen_by_ancestor))]
    saved = ancestor.disabled, child.level
    for logger, handler in handlers:
        logger.addHandler(handler)
    child.setLevel(logging.DEBUG)
    try:
        child.debug("before")
        ancestor.disabled = True
        child.debug("while disabled")
        ancestor.disabled = False
        child.debug("after")
    finally:
        for logger, handler in handlers:
            logger.removeHandler(handler)
        ancestor.disabled, level = saved
        child.setLevel(level)
    assert seen_by_child == ["before", "after"]
    assert seen_by_ancestor == ["before", "after"]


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
    """WEBSOCKETS_MAX_LOG_SIZE must not decide how much memory a login frame takes,
    nor push it over the 8 kB TrueNAS accepts from a connection not yet logged in
    (seen live: close code 1007 for a login frame of about 65 kB).
    """
    monkeypatch.setattr(Frame, "MAX_LOG_SIZE", 10**9)
    frame = _secret_frame(1, "auth.login_with_api_key", ["k" * 128])
    assert len(frame.encode()) < 8 * 1024
    assert json.loads(frame)["params"] == ["k" * 128]


@pytest.mark.parametrize("username", [OWNER, None], ids=["login_ex", "legacy"])
async def test_login_stays_below_the_limit_for_a_connection_not_logged_in_yet(
    monkeypatch, username: str | None
) -> None:
    """TrueNAS closes such a connection (1007) when a message exceeds 8 kB; with a
    huge WEBSOCKETS_MAX_LOG_SIZE the padding must still leave the login below it.
    """
    monkeypatch.setattr(Frame, "MAX_LOG_SIZE", 10**9)
    key = "k" * 128
    async with FakeTrueNASServer(
        valid_api_key=key, api_key_owner=OWNER, max_message_size=8 * 1024
    ) as server:
        client = TrueNASClient(
            server.host, key, use_tls=False, port=server.port, username=username
        )
        await client.connect()
        try:
            assert client.connected
        finally:
            await client.close()


@pytest.mark.parametrize("log_size", [1, 3, 5, 6, 7, 75, 683, 2048])
@pytest.mark.parametrize("method", ["auth.login_with_api_key", "auth.login_ex"])
def test_secret_frame_hides_the_key_in_the_real_websockets_frame_log(
    monkeypatch, log_size: int, method: str
) -> None:
    """Without the filter, the padding alone hides the key for these log sizes:
    this runs websockets' own ``Frame.__str__``, not a model of it.
    """
    monkeypatch.setattr(Frame, "MAX_LOG_SIZE", log_size)
    key = RARE_KEY_CHARS * 12
    frame = _secret_frame(1, method, [key])
    logged = str(Frame(Opcode.TEXT, frame.encode()))
    assert not _key_chars_in(key, [logged])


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


async def test_call_timeout_can_keep_the_connection_for_other_calls() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        drop_response_for={"pool.snapshot.query", "system.info"},
        responses={"system.version": "25.10"},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            subscription_id, queue = await client.subscribe("app.stats")
            other_id = client._next_id_value
            other = asyncio.create_task(client.call("system.info"))
            await asyncio.wait_for(server.request_seen["system.info"].wait(), 2)
            slow = asyncio.create_task(
                client.call("pool.snapshot.query", timeout=0.5, close_on_timeout=False)
            )
            await asyncio.wait_for(server.request_seen["pool.snapshot.query"].wait(), 2)
            assert not slow.done()

            with pytest.raises(TrueNASCallTimeoutError):
                await slow

            assert client.connected
            assert list(client._pending_calls) == [other_id]
            await server.send_reply(other_id, "info")
            assert await asyncio.wait_for(other, 2) == "info"
            await server.send_subscription_event(subscription_id, {"msg": "changed"})
            event = await asyncio.wait_for(queue.get(), 2)
            assert event["msg"] == "changed"
            assert await client.call("system.version") == "25.10"


async def test_late_reply_after_a_kept_connection_timeout_is_discarded(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="aiotruenas")
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        drop_response_for={"system.info"},
        responses={"system.version": "25.10"},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            timed_out_id = client._next_id_value
            with pytest.raises(TrueNASCallTimeoutError):
                await client.call("system.info", timeout=0.2, close_on_timeout=False)

            await server.send_reply(timed_out_id, "private result")
            error = {"code": -32001, "message": "refused\nlate"}
            await server._connection.send(
                json.dumps({"jsonrpc": "2.0", "id": timed_out_id, "error": error})
            )

            assert await client.call("system.version") == "25.10"
            assert client.connected
            assert not client._pending_calls
    messages = [record.getMessage() for record in caplog.records]
    own = [m for m in messages if m.startswith("TrueNAS ")]
    assert any(f"request {timed_out_id} ('system.info') timed out" in m for m in own)
    assert any(f"late reply to request {timed_out_id} (no error)" in m for m in own)
    assert all("private result" not in m for m in own)
    # The server's error text is quoted: its newline cannot start a log entry.
    assert any("late reply" in m and r"refused\nlate" in m for m in own)
    assert all("\n" not in m for m in own)


async def test_null_id_error_after_login_is_logged_and_fails_no_call(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        drop_response_for={"system.info"},
        responses={"system.version": "25.10"},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            pending = asyncio.create_task(client.call("system.info"))
            await asyncio.wait_for(server.request_seen["system.info"].wait(), 5)
            error = {"code": -32600, "message": "Invalid\nRequest"}
            # Only the second frame is an error reply; the first has a method.
            for extra in ({"method": "x"}, {}):
                frame = {"jsonrpc": "2.0", "id": None, "error": error, **extra}
                await server._connection.send(json.dumps(frame))

            # Messages are routed in order: this reply comes after both frames.
            assert await client.call("system.version") == "25.10"
            assert not pending.done()
            assert client.connected
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
    logged = [r for r in caplog.records if "null id" in r.getMessage()]
    assert [r.levelno for r in logged] == [logging.WARNING]
    # The server's text is quoted: its newline cannot start a log entry.
    assert r"Invalid\nRequest" in logged[0].getMessage()
    assert "\n" not in logged[0].getMessage()


@pytest.mark.parametrize("close_on_timeout", [True, False])
async def test_job_polls_follow_close_on_timeout(close_on_timeout: bool) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"pool.scrub.scrub": 7},
        drop_response_for={"core.get_jobs"},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            # Only the polls run on the short default; the job call has its own.
            client._query_timeout = 0.2
            with pytest.raises(TrueNASCallTimeoutError) as excinfo:
                await client.call(
                    "pool.scrub.scrub",
                    timeout=5,
                    job=True,
                    close_on_timeout=close_on_timeout,
                )
            assert str(excinfo.value) == (
                "polling job 7 failed: "
                "timed out while waiting for response to 'core.get_jobs'"
            )
            assert isinstance(excinfo.value.__cause__, TimeoutError)
            assert client.connected is not close_on_timeout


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
            with pytest.raises(TrueNASCallError) as excinfo:
                await client.call("replication.run", [1], job=True)
            # The job's own error is not a failed poll: no prefix.
            assert str(excinfo.value) == "replication failed"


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
            with pytest.raises(TrueNASMalformedResponseError) as excinfo:
                await client.call("pool.scrub.scrub", ["tank", "START"], job=True)
            assert str(excinfo.value).startswith("job 999 did not appear")


async def test_job_poll_error_reply_names_the_job_and_keeps_its_fields() -> None:
    error = {
        "code": -32001,
        "message": "Method call error",
        "data": {"errname": "EFAULT", "reason": "jobs unavailable"},
    }
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"pool.scrub.scrub": 7, "core.get_jobs": {"error": error}},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            with pytest.raises(TrueNASCallError) as excinfo:
                await client.call("pool.scrub.scrub", job=True)
    assert str(excinfo.value) == "polling job 7 failed: jobs unavailable"
    assert excinfo.value.code == -32001
    assert excinfo.value.errname == "EFAULT"
    assert excinfo.value.reason == "jobs unavailable"


async def test_connection_lost_during_a_job_poll_names_the_job() -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"pool.scrub.scrub": 7},
        close_on_method={"core.get_jobs"},
        drop_response_for={"system.info"},
    ) as server:
        async with make_client(server) as client:
            await client.connect()
            other = asyncio.create_task(client.call("system.info"))
            await asyncio.wait_for(server.request_seen["system.info"].wait(), 5)
            with pytest.raises(TrueNASConnectionClosedError) as excinfo:
                await client.call("pool.scrub.scrub", job=True)
            with pytest.raises(TrueNASConnectionClosedError) as other_info:
                await other
    assert str(excinfo.value).startswith("polling job 7 failed: ")
    assert excinfo.value.phase == "disconnect"
    # The same lost connection fails the other call without the job's name.
    assert "polling job" not in str(other_info.value)


async def test_connection_lost_between_job_polls_names_the_job(monkeypatch) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY,
        responses={"pool.scrub.scrub": 7},
        job_states={7: [{"id": 7, "state": "RUNNING"}]},
    ) as server:
        async with make_client(server) as client:
            await client.connect()

            async def close_instead_of_sleeping(_delay):
                await client.close()

            monkeypatch.setattr(
                "aiotruenas.client.asyncio.sleep", close_instead_of_sleeping
            )
            with pytest.raises(TrueNASConnectionError) as excinfo:
                await client.call("pool.scrub.scrub", job=True)
    assert str(excinfo.value) == (
        "polling job 7 failed: not connected; call connect() first"
    )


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


# --- remote text in the client's log lines -------------------------------

_FORGED = "boom\nFORGED entry"
_FORGED_ERROR = {"error": {"code": -32001, "message": _FORGED}}


def _assert_one_escaped_line(message: str) -> None:
    """The remote text is still readable, but as one line: its newline is
    escaped, so it cannot start a forged log entry."""
    assert "\n" not in message
    assert "\\n" in message
    assert "FORGED" in message


async def test_auth_me_error_message_is_logged_as_one_escaped_line(caplog) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"auth.me": _FORGED_ERROR}
    ) as server:
        client = make_client(server)
        with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
            await client.connect()
            await client.close()
    records = [r for r in caplog.records if "owner via auth.me" in r.getMessage()]
    assert len(records) == 1
    _assert_one_escaped_line(records[0].getMessage())


async def test_private_methods_failure_message_is_logged_as_one_escaped_line(
    caplog,
) -> None:
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"core.set_options": _FORGED_ERROR}
    ) as server:
        client = make_client(server)
        client._private_methods = True  # as enable_private_methods() leaves it
        with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
            await client.connect()
            await client.close()
    failures = [
        r for r in caplog.records if "could not enable private methods" in r.message
    ]
    assert [r.levelno for r in failures] == [logging.WARNING]
    _assert_one_escaped_line(failures[0].getMessage())


class _ClosedWebSocket:
    """Stands in for a connection whose ``recv()`` reports a server close."""

    def __init__(self, error: BaseException) -> None:
        self._error = error

    async def recv(self) -> str:
        raise self._error


def _client_on(ws: _ClosedWebSocket) -> TrueNASClient:
    """A client whose current connection is ``ws``: its close is unexpected."""
    client = TrueNASClient("truenas.example", API_KEY)
    client._ws = cast(ClientConnection, ws)
    return client


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(
            ConnectionClosedError(Close(1011, _FORGED), None), id="close-frame-reason"
        ),
        pytest.param(OSError(_FORGED), id="os-error-text"),
    ],
)
async def test_close_reason_is_logged_as_one_escaped_line(
    error: BaseException, caplog
) -> None:
    ws = cast(ClientConnection, _ClosedWebSocket(error))
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
        message, cause = await _client_on(ws)._receive_message(ws)
    assert message is None
    assert cause is error
    records = [r for r in caplog.records if "connection closed" in r.getMessage()]
    assert [r.levelno for r in records] == [logging.WARNING]
    _assert_one_escaped_line(records[0].getMessage())


async def test_close_without_a_reason_still_says_so(caplog) -> None:
    ws = cast(ClientConnection, _ClosedWebSocket(OSError()))
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
        await _client_on(ws)._receive_message(ws)
    records = [r for r in caplog.records if "connection closed" in r.getMessage()]
    assert "no reason provided" in records[0].getMessage()


def _ssl_error(reason: str) -> ssl.SSLError:
    error = ssl.SSLError(1, "[SSL] long OpenSSL text")
    error.reason = reason
    return error


@pytest.mark.parametrize(
    ("error", "detail"),
    [
        pytest.param(ConnectionClosedError(None, None), "ABNORMAL_CLOSURE", id="none"),
        pytest.param(
            ConnectionClosedError(Close(1011, "overloaded"), None),
            "overloaded",
            id="int-code-gives-the-reason",
        ),
        pytest.param(
            ConnectionClosedError(Close(CloseCode.INTERNAL_ERROR, "overloaded"), None),
            "INTERNAL_ERROR",
            id="named-code-gives-the-name",
        ),
        pytest.param(
            ConnectionClosedError(Close(4000, ""), None), None, id="no-reason-no-name"
        ),
        pytest.param(OSError("reset"), None, id="not-a-close"),
        pytest.param(
            _ssl_error("WRONG_VERSION_NUMBER"), "WRONG_VERSION_NUMBER", id="ssl"
        ),
    ],
)
async def test_close_detail_is_logged_without_the_deprecated_attributes(
    error: BaseException, detail: str | None, caplog
) -> None:
    """``ConnectionClosed.code`` and ``.reason`` warn: a warning here fails."""
    ws = cast(ClientConnection, _ClosedWebSocket(error))
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            await _client_on(ws)._receive_message(ws)
    records = [r for r in caplog.records if "connection closed" in r.getMessage()]
    assert [r.levelno for r in records] == [logging.WARNING]
    assert records[0].getMessage().endswith(f": {(detail or str(error))!r}")
    assert _close_detail(error) == detail


def _nested_beyond_the_recursion_limit() -> list:
    value: list = []
    for _ in range(sys.getrecursionlimit() * 100):
        value = [value]
    return value


_NESTED_ERROR_CASES = [
    pytest.param("dict", "<unrepresentable list: RecursionError>", id="dict-message"),
    pytest.param("reason", "<unrepresentable list: RecursionError>", id="reason"),
    pytest.param("list", "<unrepresentable list: RecursionError>", id="list"),
]


def _nested_error_reply(kind: str) -> dict:
    """A reply whose ``error`` has no repr: a dict with a nested message or
    reason, or a nested list as the error itself (the non-dict shape)."""
    nested = _nested_beyond_the_recursion_limit()
    error: object = nested
    if kind == "dict":
        error = {"code": -32001, "message": nested}
    elif kind == "reason":
        error = {"code": -32001, "message": "m", "data": {"reason": nested}}
    return {"error": error}


@pytest.mark.parametrize(("kind", "placeholder"), _NESTED_ERROR_CASES)
async def test_auth_me_error_without_a_repr_keeps_the_login_and_the_record(
    kind: str, placeholder: str, monkeypatch: pytest.MonkeyPatch, caplog
) -> None:
    """The error is server data of any shape: one nested past the recursion
    limit has no repr (nor a ``str()``, which building an exception from a
    non-dict error would need), and must neither fail the login nor cost the
    DEBUG record that explains the missing owner."""
    client = TrueNASClient("nas.invalid", API_KEY)
    reply = _nested_error_reply(kind)

    async def request(*args: object, **kwargs: object) -> dict:
        return reply

    monkeypatch.setattr(client, "_request_before_reader", request)
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
        owner = await client._fetch_key_owner(cast(ClientConnection, object()))
    assert owner is None
    (record,) = [r for r in caplog.records if "owner via auth.me" in r.getMessage()]
    assert placeholder in record.getMessage()


@pytest.mark.parametrize(("kind", "placeholder"), _NESTED_ERROR_CASES)
async def test_private_methods_error_without_a_repr_keeps_the_record(
    kind: str, placeholder: str, monkeypatch: pytest.MonkeyPatch, caplog
) -> None:
    client = TrueNASClient("nas.invalid", API_KEY)
    reply = _nested_error_reply(kind)

    async def request(*args: object, **kwargs: object) -> dict:
        return reply

    monkeypatch.setattr(client, "_request_before_reader", request)
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
        await client._send_private_methods_option(cast(ClientConnection, object()))
    (record,) = [r for r in caplog.records if "private methods" in r.getMessage()]
    assert record.levelno == logging.WARNING
    assert placeholder in record.getMessage()


class _ErrorWithoutRepr(TrueNASCallError):
    def __repr__(self) -> str:
        raise ValueError("no repr")


def test_private_methods_failure_without_a_repr_keeps_the_record(caplog) -> None:
    client = TrueNASClient("nas.invalid", API_KEY)
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
        client._log_private_methods_failure(LazyRepr(_ErrorWithoutRepr(_FORGED)))
    (record,) = [r for r in caplog.records if "private methods" in r.getMessage()]
    assert record.levelno == logging.WARNING
    assert "<unrepresentable _ErrorWithoutRepr: ValueError>" in record.getMessage()


_EXTRA_ERROR = {
    "error": {
        "code": -32001,
        "message": "outer message",
        "data": {
            "reason": "the reason",
            "trace": {"frames": [{"locals": {"secret": "TRACE-DETAIL"}}]},
        },
    }
}


async def test_auth_me_error_logs_the_reason_not_the_extra_fields(
    monkeypatch: pytest.MonkeyPatch, caplog
) -> None:
    """Fields beyond ``reason``/``message`` (``data.trace`` carries the
    server's frames) stay out of the local log."""
    client = TrueNASClient("nas.invalid", API_KEY)

    async def request(*args: object, **kwargs: object) -> dict:
        return _EXTRA_ERROR

    monkeypatch.setattr(client, "_request_before_reader", request)
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
        await client._fetch_key_owner(cast(ClientConnection, object()))
    (record,) = [r for r in caplog.records if "owner via auth.me" in r.getMessage()]
    assert "'the reason'" in record.getMessage()
    assert "TRACE-DETAIL" not in record.getMessage()


async def test_private_methods_error_logs_the_reason_not_the_extra_fields(
    monkeypatch: pytest.MonkeyPatch, caplog
) -> None:
    client = TrueNASClient("nas.invalid", API_KEY)

    async def request(*args: object, **kwargs: object) -> dict:
        return _EXTRA_ERROR

    monkeypatch.setattr(client, "_request_before_reader", request)
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
        await client._send_private_methods_option(cast(ClientConnection, object()))
    (record,) = [r for r in caplog.records if "private methods" in r.getMessage()]
    assert "'the reason'" in record.getMessage()
    assert "TRACE-DETAIL" not in record.getMessage()


_LONG_ERROR = {"error": {"code": -32001, "message": "M" * 5000}}


async def test_auth_me_error_reason_is_cut_in_the_log(
    monkeypatch: pytest.MonkeyPatch, caplog
) -> None:
    client = TrueNASClient("nas.invalid", API_KEY)

    async def request(*args: object, **kwargs: object) -> dict:
        return _LONG_ERROR

    monkeypatch.setattr(client, "_request_before_reader", request)
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
        await client._fetch_key_owner(cast(ClientConnection, object()))
    (record,) = [r for r in caplog.records if "owner via auth.me" in r.getMessage()]
    assert "M" * 100 in record.getMessage()
    assert "M" * 501 not in record.getMessage()


async def test_private_methods_option_reason_is_cut_in_the_log(
    monkeypatch: pytest.MonkeyPatch, caplog
) -> None:
    client = TrueNASClient("nas.invalid", API_KEY)

    async def request(*args: object, **kwargs: object) -> dict:
        return _LONG_ERROR

    monkeypatch.setattr(client, "_request_before_reader", request)
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
        await client._send_private_methods_option(cast(ClientConnection, object()))
    (record,) = [r for r in caplog.records if "private methods" in r.getMessage()]
    assert "M" * 100 in record.getMessage()
    assert "M" * 501 not in record.getMessage()


async def test_enable_private_methods_rejection_is_cut_in_the_log(caplog) -> None:
    """The call path (``enable_private_methods()`` on a live connection) logs
    the exception built from the reply, also cut to the log limit."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, responses={"core.set_options": _LONG_ERROR}
    ) as server:
        client = make_client(server)
        await client.connect()
        with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
            await client.enable_private_methods()
        await client.close()
    (record,) = [r for r in caplog.records if "private methods" in r.getMessage()]
    assert "M" * 100 in record.getMessage()
    assert "M" * 501 not in record.getMessage()


async def test_close_without_a_frame_logs_the_close_code_name(caplog) -> None:
    """A close without a frame has no reason, but its code has a name (1006):
    that is logged, not "no reason provided"."""
    error = ConnectionClosedError(None, None)
    ws = cast(ClientConnection, _ClosedWebSocket(error))
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
        await _client_on(ws)._receive_message(ws)
    (record,) = [r for r in caplog.records if "connection closed" in r.getMessage()]
    assert record.levelno == logging.WARNING
    assert record.getMessage().endswith(": 'ABNORMAL_CLOSURE'")


@pytest.mark.parametrize(
    "host",
    [
        pytest.param("https://nas.local", id="scheme"),
        pytest.param("nas.local/api", id="path"),
        pytest.param("nas.local\nWARNING forged", id="newline"),
        pytest.param("nas.local\r\n", id="carriage-return"),
        pytest.param("nas\tlocal", id="tab"),
        pytest.param("nas.local\x00", id="nul"),
        pytest.param("nas.local\x1b[2K", id="escape"),
        pytest.param("nas\u2028local", id="line-separator"),
        pytest.param("nas.local\x7f", id="delete"),
        pytest.param("nas.local\x85", id="next-line"),
        pytest.param("nas.local\u202e", id="bidi-override"),
        pytest.param("nas.local\u200b", id="zero-width-space"),
        pytest.param("::1\n", id="ipv6-newline"),
        pytest.param("::1\t", id="ipv6-tab"),
        pytest.param("fe80::1%eth0\nWARNING forged", id="ipv6-zone-newline"),
        pytest.param("fe80::1%a]b", id="ipv6-zone-closing-bracket"),
        pytest.param("fe80::1%a#b", id="ipv6-zone-fragment"),
        pytest.param("fe80::1%a?b", id="ipv6-zone-query"),
        pytest.param("fe80::1%a@b", id="ipv6-zone-userinfo"),
        pytest.param("fe80::1%a b", id="ipv6-zone-space"),
        pytest.param("fe80::1%éth0", id="ipv6-zone-non-ascii"),
        pytest.param("fe80::1%a:b", id="ipv6-zone-colon"),
        pytest.param("fe80::1%a[b", id="ipv6-zone-opening-bracket"),
        pytest.param("fe80::1%", id="ipv6-zone-empty"),
        pytest.param("fe80::1%a%b", id="ipv6-zone-second-percent"),
        pytest.param("[fe80::1%]", id="bracketed-ipv6-zone-empty"),
        pytest.param("[fe80::1%a#b]", id="bracketed-ipv6-zone-fragment"),
        pytest.param("[fe80::1%a]b]", id="bracketed-ipv6-zone-closing-bracket"),
        pytest.param("nas.local?x", id="name-query"),
        pytest.param("nas.local#x", id="name-fragment"),
        pytest.param("user:key@evil.example", id="name-userinfo"),
        pytest.param("nas local", id="name-space"),
        pytest.param("192.0.2.1?x", id="ipv4-query"),
        pytest.param("[fe80::1]%eth0", id="brackets-around-the-address-only"),
        pytest.param("[fe80::1", id="ipv6-unbalanced-opening-bracket"),
        pytest.param("fe80::1]", id="ipv6-unbalanced-closing-bracket"),
        pytest.param("[nas.local]", id="bracketed-name"),
        pytest.param("[192.0.2.1]", id="bracketed-ipv4"),
        pytest.param("[::1]?x", id="ipv6-brackets-then-query"),
        pytest.param("[::1]:8443", id="bracketed-ipv6-with-port"),
        pytest.param("[fe80::1%eth0]:8443", id="bracketed-ipv6-zone-with-port"),
        pytest.param("[fe80::g]", id="bracketed-ipv6-typo"),
        pytest.param("nas.local ", id="name-trailing-space"),
        pytest.param(" nas.local", id="name-leading-space"),
        pytest.param("::1 ", id="ipv6-trailing-space"),
        pytest.param("", id="empty"),
        pytest.param("nas.local＠evil", id="fullwidth-userinfo"),
        pytest.param("nas.local＃x", id="fullwidth-fragment"),
        pytest.param("nas.local？x", id="fullwidth-query"),
        pytest.param("［nas.local］", id="fullwidth-brackets"),
    ],
)
def test_client_rejects_a_host_that_is_not_a_bare_hostname(host: str) -> None:
    """A control character in the host would start a forged log entry; a zone id
    that cannot sit inside the brackets of a URL would fail only in ``connect()``."""
    with pytest.raises(ValueError, match="Invalid host value"):
        TrueNASClient(host, API_KEY)


@pytest.mark.parametrize(
    "host",
    [
        "nas.local",
        "nas.local.",
        "192.168.1.1",
        "[::1]",
        "[fe80::1%eth0]",
        "[fe80::1%a+b]",
        "nas-1.example",
        "b\u00fccher.example",
    ],
)
def test_client_accepts_a_bare_hostname(host: str) -> None:
    client = TrueNASClient(host, API_KEY)
    assert client._host == host
    # The accepted host must also make a URL websockets can parse (it raises
    # InvalidURI otherwise, as it does for an unbracketed IPv6 literal "::1").
    assert parse_uri(client._url).port == 443


@pytest.mark.parametrize(
    ("host", "bracketed"),
    [
        ("::1", "[::1]"),
        ("fe80::1%eth0", "[fe80::1%eth0]"),
        ("fe80::1%eth0.100", "[fe80::1%eth0.100]"),
        ("fe80::1%br-lan", "[fe80::1%br-lan]"),
        ("fe80::1%12", "[fe80::1%12]"),
        ("fe80::1%a_b", "[fe80::1%a_b]"),
        ("fe80::1%a~b", "[fe80::1%a~b]"),
        ("fe80::1%a+b", "[fe80::1%a+b]"),
        ("fe80::1%a,b", "[fe80::1%a,b]"),
        ("fe80::1%a^b", "[fe80::1%a^b]"),
        ("fe80::1%!", "[fe80::1%!]"),
        ("fe80::1%~", "[fe80::1%~]"),
        ("2001:db8::10", "[2001:db8::10]"),
        ("::ffff:192.0.2.1", "[::ffff:192.0.2.1]"),
    ],
)
@pytest.mark.parametrize("port", [None, 8443])
@pytest.mark.parametrize(("use_tls", "scheme"), [(True, "wss"), (False, "ws")])
def test_client_brackets_an_ipv6_literal_in_the_url(
    host: str, bracketed: str, port: int | None, use_tls: bool, scheme: str
) -> None:
    client = TrueNASClient(host, API_KEY, port=port, use_tls=use_tls)
    suffix = "" if port is None else f":{port}"
    assert client._url == f"{scheme}://{bracketed}{suffix}/api/current"
    assert client._host == host  # log lines show the host as given
    # websockets must take the URL, with the port it was given.
    default_port = 443 if use_tls else 80
    assert parse_uri(client._url).port == (default_port if port is None else port)


@pytest.mark.parametrize(
    "host",
    [
        "[::1]",
        "[fe80::1%eth0]",
        "[fe80::1%a+b]",
        "nas:8443",
        "nas.local",
        "nas.local.",
        "nas",
        "nas_1.local",
        "nas-1.example",
        "192.0.2.1",
        "bücher.example",
    ],
)
def test_client_leaves_a_bracketed_host_and_a_name_alone(host: str) -> None:
    client = TrueNASClient(host, API_KEY)
    assert client._url == f"wss://{host}/api/current"


@pytest.mark.parametrize(
    "host", ["user:secret-key@evil.example", "secret-key@x.example"]
)
def test_a_rejected_host_is_not_repeated_in_the_message(host: str) -> None:
    """A host with ``@`` is often ``user:key@host``: the key must not end up in
    the exception text, and so not in a log or traceback. The host is a
    parameter so that the call line a traceback quotes does not hold the key."""
    with pytest.raises(ValueError, match="Invalid host value") as excinfo:
        TrueNASClient(host, API_KEY)
    assert "secret-key" not in str(excinfo.value)
    # The ipaddress error that led here quotes the host: without ``from None``
    # it would still print in the traceback, as the context of this error.
    assert "secret-key" not in "".join(traceback.format_exception(excinfo.value))


@pytest.mark.parametrize("host", ["fe80::1%secret-key@x", "[fe80::1%secret-key?x]"])
def test_a_rejected_zone_id_is_not_repeated_in_the_message(host: str) -> None:
    """The same holds for the zone-id check: the host stays out of the text."""
    with pytest.raises(ValueError, match="Invalid host value") as excinfo:
        TrueNASClient(host, API_KEY)
    assert "secret-key" not in str(excinfo.value)


@pytest.mark.parametrize("host", ["fe80::1%a/b", "fe80::1%ab", "[fe80::1%a/b]"])
def test_url_host_rejects_a_zone_id_the_constructor_never_passes_on(host: str) -> None:
    """``__init__`` turns away ``/`` and DEL first, so only a direct call pins
    that the zone-id rule itself rejects them."""
    with pytest.raises(ValueError, match="Invalid host value"):
        _url_host(host)


def test_login_redirect_without_a_repr_still_raises_the_connection_error() -> None:
    """The redirect's ``urls`` is server text: a nested value must not turn the
    intended error into a RecursionError."""
    result = {
        "response_type": "REDIRECT",
        "urls": _nested_beyond_the_recursion_limit(),
    }
    with pytest.raises(TrueNASConnectionError, match="another controller") as excinfo:
        _check_login_ex_result(result)
    assert "<unrepresentable list: RecursionError>" in str(excinfo.value)


async def test_job_id_without_a_repr_still_raises_the_malformed_error() -> None:
    client = TrueNASClient("nas.local", API_KEY)
    job_id = _nested_beyond_the_recursion_limit()
    with pytest.raises(TrueNASMalformedResponseError, match="integer job id") as e:
        await client._wait_for_job(job_id)
    assert "<unrepresentable list: RecursionError>" in str(e.value)


async def test_subscription_id_without_a_repr_still_raises_the_malformed_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        async with make_client(server) as client:
            await client.connect()

            async def fake_call(method, params, **kwargs):
                return _nested_beyond_the_recursion_limit(), client._ws

            monkeypatch.setattr(client, "_call_on_connection", fake_call)
            with pytest.raises(
                TrueNASMalformedResponseError, match="non-string subscription id"
            ) as excinfo:
                await client.subscribe("app.stats")
            assert "<unrepresentable list: RecursionError>" in str(excinfo.value)


async def test_job_id_message_quotes_a_normal_value() -> None:
    client = TrueNASClient("nas.local", API_KEY)
    with pytest.raises(TrueNASMalformedResponseError) as excinfo:
        await client._wait_for_job("7")
    assert str(excinfo.value) == "job=True expected an integer job id, got '7'"


@pytest.mark.parametrize(
    ("frame", "expected"),
    [
        ('{"id": 1, "result": 2}', {"id": 1, "result": 2}),
        (b'{"id": 1, "result": 2}', {"id": 1, "result": 2}),
        ("[1, 2]", None),
        (b"[1, 2]", None),
    ],
)
def test_parse_message_decodes_text_and_binary_frames(
    frame: str | bytes, expected: dict | None
) -> None:
    assert TrueNASClient._parse_message(frame) == expected


async def test_read_loop_keeps_running_after_an_undecodable_frame(
    monkeypatch,
) -> None:
    """An undecodable binary frame is skipped; later frames are still routed."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server)
        cause = ConnectionError("gone")
        frames = iter(
            [(b"\x80", None), (b'{"id": 7, "result": 1}', None), (None, cause)]
        )
        routed: list[dict] = []
        torn_down: list[BaseException | None] = []

        async def fake_receive(_ws):
            return next(frames)

        async def fake_route(_ws, candidate):
            routed.append(candidate)

        async def fake_teardown(_ws, cause=None):
            torn_down.append(cause)

        monkeypatch.setattr(client, "_receive_message", fake_receive)
        monkeypatch.setattr(client, "_route_message", fake_route)
        monkeypatch.setattr(client, "_teardown_connection", fake_teardown)

        await client._read_loop(cast(ClientConnection, object()))

    assert routed == [{"id": 7, "result": 1}]
    assert torn_down == [cause]


@pytest.mark.parametrize("frame", ["not json", b"not json", b"\x80", b'{"a": "\xff"}'])
def test_parse_message_skips_an_undecodable_frame(
    frame: str | bytes, caplog: pytest.LogCaptureFixture
) -> None:
    """A binary frame with invalid UTF-8 must be skipped, not raise.

    ``json.loads`` raises ``UnicodeDecodeError`` for it, which the read loop
    would otherwise treat as an unexpected error and close the connection.
    """
    with caplog.at_level(logging.ERROR, logger="aiotruenas.client"):
        assert TrueNASClient._parse_message(frame) is None
    assert "Failed to decode JSON message" in caplog.text


async def _wait_until_lost(client: TrueNASClient) -> None:
    """Wait (bounded) until the reader has cleared the socket of ``client``."""
    for _ in range(200):
        if client._ws is None:
            return
        await asyncio.sleep(0.01)
    raise AssertionError("the reader did not clear the socket")


async def test_call_after_server_disconnect_raises_closed_error() -> None:
    """A call after the server dropped the socket reports a closed connection.

    The reader clears the socket on disconnect; the call must not fall back to
    the bare "not connected" error, which a client that never connected gets.
    """
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server)
        await client.connect()
        await server.close_connection()
        await _wait_until_lost(client)

        with pytest.raises(
            TrueNASConnectionClosedError, match="connection lost"
        ) as exc_info:
            await client.call("system.info")
        assert exc_info.value.phase == "call"
        # The reason of the lost socket (the server's close) is in the message.
        assert "received 1000" in str(exc_info.value)


async def test_call_after_timeout_close_raises_closed_error() -> None:
    """A call that timed out closes the socket; the next call reports it."""
    async with FakeTrueNASServer(
        valid_api_key=API_KEY, drop_response_for={"system.info"}
    ) as server:
        client = make_client(server)
        await client.connect()
        with pytest.raises(TrueNASCallTimeoutError):
            await client.call("system.info", timeout=0.2)
        await _wait_until_lost(client)

        with pytest.raises(TrueNASConnectionClosedError, match="timed out"):
            await client.call("system.info")


async def test_call_after_reconnect_and_close_keeps_the_bare_error() -> None:
    """Lost, reconnected, then closed by the client: the bare error again."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server)
        await client.connect()
        await server.close_connection()
        await _wait_until_lost(client)
        await client.connect()
        await client.close()

        with pytest.raises(TrueNASConnectionError, match="not connected") as exc_info:
            await client.call("system.info")
        assert type(exc_info.value) is TrueNASConnectionError


async def test_call_on_a_never_connected_client_keeps_the_bare_error() -> None:
    client = TrueNASClient("truenas.example", API_KEY)
    with pytest.raises(TrueNASConnectionError, match="not connected") as exc_info:
        await client.call("system.info")
    assert type(exc_info.value) is TrueNASConnectionError


async def test_call_after_client_close_keeps_the_bare_error() -> None:
    """An explicit close() is not a lost connection: the bare error stays."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server)
        await client.connect()
        await client.close()
        with pytest.raises(TrueNASConnectionError, match="not connected") as exc_info:
            await client.call("system.info")
        assert type(exc_info.value) is TrueNASConnectionError


async def test_close_after_a_lost_socket_makes_the_next_call_bare() -> None:
    """close() on an already lost socket still counts as closed by the client."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server)
        await client.connect()
        await server.close_connection()
        await _wait_until_lost(client)
        assert client._lost_reason is not None

        await client.close()
        with pytest.raises(TrueNASConnectionError, match="not connected") as exc_info:
            await client.call("system.info")
        assert type(exc_info.value) is TrueNASConnectionError


async def test_client_close_is_logged_at_debug_only(caplog) -> None:
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server)
        await client.connect()
        with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
            await client.close()
    records = [r for r in caplog.records if "connection closed" in r.getMessage()]
    assert [r.levelno for r in records] == [logging.DEBUG]


async def test_clean_server_close_is_logged_at_info(caplog) -> None:
    """A clean close by TrueNAS (e.g. a reboot) is not a warning."""
    ws = _ClosedWebSocket(ConnectionClosedOK(Close(1000, "bye"), None))
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
        message, cause = await _client_on(ws)._receive_message(
            cast(ClientConnection, ws)
        )
    assert message is None
    assert isinstance(cause, ConnectionClosedOK)
    records = [r for r in caplog.records if "connection closed" in r.getMessage()]
    assert [r.levelno for r in records] == [logging.INFO]


async def test_server_close_on_a_live_connection_is_logged_at_info(caplog) -> None:
    """The real reader path: TrueNAS closes with 1000, the log is INFO."""
    async with FakeTrueNASServer(valid_api_key=API_KEY) as server:
        client = make_client(server)
        await client.connect()
        with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
            await server.close_connection()
            await _wait_until_lost(client)
    records = [r for r in caplog.records if "connection closed" in r.getMessage()]
    assert [r.levelno for r in records] == [logging.INFO]


async def test_going_away_close_is_logged_at_info(caplog) -> None:
    """1001 (going away, e.g. a reboot) is a clean close too."""
    error = ConnectionClosedError(Close(1001, "reboot"), None)
    ws = cast(ClientConnection, _ClosedWebSocket(error))
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
        message, cause = await _client_on(ws)._receive_message(ws)
    assert message is None
    assert cause is error
    records = [r for r in caplog.records if "connection closed" in r.getMessage()]
    assert [r.levelno for r in records] == [logging.INFO]


async def test_error_on_a_detached_socket_is_logged_at_debug(caplog) -> None:
    """A read error on a socket the client already detached is expected."""
    ws = cast(ClientConnection, _ClosedWebSocket(ConnectionClosedError(None, None)))
    client = TrueNASClient("truenas.example", API_KEY)
    with caplog.at_level(logging.DEBUG, logger="aiotruenas.client"):
        await client._receive_message(ws)
    records = [r for r in caplog.records if "connection closed" in r.getMessage()]
    assert [r.levelno for r in records] == [logging.DEBUG]
