"""Unit tests for connection-exception classification (aiotruenas._errors)."""

from __future__ import annotations

import errno
import socket
import ssl
import sys

import pytest
from websockets.exceptions import InvalidStatus

from aiotruenas._errors import (
    build_call_error,
    classify_connect_exception,
    error_for_log,
    is_method_not_found,
)
from aiotruenas.exceptions import (
    TrueNASCallError,
    TrueNASCertificateVerificationError,
    TrueNASConnectionError,
    TrueNASConnectionRefusedError,
    TrueNASEndpointNotFoundError,
    TrueNASHandshakeTimeoutError,
    TrueNASHostUnknownError,
    TrueNASHttpSchemeError,
    TrueNASProxyInterceptedError,
    TrueNASTemporaryDnsError,
    TrueNASUnknownError,
    TrueNASUnsupportedTlsVersionError,
    TrueNASWebSocketUnsupportedError,
)


def test_temporary_dns_failure_is_a_connection_error_not_an_unknown_host() -> None:
    error = classify_connect_exception(
        socket.gaierror(socket.EAI_AGAIN, "Temporary failure in name resolution")
    )
    assert isinstance(error, TrueNASConnectionError)
    assert not isinstance(error, TrueNASHostUnknownError)


class _FakeResponse:
    def __init__(self, status_code: int) -> None:
        self.status_code = status_code


class _FakeInvalidStatus(InvalidStatus):
    def __init__(self, status_code: int) -> None:
        self.response = _FakeResponse(status_code)

    def __str__(self) -> str:
        return f"HTTP {self.response.status_code}"


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (
            ssl.SSLCertVerificationError("certificate verify failed"),
            TrueNASCertificateVerificationError,
        ),
        (
            socket.gaierror(socket.EAI_NONAME, "Name or service not known"),
            TrueNASHostUnknownError,
        ),
        (
            socket.gaierror(socket.EAI_AGAIN, "Temporary failure in name resolution"),
            TrueNASTemporaryDnsError,
        ),
        (
            socket.gaierror(socket.EAI_FAIL, "Non-recoverable failure"),
            TrueNASUnknownError,
        ),
        (
            ConnectionRefusedError(errno.ECONNREFUSED, "refused"),
            TrueNASConnectionRefusedError,
        ),
        (TimeoutError("timed out"), TrueNASHandshakeTimeoutError),
        (OSError(errno.ETIMEDOUT, "timed out"), TrueNASHandshakeTimeoutError),
        (_FakeInvalidStatus(302), TrueNASProxyInterceptedError),
        (_FakeInvalidStatus(401), TrueNASProxyInterceptedError),
        (_FakeInvalidStatus(404), TrueNASEndpointNotFoundError),
        (
            RuntimeError("Plain HTTP request was sent to HTTPS port"),
            TrueNASHttpSchemeError,
        ),
        (RuntimeError("TLSV1_UNRECOGNIZED_NAME"), TrueNASUnsupportedTlsVersionError),
        (RuntimeError("No WebSocket upgrade"), TrueNASWebSocketUnsupportedError),
        (RuntimeError("something completely unrelated"), TrueNASUnknownError),
    ],
)
def test_classify_connect_exception(exc: Exception, expected: type) -> None:
    assert isinstance(classify_connect_exception(exc), expected)


def test_unknown_error_is_still_catchable_as_connection_error() -> None:
    """Every classify_connect_exception() result must be a TrueNASConnectionError.

    Callers are documented to catch `TrueNASConnectionError` around
    `connect()` for all connection-setup failures, including unclassified ones.
    """
    assert issubclass(TrueNASUnknownError, TrueNASConnectionError)


def test_build_call_error_extracts_reason_from_data() -> None:
    error = build_call_error(
        {
            "code": -32000,
            "message": "Call error",
            "data": {
                "error": 22,
                "errname": "EINVAL",
                "reason": "Invalid dataset name",
            },
        }
    )
    assert isinstance(error, TrueNASCallError)
    assert str(error) == "Invalid dataset name"
    assert error.code == -32000
    assert error.errname == "EINVAL"
    assert error.reason == "Invalid dataset name"


def test_build_call_error_falls_back_to_message() -> None:
    error = build_call_error({"code": -32601, "message": "Method not found"})
    assert str(error) == "Method not found"


def test_build_call_error_handles_non_dict_error() -> None:
    error = build_call_error("boom")
    assert str(error) == "boom"


@pytest.mark.parametrize(
    ("rpc_error", "expected"),
    [
        # As TrueNAS 25.10.8 answers an unknown method: no data, no errname.
        ({"code": -32601, "message": "Method does not exist"}, True),
        (
            {
                "code": -32000,
                "message": "x",
                "data": {"errname": "ENOMETHOD", "reason": None},
            },
            True,
        ),
        (
            {
                "code": -32603,
                "message": "Not authorized",
                "data": {"errname": "EACCES", "reason": None},
            },
            False,
        ),
        ({"code": -32603, "message": "Internal error"}, False),
    ],
)
def test_is_method_not_found(rpc_error: dict, expected: bool) -> None:
    assert is_method_not_found(build_call_error(rpc_error)) is expected


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        pytest.param(
            {"message": "m", "data": {"reason": "r", "trace": "T"}}, "'r'", id="reason"
        ),
        pytest.param({"message": "m", "data": {"trace": "T"}}, "'m'", id="message"),
        pytest.param(
            {"message": "m", "data": {"reason": ""}}, "'m'", id="empty-reason"
        ),
        pytest.param({"message": "m", "data": "oops"}, "'m'", id="data-not-a-dict"),
        pytest.param({"code": 1}, "'TrueNAS returned an RPC error'", id="default"),
        pytest.param("plain", "'plain'", id="non-dict"),
    ],
)
def test_error_for_log_selects_the_reason(error: object, expected: str) -> None:
    assert str(error_for_log(error)) == expected


def test_error_for_log_bounds_the_text() -> None:
    assert len(str(error_for_log({"message": "x" * 5000}))) == 500
    assert len(str(error_for_log(["y"] * 5000))) == 500


def test_build_call_error_keeps_a_non_dict_error_that_has_no_str() -> None:
    """A list nested past the recursion limit has no ``str()``; the error that
    reports it must still be built, with a placeholder as its text."""
    nested: list = []
    for _ in range(sys.getrecursionlimit() * 100):
        nested = [nested]
    error = build_call_error(nested)
    assert isinstance(error, TrueNASCallError)
    assert str(error) == "<unrepresentable list: RecursionError>"


@pytest.mark.parametrize("value", [None, 7, ["a", 1], 1.5, True])
def test_build_call_error_reads_a_json_value_as_before(value: object) -> None:
    assert str(build_call_error(value)) == str(value)


@pytest.mark.parametrize("field", ["message", "reason"])
def test_build_call_error_keeps_a_non_string_message_or_reason_printable(
    field: str,
) -> None:
    """A nested list as ``message`` or ``data.reason`` has no ``str()``; the
    exception built from it must still print, with a placeholder as its text."""
    nested: list = []
    for _ in range(sys.getrecursionlimit() * 100):
        nested = [nested]
    if field == "message":
        error: dict = {"code": -32001, "message": nested}
    else:
        error = {"code": -32001, "message": "m", "data": {"reason": nested}}
    built = build_call_error(error)
    assert str(built) == "<unrepresentable list: RecursionError>"
    assert built.code == -32001


def test_build_call_error_reads_a_non_string_message_as_text() -> None:
    assert str(build_call_error({"message": 42})) == "42"
    assert str(build_call_error({"message": "boom"})) == "boom"
