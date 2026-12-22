"""Classification of low-level connection exceptions into typed errors.

Kept separate from client.py so the (string-matching) fallback heuristics can
be unit-tested in isolation from the WebSocket I/O.
"""

from __future__ import annotations

import errno
import socket
import ssl
from typing import Any

from websockets.exceptions import InvalidStatus

from ._logtext import LazyRepr, log_repr
from .exceptions import (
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

_REDIRECT_STATUS_CODES = {301, 302, 303, 307, 308}
_AUTH_REJECTED_STATUS_CODES = {401, 403}
_JSONRPC_METHOD_NOT_FOUND = -32601
_ERRNAME_NO_METHOD = "ENOMETHOD"
_DEFAULT_ERROR_TEXT = "TrueNAS returned an RPC error"
ERROR_LOG_LIMIT = 500


def _status_code(exc: BaseException) -> int | None:
    """Extract an HTTP status code from a ``websockets`` handshake failure."""
    return exc.response.status_code if isinstance(exc, InvalidStatus) else None


def _classify_gaierror(exc: socket.gaierror) -> TrueNASConnectionError | None:
    """Map a DNS resolution failure: permanent (unknown host) or temporary.

    Only the two codes named here are mapped. Other ``gaierror`` codes (e.g.
    ``EAI_FAIL``, ``EAI_SYSTEM``) deliberately stay ``TrueNASUnknownError``.
    """
    if exc.errno in {socket.EAI_NONAME, getattr(socket, "EAI_NODATA", None)}:
        return TrueNASHostUnknownError(str(exc))
    if exc.errno == socket.EAI_AGAIN:
        return TrueNASTemporaryDnsError(str(exc))
    return None


def _classify_by_type(exc: Exception) -> TrueNASConnectionError | None:
    if isinstance(exc, ssl.SSLCertVerificationError):
        return TrueNASCertificateVerificationError(str(exc))

    if isinstance(exc, socket.gaierror):
        return _classify_gaierror(exc)

    if isinstance(exc, ConnectionRefusedError):
        return TrueNASConnectionRefusedError(str(exc))

    if isinstance(exc, TimeoutError):
        return TrueNASHandshakeTimeoutError(str(exc))

    if isinstance(exc, OSError) and exc.errno is not None:
        if exc.errno == errno.ECONNREFUSED:
            return TrueNASConnectionRefusedError(str(exc))
        if exc.errno == errno.ETIMEDOUT:
            return TrueNASHandshakeTimeoutError(str(exc))
        if exc.errno == getattr(errno, "EHOSTUNREACH", None):
            return TrueNASConnectionRefusedError(str(exc))

    return None


def _classify_by_status_code(exc: Exception) -> TrueNASConnectionError | None:
    status_code = _status_code(exc)
    is_redirect_or_denied = (
        status_code in _REDIRECT_STATUS_CODES
        or status_code in _AUTH_REJECTED_STATUS_CODES
    )
    if is_redirect_or_denied:
        # A redirect or an auth rejection at the handshake means something
        # other than TrueNAS answered: typically a reverse proxy / SSO portal
        # (e.g. Cloudflare Access) that intercepts the request before it ever
        # reaches TrueNAS. TrueNAS itself upgrades the WebSocket regardless of
        # API key validity and only checks the key afterwards during login.
        return TrueNASProxyInterceptedError(str(exc))
    return TrueNASEndpointNotFoundError(str(exc)) if status_code == 404 else None


# WARNING: deliberately bound to specific text fragments from the websockets/
# ssl/socket stacks as a last-resort fallback when no structured information
# (exception type, HTTP status code) is available. Changes in library
# versions or message localization can break this matching; prefer adding a
# type- or status-code-based rule above when possible.
_TEXT_FRAGMENT_RULES: tuple[tuple[str, type[TrueNASConnectionError]], ...] = (
    ("certificate_verify_failed", TrueNASCertificateVerificationError),
    ("plain http request was sent to https port", TrueNASHttpSchemeError),
    ("tlsv1_unrecognized_name", TrueNASUnsupportedTlsVersionError),
    ("no websocket upgrade", TrueNASWebSocketUnsupportedError),
    ("connection refused", TrueNASConnectionRefusedError),
    ("no route to host", TrueNASConnectionRefusedError),
    ("timed out while waiting for handshake response", TrueNASHandshakeTimeoutError),
)


def _classify_by_text(exc: Exception) -> TrueNASConnectionError | None:
    normalized = str(exc).strip().lower()
    return next(
        (
            error_cls(str(exc))
            for fragment, error_cls in _TEXT_FRAGMENT_RULES
            if fragment in normalized
        ),
        None,
    )


def classify_connect_exception(exc: Exception) -> TrueNASConnectionError:
    """Classify a connection-setup exception into a typed aiotruenas error."""
    for classifier in (_classify_by_type, _classify_by_status_code, _classify_by_text):
        error = classifier(exc)
        if error is not None:
            return error
    return TrueNASUnknownError(str(exc) or type(exc).__name__)


def is_method_not_found(error: TrueNASCallError) -> bool:
    """Whether TrueNAS answered that the called method does not exist.

    Real servers answer an unknown method with JSON-RPC ``-32601`` and no
    ``data``/``errname`` (measured on 25.10.8), so the ``ENOMETHOD`` errname
    alone would never match.
    """
    return (
        error.errname == _ERRNAME_NO_METHOD or error.code == _JSONRPC_METHOD_NOT_FOUND
    )


def error_for_log(error: Any) -> LazyRepr:
    """The part of a JSON-RPC ``error`` object worth logging, as a log argument.

    A dict error is cut down to what `build_call_error` would use as the text
    (``data.reason``, else ``message``): the rest (``data.trace`` with the
    server's frames, ``extra``) can be large or internal and does not belong
    in a local log. Any other shape is logged as it is. Either way the value
    is turned into a bounded ``repr`` only when logging formats the record,
    and no exception is built from it (``str()`` of a deeply nested list
    would raise).
    """
    if not isinstance(error, dict):
        return LazyRepr(error, limit=ERROR_LOG_LIMIT)
    data = error.get("data")
    reason = data.get("reason") if isinstance(data, dict) else None
    text = reason or error.get("message") or _DEFAULT_ERROR_TEXT
    return LazyRepr(text, limit=ERROR_LOG_LIMIT)


def build_call_error(error: Any) -> TrueNASCallError:
    """Build a `TrueNASCallError` from a JSON-RPC ``error`` object."""
    if not isinstance(error, dict):
        # Not str(): it raises for a value nested past the recursion limit. A
        # JSON value reads the same either way, except a str, kept as it is.
        return TrueNASCallError(error if isinstance(error, str) else log_repr(error))

    code = error.get("code")
    message = error.get("message")
    data = error.get("data")
    errname = reason = None
    if isinstance(data, dict):
        errname = data.get("errname")
        reason = data.get("reason")

    text = reason or message or _DEFAULT_ERROR_TEXT
    if not isinstance(text, str):
        # The server sent a non-string reason or message: keep it out of the
        # exception's text as a value, as str() of one nested past the
        # recursion limit would raise when the exception is printed.
        text = log_repr(text)
    return TrueNASCallError(text, code=code, errname=errname, reason=reason, data=data)
