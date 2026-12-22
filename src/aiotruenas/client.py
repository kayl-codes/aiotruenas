"""Asyncio-native JSON-RPC 2.0 WebSocket client for TrueNAS."""

from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import json
import logging
import ssl
import unicodedata
from collections.abc import Callable
from typing import Any, Self, TypeIs

from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import (
    ConnectionClosed,
    ConnectionClosedOK,
    WebSocketException,
)
from websockets.frames import CloseCode, Frame
from websockets.protocol import State

from ._errors import (
    ERROR_LOG_LIMIT,
    build_call_error,
    classify_connect_exception,
    error_for_log,
    is_method_not_found,
)
from ._logtext import LazyRepr, log_repr
from .exceptions import (
    TrueNASAuthenticationError,
    TrueNASCallError,
    TrueNASCallTimeoutError,
    TrueNASConnectionClosedError,
    TrueNASConnectionError,
    TrueNASError,
    TrueNASMalformedResponseError,
    _ConnectionLostBeforeCallError,
)

_LOGGER = logging.getLogger(__name__)

#: Matches ``QUERY_TIMEOUT`` in the synchronous HA-side client.
DEFAULT_QUERY_TIMEOUT = 30.0

#: TrueNAS may briefly hold a connection slot open after a clean disconnect
#: (e.g. during an integration reload); one retry after this delay reliably
#: lets it finish internal cleanup before accepting a new connection.
_HANDSHAKE_RETRY_DELAY = 5.0

_OPEN_TIMEOUT = 10.0
_PING_INTERVAL = 20.0
_MAX_MESSAGE_SIZE = 16 * 1024 * 1024

_JOB_TERMINAL_STATES = {"SUCCESS", "FAILED", "ABORTED"}
_JOB_POLL_INTERVAL = 1.0
#: How many consecutive empty core.get_jobs lookups to tolerate before
#: concluding the job id will never appear (e.g. a stale/pruned id) and
#: raising instead of polling forever.
_JOB_MISSING_RETRY_LIMIT = 5

_JSONRPC_VERSION = "2.0"
_KEY_ERROR = "error"
_KEY_RESULT = "result"
_KEY_METHOD = "method"
_CLOSED_BY_CLIENT = "connection closed by the client"
_SET_OPTIONS = "core.set_options"
_PRIVATE_METHODS_OPTION = {"private_methods": True}

#: Deprecated in TrueNAS 26 and scheduled for removal; used only when the
#: username is not known yet.
_LOGIN_LEGACY = "auth.login_with_api_key"
_LOGIN_EX = "auth.login_ex"
_AUTH_ME = "auth.me"
_WHAT_LOGIN = "login"
#: ``auth.login_ex`` answers a failed login with a normal result whose
#: ``response_type`` says why, not with a JSON-RPC error.
_LOGIN_EX_SUCCESS = "SUCCESS"
_LOGIN_EX_REDIRECT = "REDIRECT"
_LOGIN_EX_AUTH_FAILURES = {
    "AUTH_ERR": "TrueNAS rejected the API key or the username",
    "EXPIRED": "the TrueNAS API key has expired",
    "OTP_REQUIRED": (
        "TrueNAS asks for a one-time password, which an API key login cannot provide"
    ),
}


class _SubscriptionTerminator:
    """Sentinel used to signal teardown/unsubscribe on subscription queues."""

    __slots__ = ()


#: Internal singleton sentinel injected into subscription queues on teardown
#: or ``unsubscribe``. Tests and internals may reference this directly; it is
#: intentionally not exported as part of the public client API.
SUBSCRIPTION_TERMINATOR = _SubscriptionTerminator()

_SubscriptionMessage = dict[str, Any] | _SubscriptionTerminator


def _normalize_params(params: list | dict | None) -> list | dict:
    """Match the sync client's ``query()`` normalization: bare values wrap in a list."""
    if params is None:
        return []
    return params if isinstance(params, list) else [params]


#: websockets logs every frame at DEBUG, and ``Frame.MAX_LOG_SIZE`` (the
#: ``WEBSOCKETS_MAX_LOG_SIZE`` environment variable, default 75) decides how
#: much of a text frame that shows: by default the first 48 and the last 24
#: characters. A login request carries the API key, so two layers keep it out:
#:
#: * ``_HideLoginFrames`` replaces any logged login frame by a placeholder, for
#:   every log size (0 or a huge value included). It sits on the logger of the
#:   client's connections, ``_WEBSOCKETS_LOGGER_NAME``, which
#:   ``_websockets_logger`` creates on the first connection, like websockets
#:   creates its own: created at import, a ``logging.config.dictConfig`` run
#:   afterwards (``disable_existing_loggers`` defaults to true) would disable it.
#:   A ``dictConfig`` run after that first connection can still disable it; the
#:   connection then logs no frames at all, which is safe as well. A logger is
#:   not disabled with its parent, so the filter also drops every record while
#:   ``websockets.client`` or another ancestor is disabled, whenever that
#:   happens (before or after the connection opens).
#: * ``_secret_frame`` pads the params of a login request with whitespace, so
#:   that for sizes up to ``_FRAME_PADDING_CAP`` no character of them falls into
#:   the logged head or tail even if the filter did not recognise the frame.
_WEBSOCKETS_LOGGER_NAME = "websockets.client.aiotruenas"
_LOGIN_FRAME_MARKER = b"auth.login"
#: The method sits in the first bytes of every request this client builds.
_LOGIN_FRAME_HEAD = 256
_LOGIN_FRAME_PLACEHOLDER = "TEXT '<login request hidden>'"
_FRAME_PADDING_MIN = 64
#: TrueNAS closes a connection that has not logged in yet when it sends a message
#: over 8 kB (close code 1007, "Anonymous connection max message length is 8 kB",
#: seen live with a 65 kB login frame). Two paddings of this size keep a login
#: frame at about 4 kB, however large ``WEBSOCKETS_MAX_LOG_SIZE`` is.
_FRAME_PADDING_CAP = 2048


def _is_login_frame(value: object) -> bool:
    """Whether ``value`` is a logged frame that carries a login request.

    A frame whose data cannot be read counts as a login frame: a logging filter
    must not raise (it would break the send or the parser), and hiding too much
    is safe.
    """
    if isinstance(value, str):
        # A websockets version that logs the frame already formatted.
        return _LOGIN_FRAME_MARKER.decode() in value[:_LOGIN_FRAME_HEAD]
    if not isinstance(value, Frame):
        return False
    try:
        return _LOGIN_FRAME_MARKER in bytes(value.data[:_LOGIN_FRAME_HEAD])
    except (TypeError, ValueError):
        return True


def _ancestor_disabled(logger: logging.Logger) -> bool:
    """Whether any logger above ``logger`` is disabled."""
    node = logger.parent
    while node is not None:
        if node.disabled:
            return True
        node = node.parent
    return False


class _HideLoginFrames(logging.Filter):
    """Replace a logged login frame (it carries the API key) by a placeholder.

    Also drops every record while an ancestor logger is disabled: the disabled
    flag of a logger does not reach its children.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        if _ancestor_disabled(logging.getLogger(_WEBSOCKETS_LOGGER_NAME)):
            return False
        if isinstance(record.args, tuple):
            record.args = tuple(
                _LOGIN_FRAME_PLACEHOLDER if _is_login_frame(arg) else arg
                for arg in record.args
            )
        return True


_HIDE_LOGIN_FRAMES = _HideLoginFrames()


def _websockets_logger() -> logging.Logger:
    """Return the logger for the client's connections, with its filter attached."""
    logger = logging.getLogger(_WEBSOCKETS_LOGGER_NAME)
    logger.addFilter(_HIDE_LOGIN_FRAMES)  # a no-op once attached
    return logger


def _is_unaddressed_error(message: dict[str, Any]) -> bool:
    """Return whether ``message`` is a JSON-RPC error reply with ``"id": null``.

    A notification has a ``method``; a reply has none. Only an ``error`` reply
    whose ``id`` is explicitly ``null`` counts, not one without an ``id``.
    """
    return (
        "id" in message
        and message["id"] is None
        and _KEY_METHOD not in message
        and bool(message.get(_KEY_ERROR))
    )


def _secret_frame(rpc_id: int, method: str, params: list) -> str:
    """Serialize a request whose params carry the API key.

    The params array is padded with whitespace (insignificant in JSON), so
    neither the head nor the tail that websockets logs at DEBUG can hold a
    character of the key, for ``Frame.MAX_LOG_SIZE`` from 1 up to
    ``_FRAME_PADDING_CAP``. Outside that range ``_HideLoginFrames`` is what
    keeps the key out of the log. Never log the result.
    """
    if not isinstance(params, list):
        raise TypeError("the params of a secret frame must be a list")
    head = json.dumps({"jsonrpc": _JSONRPC_VERSION, "id": rpc_id, "method": method})
    items = json.dumps(params)[1:-1]
    size = min(max(_FRAME_PADDING_MIN, Frame.MAX_LOG_SIZE), _FRAME_PADDING_CAP)
    pad = " " * size
    return f'{head[:-1]}, "params": [{pad}{items}{pad}]}}'


def _check_login_ex_result(result: Any) -> None:
    """Raise unless ``result`` is a successful ``auth.login_ex`` answer."""
    response_type = result.get("response_type") if isinstance(result, dict) else None
    if not isinstance(response_type, str):
        raise TrueNASMalformedResponseError(
            f"response for {_LOGIN_EX!r} has no response_type"
        )
    if response_type == _LOGIN_EX_SUCCESS:
        return
    if (message := _LOGIN_EX_AUTH_FAILURES.get(response_type)) is not None:
        raise TrueNASAuthenticationError(message)
    if response_type == _LOGIN_EX_REDIRECT:
        # Only on HA (dual-controller) systems: the standby controller sends
        # the client to the active one.
        raise TrueNASConnectionError(
            "TrueNAS redirected the login to another controller "
            f"({log_repr(result.get('urls'))}); connect to the active controller"
        )
    raise TrueNASMalformedResponseError(
        f"unexpected response_type {response_type!r} from {_LOGIN_EX!r}"
    )


#: Characters a zone id may not have: they delimit the parts of a URL.
_ZONE_ID_RESERVED_CHARS = "[]#?@/:%"

#: Characters a host that is not an IPv6 literal may not have: brackets belong
#: only around an IPv6 address, and ``#``, ``?`` and ``@`` would end the host
#: in a URL (``u:p@evil.example`` connects to ``evil.example``).
_HOST_RESERVED_CHARS = "[]#?@ "


def _url_host(host: str) -> str:
    """Return ``host`` as it goes into a URL: an IPv6 literal gets its brackets.

    Only text that parses as an IPv6 address (a zone id such as ``%eth0``
    included) is bracketed. A name with a colon in it (``"nas:8443"``) is left
    alone, as is a host that already has its brackets. A host that is not an
    IPv6 literal may not be empty or have a space or any of ``[]#?@``, also as
    a look-alike that Unicode folds into one (``"nas.local?x"``,
    ``"user:key@evil.example"``, ``"[fe80::1]%eth0"``, ``"[::1]:8443"``):
    ``ValueError``, as the URL would otherwise name another host or fail only
    in :meth:`connect`. The message does not repeat the host, which may carry
    a key.

    The address is parsed without its zone id, which is checked here:
    ``ipaddress`` takes any text as a zone id, but one with a character such as
    ``]``, ``#``, ``?``, ``@`` or a space cannot sit inside the brackets of a
    URL. An empty zone id (``"fe80::1%"``) is no use either. Such a host, with
    or without brackets, raises ``ValueError`` instead of failing later in
    :meth:`TrueNASClient.connect`. Any other printable ASCII character is
    accepted (``eth0``, ``br-lan``, ``eth0.100``, ``12``, ``a+b``): Linux
    allows all of them in an interface name except ``/``, ``:`` and white
    space, and ``%`` (escaped as ``%25`` in a URL, RFC 6874) is not supported.
    """
    bracketed = host.startswith("[") and host.endswith("]")
    address, has_zone, zone_id = (host[1:-1] if bracketed else host).partition("%")
    try:
        ipaddress.IPv6Address(address)
    except ValueError:
        # NFKC: urllib turns a fullwidth "＠" into "@" and rejects the URL.
        if not host or any(
            c in _HOST_RESERVED_CHARS for c in unicodedata.normalize("NFKC", host)
        ):
            # The value is left out of the message: it may be "user:key@host".
            raise ValueError(
                "Invalid host value. It is not a valid IPv6 address, and a hostname "
                "or an IPv4 address may not be empty or have a space or any of "
                f"'{_HOST_RESERVED_CHARS.strip()}' (brackets belong only around an "
                "IPv6 address, and the port goes in the 'port' argument)"
            ) from None
        return host
    if has_zone and not (
        zone_id
        and all("!" <= c <= "~" and c not in _ZONE_ID_RESERVED_CHARS for c in zone_id)
    ):
        raise ValueError(
            "Invalid host value. The zone id of an IPv6 address must not be empty "
            "and may only have printable ASCII characters other than spaces and "
            f"'{_ZONE_ID_RESERVED_CHARS}'"
        )
    return host if bracketed else f"[{host}]"


def _is_clean_server_close(exc: BaseException) -> bool:
    """Whether the server closed normally: 1000, or 1001 (going away, a reboot)."""
    if isinstance(exc, ConnectionClosedOK):
        return True
    return (
        isinstance(exc, ConnectionClosed)
        and exc.rcvd is not None
        and exc.rcvd.code == CloseCode.GOING_AWAY
    )


def _close_detail(exc: BaseException) -> str | None:
    """Return what a closed connection says about why: a code name or the reason.

    Reads ``exc.rcvd`` (the close frame the server sent), as ``ConnectionClosed.code``
    and ``.reason`` are deprecated. Without a received frame the closure was
    abnormal; a code that has a name (a ``CloseCode``) is reported by that name,
    any other code by the reason the server gave. Any other error gives its
    ``reason`` attribute if it has one (``ssl.SSLError`` does), else ``None``.
    """
    if not isinstance(exc, ConnectionClosed):
        return getattr(exc, "reason", None) or None
    rcvd = exc.rcvd
    code = CloseCode.ABNORMAL_CLOSURE if rcvd is None else rcvd.code
    return getattr(code, "name", None) or (rcvd.reason if rcvd else "") or None


class TrueNASClient:
    """A connection to a single TrueNAS instance's JSON-RPC 2.0 WebSocket API."""

    #: Backwards-compatible alias for :data:`SUBSCRIPTION_TERMINATOR`. External
    #: code should treat this as an internal constant; it may be removed in a
    #: future release.
    _QUEUE_TERMINATOR = SUBSCRIPTION_TERMINATOR

    def __init__(
        self,
        host: str,
        api_key: str,
        *,
        verify_ssl: bool = True,
        use_tls: bool = True,
        port: int | None = None,
        query_timeout: float = DEFAULT_QUERY_TIMEOUT,
        username: str | None = None,
    ) -> None:
        """Initialize the client (no I/O happens until :meth:`connect`).

        ``host`` must be a bare hostname or IP address, without scheme or
        path (e.g. ``"truenas.local"``), to avoid building a malformed
        WebSocket URL. An IPv6 literal (``"::1"``, ``"fe80::1%eth0"``) may be
        given with or without brackets; the client brackets it in the URL. A
        zone id may not be empty and may only have printable ASCII characters
        other than spaces and ``[]#?@/:%``, anything else raises
        ``ValueError``. A host with a control character (a newline, a
        tab, ...) raises
        ``ValueError`` too: the host appears in log lines, where a newline
        would start a forged entry. So does a hostname or IPv4 address with a
        space or one of ``[]#?@``: it would name another host in the URL or
        fail only in :meth:`connect`.

        ``username`` is the TrueNAS user that owns ``api_key``. With it, the
        login uses ``auth.login_ex`` (mechanism ``API_KEY_PLAIN``), which
        TrueNAS keeps supporting. Without it (``None`` or empty), the client
        logs in with the deprecated ``auth.login_with_api_key`` and then asks
        ``auth.me`` for the key's owner; see :attr:`username`.
        """
        if "://" in host or "/" in host:
            raise ValueError(
                "Invalid host value. Expected a bare hostname or IP address "
                'without scheme or path (for example, "truenas.local" or "192.168.1.1")'
            )
        if not host.isprintable():
            raise ValueError(
                "Invalid host value. Expected a bare hostname or IP address "
                "without control characters"
            )

        self._host = host
        self._api_key = api_key
        self._username = username or None
        self._verify_ssl = verify_ssl
        self._use_tls = use_tls
        self._query_timeout = query_timeout

        scheme = "wss" if use_tls else "ws"
        url_host = _url_host(host)
        netloc = url_host if port is None else f"{url_host}:{port}"
        self._url = f"{scheme}://{netloc}/api/current"

        self._ssl_context: ssl.SSLContext | None = None
        self._ws: ClientConnection | None = None
        # Why the socket was lost without close() (server close, read error,
        # failed call), or None. While set, calls made while disconnected report
        # a closed connection with this reason instead of "not connected".
        self._lost_reason: str | None = None
        self._lock = asyncio.Lock()
        self._next_id_value = 1
        self._pending_calls: dict[int, asyncio.Future[dict[str, Any]]] = {}
        # Run by the reader under the lock when the reply of that pending call
        # is routed, before any later message of the connection.
        self._reply_hooks: dict[int, Callable[[dict[str, Any]], None]] = {}
        self._subscriptions: dict[str, asyncio.Queue[_SubscriptionMessage]] = {}
        self._subscription_events: dict[str, str] = {}
        self._reader_task: asyncio.Task[None] | None = None
        # Set by enable_private_methods(); TrueNAS keeps connection options
        # per connection, so connect() re-sends the option after every login.
        self._private_methods = False
        # The connection the option was last sent on, so that repeated
        # enable_private_methods() calls send it once per connection.
        self._private_methods_ws: ClientConnection | None = None
        # Makes concurrent enable_private_methods() calls wait for the request
        # in flight, so none returns before the option is in effect.
        self._private_methods_lock = asyncio.Lock()
        self._private_methods_warned = False

    @property
    def connected(self) -> bool:
        """Whether a WebSocket connection is currently established and logged in."""
        return self._ws is not None

    @property
    def username(self) -> str | None:
        """The TrueNAS user that owns the API key, if known.

        The ``username`` passed to the client, or the owner that ``auth.me``
        reported after a login without one (``None`` until then, or if that
        lookup failed). Once known, every later :meth:`connect` logs in with
        ``auth.login_ex``, so callers can store it and pass it next time.
        """
        return self._username

    def _next_id(self) -> int:
        rpc_id = self._next_id_value
        self._next_id_value += 1
        return rpc_id

    def _build_ssl_context(self, *, quiet: bool = False) -> ssl.SSLContext:
        context = ssl.create_default_context()  # noqa: S4423
        if not self._verify_ssl:
            # Insecure configuration, opt-in only: disables certificate and
            # hostname verification. Only safe on trusted (e.g. local) networks
            # -- vulnerable to MITM otherwise.
            log = _LOGGER.debug if quiet else _LOGGER.warning
            log(
                "TrueNASClient configured with verify_ssl=False for '%s'. "
                "This disables TLS certificate verification and hostname "
                "checking and should only be used in trusted environments.",
                self._host,
            )
            context.check_hostname = False
            context.verify_mode = ssl.CERT_NONE
        return context

    async def _get_ssl_context(self, *, quiet: bool = False) -> ssl.SSLContext:
        if self._ssl_context is None:
            # ssl.create_default_context() loads system certs (blocking).
            self._ssl_context = await asyncio.to_thread(
                self._build_ssl_context, quiet=quiet
            )
        return self._ssl_context

    async def _open_websocket(self, *, quiet: bool = False) -> ClientConnection:
        """Open the WebSocket, retrying once after a delay on handshake timeout."""
        kwargs: dict[str, Any] = {
            "max_size": _MAX_MESSAGE_SIZE,
            "ping_interval": _PING_INTERVAL,
            "open_timeout": _OPEN_TIMEOUT,
            "logger": _websockets_logger(),
        }
        if self._use_tls:
            kwargs["ssl"] = await self._get_ssl_context(quiet=quiet)

        for attempt in range(2):
            try:
                return await connect(self._url, **kwargs)
            except TimeoutError as exc:
                if attempt == 0:
                    _LOGGER.debug(
                        "TrueNAS %s: handshake timed out on first attempt; "
                        "retrying in %.0fs",
                        self._host,
                        _HANDSHAKE_RETRY_DELAY,
                    )
                    await asyncio.sleep(_HANDSHAKE_RETRY_DELAY)
                    continue
                raise classify_connect_exception(exc) from exc
            except (OSError, WebSocketException) as exc:
                raise classify_connect_exception(exc) from exc
        raise AssertionError("unreachable: the last attempt returns or raises")

    async def _await_response(
        self, ws: ClientConnection, rpc_id: int
    ) -> dict[str, Any]:
        """Wait for the JSON-RPC response matching ``rpc_id``.

        Any message with a different (or missing) ``id`` is an unsolicited
        server notification/event and is silently skipped. The one exception
        is an error reply with ``"id": null``: JSON-RPC 2.0 uses it when the
        server cannot tell which request failed. Only one request is in
        flight here, so it can only be the answer to ``rpc_id``. Skipping it
        would turn a clear error into a timeout. The caller is expected to
        bound this with ``asyncio.timeout()``.
        """
        while True:
            message = await ws.recv()
            if not isinstance(message, str):
                continue
            try:
                candidate = json.loads(message)
            except json.JSONDecodeError:
                continue
            if not isinstance(candidate, dict):
                continue
            if candidate.get("id") == rpc_id or _is_unaddressed_error(candidate):
                return candidate

    async def _request_before_reader(
        self,
        ws: ClientConnection,
        method: str,
        params: list,
        *,
        what: str,
        secret: bool = False,
    ) -> dict[str, Any]:
        """Send one request on ``ws`` and wait for its raw reply.

        Only for ``connect()``, before the reader of ``ws`` runs: nothing
        routes replies yet, and a lost connection counts as lost at login.
        ``secret=True`` is for a request whose params carry the API key: its
        frame is padded (see :func:`_secret_frame`), and websockets' DEBUG
        frame log hides it anyway (see ``_HideLoginFrames``).
        """
        rpc_id = self._next_id()
        if secret:
            frame = _secret_frame(rpc_id, method, params)
        else:
            frame = json.dumps(
                {
                    "jsonrpc": _JSONRPC_VERSION,
                    "id": rpc_id,
                    "method": method,
                    "params": params,
                }
            )
        try:
            await ws.send(frame)
            async with asyncio.timeout(self._query_timeout):
                return await self._await_response(ws, rpc_id)
        except TimeoutError as exc:
            raise TrueNASCallTimeoutError(
                f"timed out while waiting for {what} response"
            ) from exc
        except (ConnectionClosed, OSError, WebSocketException) as exc:
            raise TrueNASConnectionClosedError(str(exc), phase="login") from exc

    async def _login(self, ws: ClientConnection) -> None:
        """Log in on ``ws``: ``auth.login_ex`` if the username is known.

        Otherwise log in the legacy way and learn the username from
        ``auth.me``, so later logins of this client use ``auth.login_ex``.
        """
        if self._username is not None:
            await self._login_ex(ws, self._username)
            return
        await self._login_legacy(ws)
        self._username = await self._fetch_key_owner(ws)

    async def _login_ex(self, ws: ClientConnection, username: str) -> None:
        # Never log this payload: it carries the API key. The secret frame
        # keeps it out of websockets' DEBUG frame log (see _secret_frame).
        login_data = {
            "api_key": self._api_key,
            "username": username,
            "mechanism": "API_KEY_PLAIN",
        }
        response = await self._request_before_reader(
            ws, _LOGIN_EX, [login_data], what=_WHAT_LOGIN, secret=True
        )
        if response.get(_KEY_ERROR):
            raise build_call_error(response[_KEY_ERROR])
        _check_login_ex_result(response.get(_KEY_RESULT))

    async def _login_legacy(self, ws: ClientConnection) -> None:
        response = await self._request_before_reader(
            ws, _LOGIN_LEGACY, [self._api_key], what=_WHAT_LOGIN, secret=True
        )
        if response.get(_KEY_ERROR):
            error = build_call_error(response[_KEY_ERROR])
            if is_method_not_found(error):
                raise TrueNASAuthenticationError(
                    f"this TrueNAS version no longer offers {_LOGIN_LEGACY!r}; "
                    "pass the username that owns the API key to log in "
                    f"with {_LOGIN_EX!r}"
                ) from error
            raise error

        if response.get(_KEY_RESULT) is not True:
            raise TrueNASAuthenticationError("TrueNAS rejected the API key")

    async def _fetch_key_owner(self, ws: ClientConnection) -> str | None:
        """Return the owner of the API key ``ws`` is logged in with, if known.

        An error reply or an answer without ``pw_name`` leaves the username
        unknown (logged at DEBUG): the login itself succeeded. A timeout or a
        lost connection raises like the login does.
        """
        response = await self._request_before_reader(ws, _AUTH_ME, [], what=_AUTH_ME)
        reason: object
        if response.get(_KEY_ERROR):
            # The error is server data of any shape: log its reason as a repr,
            # without first building an exception from it (``str()`` of a
            # deeply nested list would raise and abort the login).
            reason = error_for_log(response[_KEY_ERROR])
        else:
            result = response.get(_KEY_RESULT)
            owner = result.get("pw_name") if isinstance(result, dict) else None
            if isinstance(owner, str) and owner:
                return owner
            reason = "the reply has no pw_name"
        _LOGGER.debug(
            "TrueNAS %s: could not determine the API key's owner via %s (%s); "
            "the next login uses %s again",
            self._host,
            _AUTH_ME,
            reason,
            _LOGIN_LEGACY,
        )
        return None

    async def _send_private_methods_option(self, ws: ClientConnection) -> None:
        """Re-enable private methods on ``ws`` right after its login."""
        response = await self._request_before_reader(
            ws, _SET_OPTIONS, [_PRIVATE_METHODS_OPTION], what=_SET_OPTIONS
        )
        if response.get(_KEY_ERROR):
            self._log_private_methods_failure(error_for_log(response[_KEY_ERROR]))
        elif _KEY_RESULT not in response:
            self._log_private_methods_failure(
                LazyRepr(
                    TrueNASMalformedResponseError(
                        f"response for {_SET_OPTIONS!r} has no result"
                    )
                )
            )

    def _log_private_methods_failure(self, err: LazyRepr) -> None:
        """Log a rejected ``core.set_options`` once as a warning, then at DEBUG.

        ``err`` is the server's error reason (`error_for_log`) or an exception
        the client built, wrapped in `LazyRepr`. It is only logged.
        """
        log = _LOGGER.debug if self._private_methods_warned else _LOGGER.warning
        self._private_methods_warned = True
        log(
            "TrueNAS %s: could not enable private methods (%s); private "
            "methods still work, but TrueNAS logs a warning for each call",
            self._host,
            err,
        )

    async def _read_loop(self, ws: ClientConnection) -> None:
        """Background reader that routes the messages of ``ws``."""
        disconnect_cause: BaseException | None = None
        try:
            while True:
                message, cause = await self._receive_message(ws)
                if message is None:
                    disconnect_cause = cause
                    break

                candidate = self._parse_message(message)
                if candidate is None:
                    continue

                await self._route_message(ws, candidate)
        except (ConnectionClosed, OSError, WebSocketException):
            pass
        except Exception as exc:
            _LOGGER.exception("Unexpected error in websocket read loop")
            disconnect_cause = exc
        finally:
            await self._teardown_connection(ws, cause=disconnect_cause)

    async def _receive_message(
        self,
        ws: ClientConnection,
    ) -> tuple[str | bytes | None, BaseException | None]:
        """Receive one raw websocket message.

        Returns (message, None) on success or (None, cause) on any transport
        or unexpected error.
        """
        try:
            return await ws.recv(), None
        except (OSError, WebSocketException) as exc:
            self._log_connection_closed(ws, exc)
            return None, exc
        except Exception as exc:  # noqa: BLE001
            _LOGGER.exception(
                "Unexpected error receiving message from TrueNAS websocket"
            )
            return None, exc

    def _log_connection_closed(self, ws: ClientConnection, exc: BaseException) -> None:
        """Log that ``ws`` closed, at a level that matches how it closed.

        DEBUG when the client already detached ``ws`` (its own :meth:`close`,
        or a failed call or timeout that closed it), INFO for a clean close by
        the server (e.g. a TrueNAS reboot), WARNING for anything else.
        """
        if ws is not self._ws:
            level = logging.DEBUG
        elif _is_clean_server_close(exc):
            level = logging.INFO
        else:
            level = logging.WARNING
        # The server chooses the close reason, so it is logged as a repr.
        detail = _close_detail(exc) or str(exc)
        _LOGGER.log(
            level,
            "TrueNAS websocket connection closed (%s): %s",
            exc.__class__.__name__,
            LazyRepr(detail) if detail else "no reason provided",
        )

    @staticmethod
    def _parse_message(message: str | bytes) -> dict[str, Any] | None:
        """Decode a raw websocket message into a JSON dict, or None on failure."""
        # A binary frame arrives as ``bytes``; invalid UTF-8 in it raises
        # UnicodeDecodeError rather than JSONDecodeError, and must be skipped
        # like any other undecodable frame instead of ending the connection.
        try:
            candidate = json.loads(message)
        except (json.JSONDecodeError, UnicodeDecodeError):
            _LOGGER.exception(
                "Failed to decode JSON message from TrueNAS websocket: %s",
                LazyRepr(message),
            )
            return None
        return candidate if isinstance(candidate, dict) else None

    async def _route_message(
        self, ws: ClientConnection, candidate: dict[str, Any]
    ) -> None:
        """Route a parsed JSON-RPC message of ``ws`` to its destination."""
        msg_id = candidate.get("id")
        params = candidate.get("params")

        if isinstance(msg_id, int):
            await self._handle_rpc_response(ws, msg_id, candidate)
            return

        if isinstance(msg_id, str):
            await self._handle_subscription_notification(ws, msg_id, candidate)
            return

        if _is_unaddressed_error(candidate):
            # Several calls can be pending here, so none of them can take it.
            _LOGGER.warning(
                "TrueNAS %s: error reply with a null id, which no call can be "
                "assigned to: %s",
                self._host,
                error_for_log(candidate[_KEY_ERROR]),
            )
            return

        await self._handle_collection_notification(ws, candidate, params)

    async def _handle_rpc_response(
        self, ws: ClientConnection, msg_id: int, candidate: dict[str, Any]
    ) -> None:
        """Complete a pending RPC call of ``ws`` with the response payload."""
        async with self._lock:
            # Pending calls belong to the current connection: a detach fails
            # and clears those of the old one.
            if self._ws is not ws:
                return
            future = self._pending_calls.pop(msg_id, None)
            reply_hook = self._reply_hooks.pop(msg_id, None)
            if future is None or future.done():
                # A call that timed out or was cancelled. Never log the result.
                error = candidate.get(_KEY_ERROR)
                _LOGGER.debug(
                    "TrueNAS %s: discarding the late reply to request %d (%s)",
                    self._host,
                    msg_id,
                    error_for_log(error) if error else "no error",
                )
                return
            if reply_hook is not None:
                reply_hook(candidate)
        future.set_result(candidate)

    async def _handle_subscription_notification(
        self, ws: ClientConnection, msg_id: str, candidate: dict[str, Any]
    ) -> None:
        """Push a subscription-specific notification into its queue."""
        async with self._lock:
            # Subscription ids come from the server and may repeat on a newer
            # connection, so only the current connection may deliver.
            if self._ws is not ws:
                return
            queue = self._subscriptions.get(msg_id)
        if queue is not None:
            await queue.put(candidate)

    async def _handle_collection_notification(
        self, ws: ClientConnection, candidate: dict[str, Any], params: Any
    ) -> None:
        """Route a collection-based notification to matching subscription queues."""
        notified_queues: set[asyncio.Queue[_SubscriptionMessage]] = set()

        for queue in await self._get_matching_queues(ws, candidate.get("collection")):
            notified_queues.add(queue)
            await queue.put(candidate)

        if candidate.get("method") == "collection_update" and isinstance(params, dict):
            for queue in await self._get_matching_queues(ws, params.get("collection")):
                if queue not in notified_queues:
                    notified_queues.add(queue)
                    await queue.put(candidate)

    async def _teardown_connection(
        self, ws: ClientConnection, cause: BaseException | None = None
    ) -> None:
        """Tear down the state of ``ws`` after the reader lost it.

        Does nothing if ``ws`` is no longer the current connection: close()
        already detached it, and a newer connection must stay untouched.
        """
        async with self._lock:
            if self._ws is not ws:
                return
            message = str(cause) if cause is not None else "connection lost"
            self._detach_connection_locked(message)

    def _detach_connection_locked(
        self, message: str, *, by_client: bool = False
    ) -> asyncio.Task[None] | None:
        """Clear the current connection's state and return its reader task.

        Fails every pending call with ``message`` and ends every subscription.
        ``by_client`` is True only for :meth:`close`; any other detach counts as
        a lost connection (see ``_lost_reason``).
        Caller must already hold ``self._lock``.
        """
        self._ws = None
        self._lost_reason = None if by_client else (message or "connection lost")
        self._private_methods_ws = None
        reader_task = self._reader_task
        self._reader_task = None

        for future in self._pending_calls.values():
            if not future.done():
                future.set_exception(
                    TrueNASConnectionClosedError(message, phase="disconnect")
                )
        self._pending_calls.clear()
        self._reply_hooks.clear()

        for queue in self._subscriptions.values():
            queue.put_nowait(self._QUEUE_TERMINATOR)
        self._subscriptions.clear()
        self._subscription_events.clear()
        return reader_task

    @staticmethod
    def _matches_subscription(collection: str, event_name: str) -> bool:
        """Return True if a notification collection matches a subscription."""
        if collection == event_name:
            return True
        return ":" in collection and collection.split(":", 1)[0] == event_name

    async def _get_matching_queues(
        self, ws: ClientConnection, collection: str | None
    ) -> list[asyncio.Queue[_SubscriptionMessage]]:
        """Return the queues of ``ws``'s subscriptions matching ``collection``."""
        if not isinstance(collection, str):
            return []
        async with self._lock:
            if self._ws is not ws:
                return []
            return [
                self._subscriptions[sub_id]
                for sub_id, event_name in self._subscription_events.items()
                if self._matches_subscription(collection, event_name)
            ]

    async def connect(self, *, quiet: bool = False) -> None:
        """Open the WebSocket connection and log in.

        Raises a subclass of :class:`~aiotruenas.exceptions.TrueNASError` on
        any failure. Idempotent: does nothing if already connected. Serialized
        against :meth:`call` and :meth:`close` via the same lock, so
        concurrent ``connect()`` calls cannot race and clobber ``self._ws``.
        A ``connect()`` queued behind a client-side close (:meth:`close`, or a
        call that failed, or timed out with ``close_on_timeout``) opens a fresh
        connection; it never reports the closing one as connected.

        ``quiet=True`` downgrades the ``verify_ssl=False`` warning to DEBUG,
        for callers (e.g. discovery probing) that intentionally attempt many
        expected-to-fail insecure connections.

        With a ``username``, the login is ``auth.login_ex``. Without one, it
        is the legacy ``auth.login_with_api_key`` followed by one ``auth.me``
        call that learns :attr:`username`. An ``auth.me`` error or a reply
        without ``pw_name`` is tolerated: the login still counts, the username
        stays ``None`` (reason logged at DEBUG) and the next connect uses the
        legacy login again. A timeout or a lost connection during ``auth.me``
        fails ``connect()``.

        After :meth:`enable_private_methods`, every connect re-sends that
        option right after the login (see there for its failure handling).
        """
        async with self._lock:
            if self._ws is not None:
                return

            ws = await self._open_websocket(quiet=quiet)
            try:
                await self._login(ws)
                # Read after the login: enable_private_methods() called while
                # it ran saw no connection and left sending the option to us.
                if self._private_methods:
                    await self._send_private_methods_option(ws)
            except BaseException as exc:
                # Nothing tracks this socket yet: release it on any failure,
                # and drop it outright if the login or its graceful close is
                # interrupted (cancel or any other BaseException).
                try:
                    if isinstance(exc, Exception):
                        with contextlib.suppress(WebSocketException, OSError):
                            await ws.close()
                finally:
                    ws.transport.abort()
                raise

            self._ws = ws
            if self._private_methods:
                self._private_methods_ws = ws
            self._reader_task = asyncio.create_task(self._read_loop(ws))

    async def enable_private_methods(self) -> None:
        """Allow private TrueNAS API methods (e.g. ``smb.status``) without warnings.

        TrueNAS runs a private method on any connection whose API key has the
        needed role, but logs "Private method ... called on a connection
        without private_methods enabled" to ``middlewared.log`` for each call
        unless the connection has sent ``core.set_options({"private_methods":
        True})``. This sends that option on the current connection, if any,
        and makes every later :meth:`connect` send it again right after the
        login, since TrueNAS keeps it per connection. Sent at most once per
        connection, so repeated calls are cheap.

        A server that rejects the option, or answers without a result, is
        logged (once as a warning, then at DEBUG), not raised: private methods
        keep working, only the server-side warning stays. A timeout or a lost
        connection raises like :meth:`call` does (and fails :meth:`connect`
        the same way). Concurrent calls wait for the one in flight.
        """
        self._private_methods = True
        async with self._private_methods_lock:
            ws = self._ws
            if ws is None or self._private_methods_ws is ws:
                return
            try:
                await self._call_on_connection(
                    _SET_OPTIONS, [_PRIVATE_METHODS_OPTION], expected_ws=ws
                )
            except (TrueNASCallError, TrueNASMalformedResponseError) as err:
                self._log_private_methods_failure(LazyRepr(err, limit=ERROR_LOG_LIMIT))
            # Not reached if cancelled, timed out or the connection was lost:
            # the next call on this connection sends it again.
            if self._ws is ws:
                self._private_methods_ws = ws

    async def close(self) -> None:
        """Close the WebSocket connection, if any. Safe to call repeatedly.

        The lifecycle is intentionally split around the lock:
        1. under the lock, detach the connection (pending calls fail with
           :class:`~aiotruenas.exceptions.TrueNASConnectionClosedError`,
           subscriptions end) and close the websocket, which ends the reader
        2. await the reader task outside the lock, since it takes the lock
           itself while routing messages

        The client counts as disconnected from step 1 on, so a ``connect()``
        waiting for the lock opens a fresh connection that step 2 leaves alone.
        A cancelled ``close()`` re-raises. Cancelled before it holds the lock,
        it leaves the connection untouched; cancelled later, it still aborts
        the socket and stops the reader.
        """
        ws = None
        reader_task = None
        try:
            async with self._lock:
                ws = self._ws
                if ws is None:
                    # Already lost: an explicit close() still makes the client
                    # "closed by the client", so later calls get the bare error.
                    self._lost_reason = None
                    return
                reader_task = self._detach_connection_locked(
                    _CLOSED_BY_CLIENT, by_client=True
                )
                with contextlib.suppress(WebSocketException, OSError):
                    await ws.close()
            if reader_task is not None:
                await self._await_reader(reader_task)
        finally:
            if ws is not None:
                self._release_socket(ws, reader_task)

    @staticmethod
    async def _await_reader(reader_task: asyncio.Task[None]) -> None:
        """Wait for the reader to end, tolerating only its own cancellation."""
        current = asyncio.current_task()
        # Compare against the count on entry: a caller that caught an earlier
        # cancel (e.g. ``close()`` in an ``except CancelledError`` cleanup)
        # keeps a positive count without being cancelled again here.
        cancels_before = current.cancelling() if current is not None else 0
        try:
            await reader_task
        except asyncio.CancelledError:
            if current is not None and current.cancelling() > cancels_before:
                raise

    @staticmethod
    def _release_socket(
        ws: ClientConnection, reader_task: asyncio.Task[None] | None
    ) -> None:
        """Release the socket and reader of a close() that got past the lock."""
        if reader_task is not None and not reader_task.done():
            reader_task.cancel()
        if ws.state is not State.CLOSED:
            # The closing handshake was cut short (cancelled or failed):
            # drop the transport instead of leaving the socket open.
            ws.transport.abort()

    async def _close_websocket_locked(self, ws: ClientConnection, message: str) -> None:
        """Detach and close ``ws`` if it is still the current connection.

        Detached first, like in :meth:`close`, so a ``connect()`` queued on the
        lock opens a fresh connection; other pending calls fail with
        ``message``. A call that failed on an older connection must not close
        a newer one. Caller must already hold ``self._lock``.
        """
        if self._ws is ws:
            reader_task = self._detach_connection_locked(message)
            try:
                with contextlib.suppress(WebSocketException, OSError):
                    await ws.close()
            finally:
                # Nothing tracks the detached socket and reader any more.
                self._release_socket(ws, reader_task)

    async def _close_failed_call_connection(
        self, ws: ClientConnection, message: str
    ) -> None:
        """Close ``ws`` after a failed call, even if cancelled on the way.

        A cancel while another operation holds the lock still detaches and
        releases ``ws``, then re-raises. That detach runs without the lock: it
        is synchronous and only acts while ``ws`` is current. A lock holder
        suspended meanwhile is a ``connect()`` (only runs with no current
        connection), a close that already detached, or another call sending on
        ``ws``, whose pending future the detach fails.
        """
        try:
            await self._lock.acquire()
        except asyncio.CancelledError:
            if self._ws is ws:
                self._release_socket(ws, self._detach_connection_locked(message))
            raise
        try:
            await self._close_websocket_locked(ws, message)
        finally:
            self._lock.release()

    async def call(
        self,
        method: str,
        params: list | dict | None = None,
        *,
        timeout: float | None = None,  # noqa: ASYNC109 -- deliberate public API (PROMPT.md)
        job: bool = False,
        close_on_timeout: bool = True,
    ) -> Any:
        """Call a TrueNAS JSON-RPC method and return its ``result``.

        ``params`` may be a list (passed through as-is), a dict, or a bare
        value (wrapped in a single-element list) to match TrueNAS's
        positional-params convention.

        If ``job=True``, the result is treated as a job id and polled via
        ``core.get_jobs`` until it reaches a terminal state; the job's own
        result (or error) is returned/raised instead. If a poll itself fails
        (e.g. it times out or the connection is lost), the error keeps its type
        and its message starts with ``polling job <id> failed:``; the job may
        still be running on the server.

        A call without a reply within ``timeout`` seconds (default: the client's
        query timeout) raises
        :class:`~aiotruenas.exceptions.TrueNASCallTimeoutError` and closes the
        connection, which fails every other pending call and ends every
        subscription. With ``close_on_timeout=False`` only this call fails: use
        it for a slow, non-essential request on a shared connection. The server
        may still carry the request out; its late reply is discarded (logged
        at DEBUG). A dead connection is still detected by the WebSocket
        keepalive ping, but a server that answers pings and no requests is not:
        :attr:`connected` stays true until a call with the default times out or
        you call :meth:`close`. With ``job=True`` the setting also applies to
        the ``core.get_jobs`` polls, and ``timeout`` does not.

        ``params`` that cannot be serialized to JSON raise the error from
        :func:`json.dumps` (e.g. ``TypeError``, ``ValueError``) before anything
        is sent; the connection stays usable.

        ``params`` go out as they are, so websockets' DEBUG frame log shows
        their first and last characters. Only the frames of ``auth.login*``
        methods are hidden from that log (see ``_HideLoginFrames``); do not pass
        other secrets here.
        """
        result, _ = await self._call_on_connection(
            method, params, call_timeout=timeout, close_on_timeout=close_on_timeout
        )
        if not job:
            return result
        return await self._wait_for_job(result, close_on_timeout=close_on_timeout)

    def _not_connected_error(self, method: str) -> TrueNASConnectionError:
        """The error for a call made while no connection is open.

        A client that lost its socket reports a closed connection (phase
        ``"call"``); one that was never connected, or closed it itself, keeps
        the plain "not connected" error.
        """
        if self._lost_reason is not None:
            return _ConnectionLostBeforeCallError(
                f"connection lost before {method!r} was sent: {self._lost_reason}; "
                "call connect() first"
            )
        return TrueNASConnectionError("not connected; call connect() first")

    async def _call_on_connection(
        self,
        method: str,
        params: list | dict | None,
        *,
        call_timeout: float | None = None,
        expected_ws: ClientConnection | None = None,
        on_reply: Callable[[dict[str, Any]], None] | None = None,
        close_on_timeout: bool = True,
    ) -> tuple[Any, ClientConnection]:
        """Send one request and return its ``result`` and the connection used.

        ``call_timeout`` defaults to the client's query timeout. With
        ``expected_ws``, the request is sent only on that connection: if it
        was closed or replaced meanwhile, this raises
        :class:`~aiotruenas.exceptions.TrueNASConnectionClosedError` instead.
        ``on_reply`` runs in the reader, under the lock, with the raw reply
        before this call is woken; it does not run if the call already ended.
        It must not raise: the reader has already unregistered the call.
        """
        effective_timeout = (
            self._query_timeout if call_timeout is None else call_timeout
        )

        async with self._lock:
            ws = self._ws
            if expected_ws is not None and ws is not expected_ws:
                raise TrueNASConnectionClosedError(
                    f"connection closed before {method!r} was sent", phase="call"
                )
            if ws is None:
                raise self._not_connected_error(method)

            rpc_id = self._next_id()
            # Serialized before the future is registered: params that are not
            # JSON-serializable raise TypeError/ValueError to the caller with
            # nothing left behind in _pending_calls and the connection intact.
            message = json.dumps(
                {
                    "jsonrpc": _JSONRPC_VERSION,
                    "id": rpc_id,
                    "method": method,
                    "params": _normalize_params(params),
                }
            )
            future: asyncio.Future[dict[str, Any]] = (
                asyncio.get_running_loop().create_future()
            )
            self._pending_calls[rpc_id] = future
            if on_reply is not None:
                self._reply_hooks[rpc_id] = on_reply

            send_error: Exception | None = None
            try:
                await ws.send(message)
            except (ConnectionClosed, OSError, WebSocketException) as exc:
                send_error = exc
            except BaseException:
                # Cancellation or an unexpected error from send(): nobody
                # will wait for this future, so unregister it before raising.
                self._unregister_call(rpc_id)
                raise

            if send_error is not None:
                self._unregister_call(rpc_id)
                await self._close_websocket_locked(ws, str(send_error))
                raise TrueNASConnectionClosedError(
                    str(send_error), phase="call"
                ) from send_error

        try:
            async with asyncio.timeout(effective_timeout):
                response = await future
        except TimeoutError as e:
            if close_on_timeout:
                await self._close_failed_call_connection(
                    ws, f"connection closed after {method!r} timed out"
                )
            else:
                _LOGGER.debug(
                    "TrueNAS %s: request %d (%r) timed out, connection kept",
                    self._host,
                    rpc_id,
                    method,
                )
            raise TrueNASCallTimeoutError(
                f"timed out while waiting for response to {method!r}"
            ) from e
        except (
            ConnectionClosed,
            OSError,
            WebSocketException,
        ) as exc:
            await self._close_failed_call_connection(ws, str(exc))
            raise TrueNASConnectionClosedError(str(exc), phase="call") from exc
        finally:
            # Every exit unregisters the future -- including cancellation
            # (e.g. a cancelled gather()) and a cancel while waiting for the
            # lock above -- or it would linger until a reply that may never
            # come. On success the reader has already popped it (no-op).
            self._unregister_call(rpc_id)

        if response.get(_KEY_ERROR):
            raise build_call_error(response[_KEY_ERROR])
        if _KEY_RESULT not in response:
            raise TrueNASMalformedResponseError(
                f"response for {method!r} has no result"
            )

        return response[_KEY_RESULT], ws

    def _unregister_call(self, rpc_id: int) -> None:
        """Drop the pending future and reply hook of call ``rpc_id``."""
        self._pending_calls.pop(rpc_id, None)
        self._reply_hooks.pop(rpc_id, None)

    async def _wait_for_job(self, job_id: Any, *, close_on_timeout: bool = True) -> Any:
        if not isinstance(job_id, int) or isinstance(job_id, bool):
            raise TrueNASMalformedResponseError(
                f"job=True expected an integer job id, got {log_repr(job_id)}"
            )

        missing_count = 0
        while True:
            try:
                jobs = await self.call(
                    "core.get_jobs",
                    [[["id", "=", job_id]]],
                    close_on_timeout=close_on_timeout,
                )
            except TrueNASError as exc:
                # Name the job but keep type, attributes and cause. The
                # instance belongs to this poll alone.
                exc.args = (f"polling job {job_id} failed: {exc}",)
                raise
            if jobs:
                missing_count = 0
                state = jobs[0].get("state")
                if state in _JOB_TERMINAL_STATES:
                    return self._resolve_job_result(job_id, jobs[0], state)
            else:
                missing_count += 1
                if missing_count >= _JOB_MISSING_RETRY_LIMIT:
                    raise TrueNASMalformedResponseError(
                        f"job {job_id} did not appear in core.get_jobs after "
                        f"{missing_count} attempts"
                    )
            await asyncio.sleep(_JOB_POLL_INTERVAL)

    @staticmethod
    def _resolve_job_result(job_id: int, job: dict[str, Any], state: str) -> Any:
        if state == "SUCCESS":
            return job.get(_KEY_RESULT)
        message = job.get(_KEY_ERROR) or f"job {job_id} ended with state {state}"
        raise build_call_error({"message": message})

    async def subscribe(
        self, event: str
    ) -> tuple[str, asyncio.Queue[_SubscriptionMessage]]:
        """Subscribe to a TrueNAS event and return ``(subscription_id, queue)``.

        The queue receives raw notification payloads for the event. The
        caller reads from the queue and should call :meth:`unsubscribe`
        when done. Notifications the server sends right after its reply are
        queued too: the subscription is registered as the reply is routed.

        Raises :class:`~aiotruenas.exceptions.TrueNASConnectionClosedError` if
        the connection ``core.subscribe`` ran on closes (or is replaced by a
        reconnect) before this returns: the queue would never be fed or
        ended, and the server dropped the subscription with that connection.
        """
        queue: asyncio.Queue[_SubscriptionMessage] = asyncio.Queue()
        registered: str | None = None

        def register(reply: dict[str, Any]) -> None:
            # Runs in the reader before it routes the connection's next
            # message, so a notification sent right after the reply is queued.
            nonlocal registered
            subscription_id = reply.get(_KEY_RESULT)
            if isinstance(subscription_id, str):
                self._subscriptions[subscription_id] = queue
                self._subscription_events[subscription_id] = event
                registered = subscription_id

        try:
            result, ws = await self._call_on_connection(
                "core.subscribe", [event], on_reply=register
            )
            if not isinstance(result, str):
                raise TrueNASMalformedResponseError(
                    "core.subscribe returned non-string subscription id: "
                    f"{log_repr(result)}"
                )
            if self._ws is not ws:
                # The detach already ended the queue and untracked it.
                raise TrueNASConnectionClosedError(
                    f"connection closed while subscribing to {event!r}",
                    phase="call",
                )
        except BaseException:
            # An error reply or a cancel after the reply was routed: the caller
            # never gets the queue, so untrack it. Synchronous, so a cancel
            # cannot interrupt it; no lock holder suspends while relying on
            # the tracked subscriptions.
            if registered is not None and self._subscriptions.get(registered) is queue:
                del self._subscriptions[registered]
                del self._subscription_events[registered]
            raise
        return result, queue

    async def unsubscribe(self, subscription_id: str) -> None:
        """Unsubscribe from a TrueNAS event.

        Only a subscription of the current connection is unsubscribed on the
        server. For an unknown id, or a subscription that already ended with
        its connection, this returns without a request: the server dropped
        that subscription with its connection.

        Raises :class:`~aiotruenas.exceptions.TrueNASConnectionClosedError`
        or :class:`~aiotruenas.exceptions.TrueNASCallTimeoutError` if the
        connection closes, is replaced or times out before
        ``core.unsubscribe`` is answered; the subscription has then ended
        with the connection. If the server rejects the request
        (:class:`~aiotruenas.exceptions.TrueNASCallError`), the error is
        raised and the subscription stays tracked, so the call can be
        retried; :meth:`close` ends it in any case. On every other outcome
        (success, a malformed response, cancellation), the subscription ends
        locally: the server may already have dropped it.
        """
        async with self._lock:
            if subscription_id not in self._subscriptions:
                _LOGGER.debug(
                    "Not unsubscribing %r: no subscription of the current connection",
                    subscription_id,
                )
                return
            ws = self._ws
        rejected = False
        try:
            await self._call_on_connection(
                "core.unsubscribe", [subscription_id], expected_ws=ws
            )
        except TrueNASCallError:
            rejected = True
            raise
        finally:
            if not rejected:
                await self._forget_subscription(ws, subscription_id)

    async def _forget_subscription(
        self, ws: ClientConnection | None, subscription_id: str
    ) -> None:
        """End the local subscription ``subscription_id`` while ``ws`` is current."""
        queue = None
        async with self._lock:
            # After a reconnect the id may name a newer connection's
            # subscription; the detach already ended this one.
            if self._ws is ws:
                queue = self._subscriptions.pop(subscription_id, None)
                self._subscription_events.pop(subscription_id, None)
        if queue is not None:
            queue.put_nowait(self._QUEUE_TERMINATOR)

    async def _get_subscription_queue(
        self, subscription_id: str
    ) -> asyncio.Queue[_SubscriptionMessage] | None:
        """Return the subscription queue, if it is currently tracked."""
        async with self._lock:
            return self._subscriptions.get(subscription_id)

    async def is_subscribed(self, subscription_id: str) -> bool:
        """Return True if the subscription_id is currently tracked."""
        async with self._lock:
            return subscription_id in self._subscriptions

    async def get_subscription_events(
        self, subscription_id: str, event_timeout: float | None = None
    ) -> list[dict[str, Any]]:
        """Read events from a subscription queue.

        Returns the raw notification payloads from queued WebSocket messages.

        Raises:
            KeyError: If the subscription_id is not currently tracked.
        """
        try:
            async with self._lock:
                queue = self._subscriptions[subscription_id]
        except KeyError as exc:
            raise KeyError(
                f"Unknown subscription_id {subscription_id!r}; "
                "subscription may have been torn down or never created."
            ) from exc

        events: list[dict[str, Any]] = []

        # Raceguard/pubsub note:
        # ``_QUEUE_TERMINATOR`` is a sentinel injected by teardown/unsubscribe.
        # If seen, stop draining because the queue is no longer valid.
        if event_timeout is None:
            self._drain_events(queue, events)
            return events

        try:
            async with asyncio.timeout(event_timeout):
                envelope = await queue.get()
        except TimeoutError:
            return events

        if self._is_queue_terminator(envelope):
            return events

        events.append(envelope)

        # Once the first event is received, drain any additional already-queued
        # events so callers get all available data instead of a single envelope.
        self._drain_events(queue, events)

        return events

    def _drain_events(
        self,
        queue: asyncio.Queue[_SubscriptionMessage],
        events: list[dict[str, Any]],
    ) -> None:
        while True:
            try:
                envelope = queue.get_nowait()
            except asyncio.QueueEmpty:
                break

            if self._is_queue_terminator(envelope):
                break

            events.append(envelope)

    def _is_queue_terminator(self, envelope: object) -> TypeIs[_SubscriptionTerminator]:
        """Return True if ``envelope`` is the internal queue terminator sentinel."""
        return envelope is SUBSCRIPTION_TERMINATOR

    async def __aenter__(self) -> Self:
        await self.connect()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()
