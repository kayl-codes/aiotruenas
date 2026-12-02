"""A minimal fake TrueNAS JSON-RPC 2.0 WebSocket server for tests.

Not a protocol-accurate TrueNAS reimplementation -- just enough surface
(``auth.login_with_api_key``, ``auth.login_ex``, ``auth.me``,
``core.get_jobs``, and table-driven canned
responses for arbitrary methods) to drive :class:`aiotruenas.TrueNASClient`
through its success and failure paths without a real TrueNAS instance.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import ssl
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from websockets.asyncio.server import Server, ServerConnection, serve

#: Sentinel response value: send a JSON-RPC response with neither "result"
#: nor "error", to exercise the malformed-response path.
NO_RESULT = object()

_JSONRPC_VERSION = "2.0"
_KEY_ERROR = "error"
_KEY_RESULT = "result"
_LOGIN_LEGACY = "auth.login_with_api_key"
_LOGIN_EX = "auth.login_ex"
_AUTH_ME = "auth.me"
#: As TrueNAS 25.10.8 answers an unknown method: no ``data``, so no errname.
_METHOD_NOT_FOUND_ERROR = {"code": -32601, "message": "Method does not exist"}


def _envelope(rpc_id: Any, **fields: Any) -> str:
    return json.dumps({"jsonrpc": _JSONRPC_VERSION, "id": rpc_id, **fields})


@dataclass
class RawEnvelope:
    """Send exactly these extra envelope fields, bypassing the "a dict
    containing an 'error' key means send an error" convention used for plain
    dict response values -- needed to test envelope-level edge cases like a
    falsy ``"error"`` field alongside a real ``"result"``.
    """

    fields: dict[str, Any]


@dataclass
class FakeTrueNASServer:
    valid_api_key: str = "1-valid-key"
    #: The largest message the server accepts (websockets closes with 1009 above
    #: it). TrueNAS allows 8 kB from a connection that has not logged in yet.
    max_message_size: int = 2**20
    #: The user that owns ``valid_api_key``: ``auth.login_ex`` checks it and
    #: ``auth.me`` reports it.
    api_key_owner: str = "admin"
    #: Answer ``auth.login_with_api_key`` with JSON-RPC -32601 "Method does
    #: not exist" (no data), as a TrueNAS release that removed it would.
    legacy_login_removed: bool = False
    #: Force this ``response_type`` for an otherwise valid ``auth.login_ex``
    #: (e.g. ``"EXPIRED"``).
    login_ex_response_type: str | None = None
    #: The ``login_data`` of every ``auth.login_ex`` request, in order.
    login_ex_data: list[Any] = field(default_factory=list, init=False)
    responses: dict[str, Any | Callable[[list], Any]] = field(default_factory=dict)
    job_states: dict[int, list[dict[str, Any]]] = field(default_factory=dict)
    drop_response_for: set[str] = field(default_factory=set)
    #: Answer these methods with an error reply whose ``id`` is ``null``, as
    #: JSON-RPC 2.0 prescribes when the server cannot tell which request failed.
    null_id_error_for: set[str] = field(default_factory=set)
    #: Raw text frames sent right before the reply to every login request.
    frames_before_login_reply: list[str] = field(default_factory=list)
    #: Set once a request for that method has reached the server, for tests
    #: that must not act before it did.
    request_seen: defaultdict[str, asyncio.Event] = field(
        default_factory=lambda: defaultdict(asyncio.Event), init=False
    )
    #: Every request's method, in the order the server received them.
    requests: list[str] = field(default_factory=list, init=False)
    #: Events whose ``core.subscribe`` reply is followed at once by one
    #: notification, as from an event source that sends its current state.
    notify_after_subscribe: set[str] = field(default_factory=set)
    close_on_method: set[str] = field(default_factory=set)
    close_before_login_response: bool = False
    #: Never answer the login, so a test can cancel connect() mid-login.
    hang_login: bool = False
    ssl_context: ssl.SSLContext | None = None

    host: str = "127.0.0.1"
    port: int = field(default=0, init=False)
    _server: Server | None = field(default=None, init=False, repr=False)
    _subscriptions: dict[str, dict[str, Any]] = field(
        default_factory=dict, init=False, repr=False
    )
    _connection: ServerConnection | None = field(default=None, init=False, repr=False)
    _connection_for_subscription: dict[str, ServerConnection] = field(
        default_factory=dict, init=False, repr=False
    )

    async def send_subscription_event(
        self,
        subscription_id: str,
        fields: dict[str, Any] | None = None,
        jsonrpc_notification: bool = False,
        collection_override: str | None = None,
    ) -> None:
        """Send a subscription notification to the client."""
        connection = self._connection_for_subscription.get(subscription_id)
        if connection is None:
            raise RuntimeError(
                f"No active connection for subscription {subscription_id!r}"
            )

        sub_info = self._subscriptions.get(subscription_id, {})
        event_name = (
            sub_info.get("event", "unknown")
            if isinstance(sub_info, dict)
            else "unknown"
        )

        if jsonrpc_notification:
            params_fields = fields if fields is not None else []
            if isinstance(params_fields, dict) and "fields" in params_fields:
                params_fields = params_fields["fields"]
            payload: dict[str, Any] = {
                "jsonrpc": _JSONRPC_VERSION,
                "method": "collection_update",
                "params": {
                    "msg": "added",
                    "collection": collection_override or event_name,
                    "id": subscription_id,
                    "fields": params_fields,
                },
            }
        else:
            payload = {
                "jsonrpc": _JSONRPC_VERSION,
                "msg": "added",
                "collection": event_name,
            }
            if fields is not None:
                payload |= fields
            if collection_override is not None:
                payload["collection"] = collection_override
        await connection.send(json.dumps(payload))

    async def send_reply(self, rpc_id: Any, result: Any) -> None:
        """Answer request ``rpc_id`` late, e.g. one held by ``drop_response_for``."""
        assert self._connection is not None
        await self._connection.send(_envelope(rpc_id, **{_KEY_RESULT: result}))

    async def close_connection(self) -> None:
        """Abruptly close the active client connection, simulating a server drop."""
        if self._connection is not None:
            await self._connection.close()

    async def __aenter__(self) -> FakeTrueNASServer:
        self._server = await serve(
            self._handle,
            self.host,
            0,
            ssl=self.ssl_context,
            max_size=self.max_message_size,
        )
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        assert self._server is not None
        self._server.close()
        await self._server.wait_closed()

    async def _handle(self, ws: ServerConnection) -> None:
        self._connection = ws
        try:
            async for raw in ws:
                if not isinstance(raw, str):
                    continue
                try:
                    message = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                await self._dispatch(ws, message)
        finally:
            self._connection = None
            for sub_id in list(self._connection_for_subscription):
                if self._connection_for_subscription[sub_id] is ws:
                    self._connection_for_subscription.pop(sub_id, None)
                    self._subscriptions.pop(sub_id, None)

    async def _dispatch(self, ws: ServerConnection, message: dict[str, Any]) -> None:
        method = message.get("method")
        rpc_id = message.get("id")
        params = message.get("params") or []
        self.request_seen[method].set()
        self.requests.append(method)

        if method in self.null_id_error_for:
            error = {"code": -32600, "message": "Invalid Request"}
            await ws.send(_envelope(None, **{_KEY_ERROR: error}))
            return

        if method in (_LOGIN_LEGACY, _LOGIN_EX):
            await self._handle_login(ws, rpc_id, method, params)
            return
        if method == "core.subscribe":
            await self._handle_subscribe(ws, rpc_id, params)
            return
        if method == "core.unsubscribe":
            await self._handle_unsubscribe(ws, rpc_id, params)
            return
        if method in self.close_on_method:
            await ws.close()
            return
        if method in self.drop_response_for:
            return
        # Job-state simulation only kicks in when the test hasn't configured
        # an explicit canned response for core.get_jobs itself.
        if method == "core.get_jobs" and method not in self.responses:
            await self._handle_get_jobs(ws, rpc_id, params)
            return
        if method == _AUTH_ME and method not in self.responses:
            result = {"pw_name": self.api_key_owner, "pw_uid": 950}
            await ws.send(_envelope(rpc_id, **{_KEY_RESULT: result}))
            return

        await self._handle_generic(ws, rpc_id, method, params)

    async def _handle_login(
        self, ws: ServerConnection, rpc_id: Any, method: str, params: list
    ) -> None:
        if self.close_before_login_response:
            await ws.close()
            return
        if self.hang_login:
            return
        for frame in self.frames_before_login_reply:
            await ws.send(frame)
        if method == _LOGIN_EX:
            await ws.send(_envelope(rpc_id, **self._login_ex_reply(params)))
            return
        if self.legacy_login_removed:
            await ws.send(_envelope(rpc_id, **{_KEY_ERROR: _METHOD_NOT_FOUND_ERROR}))
            return
        key = params[0] if params else None
        result = key == self.valid_api_key
        await ws.send(_envelope(rpc_id, **{_KEY_RESULT: result}))

    def _login_ex_reply(self, params: list) -> dict[str, Any]:
        """Mimic TrueNAS 25.10's ``auth.login_ex`` for ``API_KEY_PLAIN``."""
        login_data = params[0] if params else {}
        self.login_ex_data.append(login_data)
        if "username" not in login_data:
            error = {
                "code": -32602,
                "message": "Invalid params",
                "data": {
                    "error": 22,
                    "errname": "EINVAL",
                    "reason": "login_data.API_KEY_PLAIN.username: Field required",
                },
            }
            return {_KEY_ERROR: error}
        valid = (
            login_data.get("mechanism") == "API_KEY_PLAIN"
            and login_data.get("api_key") == self.valid_api_key
            and login_data["username"] == self.api_key_owner
        )
        if not valid:
            return {_KEY_RESULT: {"response_type": "AUTH_ERR"}}
        response_type = self.login_ex_response_type or "SUCCESS"
        result: dict[str, Any] = {"response_type": response_type}
        if response_type == "REDIRECT":
            result["urls"] = ["wss://10.0.0.2/api/current"]
        if response_type == "SUCCESS":
            result |= {
                "authenticator": "LEVEL_1",
                "user_info": {"pw_name": self.api_key_owner},
            }
        return {_KEY_RESULT: result}

    async def _handle_subscribe(
        self, ws: ServerConnection, rpc_id: Any, params: list
    ) -> None:
        event = params[0] if params else "unknown"
        subscription_id = f"sub-{event}-{rpc_id}"
        self._subscriptions[subscription_id] = {"event": event}
        self._connection_for_subscription[subscription_id] = ws
        await ws.send(_envelope(rpc_id, **{_KEY_RESULT: subscription_id}))
        if event in self.notify_after_subscribe:
            await self.send_subscription_event(
                subscription_id, {"fields": [{"initial": True}]}
            )

    async def _handle_unsubscribe(
        self, ws: ServerConnection, rpc_id: Any, params: list
    ) -> None:
        subscription_id = params[0] if params else None
        self._subscriptions.pop(subscription_id, None)
        await ws.send(_envelope(rpc_id, **{_KEY_RESULT: True}))

    async def _handle_get_jobs(
        self, ws: ServerConnection, rpc_id: Any, params: list
    ) -> None:
        job_id = params[0][0][2]
        if job_id not in self.job_states:
            # No queue configured for this id at all: simulate "job not
            # found" (e.g. a stale/pruned id) rather than a synthetic SUCCESS.
            await ws.send(_envelope(rpc_id, **{_KEY_RESULT: []}))
            return
        queue = self.job_states[job_id]
        state = queue.pop(0) if queue else {"id": job_id, "state": "SUCCESS"}
        await ws.send(_envelope(rpc_id, **{_KEY_RESULT: [state]}))

    async def _handle_generic(
        self, ws: ServerConnection, rpc_id: Any, method: str, params: list
    ) -> None:
        if method not in self.responses:
            await ws.send(_envelope(rpc_id, **{_KEY_ERROR: _METHOD_NOT_FOUND_ERROR}))
            return

        entry = self.responses[method]
        value = entry(params) if callable(entry) else entry
        # An ``async def`` handler lets a test hold a reply back until it
        # has acted (the server answers one request at a time).
        if inspect.isawaitable(value):
            value = await value

        if isinstance(value, RawEnvelope):
            await ws.send(_envelope(rpc_id, **value.fields))
        elif value is NO_RESULT:
            await ws.send(_envelope(rpc_id))
        elif isinstance(value, dict) and _KEY_ERROR in value:
            await ws.send(_envelope(rpc_id, **{_KEY_ERROR: value[_KEY_ERROR]}))
        else:
            await ws.send(_envelope(rpc_id, **{_KEY_RESULT: value}))
