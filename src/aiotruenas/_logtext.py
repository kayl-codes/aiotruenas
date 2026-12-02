"""Text of server-supplied values for log lines (private).

Text that came from the server (an error message, a close reason, a payload)
must not reach a log line raw: a newline or control character in it would
start a forged log entry. Passing it as ``LazyRepr(value)`` to a ``%s``
placeholder logs its ``repr`` instead, which escapes both.
"""

from __future__ import annotations


def log_repr(value: object) -> str:
    """``repr(value)`` for a log line; an ``Exception`` from it is swallowed.

    Logging formats a record's arguments inside its own error handling, so a
    value whose ``repr()`` fails (a payload nested deeper than the recursion
    limit, a ``__repr__`` that raises) only costs that one record. A caller
    that builds the text itself, before logging, has to keep that property:
    an exception here would abort the call that was only reporting a failure.
    For a value that is not a scalar (a list or dict from the server, not a
    dict key), a ``%r`` argument loses its whole record the same way, so pass
    ``LazyRepr(value)`` as a ``%s`` argument instead.
    """
    try:
        return repr(value)
    except Exception as err:
        # Whatever went wrong, the failure being reported must still be recorded.
        # Only class names go into the text: the error's own message can carry
        # remote text again.
        return f"<unrepresentable {type(value).__qualname__}: {type(err).__name__}>"


class LazyRepr:
    """A server value for a ``%s`` log argument, turned into text by ``log_repr``
    only when logging formats the record. A record that is not emitted (its
    level is disabled) costs no traversal of a large or nested value.

    ``limit`` cuts the text to that many characters.
    """

    __slots__ = ("_limit", "_value")

    def __init__(self, value: object, *, limit: int | None = None) -> None:
        self._value = value
        self._limit = limit

    def __str__(self) -> str:
        return log_repr(self._value)[: self._limit]
