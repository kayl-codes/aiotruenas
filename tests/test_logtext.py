"""Unit tests for ``aiotruenas._logtext``."""

from __future__ import annotations

import logging
import sys
from typing import Any

import pytest

from aiotruenas._logtext import LazyRepr, log_repr


class _BrokenRepr:
    def __repr__(self) -> str:
        raise ValueError("no repr: remote\ntext")


class _CountingRepr:
    """Counts how often it is turned into text."""

    def __init__(self) -> None:
        self.count = 0

    def __repr__(self) -> str:
        self.count += 1
        return "'counted'"


def _nested_beyond_the_recursion_limit() -> list[Any]:
    value: list[Any] = []
    for _ in range(sys.getrecursionlimit() * 100):
        value = [value]
    return value


def test_log_repr_escapes_control_characters() -> None:
    assert log_repr("a\nb\r\x1b[2K") == repr("a\nb\r\x1b[2K")
    assert "\n" not in log_repr("a\nb")


@pytest.mark.parametrize(
    ("make_value", "expected"),
    [
        (_BrokenRepr, "<unrepresentable _BrokenRepr: ValueError>"),
        (
            _nested_beyond_the_recursion_limit,
            "<unrepresentable list: RecursionError>",
        ),
    ],
    ids=["repr-raises", "too-deeply-nested"],
)
def test_log_repr_names_only_classes_when_repr_fails(
    make_value: Any, expected: str
) -> None:
    """Neither the error's text nor the value's own text reaches the line."""
    assert log_repr(make_value()) == expected


def test_lazy_repr_formats_only_when_the_record_is_emitted(
    caplog: pytest.LogCaptureFixture,
) -> None:
    counted = _CountingRepr()
    logger = logging.getLogger("aiotruenas.test_logtext")
    caplog.set_level(logging.INFO, logger=logger.name)
    logger.debug("value: %s", LazyRepr(counted))
    assert counted.count == 0
    logger.info("value: %s", LazyRepr(counted))
    assert counted.count >= 1


def test_lazy_repr_keeps_the_record_when_repr_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    logger = logging.getLogger("aiotruenas.test_logtext")
    with caplog.at_level(logging.INFO, logger=logger.name):
        logger.warning("value: %s", LazyRepr(_BrokenRepr()))
    assert [r.getMessage() for r in caplog.records] == [
        "value: <unrepresentable _BrokenRepr: ValueError>"
    ]


def test_lazy_repr_limit_cuts_the_text() -> None:
    assert str(LazyRepr("x" * 50, limit=10)) == repr("x" * 50)[:10]
    assert str(LazyRepr("x" * 50)) == repr("x" * 50)
    assert str(LazyRepr("ab", limit=100)) == "'ab'"
