"""Tests for the host and port split of ``examples/verify_live.py``."""

from __future__ import annotations

import importlib.util
import pathlib

import pytest

from aiotruenas import TrueNASClient

_EXAMPLE = pathlib.Path(__file__).parent.parent / "examples" / "verify_live.py"
_spec = importlib.util.spec_from_file_location("verify_live_example", _EXAMPLE)
assert _spec is not None
assert _spec.loader is not None
_verify_live = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_verify_live)
_split_host_port = _verify_live._split_host_port


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("truenas.local", ("truenas.local", None)),
        ("nas:8443", ("nas", 8443)),
        ("192.0.2.1:99", ("192.0.2.1", 99)),
        ("[::1]:8443", ("::1", 8443)),
        ("[fe80::1%eth0]:8443", ("fe80::1%eth0", 8443)),
        ("::1", ("::1", None)),
        ("fe80::1%eth0", ("fe80::1%eth0", None)),
        ("[::1]", ("[::1]", None)),
        ("nas:abc", ("nas:abc", None)),
        ("[nas]:8443", ("[nas]:8443", None)),
        ("[192.0.2.1]:8443", ("[192.0.2.1]:8443", None)),
        ("[a:b]:8443", ("[a:b]:8443", None)),
        # A bare IPv6 address with a port-like tail stays unsplit.
        ("2001:db8::1:8443", ("2001:db8::1:8443", None)),
        ("::1:80", ("::1:80", None)),
        # Malformed shapes are returned as they are.
        ("[]:80", ("[]:80", None)),
        ("[::1]:", ("[::1]:", None)),
        ("nas:", ("nas:", None)),
        (":80", (":80", None)),
        ("[::1]]:80", ("[::1]]:80", None)),
        ("[[::1]:80", ("[[::1]:80", None)),
        ("nas:80:90", ("nas:80:90", None)),
        ("nas:80\n", ("nas:80\n", None)),
        # A port is one to five ASCII digits; its range is left to the connection.
        ("nas:\u0663\u0663", ("nas:\u0663\u0663", None)),
        ("[::1]:\u0663", ("[::1]:\u0663", None)),
        ("nas:123456", ("nas:123456", None)),
        ("[::1]:" + "9" * 5000, ("[::1]:" + "9" * 5000, None)),
        ("nas:007", ("nas", 7)),
        ("nas:99999", ("nas", 99999)),
    ],
)
def test_split_host_port(value: str, expected: tuple[str, int | None]) -> None:
    assert _split_host_port(value) == expected


@pytest.mark.parametrize(
    "value",
    [
        "[nas]:8443",
        "[192.0.2.1]:8443",
        "[a:b]:8443",
        "[fe80::1%]:8443",
        "[::1%a/b]:8443",
        "[fe80::1%a#b]:8443",
    ],
)
def test_a_bracketed_value_that_is_not_ipv6_is_left_for_the_client_to_reject(
    value: str,
) -> None:
    host, port = _split_host_port(value)
    with pytest.raises(ValueError, match="Invalid host value"):
        TrueNASClient(host, "key", port=port)


@pytest.mark.parametrize(
    ("value", "url"),
    [
        ("[::1]:8443", "wss://[::1]:8443/api/current"),
        ("[fe80::1%eth0]:8443", "wss://[fe80::1%eth0]:8443/api/current"),
        ("nas:8443", "wss://nas:8443/api/current"),
        ("::1", "wss://[::1]/api/current"),
    ],
)
def test_the_split_value_builds_the_expected_url(value: str, url: str) -> None:
    host, port = _split_host_port(value)
    assert TrueNASClient(host, "key", port=port)._url == url
