"""Checks the addresses a request goes to, and what a redirect passes on."""

from __future__ import annotations

import ipaddress
from typing import TYPE_CHECKING, Any
from urllib.parse import urlparse
from urllib.request import HTTPRedirectHandler

from stabilize.redaction import redact_userinfo
from stabilize.tasks.addresses import UnresolvedHostError, addresses_of, is_blocked

if TYPE_CHECKING:
    from collections.abc import Callable
    from http.client import HTTPMessage
    from typing import IO
    from urllib.request import Request

ALLOWED_SCHEMES = {"http", "https"}
DEFAULT_PORTS = {"http": 80, "https": 443}
SENT_TO_ANOTHER_ORIGIN = frozenset({"accept", "content-type", "user-agent"})


def host_of(url: str) -> str:
    """The host of an http or https URL.

    Raises:
        ValueError: Another scheme, or no host
    """
    parsed = urlparse(url)
    scheme = (parsed.scheme or "").lower()
    if scheme not in ALLOWED_SCHEMES:
        raise ValueError(f"SSRF blocked: scheme '{scheme}' is not permitted (use http or https)")
    if not parsed.hostname:
        raise ValueError(f"Cannot extract hostname from URL: {redact_userinfo(url)}")
    return parsed.hostname


def validate_url_safety(url: str, blocked: Callable[[Any], bool] = is_blocked) -> None:
    """Raise ValueError if URL resolves to a private/loopback address (SSRF protection)."""
    hostname = host_of(url)
    try:
        addr = ipaddress.ip_address(hostname)
    except ValueError:
        try:
            addresses = addresses_of(hostname)
        except UnresolvedHostError as exc:
            raise UnresolvedHostError(f"SSRF blocked: {exc}") from exc
        for addr in addresses:
            if blocked(addr):
                raise ValueError(
                    f"SSRF blocked: URL '{redact_userinfo(url)}' resolves to blocked address {addr}"
                ) from None
        return

    if blocked(addr):
        raise ValueError(f"SSRF blocked: URL '{redact_userinfo(url)}' targets blocked address {addr}")


def origin_of(url: str) -> tuple[str, str, int | None]:
    """Scheme, host and port of *url*."""
    parsed = urlparse(url)
    scheme = parsed.scheme.lower()
    return scheme, (parsed.hostname or "").lower(), parsed.port or DEFAULT_PORTS.get(scheme)


def may_pass_on(old: str, new: str) -> bool:
    """Whether a redirect from *old* to *new* stays with the same server, or only turns http into https."""
    before, after = origin_of(old), origin_of(new)
    upgraded = before[1] == after[1] and before[::2] == ("http", 80) and after[::2] == ("https", 443)
    return before == after or upgraded


class CarefulRedirectHandler(HTTPRedirectHandler):
    """Checks each redirect target and keeps the caller's headers from another server.

    A redirect to another origin gets the ``Accept``, ``Content-Type`` and ``User-Agent`` headers only.
    """

    def __init__(self, check: Callable[[str], None] | None = None) -> None:
        super().__init__()
        self._check = check

    def redirect_request(
        self, req: Request, fp: IO[bytes], code: int, msg: str, headers: HTTPMessage, newurl: str
    ) -> Request | None:
        if self._check is not None:
            self._check(newurl)
        follow = super().redirect_request(req, fp, code, msg, headers, newurl)
        if follow is not None and not may_pass_on(req.full_url, follow.full_url):
            follow.headers = {
                name: value for name, value in follow.headers.items() if name.lower() in SENT_TO_ANOTHER_ORIGIN
            }
        return follow
