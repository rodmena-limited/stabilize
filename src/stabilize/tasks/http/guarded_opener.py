"""Connect-time peer-address enforcement for HTTPTask.

Validating a hostname and then letting urllib resolve it again is a TOCTOU:
an attacker controlling DNS can answer the validation lookup with a public
address and the connection lookup with a private one. These handlers check the
address the socket is ACTUALLY connected to, after connect and before any
request bytes are written, so whatever DNS returned is irrelevant.

Checking the live peer rather than pinning a pre-resolved IP keeps TLS
hostname verification intact: the connection is still made by hostname.
"""

from __future__ import annotations

import http.client
from typing import TYPE_CHECKING, Any
from urllib.request import HTTPHandler, HTTPSHandler

if TYPE_CHECKING:
    import socket
    from collections.abc import Callable


class BlockedPeerError(OSError):
    """Raised when a socket connected to an address that is not permitted."""


def is_blocked_peer(error: BaseException) -> bool:
    """Whether *error* is a ``BlockedPeerError``, or the ``URLError`` that urllib puts around one."""
    return isinstance(error, BlockedPeerError) or isinstance(getattr(error, "reason", None), BlockedPeerError)


def _peer_address(sock: socket.socket | None) -> str | None:
    if sock is None:
        return None
    try:
        peer = sock.getpeername()
    except OSError:
        return None
    if isinstance(peer, tuple) and peer:
        return str(peer[0])
    return None


def _enforce(
    sock: socket.socket | None,
    host: str,
    is_blocked: Callable[[Any], bool],
    lists_host: Callable[[str], bool] | None,
) -> None:
    import ipaddress

    if lists_host is not None and lists_host(host):
        return
    address = _peer_address(sock)
    if address is None:
        raise BlockedPeerError(f"SSRF blocked: could not determine the peer address for {host!r}")
    try:
        parsed = ipaddress.ip_address(address)
    except ValueError as exc:
        raise BlockedPeerError(f"SSRF blocked: peer address {address!r} for {host!r} is not an IP address") from exc
    if is_blocked(parsed):
        raise BlockedPeerError(
            f"SSRF blocked: {host!r} connected to blocked address {address} "
            "(the name resolved differently at connect time than at validation)"
        )


def guarded_connections(
    is_blocked: Callable[[Any], bool],
    lists_host: Callable[[str], bool] | None = None,
) -> tuple[type[http.client.HTTPConnection], type[http.client.HTTPSConnection]]:
    """Connection classes that refuse a peer address that is blocked, checked when the socket connects.

    A host that *lists_host* accepts by its name may have any address.
    """

    class GuardedHTTPConnection(http.client.HTTPConnection):
        def connect(self) -> None:
            super().connect()
            try:
                _enforce(self.sock, self.host, is_blocked, lists_host)
            except BlockedPeerError:
                self.close()
                raise

    class GuardedHTTPSConnection(http.client.HTTPSConnection):
        def connect(self) -> None:
            super().connect()
            try:
                _enforce(self.sock, self.host, is_blocked, lists_host)
            except BlockedPeerError:
                self.close()
                raise

    return GuardedHTTPConnection, GuardedHTTPSConnection


def build_guarded_handlers(
    is_blocked: Callable[[Any], bool],
    ssl_context: Any | None,
    lists_host: Callable[[str], bool] | None = None,
) -> list[HTTPHandler | HTTPSHandler]:
    """Handlers that refuse a connection whose peer address is blocked."""
    http_connection, https_connection = guarded_connections(is_blocked, lists_host)

    class GuardedHTTPHandler(HTTPHandler):
        def http_open(self, req: Any) -> Any:
            return self.do_open(http_connection, req)

    class GuardedHTTPSHandler(HTTPSHandler):
        def https_open(self, req: Any) -> Any:
            if ssl_context is not None:
                return self.do_open(https_connection, req, context=ssl_context)
            return self.do_open(https_connection, req)

    return [GuardedHTTPHandler(), GuardedHTTPSHandler(context=ssl_context)]
