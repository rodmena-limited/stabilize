"""Which network addresses a task may connect to."""

from __future__ import annotations

import ipaddress
import socket


class UnresolvedHostError(ValueError):
    """The resolver knows no address for a name now."""


Address = ipaddress.IPv4Address | ipaddress.IPv6Address

_BLOCKED_NETWORKS = [
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("169.254.0.0/16"),
    ipaddress.ip_network("100.64.0.0/10"),
    ipaddress.ip_network("::1/128"),
    ipaddress.ip_network("fc00::/7"),
    ipaddress.ip_network("fe80::/10"),
]
_NAT64 = ipaddress.ip_network("64:ff9b::/96")


def normalize_address(addr: Address) -> Address:
    """The IPv4 address that an IPv4-mapped, 6to4, Teredo or NAT64 address stands for, or *addr* itself.

    ``::ffff:127.0.0.1`` is loopback, but matches no IPv4 network and is not
    caught by IPv6Address.is_loopback, so it must be unwrapped before any
    range check.
    """
    if isinstance(addr, ipaddress.IPv6Address):
        if addr.ipv4_mapped is not None:
            return addr.ipv4_mapped
        if addr.sixtofour is not None:
            return addr.sixtofour
        if addr.teredo is not None:
            return addr.teredo[1]
        if addr in _NAT64:
            return ipaddress.IPv4Address(addr.packed[-4:])
    return addr


def is_blocked(addr: Address) -> bool:
    """Whether *addr* is private, loopback, link-local, multicast, reserved or unspecified."""
    addr = normalize_address(addr)
    if (
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_reserved
        or addr.is_unspecified
    ):
        return True
    return any(addr in net for net in _BLOCKED_NETWORKS)


def addresses_of(host: str) -> list[Address]:
    """The addresses of *host* in the order of the resolver.

    Raises:
        UnresolvedHostError: The name cannot be resolved
    """
    try:
        found = socket.getaddrinfo(host, None, socket.AF_UNSPEC, socket.SOCK_STREAM)
    except (socket.gaierror, UnicodeError) as exc:
        raise UnresolvedHostError(f"cannot resolve host '{host}': {exc}") from exc
    addresses = list(dict.fromkeys(ipaddress.ip_address(entry[4][0]) for entry in found))
    if not addresses:
        raise UnresolvedHostError(f"host '{host}' resolved to no addresses")
    return addresses
