"""Classify supplied addresses without performing DNS or opening sockets."""

from collections.abc import Sequence
from enum import StrEnum
from ipaddress import IPv4Address, IPv4Network, IPv6Network, ip_address

# IANA special-purpose blocks, IPv4 multicast, and the Azure host virtual IP.
_IPV4_PROHIBITED = tuple(
    IPv4Network(prefix)
    for prefix in (
        "0.0.0.0/8",  # This network, including unspecified
        "10.0.0.0/8",
        "100.64.0.0/10",  # Shared address space
        "127.0.0.0/8",
        "168.63.129.16/32",  # Azure platform services
        "169.254.0.0/16",
        "172.16.0.0/12",
        "192.0.0.0/24",
        "192.0.2.0/24",
        "192.31.196.0/24",
        "192.52.193.0/24",
        "192.88.99.0/24",
        "192.168.0.0/16",
        "192.175.48.0/24",
        "198.18.0.0/15",
        "198.51.100.0/24",
        "203.0.113.0/24",
        "224.0.0.0/4",
        "240.0.0.0/4",
    )
)
_IPV6_UNICAST = IPv6Network("2000::/3")
_IPV6_PROHIBITED = tuple(
    IPv6Network(prefix)
    for prefix in (
        "2001::/23",  # IETF assignments, including Teredo and benchmarking
        "2001:db8::/32",
        "2002::/16",  # 6to4
        "2620:4f:8000::/48",
        "3fff::/20",
    )
)


class DestinationClass(StrEnum):
    INVALID = "invalid_address"
    PROHIBITED = "prohibited_destination"
    PUBLIC_UNICAST = "public_unicast"


def classify_destination(address: str) -> DestinationClass:
    if not isinstance(address, str):
        return DestinationClass.INVALID
    try:
        parsed = ip_address(address)
    except ValueError:
        return DestinationClass.INVALID
    if isinstance(parsed, IPv4Address):
        if any(parsed in network for network in _IPV4_PROHIBITED):
            return DestinationClass.PROHIBITED
    elif (
        parsed.scope_id is not None
        or parsed not in _IPV6_UNICAST
        or any(parsed in network for network in _IPV6_PROHIBITED)
        # The first 32 bits of an ISATAP interface ID precede its embedded IPv4.
        or (int(parsed) >> 32) & 0xFFFFFFFF in {0x00005EFE, 0x02005EFE}
    ):
        return DestinationClass.PROHIBITED
    return DestinationClass.PUBLIC_UNICAST


def all_addresses_public_unicast(addresses: Sequence[str]) -> bool:
    """Evaluate a supplied answer set. Its completeness is the resolver's responsibility."""
    if not isinstance(addresses, Sequence) or not addresses:
        return False
    return all(
        classify_destination(address) is DestinationClass.PUBLIC_UNICAST for address in addresses
    )
