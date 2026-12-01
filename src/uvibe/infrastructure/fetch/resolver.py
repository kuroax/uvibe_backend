"""A strict TCP client for a controlled authoritative synthetic DNS zone."""

import asyncio
import struct
from typing import cast

import dns.exception
import dns.flags
import dns.message
import dns.name
import dns.rcode
import dns.rdataclass
import dns.rdatatype
from dns.rdtypes.ANY.SOA import SOA
from dns.rdtypes.IN.A import A
from dns.rdtypes.IN.AAAA import AAAA

from uvibe.features.media_sources.acquisition import AcquisitionRejected, Resolution
from uvibe.infrastructure.fetch.egress import DNS_ADDRESS, DNS_PORT, dial
from uvibe.infrastructure.fetch.local import close_stream

ZONE = dns.name.from_text("fetch.test.")
_MAX_MESSAGE = 4096
_LENGTH = struct.Struct("!H")


class ControlledResolver:
    def __init__(self) -> None:
        self._active = False

    async def _query(
        self, name: dns.name.Name, kind: dns.rdatatype.RdataType, max_addresses: int
    ) -> tuple[tuple[str, ...], float]:
        query = dns.message.make_query(name, kind, flags=0)
        wire = query.to_wire()
        # Start TTL accounting before dialing so network time cannot extend authorization.
        started = asyncio.get_running_loop().time()
        with await dial(DNS_ADDRESS, DNS_PORT) as sock:
            reader, writer = await asyncio.open_connection(sock=sock, limit=_MAX_MESSAGE)
            try:
                writer.write(_LENGTH.pack(len(wire)) + wire)
                await writer.drain()
                (length,) = _LENGTH.unpack(await reader.readexactly(_LENGTH.size))
                if not 12 <= length <= _MAX_MESSAGE:
                    raise AcquisitionRejected("unsupported_dns_length")
                answer = dns.message.from_wire(
                    await reader.readexactly(length), one_rr_per_rrset=True
                )
            finally:
                await close_stream(writer)
        if (
            not query.is_response(answer)
            or answer.question != query.question
            or answer.flags & (dns.flags.TC | dns.flags.RA | dns.flags.RD)
            or not answer.flags & dns.flags.AA
            or answer.rcode() != dns.rcode.NOERROR
            or answer.additional
            or answer.opt is not None
            or answer.had_tsig
        ):
            raise AcquisitionRejected("unsupported_dns_response")
        if not answer.answer:
            if len(answer.authority) == 1:
                soa = answer.authority[0]
                if soa.match(ZONE, dns.rdataclass.IN, dns.rdatatype.SOA, dns.rdatatype.NONE):
                    ttl = min(soa.ttl, cast(SOA, soa[0]).minimum)
                    return (), started + ttl
            raise AcquisitionRejected("indeterminate_dns_answer")
        # CoreDNS may include the zone's own NS on positive responses. The
        # record is never used to select a DNS server or destination address.
        if len(answer.authority) > 1 or any(
            not rr.match(ZONE, dns.rdataclass.IN, dns.rdatatype.NS, dns.rdatatype.NONE)
            for rr in answer.authority
        ):
            raise AcquisitionRejected("unsupported_dns_authority")
        if len(answer.answer) > max_addresses:
            raise AcquisitionRejected("unsupported_dns_records")
        if any(
            not rr.match(name, dns.rdataclass.IN, kind, dns.rdatatype.NONE) for rr in answer.answer
        ):
            raise AcquisitionRejected("unsupported_dns_records")
        # Individual wire records are retained so duplicate RRs cannot hide in a merged RRset.
        addresses = tuple(cast(A | AAAA, rr[0]).address for rr in answer.answer)
        return addresses, started + min(rr.ttl for rr in answer.answer)

    async def resolve(self, hostname: str, *, deadline: float, max_addresses: int) -> Resolution:
        name = dns.name.from_text(hostname + ".")
        if self._active or name.parent() != ZONE:
            raise AcquisitionRejected("resolver_scope_or_capacity")
        self._active = True
        try:
            async with asyncio.timeout_at(deadline):
                ipv4, expires4 = await self._query(name, dns.rdatatype.A, max_addresses)
                ipv6, expires6 = await self._query(
                    name, dns.rdatatype.AAAA, max_addresses - len(ipv4)
                )
                return Resolution(hostname, ipv4, ipv6, min(expires4, expires6))
        except dns.exception.DNSException, asyncio.IncompleteReadError:
            raise AcquisitionRejected("invalid_dns_response") from None
        finally:
            self._active = False
