"""Source authorization and complete resolution contracts for the acquisition adapter."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from ipaddress import IPv4Address, IPv6Address, ip_address
from typing import BinaryIO, ClassVar, Protocol

from uvibe.features.media_sources.destinations import all_addresses_public_unicast
from uvibe.features.media_sources.providers import (
    AcquisitionEligibility,
    SourceAssessment,
    SourcePolicy,
)
from uvibe.features.media_sources.urls import InvalidSourceURL

MAX_ADDRESSES = 16
type NumericAddress = IPv4Address | IPv6Address


class AcquisitionRejected(ValueError):
    """A fixed rejection code safe to expose without the request URL or addresses."""


@dataclass(frozen=True, slots=True)
class Resolution:
    hostname: str
    # None means indeterminate. An empty tuple means definitive NODATA for that family.
    ipv4: tuple[str, ...] | None = field(repr=False)
    ipv6: tuple[str, ...] | None = field(repr=False)
    expires_at: float  # Transport event loop's monotonic clock.


class Resolver(Protocol):
    async def resolve(self, hostname: str, *, deadline: float, max_addresses: int) -> Resolution:
        """Resolve the absolute name and both families within the supplied budgets.

        Resolve aliases within a finite chain and report the earliest relevant expiry.
        Reject truncation, inconsistent aliases, or excess records before returning.
        Keep parsing/work bounded and release owned I/O on cancellation. Do not detach work.
        """
        ...


class SourceAssessor(Protocol):
    def assess(self, url: str) -> SourceAssessment: ...


@dataclass(frozen=True, slots=True)
class AuthorizedDestination:
    source: SourceAssessment
    address: NumericAddress = field(repr=False)
    expires_at: float
    port: ClassVar[int] = 443  # The source URL policy permits only default HTTPS.

    @property
    def hostname(self) -> str:
        return self.source.candidate.hostname

    @property
    def request_target(self) -> str:
        candidate = self.source.candidate
        path = candidate.path or "/"
        return path if candidate.query is None else f"{path}?{candidate.query}"


@dataclass(frozen=True, slots=True)
class AcquisitionPolicy:
    sources: SourceAssessor = SourcePolicy()
    # A trusted composition must provide independent authority for each request target.
    permits_source: Callable[[SourceAssessment], bool] | None = None
    permits_addresses: Callable[[Sequence[str]], bool] = all_addresses_public_unicast

    def assess(self, url: str) -> SourceAssessment:
        try:
            source = self.sources.assess(url)
        except InvalidSourceURL as exc:
            raise AcquisitionRejected(exc.reason) from None
        if (
            source.acquisition_eligibility
            is not AcquisitionEligibility.EXTERNAL_ACQUISITION_DISABLED
            or self.permits_source is None
            or not self.permits_source(source)
        ):
            raise AcquisitionRejected("acquisition_scope_denied")
        return source

    def bind(
        self, source: SourceAssessment, answer: Resolution, *, now: float, deadline: float
    ) -> AuthorizedDestination:
        if (
            not isinstance(answer, Resolution)
            or answer.hostname != source.candidate.hostname
            or type(answer.expires_at) not in {int, float}
            or not now < answer.expires_at < float("inf")
            or not now < deadline
            or not isinstance(answer.ipv4, tuple)
            or not isinstance(answer.ipv6, tuple)
            or not 0 < len(answer.ipv4) + len(answer.ipv6) <= MAX_ADDRESSES
        ):
            raise AcquisitionRejected("invalid_resolution")

        addresses: list[NumericAddress] = []
        for family, records in ((IPv4Address, answer.ipv4), (IPv6Address, answer.ipv6)):
            for record in records:
                if not isinstance(record, str) or not 0 < len(record) <= 45 or "%" in record:
                    raise AcquisitionRejected("invalid_resolution")
                try:
                    address = ip_address(record)
                except ValueError:
                    raise AcquisitionRejected("invalid_resolution") from None
                if not isinstance(address, family) or address in addresses:
                    raise AcquisitionRejected("invalid_resolution")
                addresses.append(address)
        if not self.permits_addresses(tuple(map(str, addresses))):
            raise AcquisitionRejected("destination_denied")
        return AuthorizedDestination(source, addresses[0], min(answer.expires_at, deadline))


@dataclass(frozen=True, slots=True)
class ReceivedBytes:
    """Completed transfer. Its scratch stream is owned by the transfer context."""

    stream: BinaryIO = field(repr=False)
    size: int
    sha256: str
    source: SourceAssessment
