"""Exact provider identification and offline acquisition decisions."""

import re
from dataclasses import dataclass, field
from enum import StrEnum
from typing import ClassVar, Literal

from uvibe.features.media_sources.urls import (
    ExternalSourceCandidate,
    normalize_hostname,
    validate_source_url,
)

_PROVIDER_ID = re.compile(r"[a-z][a-z0-9-]{0,62}")
_PATH_PREFIX = re.compile(r"(?:/[a-zA-Z0-9_-]+)*/")
_SOURCE_ID = re.compile(r"[a-zA-Z0-9_-]{1,128}")


@dataclass(frozen=True, slots=True)
class ProviderPolicy:
    provider_id: str
    hostnames: frozenset[str]
    path_prefix: str
    supports_acquisition: bool = False

    def __post_init__(self) -> None:
        if (
            not _PROVIDER_ID.fullmatch(self.provider_id)
            or not isinstance(self.hostnames, frozenset)
            or not self.hostnames
            or any(host != normalize_hostname(host) for host in self.hostnames)
            or not _PATH_PREFIX.fullmatch(self.path_prefix)
            or type(self.supports_acquisition) is not bool
        ):
            raise ValueError("invalid media source provider policy")


@dataclass(frozen=True, slots=True)
class ProviderMatch:
    provider_id: str
    source_id: str = field(repr=False)


class AcquisitionEligibility(StrEnum):
    UNRECOGNIZED_SOURCE = "unrecognized_source"
    PROVIDER_DISABLED = "provider_disabled"
    EXTERNAL_ACQUISITION_DISABLED = "external_acquisition_disabled"


@dataclass(frozen=True, slots=True)
class SourceAssessment:
    candidate: ExternalSourceCandidate
    provider: ProviderMatch | None
    acquisition_eligibility: AcquisitionEligibility
    authorized_to_acquire: ClassVar[Literal[False]] = False


@dataclass(frozen=True, slots=True)
class SourcePolicy:
    providers: tuple[ProviderPolicy, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.providers, tuple):
            raise ValueError("invalid media source provider registry")
        ids: set[str] = set()
        hosts: set[str] = set()
        for provider in self.providers:
            if provider.provider_id in ids or hosts.intersection(provider.hostnames):
                raise ValueError("ambiguous media source provider policy")
            ids.add(provider.provider_id)
            hosts.update(provider.hostnames)

    def assess(self, url: str) -> SourceAssessment:
        candidate = validate_source_url(url)
        for provider in self.providers:
            if candidate.hostname not in provider.hostnames or candidate.query is not None:
                continue
            source_id = candidate.path.removeprefix(provider.path_prefix)
            # With no prefix match the leading slash remains, which cannot be part of an ID.
            if not _SOURCE_ID.fullmatch(source_id):
                continue
            eligibility = (
                AcquisitionEligibility.EXTERNAL_ACQUISITION_DISABLED
                if provider.supports_acquisition
                else AcquisitionEligibility.PROVIDER_DISABLED
            )
            return SourceAssessment(
                candidate, ProviderMatch(provider.provider_id, source_id), eligibility
            )
        return SourceAssessment(candidate, None, AcquisitionEligibility.UNRECOGNIZED_SOURCE)
