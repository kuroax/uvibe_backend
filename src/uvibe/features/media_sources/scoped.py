"""Application-owned authority for a single synthetic acquisition."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import ClassVar, Literal
from uuid import UUID

from uvibe.features.media_sources import SealedInput as SealedInput
from uvibe.features.media_sources.synthetic import SYNTHETIC_PROVIDER, SourceAssessment

MAX_INPUT_BYTES = 65536


@dataclass(frozen=True, slots=True)
class Principal:
    """A principal established by trusted composition, never deserialized from a request."""

    id: UUID


@dataclass(frozen=True, slots=True)
class TransferScope:
    provider_id: str
    source_id: str = field(repr=False)
    destination_hosts: tuple[str, ...]
    max_bytes: int

    def permits(self, source: SourceAssessment) -> bool:
        return (
            self.provider_id == SYNTHETIC_PROVIDER
            and source.source_id is not None
            and source.source_id == self.source_id
            and source.candidate.hostname in self.destination_hosts
            and source.candidate.query is None
        )


@dataclass(frozen=True, slots=True)
class AcquisitionGrant:
    acquisition_id: UUID
    principal_id: UUID
    original_host: str
    original_path: str = field(repr=False)
    scope: TransferScope
    valid_from: datetime
    valid_until: datetime
    operation: ClassVar[Literal["quarantine"]] = "quarantine"

    def authorizes(self, principal: Principal, source: SourceAssessment) -> bool:
        return (
            self.principal_id == principal.id
            and self.scope.permits(source)
            and self.original_host == source.candidate.hostname
            and self.original_path == source.candidate.path
        )
