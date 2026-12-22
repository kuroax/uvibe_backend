"""Public source identity and provenance contracts."""

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import ClassVar, Literal
from uuid import UUID


class SourceProvenance(StrEnum):
    GENERATED_FIXTURE = "generated_fixture"
    EXTERNAL_CANDIDATE = "external_candidate"


class Fixture(StrEnum):
    """Selects bytes from the application-controlled fixture catalog."""

    AV_MP4 = "av-mp4"
    VIDEO_MP4 = "video-mp4"
    AV_MKV = "av-mkv"
    TONE_WAV = "tone-wav"

    @property
    def provenance(self) -> Literal[SourceProvenance.GENERATED_FIXTURE]:
        return SourceProvenance.GENERATED_FIXTURE


@dataclass(frozen=True, slots=True)
class SealedInput:
    acquisition_id: UUID
    principal_id: UUID
    provider_id: str
    source_id: str = field(repr=False)
    final_origin: str | None
    size: int
    sha256: str
    object_id: UUID
    sealed_at: datetime
    expires_at: datetime
    authorization_until: datetime
    export_mechanism: str | None = None
    review_id: UUID | None = None
    provenance: ClassVar[Literal[SourceProvenance.EXTERNAL_CANDIDATE]] = (
        SourceProvenance.EXTERNAL_CANDIDATE
    )
