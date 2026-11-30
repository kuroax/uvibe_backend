"""Public source identity and provenance contracts."""

from enum import StrEnum
from typing import Literal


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
