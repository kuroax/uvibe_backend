"""Named media limits shared across acquisition and isolated execution."""

from dataclasses import dataclass
from enum import StrEnum

_LEGACY_YOUTUBE_INPUT_BYTES = 1280 * 1024


@dataclass(frozen=True, slots=True)
class ProcessingLimits:
    input_bytes: int
    output_bytes: int
    media_seconds: int
    sample_rate: int = 16000
    channels: int = 1
    bitrate: int = 32000
    max_input_channels: int = 1

    @property
    def acquisition_reservation_bytes(self) -> int:
        # Producer scratch, coordinator receive scratch, and the protected input.
        return 3 * self.input_bytes

    @property
    def executor_scratch_bytes(self) -> int:
        return self.input_bytes + self.output_bytes


class PilotProcessingProfile(StrEnum):
    LOCAL_WEBM_4S = "local-webm-4s"
    SYNTHETIC_WEBM_285S = "synthetic-webm-285s"
    YOUTUBE_WEBM = "youtube-webm"

    @property
    def limits(self) -> ProcessingLimits:
        return _LIMITS[self]

    def permits_grant_size(self, size: int) -> bool:
        if self is PilotProcessingProfile.YOUTUBE_WEBM:
            # Existing jobs keep the byte authority issued before the ceiling was raised.
            return size in {_LEGACY_YOUTUBE_INPUT_BYTES, self.limits.input_bytes}
        return size == self.limits.input_bytes


_LIMITS = {
    PilotProcessingProfile.LOCAL_WEBM_4S: ProcessingLimits(64 * 1024, 64 * 1024, 4),
    PilotProcessingProfile.SYNTHETIC_WEBM_285S: ProcessingLimits(1280 * 1024, 1152 * 1024, 286),
    PilotProcessingProfile.YOUTUBE_WEBM: ProcessingLimits(
        2560 * 1024, 1152 * 1024, 285, max_input_channels=2
    ),
}
