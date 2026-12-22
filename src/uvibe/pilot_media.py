"""Named limits shared by the private pilot and its isolated executor."""

from dataclasses import dataclass
from enum import StrEnum


@dataclass(frozen=True, slots=True)
class ProcessingLimits:
    input_bytes: int
    output_bytes: int
    media_seconds: int
    sample_rate: int = 16000
    channels: int = 1
    bitrate: int = 32000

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

    @property
    def limits(self) -> ProcessingLimits:
        return _LIMITS[self]


_LIMITS = {
    PilotProcessingProfile.LOCAL_WEBM_4S: ProcessingLimits(64 * 1024, 64 * 1024, 4),
    PilotProcessingProfile.SYNTHETIC_WEBM_285S: ProcessingLimits(1280 * 1024, 1152 * 1024, 286),
}
