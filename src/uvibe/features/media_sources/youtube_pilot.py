"""Authority for one reviewed network acquisition of the pilot video."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID

from uvibe.features.media_sources.scoped import MAX_INPUT_BYTES, Principal
from uvibe.features.media_sources.urls import normalize_hostname
from uvibe.features.media_sources.youtube import YouTubeVideo

PILOT_VIDEO = YouTubeVideo("mwC_neW0v-c")


@dataclass(frozen=True, slots=True)
class PilotNetworkGrant:
    acquisition_id: UUID
    principal_id: UUID
    video: YouTubeVideo
    review_id: UUID
    destination_hosts: tuple[str, ...]
    max_bytes: int
    valid_from: datetime
    valid_until: datetime

    def __post_init__(self) -> None:
        if (
            self.video != PILOT_VIDEO
            or not 0 < self.max_bytes <= MAX_INPUT_BYTES
            or not 1 <= len(self.destination_hosts) <= 4
            or len(set(self.destination_hosts)) != len(self.destination_hosts)
            or any(
                host != normalize_hostname(host) or not host.endswith(".googlevideo.com")
                for host in self.destination_hosts
            )
            or self.valid_from.utcoffset() is None
            or self.valid_until.utcoffset() is None
            or not timedelta(0) < self.valid_until - self.valid_from <= timedelta(hours=24)
        ):
            raise ValueError("invalid YouTube pilot grant")

    def authorizes(self, principal: Principal, video: YouTubeVideo) -> bool:
        return self.principal_id == principal.id and self.video == video

    def permits_origin(self, origin: str) -> bool:
        return any(origin == f"https://{host}" for host in self.destination_hosts)
