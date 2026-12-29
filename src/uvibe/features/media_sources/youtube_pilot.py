"""Authority for one reviewed network acquisition of a YouTube video."""

import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID

from uvibe.features.media_sources.scoped import MAX_INPUT_BYTES, Principal
from uvibe.features.media_sources.urls import normalize_hostname
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.pilot_media import PilotProcessingProfile

PILOT_VIDEO = YouTubeVideo("mwC_neW0v-c")
SYNTHETIC_PILOT_HOST = "rr1---sn-test.googlevideo.com"
CDN_HOST = re.compile(r"rr?[0-9]{1,4}---sn-[a-z0-9-]{1,63}\.googlevideo\.com")


def local_pilot_scope(hosts: tuple[str, ...], *, live: bool) -> bool:
    if live:
        return bool(hosts) and all(
            host != SYNTHETIC_PILOT_HOST and CDN_HOST.fullmatch(host) for host in hosts
        )
    return hosts == (SYNTHETIC_PILOT_HOST,)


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
    processing_profile: PilotProcessingProfile | None = None

    def __post_init__(self) -> None:
        input_limit = MAX_INPUT_BYTES
        if self.processing_profile is not None:
            if self.processing_profile == PilotProcessingProfile.SYNTHETIC_WEBM_285S and (
                self.video != PILOT_VIDEO or self.destination_hosts != (SYNTHETIC_PILOT_HOST,)
            ):
                raise ValueError("invalid YouTube pilot processing profile")
            input_limit = self.processing_profile.limits.input_bytes
        if (
            not 0 < self.max_bytes <= input_limit
            or (
                self.processing_profile == PilotProcessingProfile.LOCAL_WEBM_4S
                and self.max_bytes != input_limit
            )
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
