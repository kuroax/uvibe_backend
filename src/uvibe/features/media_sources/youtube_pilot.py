"""Authority for one network acquisition of a YouTube video."""

import hashlib
import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from uuid import UUID

from uvibe.features.media_sources.scoped import MAX_INPUT_BYTES, Principal
from uvibe.features.media_sources.urls import normalize_hostname, validate_source_url
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.pilot_media import PilotProcessingProfile

PILOT_VIDEO = YouTubeVideo("mwC_neW0v-c")
SYNTHETIC_PILOT_HOST = "rr1---sn-test.googlevideo.com"
CDN_HOST = re.compile(r"rr?[0-9]{1,4}---sn-[a-z0-9-]{1,63}\.googlevideo\.com")


class YouTubeAcquisitionPolicy(StrEnum):
    DIRECT_PLAYER_WEBM = "direct-player-webm"


def local_pilot_scope(hosts: tuple[str, ...], *, live: bool, discover_cdn: bool = False) -> bool:
    if discover_cdn:
        return live and not hosts
    if live:
        return bool(hosts) and all(
            host != SYNTHETIC_PILOT_HOST and CDN_HOST.fullmatch(host) for host in hosts
        )
    return hosts == (SYNTHETIC_PILOT_HOST,)


def discovery_receipt(origin: str, resource_sha256: str | None) -> bool:
    host = origin.removeprefix("https://")
    return (
        origin.startswith("https://")
        and host != SYNTHETIC_PILOT_HOST
        and CDN_HOST.fullmatch(host) is not None
        and isinstance(resource_sha256, str)
        and re.fullmatch(r"[0-9a-f]{64}", resource_sha256) is not None
    )


def discovered_resource(url: str) -> str:
    source = validate_source_url(url)
    if (
        source.hostname == SYNTHETIC_PILOT_HOST
        or not CDN_HOST.fullmatch(source.hostname)
        or source.path != "/videoplayback"
        or not source.query
        or url != f"https://{source.hostname}{source.path}?{source.query}"
    ):
        raise ValueError("invalid discovered audio URL")
    return hashlib.sha256(url.encode("ascii")).hexdigest()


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
    discover_cdn: bool = False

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
                self.processing_profile
                in {PilotProcessingProfile.LOCAL_WEBM_4S, PilotProcessingProfile.YOUTUBE_WEBM}
                and not self.processing_profile.permits_grant_size(self.max_bytes)
            )
            or (
                self.processing_profile == PilotProcessingProfile.YOUTUBE_WEBM
                and (not self.discover_cdn or self.review_id != self.acquisition_id)
            )
            or type(self.discover_cdn) is not bool
            or (
                self.discover_cdn
                and (
                    self.processing_profile
                    not in {
                        PilotProcessingProfile.LOCAL_WEBM_4S,
                        PilotProcessingProfile.YOUTUBE_WEBM,
                    }
                    or self.destination_hosts
                )
            )
            or (not self.discover_cdn and not 1 <= len(self.destination_hosts) <= 4)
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

    def permits_origin(self, origin: str, resource_sha256: str | None = None) -> bool:
        if self.discover_cdn:
            return discovery_receipt(origin, resource_sha256)
        return resource_sha256 is None and any(
            origin == f"https://{host}" for host in self.destination_hosts
        )
