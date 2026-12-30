"""Bounded private wire contract between the pilot controller and producer."""

import json
import re
from dataclasses import asdict, dataclass
from enum import StrEnum
from typing import Any, Self
from uuid import UUID

from uvibe.features.media_sources.urls import normalize_hostname
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.features.media_sources.youtube_pilot import (
    PILOT_VIDEO,
    SYNTHETIC_PILOT_HOST,
    discovery_receipt,
)
from uvibe.pilot_media import PilotProcessingProfile

HEADER_BYTES = 4096
SOCKET = "/run/uvibe-youtube/acquire.sock"
SOURCE_NAME = "source.webm"
DEFAULT_PRODUCER_WALL_SECONDS = 8
DEFAULT_HANDOFF_SECONDS = DEFAULT_PRODUCER_WALL_SECONDS + 5
YOUTUBE_WEBM_PRODUCER_WALL_SECONDS = 180
YOUTUBE_WEBM_HANDOFF_SECONDS = YOUTUBE_WEBM_PRODUCER_WALL_SECONDS + 12


def producer_wall_seconds(profile: PilotProcessingProfile | None) -> int:
    if profile is PilotProcessingProfile.YOUTUBE_WEBM:
        return YOUTUBE_WEBM_PRODUCER_WALL_SECONDS
    return DEFAULT_PRODUCER_WALL_SECONDS


class Outcome(StrEnum):
    OK = "ok"
    DENIED = "provider_denied"
    RATE_LIMITED = "provider_rate_limited"
    UNSUPPORTED = "unsupported_media"
    IDENTITY = "source_mismatch"
    RESOURCE = "resource_exhausted"
    DEADLINE = "deadline_exceeded"
    FAILED = "acquisition_failed"
    STOPPED = "authority_lost"
    EXIT_UNCONFIRMED = "pilot_controller_exit_unconfirmed"


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate fields")
    return fields


def read_frame(data: bytes) -> dict[str, Any]:
    if not data.endswith(b"\n") or not 1 < len(data) <= HEADER_BYTES:
        raise ValueError("invalid pilot frame")
    fields = json.loads(data, object_pairs_hook=_unique)
    if not isinstance(fields, dict):
        raise ValueError("invalid pilot frame")
    return fields


def frame(fields: dict[str, Any]) -> bytes:
    return json.dumps(fields, allow_nan=False, separators=(",", ":")).encode("ascii") + b"\n"


@dataclass(frozen=True, slots=True)
class AttemptGrant:
    acquisition_id: str
    principal_id: str
    review_id: str
    job_id: str
    conversion_token: str
    boundary_id: str
    video_id: str
    hosts: tuple[str, ...]
    max_bytes: int
    max_seconds: int
    processing_profile: PilotProcessingProfile | None = None
    discover_cdn: bool = False

    @property
    def video(self) -> YouTubeVideo:
        return YouTubeVideo(self.video_id)

    def __post_init__(self) -> None:
        for value in (
            self.acquisition_id,
            self.principal_id,
            self.review_id,
            self.job_id,
            self.conversion_token,
            self.boundary_id,
        ):
            if not isinstance(value, str) or str(UUID(value)) != value:
                raise ValueError("invalid pilot identity")
        YouTubeVideo(self.video_id)
        if self.processing_profile == PilotProcessingProfile.SYNTHETIC_WEBM_285S:
            if self.video != PILOT_VIDEO or self.hosts != (SYNTHETIC_PILOT_HOST,):
                raise ValueError("invalid synthetic pilot scope")
        limits = (self.processing_profile or PilotProcessingProfile.LOCAL_WEBM_4S).limits
        if (
            type(self.discover_cdn) is not bool
            or (
                self.processing_profile == PilotProcessingProfile.YOUTUBE_WEBM
                and (
                    not self.discover_cdn
                    or self.review_id != self.acquisition_id
                    or not self.processing_profile.permits_grant_size(self.max_bytes)
                    or self.max_seconds != limits.media_seconds
                )
            )
            or (
                self.discover_cdn
                and (
                    self.processing_profile
                    not in {
                        PilotProcessingProfile.LOCAL_WEBM_4S,
                        PilotProcessingProfile.YOUTUBE_WEBM,
                    }
                    or self.hosts
                )
            )
            or (not self.discover_cdn and not 1 <= len(self.hosts) <= 4)
            or len(set(self.hosts)) != len(self.hosts)
            or any(
                host != normalize_hostname(host) or not host.endswith(".googlevideo.com")
                for host in self.hosts
            )
            or type(self.max_bytes) is not int
            or not 0 < self.max_bytes <= limits.input_bytes
            or type(self.max_seconds) is not int
            or not 0 < self.max_seconds <= limits.media_seconds
        ):
            raise ValueError("invalid pilot limits")

    def encode(self) -> bytes:
        fields = asdict(self)
        if not self.discover_cdn:
            fields.pop("discover_cdn")
        return frame(fields)

    def binding(self) -> dict[str, str | bool | None]:
        fields: dict[str, str | bool | None] = {
            "acquisition_id": self.acquisition_id,
            "principal_id": self.principal_id,
            "review_id": self.review_id,
            "job_id": self.job_id,
            "conversion_token": self.conversion_token,
            "boundary_id": self.boundary_id,
            "video_id": self.video_id,
            "processing_profile": self.processing_profile,
        }
        if self.discover_cdn:
            fields["discover_cdn"] = True
        return fields

    @classmethod
    def decode(cls, encoded: bytes) -> Self:
        fields = read_frame(encoded)
        if not isinstance(fields.get("hosts"), list):
            raise ValueError("missing pilot destinations")
        fields["hosts"] = tuple(fields["hosts"])
        if fields.get("processing_profile") is not None:
            fields["processing_profile"] = PilotProcessingProfile(fields["processing_profile"])
        return cls(**fields)


class HandoffRejected(ValueError):
    def __init__(self, outcome: Outcome) -> None:
        super().__init__(outcome.value)
        self.outcome = outcome


@dataclass(frozen=True, slots=True)
class HandoffReceipt:
    origin: str
    duration: float
    size: int
    sha256: str
    resource_sha256: str | None = None

    def matches_egress(self, claim: dict[str, Any], grant: AttemptGrant) -> bool:
        expected = grant.binding() | {
            "origin": self.origin.removeprefix("https://"),
            "size": self.size,
            "sha256": self.sha256,
        }
        if grant.discover_cdn:
            expected["resource_sha256"] = self.resource_sha256
        return (
            type(claim.get("size")) is int
            and (not grant.discover_cdn or claim.get("discover_cdn") is True)
            and claim == expected
        )

    @classmethod
    def verify(cls, fields: dict[str, Any], grant: AttemptGrant) -> Self:
        binding = grant.binding()
        expected = binding.keys() | {"origin", "duration", "size", "sha256"}
        if grant.discover_cdn:
            expected.add("resource_sha256")
        if set(fields) != expected:
            raise HandoffRejected(Outcome.FAILED)
        if any(fields[key] != value for key, value in binding.items()) or (
            grant.discover_cdn and fields["discover_cdn"] is not True
        ):
            raise HandoffRejected(Outcome.IDENTITY)
        origin, duration = fields["origin"], fields["duration"]
        size, digest = fields["size"], fields["sha256"]
        resource = fields.get("resource_sha256")
        if (
            not isinstance(origin, str)
            or not (
                discovery_receipt(origin, resource)
                if grant.discover_cdn
                else origin in {f"https://{host}" for host in grant.hosts}
            )
            or type(duration) not in (int, float)
            or not 0 < duration <= grant.max_seconds
            or type(size) is not int
            or not 0 < size <= grant.max_bytes
            or not isinstance(digest, str)
            or not re.fullmatch(r"[0-9a-f]{64}", digest)
        ):
            raise HandoffRejected(Outcome.FAILED)
        return cls(origin, duration, size, digest, resource)
