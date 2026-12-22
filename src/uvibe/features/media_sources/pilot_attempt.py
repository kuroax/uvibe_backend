"""Bounded private wire contract between the pilot controller and producer."""

import json
from dataclasses import asdict, dataclass
from enum import StrEnum
from typing import Any, Self
from uuid import UUID

from uvibe.features.media_sources.urls import normalize_hostname
from uvibe.features.media_sources.youtube import YouTubeVideo

HEADER_BYTES = 4096
SOCKET = "/run/uvibe-youtube/acquire.sock"
SOURCE_NAME = "source.webm"
DOWNLOAD_SECONDS = 8
RECEIPT_SECONDS = DOWNLOAD_SECONDS + 5
PROFILE_INPUT_BYTES = 64 * 1024
PROFILE_MEDIA_SECONDS = 4


class Outcome(StrEnum):
    OK = "ok"
    DENIED = "provider_denied"
    UNSUPPORTED = "unsupported_media"
    IDENTITY = "source_mismatch"
    RESOURCE = "resource_exhausted"
    DEADLINE = "deadline_exceeded"
    FAILED = "acquisition_failed"
    STOPPED = "authority_lost"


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
        if (
            not 1 <= len(self.hosts) <= 4
            or len(set(self.hosts)) != len(self.hosts)
            or any(
                host != normalize_hostname(host) or not host.endswith(".googlevideo.com")
                for host in self.hosts
            )
            or type(self.max_bytes) is not int
            or not 0 < self.max_bytes <= PROFILE_INPUT_BYTES
            or type(self.max_seconds) is not int
            or not 0 < self.max_seconds <= PROFILE_MEDIA_SECONDS
        ):
            raise ValueError("invalid pilot limits")

    def encode(self) -> bytes:
        return frame(asdict(self))

    @classmethod
    def decode(cls, encoded: bytes) -> Self:
        fields = read_frame(encoded)
        if not isinstance(fields.get("hosts"), list):
            raise ValueError("missing pilot destinations")
        fields["hosts"] = tuple(fields["hosts"])
        return cls(**fields)
