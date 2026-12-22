"""Business lifecycle and the authority carried by a claimed attempt."""

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import ClassVar
from uuid import UUID

from uvibe.features.artifacts.application import Artifact
from uvibe.features.media_sources import Fixture as Fixture


class State(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    RETRYABLE = "retryable"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


class Failure(StrEnum):
    PROCESS = "process_failed"
    DEADLINE = "deadline_exceeded"
    STORAGE = "storage_unavailable"
    INTEGRITY = "invalid_output"
    STALLED = "attempt_stalled"
    DISPATCH = "dispatch_unavailable"
    UNSUPPORTED = "unsupported_media"
    RESOURCE = "resource_exhausted"
    AUTHORIZATION_REVOKED = "authorization_revoked"
    AUTHORIZATION_EXPIRED = "authorization_expired"


class Operation(StrEnum):
    EXTRACT_MP3 = "extract-mp3"
    WAV_TO_MP3 = "wav-to-mp3"
    REMUX_MP4 = "remux-mp4"
    TRANSCODE_MP4 = "transcode-mp4"


@dataclass(frozen=True)
class MediaRequest:
    operation: Operation
    fixture: Fixture


@dataclass(frozen=True)
class SealedMediaRequest:
    operation: Operation
    acquisition_id: UUID


@dataclass(frozen=True)
class YouTubeMediaRequest:
    video_id: str = field(repr=False)
    operation: ClassVar[Operation] = Operation.EXTRACT_MP3


type Workload = int | MediaRequest | SealedMediaRequest | YouTubeMediaRequest


@dataclass(frozen=True)
class Job:
    id: UUID
    state: State
    created_at: datetime
    updated_at: datetime
    failure: Failure | None
    artifact: Artifact | None
    result_available: bool


@dataclass(frozen=True)
class Dispatch:
    job_id: UUID
    generation: int
    queue_id: int


@dataclass(frozen=True)
class Attempt:
    dispatch: Dispatch
    token: UUID
    artifact_id: UUID
    workload: Workload


def recovery_reason(
    state: State, failure: Failure | None, dispatch_phase: str, queue_stalled: bool
) -> Failure | None:
    if state == State.RETRYABLE:
        return failure
    if dispatch_phase in {"missing", "settled"}:
        return Failure.DISPATCH
    if state == State.RUNNING or queue_stalled:
        return Failure.STALLED
    return None
