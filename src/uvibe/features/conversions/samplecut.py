"""Conversion policy for the scoped SampleCut pilot."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from functools import partial
from time import monotonic
from typing import BinaryIO

from uvibe.features.artifacts.application import Artifact, ArtifactStorage
from uvibe.features.conversions.application import Checkpoint, PreparedResult, ProcessingFailed
from uvibe.features.conversions.domain import Attempt, Dispatch, Failure, YouTubeMediaRequest
from uvibe.features.conversions.media import (
    DURATION_TOLERANCE,
    Container,
    MediaEngine,
    MediaInspectionError,
    StreamType,
)
from uvibe.infrastructure.processes import observe_checkpoint

VIDEO_ID = "0qyR7CCOY_w"
MAX_MP3_BYTES = 16 * 1024**2
MEDIA_SECONDS = 285
LENGTH_TOLERANCE = 3
ACQUISITION_SECONDS = 210
type AcquireMP3 = Callable[
    [Dispatch, BinaryIO, Checkpoint, float], Awaitable[tuple[int, str] | None]
]


@dataclass(frozen=True)
class SampleCutProcessor:
    storage: ArtifactStorage
    acquire: AcquireMP3
    media: MediaEngine
    validation_seconds: int
    storage_headroom_bytes: int

    async def prepare(self, attempt: Attempt, checkpoint: Checkpoint) -> PreparedResult | None:
        workload = attempt.workload
        if not isinstance(workload, YouTubeMediaRequest) or workload.video_id != VIDEO_ID:
            raise ProcessingFailed(Failure.UNSUPPORTED)
        if not await observe_checkpoint(checkpoint):
            return None
        self.storage.require_space(2 * MAX_MP3_BYTES, 4, self.storage_headroom_bytes)
        with (
            self.storage.output(attempt.artifact_id) as fd,
            open(fd, "wb", closefd=False, buffering=0) as stream,
        ):
            received = await self.acquire(
                attempt.dispatch, stream, checkpoint, monotonic() + ACQUISITION_SECONDS
            )
        if received is None or not await observe_checkpoint(checkpoint):
            return None
        deadline = monotonic() + self.validation_seconds
        size, digest = received
        artifact = Artifact(attempt.artifact_id, size, digest)
        with self.storage.candidate(artifact.id) as source:
            try:
                media = await self.media.inspect(
                    source.fileno(), Container.MP3, checkpoint, deadline
                )
            except MediaInspectionError:
                raise ProcessingFailed(Failure.INTEGRITY) from None
            if media is None:
                return None
            if (
                media.container != Container.MP3
                or media.size != size
                or media.duration is None
                or abs(media.duration - MEDIA_SECONDS) > LENGTH_TOLERANCE
                or len(media.streams) != 1
                or media.streams[0].kind != StreamType.AUDIO
                or media.streams[0].codec != "mp3"
            ):
                raise ProcessingFailed(Failure.INTEGRITY)
            decoded = await self.media.decode(source.fileno(), Container.MP3, checkpoint, deadline)
            if decoded is None:
                return None
            if abs(decoded - media.duration) > DURATION_TOLERANCE:
                raise ProcessingFailed(Failure.INTEGRITY)
        if not await observe_checkpoint(checkpoint):
            return None
        self.storage.prepare(artifact)
        if monotonic() >= deadline:
            raise ProcessingFailed(Failure.DEADLINE)
        return PreparedResult(artifact, partial(self.storage.install, artifact.id))
