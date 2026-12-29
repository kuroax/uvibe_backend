"""Trusted media intent, inspection contract, and conversion policy."""

from dataclasses import dataclass
from enum import StrEnum
from fractions import Fraction
from typing import Protocol

from uvibe.features.conversions.application import Checkpoint, ProcessingFailed
from uvibe.features.conversions.domain import Failure, Fixture, MediaRequest, Operation


class Container(StrEnum):
    MP4 = "mp4"
    MKV = "mkv"
    WEBM = "webm"
    WAV = "wav"
    MP3 = "mp3"
    UNKNOWN = "unknown"


class StreamType(StrEnum):
    AUDIO = "audio"
    VIDEO = "video"
    UNKNOWN = "unknown"


FIXTURE_FORMAT = {
    Fixture.AV_MP4: Container.MP4,
    Fixture.VIDEO_MP4: Container.MP4,
    Fixture.AV_MKV: Container.MKV,
    Fixture.TONE_WAV: Container.WAV,
}

INPUT_FORMAT = {
    Operation.EXTRACT_MP3: Container.MP4,
    Operation.WAV_TO_MP3: Container.WAV,
    Operation.REMUX_MP4: Container.MKV,
    Operation.TRANSCODE_MP4: Container.MKV,
}

MAX_MEDIA_SECONDS = 4
DURATION_TOLERANCE = 0.15
VIDEO_PROFILE = ("h264", 160, 96)
VIDEO_FRAME_RATE = Fraction(24)
REMUX_FRAME_RATE_TOLERANCE = Fraction(1, 20)


@dataclass(frozen=True)
class Stream:
    index: int
    kind: StreamType
    codec: str | None
    duration: float | None = None
    width: int | None = None
    height: int | None = None
    frame_rate: Fraction | None = None
    sample_rate: int | None = None
    channels: int | None = None
    bit_rate: int | None = None


@dataclass(frozen=True)
class Media:
    container: Container
    duration: float | None
    size: int
    streams: tuple[Stream, ...]
    bit_rate: int | None = None


@dataclass(frozen=True)
class MediaPlan:
    operation: Operation
    source: Container
    target: Container
    duration: float
    audio: Stream
    video: Stream | None = None


class MediaInspectionError(Exception):
    """The probe did not return usable metadata."""


class MediaEngine(Protocol):
    async def inspect(
        self, fd: int, container: Container, checkpoint: Checkpoint, deadline: float
    ) -> Media | None: ...
    async def convert(
        self, source: int, target: int, plan: MediaPlan, checkpoint: Checkpoint, deadline: float
    ) -> bool: ...
    async def decode(
        self, fd: int, container: Container, checkpoint: Checkpoint, deadline: float
    ) -> float | None: ...


def require_supported_source(request: MediaRequest) -> None:
    # The only admitted source contract is a generated fixture selected by its packaged ID.
    if (
        not isinstance(request.fixture, Fixture)
        or not isinstance(request.operation, Operation)
        or FIXTURE_FORMAT[request.fixture] != INPUT_FORMAT[request.operation]
    ):
        raise ProcessingFailed(Failure.UNSUPPORTED)


def plan_media(request: MediaRequest, source: Media) -> MediaPlan:
    require_supported_source(request)
    return plan_operation(request.operation, source)


def plan_pilot_webm(
    source: Media, *, max_seconds: int = MAX_MEDIA_SECONDS, max_channels: int = 1
) -> MediaPlan:
    if (
        source.container != Container.WEBM
        or source.duration is None
        or not 0 < source.duration <= max_seconds
        or len(source.streams) != 1
    ):
        raise ProcessingFailed(Failure.UNSUPPORTED)
    (audio,) = source.streams
    if (
        (audio.kind, audio.codec, audio.sample_rate) != (StreamType.AUDIO, "opus", 48000)
        or audio.channels is None
        or not 0 < audio.channels <= max_channels
        or (audio.duration is not None and not 0 < audio.duration <= max_seconds)
    ):
        raise ProcessingFailed(Failure.UNSUPPORTED)
    return MediaPlan(Operation.EXTRACT_MP3, Container.WEBM, Container.MP3, source.duration, audio)


def plan_operation(operation: Operation, source: Media) -> MediaPlan:
    if source.container != INPUT_FORMAT[operation] or (
        source.duration is None or not 0 < source.duration <= MAX_MEDIA_SECONDS
    ):
        raise ProcessingFailed(Failure.UNSUPPORTED)
    audio = [stream for stream in source.streams if stream.kind == StreamType.AUDIO]
    video = [stream for stream in source.streams if stream.kind == StreamType.VIDEO]
    codec = "pcm_s16le" if source.container == Container.WAV else "aac"
    if len(audio) != 1 or audio[0].codec != codec:
        raise ProcessingFailed(Failure.UNSUPPORTED)
    track = audio[0]
    if (
        track.sample_rate not in {16000, 48000}
        or track.channels != 1
        or track.duration is not None
        and track.duration > MAX_MEDIA_SECONDS + DURATION_TOLERANCE
    ):
        raise ProcessingFailed(Failure.UNSUPPORTED)
    if operation in {Operation.EXTRACT_MP3, Operation.WAV_TO_MP3}:
        return MediaPlan(
            operation,
            source.container,
            Container.MP3,
            track.duration or source.duration,
            track,
        )
    if len(video) != 1 or len(source.streams) != 2:
        raise ProcessingFailed(Failure.UNSUPPORTED)
    picture = video[0]
    if (
        picture.codec,
        picture.width,
        picture.height,
    ) != VIDEO_PROFILE or picture.frame_rate != VIDEO_FRAME_RATE:
        raise ProcessingFailed(Failure.UNSUPPORTED)
    if track.sample_rate != 48000:
        raise ProcessingFailed(Failure.UNSUPPORTED)
    return MediaPlan(operation, source.container, Container.MP4, source.duration, track, picture)


def verify_media(plan: MediaPlan, output: Media) -> None:
    if (
        output.container != plan.target
        or output.duration is None
        or abs(output.duration - plan.duration) > DURATION_TOLERANCE
        or len(output.streams) != (1 if plan.video is None else 2)
    ):
        raise ProcessingFailed(Failure.INTEGRITY)
    audio = next((stream for stream in output.streams if stream.kind == StreamType.AUDIO), None)
    codec, rate = ("mp3", 16000) if plan.target == Container.MP3 else ("aac", 48000)
    if (
        audio is None
        or (audio.codec, audio.sample_rate, audio.channels) != (codec, rate, 1)
        or audio.duration is None
        or abs(audio.duration - plan.duration) > DURATION_TOLERANCE
    ):
        raise ProcessingFailed(Failure.INTEGRITY)
    if plan.video is not None:
        picture = next(
            (stream for stream in output.streams if stream.kind == StreamType.VIDEO), None
        )
        if (
            picture is None
            or (
                picture.codec,
                picture.width,
                picture.height,
            )
            != VIDEO_PROFILE
            or picture.frame_rate is None
            or abs(picture.frame_rate - VIDEO_FRAME_RATE)
            > (REMUX_FRAME_RATE_TOLERANCE if plan.operation == Operation.REMUX_MP4 else 0)
            or picture.duration is None
            or abs(picture.duration - plan.duration) > DURATION_TOLERANCE
        ):
            raise ProcessingFailed(Failure.INTEGRITY)
