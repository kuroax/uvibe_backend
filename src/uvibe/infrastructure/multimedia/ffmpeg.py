"""Descriptor-only FFmpeg conversion and FFprobe inspection."""

import logging
import os
import signal
import stat
import sys
from pathlib import Path
from time import monotonic

from uvibe.features.artifacts.application import MAX_ARTIFACT_BYTES
from uvibe.features.conversions.application import Checkpoint, ProcessingFailed
from uvibe.features.conversions.domain import Failure, Operation
from uvibe.features.conversions.media import (
    DURATION_TOLERANCE,
    MAX_MEDIA_SECONDS,
    Container,
    Media,
    MediaInspectionError,
    MediaPlan,
    StreamType,
    plan_pilot_webm,
)
from uvibe.infrastructure.multimedia.inspection import parse_probe, parse_progress
from uvibe.infrastructure.multimedia.launcher import SETUP_ERROR
from uvibe.infrastructure.multimedia.protocol import MAX_INPUT_BYTES, PROBE_OUTPUT_BYTES, Profile
from uvibe.infrastructure.processes import ProcessResult, observe_checkpoint, supervise_command
from uvibe.pilot_media import PilotProcessingProfile, ProcessingLimits

logger = logging.getLogger(__name__)
FFMPEG = "/usr/bin/ffmpeg"
FFPROBE = "/usr/bin/ffprobe"
LAUNCHER = Path(__file__).with_name("launcher.py")
DEMUXER = {
    Container.MP4: "mov",
    Container.MKV: "matroska",
    Container.WEBM: "matroska",
    Container.WAV: "wav",
    Container.MP3: "mp3",
}
LIMITS = ("-max_alloc", "16777216", "-cpucount", "1")
FFMPEG_OPTIONS = (
    "-nostdin",
    "-nostats",
    "-n",
    "-xerror",
    "-filter_threads",
    "1",
    "-filter_complex_threads",
    "1",
)
PROBE_FIELDS = (
    "format=format_name,duration,size,bit_rate:format_tags=major_brand:"
    "stream=index,codec_type,codec_name,duration,width,height,avg_frame_rate,sample_rate,channels,bit_rate"
)


def ebml_width(first: int, maximum: int) -> int:
    width = 9 - first.bit_length()
    if width > maximum:
        raise MediaInspectionError
    return width


def ebml_size(data: bytes, offset: int) -> tuple[int, int]:
    width = ebml_width(data[offset], 8)
    end = offset + width
    if end > len(data):
        raise MediaInspectionError
    marker = 1 << (7 * width)
    size = int.from_bytes(data[offset:end], "big") ^ marker
    if size == marker - 1:
        raise MediaInspectionError
    return size, end


def require_webm_header(data: bytes) -> None:
    # FFprobe reports Matroska and WebM under the same demuxer name.
    if not data.startswith(b"\x1a\x45\xdf\xa3"):
        raise MediaInspectionError
    try:
        size, position = ebml_size(data, 4)
        end = position + size
        if end > len(data):
            raise MediaInspectionError
        webm = False
        while position < end:
            id_end = position + ebml_width(data[position], 4)
            element = data[position:id_end]
            size, start = ebml_size(data, id_end)
            position = start + size
            if position > end:
                raise MediaInspectionError
            if element == b"\x42\x82":
                if webm or data[start:position] != b"webm":
                    raise MediaInspectionError
                webm = True
    except IndexError:
        raise MediaInspectionError from None
    if not webm:
        raise MediaInspectionError


def input_options(fd: int, container: Container) -> tuple[str, ...]:
    demuxer = DEMUXER[container]
    mov = ("-enable_drefs", "0", "-use_absolute_path", "0") if container == Container.MP4 else ()
    return (
        "-protocol_whitelist",
        "fd",
        "-format_whitelist",
        demuxer,
        "-f",
        demuxer,
        "-probesize",
        str(MAX_INPUT_BYTES),
        "-analyzeduration",
        "2000000",
        "-threads",
        "1",
        *mov,
        "-fd",
        str(fd),
        "-i",
        "fd:",
    )


def output_options(profile: Profile, limits: ProcessingLimits | None = None) -> tuple[str, ...]:
    audio = ("-map", f"0:{profile.audio}")
    if profile.video is None:
        rate, channels, bitrate = (
            (limits.sample_rate, limits.channels, limits.bitrate)
            if limits is not None
            else (16000, 1, 32000)
        )
        return (
            *audio,
            "-c:a",
            "libmp3lame",
            "-ar",
            str(rate),
            "-ac",
            str(channels),
            "-b:a",
            str(bitrate),
        )
    streams = ("-map", f"0:{profile.video}", *audio)
    if profile.operation == Operation.REMUX_MP4:
        return (*streams, "-c", "copy")
    return (
        *streams,
        "-c:v",
        "libx264",
        "-threads:v",
        "1",
        "-preset",
        "veryfast",
        "-crf",
        "27",
        "-pix_fmt",
        "yuv420p",
        "-c:a",
        "aac",
        "-threads:a",
        "1",
        "-b:a",
        "48k",
    )


async def execute(
    tool: str,
    options: tuple[str, ...],
    fds: tuple[int, ...],
    checkpoint: Checkpoint,
    deadline: float,
    *,
    output_bytes: int = 0,
) -> ProcessResult | None:
    if not await observe_checkpoint(checkpoint):
        return None
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise ProcessingFailed(Failure.DEADLINE)
    command = (
        sys.executable,
        "-I",
        str(LAUNCHER),
        tool,
        str(output_bytes),
        "-hide_banner",
        "-loglevel",
        "error",
        *LIMITS,
        *options,
    )
    try:
        result = await supervise_command(
            command,
            fds,
            checkpoint,
            remaining,
            stdout_limit=PROBE_OUTPUT_BYTES,
            drop_identity=os.geteuid() == 0,
        )
    except OSError:
        raise ProcessingFailed(Failure.PROCESS) from None
    if result.reason == "authority_lost":
        return None
    if result.reason == "deadline":
        raise ProcessingFailed(Failure.DEADLINE)
    if result.returncode == SETUP_ERROR:
        raise ProcessingFailed(Failure.PROCESS)
    if result.returncode < 0 and result.returncode in {-signal.SIGXFSZ, -signal.SIGKILL}:
        raise ProcessingFailed(Failure.RESOURCE)
    return result


class FFmpeg:
    def __init__(self, processing_profile: PilotProcessingProfile | None = None) -> None:
        self.processing_profile = processing_profile

    async def probe(
        self,
        fd: int,
        container: Container,
        checkpoint: Checkpoint,
        deadline: float,
        *,
        max_input_bytes: int = MAX_INPUT_BYTES,
    ) -> bytes | None:
        limits = self.processing_profile.limits if self.processing_profile is not None else None
        if limits is not None:
            if container not in {Container.WEBM, Container.MP3}:
                raise MediaInspectionError
            max_input_bytes = (
                limits.input_bytes if container == Container.WEBM else limits.output_bytes
            )
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= max_input_bytes:
            raise MediaInspectionError
        if container == Container.WEBM:
            require_webm_header(os.pread(fd, info.st_size, 0))
        os.lseek(fd, 0, os.SEEK_SET)
        result = await execute(
            FFPROBE,
            (*input_options(fd, container), "-show_entries", PROBE_FIELDS, "-of", "json"),
            (fd,),
            checkpoint,
            deadline,
        )
        if result is None:
            return None
        if result.returncode or result.stdout_truncated:
            raise MediaInspectionError
        if limits is not None:
            media = parse_probe(result.stdout, info.st_size, webm=container == Container.WEBM)
            if container == Container.WEBM:
                try:
                    plan_pilot_webm(
                        media,
                        max_seconds=limits.media_seconds,
                        max_channels=limits.max_input_channels,
                    )
                except ProcessingFailed:
                    raise MediaInspectionError from None
            elif (
                media.container != Container.MP3
                or media.duration is None
                or not 0 < media.duration <= limits.media_seconds + DURATION_TOLERANCE
                or len(media.streams) != 1
                or (
                    media.streams[0].kind,
                    media.streams[0].codec,
                    media.streams[0].sample_rate,
                    media.streams[0].channels,
                    media.streams[0].bit_rate,
                )
                != (StreamType.AUDIO, "mp3", limits.sample_rate, limits.channels, limits.bitrate)
            ):
                raise MediaInspectionError
        return result.stdout

    async def inspect(
        self, fd: int, container: Container, checkpoint: Checkpoint, deadline: float
    ) -> Media | None:
        payload = await self.probe(fd, container, checkpoint, deadline)
        return (
            None
            if payload is None
            else parse_probe(payload, os.fstat(fd).st_size, webm=container == Container.WEBM)
        )

    async def encode(
        self,
        source: int,
        target: int,
        profile: Profile,
        checkpoint: Checkpoint,
        deadline: float,
        *,
        container: Container,
    ) -> bool:
        limits = self.processing_profile.limits if self.processing_profile is not None else None
        max_seconds = limits.media_seconds if limits is not None else MAX_MEDIA_SECONDS
        max_output_bytes = limits.output_bytes if limits is not None else MAX_ARTIFACT_BYTES
        if limits is not None and (
            container != Container.WEBM or profile.operation != Operation.EXTRACT_MP3
        ):
            raise ProcessingFailed(Failure.UNSUPPORTED)
        if container == Container.WEBM:
            try:
                inspected = await self.inspect(source, container, checkpoint, deadline)
            except MediaInspectionError:
                raise ProcessingFailed(Failure.UNSUPPORTED) from None
            if inspected is None:
                return False
            plan = plan_pilot_webm(
                inspected,
                max_seconds=max_seconds,
                max_channels=limits.max_input_channels if limits else 1,
            )
            if profile != Profile.from_plan(plan):
                raise ProcessingFailed(Failure.UNSUPPORTED)
        os.lseek(source, 0, os.SEEK_SET)
        result = await execute(
            FFMPEG,
            (
                *FFMPEG_OPTIONS,
                *(("-progress", "fd:", "-stats_period", "60") if limits is not None else ()),
                *input_options(source, container),
                *output_options(profile, limits),
                "-map_metadata",
                "-1",
                "-map_chapters",
                "-1",
                "-f",
                profile.target.value,
                "-fd",
                str(target),
                "fd:",
            ),
            (source, target),
            checkpoint,
            deadline,
            output_bytes=max_output_bytes,
        )
        if result is None:
            return False
        if result.returncode:
            if os.fstat(target).st_size >= max_output_bytes or b"File too large" in result.stderr:
                raise ProcessingFailed(Failure.RESOURCE)
            if (
                b"No space left on device" in result.stderr
                or b"Disk quota exceeded" in result.stderr
            ):
                raise ProcessingFailed(Failure.STORAGE)
            logger.warning("multimedia_conversion_failed", extra={"outcome": result.returncode})
            raise ProcessingFailed(Failure.PROCESS)
        if limits is not None:
            if result.stdout_truncated:
                raise ProcessingFailed(Failure.INTEGRITY)
            parse_progress(result.stdout, max_seconds=limits.media_seconds)
        return True

    async def convert(
        self, source: int, target: int, plan: MediaPlan, checkpoint: Checkpoint, deadline: float
    ) -> bool:
        return await self.encode(
            source, target, Profile.from_plan(plan), checkpoint, deadline, container=plan.source
        )

    async def decode_progress(
        self, fd: int, container: Container, checkpoint: Checkpoint, deadline: float
    ) -> bytes | None:
        limits = self.processing_profile.limits if self.processing_profile is not None else None
        if limits is not None and (
            container != Container.MP3 or not 0 < os.fstat(fd).st_size <= limits.output_bytes
        ):
            raise ProcessingFailed(Failure.INTEGRITY)
        os.lseek(fd, 0, os.SEEK_SET)
        result = await execute(
            FFMPEG,
            (
                *FFMPEG_OPTIONS,
                "-progress",
                "fd:",
                "-stats_period",
                "60",
                "-err_detect",
                "explode",
                *input_options(fd, container),
                "-map",
                "0",
                "-threads",
                "1",
                "-f",
                "null",
                "-",
            ),
            (fd,),
            checkpoint,
            deadline,
        )
        if result is None:
            return None
        if result.returncode or result.stdout_truncated:
            raise ProcessingFailed(Failure.INTEGRITY)
        if limits is not None:
            parse_progress(result.stdout, max_seconds=limits.media_seconds)
        return result.stdout

    async def decode(
        self, fd: int, container: Container, checkpoint: Checkpoint, deadline: float
    ) -> float | None:
        payload = await self.decode_progress(fd, container, checkpoint, deadline)
        limit = (
            self.processing_profile.limits.media_seconds
            if self.processing_profile is not None
            else MAX_MEDIA_SECONDS
        )
        return None if payload is None else parse_progress(payload, max_seconds=limit)
