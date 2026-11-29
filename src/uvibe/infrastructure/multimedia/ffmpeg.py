"""Descriptor-only FFmpeg conversion and FFprobe inspection for trusted fixtures."""

import logging
import os
import re
import signal
import stat
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from time import monotonic

from uvibe.features.artifacts.application import MAX_ARTIFACT_BYTES
from uvibe.features.conversions.application import Checkpoint, ProcessingFailed
from uvibe.features.conversions.domain import Failure, Fixture, Operation
from uvibe.features.conversions.media import Container, Media, MediaInspectionError, MediaPlan
from uvibe.infrastructure.multimedia.inspection import parse_probe
from uvibe.infrastructure.multimedia.launcher import SETUP_ERROR
from uvibe.infrastructure.processes import ProcessResult, observe_checkpoint, supervise_command

logger = logging.getLogger(__name__)
FFMPEG = "/usr/bin/ffmpeg"
FFPROBE = "/usr/bin/ffprobe"
LAUNCHER = Path(__file__).with_name("launcher.py")
FIXTURES = Path("/opt/uvibe/fixtures")
MAX_INPUT_BYTES = 64 * 1024
PROBE_OUTPUT_BYTES = 16 * 1024
DEMUXER = {
    Container.MP4: "mov",
    Container.MKV: "matroska",
    Container.WAV: "wav",
    Container.MP3: "mp3",
}
FIXTURE_FILE = {
    Fixture.AV_MP4: "av-mp4.mp4",
    Fixture.VIDEO_MP4: "video-mp4.mp4",
    Fixture.AV_MKV: "av-mkv.mkv",
    Fixture.TONE_WAV: "tone-wav.wav",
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


@contextmanager
def open_fixture(fixture: Fixture) -> Iterator[int]:
    try:
        directory = os.open(FIXTURES, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError:
        raise ProcessingFailed(Failure.PROCESS) from None
    try:
        info = os.fstat(directory)
        if info.st_uid != 0 or info.st_mode & 0o222:
            raise ProcessingFailed(Failure.PROCESS)
        try:
            fd = os.open(
                FIXTURE_FILE[fixture], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
            )
        except OSError:
            raise ProcessingFailed(Failure.PROCESS) from None
        try:
            info = os.fstat(fd)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != 0
                or info.st_mode & 0o222
                or not 0 < info.st_size <= MAX_INPUT_BYTES
            ):
                raise ProcessingFailed(Failure.PROCESS)
            yield fd
        finally:
            os.close(fd)
    finally:
        os.close(directory)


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


def output_options(plan: MediaPlan) -> tuple[str, ...]:
    audio = ("-map", f"0:{plan.audio.index}")
    if plan.target == Container.MP3:
        return (*audio, "-c:a", "libmp3lame", "-ar", "16000", "-ac", "1", "-b:a", "32k")
    if plan.video is None:
        raise ValueError("video stream required")
    streams = ("-map", f"0:{plan.video.index}", *audio)
    if plan.operation == Operation.REMUX_MP4:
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
            command, fds, checkpoint, remaining, stdout_limit=PROBE_OUTPUT_BYTES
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
    async def inspect(
        self, fd: int, container: Container, checkpoint: Checkpoint, deadline: float
    ) -> Media | None:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= MAX_INPUT_BYTES:
            raise MediaInspectionError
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
        return parse_probe(result.stdout, info.st_size)

    async def convert(
        self, source: int, target: int, plan: MediaPlan, checkpoint: Checkpoint, deadline: float
    ) -> bool:
        os.lseek(source, 0, os.SEEK_SET)
        result = await execute(
            FFMPEG,
            (
                *FFMPEG_OPTIONS,
                *input_options(source, plan.source),
                *output_options(plan),
                "-map_metadata",
                "-1",
                "-map_chapters",
                "-1",
                "-f",
                plan.target.value,
                "-fd",
                str(target),
                "fd:",
            ),
            (source, target),
            checkpoint,
            deadline,
            output_bytes=MAX_ARTIFACT_BYTES,
        )
        if result is None:
            return False
        if result.returncode:
            if os.fstat(target).st_size >= MAX_ARTIFACT_BYTES or b"File too large" in result.stderr:
                raise ProcessingFailed(Failure.RESOURCE)
            if (
                b"No space left on device" in result.stderr
                or b"Disk quota exceeded" in result.stderr
            ):
                raise ProcessingFailed(Failure.STORAGE)
            logger.warning("multimedia_conversion_failed", extra={"outcome": result.returncode})
            raise ProcessingFailed(Failure.PROCESS)
        return True

    async def decode(
        self, fd: int, container: Container, checkpoint: Checkpoint, deadline: float
    ) -> float | None:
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
        progress = result.stdout.splitlines()
        elapsed = [line.partition(b"=")[2] for line in progress if line.startswith(b"out_time_us=")]
        if (
            not progress
            or progress[-1] != b"progress=end"
            or not elapsed
            or not re.fullmatch(rb"[0-9]{1,9}", elapsed[-1])
        ):
            raise ProcessingFailed(Failure.INTEGRITY)
        return int(elapsed[-1]) / 1_000_000
