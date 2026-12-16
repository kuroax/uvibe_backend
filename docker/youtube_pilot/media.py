"""Descriptor-only conversion and separate verification for the sealed pilot input."""

import asyncio
import hashlib
import json
import os
import re
import stat
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from time import monotonic
from typing import Any, BinaryIO

from uvibe.features.conversions.media import Container, Media, StreamType
from uvibe.infrastructure.multimedia.ffmpeg import (
    FFMPEG,
    FFMPEG_OPTIONS,
    FFPROBE,
    PROBE_FIELDS,
    execute,
)
from uvibe.infrastructure.multimedia.inspection import parse_probe

MAX_BYTES = 32 * 1024**2
SOURCE = Path("/admitted/source.webm")
RECEIPT = Path("/admitted/receipt.json")
OBJECT_ID = "mwC_neW0v-c"
TARGET = Path("/output") / f"{OBJECT_ID}.mp3"


@dataclass(frozen=True)
class Measurement:
    size: int
    sha256: str


def bounded_size(file: BinaryIO) -> int:
    info = os.fstat(file.fileno())
    if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= MAX_BYTES:
        raise ValueError("invalid media size")
    return info.st_size


def measure(file: BinaryIO) -> Measurement:
    size = bounded_size(file)
    file.seek(0)
    digest = hashlib.sha256()
    for chunk in iter(lambda: file.read(65536), b""):
        digest.update(chunk)
    return Measurement(size, digest.hexdigest())


@contextmanager
def open_media(path: Path) -> Iterator[BinaryIO]:
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as file:
        yield file


def authorize(file: BinaryIO) -> tuple[Measurement, float]:
    with open_media(RECEIPT) as receipt:
        approval: dict[str, Any] = json.loads(receipt.read(4096))
        if receipt.read(1):
            raise ValueError("receipt too large")
    observed = measure(file)
    duration = approval["duration"]
    if (
        approval["video_id"] != OBJECT_ID
        or approval["mechanism"] != "yt-dlp"
        or approval["provenance"] != "external_candidate"
        or approval["extractor"] != "Youtube"
        or approval["video_type"] != "not_live"
        or approval["operation"] != "opus-to-mp3"
        or not re.fullmatch(
            r"rr?[0-9]{1,4}---sn-[a-z0-9-]{1,63}\.googlevideo\.com", approval["origin"]
        )
        or type(approval["size"]) is not int
        or approval["size"] != observed.size
        or approval["sha256"] != observed.sha256
        or type(duration) not in (int, float)
        or not 0 < duration <= 1800
    ):
        raise ValueError("media did not match the pilot grant")
    return observed, float(duration)


async def authorized() -> bool:
    return True


def options(file: BinaryIO, fmt: str, codec: str) -> tuple[str, ...]:
    file.seek(0)
    decoders = "mp3,mp3float" if codec == "mp3" else codec
    parser = ("-fflags", "+noparse+nofillin") if fmt == "matroska" else ()
    return (
        "-protocol_whitelist",
        "fd",
        "-format_whitelist",
        fmt,
        "-codec_whitelist",
        decoders,
        "-f",
        fmt,
        "-probesize",
        "1048576",
        "-analyzeduration",
        "2000000",
        "-threads",
        "1",
        *parser,
        "-fd",
        str(file.fileno()),
        "-i",
        "fd:",
    )


async def probe(file: BinaryIO, fmt: str, codec: str, kind: Container, deadline: float) -> Media:
    result = await execute(
        FFPROBE,
        (*options(file, fmt, codec), "-show_entries", PROBE_FIELDS, "-of", "json"),
        (file.fileno(),),
        authorized,
        deadline,
    )
    if result is None or result.returncode or result.stderr or result.stdout_truncated:
        raise ValueError("ffprobe rejected media")
    media = parse_probe(result.stdout, os.fstat(file.fileno()).st_size)
    if (
        media.container != kind
        or media.duration is None
        or len(media.streams) != 1
        or media.streams[0].kind != StreamType.AUDIO
        or media.streams[0].codec != codec
        or media.streams[0].channels not in {1, 2}
    ):
        raise ValueError("unexpected media streams")
    return media


async def decode(file: BinaryIO, fmt: str, codec: str, deadline: float) -> float:
    result = await execute(
        FFMPEG,
        (
            *FFMPEG_OPTIONS,
            "-progress",
            "fd:",
            "-stats_period",
            "120",
            "-err_detect",
            "explode",
            *options(file, fmt, codec),
            "-map",
            "0:a:0",
            "-f",
            "null",
            "-",
        ),
        (file.fileno(),),
        authorized,
        deadline,
    )
    if result is None or result.returncode or result.stderr or result.stdout_truncated:
        raise ValueError("full audio decoding failed")
    entries = re.findall(rb"^out_time_us=([0-9]{1,12})$", result.stdout, re.MULTILINE)
    if not entries or not result.stdout.endswith(b"progress=end\n"):
        raise ValueError("full audio decode did not report completion")
    return int(entries[-1]) / 1_000_000


async def run(mode: str) -> None:
    deadline = monotonic() + 90
    with open_media(SOURCE) as source:
        measured, claimed_duration = authorize(source)
        media = await probe(source, "matroska", "opus", Container.MKV, deadline)
        duration = media.duration
        if duration is None or abs(duration - claimed_duration) > 1.5:
            raise ValueError("source duration disagrees with acquisition metadata")
        if mode == "convert":
            with TARGET.open("xb+") as output:
                result = await execute(
                    FFMPEG,
                    (
                        *FFMPEG_OPTIONS,
                        "-err_detect",
                        "explode",
                        *options(source, "matroska", "opus"),
                        "-map",
                        "0:a:0",
                        "-map_metadata",
                        "-1",
                        "-map_chapters",
                        "-1",
                        "-c:a",
                        "libmp3lame",
                        "-q:a",
                        "2",
                        "-f",
                        "mp3",
                        "-fd",
                        str(output.fileno()),
                        "fd:",
                    ),
                    (source.fileno(), output.fileno()),
                    authorized,
                    deadline,
                    output_bytes=MAX_BYTES,
                )
                if result is None or result.returncode or result.stderr:
                    raise ValueError("MP3 conversion failed")
                bounded_size(output)
        else:
            with open_media(TARGET) as output:
                encoded = await probe(output, "mp3", "mp3", Container.MP3, deadline)
                source_decode = await decode(source, "matroska", "opus", deadline)
                output_decode = await decode(output, "mp3", "mp3", deadline)
                if encoded.duration is None or any(
                    abs(seconds - duration) > 0.20
                    for seconds in (encoded.duration, source_decode, output_decode)
                ):
                    raise ValueError("input and output durations disagree")
                verified = measure(output)
                print(
                    json.dumps(
                        {
                            "video_id": OBJECT_ID,
                            "input": {
                                "codec": "opus",
                                "seconds": duration,
                                "decoded": source_decode,
                                "bytes": measured.size,
                                "sha256": measured.sha256,
                            },
                            "output": {
                                "codec": "mp3",
                                "seconds": encoded.duration,
                                "decoded": output_decode,
                                "bytes": verified.size,
                                "sha256": verified.sha256,
                            },
                        }
                    )
                )


if __name__ == "__main__":
    if sys.argv[1:] not in (["convert"], ["verify"]):
        raise SystemExit("expected convert or verify")
    os.umask(0o077)
    try:
        asyncio.run(run(sys.argv[1]))
    except Exception:
        raise SystemExit("pilot multimedia operation failed") from None
