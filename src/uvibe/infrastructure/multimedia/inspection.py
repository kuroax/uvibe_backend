"""Parse the bounded FFprobe JSON contract independently of executable invocation."""

import json
import re
from fractions import Fraction

from uvibe.features.conversions.application import ProcessingFailed
from uvibe.features.conversions.domain import Failure
from uvibe.features.conversions.media import (
    Container,
    Media,
    MediaInspectionError,
    Stream,
    StreamType,
)

FORMATS = {
    "mov,mp4,m4a,3gp,3g2,mj2": Container.MP4,
    "matroska,webm": Container.MKV,
    "wav": Container.WAV,
    "mp3": Container.MP3,
}


def integer(value: object, *, minimum: int = 1, maximum: int = 2**63 - 1) -> int | None:
    if type(value) is int:
        number = value
    elif isinstance(value, str) and re.fullmatch(r"[0-9]{1,19}", value):
        number = int(value)
    else:
        return None
    return number if minimum <= number <= maximum else None


def duration(value: object) -> float | None:
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,9}(?:\.[0-9]{1,12})?", value):
        value = float(value)
    if isinstance(value, (int, float)) and not isinstance(value, bool) and 0 < value <= 1e9:
        return float(value)
    return None


def rate(value: object) -> Fraction | None:
    if isinstance(value, str) and re.fullmatch(r"[0-9]{1,9}/[0-9]{1,9}", value):
        numerator, denominator = map(int, value.split("/"))
        if numerator > 0 and denominator > 0:
            return Fraction(numerator, denominator)
    return None


def stream_metadata(row: object) -> Stream:
    if not isinstance(row, dict):
        raise MediaInspectionError
    index = integer(row.get("index"), minimum=0, maximum=31)
    if index is None:
        raise MediaInspectionError
    kind = row.get("codec_type")
    stream_type = StreamType.UNKNOWN
    if kind in ("audio", "video"):
        stream_type = StreamType(kind)
    codec = row.get("codec_name")
    return Stream(
        index=index,
        kind=stream_type,
        codec=codec if isinstance(codec, str) and re.fullmatch(r"[a-z0-9_]{1,40}", codec) else None,
        duration=duration(row.get("duration")),
        width=integer(row.get("width"), maximum=16384),
        height=integer(row.get("height"), maximum=16384),
        frame_rate=rate(row.get("avg_frame_rate")),
        sample_rate=integer(row.get("sample_rate"), maximum=384000),
        channels=integer(row.get("channels"), maximum=64),
        bit_rate=integer(row.get("bit_rate")),
    )


def parse_probe(payload: bytes, size: int) -> Media:
    try:
        parsed = json.loads(payload.decode("utf-8"))
    except ValueError, RecursionError:
        raise MediaInspectionError from None
    if not isinstance(parsed, dict):
        raise MediaInspectionError
    reported = parsed.get("format")
    streams = parsed.get("streams")
    if not isinstance(reported, dict) or not isinstance(streams, list) or not 0 < len(streams) <= 8:
        raise MediaInspectionError
    if size <= 0 or integer(reported.get("size")) != size:
        raise MediaInspectionError
    name = reported.get("format_name")
    container = FORMATS.get(name, Container.UNKNOWN) if isinstance(name, str) else Container.UNKNOWN
    if container == Container.MP4:
        tags = reported.get("tags")
        if not isinstance(tags, dict) or tags.get("major_brand") not in ("isom", "mp41", "mp42"):
            container = Container.UNKNOWN
    tracks = tuple(stream_metadata(row) for row in streams)
    if len({track.index for track in tracks}) != len(tracks):
        raise MediaInspectionError
    return Media(
        container,
        duration(reported.get("duration")),
        size,
        tracks,
        integer(reported.get("bit_rate")),
    )


def parse_progress(payload: bytes) -> float:
    progress = payload.splitlines()
    elapsed = [line.partition(b"=")[2] for line in progress if line.startswith(b"out_time_us=")]
    if (
        not progress
        or progress[-1] != b"progress=end"
        or not elapsed
        or not re.fullmatch(rb"[0-9]{1,9}", elapsed[-1])
    ):
        raise ProcessingFailed(Failure.INTEGRITY)
    return int(elapsed[-1]) / 1_000_000
