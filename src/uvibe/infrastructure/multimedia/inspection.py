"""Parse the bounded FFprobe JSON contract independently of executable invocation."""

import json
import math
import re
from fractions import Fraction

from uvibe.features.conversions.application import ProcessingFailed
from uvibe.features.conversions.domain import Failure
from uvibe.features.conversions.media import (
    DURATION_TOLERANCE,
    MAX_MEDIA_SECONDS,
    Container,
    Media,
    MediaInspectionError,
    Stream,
    StreamType,
)
from uvibe.infrastructure.multimedia.protocol import (
    PROBE_OUTPUT_BYTES,
    ProtocolError,
    reject_constant,
    unique_fields,
)

FORMATS = {
    "mov,mp4,m4a,3gp,3g2,mj2": Container.MP4,
    "matroska,webm": Container.MKV,
    "wav": Container.WAV,
    "mp3": Container.MP3,
}
FORMAT_FIELDS = {"format_name", "duration", "size", "bit_rate"}
EMPTY_PROBE_SECTIONS = {"programs", "stream_groups"}
STREAM_FIELDS = {
    "index",
    "codec_type",
    "codec_name",
    "duration",
    "width",
    "height",
    "avg_frame_rate",
    "sample_rate",
    "channels",
    "bit_rate",
}
PROGRESS_FIELDS = {
    b"frame",
    b"fps",
    b"bitrate",
    b"total_size",
    b"out_time_us",
    b"out_time_ms",
    b"out_time",
    b"dup_frames",
    b"drop_frames",
    b"speed",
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


def flat_fields(fields: dict[str, object], allowed: set[str]) -> bool:
    return fields.keys() <= allowed and all(
        value is None
        or type(value) is int
        and -(2**63) <= value < 2**63
        or type(value) is float
        and math.isfinite(value)
        or isinstance(value, str)
        and len(value) <= 80
        and value.isascii()
        and value.isprintable()
        for value in fields.values()
    )


def stream_metadata(row: object) -> Stream:
    if not isinstance(row, dict) or not flat_fields(row, STREAM_FIELDS):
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


def parse_probe(payload: bytes, size: int, *, webm: bool = False) -> Media:
    if not 0 < len(payload) <= PROBE_OUTPUT_BYTES:
        raise MediaInspectionError
    try:
        parsed = json.loads(
            payload.decode("utf-8"), object_pairs_hook=unique_fields, parse_constant=reject_constant
        )
    except ValueError, RecursionError, ProtocolError:
        raise MediaInspectionError from None
    if (
        not isinstance(parsed, dict)
        or parsed.keys() - EMPTY_PROBE_SECTIONS != {"format", "streams"}
        or any(parsed[key] != [] for key in EMPTY_PROBE_SECTIONS & parsed.keys())
    ):
        raise MediaInspectionError
    reported = parsed.get("format")
    streams = parsed.get("streams")
    if not isinstance(reported, dict) or not isinstance(streams, list) or not 0 < len(streams) <= 8:
        raise MediaInspectionError
    tags = reported.pop("tags", {})
    if (
        not isinstance(tags, dict)
        or len(tags) > 1
        or not flat_fields(tags, {"major_brand", "MAJOR_BRAND"})
        or not flat_fields(reported, FORMAT_FIELDS)
    ):
        raise MediaInspectionError
    if size <= 0 or integer(reported.get("size")) != size:
        raise MediaInspectionError
    name = reported.get("format_name")
    container = FORMATS.get(name, Container.UNKNOWN) if isinstance(name, str) else Container.UNKNOWN
    if webm and container == Container.MKV:
        # The executor checks EBML DocType before invoking the shared demuxer.
        container = Container.WEBM
    if container == Container.MP4 and tags.get("major_brand") not in ("isom", "mp41", "mp42"):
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


def parse_progress(payload: bytes, *, max_seconds: float = MAX_MEDIA_SECONDS) -> float:
    if not 0 < len(payload) <= PROBE_OUTPUT_BYTES or not payload.endswith(b"\n"):
        raise ProcessingFailed(Failure.INTEGRITY)
    lines = payload[:-1].split(b"\n")
    if len(lines) > 64:
        raise ProcessingFailed(Failure.INTEGRITY)
    fields: dict[bytes, bytes] = {}
    for line_number, line in enumerate(lines, start=1):
        key, separator, value = line.partition(b"=")
        if key == b"progress":
            if value == b"end" and line_number == len(lines):
                elapsed = fields.get(b"out_time_us", b"")
                if re.fullmatch(rb"[0-9]{1,9}", elapsed):
                    seconds = int(elapsed) / 1_000_000
                    if 0 < seconds <= max_seconds + DURATION_TOLERANCE:
                        return seconds
            if value == b"continue" and line_number < len(lines) and b"out_time_us" in fields:
                fields.clear()
                continue
            break
        if (
            not separator
            or key in fields
            or (key not in PROGRESS_FIELDS and not re.fullmatch(rb"stream_[0-9]+_[0-9]+_q", key))
            or not re.fullmatch(rb"[ -~]{1,80}", value)
        ):
            break
        fields[key] = value
    raise ProcessingFailed(Failure.INTEGRITY)
