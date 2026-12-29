import json
from dataclasses import replace
from fractions import Fraction

import pytest

from uvibe.features.conversions.application import ProcessingFailed
from uvibe.features.conversions.domain import Failure, Fixture, MediaRequest, Operation
from uvibe.features.conversions.media import (
    Container,
    Media,
    MediaInspectionError,
    Stream,
    StreamType,
    plan_media,
    plan_pilot_webm,
    verify_media,
)
from uvibe.infrastructure.multimedia.ffmpeg import require_webm_header
from uvibe.infrastructure.multimedia.inspection import parse_probe, parse_progress
from uvibe.pilot_media import PilotProcessingProfile


def test_probe_maps_typed_metadata_and_tolerates_unknown_optional_values() -> None:
    metadata = {
        "programs": [],
        "stream_groups": [],
        "format": {
            "format_name": "mov,mp4,m4a,3gp,3g2,mj2",
            "tags": {"major_brand": "isom"},
            "duration": "2.000000",
            "size": "1234",
            "bit_rate": "4936",
        },
        "streams": [
            {
                "index": 5,
                "codec_type": "audio",
                "codec_name": "aac",
                "sample_rate": "48000",
                "channels": 1,
                "bit_rate": "N/A",
                "duration": "NaN",
            },
            {
                "index": 2,
                "codec_type": "video",
                "codec_name": "h264",
                "width": 160,
                "height": 96,
                "avg_frame_rate": "24000/1000",
            },
            {"index": 7, "codec_type": "new-stream", "codec_name": "N/A", "avg_frame_rate": "0/0"},
        ],
    }
    result = parse_probe(json.dumps(metadata).encode(), 1234)
    assert result == Media(
        Container.MP4,
        2.0,
        1234,
        (
            Stream(5, StreamType.AUDIO, "aac", sample_rate=48000, channels=1),
            Stream(2, StreamType.VIDEO, "h264", width=160, height=96, frame_rate=Fraction(24)),
            Stream(7, StreamType.UNKNOWN, None),
        ),
        bit_rate=4936,
    )
    metadata["format"]["tags"]["major_brand"] = "qt  "
    assert parse_probe(json.dumps(metadata).encode(), 1234).container == Container.UNKNOWN


@pytest.mark.parametrize(
    "payload",
    [
        b"[",
        b"\xff",
        b"null",
        b'{"format":{},"streams":[{"index":0}]}',
        b'{"format":{"size":"100"},"streams":[{"index":true}]}',
        b'{"format":{"size":"100"},"streams":[{"index":0},{"index":0}]}',
        b'{"format":{"size":"99"},"streams":[{"index":0}]}',
        b'{"format":{"size":"99","size":"100"},"streams":[{"index":0}]}',
        b'{"format":{"size":"100","tags":{"major_brand":["isom"]}},"streams":[{"index":0}]}',
        b'{"format":{"size":"100","duration":1e999},"streams":[{"index":0}]}',
        b'{"format":{"size":"100"},"streams":[{"index":0,"codec_name":{}}]}',
        b'{"format":{"size":"100"},"streams":[{"index":0,"surplus":""}]}',
        b'{"format":{"size":"100"},"streams":[{"index":0}],"extra":[]}',
        b'{"format":{"size":"100"},"streams":[{"index":0}],"programs":[{}]}',
        b'{"format":{"size":"100"},"streams":[{"index":0}]}' + b" " * 16384,
    ],
)
def test_malformed_probe_is_rejected(payload: bytes) -> None:
    with pytest.raises(MediaInspectionError):
        parse_probe(payload, 100)


def test_matroska_probe_accepts_ffprobe_uppercase_tag() -> None:
    payload = (
        b'{"format":{"format_name":"matroska,webm","size":"100",'
        b'"tags":{"MAJOR_BRAND":"isom"}},"streams":[{"index":0}]}'
    )
    assert parse_probe(payload, 100).container == Container.MKV


def test_decode_progress_requires_terminal_bounded_duration() -> None:
    assert (
        parse_progress(b"out_time_us=0\nprogress=continue\nout_time_us=2000000\nprogress=end\n")
        == 2
    )
    for payload in (
        b"out_time_us=2000000\nprogress=continue\nprogress=end\n",
        b"out_time_us=1000000\nout_time_us=2000000\nprogress=end\n",
        b"out_time_us=2000000\nsurplus=1\nprogress=end\n",
        b"out_time_us=2000000\nprogress=end\nprogress=end\n",
        b"out_time_us=999999999\nprogress=end\n",
    ):
        with pytest.raises(ProcessingFailed) as error:
            parse_progress(payload)
        assert error.value.failure == Failure.INTEGRITY


def test_remux_selects_inspected_streams_and_validates_output_characteristics() -> None:
    audio = Stream(3, StreamType.AUDIO, "aac", duration=2.0, sample_rate=48000, channels=1)
    video = Stream(
        7, StreamType.VIDEO, "h264", duration=2.0, width=160, height=96, frame_rate=Fraction(24)
    )
    source = Media(Container.MKV, 2.0, 25000, (audio, video))
    plan = plan_media(MediaRequest(Operation.REMUX_MP4, Fixture.AV_MKV), source)
    assert (plan.operation, plan.video, plan.audio) == (Operation.REMUX_MP4, video, audio)
    result = replace(
        source,
        container=Container.MP4,
        duration=2.03,
        streams=(audio, replace(video, frame_rate=Fraction(48000, 1999))),
    )
    verify_media(plan, result)
    for candidate in (
        source,
        replace(result, duration=1.5),
        replace(result, streams=(audio,)),
        replace(result, streams=(replace(audio, channels=2), video)),
        replace(result, streams=(audio, replace(video, width=200))),
        replace(result, streams=(audio, replace(video, frame_rate=Fraction(25)))),
    ):
        with pytest.raises(ProcessingFailed) as error:
            verify_media(plan, candidate)
        assert error.value.failure == Failure.INTEGRITY


def test_audio_selection_requires_a_supported_and_unambiguous_track() -> None:
    request = MediaRequest(Operation.EXTRACT_MP3, Fixture.AV_MP4)
    audio = Stream(5, StreamType.AUDIO, "aac", sample_rate=48000, channels=1)
    source = Media(Container.MP4, 2.0, 25000, (audio,))
    assert plan_media(request, source).target == Container.MP3
    for streams in ((), (audio, replace(audio, index=6)), (replace(audio, codec="opus"),)):
        with pytest.raises(ProcessingFailed) as error:
            plan_media(request, replace(source, streams=streams))
        assert error.value.failure == Failure.UNSUPPORTED


def test_webm_requires_the_ebml_document_type() -> None:
    doctype = b"\x42\x82\x84webm"
    require_webm_header(b"\x1a\x45\xdf\xa3\x87" + doctype)
    for bad in (
        b"\x1a\x45\xdf\xa3\x8b\x42\x82\x88matroska",
        b"\x1a\x45\xdf\xa3\xff" + doctype,
        b"\x1a\x45\xdf\xa3\x87" + doctype[:-1],
        b"\x1a\x45\xdf\xa3\x8e" + doctype * 2,
    ):
        with pytest.raises(MediaInspectionError):
            require_webm_header(bad)


def test_webm_pilot_plan_requires_one_bounded_mono_opus_stream() -> None:
    audio = Stream(0, StreamType.AUDIO, "opus", sample_rate=48000, channels=1)
    source = Media(Container.WEBM, 1.75, 8000, (audio,))
    plan = plan_pilot_webm(source)
    assert (plan.operation, plan.target, plan.audio, plan.video) == (
        Operation.EXTRACT_MP3,
        Container.MP3,
        audio,
        None,
    )
    for candidate in (
        replace(source, container=Container.MKV),
        replace(source, duration=4.01),
        replace(source, streams=(replace(audio, codec="vorbis"),)),
        replace(source, streams=(replace(audio, channels=2),)),
        replace(source, streams=(audio, Stream(1, StreamType.VIDEO, "vp9"))),
    ):
        with pytest.raises(ProcessingFailed) as error:
            plan_pilot_webm(candidate)
        assert error.value.failure == Failure.UNSUPPORTED


def test_youtube_webm_plan_accepts_stereo_within_the_profile_duration() -> None:
    limits = PilotProcessingProfile.YOUTUBE_WEBM.limits
    stereo = Stream(0, StreamType.AUDIO, "opus", sample_rate=48000, channels=2)
    source = Media(Container.WEBM, 60, 384 * 1024, (stereo,))
    assert (
        plan_pilot_webm(
            source, max_seconds=limits.media_seconds, max_channels=limits.max_input_channels
        ).audio
        == stereo
    )
    with pytest.raises(ProcessingFailed):
        plan_pilot_webm(
            replace(source, duration=limits.media_seconds + 1),
            max_seconds=limits.media_seconds,
            max_channels=limits.max_input_channels,
        )
