import json
from dataclasses import replace
from io import BytesIO
from pathlib import Path
from typing import Any
from urllib.parse import urlencode
from uuid import uuid4

import pytest
from acquire import acquire
from policy import (
    MAX_FORMATS,
    WEB_HOST,
    Denied,
    PilotPolicy,
    PlayerResponseCode,
    PlayerResponseDenied,
)
from yt_dlp import YoutubeDL
from yt_dlp.networking import Request, Response

from uvibe.features.media_sources.pilot_attempt import AttemptGrant
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.features.media_sources.youtube_pilot import discovered_resource
from uvibe.pilot_media import PilotProcessingProfile

VIDEO = YouTubeVideo("ControlledA")
CDN = "rr2---sn-example.googlevideo.com"
PLAYER = "https://www.youtube.com/youtubei/v1/player?prettyPrint=false"
WATCH_QUERY = "&bpctr=9999999999&has_verified=1"
FIELDS = {"id": "opaque", "itag": "251", "clen": "120", "sparams": "id,itag,clen", "n": "short"}


def attempt_grant(*hosts: str) -> AttemptGrant:
    identities = tuple(str(uuid4()) for _ in range(6))
    return AttemptGrant(*identities, VIDEO.video_id, hosts or (CDN,), 65536, 4)


def discovery_grant(profile: PilotProcessingProfile) -> AttemptGrant:
    current = attempt_grant()
    return replace(
        current,
        hosts=(),
        review_id=current.acquisition_id
        if profile is PilotProcessingProfile.YOUTUBE_WEBM
        else current.review_id,
        processing_profile=profile,
        max_bytes=profile.limits.input_bytes,
        max_seconds=profile.limits.media_seconds,
        discover_cdn=True,
    )


def address(host: str = CDN, **changes: str) -> str:
    return f"https://{host}/videoplayback?{urlencode(FIELDS | changes)}"


def audio_format(host: str = CDN, **changes: object) -> dict[str, object]:
    return {
        "mimeType": 'audio/webm; codecs="opus"',
        "signatureCipher": urlencode({"url": address(host), "s": "encrypted", "sp": "sig"}),
        "contentLength": "120",
        "itag": 251,
    } | changes


def player(**changes: object) -> bytes:
    payload = {
        "videoDetails": {"videoId": VIDEO.video_id, "isLiveContent": False},
        "playabilityStatus": {"status": "OK"},
        "streamingData": {"adaptiveFormats": [audio_format()]},
    }
    return json.dumps(payload | changes).encode()


def test_only_expected_video_may_request_player_metadata() -> None:
    policy = PilotPolicy(attempt_grant())
    policy.authorize("POST", PLAYER, json.dumps({"videoId": VIDEO.video_id}).encode())
    with pytest.raises(Denied):
        policy.authorize("POST", PLAYER, b'{"videoId":"other"}')
    with pytest.raises(Denied):
        policy.authorize("GET", VIDEO.canonical_url + "&v=other", b"")
    with pytest.raises(Denied):
        policy.authorize("GET", "https://127.0.0.1/", b"")


def test_direct_watch_bootstrap_is_bound_to_the_grant_and_first_request() -> None:
    grant = replace(discovery_grant(PilotProcessingProfile.YOUTUBE_WEBM), video_id="ControlledB")
    policy = PilotPolicy(grant)
    watch = grant.video.canonical_url + WATCH_QUERY
    assert policy.authorize("GET", watch, b"") is None
    assert not policy.permits_host(CDN)
    with pytest.raises(Denied):
        policy.authorize("GET", watch, b"")

    policy = PilotPolicy(grant)
    policy.authorize("POST", PLAYER, json.dumps({"videoId": grant.video_id}).encode())
    with pytest.raises(Denied):
        policy.authorize("GET", watch, b"")


@pytest.mark.parametrize(
    "query",
    (
        "v=ControlledB&bpctr=9999999999&has_verified=1",
        "v=controlledA&bpctr=9999999999&has_verified=1",
        "v=ControlledA&v=ControlledA&bpctr=9999999999&has_verified=1",
        "v=ControlledA&bpctr=9999999999&has_verified=1&pp=extra",
        "v=ControlledA&bpctr=123&has_verified=1",
        "v=ControlledA&bpctr=9999999999&has_verified=0",
        "v=ControlledA&bpctr=9999999999",
        "v=ControlledA&has_verified=1",
    ),
)
def test_direct_watch_bootstrap_rejects_unreviewed_query(query: str) -> None:
    policy = PilotPolicy(discovery_grant(PilotProcessingProfile.YOUTUBE_WEBM))
    with pytest.raises(Denied):
        policy.authorize("GET", f"https://{WEB_HOST}/watch?{query}", b"")


@pytest.mark.parametrize(
    ("method", "body", "requested_range"),
    (("POST", b"", ""), ("GET", b"body", ""), ("GET", b"", "bytes=0-9")),
)
def test_direct_watch_bootstrap_rejects_method_body_or_range(
    method: str, body: bytes, requested_range: str
) -> None:
    policy = PilotPolicy(discovery_grant(PilotProcessingProfile.YOUTUBE_WEBM))
    with pytest.raises(Denied):
        policy.authorize(method, VIDEO.canonical_url + WATCH_QUERY, body, requested_range)


@pytest.mark.parametrize(
    "profile", [PilotProcessingProfile.LOCAL_WEBM_4S, PilotProcessingProfile.YOUTUBE_WEBM]
)
def test_discovery_binds_the_first_media_request_to_the_exact_signed_url(
    profile: PilotProcessingProfile,
) -> None:
    current = attempt_grant()
    with pytest.raises(ValueError, match="invalid pilot limits"):
        replace(current, hosts=())
    grant = discovery_grant(profile)
    assert AttemptGrant.decode(grant.encode()) == grant
    policy = PilotPolicy(grant)
    size = 120 if profile is PilotProcessingProfile.LOCAL_WEBM_4S else 70000
    url = address(clen=str(size), sig="signed")
    alternate = address(clen=str(size), id="second", sig="signed")
    assert not policy.permits_host(CDN)
    with pytest.raises(Denied):
        policy.authorize("GET", VIDEO.canonical_url, b"")
    policy.authorize("POST", PLAYER, json.dumps({"videoId": VIDEO.video_id}).encode())
    policy.observe_player(
        player(
            videoDetails={
                "videoId": VIDEO.video_id,
                "isLiveContent": False,
                "lengthSeconds": str(grant.max_seconds),
            },
            streamingData={
                "adaptiveFormats": [
                    {
                        "mimeType": 'audio/webm; codecs="opus"',
                        "itag": 251,
                        "contentLength": str(size),
                        "url": url,
                    },
                    {
                        "mimeType": 'audio/webm; codecs="opus"',
                        "itag": 251,
                        "contentLength": str(size),
                        "url": alternate,
                    },
                ]
            },
        )
    )
    with pytest.raises(Denied):
        policy.authorize("GET", address(clen=str(size), n="changed", sig="signed"), b"")
    resource = policy.authorize("GET", url, b"", "bytes=0-59")
    assert resource is not None and resource.resource_sha256 == discovered_resource(url)
    with pytest.raises(Denied):
        policy.authorize("GET", alternate, b"", "bytes=60-119")
    assert policy.authorize("GET", url, b"", "bytes=60-119") == resource


def test_direct_player_first_get_uses_the_exact_resource_without_a_range(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    grant = discovery_grant(PilotProcessingProfile.YOUTUBE_WEBM)
    policy = PilotPolicy(grant)
    size = grant.max_bytes
    url = address(clen=str(size), sig="signed")
    oversized_url = address(clen=str(size + 1), sig="signed")
    policy.observe_player(
        player(
            videoDetails={"videoId": VIDEO.video_id, "isLiveContent": False, "lengthSeconds": "1"},
            streamingData={
                "adaptiveFormats": [
                    audio_format(signatureCipher=None, url=url, contentLength=str(size)),
                    audio_format(
                        signatureCipher=None, url=oversized_url, contentLength=str(size + 1)
                    ),
                ]
            },
        )
    )
    with pytest.raises(Denied):
        policy.authorize("GET", oversized_url, b"")
    with pytest.raises(Denied):
        policy.authorize("GET", address(clen=str(size), n="changed", sig="signed"), b"")
    with pytest.raises(Denied):
        policy.authorize("GET", url, b"", f"bytes=0-{size}")

    downloader_options = {"http_chunk_size": 10 << 20, "other_option": True}
    audio = {
        "url": url,
        "format_id": "251",
        "ext": "webm",
        "vcodec": "none",
        "acodec": "opus",
        "filesize": size,
        "downloader_options": downloader_options,
    }
    requests: list[Request] = []

    def setup(downloader: YoutubeDL) -> None:
        def extract_info(_url: str, *, download: bool, ie_key: str) -> dict[str, Any]:
            info = downloader.process_ie_result(
                {
                    "id": VIDEO.video_id,
                    "title": "Controlled video",
                    "extractor_key": ie_key,
                    "live_status": "not_live",
                    "duration": 1,
                    "formats": [audio],
                },
                download=download,
            )
            assert info["requested_downloads"][0]["downloader_options"] == {"other_option": True}
            return info

        def urlopen(request: Request) -> Response:
            requests.append(request)
            assert request.method == "GET" and request.url == url
            assert "Range" not in request.headers
            assert policy.authorize(request.method, request.url, request.data or b"") is not None
            return Response(BytesIO(bytes(size)), request.url, {"Content-Length": str(size)})

        monkeypatch.setattr(downloader, "extract_info", extract_info)
        monkeypatch.setattr(downloader, "urlopen", urlopen)

    result = acquire(grant, tmp_path, "", setup=setup)
    assert len(requests) == 1
    assert result["resource_sha256"] == discovered_resource(url)
    assert result["size"] == size
    assert downloader_options == {"http_chunk_size": 10 << 20, "other_option": True}


def test_direct_player_reports_bounded_rejections_without_provider_values() -> None:
    grant = discovery_grant(PilotProcessingProfile.YOUTUBE_WEBM)
    policy = PilotPolicy(grant)
    oversized = grant.max_bytes + 1
    direct = audio_format(signatureCipher=None, url=address(sig="private-token"))
    formats = [
        {"mimeType": "video/webm"},
        {"mimeType": 'audio/mp4; codecs="mp4a.40.2"'},
        audio_format(),
        direct | {"contentLength": None},
        direct | {"contentLength": "121"},
        direct | {"contentLength": str(oversized), "url": address(clen=str(oversized), sig="ok")},
        direct | {"itag": 250},
    ]
    with pytest.raises(PlayerResponseDenied, match="^no_eligible_audio$") as rejected:
        policy.observe_player(
            player(
                videoDetails={
                    "videoId": VIDEO.video_id,
                    "isLiveContent": False,
                    "lengthSeconds": "1",
                },
                streamingData={"adaptiveFormats": formats},
            )
        )
    assert rejected.value.format_summary == (
        "format_selection audio_candidates=6 unsupported_container_or_codec=1 "
        "missing_direct_url=1 missing_or_inconsistent_size=2 size_above_profile_limit=1 "
        "invalid_resource_metadata=1"
    )
    assert policy.closed and not policy.resources


def test_direct_player_rejects_all_observed_tracks_above_the_webm_profile_limit() -> None:
    grant = discovery_grant(PilotProcessingProfile.YOUTUBE_WEBM)
    legacy_policy = PilotPolicy(replace(grant, max_bytes=1_310_720))
    formats = [
        audio_format(
            mimeType=mime_type,
            signatureCipher=None,
            itag=itag,
            contentLength=size,
            url=address(itag=str(itag), clen=size, sig="synthetic"),
        )
        for itag, mime_type, size in (
            (139, 'audio/mp4; codecs="mp4a.40.5"', "1726815"),
            (140, 'audio/mp4; codecs="mp4a.40.2"', "4580196"),
            (249, 'audio/webm; codecs="opus"', "1685502"),
            (250, 'audio/webm; codecs="opus"', "2210419"),
            (251, 'audio/webm; codecs="opus"', "4376376"),
        )
    ]
    body = player(
        videoDetails={
            "videoId": VIDEO.video_id,
            "isLiveContent": False,
            "lengthSeconds": "283",
        },
        streamingData={"adaptiveFormats": formats},
    )
    with pytest.raises(PlayerResponseDenied, match="^no_eligible_audio$") as rejected:
        legacy_policy.observe_player(body)
    assert rejected.value.format_summary == (
        "format_selection audio_candidates=5 unsupported_container_or_codec=2 "
        "missing_direct_url=0 missing_or_inconsistent_size=0 size_above_profile_limit=3 "
        "invalid_resource_metadata=0"
    )
    assert not legacy_policy.permits_host(CDN)

    policy = PilotPolicy(grant)
    assert policy.observe_player(body) is PlayerResponseCode.OK
    assert tuple(resource.byte_count for resource in policy.resources) == (1_685_502, 2_210_419)


def test_cdn_request_requires_matching_provider_resource_and_range() -> None:
    policy = PilotPolicy(attempt_grant())
    with pytest.raises(Denied):
        policy.authorize("GET", address(n="solved", sig="signature"), b"")
    policy.observe_player(player())
    for url in (address(id="different", sig="signature"), address(sig="signature", foo="extra")):
        with pytest.raises(Denied):
            policy.authorize("GET", url, b"")
    with pytest.raises(Denied):
        policy.authorize("GET", address(sig="signature"), b"", "bytes=0-120")
    permitted = policy.authorize("GET", address(n="solved", sig="signature"), b"", "bytes=0-119")
    assert permitted is not None and permitted.byte_count == 120
    with pytest.raises(Denied):
        policy.authorize("GET", address(n="different", sig="signature"), b"")


@pytest.mark.parametrize(
    ("body", "code"),
    (
        (b"", PlayerResponseCode.MALFORMED_JSON),
        (b"{", PlayerResponseCode.MALFORMED_JSON),
        (b'{"playabilityStatus":{"status":NaN}}', PlayerResponseCode.MALFORMED_JSON),
        (b'{"playabilityStatus":{},"playabilityStatus":{}}', PlayerResponseCode.INVALID_RESPONSE),
        (b"[]", PlayerResponseCode.INVALID_RESPONSE),
        (b"{}", PlayerResponseCode.MISSING_STATUS),
        (player(playabilityStatus={}), PlayerResponseCode.MISSING_STATUS),
        (player(playabilityStatus=None), PlayerResponseCode.INVALID_STATUS_TYPE),
        (player(playabilityStatus={"status": 401}), PlayerResponseCode.INVALID_STATUS_TYPE),
        (
            player(playabilityStatus={"status": "https://example.test/private-token"}),
            PlayerResponseCode.UNKNOWN_STATUS,
        ),
        (player(playabilityStatus={"status": "LOGIN_REQUIRED"}), PlayerResponseCode.LOGIN_REQUIRED),
        (player(playabilityStatus={"status": "ERROR"}), PlayerResponseCode.PROVIDER_ERROR),
        (
            player(playabilityStatus={"status": "LIVE_STREAM_OFFLINE"}),
            PlayerResponseCode.PROVIDER_OFFLINE,
        ),
    ),
    ids=(
        "empty",
        "syntax",
        "nonstandard-json",
        "duplicate-key",
        "non-object",
        "missing-container",
        "missing-status",
        "wrong-container-type",
        "wrong-status-type",
        "unknown-private-value",
        "explicit-provider-denial",
        "provider-error",
        "offline",
    ),
)
def test_rejected_player_response_revokes_existing_grants(
    body: bytes, code: PlayerResponseCode
) -> None:
    policy = PilotPolicy(attempt_grant())
    policy.observe_player(player())
    resource_url = address(n="solved", sig="signature")
    assert policy.authorize("GET", resource_url, b"") is not None
    with pytest.raises(PlayerResponseDenied) as rejected:
        policy.observe_player(body)
    assert rejected.value.code is code
    assert str(rejected.value) == code.value
    assert policy.closed and not policy.resources and policy.selected is None
    assert not policy.permits_host(WEB_HOST)
    assert not policy.permits_host(CDN)
    with pytest.raises(Denied, match="attempt closed"):
        policy.authorize("GET", resource_url, b"")
    with pytest.raises(Denied, match="attempt closed"):
        policy.authorize("GET", VIDEO.canonical_url, b"")
    with pytest.raises(PlayerResponseDenied, match="attempt_closed"):
        policy.observe_player(player())


@pytest.mark.parametrize("invalid_entry", (None, audio_format(contentLength=-1), {"mimeType": 7}))
def test_partly_invalid_format_list_publishes_no_grants(invalid_entry: object) -> None:
    policy = PilotPolicy(attempt_grant())
    body = player(streamingData={"adaptiveFormats": [audio_format(), invalid_entry]})
    with pytest.raises(PlayerResponseDenied, match="invalid_player_formats"):
        policy.observe_player(body)
    assert policy.closed and not policy.resources
    with pytest.raises(Denied, match="attempt closed"):
        policy.authorize("GET", address(n="solved", sig="signature"), b"")


def test_oversized_format_list_is_rejected_instead_of_truncated() -> None:
    policy = PilotPolicy(attempt_grant())
    formats = [audio_format()] * MAX_FORMATS + [None]
    with pytest.raises(PlayerResponseDenied, match="invalid_player_formats"):
        policy.observe_player(player(streamingData={"adaptiveFormats": formats}))
    assert policy.closed and not policy.resources


def test_completely_valid_player_response_publishes_all_eligible_grants() -> None:
    alternative = "rr2---sn-alternative.googlevideo.com"
    formats = [audio_format(), {"mimeType": "video/webm"}, audio_format(alternative)]
    policy = PilotPolicy(attempt_grant(CDN, alternative))
    result = policy.observe_player(player(streamingData={"adaptiveFormats": formats}))
    assert result is PlayerResponseCode.OK
    assert tuple(resource.host for resource in policy.resources) == (CDN, alternative)
    assert policy.authorize("GET", address(alternative, sig="signature"), b"") is not None


def test_live_player_response_never_authorizes_media() -> None:
    policy = PilotPolicy(attempt_grant())
    with pytest.raises(PlayerResponseDenied, match="invalid_player_video"):
        policy.observe_player(
            player(videoDetails={"videoId": VIDEO.video_id, "isLiveContent": True})
        )
    assert not policy.permits_host(CDN)
