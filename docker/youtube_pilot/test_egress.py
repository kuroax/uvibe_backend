import hashlib
import json
import runpy
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest
from policy import MAX_METADATA_BYTES, WEB_HOST, AudioResource
from proxy_service import report_timing
from test_policy import (
    CDN,
    VIDEO,
    WATCH_QUERY,
    address,
    attempt_grant,
    audio_format,
    discovery_grant,
    player,
)

from uvibe.pilot_media import PilotProcessingProfile


@pytest.fixture
def egress(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> tuple[Any, list[str], Path]:
    # Exercise the add-on hooks with in-process flows and no proxy image or network.
    mitmproxy = ModuleType("mitmproxy")
    mitmproxy.__dict__["ctx"] = SimpleNamespace()
    mitmproxy.__dict__["http"] = SimpleNamespace(
        Response=SimpleNamespace(make=lambda status, _: SimpleNamespace(status_code=status))
    )
    hooks = ModuleType("mitmproxy.proxy.server_hooks")
    hooks.__dict__["ServerConnectionHookData"] = SimpleNamespace
    monkeypatch.setitem(sys.modules, mitmproxy.__name__, mitmproxy)
    monkeypatch.setitem(sys.modules, hooks.__name__, hooks)
    proxy = runpy.run_path(str(Path(__file__).with_name("egress.py")))["Proxy"](attempt_grant())
    events: list[str] = []
    proxy.trace = events.append
    claim = tmp_path / "proxy.json"
    monkeypatch.setitem(proxy.close_attempt.__globals__, "CLAIM", claim)
    monkeypatch.setitem(proxy.close_attempt.__globals__, "FAILURE", tmp_path / "failure-code")
    return proxy, events, claim


@pytest.fixture
def direct_egress(
    egress: tuple[Any, list[str], Path], monkeypatch: pytest.MonkeyPatch
) -> tuple[Any, list[str], Path]:
    reviewed_proxy, events, claim = egress
    monkeypatch.setenv("UVIBE_PILOT_AUTH", "1")
    proxy = type(reviewed_proxy)(discovery_grant(PilotProcessingProfile.YOUTUBE_WEBM))
    proxy.trace = events.append
    proxy.tracing = True
    return proxy, events, claim


@pytest.mark.parametrize("valid", (True, False))
def test_readiness_marker_requires_valid_proxy_options(
    egress: tuple[Any, list[str], Path], monkeypatch: pytest.MonkeyPatch, *, valid: bool
) -> None:
    proxy, events, claim = egress
    marker = claim.with_name("ready")
    ctx = SimpleNamespace(
        master=SimpleNamespace(shutdown=lambda: events.append("shutdown")),
        options=SimpleNamespace(
            ssl_insecure=not valid,
            upstream_cert=False,
            rawtcp=False,
            http2=False,
            http3=False,
            websocket=False,
            connection_strategy="lazy",
            mode=["regular"],
            body_size_limit="32m",
            stream_large_bodies=None,
            store_streamed_bodies=False,
            validate_inbound_headers=True,
            save_stream_file="",
            flow_detail=0,
            proxy_debug=False,
        ),
    )
    monkeypatch.setitem(proxy.running.__globals__, "ctx", ctx)
    monkeypatch.setitem(proxy.running.__globals__, "READY", marker)
    proxy.running()
    assert marker.is_file() == valid
    assert events == ([] if valid else ["shutdown"])


def test_player_rejection_withholds_in_flight_media_and_revokes_claim(
    egress: tuple[Any, list[str], Path],
) -> None:
    proxy, events, claim = egress
    resource = AudioResource("rr2---sn-example.googlevideo.com", 3, {})
    proxy.policy.resources = (resource,)
    claim.write_text("previous receipt")
    private_body = b'{"playabilityStatus":{"status":"private-value"}}'
    player = SimpleNamespace(
        metadata={"pilot_route": "player"},
        response=SimpleNamespace(status_code=200, content=private_body, raw_content=private_body),
    )
    media = SimpleNamespace(
        metadata={"pilot_route": "media", "pilot_audio": resource},
        response=SimpleNamespace(
            status_code=200, headers={"content-type": "audio/webm"}, raw_content=b"abc"
        ),
    )
    proxy.responseheaders(player)
    proxy.response(player)
    proxy.response(media)
    assert events == ["player upstream HTTP 200", "unknown_playback_status"]
    assert player.response.status_code == media.response.status_code == 403
    assert proxy.policy.closed and not proxy.policy.resources
    assert not claim.exists()
    assert proxy.bytes == 0


def test_player_http_error_closes_the_attempt(egress: tuple[Any, list[str], Path]) -> None:
    proxy, events, _ = egress
    player = SimpleNamespace(
        metadata={"pilot_route": "player"}, response=SimpleNamespace(status_code=500)
    )
    proxy.responseheaders(player)
    assert events == ["player upstream HTTP 500"]
    assert player.response.status_code == 403
    assert not proxy.policy.permits_host(WEB_HOST)


def session_request(
    path: str = "/youtubei/v1/player", *, host: str = WEB_HOST, video: str = VIDEO.video_id
) -> SimpleNamespace:
    method = "POST" if path == "/youtubei/v1/player" else "GET"
    request = SimpleNamespace(
        host=host,
        scheme="https",
        port=443,
        host_header=host,
        path=path,
        url=f"https://{host}{path}",
        method=method,
        raw_content=json.dumps({"videoId": video}).encode() if method == "POST" else b"",
        headers={
            "authorization": "SAPISIDHASH 1234567890_" + "a" * 40,
            "x-origin": f"https://{WEB_HOST}",
            "cookie": "LOGIN_INFO=dummy-login",
            "x-goog-authuser": "0",
        },
    )
    return SimpleNamespace(
        request=request, client_conn=SimpleNamespace(sni=host), metadata={}, response=None
    )


@pytest.mark.parametrize("status", ("OK", "LOGIN_REQUIRED"))
def test_watch_does_not_grant_media_and_player_remains_authoritative(
    direct_egress: tuple[Any, list[str], Path], status: str
) -> None:
    proxy, _, claim = direct_egress
    watch = session_request(f"/watch?v={VIDEO.video_id}{WATCH_QUERY}")
    watch.request.headers.pop("authorization")
    proxy.request(watch)
    assert watch.response is None
    assert "cookie" not in watch.request.headers
    assert watch.request.headers["accept-encoding"] == "identity"

    fields = {
        "videoDetails": {"videoId": VIDEO.video_id, "isLiveContent": False, "lengthSeconds": "60"},
        "streamingData": {
            "adaptiveFormats": [audio_format(url=address(sig="signed"), signatureCipher=None)]
        },
    }
    html = b"<script>var ytInitialPlayerResponse = " + player(**fields) + b";</script>"
    watch.response = SimpleNamespace(
        status_code=200,
        headers={"content-type": "text/html; charset=utf-8"},
        raw_content=html,
        stream=False,
    )
    proxy.responseheaders(watch)
    proxy.response(watch)
    assert watch.response.status_code == 200 and watch.response.raw_content == html
    assert not watch.response.stream
    assert not proxy.policy.permits_host(CDN) and not claim.exists()

    metadata = session_request()
    metadata.request.headers.clear()
    proxy.request(metadata)
    body = player(**fields, playabilityStatus={"status": status})
    metadata.response = SimpleNamespace(
        status_code=200, headers={}, content=body, raw_content=body, stream=False
    )
    proxy.responseheaders(metadata)
    assert not metadata.response.stream
    proxy.response(metadata)
    if status == "OK":
        assert proxy.policy.permits_host(CDN)
        assert proxy.policy.authorize("GET", address(sig="signed"), b"") is not None
    else:
        assert metadata.response.status_code == 403 and proxy.policy.closed
        assert not proxy.policy.permits_host(CDN)
        assert claim.with_name("failure-code").read_text() == "provider_denial_login_required\n"


def direct_media(proxy: Any, headers: dict[str, str]) -> SimpleNamespace:
    url = address(sig="signed")
    proxy.policy.observe_player(
        player(
            videoDetails={
                "videoId": VIDEO.video_id,
                "isLiveContent": False,
                "lengthSeconds": "60",
            },
            streamingData={"adaptiveFormats": [audio_format(url=url, signatureCipher=None)]},
        )
    )
    media = session_request(url.partition(CDN)[2], host=CDN)
    media.id = "media-flow"
    media.request.headers.clear()
    proxy.request(media)
    assert media.response is None
    media.killable = True
    media.kill = lambda: setattr(media, "killable", False)
    media.response = SimpleNamespace(
        status_code=200,
        headers={"content-type": "audio/webm", **headers},
        stream=False,
        trailers=None,
    )
    proxy.responseheaders(media)
    return media


@pytest.mark.parametrize("framing", ({"content-length": "120"}, {"transfer-encoding": "chunked"}))
def test_direct_media_claim_requires_complete_bounded_stream(
    direct_egress: tuple[Any, list[str], Path], framing: dict[str, str]
) -> None:
    proxy, events, claim = direct_egress
    media = direct_media(proxy, framing)
    timing = [event.split() for event in events if event.startswith("timing media ")]
    assert [(event[2], event[4]) for event in timing] == [
        ("request", "0"),
        ("headers", "200"),
        ("expected_bytes", "120"),
    ]
    chunks = (b"a" * 60, b"b" * 60)
    for chunk in chunks:
        assert media.response.stream(chunk) == chunk
        assert not claim.exists()
    assert media.response.stream(b"") == ()
    assert not claim.exists()

    proxy.response(media)
    receipt = json.loads(claim.read_bytes())
    assert receipt["size"] == 120
    assert receipt["sha256"] == hashlib.sha256(b"".join(chunks)).hexdigest()
    assert sum(event.startswith("timing media expected_bytes ") for event in events) == 1


@pytest.mark.parametrize(
    "fault", ("oversized", "truncated", "disconnect", "trailers", "header_length")
)
def test_failed_media_stream_cannot_claim_input(
    direct_egress: tuple[Any, list[str], Path],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    fault: str,
) -> None:
    proxy, events, claim = direct_egress
    ctx = SimpleNamespace(master=SimpleNamespace(shutdown=lambda: events.append("shutdown")))
    monkeypatch.setitem(proxy.close_attempt.__globals__, "ctx", ctx)
    monkeypatch.setitem(proxy.timing.__globals__, "monotonic_ns", lambda: 123)
    media = direct_media(
        proxy,
        {"content-length": "121"} if fault == "header_length" else {"transfer-encoding": "chunked"},
    )
    if fault == "header_length":
        assert not media.response.stream and not media.killable
        assert not any(event.startswith("timing media expected_bytes ") for event in events)
    else:
        assert media.response.stream(b"a") == b"a"
        if fault == "oversized":
            assert media.response.stream(b"b" * 120) == ()
            assert "shutdown" in events and proxy.bytes == 1
        elif fault == "disconnect":
            media.error = SimpleNamespace(msg="Client disconnected.")
            proxy.error(media)
            (claim.parent / "events").write_text(
                "\n".join(
                    [
                        *events,
                        "timing media expected_bytes 123 nonnumeric",
                        "timing media expected_bytes nonnumeric 120",
                        "timing watch expected_bytes 123 120",
                    ]
                )
            )
            grant = proxy.policy.grant
            report_timing(claim.parent, grant)
            assert capsys.readouterr().out.splitlines() == [
                f"pilot_egress_timing media {phase} 123 {value} boundary_id={grant.boundary_id}"
                for phase, value in (
                    ("request", 0),
                    ("headers", 200),
                    ("expected_bytes", 120),
                    ("first_chunk_received", 1),
                    ("first_chunk_forwarded", 1),
                    ("last_chunk_received", 1),
                    ("last_chunk_forwarded", 1),
                    ("client_closed", 0),
                )
            ]
        else:
            if fault == "trailers":
                assert media.response.stream(b"b" * 119) == b"b" * 119
                media.response.trailers = {"x-extra": "value"}
            assert media.response.stream(b"") == ()
            proxy.response(media)

    assert proxy.policy.closed and not claim.exists()


@pytest.mark.parametrize(
    ("headers", "body_size"),
    (
        ({"content-type": "text/html"}, MAX_METADATA_BYTES + 1),
        ({"content-type": "text/html", "content-encoding": "gzip"}, 1),
        ({"content-type": "audio/webm"}, 1),
    ),
)
def test_watch_requires_bounded_identity_html(
    direct_egress: tuple[Any, list[str], Path], headers: dict[str, str], body_size: int
) -> None:
    proxy, _, claim = direct_egress
    watch = session_request(f"/watch?v={VIDEO.video_id}{WATCH_QUERY}")
    watch.request.headers.clear()
    proxy.request(watch)
    watch.response = SimpleNamespace(status_code=200, headers=headers, raw_content=b"x" * body_size)
    killed = []
    watch.kill = lambda: killed.append(True)
    proxy.responseheaders(watch)
    if not killed:
        proxy.response(watch)
        assert watch.response.status_code == 403
    assert proxy.policy.closed
    assert not proxy.policy.permits_host(CDN) and not claim.exists()
    assert claim.with_name("failure-code").read_text() == "invalid_watch_response\n"


def test_only_the_granted_player_request_can_carry_session_headers(
    egress: tuple[Any, list[str], Path],
) -> None:
    proxy, events, claim = egress
    proxy.authenticated = True
    proxy.tracing = True
    player = session_request()
    proxy.request(player)
    assert player.response is None
    assert player.request.headers["cookie"] == "LOGIN_INFO=dummy-login"
    assert player.request.headers["authorization"].startswith("SAPISIDHASH ")

    asset = session_request("/iframe_api")
    proxy.request(asset)
    assert asset.response is None
    assert not asset.request.headers

    cdn = "rr2---sn-example.googlevideo.com"
    proxy.policy.resources = (AudioResource(cdn, 32, {"id": "media"}),)
    media = session_request("/videoplayback?id=media", host=cdn)
    proxy.request(media)
    assert media.response is None
    assert not media.request.headers

    wrong_video = session_request(video="another_video")
    proxy.request(wrong_video)
    assert wrong_video.response.status_code == 403
    assert not wrong_video.request.headers

    private_target = session_request(host="localhost.example.test")
    proxy.request(private_target)
    assert private_target.response.status_code == 403
    assert not private_target.request.headers
    assert "localhost.example.test" not in proxy.authorized
    assert (claim.parent / "failure-code").read_text() == "local_egress_denied\n"
    assert all("dummy-login" not in event for event in events)


@pytest.mark.parametrize("credential", ("Bearer dummy-secret", "SAPISIDHASH malformed"))
def test_other_authorization_schemes_cannot_pass(
    egress: tuple[Any, list[str], Path],
    credential: str,
) -> None:
    proxy, _, _ = egress
    proxy.authenticated = True
    player = session_request()
    player.request.headers["authorization"] = credential
    proxy.request(player)
    assert player.response.status_code == 403
    assert not player.request.headers


def test_anonymous_mode_rejects_authorization_header(
    egress: tuple[Any, list[str], Path],
) -> None:
    proxy, _, _ = egress
    player = session_request()
    proxy.request(player)
    assert player.response.status_code == 403


def test_local_denial_is_preserved_through_response_hooks(
    egress: tuple[Any, list[str], Path],
) -> None:
    proxy, _, claim = egress
    proxy.tracing = True
    request = session_request(video="another_video")
    request.request.headers.clear()
    proxy.request(request)
    proxy.responseheaders(request)
    proxy.response(request)
    assert request.response.status_code == 403
    assert (claim.parent / "failure-code").read_text() == "local_egress_denied\n"
    assert not proxy.policy.closed


def test_session_rotation_is_withheld_and_provider_code_wins_over_local_denial(
    egress: tuple[Any, list[str], Path],
) -> None:
    proxy, events, claim = egress
    proxy.authenticated = proxy.tracing = True
    proxy.request(session_request(video="another_video"))
    player = session_request()
    proxy.request(player)
    body = b'{"playabilityStatus":{"status":"LOGIN_REQUIRED","reason":"dummy-private-reason"}}'
    player.response = SimpleNamespace(
        status_code=200,
        headers={"set-cookie": "LOGIN_INFO=dummy-rotation"},
        content=body,
        raw_content=body,
    )
    proxy.responseheaders(player)
    assert not player.response.headers
    proxy.response(player)
    proxy.http_connect(session_request())
    assert player.response.status_code == 403
    assert proxy.policy.closed
    assert (claim.parent / "failure-code").read_text() == "provider_denial_login_required\n"
    assert all("dummy" not in event for event in events)
