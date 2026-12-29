import json
import runpy
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest
from policy import WEB_HOST, AudioResource
from test_policy import VIDEO, attempt_grant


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
