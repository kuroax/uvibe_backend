"""Single-attempt policy add-on for mitmdump's regular HTTPS proxy mode."""

import asyncio
import hashlib
import json
import os
import re
from pathlib import Path
from time import monotonic_ns

from dns.asyncresolver import Resolver
from dns.exception import DNSException
from dns.exception import Timeout as DNSTimeout
from dns.rdatatype import RdataType
from mitmproxy import ctx, http
from mitmproxy.proxy.server_hooks import ServerConnectionHookData
from policy import (
    MAX_METADATA_BYTES,
    WEB_HOST,
    AudioResource,
    Denied,
    PilotPolicy,
    PlayerResponseCode,
    PlayerResponseDenied,
)

from uvibe.features.media_sources.destinations import all_addresses_public_unicast
from uvibe.features.media_sources.pilot_attempt import HEADER_BYTES, AttemptGrant
from uvibe.features.media_sources.youtube_pilot import local_pilot_scope
from uvibe.pilot_media import PilotProcessingProfile

CLAIM = Path("/claim/proxy.json")
FAILURE = Path("/claim/failure-code")
READY = Path("/tmp/uvibe-pilot-ready")  # noqa: S108 - per-container tmpfs
ATTEMPT_DIR = os.getenv("UVIBE_PILOT_ATTEMPT_DIR")
if ATTEMPT_DIR:
    CLAIM = Path(ATTEMPT_DIR) / "proxy.json"
    FAILURE = CLAIM.with_name("failure-code")
    READY = CLAIM.with_name("ready")
EVENTS = CLAIM.with_name("events")
_SESSION_HEADERS = (
    "cookie",
    "authorization",
    "x-origin",
    "x-goog-pageid",
    "x-goog-authuser",
    "x-goog-visitor-id",
    "x-youtube-bootstrap-logged-in",
)
_SID_COMPONENT = r"SAPISID(?:1P|3P)?HASH [0-9]{1,12}_[0-9a-f]{40}(?:_u)?"
_SID_AUTH = re.compile(rf"{_SID_COMPONENT}(?: {_SID_COMPONENT}){{0,2}}")
_HTTP_FAILURES = {
    401: "provider_authentication_required",
    403: "provider_denial_http",
    429: "provider_rate_limited",
    451: "provider_denial_http",
}


async def resolve_public(host: str) -> list[str]:
    resolver = Resolver()
    resolver.cache = None
    answers = await asyncio.gather(
        *(
            resolver.resolve(
                host + ".", record_type, search=False, lifetime=3, raise_on_no_answer=False
            )
            for record_type in ("A", "AAAA")
        )
    )
    peers: list[str] = []
    for answer in answers:
        aliases = 0
        for rrset in answer.response.answer:
            if rrset.ttl > 3600:
                raise Denied("unexpected DNS TTL")
            if rrset.rdtype == RdataType.CNAME:
                aliases += 1
                for entry in rrset:
                    target = entry.target.to_text(omit_final_dot=True)
                    if target != "youtube-ui.l.google.com" and not target.endswith(
                        (".youtube.com", ".googlevideo.com")
                    ):
                        raise Denied("unexpected upstream DNS alias")
        if aliases > 4:
            raise Denied("too many DNS aliases")
        peers.extend(entry.address for entry in answer)
    if not all_addresses_public_unicast(peers):
        raise Denied("ineligible upstream address")
    return peers


class Proxy:
    def __init__(self, grant: AttemptGrant) -> None:
        self.policy = PilotPolicy(grant)
        self.authorized: set[str] = set()
        self.bytes = 0
        self.digest = hashlib.sha256()
        self.media_flow: str | None = None
        self.last_media_chunk: tuple[int, int] | None = None
        self.tracing = os.environ.get("UVIBE_PILOT_TRACE") == "1"
        self.authenticated = (
            grant.processing_profile is not PilotProcessingProfile.YOUTUBE_WEBM
            and os.environ.get("UVIBE_PILOT_AUTH") == "1"
        )
        self.events = 0
        self.failure_recorded = False
        self.terminal_failure = False

    def trace(self, event: str) -> None:
        if self.tracing and self.events < 64:
            self.events += 1
            try:
                with EVENTS.open("a") as events:
                    events.write(event + "\n")
            except OSError:
                ctx.master.shutdown()

    def timing(
        self, flow: http.HTTPFlow, phase: str, value: int = 0, *, stamp: int | None = None
    ) -> None:
        route = flow.metadata.get("pilot_route")
        if (
            self.policy.grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM
            and route in ("watch", "player", "media")
        ):
            self.trace(
                f"timing {route} {phase} {monotonic_ns() if stamp is None else stamp} {value}"
            )

    def record_failure(self, code: str, *, terminal: bool = False) -> None:
        if not self.tracing or self.terminal_failure or (self.failure_recorded and not terminal):
            return
        try:
            FAILURE.write_text(code + "\n", encoding="ascii")
        except OSError:
            ctx.master.shutdown()
            return
        self.failure_recorded = True
        self.terminal_failure = terminal

    def close_attempt(self) -> None:
        self.policy.close()
        self.authorized.clear()
        try:
            CLAIM.unlink(missing_ok=True)
        except OSError:
            self.trace("media_claim_revocation_failed")
            ctx.master.shutdown()

    def running(self) -> None:
        options = ctx.options
        if (
            options.ssl_insecure
            or options.upstream_cert
            or options.rawtcp
            or options.http2
            or options.http3
            or options.websocket
            or options.connection_strategy != "lazy"
            or list(options.mode) != ["regular"]
            or not options.body_size_limit
            or options.stream_large_bodies
            or options.store_streamed_bodies
            or not options.validate_inbound_headers
            or options.save_stream_file
            or options.flow_detail != 0
            or options.proxy_debug
        ):
            ctx.master.shutdown()
            return
        try:
            READY.touch(mode=0o600, exist_ok=False)
        except OSError:
            ctx.master.shutdown()

    def http_connect(self, flow: http.HTTPFlow) -> None:
        request = flow.request
        if request.port != 443 or not self.policy.permits_host(request.host):
            self.reject(flow)
            self.record_failure("local_egress_denied")
            self.trace("CONNECT rejected by destination policy")
            if self.policy.grant.discover_cdn:
                self.close_attempt()

    def request(self, flow: http.HTTPFlow) -> None:
        request = flow.request
        host = request.host
        path = request.path.partition("?")[0]
        direct_player = self.policy.grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM
        if host == WEB_HOST and path == "/youtubei/v1/player":
            route = "player"
        elif direct_player and host == WEB_HOST and path == "/watch":
            route = "watch"
        else:
            route = "media" if host != WEB_HOST else "page or player asset"
        try:
            if (
                request.scheme != "https"
                or request.port != 443
                or flow.client_conn.sni != host
                or request.host_header not in {host, f"{host}:443"}
                or any(name in request.headers for name in ("proxy-authorization", "upgrade"))
                or (not self.authenticated and "authorization" in request.headers)
            ):
                raise Denied("invalid tunnel authority or credentials")
            resource = self.policy.authorize(
                request.method,
                request.url,
                request.raw_content or b"",
                request.headers.get("range", ""),
            )
            # Authorize the method, path and video before allowing session material upstream.
            if (
                self.authenticated
                and host == WEB_HOST
                and path in {"/watch", "/youtubei/v1/player"}
            ):
                auth = request.headers.get("authorization")
                if auth is not None and (
                    route != "player"
                    or request.headers.get("x-origin") != f"https://{WEB_HOST}"
                    or not _SID_AUTH.fullmatch(auth)
                ):
                    raise Denied("invalid YouTube session authorization")
            elif self.authenticated:
                for name in _SESSION_HEADERS:
                    request.headers.pop(name, None)
            else:
                request.headers.pop("cookie", None)
            if direct_player and route in {"player", "watch"}:
                request.headers["accept-encoding"] = "identity"
            if direct_player and isinstance(resource, AudioResource):
                if self.media_flow is not None:
                    raise Denied("direct media request already authorized")
                self.media_flow = flow.id
            flow.metadata["pilot_audio"] = resource
            flow.metadata["pilot_route"] = route
            self.authorized.add(host)
            self.trace(f"{route} request approved")
            self.timing(flow, "request")
        except KeyError, TypeError, ValueError, RecursionError:
            if self.authenticated:
                for name in _SESSION_HEADERS:
                    request.headers.pop(name, None)
            self.reject(flow)
            self.record_failure("local_egress_denied")
            self.trace(f"{route} request rejected by application policy")
            if self.policy.grant.discover_cdn:
                self.close_attempt()

    async def server_connect(self, data: ServerConnectionHookData) -> None:
        server = data.server
        try:
            if server.address is None:
                raise Denied("missing server address")
            host, port = server.address
            if port != 443 or host not in self.authorized or not self.policy.permits_host(host):
                raise Denied("unapproved upstream connection")
            # Reuse the checked address for connect, with origin hostname preserved for TLS.
            peers = await resolve_public(host)
            if not self.policy.permits_host(host):
                raise Denied("upstream permission revoked during DNS resolution")
            server.address = (peers[0], port)
            server.sni = host
            self.trace("upstream DNS and numeric destination approved")
        except (DNSException, OSError, ValueError, TimeoutError) as exc:
            server.error = "pilot upstream denied"
            if isinstance(exc, (DNSTimeout, TimeoutError)) and (
                self.policy.grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM
            ):
                self.record_failure("provider_timeout", terminal=True)
                self.close_attempt()
            else:
                self.record_failure("local_egress_denied")
            self.trace("upstream DNS or numeric destination rejected")

    def responseheaders(self, flow: http.HTTPFlow) -> None:
        if flow.metadata.get("pilot_rejected"):
            return
        route = flow.metadata.get("pilot_route")
        is_metadata = route in {"player", "watch"}
        invalid_response = (
            "invalid_watch_response"
            if route == "watch"
            else PlayerResponseCode.INVALID_RESPONSE.value
        )
        if flow.response is None:
            if is_metadata:
                self.record_failure(invalid_response, terminal=True)
                self.close_attempt()
            flow.kill()
            return
        status = flow.response.status_code
        if self.authenticated:
            flow.response.headers.pop("set-cookie", None)
        if route is not None:
            self.trace(f"{route} upstream HTTP {status}")
            self.timing(flow, "headers", status)
        http_failure = _HTTP_FAILURES.get(status)
        if status in {408, 504} and (
            self.policy.grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM
        ):
            http_failure = "provider_timeout"
        if self.policy.closed:
            self.reject(flow)
        elif http_failure is not None or 300 <= status < 400 or (is_metadata and status != 200):
            if http_failure is not None:
                code = http_failure
            elif 300 <= status < 400:
                code = "local_redirect_denied"
            else:
                code = invalid_response
            self.record_failure(code, terminal=True)
            self.reject(flow)
            self.close_attempt()
        elif is_metadata and (
            self.policy.grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM
            and (
                flow.response.headers.get("content-encoding", "identity") != "identity"
                or (
                    route == "watch"
                    and flow.response.headers.get("content-type", "")
                    .partition(";")[0]
                    .strip()
                    .lower()
                    != "text/html"
                )
            )
        ):
            self.record_failure(invalid_response, terminal=True)
            self.close_attempt()
            flow.kill()
        elif self.media_flow is not None and flow.id == self.media_flow:
            resource = flow.metadata["pilot_audio"]
            if not self.start_media_stream(flow, flow.response, resource):
                self.fail_media_stream(flow)
        elif self.policy.grant.discover_cdn and isinstance(
            resource := flow.metadata.get("pilot_audio"), AudioResource
        ):
            length = flow.response.headers.get("content-length", "")
            if (
                status not in {200, 206}
                or re.fullmatch(r"[1-9][0-9]{0,8}", length) is None
                or int(length) > resource.byte_count - self.bytes
            ):
                self.record_failure("unexpected_media_response", terminal=True)
                self.close_attempt()
                flow.kill()

    def start_media_stream(
        self, flow: http.HTTPFlow, response: http.Response, resource: AudioResource
    ) -> bool:
        headers = response.headers
        length = headers.get("content-length")
        transfer = headers.get("transfer-encoding")
        framed = (
            length == str(resource.byte_count)
            if transfer is None
            else transfer.lower() == "chunked" and length is None
        )
        if (
            response.status_code not in {200, 206}
            or headers.get("content-type", "").partition(";")[0] != "audio/webm"
            or headers.get("content-encoding", "identity") != "identity"
            or not framed
            or (
                response.status_code == 206
                and headers.get("content-range")
                != f"bytes 0-{resource.byte_count - 1}/{resource.byte_count}"
            )
        ):
            return False

        self.timing(flow, "expected_bytes", resource.byte_count)

        def forward(chunk: bytes) -> bytes | tuple[()]:
            # Mitmproxy calls the stream callback with empty bytes at end of message.
            if not chunk:
                return ()
            received = monotonic_ns()
            end = self.bytes + len(chunk)
            if self.policy.closed or end > resource.byte_count:
                self.fail_media_stream(flow)
                # Killing a flow alone is delayed until the response hook. Shut down
                # this attempt's proxy to close both legs even if the origin stalls.
                ctx.master.shutdown()
                return ()
            first = self.bytes == 0
            self.digest.update(chunk)
            self.bytes = end
            forwarded = monotonic_ns()
            self.last_media_chunk = (received, forwarded)
            if first:
                self.timing(flow, "first_chunk_received", end, stamp=received)
                self.timing(flow, "first_chunk_forwarded", end, stamp=forwarded)
            return chunk

        response.stream = forward
        return True

    def fail_media_stream(self, flow: http.HTTPFlow) -> None:
        self.record_failure("unexpected_media_response", terminal=True)
        self.close_attempt()
        if flow.killable:
            flow.kill()

    def report_media_progress(self, flow: http.HTTPFlow) -> None:
        if self.last_media_chunk is not None:
            received, forwarded = self.last_media_chunk
            self.timing(flow, "last_chunk_received", self.bytes, stamp=received)
            self.timing(flow, "last_chunk_forwarded", self.bytes, stamp=forwarded)

    def response(self, flow: http.HTTPFlow) -> None:
        if flow.metadata.get("pilot_rejected"):
            return
        route = flow.metadata.get("pilot_route")
        is_player = route == "player"
        response = flow.response
        if response is None:
            if is_player:
                self.record_failure(PlayerResponseCode.INVALID_RESPONSE.value, terminal=True)
                self.close_attempt()
            elif route == "watch":
                self.record_failure("invalid_watch_response", terminal=True)
                self.close_attempt()
            flow.kill()
            return
        if self.media_flow is not None and flow.id == self.media_flow:
            resource = flow.metadata["pilot_audio"]
            self.report_media_progress(flow)
            if self.policy.closed or self.bytes != resource.byte_count or response.trailers:
                self.fail_media_stream(flow)
                return
            try:
                self.write_claim(resource)
            except OSError:
                self.fail_media_stream(flow)
                return
            self.timing(flow, "body_complete", self.bytes)
            return
        self.timing(flow, "body_complete", len(response.raw_content or b""))
        if self.policy.closed:
            self.reject(flow)
            return
        if route == "watch":
            if not 0 < len(response.raw_content or b"") <= MAX_METADATA_BYTES:
                self.record_failure("invalid_watch_response", terminal=True)
                self.reject(flow)
                self.close_attempt()
            return
        try:
            resource = flow.metadata.get("pilot_audio")
            if isinstance(resource, AudioResource):
                if (
                    response.status_code not in {200, 206}
                    or response.headers.get("content-type", "").split(";", 1)[0] != "audio/webm"
                    or response.headers.get("content-encoding", "identity") != "identity"
                ):
                    raise Denied("invalid media response")
                content = response.raw_content or b""
                end = self.bytes + len(content)
                if response.status_code == 206:
                    content_range = re.fullmatch(
                        r"bytes (\d{1,9})-(\d{1,9})/(\d{1,9})",
                        response.headers.get("content-range", ""),
                    )
                    if content_range is None or tuple(map(int, content_range.groups())) != (
                        self.bytes,
                        end - 1,
                        resource.byte_count,
                    ):
                        raise Denied("invalid media byte range")
                elif self.bytes or end != resource.byte_count:
                    raise Denied("incorrect media response length")
                if not content or end > resource.byte_count:
                    raise Denied("media byte budget exceeded")
                self.digest.update(content)
                self.bytes = end
                if self.bytes == resource.byte_count:
                    self.write_claim(resource)
            elif is_player:
                if response.status_code != 200:
                    raise PlayerResponseDenied(PlayerResponseCode.INVALID_RESPONSE)
                if len(response.raw_content or b"") > MAX_METADATA_BYTES:
                    raise PlayerResponseDenied(PlayerResponseCode.RESPONSE_LIMIT)
                self.trace(self.policy.observe_player(response.content or b"").value)
        except PlayerResponseDenied as failure:
            self.record_failure(failure.code.value, terminal=True)
            if failure.format_summary is not None:
                self.trace(failure.format_summary)
            self.reject(flow)
            self.close_attempt()
            self.trace(failure.code.value)
        except AttributeError, KeyError, OSError, TypeError, ValueError, RecursionError:
            self.reject(flow)
            if is_player:
                self.record_failure(PlayerResponseCode.INVALID_RESPONSE.value, terminal=True)
                self.close_attempt()
                self.trace(PlayerResponseCode.INVALID_RESPONSE.value)
            else:
                self.record_failure("unexpected_media_response")
                self.trace("upstream response rejected by application policy")
                if self.policy.grant.discover_cdn:
                    self.close_attempt()

    def write_claim(self, resource: AudioResource) -> None:
        with CLAIM.open("x") as claim:
            json.dump(
                {
                    **self.policy.grant.binding(),
                    "origin": resource.host,
                    "size": self.bytes,
                    "sha256": self.digest.hexdigest(),
                }
                | (
                    {"resource_sha256": resource.resource_sha256}
                    if self.policy.grant.discover_cdn
                    else {}
                ),
                claim,
            )

    def error(self, flow: http.HTTPFlow) -> None:
        route = flow.metadata.get("pilot_route")
        if self.media_flow is not None and flow.id == self.media_flow:
            self.report_media_progress(flow)
            self.close_attempt()
        elif route in {"player", "watch"}:
            self.close_attempt()
        if route is not None:
            if (
                self.policy.grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM
                and flow.error is not None
                and flow.error.msg == "Client disconnected."
            ):
                self.timing(flow, "client_closed")
                self.record_failure("client_connection_closed")
            else:
                self.timing(flow, "transport_error")
                self.record_failure("upstream_transport_failure")
                self.trace("upstream transport failed")

    @staticmethod
    def reject(flow: http.HTTPFlow) -> None:
        flow.metadata["pilot_rejected"] = True
        flow.response = http.Response.make(403, b"pilot request denied\n")


class MissingGrant:
    def running(self) -> None:
        ctx.master.shutdown()

    def http_connect(self, flow: http.HTTPFlow) -> None:
        Proxy.reject(flow)

    def server_connect(self, data: ServerConnectionHookData) -> None:
        data.server.error = "pilot grant unavailable"


def load_proxy() -> list[Proxy | MissingGrant]:
    grant_path = os.getenv("UVIBE_PILOT_GRANT_FILE")
    if grant_path:
        try:
            with Path(grant_path).open("rb") as source:
                grant = AttemptGrant.decode(source.read(HEADER_BYTES + 1))
            if (not ATTEMPT_DIR and grant.processing_profile is None) or (
                ATTEMPT_DIR
                and grant.processing_profile
                in {PilotProcessingProfile.LOCAL_WEBM_4S, PilotProcessingProfile.YOUTUBE_WEBM}
                and local_pilot_scope(grant.hosts, live=True, discover_cdn=grant.discover_cdn)
            ):
                return [Proxy(grant)]
        except OSError, ValueError, TypeError, RecursionError:
            pass
    return [MissingGrant()]


addons = load_proxy()
