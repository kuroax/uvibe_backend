"""Request policy for the disposable, single-video acquisition pilot."""

import json
import re
from collections import Counter
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Never
from urllib.parse import parse_qsl

from uvibe.features.media_sources.pilot_attempt import AttemptGrant
from uvibe.features.media_sources.urls import InvalidSourceURL, validate_source_url
from uvibe.features.media_sources.youtube_pilot import CDN_HOST, discovered_resource
from uvibe.pilot_media import PilotProcessingProfile

WEB_HOST = "www.youtube.com"
MAX_METADATA_BYTES = 4 * 1024**2
MAX_REQUESTS = 24
MAX_FORMATS = 64
_PLAYER_JS = re.compile(
    r"/s/player/[a-fA-F0-9]{8,16}/(?:[a-zA-Z0-9_.-]+/){1,6}"
    r"(?:base|tv-player-ias|tv-player-es6)\.js"
)
_TOKEN = re.compile(r"[a-zA-Z0-9_.-]{1,1024}")
_RANGE = re.compile(r"bytes=(\d{1,9})-(\d{0,9})")


class Denied(ValueError):
    """The request, response, or media descriptor is outside the pilot grant."""


class PlayerResponseCode(StrEnum):
    OK = "playback_ok"
    CLOSED = "attempt_closed"
    RESPONSE_LIMIT = "player_response_byte_limit"
    MALFORMED_JSON = "malformed_player_json"
    INVALID_RESPONSE = "invalid_player_response"
    MISSING_STATUS = "missing_playback_status"
    INVALID_STATUS_TYPE = "invalid_playback_status_type"
    UNKNOWN_STATUS = "unknown_playback_status"
    PROVIDER_ERROR = "provider_error"
    PROVIDER_OFFLINE = "provider_offline"
    AGE_CHECK_REQUIRED = "provider_denial_age_check_required"
    CONTENT_CHECK_REQUIRED = "provider_denial_content_check_required"
    LOGIN_REQUIRED = "provider_denial_login_required"
    UNPLAYABLE = "provider_denial_unplayable"
    INVALID_VIDEO = "invalid_player_video"
    INVALID_FORMATS = "invalid_player_formats"
    NO_ELIGIBLE_AUDIO = "no_eligible_audio"
    UNSUPPORTED_DURATION = "unsupported_video_duration"


_PLAYBACK_FAILURES = {
    "AGE_CHECK_REQUIRED": PlayerResponseCode.AGE_CHECK_REQUIRED,
    "CONTENT_CHECK_REQUIRED": PlayerResponseCode.CONTENT_CHECK_REQUIRED,
    "ERROR": PlayerResponseCode.PROVIDER_ERROR,
    "LIVE_STREAM_OFFLINE": PlayerResponseCode.PROVIDER_OFFLINE,
    "LOGIN_REQUIRED": PlayerResponseCode.LOGIN_REQUIRED,
    "UNPLAYABLE": PlayerResponseCode.UNPLAYABLE,
}


class PlayerResponseDenied(Denied):
    def __init__(self, code: PlayerResponseCode, format_summary: str | None = None) -> None:
        self.code = code
        self.format_summary = format_summary
        super().__init__(code.value)


class FormatRejection(StrEnum):
    UNSUPPORTED_CONTAINER_OR_CODEC = "unsupported_container_or_codec"
    MISSING_DIRECT_URL = "missing_direct_url"
    MISSING_OR_INCONSISTENT_SIZE = "missing_or_inconsistent_size"
    SIZE_ABOVE_PROFILE_LIMIT = "size_above_profile_limit"
    INVALID_RESOURCE_METADATA = "invalid_resource_metadata"


FORMAT_SUMMARY = "format_selection "


class ResourceDenied(Denied):
    def __init__(self, reason: FormatRejection) -> None:
        self.reason = reason
        super().__init__(reason.value)


def _fields(query: str | None) -> dict[str, str]:
    if query is None:
        return {}
    pairs = parse_qsl(query, keep_blank_values=True, strict_parsing=True, max_num_fields=64)
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise Denied("duplicate query field")
    return fields


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise Denied("duplicate JSON field")
    return result


def _reject_constant(_: str) -> Never:
    raise ValueError("invalid JSON constant")


def _json(data: bytes) -> dict[str, Any]:
    value = json.loads(data, object_pairs_hook=_object, parse_constant=_reject_constant)
    if not isinstance(value, dict):
        raise Denied("expected a JSON object")
    return value


@dataclass(frozen=True)
class AudioResource:
    host: str
    byte_count: int
    fields: dict[str, str] = field(repr=False)
    signature: str | None = None
    resource_sha256: str | None = None

    def permits(
        self, fields: dict[str, str], requested_range: str, fingerprint: str | None
    ) -> bool:
        mutable = ({"n"} if "n" in self.fields and self.resource_sha256 is None else set()) | (
            {self.signature} if self.signature else set()
        )
        if (
            self.resource_sha256 != fingerprint
            or set(fields) != set(self.fields) | mutable
            or any(not _TOKEN.fullmatch(fields[key]) for key in mutable)
            or any(fields[key] != value for key, value in self.fields.items() if key not in mutable)
        ):
            return False
        if not requested_range:
            return True
        match = _RANGE.fullmatch(requested_range)
        if match is None:
            return False
        first, last = match.groups()
        return int(first) <= (int(last) if last else self.byte_count - 1) < self.byte_count


def _resource(entry: dict[str, Any], grant: AttemptGrant) -> AudioResource:
    url = entry.get("url")
    signature = None
    fingerprint = None
    if grant.discover_cdn:
        if url is None or url == "":
            raise ResourceDenied(FormatRejection.MISSING_DIRECT_URL)
        if not isinstance(url, str) or entry.get("signatureCipher") or entry.get("drmFamilies"):
            raise Denied("discovery requires a direct non-DRM audio URL")
        fingerprint = discovered_resource(url)
    if url is None:
        encoded_cipher = entry["signatureCipher"]
        if not isinstance(encoded_cipher, str):
            raise Denied("invalid signature descriptor")
        cipher = _fields(encoded_cipher)
        url = cipher["url"]
        signature = cipher.get("sp", "signature")
        if signature not in ("sig", "signature") or not _TOKEN.fullmatch(cipher["s"]):
            raise Denied("invalid signature descriptor")
    candidate = validate_source_url(url)
    fields = _fields(candidate.query)
    raw_size = entry.get("contentLength")
    if type(raw_size) is not int and (
        not isinstance(raw_size, str) or not re.fullmatch(r"[0-9]{1,8}", raw_size)
    ):
        raise ResourceDenied(FormatRejection.MISSING_OR_INCONSISTENT_SIZE)
    size = int(raw_size)
    if size <= 0 or fields.get("clen") != str(size):
        raise ResourceDenied(FormatRejection.MISSING_OR_INCONSISTENT_SIZE)
    raw_itag = entry["itag"]
    if type(raw_itag) is not int and not isinstance(raw_itag, str):
        raise Denied("invalid audio format identifier")
    itag = str(raw_itag)
    if (
        not CDN_HOST.fullmatch(candidate.hostname)
        or candidate.path != "/videoplayback"
        or not fields.get("id")
        or not fields.get("sparams")
        or not (signature or fields.get("sig") or fields.get("signature"))
        or not re.fullmatch(r"[0-9]{1,9}", itag)
        or fields.get("itag") != itag
        or (not grant.discover_cdn and candidate.hostname not in grant.hosts)
        or (signature and signature in fields)
    ):
        raise Denied("invalid audio resource")
    if size > grant.max_bytes:
        raise ResourceDenied(FormatRejection.SIZE_ABOVE_PROFILE_LIMIT)
    return AudioResource(candidate.hostname, size, fields, signature, fingerprint)


def _validated_resources(body: bytes, grant: AttemptGrant) -> tuple[AudioResource, ...]:
    if len(body) > MAX_METADATA_BYTES:
        raise PlayerResponseDenied(PlayerResponseCode.RESPONSE_LIMIT)
    try:
        response = _json(body)
    except Denied:
        raise PlayerResponseDenied(PlayerResponseCode.INVALID_RESPONSE) from None
    except ValueError, RecursionError:
        raise PlayerResponseDenied(PlayerResponseCode.MALFORMED_JSON) from None
    if "playabilityStatus" not in response:
        raise PlayerResponseDenied(PlayerResponseCode.MISSING_STATUS)
    playability = response["playabilityStatus"]
    if not isinstance(playability, dict):
        raise PlayerResponseDenied(PlayerResponseCode.INVALID_STATUS_TYPE)
    if "status" not in playability:
        raise PlayerResponseDenied(PlayerResponseCode.MISSING_STATUS)
    status = playability["status"]
    if not isinstance(status, str):
        raise PlayerResponseDenied(PlayerResponseCode.INVALID_STATUS_TYPE)
    if status != "OK":
        raise PlayerResponseDenied(
            _PLAYBACK_FAILURES.get(status, PlayerResponseCode.UNKNOWN_STATUS)
        )

    details = response.get("videoDetails")
    if (
        not isinstance(details, dict)
        or details.get("videoId") != grant.video_id
        or details.get("isLiveContent") is not False
    ):
        raise PlayerResponseDenied(PlayerResponseCode.INVALID_VIDEO)
    if grant.discover_cdn:
        duration = details.get("lengthSeconds")
        if (
            not isinstance(duration, str)
            or not re.fullmatch(r"[1-9][0-9]{0,8}", duration)
            or int(duration) > grant.max_seconds
        ):
            raise PlayerResponseDenied(
                PlayerResponseCode.UNSUPPORTED_DURATION
                if grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM
                else PlayerResponseCode.INVALID_VIDEO
            )
    streaming = response.get("streamingData", {})
    formats = streaming.get("adaptiveFormats", []) if isinstance(streaming, dict) else None
    if not isinstance(formats, list) or len(formats) > MAX_FORMATS:
        raise PlayerResponseDenied(PlayerResponseCode.INVALID_FORMATS)
    resources = []
    audio_candidates = 0
    rejections: Counter[FormatRejection] = Counter()
    for entry in formats:
        if not isinstance(entry, dict):
            raise PlayerResponseDenied(PlayerResponseCode.INVALID_FORMATS)
        mime_type = entry.get("mimeType")
        if not isinstance(mime_type, str) or not mime_type:
            raise PlayerResponseDenied(PlayerResponseCode.INVALID_FORMATS)
        if not mime_type.lstrip().lower().startswith("audio/"):
            continue
        audio_candidates += 1
        if mime_type != 'audio/webm; codecs="opus"':
            rejections[FormatRejection.UNSUPPORTED_CONTAINER_OR_CODEC] += 1
            continue
        try:
            resources.append(_resource(entry, grant))
        except (KeyError, TypeError, ValueError) as failure:
            if not grant.discover_cdn:
                raise PlayerResponseDenied(PlayerResponseCode.INVALID_FORMATS) from None
            reason = (
                failure.reason
                if isinstance(failure, ResourceDenied)
                else FormatRejection.INVALID_RESOURCE_METADATA
            )
            rejections[reason] += 1
    if grant.discover_cdn and not resources:
        if grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM:
            counts = " ".join(f"{reason}={rejections[reason]}" for reason in FormatRejection)
            raise PlayerResponseDenied(
                PlayerResponseCode.NO_ELIGIBLE_AUDIO,
                f"{FORMAT_SUMMARY}audio_candidates={audio_candidates} {counts}",
            )
        raise PlayerResponseDenied(PlayerResponseCode.INVALID_FORMATS)
    return tuple(resources)


class PilotPolicy:
    def __init__(self, grant: AttemptGrant) -> None:
        self.grant = grant
        self.resources: tuple[AudioResource, ...] = ()
        self.selected: tuple[str, dict[str, str], str | None] | None = None
        self.requests = 0
        self.closed = False

    def close(self) -> None:
        self.closed = True
        self.resources = ()
        self.selected = None

    def permits_host(self, host: str) -> bool:
        if self.closed:
            return False
        if host == WEB_HOST:
            return True
        if self.grant.discover_cdn and self.selected is not None:
            return host == self.selected[0]
        return any(resource.host == host for resource in self.resources)

    def authorize(
        self, method: str, url: str, body: bytes, requested_range: str = ""
    ) -> AudioResource | None:
        if self.closed:
            raise Denied("attempt closed")
        self.requests += 1
        try:
            candidate = validate_source_url(url)
        except InvalidSourceURL:
            raise Denied("invalid request URL") from None
        if self.requests > MAX_REQUESTS or not self.permits_host(candidate.hostname):
            raise Denied("request scope exhausted")
        fields = _fields(candidate.query)
        if candidate.hostname == WEB_HOST:
            if requested_range:
                raise Denied("range on metadata request")
            if (
                self.grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM
                and self.requests == 1
                and method == "GET"
                and not body
                and candidate.path == "/watch"
                # The pinned extractor sends these fields on its initial watch request.
                and fields == {"v": self.grant.video_id, "bpctr": "9999999999", "has_verified": "1"}
            ):
                return None
            if not self.grant.discover_cdn and method == "GET" and not body:
                if (
                    candidate.path == "/watch"
                    and fields.get("v") == self.grant.video_id
                    and (fields.keys() <= {"v", "bpctr", "has_verified", "pp"})
                ):
                    return None
                if candidate.query is None and (
                    candidate.path in {"/", "/iframe_api", "/tv"}
                    or _PLAYER_JS.fullmatch(candidate.path)
                ):
                    return None
            if (
                method == "POST"
                and candidate.path == "/youtubei/v1/player"
                and fields.keys() <= {"key", "prettyPrint"}
                and 0 < len(body) <= 16 * 1024
                and _json(body).get("videoId") == self.grant.video_id
            ):
                return None
        if method == "GET" and candidate.path == "/videoplayback" and not body:
            fingerprint = discovered_resource(url) if self.grant.discover_cdn else None
            key = (candidate.hostname, fields, fingerprint)
            if self.selected is None or self.selected == key:
                for resource in self.resources:
                    if resource.host == candidate.hostname and resource.permits(
                        fields, requested_range, fingerprint
                    ):
                        self.selected = key
                        return resource
        raise Denied("request outside pilot scope")

    def observe_player(self, body: bytes) -> PlayerResponseCode:
        if self.closed:
            raise PlayerResponseDenied(PlayerResponseCode.CLOSED)
        try:
            resources = _validated_resources(body, self.grant)
        except PlayerResponseDenied:
            self.close()
            raise
        if not self.grant.discover_cdn or not self.resources:
            self.resources += resources
        return PlayerResponseCode.OK
