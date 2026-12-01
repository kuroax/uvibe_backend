"""Authority and private capability types for one Vimeo video."""

import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from urllib.parse import unquote_to_bytes

from uvibe.features.media_sources.acquisition import AcquisitionRejected
from uvibe.features.media_sources.providers import (
    AcquisitionEligibility,
    ProviderMatch,
    SourceAssessment,
)
from uvibe.features.media_sources.scoped import MAX_INPUT_BYTES, AcquisitionGrant
from uvibe.features.media_sources.urls import (
    ExternalSourceCandidate,
    InvalidSourceURL,
    validate_source_url,
)

VIMEO = "vimeo"
VIMEO_API = "api.vimeo.com"
SYNTHETIC_VIMEO_API = "api.fetch.test"
VIDEO_ID = re.compile(r"[1-9][0-9]{0,18}")
_QUERY_KEY = re.compile(r"[A-Za-z0-9_~-]{1,64}")
_QUERY_VALUE = re.compile(r"(?:[A-Za-z0-9._~+/:-]|%[A-Fa-f0-9]{2})+={0,2}")


def assessment(candidate: ExternalSourceCandidate, video_id: str) -> SourceAssessment:
    return SourceAssessment(
        candidate,
        ProviderMatch(VIMEO, video_id),
        AcquisitionEligibility.EXTERNAL_ACQUISITION_DISABLED,
    )


@dataclass(frozen=True, slots=True)
class VimeoMediaRoute:
    """Operator-approved raw path and required query key set for this asset."""

    hostname: str
    path: str = field(repr=False)
    query_keys: frozenset[str]

    def __post_init__(self) -> None:
        candidate = validate_source_url(f"https://{self.hostname}{self.path}")
        if (
            self.hostname != candidate.hostname
            or not self.path.startswith("/")
            or self.path != candidate.path
            or candidate.query is not None
            or unquote_to_bytes(self.path).lower().endswith((b".m3u8", b".mpd"))
            or not isinstance(self.query_keys, frozenset)
            or len(self.query_keys) > 8
            or any(not _QUERY_KEY.fullmatch(key) for key in self.query_keys)
        ):
            raise AcquisitionRejected("invalid_vimeo_route")

    def permits(self, candidate: ExternalSourceCandidate) -> bool:
        if (candidate.hostname, candidate.path) != (self.hostname, self.path):
            return False
        if candidate.query is None:
            return not self.query_keys
        if not candidate.query or len(candidate.query) > 1024:
            return False
        seen = set()
        for parameter in candidate.query.split("&"):
            key, separator, value = parameter.partition("=")
            if (
                not separator
                or key not in self.query_keys
                or key in seen
                or not _QUERY_VALUE.fullmatch(value)
                or any(
                    delimiter in unquote_to_bytes(value) for delimiter in (b"&", b";", b"#", b"?")
                )
            ):
                return False
            seen.add(key)
        return seen == self.query_keys


@dataclass(frozen=True, slots=True)
class VimeoMediaPolicy:
    video_id: str = field(repr=False)
    download: VimeoMediaRoute
    cdn: VimeoMediaRoute

    def __post_init__(self) -> None:
        if not VIDEO_ID.fullmatch(self.video_id) or self.download.hostname == self.cdn.hostname:
            raise AcquisitionRejected("invalid_vimeo_media_policy")

    @property
    def hosts(self) -> frozenset[str]:
        return frozenset({self.download.hostname, self.cdn.hostname})

    def _parse(self, url: str) -> ExternalSourceCandidate:
        try:
            candidate = validate_source_url(url)
        except InvalidSourceURL:
            raise AcquisitionRejected("vimeo_invalid_media_url") from None
        if not url.startswith(f"https://{candidate.hostname}/"):
            raise AcquisitionRejected("vimeo_noncanonical_media_authority")
        return candidate

    def assess(self, url: str) -> SourceAssessment:
        candidate = self._parse(url)
        if not (self.download.permits(candidate) or self.cdn.permits(candidate)):
            raise AcquisitionRejected("vimeo_media_scope_denied")
        return assessment(candidate, self.video_id)

    def require_download(self, url: str) -> None:
        if not self.download.permits(self._parse(url)):
            raise AcquisitionRejected("vimeo_download_scope_denied")

    def permits_redirect(self, source: SourceAssessment, location: str, status: int) -> bool:
        return (
            status == 302
            and self.download.permits(source.candidate)
            and self.cdn.permits(self._parse(location))
        )


@dataclass(frozen=True, slots=True)
class VimeoGrant:
    """Trusted composition binds owner and route evidence to the durable grant."""

    acquisition: AcquisitionGrant
    owner_id: str = field(repr=False)
    media: VimeoMediaPolicy

    def __post_init__(self) -> None:
        grant = self.acquisition
        if (
            not VIDEO_ID.fullmatch(self.owner_id)
            or grant.scope.provider_id != VIMEO
            or grant.scope.source_id != self.media.video_id
            or grant.original_host not in {"vimeo.com", "vimeo.fetch.test"}
            or grant.original_path != f"/{self.media.video_id}"
            or len(grant.scope.destination_hosts) != 3
            or grant.original_host in self.media.hosts
            or self.media.hosts.intersection({VIMEO_API, SYNTHETIC_VIMEO_API})
            or frozenset(grant.scope.destination_hosts) != self.media.hosts | {grant.original_host}
            or not 0 < grant.scope.max_bytes <= MAX_INPUT_BYTES
            or grant.valid_from.utcoffset() is None
            or grant.valid_until.utcoffset() is None
            or grant.valid_from >= grant.valid_until
            or grant.valid_until - grant.valid_from > timedelta(hours=24)
        ):
            raise AcquisitionRejected("invalid_vimeo_grant")

    def authorize(self, url: str, grant: AcquisitionGrant, now: datetime) -> None:
        expected = self.acquisition
        if (
            grant != expected
            or url != f"https://{expected.original_host}{expected.original_path}"
            or not expected.valid_from <= now < expected.valid_until
        ):
            raise AcquisitionRejected("vimeo_grant_denied")


@dataclass(frozen=True, slots=True)
class VimeoDownload:
    video_id: str = field(repr=False)
    url: str = field(repr=False)
    expires_at: datetime
    size: int
    media_type: str
    quality: str | None
    width: int | None
    height: int | None
