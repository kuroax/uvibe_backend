"""Credential-bearing, one-shot Vimeo candidate. Wired only by trusted composition."""

import asyncio
import json
import os
import re
import socket
import stat
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

from uvibe.features.media_sources.acquisition import (
    AcquisitionPolicy,
    AcquisitionRejected,
    NumericAddress,
    ReceivedBytes,
    Resolver,
)
from uvibe.features.media_sources.destinations import all_addresses_public_unicast
from uvibe.features.media_sources.providers import SourceAssessment
from uvibe.features.media_sources.scoped import AcquisitionGrant
from uvibe.features.media_sources.urls import validate_source_url
from uvibe.features.media_sources.vimeo import (
    SYNTHETIC_VIMEO_API,
    VIMEO_API,
    VimeoDownload,
    VimeoGrant,
    assessment,
)
from uvibe.infrastructure.acquisition import AuthenticatedJsonGet, HttpsTransport, TransferLimits
from uvibe.infrastructure.fetch.client import IsolatedFetchTransfer
from uvibe.infrastructure.fetch.protocol import MAX_SECONDS

METADATA_BYTES = 4096
_FIELDS = "uri,user.uri,uses_drm,download"
_ACCEPT = b"application/vnd.vimeo.video+json;version=3.4"
_SECRET_DIR = Path("/run/uvibe-vimeo")
_BEARER = re.compile(rb"[A-Za-z0-9._~+/-]+={0,2}")
_QUALITY = re.compile(r"[A-Za-z0-9_-]{1,32}")


def _read_token(directory: Path) -> bytes:
    flags = os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW
    try:
        parent = os.open(directory, flags | os.O_DIRECTORY)
        try:
            info = os.fstat(parent)
            if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
                raise AcquisitionRejected("vimeo_secret_permissions")
            with os.fdopen(os.open("token", flags | os.O_NONBLOCK, dir_fd=parent), "rb") as secret:
                info = os.fstat(secret.fileno())
                if (
                    not stat.S_ISREG(info.st_mode)
                    or info.st_nlink != 1
                    or info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) != 0o400
                    or not 0 < info.st_size <= 513
                ):
                    raise AcquisitionRejected("vimeo_secret_permissions")
                token = secret.read(514).removesuffix(b"\n")
        finally:
            os.close(parent)
    except OSError:
        raise AcquisitionRejected("vimeo_secret_unavailable") from None
    if not 1 <= len(token) <= 512 or not _BEARER.fullmatch(token):
        raise AcquisitionRejected("vimeo_secret_invalid")
    return token


@dataclass(frozen=True, slots=True)
class _VideoLookup:
    hostname: str
    video_id: str = field(repr=False)

    @property
    def url(self) -> str:
        return f"https://{self.hostname}/videos/{self.video_id}?fields={_FIELDS}"

    def assess(self, url: str) -> SourceAssessment:
        if url != self.url:
            raise AcquisitionRejected("vimeo_metadata_target_denied")
        return assessment(validate_source_url(url), self.video_id)


def _unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise AcquisitionRejected("vimeo_duplicate_field")
    return fields


def _dimension(value: object) -> int | None:
    if value is None:
        return None
    if type(value) is not int or not 1 <= value <= 16384:
        raise AcquisitionRejected("vimeo_invalid_dimension")
    return value


def _parse_download(payload: bytes, authority: VimeoGrant, now: datetime) -> VimeoDownload:
    try:
        document = json.loads(payload.decode("utf-8"), object_pairs_hook=_unique_fields)
    except ValueError, RecursionError:
        raise AcquisitionRejected("vimeo_invalid_metadata") from None
    video_id = authority.media.video_id
    if (
        not isinstance(document, dict)
        or document.get("uri") != f"/videos/{video_id}"
        or not isinstance(owner := document.get("user"), dict)
        or owner.get("uri") != f"/users/{authority.owner_id}"
        or document.get("uses_drm") is not False
    ):
        raise AcquisitionRejected("vimeo_asset_not_authorized")
    entries = document.get("download")
    if not isinstance(entries, list) or any(not isinstance(entry, dict) for entry in entries):
        raise AcquisitionRejected("vimeo_invalid_download_list")
    formats = [
        entry
        for entry in entries
        if entry.get("type") == "video/mp4"
        and entry.get("rendition") not in ("adaptive", "hls", "dash")
        and entry.get("quality") not in ("hls", "dash")
    ]
    if len(formats) != 1:
        raise AcquisitionRejected("vimeo_ambiguous_or_unsupported_download")
    entry = formats[0]
    url, size, expiry = entry.get("link"), entry.get("size"), entry.get("expires")
    quality = entry.get("quality")
    if (
        not isinstance(url, str)
        or type(size) is not int
        or not 0 < size <= authority.acquisition.scope.max_bytes
        or not isinstance(expiry, str)
        or not 20 <= len(expiry) <= 40
        or "T" not in expiry
        or (
            quality is not None
            and (not isinstance(quality, str) or not _QUALITY.fullmatch(quality))
        )
    ):
        raise AcquisitionRejected("vimeo_invalid_download")
    try:
        expires = datetime.fromisoformat(expiry)
    except ValueError:
        raise AcquisitionRejected("vimeo_invalid_download_expiry") from None
    if expires.utcoffset() is None or expires <= now:
        raise AcquisitionRejected("vimeo_download_expired")
    authority.media.require_download(url)
    return VimeoDownload(
        video_id,
        url,
        expires,
        size,
        "video/mp4",
        quality,
        _dimension(entry.get("width")),
        _dimension(entry.get("height")),
    )


@dataclass(frozen=True, slots=True)
class VimeoMetadata:
    resolver: Resolver
    dial: Callable[[NumericAddress, int], Awaitable[socket.socket]]
    permits_addresses: Callable[[Sequence[str]], bool]
    secret_directory: Path = field(default=_SECRET_DIR, repr=False)
    ca_file: Path | None = None
    api_hostname: str = VIMEO_API

    def __post_init__(self) -> None:
        if self.api_hostname not in {VIMEO_API, SYNTHETIC_VIMEO_API}:
            raise AcquisitionRejected("vimeo_metadata_origin_denied")

    async def lookup(
        self, url: str, grant: AcquisitionGrant, authority: VimeoGrant
    ) -> VimeoDownload:
        authority.authorize(url, grant, datetime.now(UTC))
        synthetic = grant.original_host == "vimeo.fetch.test"
        if (
            synthetic != (self.api_hostname == SYNTHETIC_VIMEO_API)
            or (synthetic and self.ca_file is None)
            or (not synthetic and self.ca_file is not None)
        ):
            raise AcquisitionRejected("vimeo_metadata_composition_denied")
        target = _VideoLookup(self.api_hostname, authority.media.video_id)
        transport = HttpsTransport(
            self.resolver,
            scratch=None,
            policy=AcquisitionPolicy(
                target,
                lambda source: self.api_hostname == source.candidate.hostname,
                lambda records: (
                    (synthetic or all_addresses_public_unicast(records))
                    and self.permits_addresses(records)
                ),
            ),
            limits=TransferLimits(
                max_bytes=min(METADATA_BYTES, grant.scope.max_bytes), max_redirects=0
            ),
            ca_file=self.ca_file,
            dial=self.dial,
        )
        request = AuthenticatedJsonGet(target.url, _read_token(self.secret_directory), _ACCEPT)
        try:
            async with transport.get_authenticated_json(request) as response:
                return _parse_download(response.stream.read(), authority, datetime.now(UTC))
        finally:
            await transport.wait_for_resolution_exit()


@dataclass(frozen=True, slots=True)
class VimeoTransfer:
    authority: VimeoGrant
    metadata: VimeoMetadata
    fetch: IsolatedFetchTransfer

    @property
    def boundary_id(self) -> UUID:
        return self.fetch.boundary_id

    @asynccontextmanager
    async def download(self, url: str, grant: AcquisitionGrant) -> AsyncIterator[ReceivedBytes]:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + MAX_SECONDS
        try:
            async with asyncio.timeout_at(deadline):
                descriptor = await self.metadata.lookup(url, grant, self.authority)
        except TimeoutError:
            raise AcquisitionRejected("vimeo_metadata_deadline") from None
        now = datetime.now(UTC)
        self.authority.authorize(url, grant, now)
        remaining = (min(descriptor.expires_at, grant.valid_until) - now).total_seconds()
        if remaining <= 0:
            raise AcquisitionRejected("vimeo_download_expired")
        deadline = min(deadline, loop.time() + remaining)
        async with self.fetch.download_vimeo(
            descriptor, grant.scope, self.authority.media.hosts, deadline
        ) as received:
            yield received
