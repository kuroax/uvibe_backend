"""Extraction-only experiment for one fixed, synthetic metadata layout."""

import json
import os
from collections.abc import Callable
from dataclasses import dataclass, field

from yt_dlp import YoutubeDL
from yt_dlp.utils import DownloadError

from uvibe.features.media_sources.acquisition import AcquisitionRejected
from uvibe.features.media_sources.scoped import TransferScope
from uvibe.infrastructure.fetch.runtime import EVALUATION_SOURCES, synthetic_transport

ORIGIN = "one.fetch.test"
DETAILS = "two.fetch.test"
MEDIA = "body.fetch.test"
CDN = "cdn.fetch.test"
METADATA_BYTES = 4096


@dataclass(frozen=True, slots=True)
class DirectResource:
    url: str = field(repr=False)
    duration_hint: int | float | None
    size_hint: int | None


class _OfflineYoutubeDL(YoutubeDL):  # type: ignore[misc]
    def urlopen(self, req: object) -> None:
        raise AcquisitionRejected("extractor_network_disabled")


class _QuietLog:
    def debug(self, message: str) -> None:
        pass

    warning = error = debug


async def _metadata(url: str, host: str, scope: TransferScope) -> bytes:
    if host not in scope.destination_hosts:
        raise AcquisitionRejected("metadata_host_denied")
    stage = TransferScope(
        scope.provider_id, scope.source_id, (host,), min(scope.max_bytes, METADATA_BYTES)
    )
    transport = synthetic_transport(EVALUATION_SOURCES, stage)
    try:
        async with transport.download(url) as received:
            return received.stream.read()
    finally:
        await transport.wait_for_resolution_exit()


def _direct_resource(result: object, scope: TransferScope) -> DirectResource:
    if (
        not isinstance(result, dict)
        or result.get("_type", "video") != "video"
        or result.get("id") != scope.source_id
        or result.keys()
        - {
            "_type",
            "id",
            "duration",
            "formats",
            "extractor",
            "extractor_key",
            "original_url",
            "webpage_url",
            "webpage_url_basename",
            "webpage_url_domain",
        }
    ):
        raise AcquisitionRejected("unsupported_extractor_result")
    formats = result.get("formats")
    if not isinstance(formats, list) or len(formats) != 1 or not isinstance(formats[0], dict):
        raise AcquisitionRejected("ambiguous_resource")
    fmt = formats[0]
    url = fmt.get("url")
    if (
        fmt.keys() - {"url", "ext", "protocol", "filesize"}
        or fmt.get("ext") != "wav"
        or fmt.get("protocol") != "https"
        or not isinstance(url, str)
    ):
        raise AcquisitionRejected("unsupported_resource")
    source = EVALUATION_SOURCES.assess(url)
    if not scope.permits(source) or source.candidate.hostname != MEDIA:
        raise AcquisitionRejected("resource_scope_denied")
    duration: object = result.get("duration")
    size: object = fmt.get("filesize")
    if duration is not None and (
        not isinstance(duration, (int, float))
        or isinstance(duration, bool)
        or not 0 < duration <= 3600
    ):
        raise AcquisitionRejected("invalid_duration_hint")
    if size is not None and (type(size) is not int or not 0 < size <= scope.max_bytes):
        raise AcquisitionRejected("invalid_size_hint")
    return DirectResource(url, duration, size)


def read_document(document: bytes) -> object:
    def unique(pairs: list[tuple[str, object]]) -> dict[str, object]:
        fields = dict(pairs)
        if len(fields) != len(pairs):
            raise AcquisitionRejected("duplicate_metadata_field")
        return fields

    return json.loads(document, object_pairs_hook=unique)


async def select_resource(
    url: str, scope: TransferScope, make_extractor: Callable[[bytes], object]
) -> tuple[str, frozenset[str]]:
    if os.environ.get("YTDLP_NO_PLUGINS") != "1":
        raise AcquisitionRejected("extractor_plugins_must_be_disabled")
    try:
        index = read_document(await _metadata(url, ORIGIN, scope))
        if not isinstance(index, dict) or set(index) != {"details"}:
            raise AcquisitionRejected("invalid_metadata_index")
        details = index["details"]
        if not isinstance(details, str):
            raise AcquisitionRejected("invalid_metadata_index")
        document = await _metadata(details, DETAILS, scope)
        with _OfflineYoutubeDL(
            {
                "logger": _QuietLog(),
                "quiet": True,
                "simulate": True,
                "cachedir": False,
                "proxy": "",
                "enable_file_urls": False,
                "js_runtimes": {},
                "remote_components": [],
                "postprocessors": [],
                "geo_bypass": False,
                "extractor_retries": 0,
                "retries": 0,
            },
            auto_init=False,
        ) as downloader:
            downloader.add_info_extractor(make_extractor(document))
            result = downloader.extract_info(url, download=False, process=False)
        return _direct_resource(result, scope).url, frozenset({MEDIA, CDN})
    except DownloadError, UnicodeError, RecursionError, ValueError:
        raise AcquisitionRejected("extractor_rejected") from None
