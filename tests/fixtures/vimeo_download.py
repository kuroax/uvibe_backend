"""Local-only projection of the documented Vimeo video/download response."""

import json
import re
from datetime import UTC, datetime

from uvibe.features.media_sources.acquisition import AcquisitionRejected
from uvibe.features.media_sources.providers import ProviderPolicy, SourcePolicy
from uvibe.features.media_sources.scoped import TransferScope
from uvibe.infrastructure.fetch.runtime import main, synthetic_transport

API = "one.fetch.test"
DOWNLOAD = "body.fetch.test"
CDN = "cdn.fetch.test"
HOSTS = (API, DOWNLOAD, CDN)
SOURCES = SourcePolicy((ProviderPolicy("vimeo-fixture", frozenset(HOSTS), "/videos/", True),))
METADATA_BYTES = 4096
IDS = {
    mode: str(index)
    for index, mode in enumerate(
        (
            "vimeo-success",
            "vimeo-secondary-denied",
            "vimeo-wrong-id",
            "vimeo-wrong-resource",
            "vimeo-query-denied",
            "vimeo-expired",
            "vimeo-metadata-limit",
            "vimeo-redirect-denied",
            "vimeo-media-limit",
        ),
        start=1,
    )
}


def unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise AcquisitionRejected("duplicate_metadata_field")
    return result


async def select(url: str, scope: TransferScope) -> tuple[str, frozenset[str]]:
    path = f"/videos/{scope.source_id}"
    if not re.fullmatch(r"[1-9][0-9]{0,18}", scope.source_id) or url != f"https://{API}{path}":
        raise AcquisitionRejected("invalid_video_identity")
    metadata = TransferScope(
        scope.provider_id, scope.source_id, (API,), min(scope.max_bytes, METADATA_BYTES)
    )
    transport = synthetic_transport(SOURCES, metadata)
    try:
        async with transport.download(url) as received:
            document = json.loads(
                received.stream.read().decode("utf-8"), object_pairs_hook=unique_fields
            )
        if not isinstance(document, dict) or document.get("uri") != path:
            raise AcquisitionRejected("video_identity_mismatch")
        downloads = document.get("download")
        if (
            not isinstance(downloads, list)
            or len(downloads) != 1
            or not isinstance(downloads[0], dict)
        ):
            raise AcquisitionRejected("ambiguous_download_descriptor")
        entry = downloads[0]
        link, size, expires = entry.get("link"), entry.get("size"), entry.get("expires")
        if (
            DOWNLOAD not in scope.destination_hosts
            or link != f"https://{DOWNLOAD}{path}"
            or entry.get("type") != "video/mp4"
            or type(size) is not int
            or not 0 < size <= scope.max_bytes
            or not isinstance(expires, str)
        ):
            raise AcquisitionRejected("download_descriptor_denied")
        expiry = datetime.fromisoformat(expires)
        if expiry.tzinfo is None or expiry <= datetime.now(UTC):
            raise AcquisitionRejected("download_descriptor_expired")
    except RecursionError, ValueError:
        raise AcquisitionRejected("vimeo_fixture_rejected") from None
    finally:
        await transport.wait_for_resolution_exit()
    return link, frozenset({DOWNLOAD, CDN})


if __name__ == "__main__":
    main(sources=SOURCES, select_resource=select)
