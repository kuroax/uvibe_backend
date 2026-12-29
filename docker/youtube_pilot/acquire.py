"""Extract one granted video and transfer one eligible audio stream."""

import hashlib
import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from yt_dlp import YoutubeDL
from yt_dlp.utils import DownloadError

from uvibe.features.media_sources.pilot_attempt import (
    DOWNLOAD_SECONDS,
    HEADER_BYTES,
    SOURCE_NAME,
    AttemptGrant,
    Outcome,
)
from uvibe.features.media_sources.youtube_pilot import discovered_resource
from uvibe.pilot_media import PilotProcessingProfile


class Rejected(Exception):
    def __init__(self, outcome: Outcome) -> None:
        self.outcome = outcome


class Log:
    def debug(self, message: str) -> None:
        pass

    warning = error = debug


def check_video(info: dict[str, Any], grant: AttemptGrant) -> None:
    if info.get("id") != grant.video_id:
        raise Rejected(Outcome.IDENTITY)
    if info.get("has_drm") or info.get("availability") not in (None, "public", "unlisted"):
        raise Rejected(Outcome.DENIED)
    if (
        info.get("extractor_key") != "Youtube"
        or info.get("live_status") != "not_live"
        or info.get("_type", "video") != "video"
        or type(info.get("duration")) not in (int, float)
        or not 0 < info["duration"] <= grant.max_seconds
    ):
        raise Rejected(Outcome.UNSUPPORTED)


def check_audio(info: dict[str, Any], grant: AttemptGrant) -> str:
    if info.get("has_drm"):
        raise Rejected(Outcome.DENIED)
    if (
        info.get("protocol") != "https"
        or info.get("ext") != "webm"
        or info.get("acodec") != "opus"
        or info.get("vcodec") != "none"
        or info.get("fragments")
    ):
        raise Rejected(Outcome.UNSUPPORTED)
    size = info.get("filesize")
    if type(size) is not int or not 0 < size <= grant.max_bytes:
        raise Rejected(Outcome.RESOURCE)
    url = urlsplit(info["url"])
    if (
        url.scheme != "https"
        or (not grant.discover_cdn and url.netloc not in grant.hosts)
        or url.path != "/videoplayback"
        or url.fragment
    ):
        raise Rejected(Outcome.DENIED)
    if grant.discover_cdn:
        try:
            discovered_resource(info["url"])
        except ValueError:
            raise Rejected(Outcome.DENIED) from None
    return f"https://{url.netloc}"


def acquire(
    grant: AttemptGrant,
    root: Path,
    proxy: str,
    *,
    setup: Callable[[YoutubeDL], None] | None = None,
) -> dict[str, object]:
    output = root / SOURCE_NAME

    def match(info: dict[str, Any], *, incomplete: bool = False) -> str | None:
        if not incomplete:
            check_video(info, grant)
        return None

    def select(context: dict[str, Any]) -> Any:
        rejected = Outcome.UNSUPPORTED
        for audio in reversed(context["formats"]):
            try:
                check_audio(audio, grant)
            except Rejected as err:
                if err.outcome == Outcome.RESOURCE:
                    rejected = err.outcome
                continue
            if grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM:
                # The extractor's first chunk can exceed the entire authorized resource.
                downloader_options = dict(audio.get("downloader_options", {}))
                downloader_options.pop("http_chunk_size", None)
                audio = {**audio, "downloader_options": downloader_options}
            yield audio
            return
        raise Rejected(rejected)

    youtube = {"skip": ["dash", "hls"]}
    if grant.discover_cdn:
        player_skip = ["webpage", "configs", "js", "initial_data"]
        if grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM:
            player_skip.remove("webpage")
        youtube["player_skip"] = player_skip
    options = {
        "allowed_extractors": ["youtube"],
        "logger": Log(),
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "proxy": proxy,
        "outtmpl": str(output),
        "format": select,
        "match_filter": match,
        "socket_timeout": (
            DOWNLOAD_SECONDS
            if grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM
            else 3
        ),
        "retries": 0,
        "extractor_retries": 0,
        "fragment_retries": 0,
        "file_access_retries": 0,
        "cachedir": False,
        "usenetrc": False,
        "nopart": True,
        "continuedl": False,
        "overwrites": False,
        "max_filesize": grant.max_bytes,
        "nocheckcertificate": False,
        "js_runtimes": {},
        "remote_components": [],
        "enable_file_urls": False,
        "allow_unplayable_formats": False,
        "postprocessors": [],
        "extractor_args": {"youtube": youtube},
    }
    try:
        with YoutubeDL(options, auto_init=setup is None) as downloader:
            if setup is not None:
                setup(downloader)
            result = downloader.extract_info(
                grant.video.canonical_url, download=True, ie_key="Youtube"
            )
    except DownloadError:
        # The isolated live egress policy owns provider status classification.
        # yt-dlp diagnostic text may include credentials or signed URLs.
        raise Rejected(Outcome.FAILED) from None

    if result is None:
        raise Rejected(Outcome.UNSUPPORTED)
    check_video(result, grant)
    origin = check_audio(result, grant)
    if not output.exists():
        raise Rejected(Outcome.RESOURCE)
    with output.open("rb") as source:
        size = os.fstat(source.fileno()).st_size
        if not 0 < size == result["filesize"] <= grant.max_bytes:
            raise Rejected(Outcome.RESOURCE)
        digest = hashlib.file_digest(source, "sha256").hexdigest()
    return {
        "origin": origin,
        "duration": result["duration"],
        "size": size,
        "sha256": digest,
    } | ({"resource_sha256": discovered_resource(result["url"])} if grant.discover_cdn else {})


def main() -> None:
    os.umask(0o077)
    os.environ["YTDLP_NO_PLUGINS"] = "1"
    root = Path("/acquired")
    try:
        with Path(os.environ["UVIBE_PILOT_GRANT_FILE"]).open("rb") as file:
            grant = AttemptGrant.decode(file.read(HEADER_BYTES + 1))
        if grant.processing_profile is not None:
            raise Rejected(Outcome.DENIED)
        proxy = os.environ["UVIBE_PILOT_PROXY"]
        if not proxy:
            raise ValueError("missing policy proxy")
        result = acquire(grant, root, proxy)
        with (root / "receipt.json").open("x") as receipt:
            json.dump(
                {
                    **result,
                    **grant.binding(),
                    "origin": urlsplit(str(result["origin"])).netloc,
                    "mechanism": "yt-dlp",
                    "provenance": "external_candidate",
                    "operation": "opus-to-mp3",
                    "extractor": "Youtube",
                    "video_type": "not_live",
                },
                receipt,
                allow_nan=False,
            )
    except Rejected as exc:
        raise SystemExit(exc.outcome.value) from None
    except Exception:
        raise SystemExit(Outcome.FAILED.value) from None


if __name__ == "__main__":
    main()
