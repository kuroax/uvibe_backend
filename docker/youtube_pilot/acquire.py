"""Acquire the one authorized source through the pilot HTTPS policy proxy."""

import hashlib
import json
import os
import sys
from contextlib import ExitStack
from importlib.metadata import version
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from policy import MAX_AUDIO_BYTES, VIDEO
from session import InvalidSession, load_session
from yt_dlp import YoutubeDL
from yt_dlp.utils import DownloadError

ROOT = Path("/acquired")
OUTPUT = ROOT / "source.webm"
MAX_SECONDS = 1800


def check_video(info: dict[str, Any], *, incomplete: bool = False) -> str | None:
    if incomplete:
        return None
    if (
        info.get("id") != VIDEO.video_id
        or info.get("extractor_key") != "Youtube"
        or info.get("live_status") != "not_live"
        or info.get("_type", "video") != "video"
        or type(info.get("duration")) not in (int, float)
        or not 0 < info["duration"] <= MAX_SECONDS
        or info.get("protocol") != "https"
        or info.get("ext") != "webm"
        or info.get("acodec") != "opus"
        or info.get("vcodec") != "none"
    ):
        return "video or audio format outside pilot scope"
    return None


class Log:
    outcome = "extractor failed before obtaining media"

    def debug(self, message: str) -> None:
        pass

    def warning(self, message: str) -> None:
        message = message.lower()
        if any(
            token in message
            for token in (
                "sign in",
                "login_required",
                "not available in your country",
                "http error 429",
            )
        ):
            self.outcome = "provider access denied"
        elif self.outcome != "provider access denied":
            if "ssl" in message or "certificate" in message:
                self.outcome = "TLS verification or transport failed"
            elif "403" in message or "tunnel connection failed" in message:
                self.outcome = "HTTP or proxy rejected the request"
            elif "no video formats" in message or "requested format is not available" in message:
                self.outcome = "extractor found no media format within pilot scope"
            elif "challenge" in message or "runtime" in message:
                self.outcome = "extractor could not complete player JavaScript processing"

    error = warning


def main() -> None:
    os.umask(0o077)
    logger = Log()
    opts = {
        "allowed_extractors": ["youtube"],
        "logger": logger,
        "quiet": True,
        "noplaylist": True,
        "proxy": os.environ["UVIBE_PILOT_PROXY"],
        "outtmpl": str(OUTPUT),
        "format": "bestaudio[ext=webm][acodec=opus][protocol=https]",
        "match_filter": check_video,
        "socket_timeout": 8,
        "retries": 0,
        "extractor_retries": 0,
        "fragment_retries": 0,
        "file_access_retries": 0,
        "cachedir": False,
        "nopart": True,
        "continuedl": False,
        "overwrites": False,
        "max_filesize": MAX_AUDIO_BYTES,
        "nocheckcertificate": False,
        "js_runtimes": {"deno": {"path": "/usr/local/bin/deno"}},
        "remote_components": [],
        "enable_file_urls": False,
        "postprocessors": [],
        "extractor_args": {
            "youtube": {"skip": ["dash", "hls"], "player_skip": ["webpage", "initial_data"]}
        },
    }
    authenticated = os.environ.get("UVIBE_PILOT_AUTH") == "1"
    with ExitStack() as session:
        if authenticated:
            try:
                opts["cookiefile"] = session.enter_context(load_session(sys.stdin.buffer))
            except InvalidSession, OSError:
                raise SystemExit(65) from None
        try:
            with YoutubeDL(opts) as downloader:
                result = downloader.extract_info(
                    VIDEO.canonical_url, download=True, ie_key="Youtube"
                )
        except DownloadError:
            raise SystemExit(1 if authenticated else logger.outcome) from None
    if result is None or check_video(result) or not OUTPUT.is_file():
        raise SystemExit("no approved media was acquired")
    with OUTPUT.open("rb") as source:
        size = os.fstat(source.fileno()).st_size
        digest = hashlib.file_digest(source, "sha256").hexdigest()
    if not 0 < size <= MAX_AUDIO_BYTES:
        raise SystemExit("acquired object outside byte budget")
    receipt = {
        "video_id": VIDEO.video_id,
        "mechanism": "yt-dlp",
        "provenance": "external_candidate",
        "extractor": result["extractor_key"],
        "video_type": result["live_status"],
        "origin": urlsplit(result["url"]).hostname,
        "duration": result["duration"],
        "size": size,
        "sha256": digest,
        "library": version("yt-dlp"),
        "solver": version("yt-dlp-ejs"),
        "operation": "opus-to-mp3",
    }
    with (ROOT / "receipt.json").open("x") as file:
        json.dump(receipt, file)


if __name__ == "__main__":
    main()
