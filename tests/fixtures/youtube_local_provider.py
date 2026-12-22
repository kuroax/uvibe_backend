"""Controlled provider for the isolated verification image.

The actual YoutubeDL selection and HTTP downloader run against in-memory HTTPS
responses. This fixture never opens a network socket.
"""

import io
import time
from pathlib import Path
from urllib.parse import urlsplit

from acquire import Rejected
from yt_dlp import YoutubeDL
from yt_dlp.extractor.common import InfoExtractor
from yt_dlp.networking import Response

from uvibe.features.media_sources.pilot_attempt import Outcome
from uvibe.features.media_sources.youtube import validate_youtube_source

ORIGIN = "https://rr1---sn-test.googlevideo.com"
ASSETS = Path("/opt/uvibe/youtube")
SOURCES = {
    "ControlledA": "tone-a.webm",
    "ControlledB": "tone-b.webm",
    "MediaGate01": "tone-a.webm",
    "RetryTest01": "tone-a.webm",
    "CancelSeal1": "tone-a.webm",
    "Mismatch_01": "tone-a.webm",
    "Oversized01": "tone-a.webm",
}


class ControlledYoutubeIE(InfoExtractor):
    IE_NAME = "youtube"
    _VALID_URL = r"https://www\.youtube\.com/watch\?v=(?P<id>[\w-]{11})$"

    @classmethod
    def ie_key(cls) -> str:
        return "Youtube"

    def _real_extract(self, url: str) -> dict[str, object]:
        video = validate_youtube_source(url)
        identity = video.video_id
        if identity == "ProviderDny":
            raise Rejected(Outcome.DENIED)
        if identity in {"Timeout__01", "Cancelled01", "Crash____01"}:
            time.sleep(30)
        if identity not in SOURCES:
            raise Rejected(Outcome.DENIED)
        body = (ASSETS / SOURCES[identity]).read_bytes()
        return {
            "id": "ControlledB" if identity == "Mismatch_01" else identity,
            "title": "Controlled video",
            "live_status": "not_live",
            "duration": 1,
            "formats": [
                {
                    "url": f"{ORIGIN}/videoplayback?id={identity}",
                    "format_id": "251",
                    "ext": "webm",
                    "vcodec": "none",
                    "acodec": "opus",
                    "filesize": 65537 if identity == "Oversized01" else len(body),
                }
            ],
        }


def setup(downloader: YoutubeDL) -> None:
    downloader.add_info_extractor(ControlledYoutubeIE())

    def urlopen(request: object) -> Response:
        url = request.url  # type: ignore[attr-defined]
        origin = urlsplit(url)
        identity = origin.query.removeprefix("id=")
        if (
            origin.scheme != "https"
            or origin.netloc != urlsplit(ORIGIN).netloc
            or origin.path != "/videoplayback"
            or identity not in SOURCES
            or identity in {"Mismatch_01", "Oversized01"}
        ):
            raise Rejected(Outcome.DENIED)
        body = (ASSETS / SOURCES[identity]).read_bytes()
        return Response(io.BytesIO(body), url, {"Content-Length": str(len(body))})

    downloader.urlopen = urlopen
