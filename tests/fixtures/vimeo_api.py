"""Reserved-host composition for the permanent Vimeo request path."""

import os
from pathlib import Path

from uvibe.features.media_sources.providers import ProviderPolicy, SourcePolicy
from uvibe.features.media_sources.vimeo import VIMEO, VimeoMediaPolicy, VimeoMediaRoute
from uvibe.infrastructure.fetch.runtime import main

API_HOST = "api.fetch.test"
SOURCE_HOST = "vimeo.fetch.test"
DOWNLOAD_HOST = "body.fetch.test"
CDN_HOST = "cdn.fetch.test"
OWNER = "9400"
HOSTS = (SOURCE_HOST, DOWNLOAD_HOST, CDN_HOST)
SOURCES = SourcePolicy((ProviderPolicy(VIMEO, frozenset(HOSTS), "/", True),))
SECRET = Path("/run/uvibe-vimeo/token")
IDS = {
    "vimeo-api-" + name: str(number)
    for number, name in enumerate(
        (
            "success",
            "missing-token",
            "grant-denied",
            "metadata-redirect",
            "rate-limited",
            "wrong-owner",
            "wrong-video",
            "drm",
            "ambiguous",
            "stream",
            "expired",
            "changed-query",
            "changed-path",
            "metadata-limit",
            "metadata-chunked",
            "other-cdn",
            "redirect-path",
            "redirect-query",
            "redirect-again",
            "media-limit",
            "revoke",
            "cancel",
            "watchdog",
        ),
        start=100,
    )
}
NO_REQUEST = {"vimeo-api-missing-token", "vimeo-api-grant-denied"}
MEDIA_MODES = {
    "vimeo-api-success",
    "vimeo-api-other-cdn",
    "vimeo-api-redirect-path",
    "vimeo-api-redirect-query",
    "vimeo-api-redirect-again",
    "vimeo-api-media-limit",
    "vimeo-api-cancel",
    "vimeo-api-watchdog",
}
CDN_MODES = {
    "vimeo-api-success",
    "vimeo-api-media-limit",
    "vimeo-api-redirect-again",
    "vimeo-api-cancel",
    "vimeo-api-watchdog",
}


def policy(video_id: str) -> VimeoMediaPolicy:
    return VimeoMediaPolicy(
        video_id,
        VimeoMediaRoute(DOWNLOAD_HOST, f"/signed/{video_id}.mp4", frozenset({"kind", "sig"})),
        VimeoMediaRoute(CDN_HOST, f"/asset/{video_id}.mp4", frozenset({"sig", "kind"})),
    )


def signed_target(route: VimeoMediaRoute, *, cdn: bool = False) -> str:
    signature = "sig=private-canary-%2f%2B+end"
    query = f"{signature}&kind=mp4" if cdn else f"kind=mp4&{signature}"
    return f"{route.path}?{query}"


if __name__ == "__main__":
    main(vimeo=policy(IDS[os.environ["UVIBE_SYNTHETIC_VIMEO_CASE"]]))
