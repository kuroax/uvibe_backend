"""Offline identification of an individual YouTube video URL."""

import re
from dataclasses import dataclass, field
from typing import ClassVar, Literal

from uvibe.features.media_sources import SourceProvenance
from uvibe.features.media_sources.urls import validate_source_url

_YOUTUBE_HOSTS = frozenset({"youtube.com", "www.youtube.com"})
_VIDEO_ID = re.compile(r"[A-Za-z0-9_-]{11}")
_SHARE_PARAMETERS = {
    "si": re.compile(r"[A-Za-z0-9_-]{1,64}"),
    "t": re.compile(r"[0-9]{1,8}s?"),
    "feature": re.compile(r"share|shared"),
}
_WATCH_PARAMETERS = {
    **_SHARE_PARAMETERS,
    "v": _VIDEO_ID,
    "list": re.compile(r"[A-Za-z0-9_-]+"),
    "index": re.compile(r"[0-9]+"),
}


class InvalidYouTubeSource(ValueError):
    """A valid HTTPS URL outside the supported YouTube identity grammar."""


@dataclass(frozen=True, slots=True)
class YouTubeVideo:
    video_id: str = field(repr=False)
    provenance: ClassVar[Literal[SourceProvenance.EXTERNAL_CANDIDATE]] = (
        SourceProvenance.EXTERNAL_CANDIDATE
    )
    execution_eligible: ClassVar[Literal[False]] = False

    def __post_init__(self) -> None:
        if not isinstance(self.video_id, str) or not _VIDEO_ID.fullmatch(self.video_id):
            raise InvalidYouTubeSource("unsupported_youtube_source")

    @property
    def canonical_url(self) -> str:
        return f"https://www.youtube.com/watch?v={self.video_id}"


def validate_youtube_source(url: str) -> YouTubeVideo:
    source = validate_source_url(url)
    watch = source.hostname in _YOUTUBE_HOSTS and source.path == "/watch"
    parameters: dict[str, str] = {}
    if source.query is not None:
        allowed = _WATCH_PARAMETERS if watch else _SHARE_PARAMETERS
        for parameter in source.query.split("&"):
            name, _, value = parameter.partition("=")
            pattern = allowed.get(name)
            if pattern is None or name in parameters or not pattern.fullmatch(value):
                raise InvalidYouTubeSource("unsupported_youtube_source")
            parameters[name] = value
    if watch:
        return YouTubeVideo(parameters.get("v", ""))
    if source.hostname == "youtu.be":
        return YouTubeVideo(source.path.removeprefix("/"))
    if source.hostname in _YOUTUBE_HOSTS and source.path.startswith("/shorts/"):
        return YouTubeVideo(source.path.removeprefix("/shorts/"))
    raise InvalidYouTubeSource("unsupported_youtube_source")
