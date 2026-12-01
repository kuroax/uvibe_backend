"""Offline identification of an individual YouTube video URL."""

import re
from dataclasses import dataclass, field
from typing import ClassVar, Literal

from uvibe.features.media_sources import SourceProvenance
from uvibe.features.media_sources.urls import validate_source_url

_YOUTUBE_HOSTS = frozenset({"youtube.com", "www.youtube.com"})
_VIDEO_ID = re.compile(r"[A-Za-z0-9_-]{11}")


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
    if (
        source.hostname in _YOUTUBE_HOSTS
        and source.path == "/watch"
        and source.query is not None
        and source.query.startswith("v=")
    ):
        return YouTubeVideo(source.query[2:])
    if source.query is None:
        if source.hostname == "youtu.be":
            return YouTubeVideo(source.path.removeprefix("/"))
        if source.hostname in _YOUTUBE_HOSTS and source.path.startswith("/shorts/"):
            return YouTubeVideo(source.path.removeprefix("/shorts/"))
    raise InvalidYouTubeSource("unsupported_youtube_source")
