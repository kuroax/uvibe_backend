"""Explicit local composition for the allowlisted SampleCut pilot."""

import asyncio
import sys
from collections.abc import Mapping
from functools import partial
from typing import Annotated

from fastapi import FastAPI
from pydantic import Field, field_validator

from uvibe.bootstrap import api, maintenance, worker
from uvibe.config import Settings
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.application import JobStore, YouTubeUnavailable
from uvibe.features.conversions.domain import Job, YouTubeMediaRequest
from uvibe.features.conversions.samplecut import (
    LENGTH_TOLERANCE,
    MAX_EXPECTED_SECONDS,
    MAX_MP3_BYTES,
    SampleCutProcessor,
)
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.infrastructure.multimedia.client import IsolatedMedia
from uvibe.infrastructure.observability.logging import configure_logging
from uvibe.infrastructure.samplecut import SampleCut


class SampleCutSettings(Settings):
    samplecut_sources: dict[
        str, Annotated[int, Field(strict=True, gt=0, le=MAX_EXPECTED_SECONDS)]
    ] = Field(default_factory=lambda: {"0qyR7CCOY_w": 285}, min_length=1)

    @field_validator("samplecut_sources")
    @classmethod
    def canonical_ids(cls, sources: dict[str, int]) -> dict[str, int]:
        for video_id in sources:
            YouTubeVideo(video_id)
        return sources


def pilot_settings() -> SampleCutSettings:
    settings = SampleCutSettings()
    if not settings.trusted_jobs or settings.max_reserved_bytes < 2 * MAX_MP3_BYTES:
        raise ValueError("the SampleCut pilot requires local mode and its storage reservation")
    return settings.model_copy(update={"max_attempts": 1})


async def admit(sources: Mapping[str, int], store: JobStore, key: str, video: YouTubeVideo) -> Job:
    if video.video_id not in sources:
        raise YouTubeUnavailable
    return await store.submit(key, YouTubeMediaRequest(video.video_id))


def create_app() -> FastAPI:
    settings = pilot_settings()
    storage = PrivateStorage(settings.storage_root, max_artifact_bytes=MAX_MP3_BYTES)
    return api.create_app(
        settings, storage=storage, youtube_admission=partial(admit, settings.samplecut_sources)
    )


def processor(
    settings: SampleCutSettings, storage: PrivateStorage, provider: SampleCut
) -> SampleCutProcessor:
    return SampleCutProcessor(
        storage,
        provider.acquire,
        IsolatedMedia(
            mp3_validation_bytes=MAX_MP3_BYTES,
            mp3_validation_seconds=MAX_EXPECTED_SECONDS + LENGTH_TOLERANCE,
        ),
        settings.samplecut_sources,
        settings.execution_seconds,
        settings.storage_headroom_bytes,
    )


def main() -> None:
    settings = pilot_settings()
    configure_logging(settings.log_level)
    storage = PrivateStorage(settings.storage_root, max_artifact_bytes=MAX_MP3_BYTES)
    if sys.argv[1:] == ["maintenance"] or sys.argv[1:] == ["maintenance", "once"]:
        action = "once" if sys.argv[-1] == "once" else "run"
        asyncio.run(maintenance.run(settings, action, None, storage=storage))
    elif sys.argv[1:] == ["worker"]:
        asyncio.run(
            worker.run(
                settings, storage=storage, processor=processor(settings, storage, SampleCut())
            )
        )
    else:
        raise SystemExit("expected worker, maintenance, or maintenance once")


if __name__ == "__main__":
    main()
