"""Explicit local composition for the single-source SampleCut pilot."""

import asyncio
import sys

from fastapi import FastAPI

from uvibe.bootstrap import api, maintenance, worker
from uvibe.config import Settings
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.application import JobStore, YouTubeUnavailable
from uvibe.features.conversions.domain import Job, YouTubeMediaRequest
from uvibe.features.conversions.samplecut import (
    LENGTH_TOLERANCE,
    MAX_MP3_BYTES,
    MEDIA_SECONDS,
    VIDEO_ID,
    SampleCutProcessor,
)
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.infrastructure.multimedia.client import IsolatedMedia
from uvibe.infrastructure.observability.logging import configure_logging
from uvibe.infrastructure.samplecut import SampleCut


def pilot_settings() -> Settings:
    settings = Settings()
    if not settings.trusted_jobs or settings.max_reserved_bytes < 2 * MAX_MP3_BYTES:
        raise ValueError("the SampleCut pilot requires local mode and its storage reservation")
    return settings.model_copy(update={"max_attempts": 1})


async def admit(store: JobStore, key: str, video: YouTubeVideo) -> Job:
    if video.video_id != VIDEO_ID:
        raise YouTubeUnavailable
    return await store.submit(key, YouTubeMediaRequest(video.video_id))


def create_app() -> FastAPI:
    settings = pilot_settings()
    storage = PrivateStorage(settings.storage_root, max_artifact_bytes=MAX_MP3_BYTES)
    return api.create_app(settings, storage=storage, youtube_admission=admit)


def main() -> None:
    settings = pilot_settings()
    configure_logging(settings.log_level)
    storage = PrivateStorage(settings.storage_root, max_artifact_bytes=MAX_MP3_BYTES)
    if sys.argv[1:] == ["maintenance"]:
        asyncio.run(maintenance.run(settings, "once", None, storage=storage))
    elif sys.argv[1:] == ["worker"]:
        processor = SampleCutProcessor(
            storage,
            SampleCut().acquire,
            IsolatedMedia(
                mp3_validation_bytes=MAX_MP3_BYTES,
                mp3_validation_seconds=MEDIA_SECONDS + LENGTH_TOLERANCE,
            ),
            settings.execution_seconds,
            settings.storage_headroom_bytes,
        )
        asyncio.run(worker.run(settings, storage=storage, processor=processor, wait=False))
    else:
        raise SystemExit("expected worker or maintenance")


if __name__ == "__main__":
    main()
