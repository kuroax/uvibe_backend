"""Deterministic processing and publication barriers for the real local Worker."""

import asyncio
import errno
from contextlib import AbstractContextManager
from dataclasses import replace
from unittest.mock import patch

from uvibe.bootstrap.runtime import HEALTH
from uvibe.bootstrap.worker import run
from uvibe.bootstrap.youtube_local import LocalSettings, local_processor
from uvibe.features.conversions.application import Checkpoint, PreparedResult
from uvibe.features.conversions.domain import Attempt, Operation, SealedMediaRequest
from uvibe.features.conversions.persistence import PostgresJobs
from uvibe.features.conversions.processing import TrustedProcessor
from uvibe.pilot_media import PilotProcessingProfile

publish = PostgresJobs.publish
prepare_media = TrustedProcessor.prepare_media


async def barrier(phase: str, identity: object) -> None:
    HEALTH.with_name(f"{phase}-{identity}").touch()
    async with asyncio.timeout(12):
        while not HEALTH.with_name(f"release-{phase}-{identity}").exists():
            await asyncio.sleep(0.02)


def unavailable_storage() -> None:
    raise OSError(errno.ENOSPC, "controlled storage failure")


async def verify(settings: LocalSettings) -> None:
    async def pause_publish(store: PostgresJobs, attempt: Attempt, result: PreparedResult) -> bool:
        if isinstance(attempt.workload, SealedMediaRequest):
            identity = attempt.workload.acquisition_id
            await barrier("publish", identity)
            if (
                identity == settings.youtube_grants.get("RetryTest01")
                and attempt.dispatch.generation == 1
            ):
                result = replace(result, install=unavailable_storage)
        return await publish(store, attempt, result)

    async def pause_media(
        processor: TrustedProcessor,
        attempt: Attempt,
        operation: Operation,
        input_file: AbstractContextManager[int],
        checkpoint: Checkpoint,
        *,
        pilot_webm: bool = False,
        processing_profile: PilotProcessingProfile | None = None,
    ) -> PreparedResult | None:
        workload = attempt.workload
        if isinstance(
            workload, SealedMediaRequest
        ) and workload.acquisition_id == settings.youtube_grants.get("MediaGate01"):
            await barrier("media", workload.acquisition_id)
        return await prepare_media(
            processor,
            attempt,
            operation,
            input_file,
            checkpoint,
            pilot_webm=pilot_webm,
            processing_profile=processing_profile,
        )

    with (
        patch.object(PostgresJobs, "publish", pause_publish),
        patch.object(TrustedProcessor, "prepare_media", pause_media),
    ):
        await run(settings, processor_factory=local_processor)


if __name__ == "__main__":
    asyncio.run(verify(LocalSettings()))
