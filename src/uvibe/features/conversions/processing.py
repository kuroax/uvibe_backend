"""Wire the fixed local operation to supervision and protected storage."""

import hashlib
import logging
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from time import monotonic

from uvibe.features.artifacts.application import (
    ATTEMPT_BYTES,
    MAX_ARTIFACT_BYTES,
    Artifact,
    ArtifactStorage,
    chunks,
)
from uvibe.features.conversions.application import (
    Checkpoint,
    PreparedResult,
    ProcessingFailed,
    require_trusted_workload,
)
from uvibe.features.conversions.domain import (
    Attempt,
    Failure,
    Fixture,
    MediaRequest,
    Operation,
    SealedMediaRequest,
)
from uvibe.features.conversions.media import (
    DURATION_TOLERANCE,
    INPUT_FORMAT,
    MAX_MEDIA_SECONDS,
    Container,
    MediaEngine,
    MediaInspectionError,
    plan_operation,
    plan_pilot_webm,
    require_supported_source,
    verify_media,
)
from uvibe.features.conversions.trusted_operation import BLOCK, OUTPUT_ERROR
from uvibe.infrastructure.processes import observe_checkpoint, supervise
from uvibe.pilot_media import PilotProcessingProfile

logger = logging.getLogger(__name__)
OpenFixture = Callable[[Fixture], AbstractContextManager[int]]


@dataclass
class TrustedProcessor:
    storage: ArtifactStorage
    deadline_seconds: int
    storage_headroom_bytes: int
    media: MediaEngine
    open_fixture: OpenFixture

    async def prepare(self, attempt: Attempt, checkpoint: Checkpoint) -> PreparedResult | None:
        require_trusted_workload(attempt.workload)
        if not await observe_checkpoint(checkpoint):
            logger.warning(
                "processing_authority_unavailable", extra={"job_id": attempt.dispatch.job_id}
            )
            return None
        if isinstance(attempt.workload, MediaRequest):
            request = attempt.workload
            require_supported_source(request)
            return await self.prepare_media(
                attempt, request.operation, self.open_fixture(request.fixture), checkpoint
            )
        if not isinstance(attempt.workload, int):
            raise ProcessingFailed(Failure.UNSUPPORTED)
        repetitions = attempt.workload
        payload = BLOCK * repetitions
        artifact = Artifact(attempt.artifact_id, len(payload), hashlib.sha256(payload).hexdigest())
        started = monotonic()
        self.storage.require_space(ATTEMPT_BYTES, 4, self.storage_headroom_bytes)
        with self.storage.output(artifact.id) as fd:
            result = await supervise(
                Path(__file__).with_name("trusted_operation.py"),
                (str(repetitions), str(MAX_ARTIFACT_BYTES)),
                fd,
                checkpoint,
                self.deadline_seconds,
            )
        logger.info(
            "process_exited",
            extra={
                "job_id": attempt.dispatch.job_id,
                "generation": attempt.dispatch.generation,
                "duration_ms": round((monotonic() - started) * 1000),
                "outcome": result.reason,
                "forced": result.forced,
            },
        )
        if result.reason == "authority_lost":
            return None
        if result.reason == "deadline":
            raise ProcessingFailed(Failure.DEADLINE)
        if result.returncode == OUTPUT_ERROR:
            raise ProcessingFailed(Failure.STORAGE)
        if result.returncode:
            raise ProcessingFailed(Failure.PROCESS)
        self.storage.require_space(artifact.size, 1, self.storage_headroom_bytes)
        self.storage.prepare(artifact)
        return PreparedResult(artifact, partial(self.storage.install, artifact.id))

    async def prepare_media(
        self,
        attempt: Attempt,
        operation: Operation,
        input_file: AbstractContextManager[int],
        checkpoint: Checkpoint,
        *,
        pilot_webm: bool = False,
        processing_profile: PilotProcessingProfile | None = None,
    ) -> PreparedResult | None:
        if processing_profile is not None and not pilot_webm:
            raise ProcessingFailed(Failure.UNSUPPORTED)
        if pilot_webm and (
            operation != Operation.EXTRACT_MP3
            or not isinstance(attempt.workload, SealedMediaRequest)
        ):
            raise ProcessingFailed(Failure.UNSUPPORTED)
        limits = processing_profile.limits if processing_profile is not None else None
        output_limit = limits.output_bytes if limits is not None else MAX_ARTIFACT_BYTES
        duration_limit = limits.media_seconds if limits is not None else MAX_MEDIA_SECONDS
        started = monotonic()
        deadline = started + self.deadline_seconds
        artifact_id = attempt.artifact_id
        try:
            with input_file as source:
                container = Container.WEBM if pilot_webm else INPUT_FORMAT[operation]
                inspection = await self.media.inspect(source, container, checkpoint, deadline)
                if inspection is None:
                    return None
                plan = (
                    plan_pilot_webm(
                        inspection,
                        max_seconds=duration_limit,
                        max_channels=limits.max_input_channels if limits else 1,
                    )
                    if pilot_webm
                    else plan_operation(operation, inspection)
                )
                self.storage.require_space(2 * output_limit, 4, self.storage_headroom_bytes)
                with self.storage.output(artifact_id) as output:
                    if not await self.media.convert(source, output, plan, checkpoint, deadline):
                        return None
        except MediaInspectionError:
            if pilot_webm:
                raise ProcessingFailed(Failure.UNSUPPORTED) from None
            # Inspection of approved input failed in the execution adapter.
            raise ProcessingFailed(Failure.PROCESS) from None

        with self.storage.candidate(artifact_id) as reader:
            size = reader.seek(0, 2)
            if size > output_limit:
                raise ProcessingFailed(Failure.RESOURCE)
            if size <= 0:
                raise ProcessingFailed(Failure.INTEGRITY)
            fd = reader.fileno()
            try:
                generated = await self.media.inspect(fd, plan.target, checkpoint, deadline)
            except MediaInspectionError:
                raise ProcessingFailed(Failure.INTEGRITY) from None
            if generated is None:
                return None
            verify_media(plan, generated)
            decoded = await self.media.decode(fd, plan.target, checkpoint, deadline)
            if decoded is None:
                return None
            if abs(decoded - plan.duration) > DURATION_TOLERANCE:
                raise ProcessingFailed(Failure.INTEGRITY)
            reader.seek(0)
            digest = hashlib.sha256()
            for chunk in chunks(reader):
                digest.update(chunk)
        artifact = Artifact(artifact_id, size, digest.hexdigest())
        if not await observe_checkpoint(checkpoint):
            return None
        if monotonic() >= deadline:
            raise ProcessingFailed(Failure.DEADLINE)
        self.storage.require_space(size, 1, self.storage_headroom_bytes)
        self.storage.prepare(artifact)
        logger.info(
            "multimedia_verified",
            extra={
                "job_id": attempt.dispatch.job_id,
                "generation": attempt.dispatch.generation,
                "duration_ms": round((monotonic() - started) * 1000),
                "outcome": operation,
                "artifact_bytes": artifact.size,
            },
        )
        return PreparedResult(artifact, partial(self.storage.install, artifact.id))
