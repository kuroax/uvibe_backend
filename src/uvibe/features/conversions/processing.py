"""Wire the fixed local operation to supervision and protected storage."""

import hashlib
import logging
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from time import monotonic

from uvibe.features.artifacts.application import MAX_ARTIFACT_BYTES, Artifact, ArtifactStorage
from uvibe.features.conversions.application import (
    Checkpoint,
    PreparedResult,
    ProcessingFailed,
)
from uvibe.features.conversions.domain import Attempt, Failure
from uvibe.features.conversions.trusted_operation import BLOCK
from uvibe.infrastructure.processes import observe_checkpoint, supervise

logger = logging.getLogger(__name__)


@dataclass
class TrustedProcessor:
    storage: ArtifactStorage
    deadline_seconds: int

    async def prepare(self, attempt: Attempt, checkpoint: Checkpoint) -> PreparedResult | None:
        if not await observe_checkpoint(checkpoint):
            logger.warning(
                "processing_authority_unavailable", extra={"job_id": attempt.dispatch.job_id}
            )
            return None
        payload = BLOCK * attempt.repetitions
        artifact = Artifact(attempt.artifact_id, len(payload), hashlib.sha256(payload).hexdigest())
        started = monotonic()
        with self.storage.output(artifact.id) as fd:
            result = await supervise(
                Path(__file__).with_name("trusted_operation.py"),
                (str(attempt.repetitions), str(MAX_ARTIFACT_BYTES)),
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
        if result.returncode:
            raise ProcessingFailed(Failure.PROCESS)
        self.storage.prepare(artifact)
        return PreparedResult(artifact, partial(self.storage.install, artifact.id))
