"""Use cases and execution ports for durable conversions."""

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import BinaryIO, Protocol
from uuid import UUID

from uvibe.features.artifacts.application import Artifact, InvalidArtifact
from uvibe.features.conversions.domain import (
    Attempt,
    Dispatch,
    Failure,
    Job,
    MediaRequest,
    Operation,
    SealedMediaRequest,
    Workload,
)
from uvibe.features.media_sources import Fixture, SealedInput

logger = logging.getLogger(__name__)
Checkpoint = Callable[[], Awaitable[bool]]
Install = Callable[[], None]
OpenArtifact = Callable[[Artifact], BinaryIO]


class IdempotencyConflict(Exception):
    pass


class CapacityExceeded(Exception):
    pass


class YouTubeUnavailable(Exception):
    pass


class DatabaseUnavailable(Exception):
    pass


class ResultPending(Exception):
    pass


class ResultExpired(Exception):
    pass


@dataclass(frozen=True)
class Download:
    artifact: Artifact
    stream: BinaryIO
    operation: Operation | None = None
    expires_at: datetime | None = None


@dataclass(frozen=True)
class PreparedResult:
    metadata: Artifact
    install: Install
    sealed_input: SealedInput | None = None


class ProcessingFailed(Exception):
    def __init__(self, failure: Failure) -> None:
        self.failure = failure


class ExecutionUnconfirmed(ProcessingFailed):
    """Execution ended locally without a receipt from the remote execution boundary."""


def require_trusted_workload(workload: object) -> None:
    if isinstance(workload, MediaRequest):
        if isinstance(workload.fixture, Fixture) and isinstance(workload.operation, Operation):
            return
    elif type(workload) is int and 1 <= workload <= 1024:
        return
    raise ProcessingFailed(Failure.UNSUPPORTED)


class JobStore(Protocol):
    async def submit(self, key: str, workload: Workload) -> Job: ...
    async def get(self, job_id: UUID) -> Job | None: ...
    async def open_result(self, job_id: UUID, opener: OpenArtifact) -> Download | None: ...
    async def cancel(self, job_id: UUID) -> Job | None: ...
    async def claim(self, dispatch: Dispatch, boundary: UUID) -> Attempt | None: ...
    async def renew(self, attempt: Attempt) -> bool: ...
    async def fail(self, attempt: Attempt, failure: Failure, *, retryable: bool) -> bool: ...
    async def publish(self, attempt: Attempt, result: PreparedResult) -> bool: ...
    async def exited(self, attempt: Attempt) -> None: ...


class Processor(Protocol):
    async def prepare(self, attempt: Attempt, checkpoint: Checkpoint) -> PreparedResult | None: ...


@dataclass
class Conversions:
    store: JobStore

    async def submit(self, key: str, workload: Workload) -> Job:
        require_trusted_workload(workload)
        return await self.store.submit(key, workload)

    async def status(self, job_id: UUID) -> Job | None:
        return await self.store.get(job_id)

    async def cancel(self, job_id: UUID) -> Job | None:
        return await self.store.cancel(job_id)

    async def result(self, job_id: UUID, opener: OpenArtifact) -> Download | None:
        return await self.store.open_result(job_id, opener)


@dataclass
class ExecuteConversion:
    store: JobStore
    processor: Processor
    boundary: UUID

    async def run(self, dispatch: Dispatch) -> None:
        fields = {"job_id": dispatch.job_id, "generation": dispatch.generation}
        attempt = await self.store.claim(dispatch, self.boundary)
        if attempt is None:
            logger.info("claim_rejected", extra=fields)
            return
        logger.info("attempt_claimed", extra=fields)

        async def checkpoint() -> bool:
            return await self.store.renew(attempt)

        can_record_exit = True
        try:
            result = await self.processor.prepare(attempt, checkpoint)
            if result is not None:
                applied = await self.store.publish(attempt, result)
                logger.info(
                    "publication_committed" if applied else "publication_revoked",
                    extra={
                        **fields,
                        "artifact_id": result.metadata.id,
                        "artifact_bytes": result.metadata.size,
                    },
                )
        except (InvalidArtifact, OSError, ProcessingFailed) as exc:
            if isinstance(exc, ExecutionUnconfirmed):
                can_record_exit = False
                logger.warning("execution_exit_unconfirmed", extra=fields)
            match exc:
                case InvalidArtifact():
                    failure = Failure.INTEGRITY
                case OSError():
                    failure = Failure.STORAGE
                case ProcessingFailed():
                    failure = exc.failure
            retryable = failure in {Failure.STORAGE, Failure.PROCESS}
            if isinstance(attempt.workload, SealedMediaRequest):
                # Reuse the sealed input for a transient local storage failure only.
                retryable = can_record_exit and failure == Failure.STORAGE
            applied = await self.store.fail(attempt, failure, retryable=retryable)
            logger.warning(
                "attempt_failed" if applied else "failure_revoked",
                extra={
                    **fields,
                    "artifact_id": attempt.artifact_id,
                    "outcome": failure,
                    "storage_errno": exc.errno if isinstance(exc, OSError) else None,
                },
            )
        except DatabaseUnavailable:
            logger.warning("attempt_database_unavailable", extra=fields)
        except BaseException:
            can_record_exit = False
            raise
        finally:
            if can_record_exit:
                try:
                    await self.store.exited(attempt)
                except DatabaseUnavailable:
                    logger.warning("exit_receipt_unavailable", extra=fields)
