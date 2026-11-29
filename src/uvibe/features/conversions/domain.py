"""Business lifecycle and the authority carried by a claimed attempt."""

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from uvibe.features.artifacts.application import Artifact


class State(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    RETRYABLE = "retryable"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


class Failure(StrEnum):
    PROCESS = "process_failed"
    DEADLINE = "deadline_exceeded"
    STORAGE = "storage_unavailable"
    INTEGRITY = "invalid_output"
    STALLED = "attempt_stalled"
    DISPATCH = "dispatch_unavailable"


@dataclass(frozen=True)
class Job:
    id: UUID
    state: State
    created_at: datetime
    updated_at: datetime
    failure: Failure | None
    artifact: Artifact | None
    result_available: bool


@dataclass(frozen=True)
class Dispatch:
    job_id: UUID
    generation: int
    queue_id: int


@dataclass(frozen=True)
class Attempt:
    dispatch: Dispatch
    token: UUID
    artifact_id: UUID
    repetitions: int


def recovery_reason(
    state: State, failure: Failure | None, dispatch_phase: str, queue_stalled: bool
) -> Failure | None:
    if state == State.RETRYABLE:
        return failure
    if dispatch_phase in {"missing", "settled"}:
        return Failure.DISPATCH
    if state == State.RUNNING or queue_stalled:
        return Failure.STALLED
    return None
