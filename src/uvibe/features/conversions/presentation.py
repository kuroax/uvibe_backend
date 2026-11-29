"""Local development HTTP contract for the trusted processing workload."""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field
from starlette.background import BackgroundTask
from starlette.concurrency import run_in_threadpool
from starlette.responses import StreamingResponse

from uvibe.features.artifacts.application import ArtifactStorage, InvalidArtifact, chunks
from uvibe.features.conversions.application import (
    CapacityExceeded,
    Conversions,
    IdempotencyConflict,
)
from uvibe.features.conversions.domain import Failure, Job, State

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/conversions", tags=["Conversions"])


class SubmitConversion(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    repetitions: int = Field(default=1, ge=1, le=1024)


class ConversionStatus(BaseModel):
    id: UUID
    state: State
    created_at: datetime
    updated_at: datetime
    failure: Failure | None
    result_url: str | None

    @classmethod
    def from_job(cls, job: Job) -> ConversionStatus:
        return cls(
            id=job.id,
            state=job.state,
            created_at=job.created_at,
            updated_at=job.updated_at,
            failure=job.failure,
            result_url=f"/conversions/{job.id}/result" if job.artifact else None,
        )


def service(request: Request) -> Conversions:
    return Conversions(request.app.state.jobs)


def report(request: Request, event: str, job: Job) -> None:
    logger.info(
        event,
        extra={
            "request_id": request.state.request_id,
            "job_id": job.id,
            "outcome": job.state,
        },
    )


async def lookup(request: Request, job_id: UUID) -> Job:
    job = await service(request).status(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Conversion not found")
    return job


@router.post("", status_code=202)
async def submit(
    request: Request,
    response: Response,
    body: SubmitConversion,
    key: Annotated[
        str,
        Header(
            alias="Idempotency-Key", min_length=1, max_length=128, pattern=r"^[a-zA-Z0-9_.:-]+$"
        ),
    ],
) -> ConversionStatus:
    try:
        job = await service(request).submit(key, body.repetitions)
    except IdempotencyConflict:
        raise HTTPException(
            status_code=409, detail="Idempotency key conflicts with prior request"
        ) from None
    except CapacityExceeded:
        raise HTTPException(status_code=503, detail="Local conversion capacity reached") from None
    report(request, "conversion_submission_accepted", job)
    response.headers["Location"] = f"/conversions/{job.id}"
    return ConversionStatus.from_job(job)


@router.get("/{job_id}")
async def status(request: Request, job_id: UUID) -> ConversionStatus:
    return ConversionStatus.from_job(await lookup(request, job_id))


@router.post("/{job_id}/cancel")
async def cancel(request: Request, job_id: UUID) -> ConversionStatus:
    job = await service(request).cancel(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Conversion not found")
    report(request, "cancellation_resolved", job)
    return ConversionStatus.from_job(job)


@router.get("/{job_id}/result", response_class=StreamingResponse)
async def result(request: Request, job_id: UUID) -> StreamingResponse:
    job = await lookup(request, job_id)
    if job.artifact is None:
        raise HTTPException(status_code=409, detail="Conversion has no committed result")
    storage: ArtifactStorage = request.app.state.storage
    try:
        stream = await run_in_threadpool(storage.open_result, job.artifact)
    except InvalidArtifact:
        logger.error(
            "committed_artifact_unavailable",
            extra={"request_id": request.state.request_id, "job_id": job.id},
        )
        raise HTTPException(status_code=503, detail="Committed result unavailable") from None
    report(request, "artifact_accessed", job)
    return StreamingResponse(
        chunks(stream),
        media_type="application/octet-stream",
        headers={
            "Content-Length": str(job.artifact.size),
            "Content-Disposition": 'attachment; filename="conversion.txt"',
        },
        background=BackgroundTask(stream.close),
    )
