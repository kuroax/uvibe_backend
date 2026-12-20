"""Local development HTTP contract for the trusted processing workload."""

from __future__ import annotations

import logging
from asyncio import timeout
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, Field, field_validator
from starlette.responses import StreamingResponse
from starlette.types import Receive, Scope, Send

from uvibe.features.artifacts.application import ArtifactStorage, InvalidArtifact, chunks
from uvibe.features.conversions.application import (
    CapacityExceeded,
    Conversions,
    Download,
    IdempotencyConflict,
    ResultExpired,
    ResultPending,
    YouTubeUnavailable,
)
from uvibe.features.conversions.domain import Failure, Fixture, Job, MediaRequest, Operation, State
from uvibe.features.media_sources.youtube import YouTubeVideo, validate_youtube_source

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/conversions", tags=["Conversions"])
DOWNLOAD_TIMEOUT_SECONDS = 30
type SubmitYouTube = Callable[[str, YouTubeVideo], Awaitable[Job]]


class SubmitConversion(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    repetitions: int = Field(default=1, ge=1, le=1024)


class SubmitMediaConversion(BaseModel):
    model_config = ConfigDict(extra="forbid")
    fixture: Fixture
    operation: Operation


class SubmitYouTubeConversion(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    operation: Literal["extract-mp3"]
    url: str = Field(repr=False)

    @field_validator("url")
    @classmethod
    def canonical_url(cls, url: str) -> str:
        return validate_youtube_source(url).canonical_url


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
            result_url=f"/conversions/{job.id}/result" if job.result_available else None,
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


@router.post("", status_code=202, responses={503: {"description": "Conversion unavailable"}})
async def submit(
    request: Request,
    response: Response,
    body: SubmitConversion | SubmitMediaConversion | SubmitYouTubeConversion,
    key: Annotated[
        str,
        Header(
            alias="Idempotency-Key", min_length=1, max_length=128, pattern=r"^[a-zA-Z0-9_.:-]+$"
        ),
    ],
) -> ConversionStatus:
    try:
        if isinstance(body, SubmitYouTubeConversion):
            submit_youtube: SubmitYouTube | None = getattr(
                request.app.state, "submit_youtube", None
            )
            if submit_youtube is None:
                raise YouTubeUnavailable
            job = await submit_youtube(key, validate_youtube_source(body.url))
        else:
            if getattr(request.app.state, "youtube_only", False):
                raise HTTPException(status_code=422, detail="YouTube URL required")
            workload = (
                body.repetitions
                if isinstance(body, SubmitConversion)
                else MediaRequest(body.operation, body.fixture)
            )
            job = await service(request).submit(key, workload)
    except YouTubeUnavailable:
        raise HTTPException(status_code=503, detail="YouTube acquisition unavailable") from None
    except IdempotencyConflict:
        raise HTTPException(
            status_code=409, detail="Idempotency key conflicts with prior request"
        ) from None
    except CapacityExceeded:
        raise HTTPException(
            status_code=503,
            detail="Local conversion capacity unavailable",
            headers={"Retry-After": "5"},
        ) from None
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


class ArtifactResponse(StreamingResponse):
    def __init__(self, download: Download) -> None:
        self.stream = download.stream
        match download.operation:
            case Operation.EXTRACT_MP3 | Operation.WAV_TO_MP3:
                media_type, extension = "audio/mpeg", "mp3"
            case Operation.REMUX_MP4 | Operation.TRANSCODE_MP4:
                media_type, extension = "video/mp4", "mp4"
            case None:
                media_type, extension = "application/octet-stream", "txt"
        headers = {
            "Content-Length": str(download.artifact.size),
            "Content-Disposition": f'attachment; filename="conversion.{extension}"',
        }
        if download.expires_at is not None:
            expires_at = download.expires_at.astimezone(UTC).isoformat()
            headers["Uvibe-Result-Expires-At"] = expires_at.removesuffix("+00:00") + "Z"
        super().__init__(chunks(self.stream), media_type=media_type, headers=headers)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            async with timeout(DOWNLOAD_TIMEOUT_SECONDS):
                await super().__call__(scope, receive, send)
        finally:
            self.stream.close()


@router.get("/{job_id}/result", response_class=StreamingResponse)
async def result(request: Request, job_id: UUID) -> ArtifactResponse:
    storage: ArtifactStorage = request.app.state.storage
    try:
        download = await service(request).result(job_id, storage.open_result)
    except ResultPending:
        raise HTTPException(status_code=409, detail="Conversion has no committed result") from None
    except ResultExpired:
        raise HTTPException(status_code=410, detail="Conversion result expired") from None
    except InvalidArtifact:
        logger.error(
            "committed_artifact_unavailable",
            extra={"request_id": request.state.request_id, "job_id": job_id},
        )
        raise HTTPException(status_code=503, detail="Committed result unavailable") from None
    if download is None:
        raise HTTPException(status_code=404, detail="Conversion not found")
    logger.info(
        "artifact_accessed",
        extra={
            "request_id": request.state.request_id,
            "job_id": job_id,
            "artifact_id": download.artifact.id,
            "artifact_bytes": download.artifact.size,
        },
    )
    return ArtifactResponse(download)
