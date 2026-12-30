"""Local YouTube composition for reviewed acquisition and policy-based conversion."""

import asyncio
import fcntl
import hashlib
import logging
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from io import BytesIO
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from fastapi import FastAPI
from psycopg import AsyncConnection
from psycopg.errors import InsufficientPrivilege, UndefinedFunction
from psycopg_pool import AsyncConnectionPool
from pydantic import Field, model_validator
from pydantic_settings import SettingsConfigDict

from uvibe.bootstrap import api, worker
from uvibe.bootstrap.runtime import artifact_storage, healthcheck
from uvibe.bootstrap.youtube_pilot import GuestReceipt, GuestStopped, PilotLimits, YouTubePilot
from uvibe.config import Settings
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.application import (
    Checkpoint,
    DatabaseUnavailable,
    IdempotencyConflict,
    JobStore,
    PreparedResult,
    ProcessingFailed,
    YouTubeUnavailable,
)
from uvibe.features.conversions.domain import (
    Attempt,
    Failure,
    Job,
    Operation,
    SealedMediaRequest,
    Workload,
)
from uvibe.features.conversions.persistence import PostgresJobs
from uvibe.features.conversions.processing import TrustedProcessor
from uvibe.features.media_sources import SealedInput
from uvibe.features.media_sources.acquisition import AcquisitionRejected
from uvibe.features.media_sources.coordinator import AcquisitionCoordinator
from uvibe.features.media_sources.pilot_attempt import (
    DEFAULT_HANDOFF_SECONDS,
    HEADER_BYTES,
    SOCKET,
    YOUTUBE_WEBM_HANDOFF_SECONDS,
    AttemptGrant,
    HandoffReceipt,
    HandoffRejected,
    Outcome,
    producer_wall_seconds,
    read_frame,
)
from uvibe.features.media_sources.scoped import Principal
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.features.media_sources.youtube_pilot import (
    SYNTHETIC_PILOT_HOST,
    PilotNetworkGrant,
    YouTubeAcquisitionPolicy,
    local_pilot_scope,
)
from uvibe.infrastructure.database.acquisitions import PostgresAcquisitions
from uvibe.infrastructure.database.connections import database, translate_database_error
from uvibe.infrastructure.multimedia.client import IsolatedMedia
from uvibe.infrastructure.multimedia.fixtures import open_fixture
from uvibe.infrastructure.quarantine import LocalQuarantine
from uvibe.pilot_media import PilotProcessingProfile

logger = logging.getLogger(__name__)
PROFILE = PilotProcessingProfile.LOCAL_WEBM_4S
QUARANTINE = Path("/quarantine/inputs")


class LocalSettings(Settings):
    model_config = SettingsConfigDict(env_ignore_empty=True)

    youtube_principal: UUID | None = None
    youtube_grants: dict[str, UUID] = Field(default_factory=dict)
    youtube_controlled: bool = False
    youtube_acquisition_only: bool = False
    youtube_live: bool = False
    youtube_acquisition_policy: YouTubeAcquisitionPolicy | None = None

    @property
    def processing_profile(self) -> PilotProcessingProfile:
        if self.youtube_acquisition_policy is YouTubeAcquisitionPolicy.DIRECT_PLAYER_WEBM:
            return PilotProcessingProfile.YOUTUBE_WEBM
        return PROFILE

    @model_validator(mode="after")
    def validate_youtube(self) -> LocalSettings:
        if not self.trusted_jobs or self.environment != "local" or self.youtube_principal is None:
            raise ValueError("YouTube composition requires local workloads")
        if self.youtube_acquisition_policy is not None:
            if (
                not self.youtube_live
                or self.youtube_controlled
                or self.youtube_acquisition_only
                or self.youtube_grants
                or self.artifact_max_bytes != self.processing_profile.limits.output_bytes
            ):
                raise ValueError("invalid policy-based YouTube conversion configuration")
        elif self.youtube_live and (self.youtube_controlled or not self.youtube_acquisition_only):
            raise ValueError("live YouTube requires acquisition-only mode without controlled mode")
        if self.youtube_grants and not (self.youtube_controlled or self.youtube_live):
            raise ValueError("local YouTube grants require an explicit acquisition mode")
        for identity in self.youtube_grants:
            YouTubeVideo(identity)
        return self


@dataclass(frozen=True, slots=True)
class LocalGuest:
    review_id: UUID
    socket: str = SOCKET
    live: bool = False
    processing_profile: PilotProcessingProfile = PROFILE

    provider_method = "yt-dlp"
    runtime = "network-none-local"

    @property
    def limits(self) -> PilotLimits:
        limits = self.processing_profile.limits
        return PilotLimits(
            "webm",
            "opus",
            limits.input_bytes,
            limits.output_bytes,
            limits.media_seconds,
            producer_wall_seconds(self.processing_profile),
        )

    @asynccontextmanager
    async def connection(self, request: bytes) -> AsyncIterator[asyncio.StreamReader]:
        reader, writer = await asyncio.open_unix_connection(self.socket, limit=HEADER_BYTES)
        try:
            writer.write(request)
            await writer.drain()
            yield reader
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    async def barrier(self) -> None:
        timeout = (
            YOUTUBE_WEBM_HANDOFF_SECONDS
            if self.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM
            else DEFAULT_HANDOFF_SECONDS
        )
        async with asyncio.timeout(timeout), self.connection(b"barrier\n") as reader:
            if read_frame(await reader.readline()) != {"outcome": Outcome.OK}:
                raise ValueError("invalid producer barrier")

    @asynccontextmanager
    async def download(
        self, grant: PilotNetworkGrant, conversion_token: UUID, boundary_id: UUID, *, job_id: UUID
    ) -> AsyncIterator[GuestReceipt]:
        if (
            not local_pilot_scope(
                grant.destination_hosts, live=self.live, discover_cdn=grant.discover_cdn
            )
            or grant.review_id != self.review_id
            or not self.limits.compatible(grant)
        ):
            raise AcquisitionRejected("unapproved local producer scope")
        request = AttemptGrant(
            str(grant.acquisition_id),
            str(grant.principal_id),
            str(grant.review_id),
            str(job_id),
            str(conversion_token),
            str(boundary_id),
            grant.video.video_id,
            grant.destination_hosts,
            grant.max_bytes,
            self.limits.media_seconds,
            grant.processing_profile,
            grant.discover_cdn,
        )
        try:
            async with self.connection(request.encode()) as reader:
                fields = read_frame(await reader.readline())
                if fields.get("boundary_id") != str(boundary_id):
                    raise AcquisitionRejected("producer receipt identity mismatch")
                outcome = Outcome(fields.pop("outcome"))
                if outcome != Outcome.OK:
                    raise GuestStopped(outcome)
                receipt = HandoffReceipt.verify(fields, request)
                payload = await reader.readexactly(receipt.size)
                if await reader.read(1) or hashlib.sha256(payload).hexdigest() != receipt.sha256:
                    raise GuestStopped(Outcome.FAILED)
        except HandoffRejected as exc:
            raise GuestStopped(exc.outcome) from None
        except AcquisitionRejected:
            raise
        except ValueError, KeyError, TypeError, asyncio.IncompleteReadError, RecursionError:
            raise AcquisitionRejected("invalid producer response") from None
        with BytesIO(payload) as source:
            yield GuestReceipt(
                boundary_id,
                grant.video,
                receipt.origin,
                receipt.duration,
                receipt.size,
                receipt.sha256,
                source,
                receipt.resource_sha256,
            )


@dataclass
class LocalPilot:
    ledger: PostgresAcquisitions
    quarantine: LocalQuarantine
    settings: LocalSettings
    standard: TrustedProcessor
    media: TrustedProcessor
    gate: asyncio.Lock

    def pilot(self, grant: PilotNetworkGrant) -> YouTubePilot:
        if self.settings.youtube_principal is None:
            raise ValueError("a local principal is required")
        return YouTubePilot(
            self.ledger,
            self.quarantine,
            Principal(self.settings.youtube_principal),
            LocalGuest(
                grant.review_id,
                live=self.settings.youtube_live,
                processing_profile=self.settings.processing_profile,
            ),
            self.media.prepare_media,
            self.settings.processing_profile,
            authorize_execution=partial(self.authorize_execution, grant),
        )

    def authorize_execution(
        self, grant: PilotNetworkGrant, sealed: SealedInput, operation: Operation
    ) -> bool:
        if self.settings.youtube_acquisition_policy is YouTubeAcquisitionPolicy.DIRECT_PLAYER_WEBM:
            return (
                self.configured(grant)
                and sealed.acquisition_id == grant.acquisition_id
                and sealed.principal_id == grant.principal_id == self.settings.youtube_principal
                and sealed.source_id == grant.video.video_id
                and operation is Operation.EXTRACT_MP3
            )
        return (
            not self.settings.youtube_acquisition_only
            and self.settings.youtube_controlled
            and sealed.acquisition_id == self.settings.youtube_grants.get(sealed.source_id)
            and sealed.principal_id == self.settings.youtube_principal
            and sealed.final_origin == f"https://{SYNTHETIC_PILOT_HOST}"
            and operation == Operation.EXTRACT_MP3
        )

    def configured(self, grant: PilotNetworkGrant) -> bool:
        return (
            grant.processing_profile is self.settings.processing_profile
            and (
                self.settings.youtube_live
                or (
                    self.settings.youtube_controlled
                    and self.settings.youtube_grants.get(grant.video.video_id)
                    == grant.acquisition_id
                )
            )
            and local_pilot_scope(
                grant.destination_hosts,
                live=self.settings.youtube_live,
                discover_cdn=grant.discover_cdn,
            )
        )

    async def live_workload(
        self, key: str, video: YouTubeVideo, conn: AsyncConnection[Any], _existing: Workload | None
    ) -> SealedMediaRequest:
        principal = self.settings.youtube_principal
        if principal is None:
            raise YouTubeUnavailable
        try:
            grants = await self.ledger.live_pilot_grants(conn, Principal(principal), video, key)
        except InsufficientPrivilege:
            # The operator enables ledger access during the first registration.
            raise YouTubeUnavailable from None
        for grant in grants:
            if self.configured(grant):
                workload = self.pilot(grant).authorized_workload(grant, video)
                if workload is not None:
                    return workload
        raise YouTubeUnavailable

    async def policy_workload(
        self, video: YouTubeVideo, conn: AsyncConnection[Any], existing: Workload | None
    ) -> SealedMediaRequest:
        principal = self.settings.youtube_principal
        if principal is None:
            raise YouTubeUnavailable
        if existing is not None and not isinstance(existing, SealedMediaRequest):
            raise IdempotencyConflict
        try:
            acquisition_id = await self.ledger.youtube_policy_acquisition(
                conn, Principal(principal), video, existing.acquisition_id if existing else None
            )
        except InsufficientPrivilege, UndefinedFunction:
            raise YouTubeUnavailable from None
        if acquisition_id is None:
            raise IdempotencyConflict
        return SealedMediaRequest(Operation.EXTRACT_MP3, acquisition_id)

    async def submit(self, jobs: PostgresJobs, key: str, video: YouTubeVideo) -> Job:
        if self.settings.youtube_acquisition_policy is not None:
            return await jobs.submit_resolved(key, partial(self.policy_workload, video))
        if self.settings.youtube_live:
            return await jobs.submit_resolved(key, partial(self.live_workload, key, video))
        acquisition_id = self.settings.youtube_grants.get(video.video_id)
        if acquisition_id is not None:
            async with translate_database_error():
                grant = await self.ledger.pilot_grant(acquisition_id)
                if grant is not None and self.configured(grant):
                    return await self.pilot(grant).submit(jobs, acquisition_id, key, video)
        raise YouTubeUnavailable

    async def prepare(self, attempt: Attempt, checkpoint: Checkpoint) -> PreparedResult | None:
        if not isinstance(attempt.workload, SealedMediaRequest):
            return await self.standard.prepare(attempt, checkpoint)
        async with self.gate, translate_database_error():
            grant = await self.ledger.pilot_grant(attempt.workload.acquisition_id)
            if grant is None:
                if self.settings.youtube_principal is None:
                    raise ProcessingFailed(Failure.UNSUPPORTED)
                denial = await self.ledger.pilot_denial(
                    attempt.workload.acquisition_id, Principal(self.settings.youtube_principal)
                )
                raise ProcessingFailed(Failure(denial) if denial else Failure.UNSUPPORTED)
            if not self.configured(grant):
                raise ProcessingFailed(Failure.UNSUPPORTED)
            return await self.pilot(grant).prepare(attempt, checkpoint)

    async def reconcile(self) -> None:
        while True:
            async with self.gate:
                try:
                    # One Worker owns this volume. The barrier joins any child left by
                    # its previous connection before cleanup can release reservations.
                    await LocalGuest(
                        UUID(int=0), processing_profile=self.settings.processing_profile
                    ).barrier()
                    async with translate_database_error():
                        with self.quarantine.access() as files:
                            await self.ledger.confirm_local_producer_idle(
                                files.boundary_id, self.settings.processing_profile
                            )
                        await AcquisitionCoordinator(self.ledger, self.quarantine).reconcile()
                except DatabaseUnavailable, OSError, TimeoutError, ValueError:
                    logger.warning("local_producer_reconciliation_deferred")
            await asyncio.sleep(2)


def compose(
    settings: LocalSettings, pool: AsyncConnectionPool, storage: PrivateStorage
) -> LocalPilot:
    profile = settings.processing_profile
    return LocalPilot(
        PostgresAcquisitions(pool, partial_retention_seconds=0),
        LocalQuarantine(QUARANTINE, profile),
        settings,
        TrustedProcessor(
            storage,
            settings.execution_seconds,
            settings.storage_headroom_bytes,
            IsolatedMedia(),
            open_fixture,
        ),
        TrustedProcessor(
            storage,
            settings.execution_seconds,
            settings.storage_headroom_bytes,
            IsolatedMedia(processing_profile=profile),
            open_fixture,
        ),
        asyncio.Lock(),
    )


def create_app() -> FastAPI:
    settings = LocalSettings()

    async def submit(jobs: JobStore, key: str, video: YouTubeVideo) -> Job:
        if not isinstance(jobs, PostgresJobs):
            raise YouTubeUnavailable
        return await compose(settings, jobs.pool, artifact_storage(settings)).submit(
            jobs, key, video
        )

    return api.create_app(settings, youtube_admission=submit)


@asynccontextmanager
async def local_processor(
    settings: Settings, pool: AsyncConnectionPool, storage: PrivateStorage
) -> AsyncIterator[LocalPilot]:
    if not isinstance(settings, LocalSettings):
        raise TypeError("local worker settings required")
    with (QUARANTINE.parent / "worker.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        pilot = compose(settings, pool, storage)
        if not QUARANTINE.exists():
            pilot.quarantine.provision()
        task = asyncio.create_task(pilot.reconcile())
        try:
            yield pilot
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


async def authorize(
    settings: LocalSettings,
    video: str,
    review: UUID,
    hosts: tuple[str, ...] = (),
    *,
    discover_cdn: bool = False,
) -> UUID:
    identity = YouTubeVideo(video)
    if settings.youtube_controlled and not hosts and not discover_cdn:
        hosts = (SYNTHETIC_PILOT_HOST,)
    if (
        not (settings.youtube_controlled or settings.youtube_live)
        or settings.youtube_acquisition_policy is not None
        or settings.youtube_principal is None
        or not local_pilot_scope(hosts, live=settings.youtube_live, discover_cdn=discover_cdn)
    ):
        raise ValueError("unapproved local YouTube grant scope")
    now = datetime.now(UTC)
    grant = PilotNetworkGrant(
        uuid4() if settings.youtube_live else settings.youtube_grants[identity.video_id],
        settings.youtube_principal,
        identity,
        review,
        hosts,
        PROFILE.limits.input_bytes,
        now,
        now + timedelta(minutes=10),
        PROFILE,
        discover_cdn,
    )
    async with database(settings, "uvibe_migrator") as pool:
        async with pool.connection() as conn:
            await conn.execute("GRANT SELECT ON uvibe.acquisitions TO uvibe_api")
            await conn.execute("GRANT SELECT, UPDATE ON uvibe.acquisitions TO uvibe_worker")
        await PostgresAcquisitions(pool).register_pilot(grant)
    return grant.acquisition_id


def main() -> None:
    if sys.argv[1:] == ["health"]:
        healthcheck()
        return
    settings = LocalSettings()
    if len(sys.argv) >= 4 and sys.argv[1] == "authorize":
        destinations = tuple(sys.argv[4:])
        discover_cdn = destinations == ("--discover-cdn",)
        acquisition = asyncio.run(
            authorize(
                settings,
                sys.argv[2],
                UUID(sys.argv[3]),
                () if discover_cdn else destinations,
                discover_cdn=discover_cdn,
            )
        )
        if settings.youtube_live:
            print(acquisition)
    elif sys.argv[1:] == ["worker"]:
        asyncio.run(worker.run(settings, processor_factory=local_processor))
    else:
        raise SystemExit("expected worker, health or authorize")


if __name__ == "__main__":
    main()
