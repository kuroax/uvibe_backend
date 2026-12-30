"""Explicit pilot composition. Standard API and Worker startup never import it."""

import asyncio
import re
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, AbstractContextManager, asynccontextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from tempfile import TemporaryFile
from typing import BinaryIO, Protocol
from uuid import UUID, uuid4

from uvibe.features.artifacts.application import MAX_ARTIFACT_BYTES
from uvibe.features.conversions.application import (
    Checkpoint,
    DatabaseUnavailable,
    ExecutionUnconfirmed,
    JobStore,
    PreparedResult,
    ProcessingFailed,
    YouTubeUnavailable,
)
from uvibe.features.conversions.domain import Attempt, Failure, Job, Operation, SealedMediaRequest
from uvibe.features.conversions.media import MAX_MEDIA_SECONDS
from uvibe.features.media_sources import SealedInput
from uvibe.features.media_sources.acquisition import AcquisitionRejected
from uvibe.features.media_sources.coordinator import InvalidQuarantineInput, Receipt
from uvibe.features.media_sources.pilot_attempt import (
    HEADER_BYTES,
    YOUTUBE_WEBM_HANDOFF_SECONDS,
    YOUTUBE_WEBM_PRODUCER_WALL_SECONDS,
    AttemptGrant,
    HandoffReceipt,
    HandoffRejected,
    Outcome,
    read_frame,
)
from uvibe.features.media_sources.scoped import Principal
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.features.media_sources.youtube_pilot import PilotNetworkGrant
from uvibe.infrastructure.database.acquisitions import PostgresAcquisitions
from uvibe.infrastructure.database.connections import translate_database_error
from uvibe.infrastructure.multimedia.protocol import MAX_INPUT_BYTES
from uvibe.infrastructure.processes import supervise_command
from uvibe.infrastructure.quarantine import LocalInputs, LocalQuarantine
from uvibe.pilot_media import PilotProcessingProfile

_TRANSFER_FAILURES = {
    Outcome.RESOURCE: Failure.RESOURCE,
    Outcome.DEADLINE: Failure.DEADLINE,
}
_POLICY_FAILURES = _TRANSFER_FAILURES | {
    Outcome.DENIED: Failure.PROCESS,
    Outcome.RATE_LIMITED: Failure.RESOURCE,
    Outcome.FAILED: Failure.PROCESS,
    Outcome.EXIT_UNCONFIRMED: Failure.PROCESS,
}


class PrepareMedia(Protocol):
    async def __call__(
        self,
        attempt: Attempt,
        operation: Operation,
        input_file: AbstractContextManager[int],
        checkpoint: Checkpoint,
        *,
        pilot_webm: bool = False,
        processing_profile: PilotProcessingProfile | None = None,
    ) -> PreparedResult | None: ...


@dataclass(frozen=True, slots=True)
class PilotLimits:
    container: str
    codec: str
    input_bytes: int
    output_bytes: int
    media_seconds: int
    download_seconds: int

    def compatible(self, grant: PilotNetworkGrant) -> bool:
        if grant.processing_profile is not None:
            limits = grant.processing_profile.limits
            max_download_seconds = (
                YOUTUBE_WEBM_PRODUCER_WALL_SECONDS
                if grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM
                else 19
            )
            return (
                (self.container, self.codec) == ("webm", "opus")
                and self.input_bytes == limits.input_bytes
                and grant.processing_profile.permits_grant_size(grant.max_bytes)
                and self.output_bytes == limits.output_bytes
                and self.media_seconds == limits.media_seconds
                and 0 < self.download_seconds <= max_download_seconds
            )
        return (
            (self.container, self.codec) in {("mp4", "aac"), ("webm", "opus")}
            and 0 < self.input_bytes <= min(grant.max_bytes, MAX_INPUT_BYTES)
            and 0 < self.output_bytes <= MAX_ARTIFACT_BYTES
            and self.media_seconds == MAX_MEDIA_SECONDS
            and 0 < self.download_seconds < 20
        )


@dataclass(frozen=True, slots=True)
class GuestReceipt:
    boundary_id: UUID
    video: YouTubeVideo
    origin: str
    duration: float
    size: int
    sha256: str
    stream: BinaryIO = field(repr=False)
    resource_sha256: str | None = None


class GuestStopped(AcquisitionRejected):
    """A typed failed transfer with independent producer exit confirmation."""

    def __init__(self, outcome: Outcome) -> None:
        super().__init__(outcome.value)
        self.outcome = outcome


class ApprovedGuest(Protocol):
    """Trusted controller of an independently reviewed network and execution boundary."""

    @property
    def provider_method(self) -> str: ...
    @property
    def runtime(self) -> str: ...
    @property
    def review_id(self) -> UUID: ...
    @property
    def limits(self) -> PilotLimits: ...

    def download(
        self, grant: PilotNetworkGrant, conversion_token: UUID, boundary_id: UUID, *, job_id: UUID
    ) -> AbstractAsyncContextManager[GuestReceipt]:
        """Yield an attested handoff only after verified exit. Join teardown on cancellation."""
        ...


class GuestExitUnconfirmed(AcquisitionRejected):
    def __init__(self) -> None:
        super().__init__(Outcome.EXIT_UNCONFIRMED.value)


@dataclass(frozen=True, slots=True)
class SubprocessGuest:
    """Read the bounded source-only response from a trusted guest controller command."""

    review_id: UUID
    limits: PilotLimits
    command: tuple[str, ...]
    scratch: Path
    provider_method: str = field(default="yt-dlp", init=False)
    runtime: str = field(default="dedicated-linux-arm64-guest", init=False)

    def __post_init__(self) -> None:
        if (
            not self.command
            or not Path(self.command[0]).is_absolute()
            or not self.scratch.is_absolute()
        ):
            raise ValueError("pilot controller and scratch paths must be absolute")

    @classmethod
    def standalone(
        cls,
        review_id: UUID,
        command: tuple[str, ...],
        scratch: Path,
        *,
        input_bytes: int,
        download_seconds: int,
    ) -> SubprocessGuest:
        """Use the durable handoff budget for the reviewed standalone controller."""
        return cls(
            review_id,
            PilotLimits(
                "webm", "opus", input_bytes, MAX_ARTIFACT_BYTES, MAX_MEDIA_SECONDS, download_seconds
            ),
            command,
            scratch,
        )

    @asynccontextmanager
    async def download(
        self, grant: PilotNetworkGrant, conversion_token: UUID, boundary_id: UUID, *, job_id: UUID
    ) -> AsyncIterator[GuestReceipt]:
        if self.review_id != grant.review_id or not self.limits.compatible(grant):
            raise AcquisitionRejected("pilot_controller_scope_denied")

        try:
            scope = AttemptGrant(
                str(grant.acquisition_id),
                str(grant.principal_id),
                str(grant.review_id),
                str(job_id),
                str(conversion_token),
                str(boundary_id),
                grant.video.video_id,
                grant.destination_hosts,
                self.limits.input_bytes,
                self.limits.media_seconds,
                grant.processing_profile,
            )
        except ValueError:
            raise AcquisitionRejected("pilot_controller_scope_denied") from None

        async def running() -> bool:
            # The owning Worker cancels this task when its durable claim is lost.
            return True

        with TemporaryFile(mode="w+b", dir=self.scratch) as request:
            request.write(scope.encode())
            request.seek(0)
            result = await supervise_command(
                (*self.command, "--handoff"),
                (),
                running,
                self.limits.download_seconds,
                stdout_limit=HEADER_BYTES + scope.max_bytes,
                drop_identity=False,
                stdin_fd=request.fileno(),
            )
        if result.reason != "exit" or result.returncode or result.forced or result.stdout_truncated:
            raise GuestExitUnconfirmed

        header, newline, payload = result.stdout.partition(b"\n")
        try:
            receipt = HandoffReceipt.verify(read_frame(header + newline), scope)
        except HandoffRejected as exc:
            raise GuestStopped(exc.outcome) from None
        except ValueError, RecursionError:
            raise GuestStopped(Outcome.FAILED) from None
        if len(payload) != receipt.size:
            raise GuestStopped(Outcome.FAILED)
        with TemporaryFile(mode="w+b", dir=self.scratch) as source:
            if source.write(payload) != receipt.size:
                raise OSError("incomplete pilot scratch write")
            source.seek(0)
            yield GuestReceipt(
                boundary_id,
                grant.video,
                receipt.origin,
                receipt.duration,
                receipt.size,
                receipt.sha256,
                source,
            )


@dataclass(frozen=True, slots=True)
class YouTubePilot:
    ledger: PostgresAcquisitions
    quarantine: LocalQuarantine
    principal: Principal
    guest: ApprovedGuest
    prepare_media: PrepareMedia
    processing_profile: PilotProcessingProfile | None = None
    authorize_execution: Callable[[SealedInput, Operation], bool] | None = field(
        default=None, kw_only=True
    )

    async def submit(
        self, jobs: JobStore, acquisition_id: UUID, key: str, video: YouTubeVideo
    ) -> Job:
        grant = await self.ledger.pilot_grant(acquisition_id)
        workload = self.authorized_workload(grant, video) if grant is not None else None
        if workload is None:
            raise YouTubeUnavailable
        return await jobs.submit(key, workload)

    def authorized_workload(
        self, grant: PilotNetworkGrant, video: YouTubeVideo
    ) -> SealedMediaRequest | None:
        if not grant.authorizes(self.principal, video) or not self._approved(grant):
            return None
        return SealedMediaRequest(Operation.EXTRACT_MP3, grant.acquisition_id)

    def _approved(self, grant: PilotNetworkGrant) -> bool:
        return (
            self.guest.provider_method == "yt-dlp"
            and self.guest.runtime
            == (
                "network-none-local"
                if self.processing_profile
                in {PilotProcessingProfile.LOCAL_WEBM_4S, PilotProcessingProfile.YOUTUBE_WEBM}
                else "dedicated-linux-arm64-guest"
            )
            and self.guest.review_id == grant.review_id
            and grant.processing_profile is self.processing_profile
            and self.quarantine.processing_profile is self.processing_profile
            and self.guest.limits.compatible(grant)
        )

    async def _denial(self, acquisition_id: UUID) -> Failure | None:
        denial = await self.ledger.pilot_denial(acquisition_id, self.principal)
        return Failure(denial) if denial else None

    async def prepare(self, attempt: Attempt, checkpoint: Checkpoint) -> PreparedResult | None:
        workload = attempt.workload
        if (
            not isinstance(workload, SealedMediaRequest)
            or workload.operation != Operation.EXTRACT_MP3
        ):
            raise ProcessingFailed(Failure.UNSUPPORTED)
        if not await checkpoint():
            return None
        grant = await self.ledger.pilot_grant(workload.acquisition_id)
        if grant is None:
            raise ProcessingFailed(
                await self._denial(workload.acquisition_id) or Failure.UNSUPPORTED
            )
        if grant.principal_id != self.principal.id or not self._approved(grant):
            raise ProcessingFailed(Failure.UNSUPPORTED)

        with self.quarantine.access() as files:
            policy_conversion = self.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM
            sealed = await self.ledger.reference(
                grant.acquisition_id, self.principal, files.boundary_id
            )
            if sealed is None:
                if policy_conversion and not files.can_protect(grant.max_bytes):
                    raise ProcessingFailed(Failure.STORAGE)
                boundary_id = uuid4()
                if not await self.ledger.admit(
                    grant,
                    files.boundary_id,
                    fetch_boundary_id=boundary_id,
                    conversion_token=attempt.token,
                ):
                    raise ProcessingFailed(
                        await self._denial(grant.acquisition_id)
                        or (Failure.RESOURCE if policy_conversion else Failure.UNSUPPORTED)
                    )
                token = await self.ledger.claim(
                    grant,
                    files.boundary_id,
                    fetch_boundary_id=boundary_id,
                    conversion_token=attempt.token,
                )
                if token is None:
                    if not await checkpoint():
                        return None
                    raise ProcessingFailed(
                        await self._denial(grant.acquisition_id) or Failure.UNSUPPORTED
                    )
                try:
                    async with asyncio.TaskGroup() as tasks:
                        transfer = tasks.create_task(
                            self._receive(files, grant, attempt, token, boundary_id)
                        )
                        while not transfer.done():
                            await asyncio.wait({transfer}, timeout=0.1)
                            if not transfer.done() and (
                                not await checkpoint()
                                or not await self.ledger.active(
                                    grant.acquisition_id, token, pilot=True
                                )
                            ):
                                transfer.cancel()
                    receipt = Outcome.STOPPED if transfer.cancelled() else transfer.result()
                    if isinstance(receipt, Outcome):
                        await self.ledger.fail(grant.acquisition_id, token, receipt.value)
                        if receipt == Outcome.STOPPED and not await checkpoint():
                            return None
                        failures = _POLICY_FAILURES if policy_conversion else _TRANSFER_FAILURES
                        raise ProcessingFailed(
                            await self._denial(grant.acquisition_id)
                            or failures.get(receipt, Failure.UNSUPPORTED)
                        )
                    if not await self.ledger.accept(grant, token, receipt):
                        await self.ledger.fail(grant.acquisition_id, token, "pilot_handoff_failed")
                        raise ProcessingFailed(
                            await self._denial(grant.acquisition_id) or Failure.UNSUPPORTED
                        )
                except asyncio.CancelledError:
                    await self.ledger.fail(grant.acquisition_id, token, "execution_cancelled")
                    raise

                sealed = await self.ledger.reference(
                    grant.acquisition_id, self.principal, files.boundary_id
                )
            if sealed is None:
                raise ProcessingFailed(
                    await self._denial(grant.acquisition_id) or Failure.UNSUPPORTED
                )
            if sealed.source_id != grant.video.video_id or sealed.review_id != grant.review_id:
                raise ProcessingFailed(Failure.UNSUPPORTED)

            async def media_checkpoint() -> bool:
                if not await checkpoint():
                    return False
                current = await self.ledger.reference(
                    grant.acquisition_id, self.principal, files.boundary_id
                )
                return (
                    current is not None
                    and current.object_id == sealed.object_id
                    and current.sha256 == sealed.sha256
                )

            try:
                files.verify(sealed)
                if self.authorize_execution is None or not self.authorize_execution(
                    sealed, workload.operation
                ):
                    raise ProcessingFailed(Failure.UNSUPPORTED)
                result = await self.prepare_media(
                    attempt,
                    workload.operation,
                    files.open_verified(sealed),
                    media_checkpoint,
                    pilot_webm=self.guest.limits.container == "webm",
                    processing_profile=self.processing_profile,
                )
            except (ProcessingFailed, InvalidQuarantineInput, OSError) as exc:
                try:
                    async with translate_database_error():
                        denial = await self._denial(grant.acquisition_id)
                except DatabaseUnavailable:
                    # Preserve the executor's exit status if authorization cannot be read.
                    raise exc from None
                if denial is not None:
                    if isinstance(exc, ExecutionUnconfirmed):
                        raise ExecutionUnconfirmed(denial) from None
                    raise ProcessingFailed(denial) from None
                if isinstance(exc, InvalidQuarantineInput):
                    raise ProcessingFailed(Failure.INTEGRITY) from None
                raise

            if not await checkpoint():
                return None
            if denial := await self._denial(grant.acquisition_id):
                raise ProcessingFailed(denial)
            if result is None:
                return None
            if result.metadata.size > self.guest.limits.output_bytes:
                raise ProcessingFailed(Failure.RESOURCE)
            return replace(result, sealed_input=sealed)

    async def _receive(
        self,
        files: LocalInputs,
        grant: PilotNetworkGrant,
        attempt: Attempt,
        token: UUID,
        boundary_id: UUID,
    ) -> Receipt | Outcome:
        if not await self.ledger.active(grant.acquisition_id, token, pilot=True):
            return Outcome.STOPPED

        async def chunks(stream: BinaryIO) -> AsyncIterator[bytes]:
            while await self.ledger.active(grant.acquisition_id, token, pilot=True):
                chunk = stream.read(8192)
                if not chunk:
                    return
                yield chunk
            raise AcquisitionRejected("pilot_attempt_lost")

        limits = self.guest.limits
        handoff_seconds = (
            YOUTUBE_WEBM_HANDOFF_SECONDS
            if self.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM
            else limits.download_seconds + 5
        )
        try:
            async with (
                asyncio.timeout(handoff_seconds),
                self.guest.download(
                    grant, attempt.token, boundary_id, job_id=attempt.dispatch.job_id
                ) as received,
            ):
                if received.boundary_id != boundary_id:
                    return Outcome.FAILED
                if not await self.ledger.confirm_fetch_exit(boundary_id):
                    return Outcome.FAILED
                if (
                    received.video != grant.video
                    or not grant.permits_origin(received.origin, received.resource_sha256)
                    or not 0 < received.duration <= limits.media_seconds
                    or not 0 < received.size <= min(grant.max_bytes, limits.input_bytes)
                    or not re.fullmatch(r"[0-9a-f]{64}", received.sha256)
                ):
                    return Outcome.FAILED
                size, sha256 = await files.protect_import(
                    token, chunks(received.stream), received.size, received.sha256
                )
                return Receipt(received.origin, size, sha256, received.resource_sha256)
        except GuestStopped as exc:
            if await self.ledger.confirm_fetch_exit(boundary_id):
                return exc.outcome
            return Outcome.FAILED
        except GuestExitUnconfirmed:
            return Outcome.EXIT_UNCONFIRMED
        except TimeoutError:
            return Outcome.DEADLINE
        except AcquisitionRejected, InvalidQuarantineInput, OSError:
            return Outcome.FAILED
