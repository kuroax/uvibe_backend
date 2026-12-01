"""Operator-authorized local handoff of reviewed YouTube export bytes."""

import asyncio
import re
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from typing import BinaryIO, Protocol
from uuid import UUID

from uvibe.features.media_sources.acquisition import AcquisitionRejected
from uvibe.features.media_sources.coordinator import InvalidQuarantineInput, Quarantine
from uvibe.features.media_sources.scoped import MAX_INPUT_BYTES, Principal
from uvibe.features.media_sources.youtube import YouTubeVideo

_CHUNK = 8192


class ExportMechanism(StrEnum):
    YOUTUBE_STUDIO = "youtube_studio"
    SYNTHETIC_REVIEW = "synthetic_review"


@dataclass(frozen=True, slots=True)
class LocalExportReceipt:
    """Trusted review record. The approved digest identifies bytes, not their origin."""

    mechanism: ExportMechanism
    review_id: UUID
    expected_size: int
    expected_sha256: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class ImportGrant:
    acquisition_id: UUID
    principal_id: UUID
    video: YouTubeVideo
    evidence: LocalExportReceipt
    max_bytes: int
    valid_from: datetime
    valid_until: datetime

    def __post_init__(self) -> None:
        if (
            not 0 < self.evidence.expected_size <= self.max_bytes <= MAX_INPUT_BYTES
            or not re.fullmatch(r"[0-9a-f]{64}", self.evidence.expected_sha256)
            or self.valid_from.utcoffset() is None
            or self.valid_until.utcoffset() is None
            or not timedelta(0) < self.valid_until - self.valid_from <= timedelta(hours=24)
        ):
            raise ValueError("invalid owned import authorization")


@dataclass(frozen=True, slots=True)
class ImportedBytes:
    size: int
    sha256: str


class ImportStore(Protocol):
    async def import_grant(self, acquisition_id: UUID) -> ImportGrant | None: ...
    async def admit(self, grant: ImportGrant, boundary_id: UUID) -> bool: ...
    async def claim(self, grant: ImportGrant, boundary_id: UUID) -> UUID | None: ...
    async def active(self, acquisition_id: UUID, token: UUID) -> bool: ...
    async def accept_import(
        self, grant: ImportGrant, token: UUID, received: ImportedBytes
    ) -> bool: ...
    async def fail(self, acquisition_id: UUID, token: UUID, reason: str) -> None: ...


@dataclass(frozen=True, slots=True)
class OwnedImport:
    store: ImportStore
    quarantine: Quarantine

    async def run(
        self,
        principal: Principal,
        acquisition_id: UUID,
        video: YouTubeVideo,
        open_input: Callable[[int], AbstractContextManager[BinaryIO]],
    ) -> bool:
        grant = await self.store.import_grant(acquisition_id)
        if grant is None or grant.principal_id != principal.id or grant.video != video:
            raise AcquisitionRejected("import_scope_denied")

        with self.quarantine.access() as files:
            if not await self.store.admit(grant, files.boundary_id):
                raise AcquisitionRejected("import_admission_denied")
            token = await self.store.claim(grant, files.boundary_id)
            if token is None:
                return False
            try:
                await self._require_active(grant, token)
                with open_input(grant.evidence.expected_size) as source:
                    size, digest = await files.protect_import(
                        token,
                        self._chunks(source, grant, token),
                        grant.evidence.expected_size,
                        grant.evidence.expected_sha256,
                    )
                if await self.store.accept_import(grant, token, ImportedBytes(size, digest)):
                    return True
                reason = "authority_lost"
            except AcquisitionRejected:
                reason = "authority_lost"
            except InvalidQuarantineInput, OSError:
                reason = "local_input_failed"
            except asyncio.CancelledError:
                await self.store.fail(acquisition_id, token, "execution_cancelled")
                raise
            await self.store.fail(acquisition_id, token, reason)
            return False

    async def _require_active(self, grant: ImportGrant, token: UUID) -> None:
        if not await self.store.active(grant.acquisition_id, token):
            raise AcquisitionRejected("import_authority_lost")

    async def _chunks(
        self, source: BinaryIO, grant: ImportGrant, token: UUID
    ) -> AsyncIterator[bytes]:
        remaining = grant.evidence.expected_size
        while remaining:
            await self._require_active(grant, token)
            chunk = source.read(min(remaining, _CHUNK))
            if not chunk:
                return
            if len(chunk) > remaining:
                raise InvalidQuarantineInput
            remaining -= len(chunk)
            yield chunk
