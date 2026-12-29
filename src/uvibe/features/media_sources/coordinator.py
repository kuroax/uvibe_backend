"""Acquire an explicitly authorized source and seal it as untrusted private input."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager, AbstractContextManager
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from uvibe.features.media_sources.acquisition import AcquisitionRejected, ReceivedBytes
from uvibe.features.media_sources.scoped import (
    AcquisitionGrant,
    Principal,
    SealedInput,
)
from uvibe.features.media_sources.synthetic import SyntheticSourcePolicy
from uvibe.features.media_sources.urls import InvalidSourceURL


class QuarantineBusy(RuntimeError):
    pass


class InvalidQuarantineInput(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class Receipt:
    final_origin: str
    size: int
    sha256: str
    resource_sha256: str | None = None


class Transfer(Protocol):
    @property
    def boundary_id(self) -> UUID | None: ...

    def download(
        self, url: str, grant: AcquisitionGrant
    ) -> AbstractAsyncContextManager[ReceivedBytes]: ...


class PrivateInputs(Protocol):
    @property
    def boundary_id(self) -> UUID: ...
    def protect(self, object_id: UUID, received: ReceivedBytes, max_bytes: int) -> None: ...
    async def protect_import(
        self, object_id: UUID, chunks: AsyncIterator[bytes], size: int, sha256: str
    ) -> tuple[int, str]: ...
    def verify(self, sealed: SealedInput) -> None: ...
    def delete(self, object_id: UUID) -> None: ...


class Quarantine(Protocol):
    def access(self, *, exclusive: bool = False) -> AbstractContextManager[PrivateInputs]: ...


class AcquisitionStore(Protocol):
    async def grant(self, acquisition_id: UUID) -> AcquisitionGrant | None: ...
    async def admit(
        self, grant: AcquisitionGrant, boundary_id: UUID, *, fetch_boundary_id: UUID | None
    ) -> bool: ...
    async def claim(
        self, grant: AcquisitionGrant, boundary_id: UUID, *, fetch_boundary_id: UUID | None
    ) -> UUID | None: ...
    async def active(self, acquisition_id: UUID, token: UUID) -> bool: ...
    async def accept(self, grant: AcquisitionGrant, token: UUID, receipt: Receipt) -> bool: ...
    async def fail(self, acquisition_id: UUID, token: UUID, reason: str) -> None: ...
    async def cancel(self, acquisition_id: UUID, principal: Principal) -> bool: ...
    async def reference(
        self, acquisition_id: UUID, principal: Principal, boundary_id: UUID
    ) -> SealedInput | None: ...
    async def due_integrity_checks(self, boundary_id: UUID) -> list[SealedInput]: ...
    async def record_integrity(self, acquisition_id: UUID, *, valid: bool) -> None: ...
    async def prepare_cleanup(self, boundary_id: UUID) -> list[tuple[UUID, UUID | None]]: ...
    async def release(self, acquisition_id: UUID) -> None: ...


@dataclass(frozen=True, slots=True)
class AcquisitionCoordinator:
    store: AcquisitionStore
    quarantine: Quarantine
    sources: SyntheticSourcePolicy = SyntheticSourcePolicy()
    transfer: Transfer | None = None

    async def _authorize(
        self, principal: Principal, acquisition_id: UUID, url: str
    ) -> AcquisitionGrant:
        if self.transfer is None:
            raise AcquisitionRejected("acquisition_disabled")
        try:
            source = self.sources.assess(url)
        except InvalidSourceURL as exc:
            raise AcquisitionRejected(exc.reason) from None
        grant = await self.store.grant(acquisition_id)
        if grant is None or not grant.authorizes(principal, source):
            raise AcquisitionRejected("acquisition_scope_denied")
        return grant

    async def admit(self, principal: Principal, acquisition_id: UUID, url: str) -> None:
        if self.transfer is None:
            raise AcquisitionRejected("acquisition_disabled")
        grant = await self._authorize(principal, acquisition_id, url)
        with self.quarantine.access() as files:
            if not await self.store.admit(
                grant, files.boundary_id, fetch_boundary_id=self.transfer.boundary_id
            ):
                raise AcquisitionRejected("acquisition_admission_denied")

    async def run(self, principal: Principal, acquisition_id: UUID, url: str) -> bool:
        if self.transfer is None:
            raise AcquisitionRejected("acquisition_disabled")
        grant = await self._authorize(principal, acquisition_id, url)
        with self.quarantine.access() as files:
            token = await self.store.claim(
                grant, files.boundary_id, fetch_boundary_id=self.transfer.boundary_id
            )
            if token is None:
                return False
            try:
                # The task owns scratch and closes it before producing a receipt.
                async with asyncio.TaskGroup() as group:
                    task = group.create_task(self._receive(files, grant, token, url))
                    while not task.done():
                        await asyncio.wait({task}, timeout=0.1)
                        if not task.done() and not await self.store.active(acquisition_id, token):
                            task.cancel()
                            break
                if task.cancelled():
                    outcome: Receipt | str = "authority_lost"
                else:
                    outcome = task.result()
                if isinstance(outcome, Receipt):
                    if await self.store.accept(grant, token, outcome):
                        return True
                    outcome = "authority_lost"
                await self.store.fail(acquisition_id, token, outcome)
                return False
            except asyncio.CancelledError:
                await self.store.fail(acquisition_id, token, "execution_cancelled")
                raise

    async def _receive(
        self, files: PrivateInputs, grant: AcquisitionGrant, token: UUID, url: str
    ) -> Receipt | str:
        if self.transfer is None:
            return "acquisition_disabled"
        try:
            async with self.transfer.download(url, grant) as received:
                if not grant.scope.permits(received.source):
                    return "final_destination_denied"
                if not await self.store.active(grant.acquisition_id, token):
                    return "authority_lost"
                files.protect(token, received, grant.scope.max_bytes)
                return Receipt(
                    f"https://{received.source.candidate.hostname}", received.size, received.sha256
                )
        except AcquisitionRejected:
            return "transfer_rejected"
        except InvalidQuarantineInput:
            return "input_integrity_failed"
        except OSError:
            return "private_storage_failed"

    async def cancel(self, principal: Principal, acquisition_id: UUID) -> bool:
        return await self.store.cancel(acquisition_id, principal)

    async def reference(self, principal: Principal, acquisition_id: UUID) -> SealedInput | None:
        with self.quarantine.access() as files:
            sealed = await self.store.reference(acquisition_id, principal, files.boundary_id)
            if sealed is None:
                return None
            if not await self._check(files, sealed):
                return None
            return await self.store.reference(acquisition_id, principal, files.boundary_id)

    async def _check(self, files: PrivateInputs, sealed: SealedInput) -> bool:
        try:
            files.verify(sealed)
        except OSError, InvalidQuarantineInput:
            await self.store.record_integrity(sealed.acquisition_id, valid=False)
            return False
        return True

    async def reconcile(self) -> int:
        """One bounded pass. An exclusive lock proves local file writers have exited."""
        try:
            with self.quarantine.access(exclusive=True) as files:
                for sealed in await self.store.due_integrity_checks(files.boundary_id):
                    if await self._check(files, sealed):
                        await self.store.record_integrity(sealed.acquisition_id, valid=True)
                settled = 0
                for acquisition_id, token in await self.store.prepare_cleanup(files.boundary_id):
                    try:
                        if token is not None:
                            files.delete(token)
                    except OSError, InvalidQuarantineInput:
                        # Keep the tombstone and reservation for later reconciliation.
                        continue
                    await self.store.release(acquisition_id)
                    settled += 1
                return settled
        except QuarantineBusy:
            return 0
