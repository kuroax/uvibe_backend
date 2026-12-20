"""Worker adapter for the isolated media executor."""

import asyncio
import os
import stat
from collections.abc import Callable
from functools import partial
from time import monotonic
from uuid import uuid4

from uvibe.features.conversions.application import (
    Checkpoint,
    ExecutionUnconfirmed,
    ProcessingFailed,
)
from uvibe.features.conversions.domain import Failure
from uvibe.features.conversions.media import (
    MAX_MEDIA_SECONDS,
    Container,
    Media,
    MediaInspectionError,
    MediaPlan,
)
from uvibe.infrastructure.multimedia.inspection import parse_probe, parse_progress
from uvibe.infrastructure.multimedia.protocol import (
    ADMITTED,
    CHUNK_BYTES,
    EXECUTOR_PEER,
    IO_SECONDS,
    MAX_DEADLINE_MS,
    RECEIPT_SECONDS,
    SOCKET_PATH,
    UPLOADED,
    Action,
    Profile,
    ProtocolError,
    Receipt,
    Request,
    Status,
    input_limit,
    peer_identity,
    read_chunk,
)
from uvibe.infrastructure.processes import observe_checkpoint, watch_authority
from uvibe.pilot_media import PilotProcessingProfile

TRANSPORT_ERRORS = (OSError, TimeoutError, ProtocolError, asyncio.IncompleteReadError)
FAILURES = {
    Status.INVALID_OUTPUT: Failure.INTEGRITY,
    Status.DEADLINE: Failure.DEADLINE,
    Status.RESOURCE: Failure.RESOURCE,
    Status.PROCESS: Failure.PROCESS,
}


async def upload(
    writer: asyncio.StreamWriter, source: int, request: Request, stopping: asyncio.Event
) -> None:
    async with asyncio.timeout(IO_SECONDS):
        if stopping.is_set():
            return
        writer.write(request.header())
        offset = 0
        while offset < request.size and not stopping.is_set():
            chunk = os.pread(source, min(CHUNK_BYTES, request.size - offset), offset)
            if not chunk:
                raise ProtocolError
            writer.write(chunk)
            await writer.drain()
            offset += len(chunk)
        if not stopping.is_set():
            writer.write(UPLOADED)
            await writer.drain()


async def receive(
    reader: asyncio.StreamReader,
    request: Request,
    target: int | None,
    stopping: asyncio.Event,
) -> tuple[Receipt, bytes]:
    receipt = await Receipt.read(reader, request)
    remaining = receipt.size
    payload = bytearray()
    storage_error = None
    while remaining:
        chunk = await read_chunk(reader, remaining)
        remaining -= len(chunk)
        if target is None:
            payload.extend(chunk)
        elif not stopping.is_set() and storage_error is None:
            try:
                if os.write(target, chunk) != len(chunk):
                    raise OSError("incomplete candidate write")
            except OSError as exc:
                storage_error = exc
    if await reader.read(1):
        raise ProtocolError
    if storage_error is not None:
        raise ProcessingFailed(Failure.STORAGE)
    return receipt, bytes(payload)


async def exchange[T](
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    request: Request,
    source: int,
    target: int | None,
    checkpoint: Checkpoint,
    deadline: float,
    parse_payload: Callable[[bytes, int], T],
) -> T | None:
    stopping = asyncio.Event()

    async def transfer() -> tuple[Receipt, T | None]:
        await upload(writer, source, request, stopping)
        receipt, payload = await receive(reader, request, target, stopping)
        if receipt.status != Status.OK:
            return receipt, None
        try:
            return receipt, parse_payload(payload, request.size)
        except MediaInspectionError, ProcessingFailed:
            # An invalid success payload cannot serve as exit evidence for this request.
            raise ProtocolError from None

    response = asyncio.create_task(transfer())
    authority = asyncio.create_task(watch_authority(checkpoint))
    try:
        done, _ = await asyncio.wait(
            {response, authority},
            timeout=max(0, deadline - monotonic()),
            return_when=asyncio.FIRST_COMPLETED,
        )
        revoked = authority in done
        expired = monotonic() >= deadline
        if response not in done or revoked or expired:
            stopping.set()
            if not response.done() and not writer.is_closing():
                writer.write_eof()
            try:
                await asyncio.wait_for(asyncio.shield(response), RECEIPT_SECONDS)
            except ProcessingFailed:
                # A local staging write failed after a complete executor receipt.
                pass
            if revoked:
                return None
            raise ProcessingFailed(Failure.DEADLINE)
        receipt, payload = response.result()
    except TRANSPORT_ERRORS:
        raise ExecutionUnconfirmed(Failure.PROCESS) from None
    finally:
        authority.cancel()
        response.cancel()
        await asyncio.gather(authority, response, return_exceptions=True)
    if receipt.status == Status.OK:
        return payload
    if receipt.status == Status.INVALID_MEDIA:
        raise MediaInspectionError
    if receipt.status == Status.STOPPED:
        raise ProcessingFailed(Failure.PROCESS)
    raise ProcessingFailed(FAILURES[receipt.status])


class IsolatedMedia:
    def __init__(
        self,
        *,
        mp3_validation_bytes: int | None = None,
        mp3_validation_seconds: float = MAX_MEDIA_SECONDS,
        processing_profile: PilotProcessingProfile | None = None,
    ) -> None:
        if mp3_validation_bytes is not None and processing_profile is not None:
            raise ValueError("media execution modes are mutually exclusive")
        self.mp3_validation_bytes = mp3_validation_bytes
        self.mp3_validation_seconds = mp3_validation_seconds
        self.processing_profile = processing_profile

    async def request[T](
        self,
        action: Action,
        source: int,
        container: Container,
        checkpoint: Checkpoint,
        deadline: float,
        parse_payload: Callable[[bytes, int], T],
        *,
        target: int | None = None,
        profile: Profile | None = None,
    ) -> T | None:
        if not await observe_checkpoint(checkpoint):
            return None
        info = os.fstat(source)
        try:
            limit = input_limit(
                action,
                container,
                processing_profile=self.processing_profile,
                mp3_validation_bytes=self.mp3_validation_bytes,
            )
        except ProtocolError:
            raise MediaInspectionError from None
        if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= limit:
            raise MediaInspectionError
        writer = None
        try:
            try:
                async with asyncio.timeout_at(min(deadline, monotonic() + IO_SECONDS)):
                    reader, writer = await asyncio.open_unix_connection(
                        SOCKET_PATH, limit=CHUNK_BYTES
                    )
                    if (
                        peer_identity(writer) != EXECUTOR_PEER
                        or await reader.readexactly(1) != ADMITTED
                    ):
                        raise ProtocolError
            except TRANSPORT_ERRORS:
                failure = Failure.DEADLINE if monotonic() >= deadline else Failure.PROCESS
                raise ProcessingFailed(failure) from None
            budget = min(MAX_DEADLINE_MS, int((deadline - monotonic()) * 1000))
            if budget <= 0:
                raise ProcessingFailed(Failure.DEADLINE)
            request = Request(
                uuid4().hex,
                action,
                container,
                info.st_size,
                budget,
                profile,
                self.processing_profile,
            )
            return await exchange(
                reader, writer, request, source, target, checkpoint, deadline, parse_payload
            )
        finally:
            if writer is not None:
                writer.close()
                try:
                    async with asyncio.timeout(IO_SECONDS):
                        await writer.wait_closed()
                except OSError, TimeoutError:
                    writer.transport.abort()
                except asyncio.CancelledError:
                    writer.transport.abort()
                    raise

    async def inspect(
        self, fd: int, container: Container, checkpoint: Checkpoint, deadline: float
    ) -> Media | None:
        parse = partial(parse_probe, webm=container == Container.WEBM)
        return await self.request(Action.INSPECT, fd, container, checkpoint, deadline, parse)

    async def convert(
        self, source: int, target: int, plan: MediaPlan, checkpoint: Checkpoint, deadline: float
    ) -> bool:
        return (
            await self.request(
                Action.CONVERT,
                source,
                plan.source,
                checkpoint,
                deadline,
                lambda _payload, _size: True,
                target=target,
                profile=Profile.from_plan(plan),
            )
            is not None
        )

    async def decode(
        self, fd: int, container: Container, checkpoint: Checkpoint, deadline: float
    ) -> float | None:
        max_seconds: float = MAX_MEDIA_SECONDS
        if self.processing_profile is not None:
            max_seconds = self.processing_profile.limits.media_seconds
        elif self.mp3_validation_bytes is not None and container == Container.MP3:
            max_seconds = self.mp3_validation_seconds
        return await self.request(
            Action.DECODE,
            fd,
            container,
            checkpoint,
            deadline,
            lambda payload, _size: parse_progress(payload, max_seconds=max_seconds),
        )
