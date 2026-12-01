"""Coordinator-side adapter. The remote outcome and all body bytes are untrusted."""

import asyncio
import hashlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path
from uuid import UUID, uuid4

from uvibe.features.media_sources.acquisition import AcquisitionRejected, ReceivedBytes
from uvibe.features.media_sources.scoped import AcquisitionGrant
from uvibe.features.media_sources.synthetic import SyntheticSourcePolicy
from uvibe.infrastructure.fetch.local import (
    CHUNK_BYTES,
    FETCH_PEER,
    FETCH_SOCKET,
    close_stream,
    peer_identity,
)
from uvibe.infrastructure.fetch.protocol import MAX_SECONDS, ProtocolError, Request, Result, Status


@dataclass(frozen=True, slots=True)
class IsolatedFetchTransfer:
    sources: SyntheticSourcePolicy
    boundary_id: UUID
    path: Path = FETCH_SOCKET

    @asynccontextmanager
    async def download(self, url: str, grant: AcquisitionGrant) -> AsyncIterator[ReceivedBytes]:
        deadline = asyncio.get_running_loop().time() + MAX_SECONDS
        scope = grant.scope
        request = Request(
            uuid4(),
            self.boundary_id,
            url,
            scope.destination_hosts,
            scope.max_bytes,
            int(deadline * 1000),
        )
        with BytesIO() as body:
            writer = None
            try:
                async with asyncio.timeout_at(deadline):
                    reader, writer = await asyncio.open_unix_connection(
                        self.path, limit=CHUNK_BYTES
                    )
                    if peer_identity(writer.get_extra_info("socket")) != FETCH_PEER:
                        raise ProtocolError
                    writer.write(request.encode())
                    await writer.drain()
                    result = await Result.read(reader, request)
                    if result.status != Status.OK or result.url is None:
                        raise AcquisitionRejected("isolated_fetch_rejected")
                    source = self.sources.assess(result.url)
                    if not scope.permits(source):
                        raise AcquisitionRejected("isolated_fetch_scope_denied")
                    remaining = result.size
                    digest = hashlib.sha256()
                    while remaining > 0:
                        chunk = await reader.readexactly(min(CHUNK_BYTES, remaining))
                        body.write(chunk)
                        digest.update(chunk)
                        remaining -= len(chunk)
                    if await reader.read(1) or body.tell() != result.size:
                        raise ProtocolError
            except ValueError, asyncio.IncompleteReadError, OSError:
                raise AcquisitionRejected("isolated_fetch_invalid_or_interrupted") from None
            finally:
                if writer is not None:
                    await close_stream(writer)
            body.seek(0)
            yield ReceivedBytes(body, result.size, digest.hexdigest(), source)
