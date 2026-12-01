"""Single-transfer, synthetic-only Fetch entry point. No database or quarantine adapters."""

import asyncio
import os
import signal
import socket
from collections.abc import Awaitable, Callable
from contextlib import suppress
from pathlib import Path
from uuid import UUID

from uvibe.features.media_sources.acquisition import AcquisitionPolicy, AcquisitionRejected
from uvibe.features.media_sources.providers import ProviderPolicy, SourcePolicy
from uvibe.features.media_sources.scoped import TransferScope
from uvibe.features.media_sources.vimeo import VimeoMediaPolicy
from uvibe.infrastructure.acquisition import HttpsTransport, TransferLimits
from uvibe.infrastructure.fetch.confinement import require_container, restrict_socket_families
from uvibe.infrastructure.fetch.egress import TLS_ADDRESSES, dial
from uvibe.infrastructure.fetch.local import (
    CHUNK_BYTES,
    COORDINATOR_PEER,
    FETCH_SOCKET,
    close_stream,
    listener,
    peer_identity,
)
from uvibe.infrastructure.fetch.protocol import ProtocolError, Request, Result, Status
from uvibe.infrastructure.fetch.resolver import ControlledResolver

HOSTS = frozenset(
    {
        "one.fetch.test",
        "two.fetch.test",
        "wrong.fetch.test",
        "mixed.fetch.test",
        "alias.fetch.test",
        "wide.fetch.test",
        "missing.fetch.test",
        "expired.fetch.test",
    }
)
SOURCES = SourcePolicy((ProviderPolicy("synthetic", HOSTS, "/media/", True),))
EVALUATION_HOSTS = frozenset(
    {"one.fetch.test", "two.fetch.test", "body.fetch.test", "cdn.fetch.test"}
)
EVALUATION_SOURCES = SourcePolicy((ProviderPolicy("synthetic", EVALUATION_HOSTS, "/media/", True),))
_CA = Path("/run/uvibe-trust/ca.pem")
SelectResource = Callable[[str, TransferScope], Awaitable[tuple[str, frozenset[str]]]]


def synthetic_transport(sources: SourcePolicy, scope: TransferScope) -> HttpsTransport:
    allowed = frozenset(map(str, TLS_ADDRESSES))
    return HttpsTransport(
        ControlledResolver(),
        scratch=None,
        policy=AcquisitionPolicy(
            sources, scope.permits, lambda records: all(item in allowed for item in records)
        ),
        limits=TransferLimits(max_bytes=scope.max_bytes),
        ca_file=_CA,
        dial=dial,
    )


async def _fetch(
    request: Request,
    writer: asyncio.StreamWriter,
    sources: SourcePolicy,
    select_resource: SelectResource | None,
    vimeo: VimeoMediaPolicy | None,
) -> None:
    try:
        url = request.url
        if request.signed_vimeo:
            if vimeo is None or frozenset(request.hosts) != vimeo.hosts:
                raise AcquisitionRejected("vimeo_fetch_disabled_or_out_of_scope")
            vimeo.require_download(url)
            allowed = frozenset(map(str, TLS_ADDRESSES))
            transport = HttpsTransport(
                ControlledResolver(),
                scratch=None,
                policy=AcquisitionPolicy(
                    vimeo,
                    lambda source: source.candidate.hostname in vimeo.hosts,
                    lambda records: all(item in allowed for item in records),
                ),
                limits=TransferLimits(max_bytes=request.max_bytes, max_redirects=1),
                ca_file=_CA,
                dial=dial,
                permits_redirect=vimeo.permits_redirect,
            )
        else:
            if vimeo is not None:
                raise AcquisitionRejected("vimeo_capability_required")
            source = sources.assess(url)
            if source.provider is None or any(
                not host.endswith(".fetch.test") for host in request.hosts
            ):
                raise AcquisitionRejected("invalid_synthetic_scope")
            scope = TransferScope(
                source.provider.provider_id,
                source.provider.source_id,
                request.hosts,
                request.max_bytes,
            )
            if not scope.permits(source) or not set(request.hosts) <= frozenset().union(
                *(provider.hostnames for provider in sources.providers)
            ):
                raise AcquisitionRejected("invalid_synthetic_scope")
            if select_resource is not None:
                url, media_hosts = await select_resource(url, scope)
                scope = TransferScope(
                    scope.provider_id,
                    scope.source_id,
                    tuple(host for host in scope.destination_hosts if host in media_hosts),
                    scope.max_bytes,
                )
            transport = synthetic_transport(sources, scope)
        try:
            async with transport.download(url) as received:
                if received.size == 0:
                    raise AcquisitionRejected("empty_response")
                final = received.source.candidate
                path = final.path if vimeo is None else f"/{vimeo.video_id}"
                writer.write(
                    Result(Status.OK, received.size, f"https://{final.hostname}{path}").encode(
                        request
                    )
                )
                while chunk := received.stream.read(CHUNK_BYTES):
                    writer.write(chunk)
                    await writer.drain()
        finally:
            await transport.wait_for_resolution_exit()
    except ValueError:
        writer.write(Result(Status.REJECTED).encode(request))
    await writer.drain()
    # Flush all buffered bytes before sending EOF. EOF is mandatory in the client.
    writer.close()
    await writer.wait_closed()


async def _serve_client(
    sock: socket.socket,
    boundary: UUID,
    sources: SourcePolicy,
    select_resource: SelectResource | None,
    vimeo: VimeoMediaPolicy | None,
) -> None:
    reader, writer = await asyncio.open_connection(sock=sock, limit=CHUNK_BYTES)
    try:
        async with asyncio.timeout(1):
            request = await Request.read(reader)
            if request.boundary_id != boundary:
                raise ProtocolError
        async with asyncio.timeout_at(request.deadline_ms / 1000), asyncio.TaskGroup() as tasks:
            work = tasks.create_task(_fetch(request, writer, sources, select_resource, vimeo))
            unexpected_input = tasks.create_task(reader.read(1))
            await asyncio.wait({work, unexpected_input}, return_when=asyncio.FIRST_COMPLETED)
            if unexpected_input.done():
                work.cancel()
            else:
                unexpected_input.cancel()
    except* ValueError, asyncio.IncompleteReadError, OSError:
        pass
    finally:
        await close_stream(writer)


async def serve(
    boundary: UUID,
    sources: SourcePolicy,
    select_resource: SelectResource | None,
    vimeo: VimeoMediaPolicy | None,
) -> None:
    loop = asyncio.get_running_loop()
    main = asyncio.current_task()
    if main is not None:
        loop.add_signal_handler(signal.SIGTERM, main.cancel)
    with listener(FETCH_SOCKET) as server:
        deadline = loop.time() + 45
        sock = None
        try:
            async with asyncio.timeout_at(deadline):
                while loop.time() < deadline:
                    candidate, _ = await loop.sock_accept(server)
                    try:
                        if peer_identity(candidate) == COORDINATOR_PEER:
                            sock = candidate
                            break
                    except OSError:
                        pass
                    candidate.close()
        except TimeoutError:
            return
        if sock is not None:
            with sock:
                await _serve_client(sock, boundary, sources, select_resource, vimeo)


def main(
    *,
    sources: SourcePolicy = SOURCES,
    select_resource: SelectResource | None = None,
    vimeo: VimeoMediaPolicy | None = None,
) -> None:
    try:
        require_container()
        if vimeo is not None and (
            select_resource is not None
            or any(not host.endswith(".fetch.test") for host in vimeo.hosts)
        ):
            raise RuntimeError("invalid synthetic Vimeo composition")
        restrict_socket_families(extraction=select_resource is not None or vimeo is not None)
        boundary = UUID(os.environ["UVIBE_FETCH_BOUNDARY_ID"])
        with suppress(asyncio.CancelledError):
            asyncio.run(serve(boundary, sources, select_resource, vimeo))
    except RuntimeError, OSError, ValueError, KeyError:
        raise SystemExit("fetch boundary failed") from None


if __name__ == "__main__":
    main()
