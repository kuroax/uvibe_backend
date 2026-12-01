"""Single-use HTTPS connections for a separately authorized acquisition scope."""

import asyncio
import hashlib
import math
import socket
import ssl
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager, suppress
from dataclasses import dataclass, field
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryFile
from typing import BinaryIO

import h11

from uvibe.features.media_sources.acquisition import (
    MAX_ADDRESSES,
    AcquisitionPolicy,
    AcquisitionRejected,
    AuthorizedDestination,
    NumericAddress,
    ReceivedBytes,
    Resolution,
    Resolver,
)
from uvibe.features.media_sources.providers import SourceAssessment, SourcePolicy
from uvibe.features.media_sources.scoped import MAX_INPUT_BYTES, AcquisitionGrant
from uvibe.features.media_sources.urls import ExternalSourceCandidate, validate_source_url

_CHUNK_BYTES = 8192
_HEADER_BYTES = 8192
_MAX_REDIRECTS = 3
_MAX_IN_FLIGHT = 4
_HOP_SECONDS = 5.0
_REDIRECTS = {301, 302, 303, 307, 308}


async def connect_numeric(address: NumericAddress, port: int) -> socket.socket:
    family = socket.AF_INET if address.version == 4 else socket.AF_INET6
    sock = socket.socket(family, socket.SOCK_STREAM, socket.IPPROTO_TCP)
    try:
        sock.setblocking(False)
        await asyncio.get_running_loop().sock_connect(sock, (str(address), port))
        verify_numeric_peer(sock, address, port)
        return sock
    except BaseException:
        sock.close()
        raise


@dataclass(frozen=True, slots=True)
class TransferLimits:
    max_bytes: int = 1024 * 1024
    total_seconds: float = 10.0
    resolve_seconds: float = 1.0
    connect_seconds: float = 1.0
    handshake_seconds: float = 2.0
    read_seconds: float = 2.0
    max_redirects: int = _MAX_REDIRECTS

    def __post_init__(self) -> None:
        if type(self.max_bytes) is not int or not 0 < self.max_bytes <= 16 * 1024 * 1024:
            raise ValueError("invalid acquisition byte limit")
        if type(self.max_redirects) is not int or not 0 <= self.max_redirects <= _MAX_REDIRECTS:
            raise ValueError("invalid redirect limit")
        intervals = (
            self.total_seconds,
            self.resolve_seconds,
            self.connect_seconds,
            self.handshake_seconds,
            self.read_seconds,
        )
        if any(not math.isfinite(value) or not 0 < value <= 30 for value in intervals):
            raise ValueError("invalid acquisition deadline")


def verify_numeric_peer(sock: socket.socket, address: NumericAddress, port: int) -> None:
    peer = sock.getpeername()
    if address.version == 4:
        matches = sock.family == socket.AF_INET and peer == (str(address), port)
    else:
        matches = sock.family == socket.AF_INET6 and peer == (str(address), port, 0, 0)
    if not matches:
        raise AcquisitionRejected("connected_peer_mismatch")


@dataclass(frozen=True, slots=True)
class AuthenticatedJsonGet:
    """Trusted adapter construction only. The bearer is bound to one exact request."""

    url: str = field(repr=False)
    token: bytes = field(repr=False)
    accept: bytes
    destination: ExternalSourceCandidate = field(init=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "destination", validate_source_url(self.url))


@dataclass(frozen=True, slots=True)
class _Redirect:
    location: str = field(repr=False)
    status: int


class HttpsTransport:
    def __init__(
        self,
        resolver: Resolver,
        *,
        scratch: Path | None,
        policy: AcquisitionPolicy | None = None,
        limits: TransferLimits = TransferLimits(),
        ca_file: Path | None = None,
        dial: Callable[[NumericAddress, int], Awaitable[socket.socket]] = connect_numeric,
        permits_redirect: Callable[[SourceAssessment, str, int], bool] | None = None,
    ) -> None:
        self._resolver = resolver
        self._scratch = scratch
        self._policy = policy if policy is not None else AcquisitionPolicy()
        self._limits = limits
        self._permits_redirect = permits_redirect
        # A dialer must verify the actual numeric peer before returning a stream.
        self._dial = dial
        self._active = 0
        self._resolving: set[asyncio.Task[Resolution]] = set()
        self._tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        self._tls.minimum_version = ssl.TLSVersion.TLSv1_2
        self._tls.hostname_checks_common_name = False
        self._tls.set_alpn_protocols(["http/1.1"])
        if ca_file is None:
            self._tls.load_default_certs(ssl.Purpose.SERVER_AUTH)
        else:
            self._tls.load_verify_locations(cafile=ca_file)

    def _release_resolution(self, task: asyncio.Task[Resolution]) -> None:
        self._resolving.remove(task)
        if not task.cancelled():
            task.exception()

    async def _resolve(self, hostname: str, deadline: float) -> Resolution:
        if len(self._resolving) >= _MAX_IN_FLIGHT:
            raise AcquisitionRejected("resolver_capacity")
        deadline = min(deadline, asyncio.get_running_loop().time() + self._limits.resolve_seconds)
        task = asyncio.create_task(
            self._resolver.resolve(hostname, deadline=deadline, max_addresses=MAX_ADDRESSES)
        )
        self._resolving.add(task)
        task.add_done_callback(self._release_resolution)
        try:
            async with asyncio.timeout_at(deadline):
                await asyncio.wait({task})
            if asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError
            if task.cancelled():
                raise AcquisitionRejected("resolution_failed")
            return task.result()
        except TimeoutError:
            raise AcquisitionRejected("resolution_timeout") from None
        except Exception:
            raise AcquisitionRejected("resolution_failed") from None
        finally:
            # A resolver that delays cancellation still occupies a slot until it exits.
            if not task.done():
                task.cancel()

    @asynccontextmanager
    async def _connect(
        self,
        destination: AuthorizedDestination,
    ) -> AsyncIterator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
        loop = asyncio.get_running_loop()
        sock = None
        writer = None
        try:
            connect_by = min(destination.expires_at, loop.time() + self._limits.connect_seconds)
            if loop.time() >= connect_by:
                raise AcquisitionRejected("destination_expired")
            try:
                async with asyncio.timeout_at(connect_by):
                    sock = await self._dial(destination.address, destination.port)
            except TimeoutError:
                raise AcquisitionRejected("connection_timeout") from None

            handshake = min(destination.expires_at - loop.time(), self._limits.handshake_seconds)
            if handshake <= 0:
                raise AcquisitionRejected("destination_expired")
            try:
                async with asyncio.timeout(handshake):
                    reader, writer = await asyncio.open_connection(
                        sock=sock,
                        ssl=self._tls,
                        server_hostname=destination.hostname,
                        limit=2 * _CHUNK_BYTES,
                        ssl_handshake_timeout=handshake,
                    )
            except TimeoutError:
                raise AcquisitionRejected("handshake_timeout") from None
            if loop.time() >= destination.expires_at:
                raise AcquisitionRejected("destination_expired")
            yield reader, writer
        finally:
            if writer is not None:
                # Once the streams adopt the socket, the TLS transport owns closure.
                writer.transport.abort()
                with suppress(OSError):
                    await writer.wait_closed()
            elif sock is not None:
                sock.close()

    async def _read(self, reader: asyncio.StreamReader, size: int = _CHUNK_BYTES) -> bytes:
        try:
            async with asyncio.timeout(self._limits.read_seconds):
                return await reader.read(size)
        except TimeoutError:
            raise AcquisitionRejected("read_timeout") from None

    async def _response(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        destination: AuthorizedDestination,
        sink: BinaryIO,
        authenticated: AuthenticatedJsonGet | None,
    ) -> ReceivedBytes | _Redirect:
        connection = h11.Connection(h11.CLIENT, max_incomplete_event_size=_HEADER_BYTES)
        request_headers = [
            (b"Host", destination.hostname.encode("ascii")),
            (b"Connection", b"close"),
            (b"Accept-Encoding", b"identity"),
        ]
        if authenticated is not None:
            if destination.source.candidate != authenticated.destination:
                raise AcquisitionRejected("credential_target_denied")
            request_headers.extend(
                [
                    (b"Accept", authenticated.accept),
                    (b"Authorization", b"Bearer " + authenticated.token),
                ]
            )
        request = h11.Request(
            method=b"GET",
            target=destination.request_target.encode("ascii"),
            headers=request_headers,
        )
        wire = (connection.send(request) or b"") + (connection.send(h11.EndOfMessage()) or b"")
        if len(wire) > _HEADER_BYTES:
            raise AcquisitionRejected("request_headers_too_large")
        writer.write(wire)
        await writer.drain()

        received = 0
        while True:
            data = await self._read(reader)
            received += len(data)
            connection.receive_data(data)
            event = connection.next_event()
            if event is not h11.NEED_DATA:
                break
        if received - len(connection.trailing_data[0]) > _HEADER_BYTES:
            raise AcquisitionRejected("response_headers_too_large")
        if not isinstance(event, h11.Response) or event.http_version != b"1.1":
            raise AcquisitionRejected("unsupported_response")
        status = event.status_code

        if authenticated is not None:
            if status != 200:
                reason = {
                    401: "metadata_unauthorized",
                    403: "metadata_forbidden",
                    404: "metadata_missing",
                    429: "metadata_rate_limited",
                }.get(status, "metadata_status_denied")
                raise AcquisitionRejected(reason)
            media_types = [value for name, value in event.headers if name == b"content-type"]
            if len(media_types) != 1 or media_types[0].split(b";", 1)[0].strip().lower() not in {
                b"application/json",
                b"application/vnd.vimeo.video+json",
                b"application/vnd.vimeo.*+json",
            }:
                raise AcquisitionRejected("metadata_content_type_denied")
        headers = dict(event.headers)
        if b"transfer-encoding" in headers or b"content-encoding" in headers:
            raise AcquisitionRejected("unsupported_response_encoding")
        if b"content-length" not in headers or b"content-range" in headers:
            raise AcquisitionRejected("unsupported_response_length")
        declared = int(headers[b"content-length"])
        if declared > self._limits.max_bytes:
            raise AcquisitionRejected("response_too_large")

        location = None
        if status in _REDIRECTS:
            locations = [value for name, value in event.headers if name == b"location"]
            if declared != 0 or len(locations) != 1 or not locations[0].isascii():
                raise AcquisitionRejected("invalid_redirect")
            location = locations[0].decode("ascii")
        elif status != 200:
            raise AcquisitionRejected("unsupported_response_status")

        size = 0
        digest = hashlib.sha256()
        while True:
            event = connection.next_event()
            if isinstance(event, h11.EndOfMessage):
                break
            if isinstance(event, h11.Data):
                size += len(event.data)
                if size > self._limits.max_bytes:
                    raise AcquisitionRejected("response_too_large")
                sink.write(event.data)
                digest.update(event.data)
            elif event is h11.NEED_DATA:
                connection.receive_data(await self._read(reader))
            else:
                raise AcquisitionRejected("incomplete_response")
        if size != declared or connection.trailing_data[0] or await self._read(reader, 1):
            raise AcquisitionRejected("inconsistent_response_length")
        if location is not None:
            return _Redirect(location, status)
        sink.seek(0)
        return ReceivedBytes(sink, size, digest.hexdigest(), destination.source)

    async def _download(
        self, url: str, sink: BinaryIO, deadline: float, authenticated: AuthenticatedJsonGet | None
    ) -> ReceivedBytes:
        loop = asyncio.get_running_loop()
        visited: set[tuple[str, str, str | None]] = set()
        max_redirects = 0 if authenticated is not None else self._limits.max_redirects
        for hop in range(max_redirects + 1):
            source = self._policy.assess(url)
            candidate = source.candidate
            if authenticated is not None and candidate != authenticated.destination:
                raise AcquisitionRejected("credential_target_denied")
            identity = (candidate.hostname, candidate.path or "/", candidate.query)
            if identity in visited:
                raise AcquisitionRejected("redirect_loop")
            visited.add(identity)
            answer = await self._resolve(candidate.hostname, deadline)
            now = loop.time()
            destination = self._policy.bind(
                source,
                answer,
                now=now,
                deadline=min(deadline, now + _HOP_SECONDS),
            )
            try:
                async with asyncio.timeout_at(destination.expires_at):
                    async with self._connect(destination) as (reader, writer):
                        result = await self._response(
                            reader, writer, destination, sink, authenticated
                        )
            except TimeoutError:
                raise AcquisitionRejected("destination_deadline") from None
            if loop.time() >= destination.expires_at:
                raise AcquisitionRejected("destination_deadline")
            if isinstance(result, ReceivedBytes):
                return result
            if hop == max_redirects:
                raise AcquisitionRejected("redirect_limit")
            if self._permits_redirect is not None and not self._permits_redirect(
                source, result.location, result.status
            ):
                raise AcquisitionRejected("redirect_scope_denied")
            url = result.location
        raise AssertionError("unreachable redirect state")

    async def wait_for_resolution_exit(self) -> None:
        """Keep the calling boundary occupied until even a slow resolver has exited."""
        cancelled = False
        while outstanding := {task for task in self._resolving if not task.done()}:
            try:
                await asyncio.wait(outstanding)
            except asyncio.CancelledError:
                cancelled = True
        if cancelled:
            raise asyncio.CancelledError

    def download(self, url: str) -> AbstractAsyncContextManager[ReceivedBytes]:
        return self._receive(url, None)

    def get_authenticated_json(
        self, request: AuthenticatedJsonGet
    ) -> AbstractAsyncContextManager[ReceivedBytes]:
        return self._receive(request.url, request)

    @asynccontextmanager
    async def _receive(
        self, url: str, authenticated: AuthenticatedJsonGet | None
    ) -> AsyncIterator[ReceivedBytes]:
        """Expose completed bytes from a private, disposable scratch descriptor."""
        if self._active >= _MAX_IN_FLIGHT:
            raise AcquisitionRejected("transport_capacity")
        deadline = asyncio.get_running_loop().time() + self._limits.total_seconds
        self._active += 1
        try:
            try:
                sink: BinaryIO = (
                    BytesIO()
                    if self._scratch is None
                    else TemporaryFile(mode="w+b", dir=self._scratch)
                )
            except OSError:
                raise AcquisitionRejected("private_scratch_unavailable") from None
            with sink:
                try:
                    async with asyncio.timeout_at(deadline):
                        result = await self._download(url, sink, deadline, authenticated)
                except TimeoutError:
                    raise AcquisitionRejected("overall_deadline") from None
                except ssl.SSLError:
                    raise AcquisitionRejected("tls_failed") from None
                except OSError, h11.ProtocolError:
                    raise AcquisitionRejected("transfer_failed") from None
                yield result
        finally:
            self._active -= 1


@dataclass(frozen=True, slots=True)
class SyntheticHttpsTransfer:
    """Explicit integration composition for loopback TLS and a disposable trust root."""

    resolver: Resolver
    sources: SourcePolicy
    ca_file: Path
    boundary_id = None

    @asynccontextmanager
    async def download(self, url: str, grant: AcquisitionGrant) -> AsyncIterator[ReceivedBytes]:
        scope = grant.scope
        if not 0 < scope.max_bytes <= MAX_INPUT_BYTES or any(
            not host.endswith(".test") for host in scope.destination_hosts
        ):
            raise AcquisitionRejected("invalid_synthetic_scope")
        policy = AcquisitionPolicy(
            self.sources,
            permits_source=scope.permits,
            permits_addresses=lambda records: all(
                address in {"127.0.0.1", "::1"} for address in records
            ),
        )
        transport = HttpsTransport(
            self.resolver,
            scratch=None,
            policy=policy,
            limits=TransferLimits(max_bytes=scope.max_bytes),
            ca_file=self.ca_file,
        )
        try:
            async with transport.download(url) as received:
                yield received
        finally:
            await transport.wait_for_resolution_exit()
