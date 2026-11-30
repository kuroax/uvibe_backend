"""Real TCP and TLS on disposable Linux loopback, with synthetic DNS and private roots."""

import asyncio
import hashlib
import os
import shutil
import socket
import ssl
import subprocess
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile

import pytest

from uvibe.features.media_sources.acquisition import (
    MAX_ADDRESSES,
    AcquisitionPolicy,
    AcquisitionRejected,
    Resolution,
)
from uvibe.features.media_sources.providers import ProviderPolicy, SourcePolicy
from uvibe.infrastructure import acquisition
from uvibe.infrastructure.acquisition import HttpsTransport, TransferLimits

pytestmark = pytest.mark.skipif(
    os.getenv("UVIBE_LOCAL_TLS_TESTS") != "1", reason="requires isolated test network and port 443"
)
ORIGIN = "origin.uvibe.test"
SECOND = "second.uvibe.test"
URL = f"https://{ORIGIN}/media/one"
V4 = "127.0.0.1"
V6 = "::1"
HEAD = b"HTTP/1.1 200 OK\r\n"
BODY = b"disposable acquisition bytes\n" * 900


def reply(body: bytes = BODY) -> bytes:
    return HEAD + f"Content-Length: {len(body)}\r\n\r\n".encode() + body


def redirect(location: str) -> bytes:
    return f"HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\n\r\n".encode()


@dataclass
class Certificates:
    ca: Path
    trusted: ssl.SSLContext
    unknown: ssl.SSLContext
    wrong_name: ssl.SSLContext
    expired: ssl.SSLContext


@pytest.fixture(scope="module")
def certificates() -> Iterator[Certificates]:
    # No CA material survives the suite. A fresh root signs the deliberately expired leaf too.
    with TemporaryDirectory(prefix="uvibe-ca-") as directory:
        path = Path(directory)
        executable = shutil.which("openssl")
        assert executable is not None

        def openssl(*arguments: str) -> None:
            result = subprocess.run(  # noqa: S603
                [executable, *arguments], cwd=path, capture_output=True, timeout=10, check=False
            )
            assert result.returncode == 0, result.stderr.decode()

        for root in ("ca", "unknown-ca"):
            openssl(
                "req",
                "-x509",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:P-256",
                "-noenc",
                "-subj",
                f"/CN=Uvibe disposable {root}",
                "-days",
                "1",
                "-keyout",
                f"{root}.key",
                "-out",
                f"{root}.pem",
                "-addext",
                "basicConstraints=critical,CA:TRUE",
                "-addext",
                "keyUsage=critical,keyCertSign,cRLSign",
            )

        def leaf(
            name: str, hosts: str, *, root: str = "ca", expired: bool = False
        ) -> ssl.SSLContext:
            openssl(
                "req",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:P-256",
                "-noenc",
                "-subj",
                f"/CN={ORIGIN}",
                "-keyout",
                f"{name}.key",
                "-out",
                f"{name}.csr",
                "-addext",
                f"subjectAltName={hosts}",
                "-addext",
                "extendedKeyUsage=serverAuth",
            )
            validity = (
                ("-not_before", "20200101000000Z", "-not_after", "20200102000000Z")
                if expired
                else ("-days", "1")
            )
            openssl(
                "x509",
                "-req",
                "-in",
                f"{name}.csr",
                "-CA",
                f"{root}.pem",
                "-CAkey",
                f"{root}.key",
                "-CAcreateserial",
                *validity,
                "-copy_extensions",
                "copy",
                "-out",
                f"{name}.pem",
            )
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(path / f"{name}.pem", path / f"{name}.key")
            return context

        hosts = f"DNS:{ORIGIN},DNS:{SECOND}"
        yield Certificates(
            path / "ca.pem",
            leaf("trusted", hosts),
            leaf("unknown", hosts, root="unknown-ca"),
            leaf("wrong", "DNS:other.uvibe.test"),
            leaf("expired", hosts, expired=True),
        )


@pytest.fixture
def scratch() -> Iterator[Path]:
    with TemporaryDirectory(prefix="uvibe-private-") as directory:
        yield Path(directory)


class SyntheticResolver:
    def __init__(self, **answers: tuple[tuple[str, ...], tuple[str, ...]]) -> None:
        self.answers = answers or {ORIGIN: ((V4,), ()), SECOND: ((), (V6,))}
        self.calls: list[str] = []

    async def resolve(self, hostname: str, *, deadline: float, max_addresses: int) -> Resolution:
        self.calls.append(hostname)
        assert max_addresses == MAX_ADDRESSES
        assert deadline > asyncio.get_running_loop().time()
        ipv4, ipv6 = self.answers[hostname]
        return Resolution(hostname, ipv4, ipv6, asyncio.get_running_loop().time() + 10)


def local_policy(
    addresses: Sequence[str] = (V4, V6),
) -> AcquisitionPolicy:
    return AcquisitionPolicy(
        SourcePolicy((ProviderPolicy("synthetic", frozenset({ORIGIN, SECOND}), "/media/", True),)),
        permits_source=lambda source: (
            source.provider is not None
            and source.provider.source_id in {"one", "two", "hop1", "hop2", "hop3", "hop4"}
        ),
        permits_addresses=lambda records: all(address in addresses for address in records),
    )


def transport(
    certificates: Certificates,
    scratch: Path,
    resolver: SyntheticResolver | None = None,
    **limits: float | int,
) -> HttpsTransport:
    return HttpsTransport(
        resolver or SyntheticResolver(),
        policy=local_policy(),
        scratch=scratch,
        ca_file=certificates.ca,
        limits=TransferLimits(**limits),
    )


type Handler = Callable[[asyncio.StreamReader, asyncio.StreamWriter], Awaitable[None]]


@asynccontextmanager
async def serve(
    handler: Handler,
    tls: ssl.SSLContext | None,
    address: str = V4,
    port: int = 443,
) -> AsyncIterator[int]:
    async with asyncio.TaskGroup() as tasks:

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                await handler(reader, writer)
            finally:
                writer.close()
                with suppress(OSError):
                    await writer.wait_closed()

        listener = await asyncio.start_server(
            lambda r, w: tasks.create_task(handle(r, w)),
            address,
            port,
            ssl=tls,
            reuse_address=True,
        )
        async with listener:
            yield listener.sockets[0].getsockname()[1]


def responding(data: bytes) -> Handler:
    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readuntil(b"\r\n\r\n")
        writer.write(data)
        await writer.drain()

    return handle


async def reject(adapter: HttpsTransport, expected: str, url: str = URL) -> None:
    with pytest.raises(AcquisitionRejected, match=f"^{expected}$"):
        async with adapter.download(url):
            pytest.fail("bytes released after a rejected transfer")


def run(operation: Callable[[], Awaitable[None]]) -> None:
    async def bounded() -> None:
        async with asyncio.timeout(7):
            await operation()

    asyncio.run(bounded())


def test_bound_get_uses_authorized_ip_sni_host_and_no_dns_or_proxy(
    certificates: Certificates,
    scratch: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def scenario() -> None:
        resolver = SyntheticResolver(**{ORIGIN: ((V4,), (V6,))})
        seen: list[str | None] = []

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            assert writer.get_extra_info("sockname") == (V4, 443)
            assert await reader.readuntil(b"\r\n\r\n") == (
                b"GET /media/one HTTP/1.1\r\nHost: origin.uvibe.test\r\n"
                b"Connection: close\r\nAccept-Encoding: identity\r\n\r\n"
            )
            writer.write(reply())
            await writer.drain()

        async def unexpected_dns(*args: object, **kwargs: object) -> None:
            pytest.fail("transport attempted a second DNS lookup")

        certificates.trusted.set_servername_callback(lambda _sock, name, _: seen.append(name))
        try:
            async with serve(handle, certificates.trusted):
                for variable in ("HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"):
                    monkeypatch.setenv(variable, "http://test:unused@127.0.0.2:9")
                monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", unexpected_dns)
                async with transport(certificates, scratch, resolver).download(URL) as result:
                    assert result.size == len(BODY)
                    assert result.sha256 == hashlib.sha256(BODY).hexdigest()
                    assert result.stream.read() == BODY
                    assert not list(scratch.iterdir())
                assert result.stream.closed
                assert seen == [ORIGIN]
                assert resolver.calls == [ORIGIN]
        finally:
            certificates.trusted.set_servername_callback(None)

    run(scenario)


def test_default_gate_prevents_resolution(certificates: Certificates, scratch: Path) -> None:
    async def scenario() -> None:
        resolver = SyntheticResolver()
        adapter = HttpsTransport(resolver, scratch=scratch, ca_file=certificates.ca)
        await reject(adapter, "acquisition_scope_denied")
        assert resolver.calls == []

    run(scenario)


@pytest.mark.parametrize("certificate", ["wrong_name", "unknown", "expired"])
def test_invalid_chain_or_identity(
    certificates: Certificates,
    scratch: Path,
    certificate: str,
) -> None:
    async def scenario() -> None:
        async with serve(responding(reply()), getattr(certificates, certificate)):
            await reject(transport(certificates, scratch), "tls_failed")

    run(scenario)


@pytest.mark.parametrize("wrong_address", [False, True])
def test_real_wrong_peer_is_rejected_before_tls(
    certificates: Certificates,
    scratch: Path,
    monkeypatch: pytest.MonkeyPatch,
    wrong_address: bool,
) -> None:
    async def scenario() -> None:
        closed = asyncio.Event()

        async def wrong_peer(reader: asyncio.StreamReader, _: asyncio.StreamWriter) -> None:
            assert await reader.read() == b""
            closed.set()

        loop = asyncio.get_running_loop()
        dial = loop.sock_connect
        ip = "127.0.0.2" if wrong_address else V4
        async with serve(wrong_peer, None, ip, port=443 if wrong_address else 0) as port:

            async def misdirect(sock: socket.socket, endpoint: tuple[str, int]) -> None:
                assert endpoint == (V4, 443)
                await dial(sock, (ip, port))

            monkeypatch.setattr(loop, "sock_connect", misdirect)
            await reject(transport(certificates, scratch), "connected_peer_mismatch")
            await closed.wait()

    run(scenario)


def test_redirect_reauthorizes_to_distinct_ipv6_peer(
    certificates: Certificates, scratch: Path
) -> None:
    async def scenario() -> None:
        resolver = SyntheticResolver()
        async with (
            serve(responding(redirect(f"https://{SECOND}/media/two")), certificates.trusted),
            serve(responding(reply()), certificates.trusted, V6),
        ):
            async with transport(certificates, scratch, resolver).download(URL) as result:
                assert result.stream.read() == BODY
        assert resolver.calls == [ORIGIN, SECOND]

    run(scenario)


@pytest.mark.parametrize(
    ("location", "error", "resolves"),
    [
        ("http://second.uvibe.test/media/two", "https_required", [ORIGIN]),
        ("/media/two", "https_required", [ORIGIN]),
        ("https://user@second.uvibe.test/media/two", "invalid_url_authority", [ORIGIN]),
        ("https://second.uvibe.test:444/media/two", "default_https_port_required", [ORIGIN]),
        ("https://outside.uvibe.test/media/two", "acquisition_scope_denied", [ORIGIN]),
        (f"https://{ORIGIN}/media/denied", "acquisition_scope_denied", [ORIGIN]),
        (f"https://{SECOND}/media/two", "destination_denied", [ORIGIN, SECOND]),
        (f"https://{ORIGIN.upper()}:443/media/one", "redirect_loop", [ORIGIN]),
    ],
)
def test_prohibited_redirects(
    certificates: Certificates,
    scratch: Path,
    location: str,
    error: str,
    resolves: list[str],
) -> None:
    async def scenario() -> None:
        resolver = SyntheticResolver(**{ORIGIN: ((V4,), ()), SECOND: ((V4,), ("fd00::1",))})
        async with serve(responding(redirect(location)), certificates.trusted):
            await reject(transport(certificates, scratch, resolver), error)
        assert resolver.calls == resolves

    run(scenario)


def test_redirect_count_bounds_same_origin_resolution(
    certificates: Certificates, scratch: Path
) -> None:
    async def scenario() -> None:
        calls = 0
        resolver = SyntheticResolver()

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            nonlocal calls
            calls += 1
            await responding(redirect(f"https://{ORIGIN}/media/hop{calls}"))(reader, writer)

        async with serve(handle, certificates.trusted):
            await reject(transport(certificates, scratch, resolver), "redirect_limit")
        assert calls == 4
        assert resolver.calls == [ORIGIN] * 4

    run(scenario)


@pytest.mark.parametrize(
    ("wire", "error"),
    [
        (
            HEAD + b"Content-Length: 0\r\nX-Large: " + b"a" * 8157 + b"\r\n\r\n",
            "response_headers_too_large|transfer_failed",
        ),
        (HEAD + b"Content-Length: 2\r\nContent-Length: 3\r\n\r\nabc", "transfer_failed"),
        (
            HEAD + b"Content-Length: 3\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            "unsupported_response_encoding",
        ),
        (
            HEAD + b"Content-Length: 4\r\nContent-Encoding: gzip\r\n\r\n1234",
            "unsupported_response_encoding",
        ),
        (HEAD + b"\r\nabc", "unsupported_response_length"),
        (HEAD + b"Content-Length: 4\r\n\r\nabc", "transfer_failed"),
        (HEAD + b"Content-Length: 3\r\n\r\nabcUNDECLARED", "inconsistent_response_length"),
        (HEAD + b"Content-Length: 33\r\n\r\n", "response_too_large"),
        (b"HTTP/1.1 100 Continue\r\n\r\n" + reply(b"abc"), "unsupported_response"),
    ],
)
def test_rejects_unbounded_or_ambiguous_responses(
    certificates: Certificates,
    scratch: Path,
    wire: bytes,
    error: str,
) -> None:
    async def scenario() -> None:
        async with serve(responding(wire), certificates.trusted):
            await reject(transport(certificates, scratch, max_bytes=32), f"({error})")
        assert not list(scratch.iterdir())

    run(scenario)


def test_resolver_timeout_cancellation_and_concurrency_bound(
    certificates: Certificates,
    scratch: Path,
) -> None:
    async def scenario() -> None:
        started = asyncio.Event()
        cancelled = asyncio.Queue[None]()
        release = asyncio.Event()
        resolver_tasks: list[asyncio.Task[object]] = []

        class SlowResolver(SyntheticResolver):
            async def resolve(
                self, hostname: str, *, deadline: float, max_addresses: int
            ) -> Resolution:
                started.set()
                resolver_tasks.append(asyncio.current_task())
                try:
                    await asyncio.Future()
                except asyncio.CancelledError:
                    cancelled.put_nowait(None)
                    await release.wait()
                    raise

        resolver = SlowResolver()
        adapter = transport(certificates, scratch, resolver, resolve_seconds=0.08)
        try:
            request = asyncio.create_task(reject(adapter, "unused"))
            await started.wait()
            request.cancel()
            with pytest.raises(asyncio.CancelledError):
                await request
            await cancelled.get()
            for _ in range(3):
                await reject(adapter, "resolution_timeout")
                await cancelled.get()
            await reject(adapter, "resolver_capacity")
            assert len(resolver_tasks) == 4
        finally:
            release.set()
            await asyncio.gather(*resolver_tasks, return_exceptions=True)
        assert all(task.done() for task in resolver_tasks)
        assert not list(scratch.iterdir())

    run(scenario)


def test_real_connect_deadline_with_saturated_linux_listener(
    certificates: Certificates,
    scratch: Path,
) -> None:
    async def scenario() -> None:
        with (
            socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener,
            socket.socket(socket.AF_INET, socket.SOCK_STREAM) as queued,
        ):
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind((V4, 443))
            listener.listen(0)
            queued.setblocking(False)
            await asyncio.get_running_loop().sock_connect(queued, (V4, 443))
            await reject(
                transport(certificates, scratch, connect_seconds=0.12), "connection_timeout"
            )

    run(scenario)


@pytest.mark.parametrize("interrupt", [False, True])
def test_handshake_timeout_and_interruption(
    certificates: Certificates,
    scratch: Path,
    interrupt: bool,
) -> None:
    async def scenario() -> None:
        received_hello = asyncio.Event()
        saw_eof = asyncio.Event()

        async def handle(reader: asyncio.StreamReader, _: asyncio.StreamWriter) -> None:
            assert await reader.readexactly(1) == b"\x16"  # TLS Handshake record.
            received_hello.set()
            if not interrupt:
                await reader.read()
                saw_eof.set()

        async with serve(handle, None):
            adapter = transport(certificates, scratch, handshake_seconds=0.15)
            await reject(adapter, "transfer_failed" if interrupt else "handshake_timeout")
            await received_hello.wait()
            if not interrupt:
                await saw_eof.wait()

    run(scenario)


@pytest.mark.parametrize("overall", [False, True])
def test_read_and_overall_deadlines(
    certificates: Certificates, scratch: Path, overall: bool
) -> None:
    async def scenario() -> None:
        done = asyncio.Event()

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await reader.readuntil(b"\r\n\r\n")
            writer.write(HEAD + b"Content-Length: 128\r\n\r\n1")
            await writer.drain()

            async def wait_for_disconnect() -> None:
                with suppress(ConnectionResetError):
                    assert await reader.read() == b""

            if overall:
                async with asyncio.TaskGroup() as streams:
                    disconnected = streams.create_task(wait_for_disconnect())
                    while not disconnected.done():
                        await asyncio.wait({disconnected}, timeout=0.02)
                        if not disconnected.done():
                            with suppress(OSError):
                                writer.write(b"1")
                                await writer.drain()
            else:
                await wait_for_disconnect()
            done.set()

        async with serve(handle, certificates.trusted):
            adapter = transport(
                certificates,
                scratch,
                total_seconds=0.35 if overall else 2,
                read_seconds=0.15,
            )
            await reject(adapter, "overall_deadline" if overall else "read_timeout")
            await done.wait()

    run(scenario)


def test_answer_expiry_ends_an_active_connection(certificates: Certificates, scratch: Path) -> None:
    async def scenario() -> None:
        class ShortLivedResolver(SyntheticResolver):
            async def resolve(
                self, hostname: str, *, deadline: float, max_addresses: int
            ) -> Resolution:
                return Resolution(hostname, (V4,), (), asyncio.get_running_loop().time() + 0.25)

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await reader.readuntil(b"\r\n\r\n")
            writer.write(HEAD + b"Content-Length: 1\r\n\r\n")
            await writer.drain()
            assert await reader.read() == b""

        async with serve(handle, certificates.trusted):
            await reject(
                transport(certificates, scratch, ShortLivedResolver()), "destination_deadline"
            )

    run(scenario)


def test_cancellation_closes_socket_and_partial_sink(
    certificates: Certificates,
    scratch: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def scenario() -> None:
        staged = asyncio.Event()
        disconnected = asyncio.Event()
        files = []

        class ObservedFile:
            def __enter__(self):
                self.file = TemporaryFile(mode="w+b", dir=scratch)
                files.append(self.file)
                return self

            def __exit__(self, *_):
                self.file.close()

            def write(self, data: bytes) -> int:
                count = self.file.write(data)
                staged.set()
                return count

        async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await reader.readuntil(b"\r\n\r\n")
            writer.write(HEAD + b"Content-Length: 100\r\n\r\npartial")
            await writer.drain()
            assert await reader.read() == b""
            disconnected.set()

        monkeypatch.setattr(acquisition, "TemporaryFile", lambda **_: ObservedFile())
        async with serve(handle, certificates.trusted):
            request = asyncio.create_task(reject(transport(certificates, scratch), "unused"))
            await staged.wait()
            assert files[0].tell() == len(b"partial")
            request.cancel()
            with pytest.raises(asyncio.CancelledError):
                await request
            await disconnected.wait()
        assert files[0].closed
        assert not list(scratch.iterdir())

    run(scenario)
