"""Fixed synthetic TCP dialer and opaque stream relay. It never resolves a hostname."""

import asyncio
import os
import signal
import socket
import struct
from contextlib import suppress
from ipaddress import ip_address
from pathlib import Path

from uvibe.features.media_sources.acquisition import AcquisitionRejected, NumericAddress
from uvibe.infrastructure.acquisition import connect_numeric
from uvibe.infrastructure.fetch.local import (
    CHUNK_BYTES,
    COORDINATOR_PEER,
    DIAL_SOCKET,
    DIALER_PEER,
    FETCH_PEER,
    close_stream,
    listener,
    peer_identity,
)

DNS_ADDRESS = ip_address("172.30.248.2")
DNS_PORT = 53
TLS_ADDRESSES = frozenset({ip_address("172.30.248.3"), ip_address("fd42:7576:6962:65::4")})
VIMEO_API_ADDRESS = ip_address("172.30.248.7")
_ALLOWED = frozenset(
    {
        (DNS_ADDRESS, DNS_PORT),
        *((address, 443) for address in TLS_ADDRESSES),
    }
)
_VIMEO_METADATA = frozenset({(DNS_ADDRESS, DNS_PORT), (VIMEO_API_ADDRESS, 443)})
_ENDPOINT = struct.Struct("!B16sH")
_READY = b"\x01"
_MAX_RELAYS = 8
_MAX_WIRE_BYTES = 512 * 1024


def _encode(address: NumericAddress, port: int) -> bytes:
    return _ENDPOINT.pack(address.version, address.packed.ljust(16, b"\0"), port)


async def dial(address: NumericAddress, port: int, path: Path = DIAL_SOCKET) -> socket.socket:
    """Create a Unix stream to a trusted relay that has verified the numeric peer."""
    loop = asyncio.get_running_loop()
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.setblocking(False)
        await loop.sock_connect(sock, str(path))
        if peer_identity(sock) != DIALER_PEER:
            raise AcquisitionRejected("egress_peer_denied")
        await loop.sock_sendall(sock, _encode(address, port))
        if await loop.sock_recv(sock, 1) != _READY:
            raise AcquisitionRejected("egress_denied")
        return sock
    except BaseException:
        sock.close()
        raise


async def _copy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    remaining = _MAX_WIRE_BYTES
    while data := await reader.read(CHUNK_BYTES):
        remaining -= len(data)
        if remaining < 0:
            raise AcquisitionRejected("relay_byte_limit")
        writer.write(data)
        await writer.drain()
    writer.write_eof()


async def _relay(sock: socket.socket, endpoints: frozenset[tuple[NumericAddress, int]]) -> None:
    with sock:
        try:
            reader, writer = await asyncio.open_connection(sock=sock, limit=CHUNK_BYTES)
        except OSError:
            return
        try:
            async with asyncio.timeout(1):
                requested = await reader.readexactly(_ENDPOINT.size)
                version, packed, port = _ENDPOINT.unpack(requested)
                address = ip_address(packed[:4] if version == 4 else packed)
                if requested != _encode(address, port) or (address, port) not in endpoints:
                    return
                upstream = await connect_numeric(address, port)
            with upstream:
                remote_reader, remote_writer = await asyncio.open_connection(
                    sock=upstream, limit=CHUNK_BYTES
                )
                try:
                    writer.write(_READY)
                    async with asyncio.timeout(6), asyncio.TaskGroup() as tasks:
                        tasks.create_task(_copy(reader, remote_writer))
                        tasks.create_task(_copy(remote_reader, writer))
                finally:
                    await close_stream(remote_writer)
        except* AcquisitionRejected, asyncio.IncompleteReadError, OSError:
            pass
        finally:
            await close_stream(writer)


async def serve(*, vimeo_metadata: bool = False) -> None:
    loop = asyncio.get_running_loop()
    main = asyncio.current_task()
    if main is not None:
        loop.add_signal_handler(signal.SIGTERM, main.cancel)
    active: set[asyncio.Task[None]] = set()
    peers = {FETCH_PEER: _ALLOWED}
    if vimeo_metadata:
        peers[COORDINATOR_PEER] = _VIMEO_METADATA
    with listener(DIAL_SOCKET) as server:
        async with asyncio.TaskGroup() as tasks:
            while True:
                sock, _ = await loop.sock_accept(server)
                try:
                    endpoints = peers.get(peer_identity(sock))
                except OSError:
                    endpoints = None
                if endpoints is not None and len(active) < _MAX_RELAYS:
                    task = tasks.create_task(_relay(sock, endpoints))
                    active.add(task)
                    task.add_done_callback(active.discard)
                else:
                    sock.close()


if __name__ == "__main__":
    if (os.geteuid(), os.getegid()) != DIALER_PEER:
        raise SystemExit("invalid synthetic dialer identity")
    with suppress(asyncio.CancelledError):
        asyncio.run(serve(vimeo_metadata=os.environ.get("UVIBE_SYNTHETIC_VIMEO") == "1"))
