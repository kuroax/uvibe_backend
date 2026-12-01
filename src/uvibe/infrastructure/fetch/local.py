"""Linux pathname sockets for the isolated synthetic acquisition composition."""

import asyncio
import os
import socket
import struct
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Protocol

FETCH_PEER = (10004, 10001)
COORDINATOR_PEER = (10001, 10001)
DIALER_PEER = (10005, 10001)
FETCH_SOCKET = Path("/run/uvibe-fetch/fetch.sock")
DIAL_SOCKET = Path("/run/uvibe-egress/dial.sock")
CHUNK_BYTES = 8192


class _PeerSocket(Protocol):
    def getsockopt(self, level: int, option: int, size: int, /) -> bytes: ...


def peer_identity(sock: _PeerSocket) -> tuple[int, int]:
    option = getattr(socket, "SO_PEERCRED", None)
    if option is None:
        raise OSError("Linux peer credentials unavailable")
    credentials = struct.Struct("=iII")
    # Across PID namespaces the peer PID may be zero. UID and GID remain usable.
    _, uid, gid = credentials.unpack(sock.getsockopt(socket.SOL_SOCKET, option, credentials.size))
    return uid, gid


@contextmanager
def listener(path: Path) -> Iterator[socket.socket]:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.setblocking(False)
        previous = os.umask(0o117)
        try:
            # Refuse to replace a listener. Each launch uses a fresh socket volume.
            sock.bind(str(path))
        finally:
            os.umask(previous)
        sock.listen(4)
        try:
            yield sock
        finally:
            path.unlink(missing_ok=True)


async def close_stream(writer: asyncio.StreamWriter) -> None:
    writer.transport.abort()
    with suppress(OSError, TimeoutError):
        async with asyncio.timeout(0.5):
            await writer.wait_closed()
