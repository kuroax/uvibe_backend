"""Relay the producer's loopback proxy connection over private Compose IPC."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from pathlib import Path

CONTROL = Path("/run/uvibe-egress/control.sock")
STREAM = CONTROL.with_name("stream.sock")
PROXY_HOST = "127.0.0.1"
PROXY_PORT = 8080


@asynccontextmanager
async def relay(
    upstream: Callable[[], Awaitable[tuple[asyncio.StreamReader, asyncio.StreamWriter]]],
    *,
    unix: Path | None = None,
) -> AsyncIterator[asyncio.Server]:
    connections: set[asyncio.Task[None]] = set()

    async def copy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        while chunk := await reader.read(16384):
            writer.write(chunk)
            await writer.drain()
        writer.write_eof()

    async def forward(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            remote_reader, remote_writer = await upstream()
            try:
                async with asyncio.TaskGroup() as tasks:
                    tasks.create_task(copy(reader, remote_writer))
                    tasks.create_task(copy(remote_reader, writer))
            except* OSError:
                pass
            finally:
                remote_writer.close()
        except OSError:
            pass
        finally:
            writer.close()

    def accept(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if len(connections) >= 8:
            writer.close()
            return
        task = asyncio.create_task(forward(reader, writer))
        connections.add(task)
        task.add_done_callback(connections.discard)

    server = (
        await asyncio.start_unix_server(accept, unix, start_serving=False)
        if unix is not None
        else await asyncio.start_server(accept, PROXY_HOST, 0, start_serving=False)
    )
    try:
        if unix is not None:
            unix.chmod(0o660)
        await server.start_serving()
        yield server
    finally:
        server.close()
        server.abort_clients()
        for connection in connections:
            connection.cancel()
        await asyncio.gather(*connections, return_exceptions=True)
        await server.wait_closed()


@asynccontextmanager
async def control(limit: int) -> AsyncIterator[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
    reader, writer = await asyncio.open_unix_connection(CONTROL, limit=limit)
    try:
        yield reader, writer
    finally:
        writer.close()
        with suppress(OSError):
            await writer.wait_closed()
