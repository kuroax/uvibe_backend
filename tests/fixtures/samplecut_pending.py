"""Serve a controlled SampleCut response or hold it open until cancellation."""

import asyncio
import sys
from contextlib import suppress
from pathlib import Path

from uvibe.bootstrap.samplecut import pilot_settings
from uvibe.bootstrap.worker import run
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.samplecut import (
    LENGTH_TOLERANCE,
    MAX_MP3_BYTES,
    MEDIA_SECONDS,
    SampleCutProcessor,
)
from uvibe.infrastructure.multimedia.client import IsolatedMedia
from uvibe.infrastructure.observability.logging import configure_logging
from uvibe.infrastructure.samplecut import PAYLOAD, SampleCut, Streams


async def verify(mp3: Path | None, error: Path | None = None) -> None:
    settings = pilot_settings()
    configure_logging(settings.log_level)
    storage = PrivateStorage(settings.storage_root, max_artifact_bytes=MAX_MP3_BYTES)
    disconnected = asyncio.Event()
    requests = 0

    async def pending(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal requests
        try:
            headers = await reader.readuntil(b"\r\n\r\n")
            assert headers.startswith(b"POST /v1/downloads HTTP/1.1\r\n")
            assert b"\r\nHost: api.samplecut.app\r\n" in headers
            assert b"\r\nX-Client-Name: Uvibe\r\n" in headers
            assert await reader.readexactly(len(PAYLOAD)) == PAYLOAD
            requests += 1
            if error is not None:
                writer.write(error.read_bytes())
                await writer.drain()
                return
            if mp3 is not None:
                size = mp3.stat().st_size
                writer.write(
                    f"HTTP/1.1 200 OK\r\nContent-Type: audio/mpeg\r\n"
                    f"Content-Length: {size}\r\nConnection: close\r\n\r\n".encode("ascii")
                )
                with mp3.open("rb") as stream:
                    while chunk := stream.read(64 * 1024):
                        writer.write(chunk)
                        await writer.drain()
                return
            print("samplecut request pending", flush=True)
            assert not await reader.read(1)
            disconnected.set()
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    async with await asyncio.start_server(pending, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]

        async def connect() -> Streams:
            return await asyncio.open_connection("127.0.0.1", port)

        processor = SampleCutProcessor(
            storage,
            SampleCut(connect).acquire,
            IsolatedMedia(
                mp3_validation_bytes=MAX_MP3_BYTES,
                mp3_validation_seconds=MEDIA_SECONDS + LENGTH_TOLERANCE,
            ),
            settings.execution_seconds,
            settings.storage_headroom_bytes,
        )
        await run(settings, storage=storage, processor=processor, wait=False)
        assert requests == 1
        if mp3 is None and error is None:
            async with asyncio.timeout(3):
                await disconnected.wait()
            print("samplecut request disconnected", flush=True)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--error-response"]:
        asyncio.run(verify(None, error=Path(sys.argv[2])))
    else:
        asyncio.run(verify(Path(sys.argv[1]) if len(sys.argv) == 2 else None))
