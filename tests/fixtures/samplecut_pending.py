"""Serve a controlled SampleCut response or hold it open until cancellation."""

import asyncio
import json
import sys
from contextlib import suppress
from pathlib import Path

from uvibe.bootstrap.samplecut import pilot_settings, processor
from uvibe.bootstrap.worker import run
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.samplecut import MAX_MP3_BYTES
from uvibe.features.media_sources.youtube import validate_youtube_source
from uvibe.infrastructure.observability.logging import configure_logging
from uvibe.infrastructure.samplecut import SampleCut, Streams


async def verify(mp3: Path | None, error: Path | None = None, sequence: Path | None = None) -> None:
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
            lengths = [
                int(line.split(b":", 1)[1])
                for line in headers.split(b"\r\n")
                if line.lower().startswith(b"content-length:")
            ]
            assert len(lengths) == 1 and 0 < lengths[0] <= 1024
            payload = json.loads(await reader.readexactly(lengths[0]))
            video = validate_youtube_source(payload["url"])
            assert video.video_id in settings.samplecut_sources
            assert payload == {"url": video.canonical_url, "format": "mp3", "response": "file"}
            requests += 1
            print(f"samplecut fixture request {video.video_id}", flush=True)
            if error is not None:
                writer.write(error.read_bytes())
                await writer.drain()
                return
            media = sequence / f"{video.video_id}.mp3" if sequence is not None else mp3
            if media is not None:
                size = media.stat().st_size
                writer.write(
                    f"HTTP/1.1 200 OK\r\nContent-Type: audio/mpeg\r\n"
                    f"Content-Length: {size}\r\nConnection: close\r\n\r\n".encode("ascii")
                )
                with media.open("rb") as stream:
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

        await run(
            settings,
            storage=storage,
            processor=processor(settings, storage, SampleCut(connect)),
            wait=sequence is not None,
        )
        if sequence is None:
            assert requests == 1
        if mp3 is None and error is None and sequence is None:
            async with asyncio.timeout(3):
                await disconnected.wait()
            print("samplecut request disconnected", flush=True)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--error-response"]:
        asyncio.run(verify(None, error=Path(sys.argv[2])))
    elif sys.argv[1:2] == ["--sequence"]:
        asyncio.run(verify(None, sequence=Path(sys.argv[2])))
    else:
        asyncio.run(verify(Path(sys.argv[1]) if len(sys.argv) == 2 else None))
