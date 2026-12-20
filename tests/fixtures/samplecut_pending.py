"""Serve a controlled SampleCut response or hold it open until cancellation."""

import argparse
import asyncio
import json
from contextlib import suppress
from pathlib import Path

from uvibe.bootstrap.samplecut import pilot_settings, processor
from uvibe.bootstrap.worker import run
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.samplecut import MAX_MP3_BYTES
from uvibe.features.media_sources.youtube import validate_youtube_source
from uvibe.infrastructure.database.connections import database
from uvibe.infrastructure.observability.logging import configure_logging
from uvibe.infrastructure.samplecut import SampleCut, Streams


async def verify(*, error: Path | None = None, sequence: Path | None = None) -> None:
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
            assert b"\r\nauthorization:" not in headers.lower()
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
            async with pool.connection() as conn:
                result = await conn.execute(
                    """SELECT j.id, a.generation FROM uvibe.jobs j JOIN uvibe.attempts a
                       ON (a.job_id, a.generation) = (j.id, j.generation)
                       WHERE j.youtube_video_id = %s AND j.state = 'running'
                       AND a.claimed_at IS NOT NULL AND a.outcome IS NULL""",
                    (video.video_id,),
                )
                ((job_id, generation),) = await result.fetchall()
            requests += 1
            print(f"samplecut fixture request {job_id} {generation}", flush=True)
            media = sequence / f"{video.video_id}.mp3" if sequence is not None else None
            if media is not None and media.is_file():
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
            if error is not None:
                writer.write(error.read_bytes())
                await writer.drain()
                return
            print("samplecut request pending", flush=True)
            assert not await reader.read(1)
            disconnected.set()
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    async with (
        database(settings, "uvibe_worker") as pool,
        await asyncio.start_server(pending, "127.0.0.1", 0) as server,
    ):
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
        if error is None and sequence is None:
            async with asyncio.timeout(3):
                await disconnected.wait()
            print("samplecut request disconnected", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--error-response", type=Path)
    parser.add_argument("--sequence", type=Path)
    args = parser.parse_args()
    asyncio.run(verify(error=args.error_response, sequence=args.sequence))
