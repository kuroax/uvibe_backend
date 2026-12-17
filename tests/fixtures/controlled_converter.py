"""Client for the synthetic converter contract on a disposable loopback origin."""

import asyncio
import hashlib
import json
from dataclasses import dataclass
from typing import BinaryIO
from urllib.parse import quote

from httpx2 import AsyncClient, HTTPError, Response

from uvibe.features.conversions.application import Checkpoint, ProcessingFailed
from uvibe.features.conversions.domain import Failure
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.infrastructure.multimedia.client import watch_authority

MAX_MP3_BYTES = 7 * 1024**2
MAX_METADATA_BYTES = 4096
CHUNK_BYTES = 64 * 1024
POLL_INTERVAL = 0.1


async def metadata(response: Response) -> dict[str, object]:
    require_response(response, "application/json")
    body = bytearray()
    async for chunk in response.aiter_raw():
        if len(body) + len(chunk) > MAX_METADATA_BYTES:
            raise ProcessingFailed(Failure.INTEGRITY)
        body.extend(chunk)
    try:
        data = json.loads(body)
    except ValueError, RecursionError:
        raise ProcessingFailed(Failure.INTEGRITY) from None
    if not isinstance(data, dict):
        raise ProcessingFailed(Failure.INTEGRITY)
    return data


def require_response(response: Response, content_type: str) -> None:
    if response.status_code != 200:
        raise ProcessingFailed(Failure.PROCESS)
    if (
        response.headers.get("content-type", "").split(";", 1)[0].strip().lower() != content_type
        or response.headers.get("content-encoding", "identity").lower() != "identity"
    ):
        raise ProcessingFailed(Failure.INTEGRITY)


@dataclass(frozen=True)
class ControlledConverter:
    port: int

    async def fetch(
        self, video: YouTubeVideo, output: BinaryIO, checkpoint: Checkpoint, deadline: float
    ) -> tuple[int, str] | None:
        authority = asyncio.create_task(watch_authority(checkpoint))
        transfer = asyncio.create_task(self.transfer(video, output))
        try:
            async with asyncio.timeout_at(deadline):
                done, _ = await asyncio.wait(
                    {authority, transfer}, return_when=asyncio.FIRST_COMPLETED
                )
                return None if authority in done else transfer.result()
        except TimeoutError:
            raise ProcessingFailed(Failure.DEADLINE) from None
        except HTTPError:
            raise ProcessingFailed(Failure.PROCESS) from None
        finally:
            authority.cancel()
            transfer.cancel()
            await asyncio.gather(authority, transfer, return_exceptions=True)

    async def transfer(self, video: YouTubeVideo, output: BinaryIO) -> tuple[int, str]:
        async with AsyncClient(
            base_url=f"http://127.0.0.1:{self.port}",
            trust_env=False,
            follow_redirects=False,
            timeout=None,
            headers={"Accept-Encoding": "identity"},
        ) as client:
            async with client.stream(
                "POST", "/convert/", json={"url": video.canonical_url, "format": "mp3"}
            ) as response:
                submitted = await metadata(response)
            job_id = submitted.get("jobid")
            if (
                not isinstance(job_id, str)
                or not 0 < len(job_id) <= 128
                or not job_id.isascii()
                or not job_id.isprintable()
            ):
                raise ProcessingFailed(Failure.INTEGRITY)
            path = f"/files/{quote(job_id, safe='')}.mp3"
            while True:
                async with client.stream("GET", "/convert/", params={"jobid": job_id}) as response:
                    status = await metadata(response)
                match status.get("status"):
                    case "processing":
                        await asyncio.sleep(POLL_INTERVAL)
                    case "completed" if status.get("download_path") == path:
                        break
                    case "failed":
                        raise ProcessingFailed(Failure.PROCESS)
                    case _:
                        raise ProcessingFailed(Failure.INTEGRITY)
            async with client.stream("GET", path) as response:
                return await self.download(response, output)

    async def download(self, response: Response, output: BinaryIO) -> tuple[int, str]:
        require_response(response, "audio/mpeg")
        size = 0
        digest = hashlib.sha256()
        async for chunk in response.aiter_raw(chunk_size=CHUNK_BYTES):
            size += len(chunk)
            if size > MAX_MP3_BYTES:
                raise ProcessingFailed(Failure.RESOURCE)
            if output.write(chunk) != len(chunk):
                raise ProcessingFailed(Failure.STORAGE)
            digest.update(chunk)
        if not size:
            raise ProcessingFailed(Failure.INTEGRITY)
        return size, digest.hexdigest()
