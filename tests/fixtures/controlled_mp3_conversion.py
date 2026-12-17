"""Exercise the loopback converter through a claimed durable job and protected storage."""

import asyncio
import hashlib
import json
import socket
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from urllib.parse import quote
from uuid import UUID, uuid4

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, Response, StreamingResponse
from httpx2 import ASGITransport, AsyncClient
from psycopg_pool import AsyncConnectionPool

from tests.fixtures.controlled_converter import MAX_MP3_BYTES, ControlledConverter
from tests.fixtures.youtube_conversion import run_tool, settings
from uvibe.bootstrap.api import create_app
from uvibe.bootstrap.runtime import job_store
from uvibe.features.artifacts.application import Artifact
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.application import (
    Checkpoint,
    ExecuteConversion,
    PreparedResult,
    ProcessingFailed,
    YouTubeUnavailable,
)
from uvibe.features.conversions.domain import Attempt, Dispatch, Failure, Job, YouTubeMediaRequest
from uvibe.features.conversions.media import (
    DURATION_TOLERANCE,
    Container,
    MediaInspectionError,
    StreamType,
)
from uvibe.features.conversions.persistence import PostgresJobs, one
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.infrastructure.database.connections import database
from uvibe.infrastructure.multimedia.client import IsolatedMedia
from uvibe.infrastructure.multimedia.inspection import parse_progress
from uvibe.infrastructure.multimedia.protocol import Action
from uvibe.infrastructure.processes import observe_checkpoint
from uvibe.infrastructure.queue import QUEUE, Queue

URL = "https://www.youtube.com/watch?v=0qyR7CCOY_w&list=PL7jzOyEOhW7BhSr3ZLC_LRhY60m1unHhg&index=60"
VIDEO = YouTubeVideo("0qyR7CCOY_w")
DURATION = 285
BIT_RATE = 192_000


@dataclass
class Scenario:
    mode: str
    provider_id: str = field(default_factory=lambda: f"opaque+{uuid4().hex}")
    calls: list[tuple[str, str]] = field(default_factory=list)

    @asynccontextmanager
    async def serve(self, mp3: Path) -> AsyncIterator[ControlledConverter]:
        provider = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

        @provider.post("/convert/")
        async def submit(body: dict[str, str]) -> dict[str, str]:
            assert body == {"url": VIDEO.canonical_url, "format": "mp3"}
            assert not self.calls
            self.calls.append(("submit", self.provider_id))
            return {"jobid": self.provider_id}

        @provider.get("/convert/")
        async def poll(jobid: str) -> dict[str, str]:
            assert jobid == self.provider_id
            self.calls.append(("poll", jobid))
            if len(self.calls) == 2 or self.mode in {"cancelled", "deadline"}:
                return {"status": "processing"}
            if self.mode == "failed":
                return {"status": "failed"}
            if self.mode == "off_origin":
                return {"status": "completed", "download_path": "//127.0.0.1/foreign.mp3"}
            return {"status": "completed", "download_path": f"/files/{quote(jobid, safe='')}.mp3"}

        @provider.get("/files/{jobid}.mp3")
        async def download(jobid: str) -> Response:
            if jobid != self.provider_id:
                raise HTTPException(status_code=404)
            self.calls.append(("download", jobid))
            if self.mode in {"invalid", "digest"}:
                return Response(b"invalid MPEG audio", media_type="audio/mpeg")
            if self.mode == "oversize":

                async def stream() -> AsyncIterator[bytes]:
                    for _ in range(8):
                        yield bytes(1024**2)

                return StreamingResponse(stream(), media_type="audio/mpeg")
            return FileResponse(mp3, media_type="audio/mpeg")

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
            listener.bind(("127.0.0.1", 0))
            server = uvicorn.Server(
                uvicorn.Config(provider, log_level="critical", access_log=False)
            )
            task = asyncio.create_task(server.serve(sockets=[listener]))
            try:
                async with asyncio.timeout(5):
                    while not server.started:
                        if task.done():
                            task.result()
                            raise RuntimeError("controlled converter stopped during startup")
                        await asyncio.sleep(0.01)
                yield ControlledConverter(listener.getsockname()[1])
            finally:
                server.should_exit = True
                await task


@dataclass(frozen=True)
class ControlledProcessor:
    storage: PrivateStorage
    converter: ControlledConverter
    expected: tuple[int, str]
    execution_seconds: int
    storage_headroom_bytes: int

    async def prepare(self, attempt: Attempt, checkpoint: Checkpoint) -> PreparedResult | None:
        deadline = monotonic() + self.execution_seconds
        if not isinstance(attempt.workload, YouTubeMediaRequest):
            raise ProcessingFailed(Failure.UNSUPPORTED)
        video = YouTubeVideo(attempt.workload.video_id)
        if video != VIDEO:
            raise ProcessingFailed(Failure.UNSUPPORTED)
        if not await observe_checkpoint(checkpoint):
            return None
        self.storage.require_space(2 * MAX_MP3_BYTES, 4, self.storage_headroom_bytes)
        artifact_id = attempt.artifact_id
        with self.storage.output(artifact_id) as fd, open(fd, "wb", closefd=False) as output:
            received = await self.converter.fetch(video, output, checkpoint, deadline)
        if received is None:
            return None
        if received != self.expected:
            raise ProcessingFailed(Failure.INTEGRITY)

        size, digest = received
        artifact = Artifact(artifact_id, size, digest)
        media = IsolatedMedia(mp3_validation_bytes=MAX_MP3_BYTES)
        with self.storage.candidate(artifact_id) as source:
            try:
                inspection = await media.inspect(
                    source.fileno(), Container.MP3, checkpoint, deadline
                )
            except MediaInspectionError:
                raise ProcessingFailed(Failure.INTEGRITY) from None
            if inspection is None:
                return None
            if (
                inspection.container != Container.MP3
                or inspection.duration is None
                or abs(inspection.duration - DURATION) > DURATION_TOLERANCE
                or len(inspection.streams) != 1
                or inspection.streams[0].kind != StreamType.AUDIO
                or inspection.streams[0].codec != "mp3"
                or inspection.streams[0].bit_rate != BIT_RATE
            ):
                raise ProcessingFailed(Failure.INTEGRITY)

            def duration_from_receipt(payload: bytes, _: int) -> float:
                return parse_progress(payload, max_seconds=DURATION)

            decoded = await media.request(
                Action.DECODE,
                source.fileno(),
                Container.MP3,
                checkpoint,
                deadline,
                duration_from_receipt,
            )
            if decoded is None:
                return None
            if abs(decoded - inspection.duration) > DURATION_TOLERANCE:
                raise ProcessingFailed(Failure.INTEGRITY)
        if not await observe_checkpoint(checkpoint):
            return None
        self.storage.prepare(artifact)
        if monotonic() >= deadline:
            raise ProcessingFailed(Failure.DEADLINE)
        return PreparedResult(artifact, partial(self.storage.install, artifact_id))


def fingerprint(data: bytes) -> tuple[int, str]:
    return len(data), hashlib.sha256(data).hexdigest()


def verify_download(root: Path, data: bytes) -> float:
    downloaded = root / "downloaded.mp3"
    downloaded.write_bytes(data)
    probe = json.loads(
        run_tool(
            "ffprobe",
            "-v",
            "error",
            "-show_entries",
            "stream=codec_name,bit_rate:format=duration",
            "-of",
            "json",
            str(downloaded),
        )
    )
    assert probe["streams"] == [{"codec_name": "mp3", "bit_rate": str(BIT_RATE)}]
    duration = float(probe["format"]["duration"])
    assert abs(duration - DURATION) <= DURATION_TOLERANCE
    run_tool(
        "ffmpeg",
        "-v",
        "error",
        "-xerror",
        "-err_detect",
        "explode",
        "-i",
        str(downloaded),
        "-map",
        "0:a:0",
        "-f",
        "null",
        "-",
    )
    return duration


async def run_worker(
    pool: AsyncConnectionPool,
    processor: ControlledProcessor,
    api: AsyncClient,
    job_id: UUID,
    location: str,
    scenario: Scenario,
) -> None:
    async def execute(dispatch: Dispatch) -> None:
        assert dispatch.job_id == job_id
        await conversion.run(dispatch)

    queue = Queue(execute)
    conversion = ExecuteConversion(job_store(pool, queue, settings("WORKER")), processor, uuid4())
    async with queue.app.open_async(pool=pool), asyncio.timeout(30):
        task = asyncio.create_task(queue.app.run_worker_async(queues=[QUEUE], wait=False))
        try:
            while not task.done():
                status = await api.get(location)
                assert status.status_code == 200
                assert status.json()["id"] == str(job_id)
                if scenario.mode == "cancelled" and len(scenario.calls) >= 2:
                    cancelled = await api.post(f"{location}/cancel")
                    assert cancelled.json()["state"] == "cancelled"
                    break
                await asyncio.sleep(0.04)
            await task
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def verify(root: Path) -> None:
    mp3 = root / "generated.mp3"
    run_tool(
        "ffmpeg",
        "-v",
        "error",
        "-f",
        "lavfi",
        "-i",
        f"sine=frequency=713:sample_rate=44100:duration={DURATION}",
        "-c:a",
        "libmp3lame",
        "-b:a",
        "192k",
        str(mp3),
    )
    reviewed = fingerprint(mp3.read_bytes())
    worker = settings("WORKER")
    storage = PrivateStorage(worker.storage_root, max_artifact_bytes=MAX_MP3_BYTES)
    storage.initialize()
    app = create_app(settings("API").model_copy(update={"max_attempts": 1}))
    scenarios = {
        "success": None,
        "failed": Failure.PROCESS,
        "invalid": Failure.INTEGRITY,
        "digest": Failure.INTEGRITY,
        "off_origin": Failure.INTEGRITY,
        "oversize": Failure.RESOURCE,
        "deadline": Failure.DEADLINE,
        "cancelled": None,
    }
    async with (
        app.router.lifespan_context(app),
        database(worker, "uvibe_worker") as worker_pool,
        AsyncClient(transport=ASGITransport(app), base_url="http://uvibe.test") as api,
    ):
        default_store: PostgresJobs = app.state.jobs
        store = replace(
            default_store,
            max_artifact_bytes=MAX_MP3_BYTES,
            max_reserved_bytes=8 * 2 * MAX_MP3_BYTES,
        )
        app.state.jobs = store
        app.state.storage = storage

        async def submit(key: str, video: YouTubeVideo) -> Job:
            if video != VIDEO:
                raise YouTubeUnavailable
            return await store.submit(key, YouTubeMediaRequest(video.video_id))

        app.state.submit_youtube = submit
        for mode, failure in scenarios.items():
            scenario = Scenario(mode)
            async with scenario.serve(mp3) as converter:
                key = uuid4().hex
                accepted = await api.post(
                    "/conversions",
                    json={"operation": "extract-mp3", "url": URL},
                    headers={"Idempotency-Key": key},
                )
                assert accepted.status_code == 202, accepted.text
                location = accepted.headers["Location"]
                job_id = UUID(accepted.json()["id"])
                assert location == f"/conversions/{job_id}"
                assert accepted.json()["state"] == "queued"
                assert not scenario.calls
                expected = fingerprint(b"invalid MPEG audio") if mode == "invalid" else reviewed
                processor = ControlledProcessor(
                    storage,
                    converter,
                    expected,
                    1 if mode == "deadline" else worker.execution_seconds,
                    worker.storage_headroom_bytes,
                )

                await run_worker(worker_pool, processor, api, job_id, location, scenario)

                status = (await api.get(location)).json()
                assert status["id"] == str(job_id)
                async with store.transaction() as conn:
                    record = await one(
                        conn,
                        """
                        SELECT j.youtube_video_id, a.claimed_at, a.exited_at,
                               a.outcome, a.artifact_id,
                               (SELECT count(*) FROM uvibe.artifacts WHERE job_id = j.id) AS results
                        FROM uvibe.jobs j JOIN uvibe.attempts a
                          ON (a.job_id, a.generation) = (j.id, j.generation)
                        WHERE j.id = %s AND a.generation = 1
                        """,
                        job_id,
                    )
                assert record is not None and record["youtube_video_id"] == VIDEO.video_id
                assert record["claimed_at"] <= record["exited_at"]
                verbs = [
                    verb for verb, identity in scenario.calls if identity == scenario.provider_id
                ]
                assert len(verbs) == len(scenario.calls)
                assert verbs[:3] == ["submit", "poll", "poll"] or (
                    mode == "cancelled" and verbs == ["submit", "poll"]
                )
                if mode != "success":
                    assert status["state"] == ("cancelled" if mode == "cancelled" else "failed")
                    assert status["failure"] == failure and status["result_url"] is None, status
                    assert record["results"] == 0
                    assert not storage.has_entry(record["artifact_id"], staged=False)
                    assert (await api.get(f"{location}/result")).status_code == 409
                    assert ("download" in verbs) == (mode in {"invalid", "digest", "oversize"})
                    print(json.dumps({"case": mode, "job_id": str(job_id), "artifacts": 0}))
                    continue

                assert status["state"] == record["outcome"] == "succeeded", status
                assert record["results"] == 1 and verbs == ["submit", "poll", "poll", "download"]
                assert status["result_url"] == f"{location}/result"
                result = await api.get(status["result_url"])
                assert result.status_code == 200
                assert result.headers["Content-Type"] == "audio/mpeg"
                assert int(result.headers["Content-Length"]) == reviewed[0]
                published = await store.get(job_id)
                size, digest = reviewed
                assert published is not None
                assert published.artifact == Artifact(record["artifact_id"], size, digest)
                assert fingerprint(result.content) == reviewed
                assert (
                    fingerprint(storage.object_path(record["artifact_id"]).read_bytes()) == reviewed
                )
                mp3.unlink()
                duration = verify_download(root, result.content)
                print(
                    json.dumps(
                        {
                            "case": mode,
                            "job_id": str(job_id),
                            "video_id": VIDEO.video_id,
                            "submit_http": accepted.status_code,
                            "location": location,
                            "state": status["state"],
                            "result_url": status["result_url"],
                            "download_http": result.status_code,
                            "content_type": result.headers["Content-Type"],
                            "bytes": size,
                            "sha256": digest,
                            "duration_seconds": duration,
                            "bit_rate": BIT_RATE,
                            "full_decode_exit": 0,
                        }
                    )
                )


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        asyncio.run(verify(Path(directory)))
