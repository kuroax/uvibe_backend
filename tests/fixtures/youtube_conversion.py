"""Run the URL-to-download scenario against the disposable Compose database and executor."""

import asyncio
import hashlib
import json
import os
import subprocess  # noqa: S404 - Fixed FFmpeg commands for generated test media.
from contextlib import AbstractContextManager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

from httpx2 import ASGITransport, AsyncClient
from pydantic import SecretStr

from uvibe.bootstrap.api import create_app
from uvibe.bootstrap.runtime import job_store
from uvibe.config import Settings
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.application import Checkpoint, ExecuteConversion, PreparedResult
from uvibe.features.conversions.domain import Attempt, Dispatch, Job, Operation, SealedMediaRequest
from uvibe.features.conversions.media import DURATION_TOLERANCE, MediaPlan
from uvibe.features.conversions.persistence import PostgresJobs, one
from uvibe.features.conversions.processing import TrustedProcessor
from uvibe.features.media_sources.owned import (
    ExportMechanism,
    ImportGrant,
    LocalExportReceipt,
    OwnedImport,
)
from uvibe.features.media_sources.scoped import Principal
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.infrastructure.database.acquisitions import PostgresAcquisitions
from uvibe.infrastructure.database.connections import database
from uvibe.infrastructure.multimedia.client import IsolatedMedia
from uvibe.infrastructure.owned_input import reviewed_input
from uvibe.infrastructure.quarantine import LocalQuarantine
from uvibe.infrastructure.queue import QUEUE, Queue

URL = "https://www.youtube.com/watch?v=mwC_neW0v-c&list=PL7jzOyEOhW7BhSr3ZLC_LRhY60m1unHhg&index=27"
VIDEO = YouTubeVideo("mwC_neW0v-c")
DURATION = 1.75


def run_tool(tool: str, *args: str) -> str:
    result = subprocess.run(  # noqa: S603 - Fixed tools and private generated media paths.
        [f"/usr/bin/{tool}", *args], check=True, capture_output=True, text=True, timeout=10
    )
    return result.stdout


def settings(role: str) -> Settings:
    return Settings(
        environment="local",
        trusted_jobs=True,
        database_password=SecretStr(os.environ[f"UVIBE_{role}_PASSWORD"]),
    )


async def verify(root: Path) -> None:
    reviewed = root / "controlled.mp4"
    run_tool(
        "ffmpeg",
        "-v",
        "error",
        "-f",
        "lavfi",
        "-i",
        f"sine=frequency=713:sample_rate=16000:duration={DURATION}",
        "-c:a",
        "aac",
        str(reviewed),
    )
    data = reviewed.read_bytes()
    receipt = LocalExportReceipt(
        ExportMechanism.SYNTHETIC_REVIEW, uuid4(), len(data), hashlib.sha256(data).hexdigest()
    )
    principal = Principal(uuid4())
    now = datetime.now(UTC)
    grant = ImportGrant(
        uuid4(), principal.id, VIDEO, receipt, len(data), now, now + timedelta(minutes=5)
    )
    quarantine = LocalQuarantine(root / "quarantine")
    quarantine.provision()
    worker_settings = settings("WORKER")
    storage = PrivateStorage(worker_settings.storage_root)
    storage.initialize()
    app = create_app(settings("API"))
    converted: list[tuple[int, str]] = []
    claimed: list[tuple[UUID, UUID]] = []

    class RecordingExecutor(IsolatedMedia):
        async def convert(
            self, source: int, target: int, plan: MediaPlan, checkpoint: Checkpoint, deadline: float
        ) -> bool:
            size = os.fstat(source).st_size
            converted.append((size, hashlib.sha256(os.pread(source, size, 0)).hexdigest()))
            return await super().convert(source, target, plan, checkpoint, deadline)

    def unexpected_fixture(_: object) -> AbstractContextManager[int]:
        raise AssertionError("URL job opened a packaged fixture")

    processor = TrustedProcessor(
        storage,
        worker_settings.execution_seconds,
        worker_settings.storage_headroom_bytes,
        RecordingExecutor(),
        unexpected_fixture,
    )

    async with (
        app.router.lifespan_context(app),
        database(settings("IMPORT_TEST"), "uvibe_import_test") as import_pool,
        database(worker_settings, "uvibe_worker") as worker_pool,
        AsyncClient(transport=ASGITransport(app), base_url="http://uvibe.test") as client,
    ):
        ledger = PostgresAcquisitions(import_pool)
        await ledger.register_import(grant)
        store: PostgresJobs = app.state.jobs

        async def submit(key: str, video: YouTubeVideo) -> Job:
            assert video == grant.video
            return await store.submit(
                key, SealedMediaRequest(Operation.EXTRACT_MP3, grant.acquisition_id)
            )

        class ControlledProcessor:
            async def prepare(
                self, attempt: Attempt, checkpoint: Checkpoint
            ) -> PreparedResult | None:
                workload = attempt.workload
                assert isinstance(workload, SealedMediaRequest)
                assert workload.operation is Operation.EXTRACT_MP3
                claimed.append((attempt.dispatch.job_id, workload.acquisition_id))
                with quarantine.access() as files:
                    sealed = await ledger.reference(
                        workload.acquisition_id, principal, files.boundary_id
                    )
                    if sealed is None:
                        authorized = await ledger.import_grant(workload.acquisition_id)
                        assert authorized is not None and authorized.video == VIDEO
                        assert await checkpoint()
                        assert await OwnedImport(ledger, quarantine).run(
                            principal,
                            workload.acquisition_id,
                            authorized.video,
                            partial(reviewed_input, root, reviewed.name),
                        )
                        reviewed.unlink()
                        sealed = await ledger.reference(
                            workload.acquisition_id, principal, files.boundary_id
                        )
                    assert await checkpoint()
                    assert sealed is not None
                    assert (sealed.provider_id, sealed.source_id) == ("youtube", VIDEO.video_id)
                    assert sealed.export_mechanism == receipt.mechanism
                    assert sealed.review_id == receipt.review_id
                    assert (sealed.size, sealed.sha256) == (
                        receipt.expected_size,
                        receipt.expected_sha256,
                    )
                    result = await processor.prepare_media(
                        attempt, workload.operation, files.open_verified(sealed), checkpoint
                    )
                    return replace(result, sealed_input=sealed) if result is not None else None

        app.state.submit_youtube = submit
        accepted = await client.post(
            "/conversions",
            json={"operation": "extract-mp3", "url": URL},
            headers={"Idempotency-Key": uuid4().hex},
        )
        assert accepted.status_code == 202, accepted.text
        location = accepted.headers["Location"]
        job_id = UUID(accepted.json()["id"])
        assert location == f"/conversions/{job_id}" and accepted.json()["state"] == "queued"
        async with import_pool.connection() as conn:
            before_work = await one(
                conn,
                """SELECT clock_timestamp() AS response_observed_at, source_id, state,
                          admitted_at, started_at, finished_at, reserved_bytes
                   FROM uvibe.acquisitions WHERE id = %s""",
                grant.acquisition_id,
            )
        assert before_work is not None
        assert (before_work["source_id"], before_work["state"], before_work["reserved_bytes"]) == (
            VIDEO.video_id,
            "granted",
            0,
        )
        assert (
            before_work["admitted_at"]
            is before_work["started_at"]
            is before_work["finished_at"]
            is None
        )
        assert (await client.get(location)).json()["state"] == "queued"

        async def execute(dispatch: Dispatch) -> None:
            await conversion.run(dispatch)

        queue = Queue(execute)
        conversion = ExecuteConversion(
            job_store(worker_pool, queue, worker_settings), ControlledProcessor(), uuid4()
        )
        async with queue.app.open_async(pool=worker_pool):
            await asyncio.wait_for(queue.app.run_worker_async(queues=[QUEUE], wait=False), 30)

        async with worker_pool.connection() as conn:
            attempt_record = await one(
                conn,
                """SELECT j.created_at, a.generation, a.claimed_at, a.exited_at, a.outcome
                   FROM uvibe.jobs j JOIN uvibe.attempts a
                     ON (a.job_id, a.generation) = (j.id, j.generation)
                   WHERE j.id = %s AND j.acquisition_id = %s""",
                job_id,
                grant.acquisition_id,
            )
        async with import_pool.connection() as conn:
            acquisition = await one(
                conn,
                """SELECT state, admitted_at, started_at, finished_at
                   FROM uvibe.acquisitions WHERE id = %s""",
                grant.acquisition_id,
            )
        assert attempt_record is not None and attempt_record["outcome"] == "succeeded"
        assert acquisition is not None and acquisition["state"] == "sealed"
        response_observed = before_work["response_observed_at"]
        claimed_at = attempt_record["claimed_at"]
        started_at = acquisition["started_at"]
        sealed_at = acquisition["finished_at"]
        assert attempt_record["created_at"] <= response_observed <= claimed_at
        assert claimed_at <= acquisition["admitted_at"] <= started_at <= sealed_at
        assert sealed_at <= attempt_record["exited_at"]

        status = await client.get(location)
        assert status.status_code == 200
        status_body = status.json()
        assert (status_body["id"], status_body["state"]) == (str(job_id), "succeeded"), status_body
        downloaded = await client.get(status_body["result_url"])
        assert downloaded.status_code == 200
        assert downloaded.headers["Content-Type"] == "audio/mpeg"
        assert downloaded.headers["Content-Disposition"] == 'attachment; filename="conversion.mp3"'
        assert claimed == [(job_id, grant.acquisition_id)]
        assert converted == [(receipt.expected_size, receipt.expected_sha256)]
        published = await store.get(job_id)
        digest = hashlib.sha256(downloaded.content).hexdigest()
        assert published is not None and published.artifact is not None
        assert (published.artifact.size, published.artifact.sha256) == (
            len(downloaded.content),
            digest,
        )
        mp3 = root / "downloaded.mp3"
        mp3.write_bytes(downloaded.content)
        probe = json.loads(
            run_tool(
                "ffprobe",
                "-v",
                "error",
                "-show_entries",
                "stream=codec_name:format=duration",
                "-of",
                "json",
                str(mp3),
            )
        )
        assert probe["streams"] == [{"codec_name": "mp3"}]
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
            str(mp3),
            "-map",
            "0:a:0",
            "-f",
            "null",
            "-",
        )
        print(
            json.dumps(
                {
                    "job_id": str(job_id),
                    "acquisition_id": str(grant.acquisition_id),
                    "video_id": VIDEO.video_id,
                    "admission_http": accepted.status_code,
                    "location": location,
                    "admitted_at": attempt_record["created_at"].isoformat(),
                    "response_observed_at": response_observed.isoformat(),
                    "attempt_generation": attempt_record["generation"],
                    "attempt_claimed_at": claimed_at.isoformat(),
                    "acquisition_admitted_at": acquisition["admitted_at"].isoformat(),
                    "acquisition_started_at": started_at.isoformat(),
                    "acquisition_sealed_at": sealed_at.isoformat(),
                    "state": status_body["state"],
                    "result_url": status_body["result_url"],
                    "download_http": downloaded.status_code,
                    "download_bytes": len(downloaded.content),
                    "download_sha256": digest,
                    "codec": "mp3",
                    "duration_seconds": duration,
                    "full_decode_exit": 0,
                    "input_bytes": receipt.expected_size,
                    "input_sha256": receipt.expected_sha256,
                }
            )
        )


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        asyncio.run(verify(Path(directory)))
