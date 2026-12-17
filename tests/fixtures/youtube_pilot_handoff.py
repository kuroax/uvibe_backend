"""Exercise the pilot ledger and durable handoff with inert provider bytes."""

import asyncio
import hashlib
import json
import os
import platform
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractContextManager, asynccontextmanager, suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal
from uuid import UUID, uuid4

from httpx2 import ASGITransport, AsyncClient, Response

from tests.fixtures.youtube_conversion import URL, VIDEO, run_tool, settings
from uvibe.bootstrap.api import create_app
from uvibe.bootstrap.runtime import job_store
from uvibe.bootstrap.youtube_pilot import GuestReceipt, PilotLimits, YouTubePilot
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.application import Checkpoint, ExecuteConversion
from uvibe.features.conversions.domain import Dispatch
from uvibe.features.conversions.media import (
    DURATION_TOLERANCE,
    MAX_MEDIA_SECONDS,
    Container,
    MediaPlan,
)
from uvibe.features.conversions.persistence import PostgresJobs, one
from uvibe.features.conversions.processing import TrustedProcessor
from uvibe.features.media_sources.coordinator import AcquisitionCoordinator
from uvibe.features.media_sources.scoped import Principal
from uvibe.features.media_sources.youtube_pilot import PilotNetworkGrant
from uvibe.infrastructure.database.acquisitions import PostgresAcquisitions
from uvibe.infrastructure.database.connections import database
from uvibe.infrastructure.multimedia.client import IsolatedMedia
from uvibe.infrastructure.multimedia.protocol import MAX_INPUT_BYTES
from uvibe.infrastructure.owned_input import reviewed_input
from uvibe.infrastructure.quarantine import LocalQuarantine
from uvibe.infrastructure.queue import QUEUE, Queue

ORIGIN = "rr1---sn-test.googlevideo.com"
DURATION = 1.75


@dataclass(frozen=True, slots=True)
class ProducerExit:
    pid: int
    status: int
    file: Path


@dataclass(frozen=True, slots=True)
class ControlledGuest:
    review_id: UUID
    limits: PilotLimits
    root: Path
    on_exit: Callable[[UUID, ProducerExit], Awaitable[None]]
    mismatched: bool
    provider_method: str = "yt-dlp"
    runtime: str = "dedicated-linux-arm64-guest"

    @asynccontextmanager
    async def download(
        self, grant: PilotNetworkGrant, conversion_token: UUID, boundary_id: UUID
    ) -> AsyncIterator[GuestReceipt]:
        with TemporaryDirectory(dir=self.root, prefix="producer-") as directory:
            path = Path(directory) / "source.webm"
            producer = await asyncio.create_subprocess_exec(
                "/usr/bin/ffmpeg",
                "-nostdin",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                f"sine=frequency=713:sample_rate=48000:duration={DURATION}",
                "-c:a",
                "libopus",
                "-b:a",
                "32k",
                "-vbr",
                "off",
                "-threads",
                "1",
                "-f",
                "webm",
                str(path),
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                _, errors = await producer.communicate()
                # The controller obtains and reaps the producer's OS exit status.
                status = await producer.wait()
            finally:
                if producer.returncode is None:
                    with suppress(ProcessLookupError):
                        producer.kill()
                    await producer.wait()
            assert status == 0, errors
            await self.on_exit(conversion_token, ProducerExit(producer.pid, status, path))
            size = path.stat().st_size
            assert 0 < size <= self.limits.input_bytes
            with reviewed_input(path.parent, path.name, size) as stream:
                content = os.pread(stream.fileno(), size, 0)
                assert len(content) == size
                digest = hashlib.sha256(content).hexdigest()
                yield GuestReceipt(
                    boundary_id,
                    grant.video,
                    f"https://{ORIGIN}",
                    DURATION,
                    size,
                    "0" * 64 if self.mismatched else digest,
                    stream,
                )


def unexpected_fixture(_: object) -> AbstractContextManager[int]:
    raise AssertionError("pilot workload requested a packaged fixture")


async def verify(root: Path) -> None:
    assert all(
        row.split()[1] != "00000000" for row in Path("/proc/net/route").read_text().splitlines()[1:]
    )
    app = create_app(settings("API"))
    worker_settings = settings("WORKER")
    storage = PrivateStorage(worker_settings.storage_root)
    storage.initialize()
    quarantine = LocalQuarantine(root / "quarantine")
    quarantine.provision()
    principal = Principal(uuid4())
    conversions: list[tuple[MediaPlan, int, str]] = []

    class RecordingMedia(IsolatedMedia):
        async def convert(
            self, source: int, target: int, plan: MediaPlan, checkpoint: Checkpoint, deadline: float
        ) -> bool:
            size = os.fstat(source).st_size
            digest = hashlib.sha256(os.pread(source, size, 0)).hexdigest()
            conversions.append((plan, size, digest))
            return await super().convert(source, target, plan, checkpoint, deadline)

    processor = TrustedProcessor(
        storage,
        worker_settings.execution_seconds,
        worker_settings.storage_headroom_bytes,
        RecordingMedia(),
        unexpected_fixture,
    )
    async with (
        app.router.lifespan_context(app),
        database(settings("IMPORT_TEST"), "uvibe_import_test") as pilot_pool,
        database(worker_settings, "uvibe_worker") as worker_pool,
        AsyncClient(transport=ASGITransport(app), base_url="http://uvibe.test") as client,
    ):
        ledger = PostgresAcquisitions(pilot_pool, partial_retention_seconds=0)
        jobs: PostgresJobs = app.state.jobs

        async def scenario(outcome: Literal["success", "cancelled", "mismatched"]) -> None:
            now = datetime.now(UTC)
            grant = PilotNetworkGrant(
                uuid4(),
                principal.id,
                VIDEO,
                uuid4(),
                (ORIGIN,),
                MAX_INPUT_BYTES,
                now,
                now + timedelta(minutes=5),
            )
            await ledger.register_pilot(grant)
            assert await ledger.grant(grant.acquisition_id) is None
            assert await ledger.import_grant(grant.acquisition_id) is None
            producer_exits: list[tuple[UUID, ProducerExit]] = []
            conversions_before = len(conversions)

            async def on_exit(token: UUID, exit_receipt: ProducerExit) -> None:
                producer_exits.append((token, exit_receipt))
                assert (await client.get(location)).json()["state"] == "running"
                if outcome == "cancelled":
                    stopped = await client.post(f"{location}/cancel")
                    assert stopped.json()["state"] == "cancelled"

            guest = ControlledGuest(
                grant.review_id,
                PilotLimits("webm", "opus", MAX_INPUT_BYTES, 65536, MAX_MEDIA_SECONDS, 10),
                root,
                on_exit,
                outcome == "mismatched",
            )
            pilot = YouTubePilot(ledger, quarantine, principal, guest, processor.prepare_media)
            key = uuid4().hex

            async def submit(idempotency_key: str) -> Response:
                return await client.post(
                    "/conversions",
                    json={"operation": "extract-mp3", "url": URL},
                    headers={"Idempotency-Key": idempotency_key},
                )

            if outcome == "success":
                incompatible = replace(
                    pilot,
                    guest=replace(
                        guest,
                        limits=PilotLimits("webm", "opus", 32 * 1024**2, 32 * 1024**2, 1800, 100),
                    ),
                )
                app.state.submit_youtube = partial(incompatible.submit, jobs, grant.acquisition_id)
                assert (await submit(key)).status_code == 503
                unreviewed = replace(pilot, guest=replace(guest, review_id=uuid4()))
                app.state.submit_youtube = partial(unreviewed.submit, jobs, grant.acquisition_id)
                assert (await submit(key)).status_code == 503

            app.state.submit_youtube = partial(pilot.submit, jobs, grant.acquisition_id)
            accepted = await submit(key)
            assert accepted.status_code == 202 and accepted.json()["state"] == "queued"
            location = accepted.headers["Location"]
            job_id = UUID(accepted.json()["id"])
            assert location == f"/conversions/{job_id}"
            assert (await submit(key)).json()["id"] == str(job_id)
            assert (await submit(uuid4().hex)).status_code == 409
            assert not producer_exits

            async def execute(dispatch: Dispatch) -> None:
                await conversion.run(dispatch)

            queue = Queue(execute)
            conversion = ExecuteConversion(
                job_store(worker_pool, queue, worker_settings), pilot, uuid4()
            )
            async with queue.app.open_async(pool=worker_pool):
                await asyncio.wait_for(queue.app.run_worker_async(queues=[QUEUE], wait=False), 30)

            async with pilot_pool.connection() as conn:
                row = await one(
                    conn,
                    """SELECT a.state, a.conversion_token, a.source_id, a.final_origin,
                              a.received_bytes, a.sha256, a.fetch_reserved_bytes,
                              a.token AS quarantine_token,
                              a.fetch_exited_at <= a.finished_at AS exit_before_finish,
                              j.id, t.token, t.claimed_at <= a.started_at AS claim_first
                       FROM uvibe.acquisitions a JOIN uvibe.jobs j ON a.id = j.acquisition_id
                       JOIN uvibe.attempts t ON (j.id, j.generation) = (t.job_id, t.generation)
                       WHERE a.id = %s""",
                    grant.acquisition_id,
                )
            assert row and row["id"] == job_id and row["claim_first"]
            ((producer_token, exit_receipt),) = producer_exits
            assert producer_token == row["token"] == row["conversion_token"]
            assert exit_receipt.status == 0 and not exit_receipt.file.parent.exists()
            assert row["exit_before_finish"]
            assert row["source_id"] == VIDEO.video_id and row["fetch_reserved_bytes"] == 0
            status = (await client.get(location)).json()
            assert status["id"] == str(job_id)
            evidence = {
                "job_id": str(job_id),
                "acquisition_id": str(grant.acquisition_id),
                "source_id": VIDEO.video_id,
                "platform": f"linux/{platform.machine()}",
                "claim_before_transfer": row["claim_first"],
                "exit_before_finish": row["exit_before_finish"],
                "producer_pid": exit_receipt.pid,
                "producer_exit": exit_receipt.status,
                "producer_scratch_removed": not exit_receipt.file.parent.exists(),
                "admission_http": accepted.status_code,
                "state": status["state"],
            }
            if outcome != "success":
                assert row["state"] == "stopped" and row["sha256"] is None
                assert status["state"] == ("cancelled" if outcome == "cancelled" else "failed")
                assert status["result_url"] is None and len(conversions) == conversions_before
                denied = await client.get(f"{location}/result")
                assert denied.status_code == 409
                evidence.update(download_http=denied.status_code, receipt=outcome)
            else:
                assert status["state"] == "succeeded" and row["state"] == "sealed"
                ((plan, size, digest),) = conversions[conversions_before:]
                assert (
                    plan.source == Container.WEBM
                    and plan.video is None
                    and plan.audio.codec == "opus"
                )
                assert (row["final_origin"], row["received_bytes"], row["sha256"]) == (
                    f"https://{ORIGIN}",
                    size,
                    digest,
                )
                result = await client.get(status["result_url"])
                assert result.status_code == 200 and result.headers["Content-Type"] == "audio/mpeg"
                published = await jobs.get(job_id)
                assert published is not None and published.artifact is not None
                output_digest = hashlib.sha256(result.content).hexdigest()
                assert output_digest == published.artifact.sha256
                path = root / "pilot-handoff.mp3"
                path.write_bytes(result.content)
                probe = json.loads(
                    run_tool(
                        "ffprobe",
                        "-v",
                        "error",
                        "-show_entries",
                        "stream=codec_name,sample_rate,channels:format=duration",
                        "-of",
                        "json",
                        str(path),
                    )
                )
                assert probe["streams"] == [
                    {"codec_name": "mp3", "sample_rate": "16000", "channels": 1}
                ]
                duration = float(probe["format"]["duration"])
                assert abs(duration - plan.duration) <= DURATION_TOLERANCE
                run_tool(
                    "ffmpeg",
                    "-v",
                    "error",
                    "-xerror",
                    "-err_detect",
                    "explode",
                    "-i",
                    str(path),
                    "-map",
                    "0:a:0",
                    "-f",
                    "null",
                    "-",
                )
                evidence.update(
                    input_bytes=size,
                    input_sha256=digest,
                    input_container=plan.source,
                    input_codec=plan.audio.codec,
                    input_duration_seconds=plan.duration,
                    input_sample_rate=plan.audio.sample_rate,
                    input_channels=plan.audio.channels,
                    download_http=result.status_code,
                    download_bytes=len(result.content),
                    download_sha256=output_digest,
                    output_codec="mp3",
                    output_duration_seconds=duration,
                    full_decode_exit=0,
                )
                await ledger.revoke(grant.acquisition_id)

            assert await AcquisitionCoordinator(ledger, quarantine).reconcile() == 1
            assert not (quarantine.root / row["quarantine_token"].hex).exists()
            async with pilot_pool.connection() as conn:
                cleaned = await one(
                    conn,
                    """SELECT deleted_at IS NOT NULL AS deleted,
                              reserved_bytes, fetch_reserved_bytes
                       FROM uvibe.acquisitions WHERE id = %s""",
                    grant.acquisition_id,
                )
            assert cleaned == {"deleted": True, "reserved_bytes": 0, "fetch_reserved_bytes": 0}
            print(json.dumps(evidence | {"quarantine_cleaned": True}))

        await scenario("success")
        await scenario("mismatched")
        await scenario("cancelled")


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        asyncio.run(verify(Path(directory)))
