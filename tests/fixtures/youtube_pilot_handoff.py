"""Exercise the pilot ledger and durable handoff with inert provider bytes."""

import asyncio
import hashlib
import json
import os
import platform
import sys
from contextlib import AbstractContextManager, ExitStack
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from typing import Literal
from unittest.mock import patch
from uuid import UUID, uuid4

from httpx2 import ASGITransport, AsyncClient, Response

from tests.fixtures import youtube_handoff_limits as long_media
from tests.fixtures.pilot_source_producer import ORIGIN_HOST
from tests.fixtures.youtube_conversion import URL, VIDEO, run_tool, settings
from uvibe.bootstrap import youtube_pilot
from uvibe.bootstrap.api import create_app
from uvibe.bootstrap.runtime import job_store
from uvibe.bootstrap.youtube_pilot import PilotLimits, SubprocessGuest, YouTubePilot
from uvibe.features.artifacts.application import MAX_ARTIFACT_BYTES
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions import media, processing
from uvibe.features.conversions.application import Checkpoint, ExecuteConversion
from uvibe.features.conversions.domain import Dispatch
from uvibe.features.conversions.media import (
    DURATION_TOLERANCE,
    MAX_MEDIA_SECONDS,
    Container,
    Media,
    MediaPlan,
)
from uvibe.features.conversions.persistence import PostgresJobs, one
from uvibe.features.conversions.processing import TrustedProcessor
from uvibe.features.media_sources import youtube_pilot as pilot_grants
from uvibe.features.media_sources.coordinator import AcquisitionCoordinator
from uvibe.features.media_sources.scoped import Principal
from uvibe.features.media_sources.youtube_pilot import PilotNetworkGrant
from uvibe.infrastructure import quarantine as quarantine_adapter
from uvibe.infrastructure.database import acquisitions
from uvibe.infrastructure.database.acquisitions import PostgresAcquisitions
from uvibe.infrastructure.database.connections import database
from uvibe.infrastructure.multimedia import client as media_client
from uvibe.infrastructure.multimedia import protocol
from uvibe.infrastructure.multimedia.client import IsolatedMedia
from uvibe.infrastructure.multimedia.inspection import parse_progress
from uvibe.infrastructure.multimedia.protocol import MAX_INPUT_BYTES
from uvibe.infrastructure.quarantine import LocalQuarantine
from uvibe.infrastructure.queue import QUEUE, Queue


def unexpected_fixture(_: object) -> AbstractContextManager[int]:
    raise AssertionError("pilot workload requested a packaged fixture")


async def verify(root: Path, *, long_handoff: bool) -> None:
    assert all(
        row.split()[1] != "00000000" for row in Path("/proc/net/route").read_text().splitlines()[1:]
    )
    input_bytes = long_media.INPUT_BYTES if long_handoff else MAX_INPUT_BYTES
    output_bytes = long_media.OUTPUT_BYTES if long_handoff else MAX_ARTIFACT_BYTES
    media_seconds = long_media.MEDIA_SECONDS if long_handoff else MAX_MEDIA_SECONDS
    duration = long_media.DURATION if long_handoff else 1.75
    app = create_app(settings("API"))
    worker_settings = settings("WORKER")
    storage = PrivateStorage(worker_settings.storage_root, max_artifact_bytes=output_bytes)
    storage.initialize()
    quarantine = LocalQuarantine(root / "quarantine")
    quarantine.provision()
    principal = Principal(uuid4())
    conversions: list[tuple[MediaPlan, int, str]] = []
    source_probes: list[Media] = []

    class RecordingMedia(IsolatedMedia):
        async def inspect(
            self, fd: int, container: Container, checkpoint: Checkpoint, deadline: float
        ) -> Media | None:
            inspection = await super().inspect(fd, container, checkpoint, deadline)
            if container == Container.WEBM and inspection is not None:
                source_probes.append(inspection)
            return inspection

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
        jobs: PostgresJobs = app.state.jobs
        if long_handoff:
            jobs = replace(jobs, max_artifact_bytes=output_bytes)
            app.state.jobs = jobs
            app.state.storage = storage

        async def scenario(
            outcome: Literal["success", "cancelled", "mismatched", "failed-exit", "over-duration"],
        ) -> None:
            class CancelAfterExit(PostgresAcquisitions):
                async def confirm_fetch_exit(self, fetch_boundary_id: UUID) -> bool:
                    confirmed = await super().confirm_fetch_exit(fetch_boundary_id)
                    if confirmed and outcome == "cancelled":
                        # Cancel after the exit receipt commits and before the source is sealed.
                        stopped = await client.post(f"{location}/cancel")
                        assert stopped.json()["state"] == "cancelled"
                    return confirmed

            ledger = CancelAfterExit(pilot_pool, partial_retention_seconds=0)
            now = datetime.now(UTC)
            grant = PilotNetworkGrant(
                uuid4(),
                principal.id,
                VIDEO,
                uuid4(),
                (ORIGIN_HOST,),
                input_bytes,
                now,
                now + timedelta(minutes=5),
            )
            await ledger.register_pilot(grant)
            assert await ledger.grant(grant.acquisition_id) is None
            assert await ledger.import_grant(grant.acquisition_id) is None
            conversions_before = len(conversions)
            probes_before = len(source_probes)
            workspace = root / grant.acquisition_id.hex
            workspace.mkdir(mode=0o700)
            scratch = workspace / "handoff"
            scratch.mkdir(mode=0o700)
            audit = workspace / "producer.json"
            command = (
                sys.executable,
                str(Path(__file__).with_name("pilot_source_producer.py")),
                str(workspace),
                outcome,
                str(duration + 2 if outcome == "over-duration" else duration),
                str(input_bytes),
            )

            guest = SubprocessGuest(
                grant.review_id,
                PilotLimits("webm", "opus", input_bytes, output_bytes, media_seconds, 10),
                command,
                scratch,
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
                    guest=SubprocessGuest.standalone(grant.review_id, command, scratch),
                )
                app.state.submit_youtube = partial(incompatible.submit, jobs, grant.acquisition_id)
                assert (await submit(key)).status_code == 503
                unreviewed = replace(pilot, guest=replace(guest, review_id=uuid4()))
                app.state.submit_youtube = partial(unreviewed.submit, jobs, grant.acquisition_id)
                assert (await submit(key)).status_code == 503

            app.state.submit_youtube = partial(pilot.submit, jobs, grant.acquisition_id)
            started = monotonic()
            accepted = await submit(key)
            assert accepted.status_code == 202 and accepted.json()["state"] == "queued"
            location = accepted.headers["Location"]
            job_id = UUID(accepted.json()["id"])
            assert location == f"/conversions/{job_id}"
            assert (await submit(key)).json()["id"] == str(job_id)
            assert (await submit(uuid4().hex)).status_code == 409
            assert not audit.exists()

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
            exit_receipt = json.loads(audit.read_text())
            assert exit_receipt["token"] == str(row["token"]) == str(row["conversion_token"])
            assert exit_receipt["status"] == 0 and not Path(exit_receipt["scratch"]).exists()
            assert list(scratch.iterdir()) == []
            assert row["source_id"] == VIDEO.video_id
            if outcome == "failed-exit":
                assert row["exit_before_finish"] is None
                assert row["fetch_reserved_bytes"] == grant.max_bytes
            else:
                assert row["exit_before_finish"] and row["fetch_reserved_bytes"] == 0
            status = (await client.get(location)).json()
            assert status["id"] == str(job_id)
            published = await jobs.get(job_id)
            assert published is not None
            evidence = {
                "job_id": str(job_id),
                "acquisition_id": str(grant.acquisition_id),
                "source_id": VIDEO.video_id,
                "platform": f"linux/{platform.machine()}",
                "claim_before_transfer": row["claim_first"],
                "exit_before_finish": row["exit_before_finish"],
                "producer_pid": exit_receipt["pid"],
                "producer_exit": exit_receipt["status"],
                "scratch_removed": True,
                "admission_http": accepted.status_code,
                "location": location,
                "acquisition_state": row["state"],
                "fetch_reserved_bytes": row["fetch_reserved_bytes"],
                "state": status["state"],
            }
            if outcome != "success":
                assert status["state"] == ("cancelled" if outcome == "cancelled" else "failed")
                assert status["result_url"] is None and len(conversions) == conversions_before
                assert published.artifact is None
                if outcome == "over-duration":
                    (inspection,) = source_probes[probes_before:]
                    assert inspection.duration is not None and inspection.duration > media_seconds
                    assert status["failure"] == "unsupported_media" and row["state"] == "sealed"
                    assert (row["received_bytes"], row["sha256"]) == (
                        inspection.size,
                        exit_receipt["sha256"],
                    )
                    evidence.update(
                        input_bytes=inspection.size, input_duration_seconds=inspection.duration
                    )
                    await ledger.revoke(grant.acquisition_id)
                else:
                    assert row["state"] == "stopped" and row["sha256"] is None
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
                    f"https://{ORIGIN_HOST}",
                    size,
                    digest,
                )
                assert (size, digest) == (exit_receipt["bytes"], exit_receipt["sha256"])
                assert abs(plan.duration - duration) <= DURATION_TOLERANCE
                assert status["result_url"] == f"{location}/result"
                result = await client.get(status["result_url"])
                assert result.status_code == 200 and result.headers["Content-Type"] == "audio/mpeg"
                assert published.artifact is not None
                output_digest = hashlib.sha256(result.content).hexdigest()
                assert (len(result.content), output_digest) == (
                    published.artifact.size,
                    published.artifact.sha256,
                )
                assert result.headers["Content-Length"] == str(published.artifact.size)
                with storage.object_path(published.artifact.id).open("rb") as stored:
                    stored_size = os.fstat(stored.fileno()).st_size
                    stored_digest = hashlib.file_digest(stored, "sha256").hexdigest()
                assert (stored_size, stored_digest) == (len(result.content), output_digest)
                elapsed = monotonic() - started
                path = root / "pilot-handoff.mp3"
                path.write_bytes(result.content)
                probe = json.loads(
                    run_tool(
                        "ffprobe",
                        "-v",
                        "error",
                        "-show_entries",
                        "stream=codec_name,sample_rate,channels,bit_rate:format=duration",
                        "-of",
                        "json",
                        str(path),
                    )
                )
                assert probe["streams"] == [
                    {
                        "codec_name": "mp3",
                        "sample_rate": "16000",
                        "channels": 1,
                        "bit_rate": "32000",
                    }
                ]
                decoded_duration = float(probe["format"]["duration"])
                assert abs(decoded_duration - plan.duration) <= DURATION_TOLERANCE
                assert abs(decoded_duration - duration) <= DURATION_TOLERANCE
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
                    input_origin=row["final_origin"],
                    input_container=plan.source,
                    input_codec=plan.audio.codec,
                    input_duration_seconds=plan.duration,
                    input_sample_rate=plan.audio.sample_rate,
                    input_channels=plan.audio.channels,
                    download_http=result.status_code,
                    download_content_type=result.headers["Content-Type"],
                    download_bytes=len(result.content),
                    download_sha256=output_digest,
                    stored_bytes=stored_size,
                    stored_sha256=stored_digest,
                    output_codec="mp3",
                    output_duration_seconds=decoded_duration,
                    full_decode_exit=0,
                    admission_to_download_seconds=round(elapsed, 3),
                    worker_memory_peak_bytes=int(Path("/sys/fs/cgroup/memory.peak").read_text()),
                )
                await ledger.revoke(grant.acquisition_id)

            coordinator = AcquisitionCoordinator(ledger, quarantine)
            if outcome == "failed-exit":
                assert await coordinator.reconcile() == 0
                # The Worker must retain the reservation until the trusted guest operator
                # independently confirms teardown. This test has no real guest to reconcile.
                print(json.dumps(evidence | {"fetch_reservation_retained": True}))
                return
            assert await coordinator.reconcile() == 1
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
        if long_handoff:
            await scenario("over-duration")
        else:
            await scenario("mismatched")
            await scenario("cancelled")
            await scenario("failed-exit")


if __name__ == "__main__":
    long_handoff = sys.argv[1:] == ["--long-handoff"]
    with TemporaryDirectory() as directory, ExitStack() as limits:
        if long_handoff:
            for module, attributes in (
                (pilot_grants, {"MAX_INPUT_BYTES": long_media.INPUT_BYTES}),
                (quarantine_adapter, {"MAX_INPUT_BYTES": long_media.INPUT_BYTES}),
                (acquisitions, {"_MAX_RESERVED_BYTES": 3 * long_media.INPUT_BYTES}),
                (media, {"MAX_MEDIA_SECONDS": long_media.MEDIA_SECONDS}),
                (
                    youtube_pilot,
                    {
                        "MAX_INPUT_BYTES": long_media.INPUT_BYTES,
                        "MAX_ARTIFACT_BYTES": long_media.OUTPUT_BYTES,
                        "MAX_MEDIA_SECONDS": long_media.MEDIA_SECONDS,
                    },
                ),
                (
                    processing,
                    {
                        "ATTEMPT_BYTES": 2 * long_media.OUTPUT_BYTES,
                        "MAX_ARTIFACT_BYTES": long_media.OUTPUT_BYTES,
                    },
                ),
                (
                    media_client,
                    {
                        "MAX_INPUT_BYTES": long_media.INPUT_BYTES,
                        "parse_progress": partial(
                            parse_progress, max_seconds=long_media.MEDIA_SECONDS
                        ),
                    },
                ),
                (protocol, {"MAX_ARTIFACT_BYTES": long_media.OUTPUT_BYTES}),
            ):
                limits.enter_context(patch.multiple(module, **attributes))
        asyncio.run(verify(Path(directory), long_handoff=long_handoff))
