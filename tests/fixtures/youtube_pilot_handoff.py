"""Exercise the pilot ledger and durable handoff with inert provider bytes."""

import asyncio
import hashlib
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractContextManager, asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from functools import partial
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

from httpx2 import ASGITransport, AsyncClient, Response

from tests.fixtures.youtube_conversion import URL, VIDEO, run_tool, settings
from uvibe.bootstrap.api import create_app
from uvibe.bootstrap.runtime import job_store
from uvibe.bootstrap.youtube_pilot import GuestReceipt, PilotLimits, YouTubePilot
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.application import ExecuteConversion
from uvibe.features.conversions.domain import Dispatch
from uvibe.features.conversions.persistence import PostgresJobs, one
from uvibe.features.conversions.processing import TrustedProcessor
from uvibe.features.media_sources.scoped import Principal
from uvibe.features.media_sources.youtube_pilot import PilotNetworkGrant
from uvibe.infrastructure.database.acquisitions import PostgresAcquisitions
from uvibe.infrastructure.database.connections import database
from uvibe.infrastructure.multimedia.client import IsolatedMedia
from uvibe.infrastructure.quarantine import LocalQuarantine
from uvibe.infrastructure.queue import QUEUE, Queue

ORIGIN = "rr1---sn-test.googlevideo.com"


@dataclass(frozen=True, slots=True)
class ControlledGuest:
    review_id: UUID
    limits: PilotLimits
    media: bytes
    before_handoff: Callable[[UUID], Awaitable[None]]
    provider_method: str = "yt-dlp"
    runtime: str = "dedicated-linux-arm64-guest"

    @asynccontextmanager
    async def download(
        self, grant: PilotNetworkGrant, conversion_token: UUID, boundary_id: UUID
    ) -> AsyncIterator[GuestReceipt]:
        await self.before_handoff(conversion_token)
        with BytesIO(self.media) as stream:
            yield GuestReceipt(
                boundary_id,
                grant.video,
                f"https://{ORIGIN}",
                2.0,
                len(self.media),
                hashlib.sha256(self.media).hexdigest(),
                stream,
            )


def unexpected_fixture(_: object) -> AbstractContextManager[int]:
    raise AssertionError("pilot workload requested a packaged fixture")


async def verify(root: Path) -> None:
    app = create_app(settings("API"))
    worker_settings = settings("WORKER")
    storage = PrivateStorage(worker_settings.storage_root)
    storage.initialize()
    quarantine = LocalQuarantine(root / "quarantine")
    quarantine.provision()
    principal = Principal(uuid4())
    media = Path("/opt/uvibe/fixtures/av-mp4.mp4").read_bytes()
    media_digest = hashlib.sha256(media).hexdigest()
    processor = TrustedProcessor(
        storage,
        worker_settings.execution_seconds,
        worker_settings.storage_headroom_bytes,
        IsolatedMedia(),
        unexpected_fixture,
    )
    async with (
        app.router.lifespan_context(app),
        database(settings("IMPORT_TEST"), "uvibe_import_test") as pilot_pool,
        database(worker_settings, "uvibe_worker") as worker_pool,
        AsyncClient(transport=ASGITransport(app), base_url="http://uvibe.test") as client,
    ):
        ledger = PostgresAcquisitions(pilot_pool)
        jobs: PostgresJobs = app.state.jobs

        async def scenario(*, cancel: bool) -> None:
            now = datetime.now(UTC)
            grant = PilotNetworkGrant(
                uuid4(),
                principal.id,
                VIDEO,
                uuid4(),
                (ORIGIN,),
                len(media),
                now,
                now + timedelta(minutes=5),
            )
            await ledger.register_pilot(grant)
            assert await ledger.grant(grant.acquisition_id) is None
            assert await ledger.import_grant(grant.acquisition_id) is None
            token_seen: list[UUID] = []

            async def before_handoff(token: UUID) -> None:
                token_seen.append(token)
                assert (await client.get(location)).json()["state"] == "running"
                if cancel:
                    stopped = await client.post(f"{location}/cancel")
                    assert stopped.json()["state"] == "cancelled"

            guest = ControlledGuest(
                grant.review_id,
                PilotLimits("mp4", "aac", len(media), 65536, 4, 10),
                media,
                before_handoff,
            )
            pilot = YouTubePilot(ledger, quarantine, principal, guest, processor.prepare_media)
            key = uuid4().hex

            async def submit(idempotency_key: str) -> Response:
                return await client.post(
                    "/conversions",
                    json={"operation": "extract-mp3", "url": URL},
                    headers={"Idempotency-Key": idempotency_key},
                )

            if not cancel:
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
            assert not token_seen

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
                              j.id, t.token, t.claimed_at <= a.started_at AS claim_first
                       FROM uvibe.acquisitions a JOIN uvibe.jobs j ON a.id = j.acquisition_id
                       JOIN uvibe.attempts t ON (j.id, j.generation) = (t.job_id, t.generation)
                       WHERE a.id = %s""",
                    grant.acquisition_id,
                )
            assert row and row["id"] == job_id and row["claim_first"]
            assert token_seen == [row["token"]] == [row["conversion_token"]]
            assert row["source_id"] == VIDEO.video_id and row["fetch_reserved_bytes"] == 0
            status = (await client.get(location)).json()
            assert status["id"] == str(job_id)
            if cancel:
                assert row["state"] == "stopped" and row["sha256"] is None
                assert status["state"] == "cancelled" and status["result_url"] is None
                assert (await client.get(f"{location}/result")).status_code == 409
                return
            assert status["state"] == "succeeded" and row["state"] == "sealed"
            assert (row["final_origin"], row["received_bytes"], row["sha256"]) == (
                f"https://{ORIGIN}",
                len(media),
                media_digest,
            )
            result = await client.get(status["result_url"])
            assert result.status_code == 200 and result.headers["Content-Type"] == "audio/mpeg"
            published = await jobs.get(job_id)
            assert published is not None and published.artifact is not None
            assert hashlib.sha256(result.content).hexdigest() == published.artifact.sha256
            path = root / "pilot-handoff.mp3"
            path.write_bytes(result.content)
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
            print(
                json.dumps(
                    {
                        "job_id": str(job_id),
                        "acquisition_id": str(grant.acquisition_id),
                        "source_id": VIDEO.video_id,
                        "claim_before_transfer": row["claim_first"],
                        "input_bytes": len(media),
                        "input_sha256": media_digest,
                        "admission_http": accepted.status_code,
                        "download_http": result.status_code,
                        "download_bytes": len(result.content),
                        "full_decode_exit": 0,
                    }
                )
            )

        await scenario(cancel=False)
        await scenario(cancel=True)


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        asyncio.run(verify(Path(directory)))
