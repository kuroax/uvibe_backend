"""Exercise storage lifecycle against the disposable PostgreSQL and Linux volumes."""

import asyncio
import hashlib
import os
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from errno import ENOSPC
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from pydantic import SecretStr

from uvibe.bootstrap.runtime import job_store
from uvibe.config import Settings
from uvibe.features.artifacts.application import (
    ATTEMPT_BYTES,
    MAX_ARTIFACT_BYTES,
    Artifact,
    InvalidArtifact,
)
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.application import (
    CapacityExceeded,
    ExecuteConversion,
    PreparedResult,
    ResultExpired,
)
from uvibe.features.conversions.domain import (
    Attempt,
    Dispatch,
    Failure,
    Fixture,
    MediaRequest,
    Operation,
    State,
)
from uvibe.features.conversions.maintenance import Maintenance
from uvibe.features.conversions.persistence import PostgresJobs, one
from uvibe.features.conversions.presentation import ArtifactResponse
from uvibe.features.conversions.processing import TrustedProcessor
from uvibe.infrastructure.database.connections import database
from uvibe.infrastructure.multimedia.ffmpeg import FFmpeg
from uvibe.infrastructure.multimedia.fixtures import open_fixture
from uvibe.infrastructure.queue import Queue

pytestmark = pytest.mark.skipif(
    os.getenv("UVIBE_DB_TESTS") != "1", reason="requires disposable PostgreSQL and Linux storage"
)


@asynccontextmanager
async def runtimes() -> AsyncIterator[
    tuple[PostgresJobs, PostgresJobs, Maintenance, PrivateStorage]
]:
    def settings(role: str) -> Settings:
        return Settings(
            database_password=SecretStr(os.environ[f"UVIBE_{role.upper()}_PASSWORD"]),
            retention_seconds=0,
        )

    api, worker, maintenance = map(settings, ("api", "worker", "maintenance"))
    queue = Queue()
    storage = PrivateStorage(api.storage_root)
    storage.initialize()
    async with (
        database(api, "uvibe_api") as api_pool,
        database(worker, "uvibe_worker") as worker_pool,
        database(maintenance, "uvibe_maintenance") as maintenance_pool,
        queue.app.open_async(pool=maintenance_pool),
    ):
        yield (
            job_store(api_pool, queue, api),
            job_store(worker_pool, queue, worker),
            Maintenance(job_store(maintenance_pool, queue, maintenance), storage),
            storage,
        )


async def dispatch(store: PostgresJobs, job_id: UUID) -> Dispatch:
    async with store.transaction() as conn:
        row = await one(
            conn,
            "SELECT dispatch_id FROM uvibe.attempts WHERE job_id = %s AND generation = 1",
            job_id,
        )
        assert row
        return Dispatch(job_id, 1, row["dispatch_id"])


async def ledger(store: PostgresJobs) -> int:
    async with store.transaction() as conn:
        row = await one(
            conn,
            """
            SELECT count(*) FILTER (WHERE outcome = 'succeeded' AND cleanup_at IS NULL) AS settled,
                   count(*) AS used FROM uvibe.attempts WHERE reserved
            """,
        )
        assert row
        return row["settled"] * MAX_ARTIFACT_BYTES + (row["used"] - row["settled"]) * ATTEMPT_BYTES


async def lifecycle(store: PostgresJobs, artifact_id: UUID):
    async with store.transaction() as conn:
        row = await one(
            conn,
            """
            SELECT a.published_at, a.expires_at, a.deletion_started_at, a.deleted_at,
                   t.reserved, t.cleanup_at
            FROM uvibe.artifacts a JOIN uvibe.attempts t ON t.artifact_id = a.id
            WHERE a.id = %s
            """,
            artifact_id,
        )
        assert row
        return row


async def schedule_deletion(store: PostgresJobs, artifact_id: UUID) -> None:
    async with store.transaction() as conn:
        await conn.execute(
            """UPDATE uvibe.artifacts SET delete_check_at = clock_timestamp()
               WHERE id = %s AND expires_at <= clock_timestamp() AND deleted_at IS NULL""",
            (artifact_id,),
        )


def ready_stage(storage: PrivateStorage, attempt: Attempt, payload: bytes) -> Artifact:
    artifact = Artifact(attempt.artifact_id, len(payload), hashlib.sha256(payload).hexdigest())
    with storage.output(artifact.id) as output:
        assert os.write(output, payload) == len(payload)
    storage.prepare(artifact)
    return artifact


def test_concurrent_admission_uses_one_transactional_byte_budget() -> None:
    async def run() -> None:
        async with runtimes() as (api, _, maintenance, _storage):
            initial = await ledger(api)
            limited = replace(api, max_reserved_bytes=initial + ATTEMPT_BYTES)
            prefix = str(uuid4())
            media = MediaRequest(Operation.WAV_TO_MP3, Fixture.TONE_WAV)
            results = await asyncio.gather(
                *(limited.submit(f"{prefix}-{index}", media) for index in range(8)),
                return_exceptions=True,
            )
            accepted = [job for job in results if not isinstance(job, BaseException)]
            assert len(accepted) == 1
            assert sum(isinstance(result, CapacityExceeded) for result in results) == 7
            assert await ledger(api) == initial + ATTEMPT_BYTES
            accepted_key = f"{prefix}-{results.index(accepted[0])}"
            assert (await limited.submit(accepted_key, media)).id == accepted[0].id
            async with api.transaction() as conn:
                assert (
                    await one(
                        conn,
                        """SELECT count(*) AS n FROM uvibe.jobs j
                           JOIN uvibe.attempts a ON j.id = a.job_id
                           JOIN uvibe_queue.procrastinate_jobs q ON q.id = a.dispatch_id
                           WHERE j.idempotency_key LIKE %s""",
                        prefix + "-%",
                    )
                )["n"] == 1
            recycled = await api.cancel(accepted[0].id)
            assert recycled and recycled.state == State.CANCELLED
            await maintenance.pass_once()
            assert await ledger(api) <= initial
            assert (await limited.submit(f"{prefix}-after-cleanup", media)).state == State.QUEUED

    asyncio.run(run())


def test_expiry_readers_deletion_failure_crash_and_capacity_reuse() -> None:
    async def run() -> None:
        async with runtimes() as (api, worker, maintenance, storage):
            # Resolve earlier disposable attempts before measuring capacity.
            await maintenance.pass_once()
            worker = replace(worker, artifact_availability_seconds=2)
            baseline = await ledger(api)
            job = await api.submit(str(uuid4()), 1)
            attempt = await worker.claim(await dispatch(api, job.id), uuid4())
            assert attempt
            payload = b"protected result"
            artifact = ready_stage(storage, attempt, payload)
            assert await worker.publish(
                attempt, PreparedResult(artifact, lambda: storage.install(artifact.id))
            )
            metadata = await lifecycle(api, artifact.id)
            assert (metadata["expires_at"] - metadata["published_at"]).total_seconds() == 2
            assert metadata["published_at"].utcoffset().total_seconds() == 0
            download = await api.open_result(job.id, storage.open_result)
            assert download
            reached_send = asyncio.Event()
            resume_send = asyncio.Event()
            body = bytearray()

            async def send(message):
                if message["type"] == "http.response.start":
                    reached_send.set()
                    await resume_send.wait()
                else:
                    body.extend(message["body"])

            async def receive():
                pytest.fail("ASGI 2.4 transport should not wait on receive")

            stream = asyncio.create_task(
                ArtifactResponse(download)(
                    {"type": "http", "asgi": {"spec_version": "2.4"}}, receive, send
                )
            )
            try:
                await asyncio.wait_for(reached_send.wait(), 3)

                async def wait_for_expiry() -> None:
                    while (await api.get(job.id)).result_available:
                        await asyncio.sleep(0.02)

                await asyncio.wait_for(wait_for_expiry(), 4)
                with pytest.raises(ResultExpired):
                    await api.open_result(job.id, storage.open_result)
                expired_job = await api.get(job.id)
                assert expired_job.state == State.SUCCEEDED
                assert expired_job.artifact == artifact
                assert not expired_job.result_available
                assert await maintenance.delete_artifact_one()
                assert (await lifecycle(api, artifact.id))["deletion_started_at"] is None
                assert storage.stage(artifact.id).exists()
                assert await ledger(api) == baseline + ATTEMPT_BYTES

                await worker.exited(attempt)
                async with maintenance.store.transaction() as conn:
                    await conn.execute(
                        "UPDATE uvibe.attempts SET cleanup_at = clock_timestamp() "
                        "WHERE dispatch_id = %s",
                        (attempt.dispatch.queue_id,),
                    )
                assert await maintenance.reconcile_artifact_one()
                assert not storage.stage(artifact.id).exists()
                assert await ledger(api) == baseline + MAX_ARTIFACT_BYTES
                await schedule_deletion(maintenance.store, artifact.id)
                assert await maintenance.delete_artifact_one()
                assert (await lifecycle(api, artifact.id))["deletion_started_at"] is not None
                assert await maintenance.delete_artifact_one()
                assert storage.object_path(artifact.id).exists()
                assert (await lifecycle(api, artifact.id))["reserved"]
            finally:
                resume_send.set()
                await stream
            assert body == payload and download.stream.closed

            await schedule_deletion(maintenance.store, artifact.id)
            storage.objects.chmod(0o550)
            try:
                assert await maintenance.delete_artifact_one()
                assert storage.object_path(artifact.id).exists()
                assert (await lifecycle(api, artifact.id))["reserved"]
            finally:
                storage.objects.chmod(0o750)

            limited = replace(api, max_reserved_bytes=baseline + ATTEMPT_BYTES)
            with pytest.raises(CapacityExceeded):
                await limited.submit(str(uuid4()), 1)
            await schedule_deletion(maintenance.store, artifact.id)
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                str(Path(__file__).parents[1] / "fixtures" / "crash_after_unlink.py"),
                str(artifact.id),
            )
            try:
                assert await asyncio.wait_for(process.wait(), 8) == 72
            finally:
                if process.returncode is None:
                    process.kill()
                    await process.wait()
            assert not storage.object_path(artifact.id).exists()
            interrupted = await lifecycle(api, artifact.id)
            assert interrupted["deleted_at"] is None and interrupted["reserved"]
            await asyncio.gather(*(maintenance.delete_artifact_one() for _ in range(3)))
            done = await lifecycle(api, artifact.id)
            assert done["deleted_at"] >= done["deletion_started_at"]
            assert not done["reserved"]
            assert await ledger(api) == baseline
            assert not await maintenance.delete_artifact_one()
            with pytest.raises(ResultExpired):
                await api.open_result(job.id, storage.open_result)
            assert (await api.get(job.id)).state == State.SUCCEEDED
            assert (await limited.submit(str(uuid4()), 1)).state == State.QUEUED

    asyncio.run(run())


def test_reconciliation_blocks_untracked_bytes_until_resolved() -> None:
    async def run() -> None:
        async with runtimes() as (api, _, maintenance, storage):

            async def recheck() -> None:
                async with maintenance.store.transaction() as conn:
                    await conn.execute("UPDATE uvibe.storage_accounting SET checked_at = NULL")
                await maintenance.reconcile_accounting()

            candidate = storage.object_path(uuid4())
            candidate.write_bytes(b"orphaned outside the application ledger")
            try:
                await recheck()
                assert candidate.exists()
                with pytest.raises(CapacityExceeded):
                    await api.submit(str(uuid4()), 1)
            finally:
                candidate.unlink()
            await recheck()
            assert (await api.submit(str(uuid4()), 1)).state == State.QUEUED

    asyncio.run(run())


def test_published_loss_before_deletion_intent_keeps_reservation() -> None:
    async def run() -> None:
        async with runtimes() as (api, worker, maintenance, storage):
            worker = replace(worker, artifact_availability_seconds=1)
            job = await api.submit(str(uuid4()), 1)
            attempt = await worker.claim(await dispatch(api, job.id), uuid4())
            assert attempt
            payload = b"valid"
            artifact = ready_stage(storage, attempt, payload)
            assert await worker.publish(
                attempt, PreparedResult(artifact, lambda: storage.install(artifact.id))
            )
            await worker.exited(attempt)
            await maintenance.reconcile_artifact_one()
            obj = storage.object_path(artifact.id)
            saved = obj.with_suffix(".saved")
            obj.rename(saved)
            try:
                with pytest.raises(InvalidArtifact):
                    await api.open_result(job.id, storage.open_result)
                async with api.transaction() as conn:
                    await conn.execute("SELECT pg_sleep(1)")
                assert await maintenance.delete_artifact_one()
                pending = await lifecycle(api, artifact.id)
                assert pending["deletion_started_at"] is None
                assert pending["reserved"]
            finally:
                saved.rename(obj)
            await schedule_deletion(maintenance.store, artifact.id)
            assert await maintenance.delete_artifact_one()
            assert await maintenance.delete_artifact_one()

    asyncio.run(run())


def test_bounded_tmpfs_exhaustion_does_not_publish(tmp_path: Path) -> None:
    async def run() -> None:
        async with runtimes() as (api, worker, _, _storage):
            storage = PrivateStorage(tmp_path)
            storage.initialize()
            fs = os.statvfs(tmp_path)
            assert fs.f_blocks * fs.f_frsize <= 8 * 1024**2
            job = await api.submit(str(uuid4()), 1024)
            reference = await dispatch(api, job.id)
            filler = tmp_path / "filler"
            with filler.open("wb") as volume:
                os.posix_fallocate(volume.fileno(), 0, storage.space().available_bytes)
                volume.seek(0, os.SEEK_END)
                assert not storage.space().can_allocate(ATTEMPT_BYTES, 4)
                with pytest.raises(OSError) as exhausted:
                    os.write(volume.fileno(), b"x" * 4096)
                assert exhausted.value.errno == ENOSPC
                limited = replace(api, storage_space=storage.space, storage_headroom_bytes=0)
                with pytest.raises(CapacityExceeded):
                    await limited.submit(str(uuid4()), 1)
                await ExecuteConversion(
                    worker, TrustedProcessor(storage, 5, 0, FFmpeg(), open_fixture), uuid4()
                ).run(reference)
                status = await api.get(job.id)
                assert status.state == State.RETRYABLE
                assert status.failure == Failure.STORAGE and status.artifact is None
                assert not any(storage.objects.iterdir())
            filler.unlink()

    asyncio.run(run())


@pytest.mark.parametrize("operation", ["create", "link", "sync"])
def test_storage_errors_leave_no_committed_reference(operation: str, monkeypatch) -> None:
    async def run() -> None:
        async with runtimes() as (api, worker, maintenance, storage):
            job = await api.submit(str(uuid4()), 1)
            reference = await dispatch(api, job.id)
            async with api.transaction() as conn:
                row = await one(
                    conn, "SELECT artifact_id FROM uvibe.attempts WHERE job_id = %s", job.id
                )
            assert row
            artifact_id = row["artifact_id"]
            if operation == "create":
                storage.staging.chmod(0o500)
                try:
                    await ExecuteConversion(
                        worker, TrustedProcessor(storage, 5, 0, FFmpeg(), open_fixture), uuid4()
                    ).run(reference)
                finally:
                    storage.staging.chmod(0o700)
                assert not storage.stage(artifact_id).exists()
            else:
                real_sync = os.fsync
                objects_inode = storage.objects.stat().st_ino

                def sync(descriptor: int) -> None:
                    if os.fstat(descriptor).st_ino == objects_inode:
                        raise OSError(5, "injected directory sync failure")
                    real_sync(descriptor)

                class Installer:
                    async def prepare(self, attempt, _checkpoint):
                        artifact = ready_stage(storage, attempt, b"verified bytes")
                        if operation == "link":
                            storage.object_path(artifact.id).write_bytes(b"existing object")
                        return PreparedResult(artifact, lambda: storage.install(artifact.id))

                with monkeypatch.context() as fault:
                    if operation == "sync":
                        fault.setattr(os, "fsync", sync)
                    await ExecuteConversion(worker, Installer(), uuid4()).run(reference)
                assert storage.object_path(artifact_id).read_bytes() == (
                    b"verified bytes" if operation == "sync" else b"existing object"
                )
            status = await api.get(job.id)
            assert status.state == State.RETRYABLE
            assert status.failure == Failure.STORAGE and status.artifact is None
            async with maintenance.store.transaction() as conn:
                await conn.execute(
                    "UPDATE uvibe.attempts SET cleanup_at = now() - interval '1 day' "
                    "WHERE dispatch_id = %s",
                    (reference.queue_id,),
                )
            assert await maintenance.reconcile_artifact_one()
            assert not storage.object_path(artifact_id).exists()
            assert not storage.stage(artifact_id).exists()
            cancelled = await api.cancel(job.id)
            assert cancelled and cancelled.state == State.CANCELLED

    asyncio.run(run())
