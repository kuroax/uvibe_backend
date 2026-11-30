"""Adapter tests executed inside the disposable Compose project."""

import asyncio
import hashlib
import json
import os
import time
from dataclasses import replace
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import SecretStr

from uvibe.bootstrap.runtime import job_store
from uvibe.config import Settings
from uvibe.features.artifacts.application import Artifact
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.application import (
    CapacityExceeded,
    DatabaseUnavailable,
    IdempotencyConflict,
    PreparedResult,
)
from uvibe.features.conversions.domain import (
    Dispatch,
    Failure,
    Fixture,
    MediaRequest,
    Operation,
    State,
)
from uvibe.features.conversions.maintenance import Maintenance
from uvibe.features.conversions.media import Container
from uvibe.features.conversions.persistence import one
from uvibe.infrastructure.database.connections import conninfo, database
from uvibe.infrastructure.multimedia.ffmpeg import (
    FFMPEG,
    execute,
    input_options,
)
from uvibe.infrastructure.multimedia.fixtures import open_fixture
from uvibe.infrastructure.queue import Queue

pytestmark = pytest.mark.skipif(
    os.getenv("UVIBE_DB_TESTS") != "1", reason="requires disposable PostgreSQL and runtime roles"
)


def settings(role: str) -> Settings:
    return Settings(
        database_password=SecretStr(os.environ[f"UVIBE_{role.upper()}_PASSWORD"]),
        retention_seconds=0,
    )


def test_role_privileges() -> None:
    denied = {
        "api": (
            "CREATE TABLE uvibe.forbidden(id integer)",
            "DELETE FROM uvibe.jobs",
            "UPDATE uvibe.attempts SET token = NULL",
            "INSERT INTO uvibe.artifacts DEFAULT VALUES",
        ),
        "worker": (
            "CREATE TABLE uvibe_queue.forbidden(id integer)",
            "INSERT INTO uvibe.jobs DEFAULT VALUES",
            "UPDATE uvibe.attempts SET reserved = false",
        ),
        "maintenance": (
            "CREATE TABLE uvibe_meta.forbidden(id integer)",
            "INSERT INTO uvibe.jobs DEFAULT VALUES",
            "UPDATE uvibe.attempts SET token = NULL",
            "DELETE FROM uvibe.artifacts",
        ),
    }
    for role, statements in denied.items():
        with psycopg.connect(conninfo(settings(role), f"uvibe_{role}"), autocommit=True) as conn:
            assert conn.execute(
                "SELECT current_user, current_setting('is_superuser')"
            ).fetchone() == (
                f"uvibe_{role}",
                "off",
            )
            for statement in (
                *statements,
                "SELECT * FROM uvibe_meta.migrations",
                "SELECT procrastinate_retry_job_v2(1, NULL, NULL, NULL, NULL)",
                "CREATE TEMP TABLE forbidden(id integer)",
            ):
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    conn.execute(statement)


def test_transactional_visibility_and_rollback() -> None:
    class ObservedQueue(Queue):
        def __init__(self, reader: psycopg.AsyncConnection[object]) -> None:
            super().__init__()
            self.reader = reader
            self.fail_enqueue = True
            self.seen_dispatch = 0

        async def defer(
            self, conn: psycopg.AsyncConnection[object], job_id: UUID, generation: int
        ) -> int:
            dispatch_id = await super().defer(conn, job_id, generation)
            self.seen_dispatch = dispatch_id
            assert await one(self.reader, "SELECT id FROM uvibe.jobs WHERE id=%s", job_id) is None
            assert (
                await one(
                    self.reader,
                    "SELECT id FROM uvibe_queue.procrastinate_jobs WHERE id=%s",
                    dispatch_id,
                )
                is None
            )
            if self.fail_enqueue:
                await super().defer(conn, job_id, generation)
            return dispatch_id

    async def run() -> None:
        config = settings("api")
        async with database(config, "uvibe_api") as pool, pool.connection() as read:
            queue = ObservedQueue(read)
            store = job_store(pool, queue, config)
            key = str(uuid4())
            with pytest.raises(DatabaseUnavailable):
                await store.submit(key, 2)
            assert (
                await one(read, "SELECT id FROM uvibe.jobs WHERE idempotency_key=%s", key) is None
            )
            assert (
                await one(
                    read,
                    "SELECT id FROM uvibe_queue.procrastinate_jobs WHERE id=%s",
                    queue.seen_dispatch,
                )
                is None
            )

            queue.fail_enqueue = False
            created, replay = await asyncio.gather(store.submit(key, 2), store.submit(key, 2))
            assert created.id == replay.id
            assert (
                await one(
                    read,
                    "SELECT id FROM uvibe_queue.procrastinate_jobs WHERE id=%s",
                    queue.seen_dispatch,
                )
                is not None
            )
            with pytest.raises(IdempotencyConflict):
                await store.submit(key, 3)
            assert (await store.cancel(created.id)).state == State.CANCELLED

    asyncio.run(run())


def test_recovery_fences_cancel_retry_and_publication() -> None:
    async def run() -> None:
        api_cfg, worker_cfg, maintenance_cfg = map(settings, ("api", "worker", "maintenance"))
        queue = Queue()
        async with (
            database(api_cfg, "uvibe_api") as api_pool,
            database(worker_cfg, "uvibe_worker") as worker_pool,
            database(maintenance_cfg, "uvibe_maintenance") as maintenance_pool,
            queue.app.open_async(pool=maintenance_pool),
        ):
            api = job_store(api_pool, queue, api_cfg)
            worker = job_store(worker_pool, queue, worker_cfg)
            recovery = job_store(maintenance_pool, queue, maintenance_cfg)
            storage = PrivateStorage(api_cfg.storage_root)
            coordinator = Maintenance(recovery, storage)
            storage.initialize()

            async def dispatch(job_id: UUID) -> Dispatch:
                async with worker.transaction() as conn:
                    row = await one(
                        conn,
                        """
                        SELECT j.generation, a.dispatch_id FROM uvibe.jobs j JOIN uvibe.attempts a
                        ON (j.id, j.generation) = (a.job_id, a.generation) WHERE j.id = %s
                    """,
                        job_id,
                    )
                    return Dispatch(job_id, row["generation"], row["dispatch_id"])

            async def force_due(job_id: UUID) -> None:
                async with recovery.transaction() as conn:
                    await conn.execute(
                        "UPDATE uvibe.jobs SET next_check_at = now() - interval '1 day' "
                        "WHERE id = %s",
                        (job_id,),
                    )

            async def install_and_claim():
                job = await api.submit(str(uuid4()), 1)
                ref = await dispatch(job.id)
                boundary = uuid4()
                owner = await worker.claim(ref, boundary)
                assert owner
                assert await worker.claim(ref, boundary) is None
                assert not await worker.renew(replace(owner, token=uuid4()))
                return job, owner, boundary

            def forbidden_install() -> None:
                pytest.fail("publication callback ran without authority")

            job, old, boundary = await install_and_claim()
            # A confirmed DB enqueue failure during recovery rolls back supersession.
            async with recovery.transaction() as conn:
                await queue.defer(conn, job.id, 2)
            await force_due(job.id)
            assert await coordinator.recover_one()
            assert await dispatch(job.id) == old.dispatch
            assert (await api.get(job.id)).state == State.RUNNING
            async with recovery.transaction() as conn:
                row = await one(
                    conn,
                    "SELECT id FROM procrastinate_jobs WHERE queueing_lock = %s",
                    f"conversion:{job.id}:2",
                )
                assert await queue.cancel_pending(conn, row["id"])
            await force_due(job.id)
            await asyncio.gather(coordinator.recover_one(), coordinator.recover_one())
            second_ref = await dispatch(job.id)
            assert second_ref.generation == 2
            assert second_ref.queue_id != old.dispatch.queue_id
            async with recovery.transaction() as conn:
                assert (
                    await one(
                        conn,
                        "SELECT count(*) AS n FROM uvibe.attempts WHERE job_id=%s AND reserved",
                        job.id,
                    )
                )["n"] == 2
            assert not await worker.renew(old)
            assert not await worker.fail(old, Failure.PROCESS, retryable=True)
            old_result = PreparedResult(Artifact(old.artifact_id, 1, "0" * 64), forbidden_install)
            assert not await worker.publish(old, old_result)

            with storage.output(old.artifact_id):
                pass
            async with recovery.transaction() as conn:
                await conn.execute(
                    "UPDATE uvibe.attempts SET cleanup_at = now() - interval '1 day' "
                    "WHERE dispatch_id=%s",
                    (old.dispatch.queue_id,),
                )
            for _ in range(8):
                await coordinator.reconcile_artifact_one()
            assert storage.stage(old.artifact_id).exists()
            assert await coordinator.record_boundary_exit(boundary) == 1
            async with recovery.transaction() as conn:
                await conn.execute(
                    "UPDATE uvibe.attempts SET cleanup_at = now() - interval '1 day' "
                    "WHERE dispatch_id=%s",
                    (old.dispatch.queue_id,),
                )
            assert await coordinator.reconcile_artifact_one()
            assert not storage.stage(old.artifact_id).exists()

            second = await worker.claim(second_ref, uuid4())
            assert second
            assert await worker.fail(second, Failure.PROCESS, retryable=True)
            await worker.exited(second)
            await force_due(job.id)
            assert await coordinator.recover_one()
            third_ref = await dispatch(job.id)
            assert third_ref.generation == 3 and third_ref.queue_id != second_ref.queue_id
            third = await worker.claim(third_ref, uuid4())
            assert third
            await force_due(job.id)
            assert await coordinator.recover_one()
            exhausted = await api.get(job.id)
            assert (
                exhausted
                and exhausted.state == State.FAILED
                and exhausted.failure == Failure.STALLED
            )
            assert not await worker.renew(third)
            await worker.exited(third)

            pending, candidate, _ = await install_and_claim()
            await force_due(pending.id)
            assert await coordinator.recover_one()
            assert (await api.cancel(pending.id)).state == State.CANCELLED
            assert (await api.cancel(pending.id)).state == State.CANCELLED
            assert await worker.claim(await dispatch(pending.id), uuid4()) is None
            result = PreparedResult(Artifact(candidate.artifact_id, 1, "0" * 64), forbidden_install)
            assert not await worker.publish(candidate, result)
            await worker.exited(candidate)

            finished, executing, _ = await install_and_claim()
            content = b"verified"
            metadata = Artifact(
                executing.artifact_id, len(content), hashlib.sha256(content).hexdigest()
            )
            with storage.output(metadata.id) as output_fd:
                os.write(output_fd, content)
            storage.prepare(metadata)
            await force_due(finished.id)
            installed = asyncio.Event()

            def install() -> None:
                storage.install(metadata.id)
                installed.set()

            async def compete() -> None:
                await asyncio.wait_for(installed.wait(), 3)
                _, cancellation = await asyncio.gather(
                    coordinator.recover_one(), api.cancel(finished.id)
                )
                assert cancellation and cancellation.state == State.SUCCEEDED

            published, _ = await asyncio.gather(
                worker.publish(executing, PreparedResult(metadata, install)), compete()
            )
            assert published
            assert await worker.claim(executing.dispatch, uuid4()) is None
            for _ in range(2):
                await coordinator.pass_once()
            assert storage.stage(metadata.id).exists()  # Receipt still pending.
            await worker.exited(executing)
            async with recovery.transaction() as conn:
                await conn.execute(
                    "UPDATE uvibe.attempts SET cleanup_at = now() - interval '1 day' "
                    "WHERE dispatch_id=%s",
                    (executing.dispatch.queue_id,),
                )
            await coordinator.pass_once()
            assert not storage.stage(metadata.id).exists()
            with storage.open_result(metadata) as artifact:
                assert artifact.read() == content
            with pytest.raises(CapacityExceeded):
                saturated = replace(api, max_reserved=0)
                await saturated.submit(str(uuid4()), 1)

    asyncio.run(run())


@pytest.mark.parametrize("action", ["cancel", "recover", "database_checkpoint_timeout"])
def test_database_controls_running_process(action: str, tmp_path: Path) -> None:
    from uvibe.infrastructure.processes import live_group, supervise

    async def run() -> None:
        script = Path(__file__).parents[1] / "fixtures" / "process_probe.py"
        api_cfg, worker_cfg, maintenance_cfg = map(settings, ("api", "worker", "maintenance"))
        queue = Queue()
        async with (
            database(api_cfg, "uvibe_api") as api_pool,
            database(worker_cfg, "uvibe_worker") as worker_pool,
            database(maintenance_cfg, "uvibe_maintenance") as maintenance_pool,
            queue.app.open_async(pool=maintenance_pool),
        ):
            api = job_store(api_pool, queue, api_cfg)
            worker = job_store(worker_pool, queue, worker_cfg)
            recovery = job_store(maintenance_pool, queue, maintenance_cfg)
            storage = PrivateStorage(tmp_path)
            storage.initialize()
            job = await api.submit(str(uuid4()), 1)
            async with worker.transaction() as conn:
                reference = await one(
                    conn, "SELECT dispatch_id FROM uvibe.attempts WHERE job_id=%s", job.id
                )
            owner = await worker.claim(Dispatch(job.id, 1, reference["dispatch_id"]), uuid4())
            assert owner
            output = storage.stage(owner.artifact_id) / "output"
            running = asyncio.Event()
            changed = asyncio.Event()

            async def checkpoint() -> bool:
                if output.stat().st_size:
                    running.set()
                    await changed.wait()
                return await worker.renew(owner)

            async def change_authority() -> None:
                await asyncio.wait_for(running.wait(), 3)
                if action == "cancel":
                    result = await api.cancel(job.id)
                    assert result and result.state == State.CANCELLED
                elif action == "recover":
                    async with recovery.transaction() as conn:
                        await conn.execute(
                            "UPDATE uvibe.jobs SET next_check_at = now() WHERE id = %s", (job.id,)
                        )
                    coordinator = Maintenance(recovery, storage)
                    assert await coordinator.recover_one()
                changed.set()

            with storage.output(owner.artifact_id) as fd:
                handling = asyncio.create_task(supervise(script, ("resistant",), fd, checkpoint, 8))
                if action == "database_checkpoint_timeout":
                    await asyncio.wait_for(running.wait(), 3)
                    async with api.transaction() as blocked:
                        await blocked.execute(
                            "SELECT id FROM uvibe.jobs WHERE id = %s FOR UPDATE", (job.id,)
                        )
                        changed.set()
                        result = await asyncio.wait_for(handling, 5)
                else:
                    result, _ = await asyncio.gather(handling, change_authority())
            assert result.reason == "authority_lost" and result.forced
            marker = json.loads(output.read_text())
            assert not live_group(marker["pid"])
            await worker.exited(owner)
            assert (await api.get(job.id)).artifact is None
            await api.cancel(job.id)

    asyncio.run(run())


@pytest.mark.parametrize("action", ["cancel", "recover"])
def test_database_revokes_actual_ffmpeg(action: str, tmp_path: Path) -> None:
    async def run() -> None:
        api_cfg, worker_cfg, maintenance_cfg = map(settings, ("api", "worker", "maintenance"))
        queue = Queue()
        storage = PrivateStorage(tmp_path)
        storage.initialize()
        async with (
            database(api_cfg, "uvibe_api") as api_pool,
            database(worker_cfg, "uvibe_worker") as worker_pool,
            database(maintenance_cfg, "uvibe_maintenance") as maintenance_pool,
            queue.app.open_async(pool=maintenance_pool),
        ):
            api = job_store(api_pool, queue, api_cfg)
            worker = job_store(worker_pool, queue, worker_cfg)
            recovery = job_store(maintenance_pool, queue, maintenance_cfg)
            media = MediaRequest(Operation.REMUX_MP4, Fixture.AV_MKV)
            job = await api.submit(str(uuid4()), media)
            async with worker.transaction() as conn:
                ref = await one(
                    conn, "SELECT dispatch_id FROM uvibe.attempts WHERE job_id=%s", job.id
                )
            assert ref
            owner = await worker.claim(Dispatch(job.id, 1, ref["dispatch_id"]), uuid4())
            assert owner
            running = asyncio.Event()
            changed = asyncio.Event()
            active_pid = None

            async def checkpoint() -> bool:
                nonlocal active_pid
                children = Path(f"/proc/self/task/{os.getpid()}/children").read_text().split()
                for child in children:
                    try:
                        if Path(f"/proc/{child}/comm").read_text().strip() == "ffmpeg":
                            active_pid = int(child)
                            running.set()
                            await changed.wait()
                            break
                    except FileNotFoundError:
                        continue
                return await worker.renew(owner)

            async def revoke() -> None:
                await asyncio.wait_for(running.wait(), 3)
                if action == "cancel":
                    cancelled = await api.cancel(job.id)
                    assert cancelled and cancelled.state == State.CANCELLED
                else:
                    async with recovery.transaction() as conn:
                        await conn.execute(
                            "UPDATE uvibe.jobs SET next_check_at=now() WHERE id=%s", (job.id,)
                        )
                    coordinator = Maintenance(recovery, storage)
                    assert await coordinator.recover_one()
                changed.set()

            with (
                open_fixture(Fixture.AV_MKV) as source,
                storage.output(owner.artifact_id) as target,
            ):
                result, _ = await asyncio.gather(
                    execute(
                        FFMPEG,
                        (
                            "-nostdin",
                            "-n",
                            "-re",
                            *input_options(source, Container.MKV),
                            "-map",
                            "0",
                            "-c",
                            "copy",
                            "-f",
                            "mp4",
                            "-fd",
                            str(target),
                            "fd:",
                        ),
                        (source, target),
                        checkpoint,
                        time.monotonic() + 5,
                        output_bytes=65536,
                    ),
                    revoke(),
                )
            assert result is None and active_pid is not None
            assert not Path(f"/proc/{active_pid}").exists()
            obsolete = PreparedResult(
                Artifact(owner.artifact_id, 1, "0" * 64),
                lambda: pytest.fail("revoked attempt installed output"),
            )
            assert not await worker.publish(owner, obsolete)
            await worker.exited(owner)
            current = await api.get(job.id)
            assert current and current.artifact is None
            await api.cancel(job.id)

    asyncio.run(run())
