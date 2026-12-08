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
from psycopg.rows import DictRow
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
from uvibe.infrastructure.queue import QUEUE, Queue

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


def test_queue_reconciliation_replays_after_committed_settlement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class InterruptedReconciliation(Exception):
        pass

    async def run() -> None:
        api_cfg, worker_cfg, maintenance_cfg = map(settings, ("api", "worker", "maintenance"))
        storage = PrivateStorage(api_cfg.storage_root)
        storage.initialize()
        queue = Queue()
        async with (
            database(api_cfg, "uvibe_api") as api_pool,
            database(worker_cfg, "uvibe_worker") as worker_pool,
            database(maintenance_cfg, "uvibe_maintenance") as maintenance_pool,
            queue.app.open_async(pool=maintenance_pool),
            await psycopg.AsyncConnection.connect(
                conninfo(maintenance_cfg, "uvibe_maintenance"), autocommit=True
            ) as read,
        ):
            api = job_store(api_pool, queue, api_cfg)
            worker = job_store(worker_pool, queue, worker_cfg)
            recovery = job_store(maintenance_pool, queue, maintenance_cfg)
            coordinator = Maintenance(recovery, storage)
            job = await api.submit(str(uuid4()), 1)
            initial = await one(
                read, "SELECT dispatch_id FROM uvibe.attempts WHERE job_id = %s", job.id
            )
            assert initial is not None
            dispatch_id = initial["dispatch_id"]
            async with worker.transaction() as conn:
                registered = await one(conn, "SELECT procrastinate_register_worker_v1() AS id")
                assert registered is not None
                worker_id = registered["id"]
                # Pick this dispatch ahead of ordinary work in the shared integration database.
                await conn.execute(
                    "UPDATE procrastinate_jobs SET priority = 1 WHERE id = %s", (dispatch_id,)
                )
                fetched = await one(
                    conn,
                    "SELECT id FROM procrastinate_fetch_job_v2(ARRAY[%s]::varchar[], %s)",
                    QUEUE,
                    worker_id,
                )
                assert fetched == {"id": dispatch_id}
            old = await worker.claim(Dispatch(job.id, 1, dispatch_id), uuid4())
            assert old is not None
            async with worker.transaction() as conn:
                # A reaped queue worker leaves its dispatch doing with no worker heartbeat.
                await conn.execute("SELECT procrastinate_unregister_worker_v1(%s)", (worker_id,))
            observed = await queue.observe(read, dispatch_id)
            assert observed.phase == "executing" and observed.stalled

            async with recovery.transaction() as conn:
                await conn.execute(
                    "UPDATE uvibe.jobs SET next_check_at = TIMESTAMPTZ '2000-01-01 UTC' "
                    "WHERE id = %s",
                    (job.id,),
                )
            assert await coordinator.recover_one()
            async with recovery.transaction() as conn:
                # Make the pending marker first even when prior tests left due candidates.
                await conn.execute(
                    "UPDATE uvibe.attempts SET reconcile_at = TIMESTAMPTZ '2000-01-01 UTC' "
                    "WHERE dispatch_id = %s AND reconcile_at IS NOT NULL",
                    (dispatch_id,),
                )

            async def snapshot() -> DictRow:
                row = await one(
                    read,
                    """
                    SELECT to_jsonb(j) AS job,
                           ARRAY(SELECT to_jsonb(a) FROM uvibe.attempts a WHERE a.job_id = j.id
                                 ORDER BY a.generation) AS attempts,
                           ARRAY(SELECT to_jsonb(q) FROM procrastinate_jobs q
                                 WHERE q.args->>'job_id' = j.id::text ORDER BY q.id) AS dispatches,
                           ARRAY(SELECT to_jsonb(a) FROM uvibe.artifacts a WHERE a.job_id = j.id
                                 ORDER BY a.id) AS artifacts
                    FROM uvibe.jobs j WHERE j.id = %s
                    """,
                    job.id,
                )
                assert row is not None
                return row

            before = await snapshot()
            obsolete, successor = before["attempts"]
            doing, pending = before["dispatches"]
            assert before["job"]["state"] == State.QUEUED and before["job"]["generation"] == 2
            assert obsolete["dispatch_id"] == doing["id"] == dispatch_id
            assert obsolete["outcome"] == "superseded" and obsolete["reconcile_at"] is not None
            assert obsolete["failure"] == Failure.STALLED
            assert doing["status"] == "doing" and doing["worker_id"] is None
            assert successor["generation"] == 2 and successor["outcome"] is None
            assert successor["token"] is None and successor["reconcile_at"] is None
            assert obsolete["reserved"] and successor["reserved"] and before["artifacts"] == []
            assert successor["dispatch_id"] == pending["id"] != dispatch_id
            assert pending["status"] == "todo"

            schedule_queue = coordinator.schedule_queue

            async def interrupt(
                conn: psycopg.AsyncConnection[object], queue_id: int, delay: int | None
            ) -> None:
                assert queue_id == dispatch_id and delay is None
                await schedule_queue(conn, queue_id, delay)
                assert await one(
                    conn, "SELECT reconcile_at FROM uvibe.attempts WHERE dispatch_id = %s", queue_id
                ) == {"reconcile_at": None}
                assert await one(
                    read,
                    "SELECT status::text AS status FROM procrastinate_jobs WHERE id = %s",
                    queue_id,
                ) == {"status": "failed"}
                raise InterruptedReconciliation

            with monkeypatch.context() as patch, pytest.raises(InterruptedReconciliation):
                patch.setattr(coordinator, "schedule_queue", interrupt)
                await coordinator.reconcile_queue_one()

            interrupted = await snapshot()
            failed, _ = interrupted["dispatches"]
            assert failed["id"] == dispatch_id and failed["status"] == "failed"
            assert interrupted == before | {"dispatches": [failed, pending]}

            assert await coordinator.reconcile_queue_one()
            assert not await worker.renew(old)
            # A NULL marker excludes this attempt from selection even if other attempts are due.
            assert await snapshot() == interrupted | {
                "attempts": [obsolete | {"reconcile_at": None}, successor]
            }

    asyncio.run(asyncio.wait_for(run(), timeout=30))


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
