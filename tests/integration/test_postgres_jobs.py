"""Adapter tests executed inside the disposable Compose project."""

import asyncio
import hashlib
import json
import os
import sys
import time
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import replace
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg.rows import DictRow
from pydantic import SecretStr

from uvibe.bootstrap.runtime import artifact_storage, job_store
from uvibe.bootstrap.youtube_local import LocalSettings, compose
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
    SealedMediaRequest,
    State,
)
from uvibe.features.conversions.maintenance import Maintenance
from uvibe.features.conversions.media import Container
from uvibe.features.conversions.persistence import PostgresJobs, one
from uvibe.features.media_sources.youtube import validate_youtube_source
from uvibe.features.media_sources.youtube_pilot import YouTubeAcquisitionPolicy
from uvibe.infrastructure.database.acquisitions import PostgresAcquisitions
from uvibe.infrastructure.database.connections import conninfo, database
from uvibe.infrastructure.multimedia.ffmpeg import (
    FFMPEG,
    execute,
    input_options,
)
from uvibe.infrastructure.multimedia.fixtures import open_fixture
from uvibe.infrastructure.queue import QUEUE, Queue
from uvibe.pilot_media import PilotProcessingProfile

pytestmark = pytest.mark.skipif(
    os.getenv("UVIBE_DB_TESTS") != "1", reason="requires disposable PostgreSQL and runtime roles"
)


def settings(role: str) -> Settings:
    return Settings(
        database_password=SecretStr(os.environ[f"UVIBE_{role.upper()}_PASSWORD"]),
        retention_seconds=0,
    )


async def make_first_due(conn: psycopg.AsyncConnection[object], job_id: UUID) -> None:
    # Only move this test's row. Other tests can leave older due jobs in the shared database.
    await conn.execute(
        """
        UPDATE uvibe.jobs SET next_check_at = LEAST(
            statement_timestamp(), (SELECT min(next_check_at) FROM uvibe.jobs WHERE id <> %s)
        ) - interval '1 microsecond' WHERE id = %s
        """,
        (job_id, job_id),
    )
    first = await one(
        conn,
        """
        SELECT id FROM uvibe.jobs WHERE next_check_at <= statement_timestamp()
        ORDER BY next_check_at, id LIMIT 1
        """,
    )
    assert first == {"id": job_id}, f"expected {job_id} first in recovery order, got {first}"


async def recover_attempt(coordinator: Maintenance, old: Dispatch) -> None:
    # The nested verifier has stopped the worker and background maintenance.
    async with coordinator.store.transaction() as conn:
        await make_first_due(conn, old.job_id)
    assert await coordinator.recover_one(), old

    async with coordinator.store.transaction() as conn:
        committed = await one(
            conn,
            """
            SELECT j.state, j.generation, j.artifact_id,
                   ARRAY(SELECT jsonb_build_array(a.generation, a.dispatch_id, a.outcome,
                                                  a.token IS NULL, a.reserved)
                         FROM uvibe.attempts a WHERE a.job_id = j.id
                         ORDER BY a.generation) AS attempts,
                   ARRAY(SELECT jsonb_build_array(q.id, q.status, (q.args->>'generation')::int)
                         FROM procrastinate_jobs q WHERE q.args->>'job_id' = j.id::text
                         ORDER BY q.id) AS dispatches,
                   EXISTS(SELECT 1 FROM uvibe.artifacts WHERE job_id = j.id) AS has_artifact
            FROM uvibe.jobs j WHERE j.id = %s
            """,
            old.job_id,
        )

    generation = old.generation + 1
    assert committed is not None, old
    assert (committed["state"], committed["generation"]) == (State.QUEUED, generation), (
        old,
        committed,
    )
    assert committed["artifact_id"] is None and not committed["has_artifact"], old
    attempts, dispatches = committed["attempts"], committed["dispatches"]
    assert len(attempts) == len(dispatches) == 2, (old, committed)
    previous, successor = attempts
    assert previous == [old.generation, old.queue_id, "superseded", False, True], (old, previous)
    successor_id = successor[1]
    assert successor_id != old.queue_id
    assert successor == [generation, successor_id, None, True, True], (old, successor)
    old_id, _, old_generation = dispatches[0]
    assert (old_id, old_generation) == (old.queue_id, old.generation), (old, dispatches)
    assert dispatches[1] == [successor_id, "todo", generation], (old, dispatches)


@asynccontextmanager
async def cancel_test_job(
    api: PostgresJobs, job_id: UUID, *, reconcile_pending: Maintenance | None = None
) -> AsyncIterator[None]:
    try:
        yield
    finally:
        failure = sys.exception()
        try:
            cancelled = await api.cancel(job_id)
            assert cancelled and cancelled.state == State.CANCELLED, job_id
            if failure is None and reconcile_pending is not None:
                # Reconcile only the unclaimed current attempt. A superseded claimed attempt
                # keeps its reservation until there is an actual execution-exit receipt.
                async with reconcile_pending.store.transaction() as conn:
                    attempt = await one(
                        conn,
                        """
                        UPDATE uvibe.attempts AS a SET
                            reconcile_at = LEAST(statement_timestamp(), (
                                SELECT min(reconcile_at) FROM uvibe.attempts
                            )) - interval '1 microsecond',
                            cleanup_at = LEAST(statement_timestamp(), (
                                SELECT min(cleanup_at) FROM uvibe.attempts
                            )) - interval '1 microsecond'
                        FROM uvibe.jobs AS j
                        WHERE (a.job_id, a.generation) = (j.id, j.generation)
                          AND j.id = %s AND a.outcome = 'cancelled' AND a.token IS NULL
                        RETURNING a.dispatch_id
                        """,
                        job_id,
                    )
                assert attempt is not None, job_id
                dispatch_id = attempt["dispatch_id"]
                assert await reconcile_pending.reconcile_queue_one(), dispatch_id
                assert await reconcile_pending.reconcile_artifact_one(), dispatch_id
                async with reconcile_pending.store.transaction() as conn:
                    settled = await one(
                        conn,
                        """
                        SELECT j.next_check_at, a.reconcile_at, a.cleanup_at, a.reserved,
                               a.exited_at, q.status::text AS queue_state
                        FROM uvibe.jobs j JOIN uvibe.attempts a ON j.id = a.job_id
                        JOIN procrastinate_jobs q ON q.id = a.dispatch_id
                        WHERE a.dispatch_id = %s
                        """,
                        dispatch_id,
                    )
                assert settled == {
                    "next_check_at": None,
                    "reconcile_at": None,
                    "cleanup_at": None,
                    "reserved": False,
                    "exited_at": None,
                    "queue_state": "cancelled",
                }, (job_id, dispatch_id, settled)
        except Exception as cleanup_error:
            if failure is None:
                raise
            failure.add_note(f"Cleanup failed for test job {job_id}: {cleanup_error!r}")


def test_role_privileges() -> None:
    denied = {
        "api": (
            "CREATE TABLE uvibe.forbidden(id integer)",
            "DELETE FROM uvibe.jobs",
            "UPDATE uvibe.attempts SET token = NULL",
            "INSERT INTO uvibe.artifacts DEFAULT VALUES",
            "SELECT * FROM uvibe.acquisitions",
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


def test_youtube_policy_submission_creates_one_job_authority(tmp_path: Path) -> None:
    async def run() -> None:
        profile = PilotProcessingProfile.YOUTUBE_WEBM
        config = LocalSettings(
            environment="local",
            trusted_jobs=True,
            database_password=settings("api").database_password,
            storage_root=tmp_path,
            storage_headroom_bytes=0,
            artifact_max_bytes=profile.limits.output_bytes,
            youtube_principal=uuid4(),
            youtube_live=True,
            youtube_acquisition_policy=YouTubeAcquisitionPolicy.DIRECT_PLAYER_WEBM,
        )
        video = validate_youtube_source("https://youtu.be/AbC_12-DeFA?si=share")
        same_video = validate_youtube_source(video.canonical_url)
        other_video = validate_youtube_source("https://www.youtube.com/shorts/Def_34-GhIJ")
        key = str(uuid4())
        storage = artifact_storage(config)
        async with (
            database(config, "uvibe_api") as api_pool,
            database(settings("worker"), "uvibe_worker") as worker_pool,
        ):
            jobs = job_store(api_pool, Queue(), config, storage)
            service = compose(config, api_pool, storage)
            first, replay = await asyncio.gather(
                service.submit(jobs, key, video), service.submit(jobs, key, same_video)
            )
            assert first.id == replay.id
            async with AsyncExitStack() as cleanup:
                await cleanup.enter_async_context(cancel_test_job(jobs, first.id))
                with pytest.raises(IdempotencyConflict):
                    await service.submit(jobs, key, other_video)
                other_config = config.model_copy(update={"youtube_principal": uuid4()})
                with pytest.raises(IdempotencyConflict):
                    await compose(other_config, api_pool, storage).submit(jobs, key, video)
                async with jobs.transaction() as conn:
                    row = await one(
                        conn,
                        """SELECT t.generation, t.dispatch_id FROM uvibe.attempts t
                           WHERE t.job_id = %s""",
                        first.id,
                    )
                assert row is not None
                dispatch = Dispatch(first.id, row["generation"], row["dispatch_id"])
                worker_jobs = job_store(worker_pool, Queue(), config, storage)
                attempt = await worker_jobs.claim(dispatch, uuid4())
                assert attempt is not None and isinstance(attempt.workload, SealedMediaRequest)
                ledger = PostgresAcquisitions(worker_pool, partial_retention_seconds=0)
                grant = await ledger.pilot_grant(attempt.workload.acquisition_id)
                assert grant is not None
                assert (grant.principal_id, grant.video) == (config.youtube_principal, video)
                assert grant.discover_cdn and grant.destination_hosts == ()
                assert grant.processing_profile == profile
                assert grant.max_bytes == profile.limits.input_bytes == 2_621_440
                boundary, producer = uuid4(), uuid4()
                assert not await ledger.admit(
                    grant, boundary, fetch_boundary_id=producer, conversion_token=uuid4()
                )
                assert await ledger.admit(
                    grant, boundary, fetch_boundary_id=producer, conversion_token=attempt.token
                )

                second = await service.submit(jobs, str(uuid4()), other_video)
                await cleanup.enter_async_context(cancel_test_job(jobs, second.id))
                async with jobs.transaction() as conn:
                    row = await one(
                        conn,
                        "SELECT generation, dispatch_id FROM uvibe.attempts WHERE job_id = %s",
                        second.id,
                    )
                assert row is not None
                second_attempt = await worker_jobs.claim(
                    Dispatch(second.id, row["generation"], row["dispatch_id"]), uuid4()
                )
                assert second_attempt is not None
                assert isinstance(second_attempt.workload, SealedMediaRequest)
                second_grant = await ledger.pilot_grant(second_attempt.workload.acquisition_id)
                assert second_grant is not None
                second_boundary, second_producer = uuid4(), uuid4()
                assert not await ledger.admit(
                    second_grant,
                    second_boundary,
                    fetch_boundary_id=second_producer,
                    conversion_token=second_attempt.token,
                )
                async with worker_pool.connection() as conn:
                    rows = await conn.execute(
                        """SELECT state, reserved_bytes, fetch_reserved_bytes
                           FROM uvibe.acquisitions WHERE id IN (%s, %s) ORDER BY state""",
                        (grant.acquisition_id, second_grant.acquisition_id),
                    )
                    assert await rows.fetchall() == [
                        ("granted", 0, 0),
                        ("pending", 5_242_880, 2_621_440),
                    ]
                assert await ledger.confirm_fetch_exit(producer)
                await ledger.prepare_cleanup(boundary)
                await ledger.release(grant.acquisition_id)
                assert await ledger.admit(
                    second_grant,
                    second_boundary,
                    fetch_boundary_id=second_producer,
                    conversion_token=second_attempt.token,
                )
                assert await ledger.confirm_fetch_exit(second_producer)
                await ledger.prepare_cleanup(second_boundary)
                await ledger.release(second_grant.acquisition_id)

    asyncio.run(run())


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
                    await make_first_due(conn, job_id)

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
            AsyncExitStack() as cleanup,
        ):
            api = job_store(api_pool, queue, api_cfg)
            worker = job_store(worker_pool, queue, worker_cfg)
            recovery = job_store(maintenance_pool, queue, maintenance_cfg)
            coordinator = Maintenance(recovery, storage)
            job = await api.submit(str(uuid4()), 1)
            await cleanup.enter_async_context(
                cancel_test_job(api, job.id, reconcile_pending=coordinator)
            )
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

            await recover_attempt(coordinator, old.dispatch)
            async with recovery.transaction() as conn:
                # Make the pending marker first even when prior tests left due candidates.
                await conn.execute(
                    """
                    UPDATE uvibe.attempts SET reconcile_at = LEAST(statement_timestamp(), (
                        SELECT min(reconcile_at) FROM uvibe.attempts
                    )) - interval '1 microsecond'
                    WHERE dispatch_id = %s AND reconcile_at IS NOT NULL
                    """,
                    (dispatch_id,),
                )
                assert await one(
                    conn,
                    """
                    SELECT dispatch_id FROM uvibe.attempts
                    WHERE reconcile_at <= statement_timestamp()
                    ORDER BY reconcile_at, dispatch_id LIMIT 1
                    """,
                ) == {"dispatch_id": dispatch_id}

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
            AsyncExitStack() as cleanup,
        ):
            api = job_store(api_pool, queue, api_cfg)
            worker = job_store(worker_pool, queue, worker_cfg)
            recovery = job_store(maintenance_pool, queue, maintenance_cfg)
            storage = PrivateStorage(tmp_path)
            storage.initialize()
            coordinator = Maintenance(recovery, PrivateStorage(api_cfg.storage_root))
            job = await api.submit(str(uuid4()), 1)
            await cleanup.enter_async_context(cancel_test_job(api, job.id))
            async with worker.transaction() as conn:
                reference = await one(
                    conn, "SELECT dispatch_id FROM uvibe.attempts WHERE job_id=%s", job.id
                )
            owner = await worker.claim(Dispatch(job.id, 1, reference["dispatch_id"]), uuid4())
            assert owner
            competitor_id = None
            competitor_before = None

            async def competitor_state(job_id: UUID) -> DictRow | None:
                async with recovery.transaction() as conn:
                    return await one(
                        conn,
                        """
                        SELECT j.state, j.generation, j.next_check_at,
                               j.next_check_at <= statement_timestamp() AS due,
                               a.dispatch_id, q.status::text AS queue_state
                        FROM uvibe.jobs j JOIN uvibe.attempts a
                          ON (j.id, j.generation) = (a.job_id, a.generation)
                        JOIN procrastinate_jobs q ON q.id = a.dispatch_id
                        WHERE j.id = %s
                        """,
                        job_id,
                    )

            if action == "recover":
                competitor_id = (await api.submit(str(uuid4()), 1)).id
                await cleanup.enter_async_context(
                    cancel_test_job(api, competitor_id, reconcile_pending=coordinator)
                )
                async with recovery.transaction() as conn:
                    # This pending job would precede a target made due with now().
                    await conn.execute(
                        "UPDATE uvibe.jobs SET next_check_at = now() - interval '1 day' "
                        "WHERE id = %s",
                        (competitor_id,),
                    )
                competitor_before = await competitor_state(competitor_id)
                assert competitor_before is not None and competitor_before["due"]
                assert competitor_before["state"] == State.QUEUED
                assert competitor_before["queue_state"] == "todo"

            output = storage.stage(owner.artifact_id) / "output"
            running = asyncio.Event()
            changed = asyncio.Event()
            renewal_cancelled = asyncio.Event()
            renewal = None

            async def checkpoint() -> bool:
                nonlocal renewal
                if not output.stat().st_size:
                    return await worker.renew(owner)
                running.set()
                await changed.wait()
                try:
                    renewal = await worker.renew(owner)
                except asyncio.CancelledError:
                    renewal_cancelled.set()
                    raise
                return renewal

            async def change_authority() -> None:
                await asyncio.wait_for(running.wait(), 3)
                if action == "cancel":
                    result = await api.cancel(job.id)
                    assert result and result.state == State.CANCELLED
                elif action == "recover":
                    await recover_attempt(coordinator, owner.dispatch)
                changed.set()

            with storage.output(owner.artifact_id) as fd:
                async with asyncio.TaskGroup() as tasks:
                    handling = tasks.create_task(
                        supervise(script, ("resistant",), fd, checkpoint, 8)
                    )
                    if action == "database_checkpoint_timeout":
                        await asyncio.wait_for(running.wait(), 3)
                        async with api.transaction() as blocked:
                            await blocked.execute(
                                "SELECT id FROM uvibe.jobs WHERE id = %s FOR UPDATE", (job.id,)
                            )
                            changed.set()
                            await asyncio.wait_for(handling, 5)
                            assert renewal_cancelled.is_set() and renewal is None
                    else:
                        tasks.create_task(change_authority())
            result = handling.result()
            if action != "database_checkpoint_timeout":
                assert renewal is False, f"{owner.dispatch}: checkpoint did not decline renewal"
            if competitor_id is not None:
                assert await competitor_state(competitor_id) == competitor_before
            assert result.reason == "authority_lost" and result.forced
            marker = json.loads(output.read_text())
            assert marker["descendant"] is not None
            assert not live_group(marker["pid"])
            await worker.exited(owner)
            assert (await api.get(job.id)).artifact is None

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
            AsyncExitStack() as cleanup,
            queue.app.open_async(pool=maintenance_pool),
        ):
            api = job_store(api_pool, queue, api_cfg)
            worker = job_store(worker_pool, queue, worker_cfg)
            recovery = job_store(maintenance_pool, queue, maintenance_cfg)
            media = MediaRequest(Operation.REMUX_MP4, Fixture.AV_MKV)
            job = await api.submit(str(uuid4()), media)
            await cleanup.enter_async_context(cancel_test_job(api, job.id))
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
            renewal = None

            async def checkpoint() -> bool:
                nonlocal active_pid, renewal
                children = Path(f"/proc/self/task/{os.getpid()}/children").read_text().split()
                for child in children:
                    pid = int(child)
                    try:
                        args = Path(f"/proc/{pid}/cmdline").read_bytes().rstrip(b"\0").split(b"\0")
                        intended_child = (
                            args[0] == os.fsencode(FFMPEG)
                            and args[-3:] == [b"-fd", str(target).encode(), b"fd:"]
                            and os.getpgid(pid) == pid
                        )
                    except FileNotFoundError, ProcessLookupError:
                        continue
                    if intended_child:
                        active_pid = pid
                        running.set()
                        await changed.wait()
                        renewal = await worker.renew(owner)
                        return renewal
                return await worker.renew(owner)

            async def revoke() -> None:
                await asyncio.wait_for(running.wait(), 3)
                if action == "cancel":
                    cancelled = await api.cancel(job.id)
                    assert cancelled and cancelled.state == State.CANCELLED
                else:
                    await recover_attempt(Maintenance(recovery, storage), owner.dispatch)
                changed.set()

            with (
                open_fixture(Fixture.AV_MKV) as source,
                storage.output(owner.artifact_id) as target,
            ):
                async with asyncio.TaskGroup() as tasks:
                    execution = tasks.create_task(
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
                        )
                    )
                    tasks.create_task(revoke())
            assert renewal is False, f"{owner.dispatch}: checkpoint did not decline renewal"
            assert execution.result() is None and active_pid is not None
            assert not Path(f"/proc/{active_pid}").exists()
            obsolete = PreparedResult(
                Artifact(owner.artifact_id, 1, "0" * 64),
                lambda: pytest.fail("revoked attempt installed output"),
            )
            assert not await worker.publish(owner, obsolete)
            await worker.exited(owner)
            current = await api.get(job.id)
            assert current and current.artifact is None

    asyncio.run(run())
