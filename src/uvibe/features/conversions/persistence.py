"""PostgreSQL transactions for conversion jobs and their authorized attempts."""

import logging
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from psycopg import AsyncConnection
from psycopg.rows import DictRow, dict_row
from psycopg_pool import AsyncConnectionPool

from uvibe.features.artifacts.application import (
    MAX_ARTIFACT_BYTES,
    Artifact,
    StorageSpace,
)
from uvibe.features.conversions.application import (
    CapacityExceeded,
    Download,
    IdempotencyConflict,
    OpenArtifact,
    PreparedResult,
    ProcessingFailed,
    ResultExpired,
    ResultPending,
)
from uvibe.features.conversions.domain import (
    Attempt,
    Dispatch,
    Failure,
    Fixture,
    Job,
    MediaRequest,
    Operation,
    SealedMediaRequest,
    State,
    Workload,
    YouTubeMediaRequest,
)
from uvibe.features.media_sources import SealedInput
from uvibe.infrastructure.database.connections import translate_database_error
from uvibe.infrastructure.queue import Queue

# Admission decisions are serialized across all producers of reservations.
ADMISSION_LOCK = 8391045576241001
logger = logging.getLogger(__name__)


def as_dispatch(row: DictRow) -> Dispatch:
    return Dispatch(row["job_id"], row["generation"], row["dispatch_id"])


def as_workload(row: DictRow) -> Workload:
    if row["repetitions"] is not None:
        return int(row["repetitions"])
    if row["acquisition_id"] is not None:
        return SealedMediaRequest(Operation(row["operation"]), row["acquisition_id"])
    if row["youtube_video_id"] is not None:
        return YouTubeMediaRequest(row["youtube_video_id"])
    return MediaRequest(Operation(row["operation"]), Fixture(row["fixture"]))


def as_job(row: DictRow) -> Job:
    artifact = None
    if row.get("artifact_id") is not None:
        artifact = Artifact(row["artifact_id"], row["size"], row["sha256"])
    failure = Failure(row["failure"]) if row["failure"] else None
    return Job(
        row["id"],
        State(row["state"]),
        row["created_at"],
        row["updated_at"],
        failure,
        artifact,
        row.get("result_available", False),
    )


async def one(conn: AsyncConnection[Any], query: str, *params: object) -> DictRow | None:
    async with conn.cursor(row_factory=dict_row) as cursor:
        await cursor.execute(query, params)
        return await cursor.fetchone()


async def lock_job(conn: AsyncConnection[Any], job_id: UUID) -> DictRow | None:
    if await one(conn, "SELECT id FROM uvibe.jobs WHERE id = %s FOR UPDATE", job_id) is None:
        return None
    return await one(
        conn,
        """
        SELECT j.*, a.job_id, a.dispatch_id, a.artifact_id AS reserved_artifact, a.token,
               a.outcome
        FROM uvibe.jobs j JOIN uvibe.attempts a ON (a.job_id, a.generation) = (j.id, j.generation)
        WHERE j.id = %s
        """,
        job_id,
    )


async def lock_seal_for_publication(
    conn: AsyncConnection[Any], seal: SealedInput
) -> tuple[datetime, Failure]:
    # Sealing also locks the job before the acquisition. Revocation holds the
    # acquisition row, so either the revocation or this publication wins.
    await conn.execute(
        "SELECT id FROM uvibe.acquisitions WHERE id = %s FOR UPDATE", (seal.acquisition_id,)
    )
    row = await one(
        conn,
        """
        SELECT revoked_at, valid_from, valid_until, expires_at, clock_timestamp() AS checked_at,
               (state = 'sealed' AND deletion_started_at IS NULL AND integrity_failed_at IS NULL
                AND principal_id = %s AND provider_id = %s AND source_id = %s
                AND final_origin IS NOT DISTINCT FROM %s AND object_id = %s
                AND received_bytes = %s AND sha256 = %s AND finished_at = %s
                AND export_mechanism IS NOT DISTINCT FROM %s
                AND COALESCE(review_id, network_review_id) IS NOT DISTINCT FROM %s
               ) AS matches
        FROM uvibe.acquisitions WHERE id = %s
        """,
        seal.principal_id,
        seal.provider_id,
        seal.source_id,
        seal.final_origin,
        seal.object_id,
        seal.size,
        seal.sha256,
        seal.sealed_at,
        seal.export_mechanism,
        seal.review_id,
        seal.acquisition_id,
    )
    if row is None:
        raise ProcessingFailed(Failure.UNSUPPORTED)
    if row["revoked_at"] is not None:
        raise ProcessingFailed(Failure.AUTHORIZATION_REVOKED)
    checked_at = row["checked_at"]
    valid_until: datetime = row["valid_until"]
    if valid_until <= checked_at:
        raise ProcessingFailed(Failure.AUTHORIZATION_EXPIRED)
    if not row["matches"] or row["valid_from"] > checked_at or row["expires_at"] <= checked_at:
        raise ProcessingFailed(Failure.UNSUPPORTED)

    expires_at: datetime = row["expires_at"]
    if valid_until <= expires_at:
        return valid_until, Failure.AUTHORIZATION_EXPIRED
    return expires_at, Failure.UNSUPPORTED


def owns(row: DictRow | None, attempt: Attempt) -> bool:
    return (
        row is not None
        and row["state"] == State.RUNNING
        and row["outcome"] is None
        and as_dispatch(row) == attempt.dispatch
        and row["token"] == attempt.token
        and row["reserved_artifact"] == attempt.artifact_id
    )


async def close_attempt(
    conn: AsyncConnection[Any],
    dispatch: Dispatch,
    outcome: str,
    retention_seconds: int,
    failure: Failure | None = None,
) -> None:
    await conn.execute(
        """UPDATE uvibe.attempts SET outcome = %s, failure = COALESCE(%s, failure),
            reconcile_at = clock_timestamp(),
            cleanup_at = CASE WHEN reserved
                 THEN clock_timestamp() + make_interval(secs => %s) END
            WHERE (job_id, generation, dispatch_id) = (%s, %s, %s)""",
        (
            outcome,
            failure.value if failure else None,
            retention_seconds,
            dispatch.job_id,
            dispatch.generation,
            dispatch.queue_id,
        ),
    )


async def advance_job(
    conn: AsyncConnection[Any],
    job_id: UUID,
    state: State,
    *,
    failure: Failure | None = None,
    artifact_id: UUID | None = None,
    recheck_seconds: int | None = None,
) -> None:
    await conn.execute(
        """UPDATE uvibe.jobs SET state = %s, failure = %s, artifact_id = %s,
             updated_at = clock_timestamp(),
             next_check_at = clock_timestamp() + make_interval(secs => %s::double precision)
           WHERE id = %s""",
        (state.value, failure.value if failure else None, artifact_id, recheck_seconds, job_id),
    )


@dataclass
class PostgresJobs:
    pool: AsyncConnectionPool
    queue: Queue
    max_attempts: int
    max_reserved: int
    lease_seconds: int
    retention_seconds: int
    artifact_availability_seconds: int
    max_reserved_bytes: int
    storage_headroom_bytes: int
    storage_space: Callable[[], StorageSpace]
    max_artifact_bytes: int = MAX_ARTIFACT_BYTES

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncConnection[Any]]:
        async with translate_database_error(), self.pool.connection() as conn, conn.transaction():
            yield conn

    async def lock_admission(self, conn: AsyncConnection[Any]) -> None:
        await conn.execute("SELECT pg_advisory_xact_lock(%s)", (ADMISSION_LOCK,))

    async def has_capacity(self, conn: AsyncConnection[Any]) -> bool:
        # The caller holds the admission lock until the new reservation is committed.
        row = await one(
            conn,
            """
            SELECT count(*) AS used,
                   count(*) FILTER (WHERE outcome IS DISTINCT FROM 'succeeded'
                                     OR cleanup_at IS NOT NULL) AS working,
                   (SELECT consistent FROM uvibe.storage_accounting) AS consistent
            FROM uvibe.attempts WHERE reserved
            """,
        )
        if row is None:
            return False
        used, working = row["used"], row["working"]
        attempt_bytes = 2 * self.max_artifact_bytes
        reserved_bytes = working * attempt_bytes + (used - working) * self.max_artifact_bytes
        available_bytes = None
        if not row["consistent"]:
            outcome = "accounting_inconsistent"
        elif used >= self.max_reserved or reserved_bytes + attempt_bytes > self.max_reserved_bytes:
            outcome = "logical_capacity"
        else:
            try:
                space = self.storage_space()
                available_bytes = space.available_bytes
                needed = self.storage_headroom_bytes + (working + 1) * attempt_bytes
                outcome = (
                    "admitted"
                    if space.can_allocate(needed, 16 + (working + 1) * 4)
                    else "filesystem_capacity"
                )
            except OSError:
                outcome = "filesystem_unavailable"
        logger.log(
            logging.INFO if outcome == "admitted" else logging.WARNING,
            "storage_admission",
            extra={
                "outcome": outcome,
                "reserved_attempts": used,
                "reserved_bytes": reserved_bytes,
                "requested_bytes": attempt_bytes,
                "available_bytes": available_bytes,
            },
        )
        return outcome == "admitted"

    async def dispatch(self, conn: AsyncConnection[Any], job_id: UUID, generation: int) -> None:
        queue_id = await self.queue.defer(conn, job_id, generation)
        await conn.execute(
            """INSERT INTO uvibe.attempts (job_id, generation, dispatch_id, artifact_id)
               VALUES (%s, %s, %s, %s)""",
            (job_id, generation, queue_id, uuid4()),
        )

    async def submit(self, key: str, workload: Workload) -> Job:
        async with self.transaction() as conn:
            await self.lock_admission(conn)
            existing = await self.fetch_job(conn, key=key)
            return await self._submit(conn, key, workload, existing)

    async def submit_resolved(
        self,
        key: str,
        resolve: Callable[[AsyncConnection[Any], Workload | None], Awaitable[SealedMediaRequest]],
    ) -> Job:
        async with self.transaction() as conn:
            await self.lock_admission(conn)
            existing = await self.fetch_job(conn, key=key)
            workload = await resolve(conn, as_workload(existing) if existing is not None else None)
            return await self._submit(conn, key, workload, existing)

    async def _submit(
        self, conn: AsyncConnection[Any], key: str, workload: Workload, existing: DictRow | None
    ) -> Job:
        if existing is not None:
            if as_workload(existing) != workload:
                raise IdempotencyConflict
            return as_job(existing)
        if isinstance(workload, SealedMediaRequest) and await one(
            conn, "SELECT id FROM uvibe.jobs WHERE acquisition_id = %s", workload.acquisition_id
        ):
            raise IdempotencyConflict
        if not await self.has_capacity(conn):
            raise CapacityExceeded
        job_id = uuid4()
        row = await one(
            conn,
            """INSERT INTO uvibe.jobs
                (id, idempotency_key, repetitions, operation, fixture, acquisition_id,
                 youtube_video_id,
                 state, generation,
                 attempt_limit, next_check_at)
               VALUES (%s, %s, %s, %s, %s, %s, %s, 'queued', 1, %s, clock_timestamp())
               RETURNING *""",
            job_id,
            key,
            workload if isinstance(workload, int) else None,
            None if isinstance(workload, int) else workload.operation.value,
            workload.fixture.value if isinstance(workload, MediaRequest) else None,
            workload.acquisition_id if isinstance(workload, SealedMediaRequest) else None,
            workload.video_id if isinstance(workload, YouTubeMediaRequest) else None,
            self.max_attempts,
        )
        if row is None:
            raise RuntimeError("conversion row missing")
        await self.dispatch(conn, job_id, 1)
        return as_job(row)

    async def fetch_job(
        self, conn: AsyncConnection[Any], *, job_id: UUID | None = None, key: str | None = None
    ) -> DictRow | None:
        return await one(
            conn,
            """SELECT j.*, a.size, a.sha256, a.expires_at, CASE WHEN a.id IS NULL THEN false
                      ELSE a.deletion_started_at IS NULL AND
                           (a.expires_at IS NULL OR a.expires_at > clock_timestamp())
                   END AS result_available FROM uvibe.jobs j
               LEFT JOIN uvibe.artifacts a ON j.artifact_id = a.id
               WHERE j.id = %s OR j.idempotency_key = %s""",
            job_id,
            key,
        )

    async def get(self, job_id: UUID) -> Job | None:
        async with self.transaction() as conn:
            row = await self.fetch_job(conn, job_id=job_id)
            return as_job(row) if row is not None else None

    async def open_result(self, job_id: UUID, opener: OpenArtifact) -> Download | None:
        download = None
        try:
            async with self.transaction() as conn:
                visible = await self.fetch_job(conn, job_id=job_id)
                if visible is None:
                    return None
                # A publisher may still hold the job lock. Pending results need no read authority.
                if visible["artifact_id"] is None:
                    raise ResultPending
                if not visible["result_available"]:
                    raise ResultExpired
                await conn.execute("SELECT id FROM uvibe.jobs WHERE id = %s FOR SHARE", (job_id,))
                row = await self.fetch_job(conn, job_id=job_id)
                if row is None:
                    raise RuntimeError("locked conversion row missing")
                job = as_job(row)
                if job.artifact is None:
                    raise RuntimeError("committed result reference missing")
                if not job.result_available:
                    raise ResultExpired
                workload = as_workload(row)
                download = Download(
                    job.artifact,
                    opener(job.artifact),
                    None if isinstance(workload, int) else workload.operation,
                    expires_at=row["expires_at"],
                )
        except BaseException:
            if download is not None:
                download.stream.close()
            raise
        return download

    async def cancel(self, job_id: UUID) -> Job | None:
        async with self.transaction() as conn:
            row = await lock_job(conn, job_id)
            if row is None:
                return None
            if row["next_check_at"] is not None:
                await close_attempt(conn, as_dispatch(row), State.CANCELLED, self.retention_seconds)
                await advance_job(conn, job_id, State.CANCELLED)
            current = await self.fetch_job(conn, job_id=job_id)
            if current is None:
                raise RuntimeError("conversion row missing")
            return as_job(current)

    async def claim(self, dispatch: Dispatch, boundary: UUID) -> Attempt | None:
        async with self.transaction() as conn:
            row = await lock_job(conn, dispatch.job_id)
            if (
                row is None
                or row["state"] != State.QUEUED
                or row["token"] is not None
                or as_dispatch(row) != dispatch
                or row["outcome"] is not None
            ):
                return None
            token = uuid4()
            await conn.execute(
                """UPDATE uvibe.attempts SET token = %s, boundary_id = %s,
                          claimed_at = clock_timestamp()
                   WHERE (job_id, generation, dispatch_id) = (%s, %s, %s)""",
                (token, boundary, dispatch.job_id, dispatch.generation, dispatch.queue_id),
            )
            await advance_job(
                conn, dispatch.job_id, State.RUNNING, recheck_seconds=self.lease_seconds
            )
            return Attempt(dispatch, token, row["reserved_artifact"], as_workload(row))

    async def renew(self, attempt: Attempt) -> bool:
        async with self.transaction() as conn:
            row = await lock_job(conn, attempt.dispatch.job_id)
            if not owns(row, attempt):
                return False
            await conn.execute(
                """UPDATE uvibe.jobs SET next_check_at = clock_timestamp()
                        + make_interval(secs => %s) WHERE id = %s""",
                (self.lease_seconds, attempt.dispatch.job_id),
            )
            return True

    async def fail(self, attempt: Attempt, failure: Failure, *, retryable: bool) -> bool:
        async with self.transaction() as conn:
            row = await lock_job(conn, attempt.dispatch.job_id)
            if row is None or not owns(row, attempt):
                return False
            retry = retryable and row["generation"] < row["attempt_limit"]
            state = State.RETRYABLE if retry else State.FAILED
            await close_attempt(conn, attempt.dispatch, state, self.retention_seconds, failure)
            await advance_job(
                conn,
                attempt.dispatch.job_id,
                state,
                failure=failure,
                recheck_seconds=min(2**attempt.dispatch.generation, 30) if retry else None,
            )
            return True

    async def publish(self, attempt: Attempt, result: PreparedResult) -> bool:
        async with self.transaction() as conn:
            row = await lock_job(conn, attempt.dispatch.job_id)
            if row is None or not owns(row, attempt):
                return False
            if result.metadata.id != attempt.artifact_id:
                raise ValueError("artifact identity differs from reserved identity")
            deadline = None
            expiry_failure = Failure.UNSUPPORTED
            if row["acquisition_id"] is not None:
                seal = result.sealed_input
                if seal is None or seal.acquisition_id != row["acquisition_id"]:
                    raise ProcessingFailed(Failure.UNSUPPORTED)
                deadline, expiry_failure = await lock_seal_for_publication(conn, seal)

            result.install()
            inserted = await conn.execute(
                """INSERT INTO uvibe.artifacts
                       (id, job_id, generation, size, sha256,
                        published_at, expires_at, delete_check_at)
                   SELECT %s, %s, %s, %s, %s, published_at, expires_at, expires_at
                   FROM (
                       SELECT published_at, published_at + make_interval(secs => %s) AS expires_at
                       FROM (SELECT clock_timestamp() AS published_at) AS publication
                   ) AS retention
                   WHERE published_at < COALESCE(%s, 'infinity'::timestamptz)""",
                (
                    result.metadata.id,
                    attempt.dispatch.job_id,
                    attempt.dispatch.generation,
                    result.metadata.size,
                    result.metadata.sha256,
                    self.artifact_availability_seconds,
                    deadline,
                ),
            )
            if inserted.rowcount != 1:
                raise ProcessingFailed(expiry_failure)
            await close_attempt(conn, attempt.dispatch, State.SUCCEEDED, self.retention_seconds)
            await advance_job(
                conn, attempt.dispatch.job_id, State.SUCCEEDED, artifact_id=result.metadata.id
            )
            return True

    async def exited(self, attempt: Attempt) -> None:
        async with self.transaction() as conn:
            await conn.execute(
                """UPDATE uvibe.attempts SET exited_at = COALESCE(exited_at, clock_timestamp())
                   WHERE (job_id, generation, dispatch_id, token) = (%s, %s, %s, %s)""",
                (
                    attempt.dispatch.job_id,
                    attempt.dispatch.generation,
                    attempt.dispatch.queue_id,
                    attempt.token,
                ),
            )

    async def ready(self) -> bool:
        async with self.transaction() as conn:
            row = await one(
                conn,
                """
                SELECT has_function_privilege(
                    'uvibe_queue.procrastinate_defer_jobs_v2(uvibe_queue.procrastinate_job_to_defer_v2[])',
                    'EXECUTE')
                    AND has_schema_privilege('uvibe', 'USAGE')
                    AND has_schema_privilege('uvibe_queue', 'USAGE')
                    AND has_table_privilege('uvibe.jobs', 'SELECT')
                    AND has_table_privilege('uvibe.jobs', 'INSERT')
                    AND has_column_privilege('uvibe.jobs', 'operation', 'SELECT,INSERT')
                    AND has_column_privilege('uvibe.jobs', 'fixture', 'SELECT,INSERT')
                    AND has_column_privilege('uvibe.jobs', 'acquisition_id', 'SELECT,INSERT')
                    AND has_column_privilege('uvibe.jobs', 'youtube_video_id', 'SELECT,INSERT')
                    AND has_table_privilege('uvibe.attempts', 'INSERT')
                    AND has_table_privilege('uvibe.artifacts', 'SELECT')
                    AND has_table_privilege('uvibe.storage_accounting', 'SELECT')
                    AND has_table_privilege('uvibe_queue.procrastinate_jobs', 'INSERT')
                    AND has_table_privilege('uvibe_queue.procrastinate_events', 'INSERT')
                    AND has_sequence_privilege('uvibe_queue.procrastinate_jobs_id_seq', 'USAGE')
                    AND has_sequence_privilege('uvibe_queue.procrastinate_events_id_seq', 'USAGE')
                    AS can_defer
            """,
            )
            return bool(row and row["can_defer"])
