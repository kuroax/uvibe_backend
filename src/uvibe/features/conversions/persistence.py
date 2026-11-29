"""PostgreSQL transactions for conversion jobs and their authorized attempts."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any
from uuid import UUID, uuid4

from psycopg import AsyncConnection
from psycopg.rows import DictRow, dict_row
from psycopg_pool import AsyncConnectionPool

from uvibe.features.artifacts.application import Artifact
from uvibe.features.conversions.application import (
    CapacityExceeded,
    IdempotencyConflict,
    PreparedResult,
)
from uvibe.features.conversions.domain import Attempt, Dispatch, Failure, Job, State
from uvibe.infrastructure.database.connections import translate_database_error
from uvibe.infrastructure.queue import Queue

# Admission decisions are serialized across all producers of reservations.
ADMISSION_LOCK = 8391045576241001


def as_dispatch(row: DictRow) -> Dispatch:
    return Dispatch(row["job_id"], row["generation"], row["dispatch_id"])


def as_job(row: DictRow) -> Job:
    artifact = None
    if row.get("artifact_id") is not None:
        artifact = Artifact(row["artifact_id"], row["size"], row["sha256"])
    failure = Failure(row["failure"]) if row["failure"] else None
    return Job(
        row["id"], State(row["state"]), row["created_at"], row["updated_at"], failure, artifact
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
            cleanup_at = clock_timestamp() + make_interval(secs => %s)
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

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[AsyncConnection[Any]]:
        async with translate_database_error(), self.pool.connection() as conn, conn.transaction():
            yield conn

    async def has_capacity(self, conn: AsyncConnection[Any]) -> bool:
        await conn.execute("SELECT pg_advisory_xact_lock(%s)", (ADMISSION_LOCK,))
        row = await one(conn, "SELECT count(*) AS used FROM uvibe.attempts WHERE reserved")
        return row is not None and row["used"] < self.max_reserved

    async def dispatch(self, conn: AsyncConnection[Any], job_id: UUID, generation: int) -> None:
        queue_id = await self.queue.defer(conn, job_id, generation)
        await conn.execute(
            """INSERT INTO uvibe.attempts (job_id, generation, dispatch_id, artifact_id)
               VALUES (%s, %s, %s, %s)""",
            (job_id, generation, queue_id, uuid4()),
        )

    async def submit(self, key: str, repetitions: int) -> Job:
        async with self.transaction() as conn:
            admissible = await self.has_capacity(conn)
            existing = await self.fetch_job(conn, key=key)
            if existing is not None:
                if existing["repetitions"] != repetitions:
                    raise IdempotencyConflict
                return as_job(existing)
            if not admissible:
                raise CapacityExceeded
            job_id = uuid4()
            row = await one(
                conn,
                """INSERT INTO uvibe.jobs
                    (id, idempotency_key, repetitions, state, generation,
                     attempt_limit, next_check_at)
                   VALUES (%s, %s, %s, 'queued', 1, %s, clock_timestamp()) RETURNING *""",
                job_id,
                key,
                repetitions,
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
            """SELECT j.*, a.size, a.sha256 FROM uvibe.jobs j
               LEFT JOIN uvibe.artifacts a ON j.artifact_id = a.id
               WHERE j.id = %s OR j.idempotency_key = %s""",
            job_id,
            key,
        )

    async def get(self, job_id: UUID) -> Job | None:
        async with self.transaction() as conn:
            row = await self.fetch_job(conn, job_id=job_id)
            return as_job(row) if row is not None else None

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
            return Attempt(dispatch, token, row["reserved_artifact"], row["repetitions"])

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
            if not owns(row, attempt):
                return False
            if result.metadata.id != attempt.artifact_id:
                raise ValueError("artifact identity differs from reserved identity")
            result.install()
            await conn.execute(
                """INSERT INTO uvibe.artifacts (id, job_id, generation, size, sha256)
                   VALUES (%s, %s, %s, %s, %s)""",
                (
                    result.metadata.id,
                    attempt.dispatch.job_id,
                    attempt.dispatch.generation,
                    result.metadata.size,
                    result.metadata.sha256,
                ),
            )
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
                    AND has_table_privilege('uvibe.attempts', 'INSERT')
                    AND has_table_privilege('uvibe.artifacts', 'SELECT')
                    AND has_table_privilege('uvibe_queue.procrastinate_jobs', 'INSERT')
                    AND has_table_privilege('uvibe_queue.procrastinate_events', 'INSERT')
                    AND has_sequence_privilege('uvibe_queue.procrastinate_jobs_id_seq', 'USAGE')
                    AND has_sequence_privilege('uvibe_queue.procrastinate_events_id_seq', 'USAGE')
                    AS can_defer
            """,
            )
            return bool(row and row["can_defer"])
