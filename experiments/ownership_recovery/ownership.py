"""Experimental business fences using the release's public Procrastinate API."""

# These are executable integration assertions.
# ruff: noqa: S101

import os
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Literal
from uuid import UUID, uuid4

import procrastinate
import psycopg
from probe import STALE, app, connect, dsn
from procrastinate import exceptions, jobs
from psycopg.rows import class_row

TERMINAL = {"succeeded", "failed", "cancelled"}
QUEUE_TERMINAL = TERMINAL | {"aborted"}
Mutation = Literal["progress", "retryable", "failed", "cancelled", "succeeded"]
Barrier = Callable[[], Awaitable[None]]
EnqueueBarrier = Callable[["Dispatch"], Awaitable[None]]


@dataclass(frozen=True)
class Dispatch:
    job: str
    generation: int
    queue_id: int


@dataclass(frozen=True)
class Job:
    generation: int
    budget: int
    state: str
    progress: int
    result: str | None


@dataclass(frozen=True)
class Attempt:
    generation: int
    queue_id: int
    owner: UUID | None
    worker_id: int | None
    state: str


async def transaction() -> psycopg.AsyncConnection:
    return await psycopg.AsyncConnection.connect(dsn(application=f"recovery-{os.getpid()}"))


async def install() -> None:
    async with await connect("owner", autocommit=False) as conn:
        await conn.execute("""CREATE TABLE lab_business.ownership_job (
            job text PRIMARY KEY,
            generation integer NOT NULL CHECK (generation BETWEEN 1 AND budget),
            budget integer NOT NULL,
            state text NOT NULL CHECK (state IN
                ('queued','running','retryable','succeeded','failed','cancelled')),
            progress integer NOT NULL DEFAULT 0,
            result text,
            CHECK ((state = 'succeeded') = (result IS NOT NULL))
        )""")
        await conn.execute("""CREATE TABLE lab_business.ownership_attempt (
            job text NOT NULL REFERENCES lab_business.ownership_job,
            generation integer NOT NULL,
            queue_id bigint NOT NULL UNIQUE,
            owner uuid,
            worker_id bigint,
            state text NOT NULL CHECK (state IN
                ('queued','running','retryable','succeeded','failed','cancelled','superseded')),
            PRIMARY KEY (job, generation)
        )""")
        await conn.execute("""ALTER TABLE lab_business.ownership_job
            ADD FOREIGN KEY (job, generation) REFERENCES lab_business.ownership_attempt
            DEFERRABLE INITIALLY DEFERRED""")
        await conn.execute("""GRANT SELECT, INSERT, UPDATE ON
            lab_business.ownership_job, lab_business.ownership_attempt TO lab_runtime""")


async def job_state(conn: psycopg.AsyncConnection, job: str, *, lock: bool = False) -> Job:
    async with conn.cursor(row_factory=class_row(Job)) as cursor:
        statement = """SELECT generation, budget, state, progress, result
            FROM lab_business.ownership_job WHERE job=%s"""
        await cursor.execute(statement + (" FOR UPDATE" if lock else ""), (job,))
        current = await cursor.fetchone()
        assert current is not None
        return current


async def attempts(conn: psycopg.AsyncConnection, job: str) -> list[Attempt]:
    async with conn.cursor(row_factory=class_row(Attempt)) as cursor:
        await cursor.execute(
            """SELECT generation, queue_id, owner, worker_id, state
               FROM lab_business.ownership_attempt WHERE job=%s ORDER BY generation""",
            (job,),
        )
        return await cursor.fetchall()


def lock_key(job: str, generation: int) -> str:
    return f"recovery:{job}:{generation}"


async def enqueue(
    conn: psycopg.AsyncConnection,
    task: procrastinate.Task,
    job: str,
    generation: int,
    mode: str,
) -> Dispatch:
    key = lock_key(job, generation)
    queue_id = await task.configure(
        connection=conn,
        queue=job,
        lock=key,
        queueing_lock=key,
    ).defer_async(job=job, generation=generation, mode=mode)
    await conn.execute(
        """INSERT INTO lab_business.ownership_attempt(job,generation,queue_id,state)
           VALUES (%s,%s,%s,'queued')""",
        (job, generation, queue_id),
    )
    return Dispatch(job, generation, queue_id)


async def create(task: procrastinate.Task, job: str, mode: str, budget: int = 3) -> Dispatch:
    async with await transaction() as conn:
        await conn.execute(
            """INSERT INTO lab_business.ownership_job(job,generation,budget,state)
               VALUES (%s,1,%s,'queued')""",
            (job, budget),
        )
        return await enqueue(conn, task, job, 1, mode)


async def claim(ref: Dispatch, worker_id: int | None) -> UUID | None:
    async with await transaction() as conn:
        current = await job_state(conn, ref.job, lock=True)
        if current.generation != ref.generation or current.state != "queued":
            return None
        owner = uuid4()
        updated = await conn.execute(
            """UPDATE lab_business.ownership_attempt
               SET owner=%s, worker_id=%s, state='running'
               WHERE job=%s AND generation=%s AND queue_id=%s
                 AND owner IS NULL AND state='queued'""",
            (owner, worker_id, ref.job, ref.generation, ref.queue_id),
        )
        if updated.rowcount != 1:
            return None
        await conn.execute(
            "UPDATE lab_business.ownership_job SET state='running' WHERE job=%s", (ref.job,)
        )
        return owner


async def owns(conn: psycopg.AsyncConnection, ref: Dispatch, owner: UUID) -> bool:
    cursor = await conn.execute(
        """SELECT 1 FROM lab_business.ownership_job AS j
           JOIN lab_business.ownership_attempt AS a USING (job, generation)
           WHERE j.job=%s AND j.generation=%s AND j.state='running'
             AND a.queue_id=%s AND a.owner=%s AND a.state='running'""",
        (ref.job, ref.generation, ref.queue_id, owner),
    )
    return await cursor.fetchone() is not None


async def mutate(
    ref: Dispatch,
    owner: UUID,
    action: Mutation,
    payload: str = "",
    *,
    before_commit: Barrier | None = None,
) -> bool:
    async with await transaction() as conn:
        await job_state(conn, ref.job, lock=True)
        if not await owns(conn, ref, owner):
            return False
        updated = await conn.execute(
            """UPDATE lab_business.ownership_job AS j
               SET state=CASE WHEN %s='progress' THEN j.state ELSE %s END,
                   progress=CASE WHEN %s='progress' THEN j.progress+1 ELSE j.progress END,
                   result=CASE WHEN %s='succeeded' THEN %s ELSE NULL END
               WHERE j.job=%s""",
            (action, action, action, action, payload, ref.job),
        )
        assert updated.rowcount == 1
        if action != "progress":
            await set_attempt_state(conn, ref, action)
        if before_commit:
            await before_commit()
        return True


async def set_attempt_state(conn: psycopg.AsyncConnection, ref: Dispatch, state: str) -> None:
    updated = await conn.execute(
        "UPDATE lab_business.ownership_attempt SET state=%s WHERE job=%s AND generation=%s",
        (state, ref.job, ref.generation),
    )
    assert updated.rowcount == 1


async def find_stalled(ref: Dispatch) -> jobs.Job | None:
    hits = await app.job_manager.get_stalled_jobs(queue=ref.job, seconds_since_heartbeat=STALE)
    return next((item for item in hits if item.id == ref.queue_id), None)


async def stalled(ref: Dispatch) -> bool:
    return await find_stalled(ref) is not None


async def recover(
    task: procrastinate.Task,
    observed: Dispatch,
    mode: str = "finish",
    *,
    after_enqueue: EnqueueBarrier | None = None,
) -> tuple[str, Dispatch | None]:
    async with await transaction() as conn:
        current = await job_state(conn, observed.job, lock=True)
        if current.state in TERMINAL:
            return "terminal", None
        if current.generation != observed.generation:
            return "superseded", None
        old = (await attempts(conn, observed.job))[-1]
        if old.queue_id != observed.queue_id:
            return "mismatched_dispatch", None
        if current.state != "retryable" and not await stalled(observed):
            return "ineligible", None
        if current.generation == current.budget:
            await set_attempt_state(conn, observed, "failed")
            await conn.execute(
                "UPDATE lab_business.ownership_job SET state='failed' WHERE job=%s", (observed.job,)
            )
            return "exhausted", None
        await set_attempt_state(conn, observed, "superseded")
        replacement = await enqueue(conn, task, observed.job, current.generation + 1, mode)
        await conn.execute(
            """UPDATE lab_business.ownership_job SET generation=%s, state='queued', progress=0
               WHERE job=%s""",
            (replacement.generation, observed.job),
        )
        if after_enqueue:
            await after_enqueue(replacement)
        return "replaced", replacement


async def cancel(job: str, *, before_commit: Barrier | None = None) -> bool:
    async with await transaction() as conn:
        current = await job_state(conn, job, lock=True)
        if current.state in TERMINAL:
            return False
        active = (await attempts(conn, job))[-1]
        await set_attempt_state(
            conn, Dispatch(job, current.generation, active.queue_id), "cancelled"
        )
        await conn.execute(
            "UPDATE lab_business.ownership_job SET state='cancelled' WHERE job=%s", (job,)
        )
        if before_commit:
            await before_commit()
        return True


async def queue_status(queue_id: int, *, conn: psycopg.AsyncConnection | None = None) -> str | None:
    try:
        return (await app.job_manager.get_job_status_async(queue_id, connection=conn)).value
    except exceptions.NoResult:
        return None


async def reconcile(
    ref: Dispatch,
    *,
    after_close: Barrier | None = None,
) -> str:
    async with await transaction() as conn:
        current = await job_state(conn, ref.job, lock=True)
        related = next(
            (a for a in await attempts(conn, ref.job) if a.generation == ref.generation), None
        )
        if related is None or related.queue_id != ref.queue_id:
            return "unknown_dispatch"
        status = await queue_status(ref.queue_id, conn=conn)
        if status is None:
            return "missing_alert"
        if current.generation == ref.generation and current.state not in TERMINAL:
            if status in QUEUE_TERMINAL and current.state != "retryable":
                return "active_terminal_alert"
            return "current"
        if status in QUEUE_TERMINAL:
            return "settled"
        if status == "doing":
            abandoned = await find_stalled(ref)
            if abandoned is None:
                return "live_obsolete"
            try:
                # The queue change commits independently after authority has been revoked.
                await app.job_manager.finish_job(abandoned, jobs.Status.FAILED, delete_job=False)
            except exceptions.ConnectorException:
                if await queue_status(ref.queue_id, conn=conn) != "doing":
                    return "recheck"
                raise
            if after_close:
                await after_close()
            return "closed_stalled"
        changed = await app.job_manager.cancel_job_by_id_async(ref.queue_id, connection=conn)
        return "cancelled_pending" if changed else "recheck"
