"""Bounded recovery and reconciliation of durable conversion attempts."""

import logging
from collections.abc import Callable
from dataclasses import dataclass
from time import monotonic
from typing import Any
from uuid import UUID

from psycopg import AsyncConnection

from uvibe.features.conversions.domain import Failure, State, recovery_reason
from uvibe.features.conversions.persistence import (
    PostgresJobs,
    advance_job,
    as_dispatch,
    close_attempt,
    lock_job,
    one,
)
from uvibe.infrastructure.queue import DispatchConflict

logger = logging.getLogger(__name__)
Cleanup = Callable[[UUID, bool], None]
BATCH_SIZE = 16


@dataclass
class Maintenance:
    store: PostgresJobs
    cleanup: Cleanup

    async def recover_one(self) -> bool:
        async with self.store.transaction() as conn:
            candidate = await one(
                conn,
                """
                SELECT id FROM uvibe.jobs WHERE next_check_at <= statement_timestamp()
                ORDER BY next_check_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
            """,
            )
            if candidate is None:
                return False
            row = await lock_job(conn, candidate["id"])
            if row is None:
                raise RuntimeError("conversion row missing")
            current = as_dispatch(row)
            queue = await self.store.queue.observe(conn, current.queue_id)
            failure = recovery_reason(
                State(row["state"]),
                Failure(row["failure"]) if row["failure"] else None,
                queue.phase,
                queue.stalled,
            )
            fields = {"job_id": current.job_id, "generation": current.generation}
            if failure is None:
                await conn.execute(
                    """UPDATE uvibe.jobs SET next_check_at =
                           clock_timestamp() + interval '5 seconds' WHERE id = %s""",
                    (current.job_id,),
                )
                return True

            budget_available = current.generation < row["attempt_limit"]
            if budget_available and await self.store.has_capacity(conn):
                generation = current.generation + 1
                try:
                    async with conn.transaction():
                        await self.store.dispatch(conn, current.job_id, generation)
                except DispatchConflict:
                    # A collision is operator-visible drift. Keep this attempt authoritative
                    # and let other candidates advance while the incident is resolved.
                    await conn.execute(
                        """UPDATE uvibe.jobs SET next_check_at =
                               clock_timestamp() + interval '30 seconds' WHERE id = %s""",
                        (current.job_id,),
                    )
                    logger.error("replacement_dispatch_conflict", extra=fields)
                    return True
                await close_attempt(
                    conn, current, "superseded", self.store.retention_seconds, failure
                )
                await conn.execute(
                    "UPDATE uvibe.jobs SET generation = %s WHERE id = %s",
                    (generation, current.job_id),
                )
                await advance_job(conn, current.job_id, State.QUEUED, recheck_seconds=5)
                event = "replacement_committed"
            else:
                await close_attempt(conn, current, "failed", self.store.retention_seconds, failure)
                await advance_job(conn, current.job_id, State.FAILED, failure=failure)
                event = (
                    "recovery_capacity_exhausted"
                    if budget_available
                    else "recovery_budget_exhausted"
                )

        logger.warning(event, extra={**fields, "outcome": failure})
        return True

    async def reconcile_queue_one(self) -> bool:
        async with self.store.transaction() as conn:
            row = await one(
                conn,
                """
                SELECT a.job_id, a.generation, a.dispatch_id, a.outcome
                FROM uvibe.attempts a JOIN uvibe.jobs j ON j.id = a.job_id
                WHERE a.reconcile_at <= statement_timestamp()
                ORDER BY a.reconcile_at, a.dispatch_id LIMIT 1 FOR UPDATE OF j SKIP LOCKED
            """,
            )
            if row is None:
                return False
            current = await lock_job(conn, row["job_id"])
            if current is None:
                raise RuntimeError("conversion row missing")
            dispatch = as_dispatch(row)
            if dispatch == as_dispatch(current) and current["state"] in {
                State.QUEUED,
                State.RUNNING,
            }:
                logger.error(
                    "current_dispatch_reconciliation_refused", extra={"job_id": dispatch.job_id}
                )
                await self.schedule_queue(conn, dispatch.queue_id, 60)
                return True

            snapshot = await self.store.queue.observe(conn, dispatch.queue_id)
            event = "queue_reconciled"
            delay = None
            if snapshot.phase == "missing":
                event, delay = "queue_dispatch_missing", 60
            elif snapshot.phase == "pending":
                if not await self.store.queue.cancel_pending(conn, dispatch.queue_id):
                    delay = 5
            elif snapshot.phase == "executing":
                delay = 5
                if snapshot.stalled:
                    # The public method commits separately. Authority was revoked in
                    # an earlier transaction, so an interruption is safe to replay.
                    settled = await self.store.queue.settle_abandoned(
                        dispatch.queue_id, published=row["outcome"] == "succeeded"
                    )
                    if settled:
                        delay = None
                    else:
                        event = "queue_close_recheck"

            await self.schedule_queue(conn, dispatch.queue_id, delay)

        if delay != 5 or event != "queue_reconciled":
            logger.log(
                logging.INFO if delay is None else logging.WARNING,
                event,
                extra={"job_id": dispatch.job_id, "generation": dispatch.generation},
            )
        return True

    async def schedule_queue(
        self, conn: AsyncConnection[Any], queue_id: int, delay: int | None
    ) -> None:
        await conn.execute(
            """UPDATE uvibe.attempts SET reconcile_at =
               clock_timestamp() + make_interval(secs => %s::double precision)
               WHERE dispatch_id = %s""",
            (delay, queue_id),
        )

    async def reconcile_artifact_one(self) -> bool:
        async with self.store.transaction() as conn:
            row = await one(
                conn,
                """
                SELECT a.dispatch_id, a.artifact_id, a.job_id, a.generation, a.token,
                       a.exited_at, j.artifact_id = a.artifact_id AS visible
                FROM uvibe.attempts a JOIN uvibe.jobs j ON j.id = a.job_id
                WHERE a.cleanup_at <= statement_timestamp() AND a.outcome IS NOT NULL
                  AND ((a.generation <> j.generation) OR j.state NOT IN ('queued', 'running'))
                ORDER BY a.cleanup_at, a.dispatch_id LIMIT 1 FOR UPDATE OF j SKIP LOCKED
            """,
            )
            if row is None:
                return False
            # Re-read under lock. The exit receipt is monotonic and cleanup is idempotent.
            current = await lock_job(conn, row["job_id"])
            if current is None:
                raise RuntimeError("conversion row missing")
            if current["generation"] == row["generation"] and current["state"] in {
                State.QUEUED,
                State.RUNNING,
            }:
                return True
            delay = None
            event = "artifact_reconciled"
            visible = current["artifact_id"] == row["artifact_id"]
            if row["token"] is not None and row["exited_at"] is None:
                event, delay = "execution_exit_unconfirmed", 60
            else:
                try:
                    self.cleanup(row["artifact_id"], visible)
                except OSError:
                    event, delay = "artifact_cleanup_failed", 60
            await conn.execute(
                """UPDATE uvibe.attempts SET
                    cleanup_at = clock_timestamp() + make_interval(secs => %s::double precision),
                    reserved = %s WHERE dispatch_id = %s""",
                (delay, visible or delay is not None, row["dispatch_id"]),
            )
        logger.log(
            logging.INFO if delay is None else logging.WARNING,
            event,
            extra={"job_id": row["job_id"], "generation": row["generation"]},
        )
        return True

    async def pass_once(self) -> None:
        for operation in (self.recover_one, self.reconcile_queue_one, self.reconcile_artifact_one):
            deadline = monotonic() + 4
            for _ in range(BATCH_SIZE):
                if monotonic() >= deadline or not await operation():
                    break

    async def record_boundary_exit(self, boundary: UUID) -> int:
        async with self.store.transaction() as conn:
            result = await conn.execute(
                """UPDATE uvibe.attempts SET exited_at = clock_timestamp()
                   WHERE boundary_id = %s AND exited_at IS NULL""",
                (boundary,),
            )
            return result.rowcount
