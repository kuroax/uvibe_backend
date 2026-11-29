"""Bounded recovery and reconciliation of durable conversion attempts."""

import logging
from dataclasses import dataclass
from time import monotonic
from typing import Any
from uuid import UUID

from psycopg import AsyncConnection

from uvibe.features.artifacts.application import (
    ATTEMPT_BYTES,
    MAX_ARTIFACT_BYTES,
    MAX_RESERVATIONS,
    Artifact,
    ArtifactInUse,
    InvalidArtifact,
    StorageMaintenance,
)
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
BATCH_SIZE = 16


@dataclass
class Maintenance:
    store: PostgresJobs
    storage: StorageMaintenance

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
            if budget_available:
                await self.store.lock_admission(conn)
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
                SELECT a.dispatch_id, a.job_id
                FROM uvibe.attempts a JOIN uvibe.jobs j ON j.id = a.job_id
                WHERE a.cleanup_at <= statement_timestamp() AND a.outcome IS NOT NULL
                  AND ((a.generation <> j.generation) OR j.state NOT IN ('queued', 'running'))
                ORDER BY a.cleanup_at, a.dispatch_id LIMIT 1 FOR UPDATE OF j SKIP LOCKED
            """,
            )
            if row is None:
                return False
            # The discovery snapshot can predate the job lock.
            row = await one(
                conn,
                """
                SELECT a.*, COALESCE(j.artifact_id = a.artifact_id, false) AS visible
                FROM uvibe.attempts a JOIN uvibe.jobs j ON j.id = a.job_id
                WHERE a.dispatch_id = %s AND a.reserved AND a.outcome IS NOT NULL
                  AND a.cleanup_at <= clock_timestamp()
                  AND (a.generation <> j.generation OR j.state NOT IN ('queued', 'running'))
                """,
                row["dispatch_id"],
            )
            if row is None:
                return True
            delay = None
            event = "artifact_reconciled"
            visible = row["visible"]
            storage_errno = None
            if row["token"] is not None and row["exited_at"] is None:
                event, delay = "execution_exit_unconfirmed", 60
            else:
                try:
                    self.storage.cleanup(row["artifact_id"], visible)
                except (OSError, InvalidArtifact, ArtifactInUse) as exc:
                    event, delay = "artifact_cleanup_failed", 60
                    storage_errno = exc.errno if isinstance(exc, OSError) else None
            await conn.execute(
                """UPDATE uvibe.attempts SET
                    cleanup_at = clock_timestamp() + make_interval(secs => %s::double precision),
                    reserved = %s WHERE dispatch_id = %s""",
                (delay, visible or delay is not None, row["dispatch_id"]),
            )
        logger.log(
            logging.INFO if delay is None else logging.WARNING,
            event,
            extra={
                "job_id": row["job_id"],
                "generation": row["generation"],
                "artifact_id": row["artifact_id"],
                "released_bytes": (MAX_ARTIFACT_BYTES if visible else ATTEMPT_BYTES)
                if delay is None
                else 0,
                "storage_errno": storage_errno,
            },
        )
        return True

    async def delete_artifact_one(self) -> bool:
        async with self.store.transaction() as conn:
            candidate = await one(
                conn,
                """
                SELECT a.id FROM uvibe.artifacts a JOIN uvibe.jobs j ON j.id = a.job_id
                WHERE a.delete_check_at <= statement_timestamp()
                ORDER BY a.delete_check_at, a.id LIMIT 1 FOR UPDATE OF j SKIP LOCKED
                """,
            )
            if candidate is None:
                return False
            row = await one(
                conn,
                """
                SELECT a.*, t.dispatch_id, t.reserved, t.exited_at, t.cleanup_at,
                       t.outcome, (j.artifact_id = a.id AND j.state = 'succeeded'
                                   AND j.generation = a.generation) AS referenced
                FROM uvibe.artifacts a JOIN uvibe.jobs j ON j.id = a.job_id
                JOIN uvibe.attempts t
                  ON (t.job_id, t.generation, t.artifact_id) = (a.job_id, a.generation, a.id)
                WHERE a.id = %s AND a.delete_check_at <= clock_timestamp()
                """,
                candidate["id"],
            )
            if row is None:
                return True
            delay = None
            event = "artifact_deletion_completed"
            released = 0
            storage_errno = None
            if not row["referenced"] or not row["reserved"] or row["outcome"] != "succeeded":
                event, delay = "artifact_deletion_inconsistent", 60
                await conn.execute("UPDATE uvibe.storage_accounting SET consistent = false")
            elif row["cleanup_at"] is not None or row["exited_at"] is None:
                event, delay = "artifact_deletion_waiting_for_cleanup", 5
            else:
                try:
                    if row["deletion_started_at"] is None:
                        with self.storage.open_result(
                            Artifact(row["id"], row["size"], row["sha256"])
                        ):
                            pass
                        await conn.execute(
                            """UPDATE uvibe.artifacts SET
                                   deletion_started_at = GREATEST(expires_at, clock_timestamp())
                               WHERE id = %s""",
                            (row["id"],),
                        )
                        event = "artifact_expired_deletion_authorized"
                    else:
                        self.storage.delete(row["id"])
                        await conn.execute(
                            """UPDATE uvibe.artifacts SET delete_check_at = NULL,
                                   deleted_at = GREATEST(deletion_started_at, clock_timestamp())
                               WHERE id = %s""",
                            (row["id"],),
                        )
                        await conn.execute(
                            "UPDATE uvibe.attempts SET reserved = false WHERE dispatch_id = %s",
                            (row["dispatch_id"],),
                        )
                        released = MAX_ARTIFACT_BYTES
                except ArtifactInUse:
                    event, delay = "artifact_deletion_waiting_for_readers", 5
                except (OSError, InvalidArtifact) as exc:
                    event = (
                        "expired_artifact_integrity_failure"
                        if row["deletion_started_at"] is None
                        else "artifact_deletion_failed"
                    )
                    delay = 60
                    storage_errno = exc.errno if isinstance(exc, OSError) else None
            if delay is not None:
                await conn.execute(
                    """UPDATE uvibe.artifacts SET delete_check_at =
                           GREATEST(expires_at, clock_timestamp() + make_interval(secs => %s))
                       WHERE id = %s""",
                    (delay, row["id"]),
                )
        logger.log(
            logging.INFO if delay is None else logging.WARNING,
            event,
            extra={
                "job_id": row["job_id"],
                "generation": row["generation"],
                "artifact_id": row["id"],
                "artifact_bytes": row["size"],
                "expires_at": row["expires_at"],
                "released_bytes": released,
                "storage_errno": storage_errno,
            },
        )
        return True

    async def reconcile_accounting(self) -> None:
        async with self.store.transaction() as conn:
            if (
                await one(
                    conn,
                    """
                SELECT singleton FROM uvibe.storage_accounting
                WHERE checked_at IS NULL
                   OR checked_at <= statement_timestamp() - interval '30 seconds'
                FOR UPDATE SKIP LOCKED
                """,
                )
                is None
            ):
                return
            artifact_id = None
            try:
                staged, objects = self.storage.inventory()
                cursor = await conn.execute(
                    """
                    SELECT artifact_id, outcome = 'succeeded' AND cleanup_at IS NULL AS settled
                    FROM uvibe.attempts WHERE reserved AND artifact_id = ANY(%s::uuid[])
                    """,
                    (list(staged | objects),),
                )
                tracked = dict(await cursor.fetchall())
                # An entry observed just before legitimate cleanup might have disappeared.
                artifact_id = next(
                    (
                        a
                        for a in staged
                        if (a not in tracked or tracked[a])
                        and self.storage.has_entry(a, staged=True)
                    ),
                    None,
                )
                if artifact_id is None:
                    artifact_id = next(
                        (
                            a
                            for a in objects - tracked.keys()
                            if self.storage.has_entry(a, staged=False)
                        ),
                        None,
                    )
                consistent = artifact_id is None
                if consistent:
                    consistent, artifact_id = await self.check_references(conn, objects)
            except InvalidArtifact, OSError:
                consistent = False
            backlog = await one(
                conn,
                """
                SELECT count(*) AS due FROM (
                    SELECT 1 FROM uvibe.artifacts WHERE delete_check_at <= statement_timestamp()
                    LIMIT 17
                ) AS bounded
                """,
            )
            await conn.execute(
                """UPDATE uvibe.storage_accounting SET consistent = %s,
                       checked_at = clock_timestamp() WHERE singleton""",
                (consistent,),
            )
        logger.log(
            logging.INFO if consistent else logging.ERROR,
            "storage_accounting_checked" if consistent else "storage_accounting_inconsistent",
            extra={"cleanup_backlog": backlog["due"] if backlog else 0, "artifact_id": artifact_id},
        )

    async def check_references(
        self, conn: AsyncConnection[Any], objects: set[UUID]
    ) -> tuple[bool, UUID | None]:
        cursor = await conn.execute(
            """
            SELECT a.id, a.deletion_started_at,
                   t.reserved AND t.outcome = 'succeeded' AND
                   (j.artifact_id = a.id AND j.generation = a.generation AND j.state = 'succeeded')
            FROM (
                SELECT id, job_id, generation, deletion_started_at
                FROM uvibe.artifacts WHERE deleted_at IS NULL ORDER BY id LIMIT %s
            ) AS a
            JOIN uvibe.attempts t ON (t.job_id, t.generation, t.artifact_id)
                                  = (a.job_id, a.generation, a.id)
            JOIN uvibe.jobs j ON j.id = a.job_id
            """,
            (MAX_RESERVATIONS + 1,),
        )
        rows = await cursor.fetchall()
        if len(rows) > MAX_RESERVATIONS:
            return False, None
        missing = []
        for artifact_id, started, tracked in rows:
            if not tracked:
                return False, artifact_id
            if (
                started is None
                and artifact_id not in objects
                and not self.storage.has_entry(artifact_id, staged=False)
            ):
                missing.append(artifact_id)
        if missing:
            # A newly authorized deletion may have unlinked after the reference query.
            unexplained = await one(
                conn,
                """SELECT id FROM uvibe.artifacts
                   WHERE id = ANY(%s::uuid[]) AND deletion_started_at IS NULL LIMIT 1""",
                missing,
            )
            if unexplained is not None:
                return False, unexplained["id"]
        return True, None

    async def pass_once(self) -> None:
        await self.reconcile_accounting()
        for operation in (
            self.recover_one,
            self.reconcile_queue_one,
            self.reconcile_artifact_one,
            self.delete_artifact_one,
        ):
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
