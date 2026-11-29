"""The queue carries only the durable dispatch coordinates."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Literal
from uuid import UUID

from procrastinate import App, JobContext, PsycopgConnector, exceptions, jobs
from psycopg import AsyncConnection
from psycopg.rows import tuple_row

from uvibe.features.conversions.application import DatabaseUnavailable
from uvibe.features.conversions.domain import Dispatch

QUEUE = "conversions"
TASK = "uvibe.convert"


@dataclass(frozen=True)
class QueueObservation:
    phase: Literal["missing", "pending", "executing", "settled"]
    stalled: bool = False


class DispatchConflict(DatabaseUnavailable):
    """A durable attempt identity already exists in the queue."""


class Queue:
    def __init__(self, execute: Callable[[Dispatch], Awaitable[None]] | None = None) -> None:
        self.app = App(connector=PsycopgConnector())

        @self.app.task(name=TASK, queue=QUEUE, retry=False, pass_context=True)
        async def convert(context: JobContext, job_id: str, generation: int) -> None:
            if execute is None or context.job.id is None:
                raise RuntimeError("worker execution is unavailable")
            await execute(Dispatch(UUID(job_id), generation, context.job.id))

        self.task = convert

    async def defer(self, conn: AsyncConnection[object], job_id: UUID, generation: int) -> int:
        lock = f"conversion:{job_id}:{generation}"
        try:
            return await self.task.configure(
                connection=conn, lock=lock, queueing_lock=lock
            ).defer_async(job_id=str(job_id), generation=generation)
        except exceptions.AlreadyEnqueued as exc:
            raise DispatchConflict from exc

    async def observe(self, conn: AsyncConnection[object], dispatch_id: int) -> QueueObservation:
        async with conn.cursor(row_factory=tuple_row) as cursor:
            await cursor.execute(
                """
                SELECT q.status::text,
                       w.id IS NULL OR w.last_heartbeat <
                           statement_timestamp() - interval '30 seconds' AS stalled
                FROM uvibe_queue.procrastinate_jobs q
                LEFT JOIN uvibe_queue.procrastinate_workers w ON w.id = q.worker_id
                WHERE q.id = %s
            """,
                (dispatch_id,),
            )
            row = await cursor.fetchone()
        if row is None:
            return QueueObservation("missing")
        match row[0]:
            case "todo":
                return QueueObservation("pending")
            case "doing":
                return QueueObservation("executing", stalled=bool(row[1]))
            case _:
                return QueueObservation("settled")

    async def cancel_pending(self, conn: AsyncConnection[object], dispatch_id: int) -> bool:
        return await self.app.job_manager.cancel_job_by_id_async(dispatch_id, connection=conn)

    async def settle_abandoned(self, dispatch_id: int, *, published: bool) -> bool:
        status = jobs.Status.SUCCEEDED if published else jobs.Status.FAILED
        try:
            await self.app.job_manager.finish_job_by_id_async(dispatch_id, status, delete_job=False)
        except exceptions.ConnectorException:
            return False
        return True
