"""Shared construction and health for the durable runtimes."""

import asyncio
import logging
import time
from pathlib import Path

from psycopg_pool import AsyncConnectionPool

from uvibe.config import Settings
from uvibe.features.artifacts.application import MAX_ARTIFACT_BYTES
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.application import DatabaseUnavailable
from uvibe.features.conversions.persistence import PostgresJobs, one
from uvibe.infrastructure.database.connections import translate_database_error
from uvibe.infrastructure.queue import Queue

logger = logging.getLogger(__name__)
HEALTH = Path("/tmp/uvibe-runtime-health")  # noqa: S108 - private container tmpfs


def artifact_storage(settings: Settings) -> PrivateStorage:
    return PrivateStorage(
        settings.storage_root, max_artifact_bytes=settings.artifact_max_bytes or MAX_ARTIFACT_BYTES
    )


def job_store(
    pool: AsyncConnectionPool,
    queue: Queue,
    settings: Settings,
    storage: PrivateStorage | None = None,
) -> PostgresJobs:
    storage = storage or artifact_storage(settings)
    return PostgresJobs(
        pool,
        queue,
        settings.max_attempts,
        settings.max_reserved_attempts,
        settings.lease_seconds,
        settings.retention_seconds,
        settings.artifact_availability_seconds,
        settings.max_reserved_bytes,
        settings.storage_headroom_bytes,
        storage.space,
        max_artifact_bytes=storage.max_artifact_bytes,
    )


def publish_health() -> None:
    temporary = HEALTH.with_suffix(".tmp")
    temporary.write_text(str(time.monotonic()))
    temporary.replace(HEALTH)


def healthcheck() -> None:
    try:
        age = time.monotonic() - float(HEALTH.read_text())
    except OSError, ValueError:
        raise SystemExit(1) from None
    if not 0 <= age < 15:
        raise SystemExit(1)


async def worker_health(pool: AsyncConnectionPool) -> None:
    while True:
        try:
            async with translate_database_error(), pool.connection() as conn:
                active = await one(
                    conn,
                    """
                    SELECT id FROM uvibe_queue.procrastinate_workers
                    WHERE last_heartbeat > statement_timestamp() - interval '15 seconds' LIMIT 1
                """,
                )
                await one(conn, "SELECT operation, fixture FROM uvibe.jobs LIMIT 1")
            if active is not None:
                publish_health()
        except DatabaseUnavailable:
            logger.warning("worker_database_unavailable")
        await asyncio.sleep(3)
