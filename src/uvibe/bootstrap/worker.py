"""Dedicated container entry point for trusted conversion workers."""

import asyncio
import logging
import os
import sys
from contextlib import suppress
from pathlib import Path
from uuid import uuid4

from uvibe.bootstrap.runtime import HEALTH, healthcheck, job_store, worker_health
from uvibe.config import Settings
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.application import ExecuteConversion, Processor
from uvibe.features.conversions.domain import Dispatch
from uvibe.features.conversions.processing import TrustedProcessor
from uvibe.infrastructure.database.connections import database
from uvibe.infrastructure.multimedia.client import IsolatedMedia
from uvibe.infrastructure.multimedia.fixtures import open_fixture
from uvibe.infrastructure.observability.logging import configure_logging
from uvibe.infrastructure.queue import QUEUE, Queue

logger = logging.getLogger(__name__)


async def run(
    settings: Settings,
    *,
    storage: PrivateStorage | None = None,
    processor: Processor | None = None,
    wait: bool = True,
) -> None:
    if not settings.trusted_jobs:
        raise ValueError("the worker requires explicit local workload enablement")
    if (
        sys.platform != "linux"
        or os.getppid() != 1
        or os.geteuid() != 0
        or Path("/proc/1/comm").read_text().strip() != "docker-init"
    ):
        raise ValueError("the worker must be the main child of init in a dedicated container")
    HEALTH.unlink(missing_ok=True)
    storage = storage or PrivateStorage(settings.storage_root)
    storage.initialize()
    boundary = uuid4()

    async def execute(dispatch: Dispatch) -> None:
        try:
            await conversion.run(dispatch)
        except Exception as exc:
            logger.error(
                "attempt_execution_error",
                extra={
                    "job_id": dispatch.job_id,
                    "generation": dispatch.generation,
                    "outcome": type(exc).__name__,
                },
            )
            raise

    queue = Queue(execute)
    async with database(settings, "uvibe_worker") as pool, queue.app.open_async(pool=pool):
        await pool.wait(timeout=5)
        conversion = ExecuteConversion(
            job_store(pool, queue, settings, storage),
            processor
            or TrustedProcessor(
                storage,
                settings.execution_seconds,
                settings.storage_headroom_bytes,
                IsolatedMedia(),
                open_fixture,
            ),
            boundary,
        )
        logger.info("worker_started", extra={"boundary_id": boundary})
        health = asyncio.create_task(worker_health(pool))
        try:
            await queue.app.run_worker_async(
                queues=[QUEUE],
                concurrency=1,
                wait=wait,
                fetch_job_polling_interval=1,
                update_heartbeat_interval=5,
                stalled_worker_timeout=30,
                shutdown_graceful_timeout=20,
            )
        finally:
            health.cancel()
            with suppress(asyncio.CancelledError):
                await health
            HEALTH.unlink(missing_ok=True)
            logger.info("worker_stopped", extra={"boundary_id": boundary})


def main() -> None:
    if sys.argv[1:] == ["health"]:
        healthcheck()
        return
    settings = Settings()
    configure_logging(settings.log_level)
    try:
        asyncio.run(run(settings))
    except Exception as exc:
        logger.error("worker_failed", extra={"outcome": type(exc).__name__})
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
