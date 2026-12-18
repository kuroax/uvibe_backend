"""Dedicated bounded coordinator and operator-verified exit receipt command."""

import argparse
import asyncio
import logging
import signal
from uuid import UUID

from uvibe.bootstrap.runtime import HEALTH, healthcheck, job_store, publish_health
from uvibe.config import Settings
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.application import DatabaseUnavailable
from uvibe.features.conversions.maintenance import Maintenance
from uvibe.infrastructure.database.connections import database
from uvibe.infrastructure.observability.logging import configure_logging
from uvibe.infrastructure.queue import Queue

logger = logging.getLogger(__name__)


async def run(
    settings: Settings, action: str, boundary: UUID | None, *, storage: PrivateStorage | None = None
) -> None:
    if not settings.trusted_jobs:
        raise ValueError("maintenance requires explicit local workload enablement")
    storage = storage or PrivateStorage(settings.storage_root)
    storage.initialize()
    queue = Queue()
    async with database(settings, "uvibe_maintenance") as pool, queue.app.open_async(pool=pool):
        coordinator = Maintenance(job_store(pool, queue, settings, storage), storage)
        if action == "record-exit" and boundary is not None:
            count = await coordinator.record_boundary_exit(boundary)
            logger.info(
                "execution_boundary_exit_recorded",
                extra={
                    "boundary_id": boundary,
                    "affected_attempts": count,
                },
            )
            return
        if action == "once":
            await coordinator.pass_once()
            return
        HEALTH.unlink(missing_ok=True)
        stop = asyncio.Event()
        for sig in (signal.SIGTERM, signal.SIGINT):
            asyncio.get_running_loop().add_signal_handler(sig, stop.set)
        logger.info("maintenance_started")
        try:
            while not stop.is_set():
                try:
                    await coordinator.pass_once()
                    publish_health()
                except DatabaseUnavailable:
                    logger.warning("maintenance_database_unavailable")
                try:
                    await asyncio.wait_for(stop.wait(), timeout=2)
                except TimeoutError:
                    pass
        finally:
            HEALTH.unlink(missing_ok=True)
            logger.info("maintenance_stopped")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("run", "once", "health", "record-exit"))
    parser.add_argument("--verified-boundary", type=UUID)
    args = parser.parse_args()
    if args.action == "health":
        healthcheck()
        return
    if (args.action == "record-exit") != bool(args.verified_boundary):
        parser.error("record-exit requires an externally verified --verified-boundary UUID")
    settings = Settings()
    configure_logging(settings.log_level)
    try:
        asyncio.run(run(settings, args.action, args.verified_boundary))
    except Exception as exc:
        logger.error("maintenance_failed", extra={"outcome": type(exc).__name__})
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
