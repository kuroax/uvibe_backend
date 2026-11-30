"""Terminate the actual coordinator at a quarantine durability boundary."""

import asyncio
import os
import signal
import sys
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

from psycopg_pool import AsyncConnectionPool

from tests.integration.test_acquisition_tls import ORIGIN, SECOND, SyntheticResolver
from uvibe.features.media_sources.coordinator import AcquisitionCoordinator, Receipt
from uvibe.features.media_sources.providers import ProviderPolicy, SourcePolicy
from uvibe.features.media_sources.scoped import AcquisitionGrant, Principal
from uvibe.infrastructure.acquisition import SyntheticHttpsTransfer
from uvibe.infrastructure.database.acquisitions import PostgresAcquisitions
from uvibe.infrastructure.quarantine import LocalQuarantine


class CrashStore(PostgresAcquisitions):
    async def accept(self, grant: AcquisitionGrant, token: UUID, receipt: Receipt) -> bool:
        if sys.argv[1] == "after-commit":
            assert await super().accept(grant, token, receipt)
        signal.raise_signal(signal.SIGKILL)
        raise AssertionError("SIGKILL returned")


async def main() -> None:
    mode, root, ca, owner, identifier = sys.argv[1:]
    async with AsyncConnectionPool(os.environ["UVIBE_SCOPED_DSN"], min_size=1, max_size=2) as pool:
        storage = LocalQuarantine(Path(root))
        if mode == "delete":
            coordinator = AcquisitionCoordinator(PostgresAcquisitions(pool), storage)
            with patch.object(
                os, "rmdir", side_effect=lambda *args, **kwargs: signal.raise_signal(signal.SIGKILL)
            ):
                await coordinator.reconcile()
        else:
            sources = SourcePolicy(
                (ProviderPolicy("synthetic", frozenset({ORIGIN, SECOND}), "/media/", True),)
            )
            store_type = PostgresAcquisitions if mode == "transfer" else CrashStore
            coordinator = AcquisitionCoordinator(
                store_type(pool),
                storage,
                sources,
                SyntheticHttpsTransfer(SyntheticResolver(), sources, Path(ca)),
            )
            await coordinator.run(
                Principal(UUID(owner)), UUID(identifier), f"https://{ORIGIN}/media/one"
            )


if __name__ == "__main__":
    asyncio.run(main())
