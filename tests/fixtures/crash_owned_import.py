"""Kill the actual local writer/reconciler at a durable transition."""

import asyncio
import os
import signal
import sys
from functools import partial
from pathlib import Path
from uuid import UUID

from psycopg_pool import AsyncConnectionPool

from uvibe.features.media_sources.coordinator import AcquisitionCoordinator
from uvibe.features.media_sources.owned import OwnedImport
from uvibe.features.media_sources.scoped import Principal
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.infrastructure.database.acquisitions import PostgresAcquisitions
from uvibe.infrastructure.owned_input import reviewed_input
from uvibe.infrastructure.quarantine import LocalQuarantine


class CrashStore(PostgresAcquisitions):
    async def accept_import(self, grant, token, received):
        if sys.argv[1] == "after-seal":
            assert await super().accept_import(grant, token, received)
        os.kill(os.getpid(), signal.SIGKILL)

    async def release(self, acquisition_id):
        os.kill(os.getpid(), signal.SIGKILL)


async def main():
    mode, root, principal, identifier, source, video_id = sys.argv[1:]
    quarantine = LocalQuarantine(Path(root))
    async with AsyncConnectionPool(os.environ["UVIBE_OWNED_IMPORT_DSN"], open=False) as pool:
        store = CrashStore(pool, partial_retention_seconds=0)
        if mode == "after-delete":
            await AcquisitionCoordinator(store, quarantine).reconcile()
        else:
            path = Path(source)
            await OwnedImport(store, quarantine).run(
                Principal(UUID(principal)),
                UUID(identifier),
                YouTubeVideo(video_id),
                partial(reviewed_input, path.parent, path.name),
            )
    raise AssertionError("expected process death")


if __name__ == "__main__":
    asyncio.run(main())
