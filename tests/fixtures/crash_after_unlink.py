"""Exit a disposable maintenance process after a real, synchronized unlink."""

import asyncio
import os
import sys
from uuid import UUID

from pydantic import SecretStr

from uvibe.bootstrap.runtime import job_store
from uvibe.config import Settings
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.maintenance import Maintenance
from uvibe.infrastructure.database.connections import database
from uvibe.infrastructure.queue import Queue


class CrashOnDelete(PrivateStorage):
    def delete(self, artifact_id: UUID) -> None:
        if artifact_id != UUID(sys.argv[1]):
            raise RuntimeError("unexpected deletion target")
        super().delete(artifact_id)
        os._exit(72)


async def main() -> None:
    settings = Settings(database_password=SecretStr(os.environ["UVIBE_MAINTENANCE_PASSWORD"]))
    queue = Queue()
    async with database(settings, "uvibe_maintenance") as pool:
        await Maintenance(
            job_store(pool, queue, settings), CrashOnDelete(settings.storage_root)
        ).delete_artifact_one()


if __name__ == "__main__":
    asyncio.run(main())
