"""Run the real supervisor as the main child of the test container init."""

import asyncio
from pathlib import Path
from uuid import UUID

from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.infrastructure.processes import supervise

IDENTITY = UUID("c94cec37-6877-446d-bf5d-b308a488c6a9")


async def main() -> None:
    # The deliberate boundary crash must leave its untracked output on private tmpfs.
    root = Path("/tmp/probe-state")  # noqa: S108 - Private test-container tmpfs.
    root.mkdir(mode=0o700)
    storage = PrivateStorage(root)
    storage.initialize()

    async def authorized() -> bool:
        return True

    with storage.output(IDENTITY) as output:
        await supervise(
            Path(__file__).with_name("process_probe.py"), ("namespace",), output, authorized, 60
        )


if __name__ == "__main__":
    asyncio.run(main())
