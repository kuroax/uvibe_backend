import asyncio
import json
import os
import time
from pathlib import Path
from uuid import uuid4

import pytest

from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.infrastructure.processes import RETAINED_BYTES, live_group, supervise

pytestmark = pytest.mark.skipif(
    os.getenv("UVIBE_DB_TESTS") != "1", reason="requires the disposable Linux worker identity"
)
SCRIPT = Path(__file__).parents[1] / "fixtures" / "process_probe.py"


def test_child_identity_pipes_and_limits() -> None:
    async def run() -> None:
        storage = PrivateStorage(Path("/state"))
        storage.initialize()

        async def owned() -> bool:
            return True

        identity = uuid4()
        with storage.output(identity) as fd:
            result = await supervise(
                SCRIPT, ("identity", "/state/staging", "/state/objects"), fd, owned, 4
            )
        marker = json.loads((storage.stage(identity) / "output").read_text())
        assert marker["uid"] == marker["gid"] == 10002
        assert marker["groups"] == []
        assert marker["caps"] == "0000000000000000"
        assert marker["env"] == ["LANG"]
        assert marker["denied"] == ["/state/staging", "/state/objects"]
        assert not live_group(marker["pid"])
        assert result.returncode == 0 and not result.forced
        assert len(result.stdout) == len(result.stderr) == RETAINED_BYTES
        storage.cleanup(identity, False)

        identity = uuid4()
        with storage.output(identity) as fd:
            result = await supervise(SCRIPT, ("oversized",), fd, owned, 4)
        assert (storage.stage(identity) / "output").stat().st_size == 8192
        storage.cleanup(identity, False)

    asyncio.run(run())


@pytest.mark.parametrize(
    ("mode", "reason", "forced"),
    [
        ("cooperative", "authority_lost", False),
        ("resistant", "authority_lost", True),
        ("resistant", "deadline", True),
        ("cooperative", "ownership_unknown", False),
    ],
)
def test_revocation_deadline_and_descendants(mode: str, reason: str, forced: bool) -> None:
    async def run() -> None:
        storage = PrivateStorage(Path("/state"))
        identity = uuid4()
        output = storage.stage(identity) / "output"

        async def owned() -> bool:
            if reason == "deadline" or output.stat().st_size == 0:
                return True
            if reason == "ownership_unknown":
                await asyncio.sleep(20)
            return False

        started = time.monotonic()
        with storage.output(identity) as fd:
            result = await supervise(SCRIPT, (mode,), fd, owned, 0.6 if reason == "deadline" else 4)
        assert time.monotonic() - started < 5
        assert result.reason == ("authority_lost" if reason == "ownership_unknown" else reason)
        assert result.forced is forced
        marker = json.loads(output.read_text())
        assert not live_group(marker["pid"])
        assert not Path(f"/proc/{marker['pid']}").exists()
        if mode == "resistant":
            assert marker["descendant"] is not None
        storage.cleanup(identity, False)

    asyncio.run(run())
