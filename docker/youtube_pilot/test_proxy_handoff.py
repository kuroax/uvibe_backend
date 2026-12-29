import asyncio
import hashlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import service
from test_policy import CDN, attempt_grant

from uvibe.features.media_sources.pilot_attempt import Outcome, frame
from uvibe.pilot_media import PilotProcessingProfile


@pytest.mark.parametrize(
    "egress", ["matching", "missing", "wrong_boundary", "wrong_digest", "wrong_resource"]
)
def test_live_producer_requires_egress_claim_after_child_exit(
    egress: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    grant = replace(
        attempt_grant(CDN),
        hosts=(),
        processing_profile=PilotProcessingProfile.LOCAL_WEBM_4S,
        discover_cdn=True,
    )
    audio = b"audio from the reviewed attempt"
    digest = hashlib.sha256(audio).hexdigest()
    claim: dict[str, object] = {
        **grant.binding(),
        "origin": CDN,
        "size": len(audio),
        "sha256": digest,
        "resource_sha256": "b" * 64,
    }
    if egress == "missing":
        claim = {}
    elif egress == "wrong_digest":
        claim["sha256"] = "0" * 64
    elif egress == "wrong_boundary":
        claim["boundary_id"] = grant.job_id
    elif egress == "wrong_resource":
        claim["resource_sha256"] = "a" * 64
    child_exited = False

    async def check() -> None:
        reader = asyncio.StreamReader()

        def respond(request: bytes) -> None:
            if request == b"finish\n":
                assert child_exited
                reader.feed_data(frame(claim))
                reader.feed_eof()
            else:
                assert request == grant.encode()
                reader.feed_data(frame({"ca": "test CA"}))

        @asynccontextmanager
        async def control(limit: int) -> AsyncIterator[tuple[asyncio.StreamReader, AsyncMock]]:
            writer = AsyncMock()
            writer.write = respond
            yield reader, writer

        async def child(*args: object, **kw: object) -> tuple[dict[str, object], bytes]:
            nonlocal child_exited
            assert (tmp_path / "proxy-ca.pem").read_text() == "test CA"
            child_exited = True
            return grant.binding() | {
                "outcome": Outcome.OK,
                "origin": f"https://{CDN}",
                "duration": 1,
                "size": len(audio),
                "sha256": digest,
                "resource_sha256": "b" * 64,
            }, audio

        @asynccontextmanager
        async def relay(upstream: object) -> AsyncIterator[SimpleNamespace]:
            endpoint = SimpleNamespace(getsockname=lambda: ("127.0.0.1", 8080))
            yield SimpleNamespace(sockets=[endpoint])

        monkeypatch.setattr(service, "control", control)
        monkeypatch.setattr(service, "relay", relay)
        monkeypatch.setattr(service, "run_child", child)
        result, payload = await service.run_live(grant, tmp_path, AsyncMock(return_value=True))
        assert (result["outcome"], payload) == (
            (Outcome.OK, audio) if egress == "matching" else (Outcome.FAILED, b"")
        )

    asyncio.run(check())
