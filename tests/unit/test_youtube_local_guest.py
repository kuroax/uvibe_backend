import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from uvibe.bootstrap.youtube_local import PROFILE, LocalGuest
from uvibe.bootstrap.youtube_pilot import GuestStopped
from uvibe.features.media_sources.pilot_attempt import AttemptGrant, Outcome, frame
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.features.media_sources.youtube_pilot import SYNTHETIC_PILOT_HOST, PilotNetworkGrant


@pytest.mark.parametrize("outcome", [Outcome.DENIED, Outcome.IDENTITY, Outcome.DEADLINE])
def test_producer_failure_retains_its_confirmed_exit_status(
    monkeypatch: pytest.MonkeyPatch, outcome: Outcome
) -> None:
    now = datetime.now(UTC)
    grant = PilotNetworkGrant(
        uuid4(),
        uuid4(),
        YouTubeVideo("ControlledA"),
        uuid4(),
        (SYNTHETIC_PILOT_HOST,),
        PROFILE.limits.input_bytes,
        now,
        now + timedelta(minutes=1),
        PROFILE,
    )

    @asynccontextmanager
    async def connection(self: LocalGuest, request: bytes) -> AsyncIterator[asyncio.StreamReader]:
        reader = asyncio.StreamReader()
        reader.feed_data(
            frame({"outcome": outcome, "boundary_id": AttemptGrant.decode(request).boundary_id})
        )
        reader.feed_eof()
        yield reader

    monkeypatch.setattr(LocalGuest, "connection", connection)

    async def download() -> None:
        with pytest.raises(GuestStopped) as exc:
            async with LocalGuest(grant.review_id).download(
                grant, uuid4(), uuid4(), job_id=uuid4()
            ):
                pytest.fail("failed producer supplied media")
        assert exc.value.outcome == outcome

    asyncio.run(download())
