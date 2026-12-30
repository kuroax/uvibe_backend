import asyncio
import hashlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from uvibe.bootstrap.youtube_local import PROFILE, LocalGuest
from uvibe.bootstrap.youtube_pilot import GuestStopped
from uvibe.features.media_sources.pilot_attempt import AttemptGrant, Outcome, frame
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.features.media_sources.youtube_pilot import (
    PILOT_VIDEO,
    SYNTHETIC_PILOT_HOST,
    PilotNetworkGrant,
)
from uvibe.pilot_media import PilotProcessingProfile


@pytest.fixture
def grant() -> PilotNetworkGrant:
    now = datetime.now(UTC)
    return PilotNetworkGrant(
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


@pytest.mark.parametrize("outcome", [Outcome.DENIED, Outcome.IDENTITY, Outcome.DEADLINE])
def test_producer_failure_retains_its_confirmed_exit_status(
    monkeypatch: pytest.MonkeyPatch, grant: PilotNetworkGrant, outcome: Outcome
) -> None:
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


@pytest.mark.parametrize("tail", [b"", b"extra"])
def test_local_guest_requires_a_complete_bounded_handoff(
    monkeypatch: pytest.MonkeyPatch, grant: PilotNetworkGrant, tail: bytes
) -> None:
    payload = b"synthetic source bytes"

    @asynccontextmanager
    async def connection(self: LocalGuest, request: bytes) -> AsyncIterator[asyncio.StreamReader]:
        reader = asyncio.StreamReader()
        reader.feed_data(
            frame(
                {
                    "outcome": Outcome.OK,
                    **AttemptGrant.decode(request).binding(),
                    "origin": f"https://{SYNTHETIC_PILOT_HOST}",
                    "duration": 1,
                    "size": len(payload),
                    "sha256": hashlib.sha256(payload).hexdigest(),
                }
            )
            + payload
            + tail
        )
        reader.feed_eof()
        yield reader

    monkeypatch.setattr(LocalGuest, "connection", connection)

    async def download() -> bytes:
        async with LocalGuest(grant.review_id).download(
            grant, uuid4(), uuid4(), job_id=uuid4()
        ) as receipt:
            return receipt.stream.read()

    if tail:
        with pytest.raises(GuestStopped) as exc:
            asyncio.run(download())
        assert exc.value.outcome == Outcome.FAILED
    else:
        assert asyncio.run(download()) == payload


@pytest.mark.parametrize("size", [1_310_720, 2_621_440])
def test_direct_player_sends_the_issued_grant_limit(
    monkeypatch: pytest.MonkeyPatch, grant: PilotNetworkGrant, size: int
) -> None:
    profile = PilotProcessingProfile.YOUTUBE_WEBM
    grant = replace(
        grant,
        processing_profile=profile,
        max_bytes=size,
        review_id=grant.acquisition_id,
        destination_hosts=(),
        discover_cdn=True,
    )

    @asynccontextmanager
    async def connection(self: LocalGuest, request: bytes) -> AsyncIterator[asyncio.StreamReader]:
        attempt = AttemptGrant.decode(request)
        assert attempt.max_bytes == size
        assert attempt.max_seconds == 285
        reader = asyncio.StreamReader()
        reader.feed_data(frame({"outcome": Outcome.DENIED, "boundary_id": attempt.boundary_id}))
        reader.feed_eof()
        yield reader

    monkeypatch.setattr(LocalGuest, "connection", connection)

    async def download() -> None:
        guest = LocalGuest(grant.review_id, live=True, processing_profile=profile)
        with pytest.raises(GuestStopped) as exc:
            async with guest.download(grant, uuid4(), uuid4(), job_id=uuid4()):
                pytest.fail("unexpected producer success")
        assert exc.value.outcome is Outcome.DENIED

    asyncio.run(download())


@pytest.mark.parametrize(
    ("profile", "seconds", "compatible"),
    (
        (PilotProcessingProfile.YOUTUBE_WEBM, 180, True),
        (PilotProcessingProfile.YOUTUBE_WEBM, 181, False),
        (PilotProcessingProfile.LOCAL_WEBM_4S, 19, True),
        (PilotProcessingProfile.LOCAL_WEBM_4S, 20, False),
        (PilotProcessingProfile.SYNTHETIC_WEBM_285S, 19, True),
        (PilotProcessingProfile.SYNTHETIC_WEBM_285S, 20, False),
    ),
)
def test_pilot_download_limit_is_profile_specific(
    grant: PilotNetworkGrant, profile: PilotProcessingProfile, seconds: int, *, compatible: bool
) -> None:
    direct = profile is PilotProcessingProfile.YOUTUBE_WEBM
    grant = replace(
        grant,
        processing_profile=profile,
        max_bytes=profile.limits.input_bytes,
        video=PILOT_VIDEO if profile is PilotProcessingProfile.SYNTHETIC_WEBM_285S else grant.video,
        review_id=grant.acquisition_id if direct else grant.review_id,
        destination_hosts=() if direct else grant.destination_hosts,
        discover_cdn=direct,
    )
    limits = LocalGuest(grant.review_id, processing_profile=profile).limits
    assert replace(limits, download_seconds=seconds).compatible(grant) is compatible
