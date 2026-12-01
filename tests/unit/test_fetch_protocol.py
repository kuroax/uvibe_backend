import asyncio
from uuid import uuid4

import pytest

from uvibe.infrastructure.fetch.protocol import ProtocolError, Request


def test_fetch_accepts_only_the_synthetic_request_version() -> None:
    async def check() -> None:
        request = Request(
            uuid4(),
            uuid4(),
            "https://one.fetch.test/media/one",
            ("one.fetch.test",),
            65536,
            int(asyncio.get_running_loop().time() * 1000) + 1000,
        )
        current = asyncio.StreamReader()
        current.feed_data(request.encode())
        assert await Request.read(current) == request

        retired = asyncio.StreamReader()
        retired.feed_data(request.encode().replace(b'"v":1', b'"v":2'))
        with pytest.raises(ProtocolError):
            await Request.read(retired)

    asyncio.run(check())
