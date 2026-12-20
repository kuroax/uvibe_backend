"""Direct, single-request HTTPS transport for the SampleCut pilot."""

import asyncio
import hashlib
import json
import logging
import re
import socket
import ssl
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from typing import BinaryIO

import h11

from uvibe.features.conversions.application import Checkpoint, ProcessingFailed
from uvibe.features.conversions.domain import Dispatch, Failure
from uvibe.features.conversions.samplecut import MAX_MP3_BYTES
from uvibe.features.media_sources.destinations import all_addresses_public_unicast
from uvibe.features.media_sources.youtube import YouTubeVideo
from uvibe.infrastructure.processes import watch_authority

HOST = "api.samplecut.app"
TARGET = b"/v1/downloads"
HEADER_BYTES = 16 * 1024
CHUNK_BYTES = 8192
ERROR_BODY_BYTES = 4096
ERROR_READ_SECONDS = 1
TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,95}", re.ASCII)
HTTP_DATE = re.compile(
    r"(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun), [0-9]{2} [A-Z][a-z]{2} [0-9]{4} "
    r"[0-9]{2}:[0-9]{2}:[0-9]{2} GMT"
)
type Streams = tuple[asyncio.StreamReader, asyncio.StreamWriter]
logger = logging.getLogger(__name__)


async def connect() -> Streams:
    loop = asyncio.get_running_loop()
    async with asyncio.timeout(12):
        addresses = await loop.getaddrinfo(HOST, 443, type=socket.SOCK_STREAM)
        if any(family not in {socket.AF_INET, socket.AF_INET6} for family, *_ in addresses):
            raise ProcessingFailed(Failure.PROCESS)
        destinations = dict.fromkeys(
            (family, str(address[0])) for family, _, _, _, address in addresses
        )
        if len(destinations) > 16 or not all_addresses_public_unicast(
            [address for _, address in destinations]
        ):
            logger.warning("samplecut_destination_denied")
            raise ProcessingFailed(Failure.PROCESS)
        tls = ssl.create_default_context()
        tls.minimum_version = ssl.TLSVersion.TLSv1_2
        tls.set_alpn_protocols(["http/1.1"])
        for family, address in destinations:
            try:
                async with asyncio.timeout(4):
                    return await asyncio.open_connection(
                        address,
                        443,
                        family=family,
                        flags=socket.AI_NUMERICHOST,
                        server_hostname=HOST,
                        ssl=tls,
                        limit=2 * CHUNK_BYTES,
                    )
            except ssl.SSLError:
                logger.warning("samplecut_tls_failed")
                raise ProcessingFailed(Failure.PROCESS) from None
            except OSError, TimeoutError:
                continue
    logger.warning("samplecut_connect_failed")
    raise ProcessingFailed(Failure.PROCESS)


@dataclass(frozen=True)
class SampleCut:
    open_connection: Callable[[], Awaitable[Streams]] = connect

    async def acquire(
        self,
        dispatch: Dispatch,
        video_id: str,
        output: BinaryIO,
        checkpoint: Checkpoint,
        deadline: float,
    ) -> tuple[int, str] | None:
        video = YouTubeVideo(video_id)
        guard = asyncio.create_task(watch_authority(checkpoint))
        transfer = asyncio.create_task(self.transfer(dispatch, video, output, deadline))
        try:
            done, _ = await asyncio.wait({guard, transfer}, return_when=asyncio.FIRST_COMPLETED)
            return None if guard in done else transfer.result()
        except TimeoutError:
            logger.warning("samplecut_deadline")
            raise ProcessingFailed(Failure.DEADLINE) from None
        except (OSError, h11.ProtocolError) as error:
            logger.warning("samplecut_transport_failed", extra={"outcome": type(error).__name__})
            raise ProcessingFailed(Failure.PROCESS) from None
        finally:
            guard.cancel()
            transfer.cancel()
            await asyncio.gather(guard, transfer, return_exceptions=True)

    async def transfer(
        self, dispatch: Dispatch, video: YouTubeVideo, output: BinaryIO, deadline: float
    ) -> tuple[int, str]:
        async with asyncio.timeout_at(deadline):
            reader, writer = await self.open_connection()
        try:
            return await stream_mp3(reader, writer, output, dispatch, video, deadline)
        finally:
            writer.transport.abort()
            with suppress(OSError, TimeoutError):
                async with asyncio.timeout(1):
                    await writer.wait_closed()


def response_header(response: h11.Response, name: bytes) -> str | None:
    values = [value for key, value in response.headers if key == name]
    if len(values) != 1 or not values[0].isascii() or len(values[0]) > 128:
        return None
    return values[0].decode("ascii")


def retry_after(response: h11.Response) -> str | None:
    value = response_header(response, b"retry-after")
    if value is None:
        return None
    if re.fullmatch(r"[0-9]{1,10}", value):
        return value
    if HTTP_DATE.fullmatch(value):
        with suppress(ValueError):
            parsedate_to_datetime(value)
            return value
    return None


def diagnostic_token(value: object) -> str | None:
    return value if isinstance(value, str) and TOKEN.fullmatch(value) else None


async def error_details(
    response: h11.Response, receive: Callable[[], Awaitable[h11.Event]], deadline: float
) -> dict[str, object]:
    content_type = response_header(response, b"content-type") or ""
    if content_type.split(";", 1)[0].strip().lower() != "application/json":
        return {}
    encodings = [value.lower() for key, value in response.headers if key == b"content-encoding"]
    if encodings not in ([], [b"identity"]):
        return {}
    body = bytearray()
    try:
        async with asyncio.timeout_at(
            min(deadline, asyncio.get_running_loop().time() + ERROR_READ_SECONDS)
        ):
            while isinstance(event := await receive(), h11.Data):
                if len(body) + len(event.data) > ERROR_BODY_BYTES:
                    return {}
                body.extend(event.data)
            if not isinstance(event, h11.EndOfMessage):
                return {}
            parsed = json.loads(body)
    except OSError, TimeoutError, h11.ProtocolError, ProcessingFailed, ValueError, RecursionError:
        return {}
    error = parsed.get("error") if isinstance(parsed, dict) else None
    return error if isinstance(error, dict) else {}


async def stream_mp3(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    output: BinaryIO,
    dispatch: Dispatch,
    video: YouTubeVideo,
    deadline: float,
) -> tuple[int, str]:
    connection = h11.Connection(h11.CLIENT, max_incomplete_event_size=HEADER_BYTES)
    payload = json.dumps(
        {"url": video.canonical_url, "format": "mp3", "response": "file"},
        separators=(",", ":"),
    ).encode("ascii")
    request = h11.Request(
        method=b"POST",
        target=TARGET,
        headers=[
            (b"Host", HOST.encode("ascii")),
            (b"Content-Type", b"application/json"),
            (b"X-Client-Name", b"Uvibe"),
            (b"Content-Length", str(len(payload)).encode("ascii")),
            (b"Accept", b"audio/mpeg"),
            (b"Accept-Encoding", b"identity"),
            (b"Connection", b"close"),
        ],
    )

    async def receive() -> h11.Event:
        while True:
            event = connection.next_event()
            if isinstance(event, h11.Event):
                return event
            if event is not h11.NEED_DATA:
                raise ProcessingFailed(Failure.INTEGRITY)
            connection.receive_data(await reader.read(CHUNK_BYTES))

    async with asyncio.timeout_at(deadline):
        for outgoing in (request, h11.Data(data=payload), h11.EndOfMessage()):
            writer.write(connection.send(outgoing) or b"")
        await writer.drain()
        response = await receive()
    if not isinstance(response, h11.Response):
        raise ProcessingFailed(Failure.INTEGRITY)
    headers = list(response.headers)
    bounded_headers = sum(len(key) + len(value) + 4 for key, value in headers) <= HEADER_BYTES
    if response.status_code != 200:
        details = await error_details(response, receive, deadline) if bounded_headers else {}
        retryable = details.get("retryable")
        logger.warning(
            "samplecut_rejected",
            extra={
                "job_id": dispatch.job_id,
                "generation": dispatch.generation,
                "provider_http_status": response.status_code,
                "provider_error_code": diagnostic_token(details.get("code")),
                "provider_retryable": retryable if type(retryable) is bool else None,
                "provider_retry_after": retry_after(response) if bounded_headers else None,
                "provider_request_id": diagnostic_token(details.get("request_id"))
                or (
                    diagnostic_token(response_header(response, b"x-request-id"))
                    if bounded_headers
                    else None
                ),
            },
        )
        raise ProcessingFailed(Failure.PROCESS)
    if not bounded_headers:
        raise ProcessingFailed(Failure.INTEGRITY)
    types = [
        value.split(b";", 1)[0].strip().lower() for key, value in headers if key == b"content-type"
    ]
    encodings = [value.lower() for key, value in headers if key == b"content-encoding"]
    if types != [b"audio/mpeg"] or encodings not in ([], [b"identity"]):
        raise ProcessingFailed(Failure.INTEGRITY)
    framing = dict(headers)
    if b"content-range" in framing or {b"content-length", b"transfer-encoding"} <= framing.keys():
        raise ProcessingFailed(Failure.INTEGRITY)
    length = framing.get(b"content-length")
    if length is not None and (len(length) > 8 or int(length) > MAX_MP3_BYTES):
        raise ProcessingFailed(Failure.RESOURCE)
    if length is None and framing.get(b"transfer-encoding") != b"chunked":
        raise ProcessingFailed(Failure.INTEGRITY)

    size = 0
    digest = hashlib.sha256()
    async with asyncio.timeout_at(deadline):
        while isinstance(event := await receive(), h11.Data):
            size += len(event.data)
            if size > MAX_MP3_BYTES:
                raise ProcessingFailed(Failure.RESOURCE)
            try:
                written = output.write(event.data)
            except OSError:
                raise ProcessingFailed(Failure.STORAGE) from None
            if written != len(event.data):
                raise ProcessingFailed(Failure.STORAGE)
            digest.update(event.data)
    if not isinstance(event, h11.EndOfMessage) or not size or connection.trailing_data[0]:
        raise ProcessingFailed(Failure.INTEGRITY)
    logger.info(
        "samplecut_body_received",
        extra={
            "job_id": dispatch.job_id,
            "generation": dispatch.generation,
            "artifact_bytes": size,
        },
    )
    return size, digest.hexdigest()
