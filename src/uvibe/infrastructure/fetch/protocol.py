"""One request and one bounded result per connection. Closing the connection cancels it."""

import asyncio
import json
import struct
from dataclasses import dataclass, field
from enum import StrEnum
from uuid import UUID

from uvibe.features.media_sources.scoped import MAX_INPUT_BYTES
from uvibe.features.media_sources.urls import MAX_URL_LENGTH, normalize_hostname

MAX_SECONDS = 10
_HEADER_LIMIT = 6144
_LENGTH = struct.Struct("!H")


class ProtocolError(ValueError):
    pass


def _encode(fields: dict[str, object]) -> bytes:
    body = json.dumps(fields, separators=(",", ":"), allow_nan=False).encode("ascii")
    if not 0 < len(body) <= _HEADER_LIMIT:
        raise ProtocolError
    return _LENGTH.pack(len(body)) + body


def _unique(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ProtocolError
    return result


async def _read(
    reader: asyncio.StreamReader, keys: set[str], versions: tuple[int, ...] = (1,)
) -> dict[str, object]:
    (size,) = _LENGTH.unpack(await reader.readexactly(_LENGTH.size))
    if not 0 < size <= _HEADER_LIMIT:
        raise ProtocolError
    try:
        data = json.loads(
            (await reader.readexactly(size)).decode("ascii"), object_pairs_hook=_unique
        )
    except ValueError, RecursionError:
        raise ProtocolError from None
    if (
        not isinstance(data, dict)
        or set(data) != keys | {"v"}
        or type(data["v"]) is not int
        or data["v"] not in versions
    ):
        raise ProtocolError
    return data


def _integer(value: object, low: int, high: int) -> int:
    if type(value) is not int or not low <= value <= high:
        raise ProtocolError
    return value


def _identity(value: object) -> UUID:
    if not isinstance(value, str) or len(value) != 32:
        raise ProtocolError
    try:
        identity = UUID(hex=value)
    except ValueError:
        raise ProtocolError from None
    if identity.hex != value:
        raise ProtocolError
    return identity


def _url(value: object) -> str:
    if not isinstance(value, str) or not 0 < len(value) <= MAX_URL_LENGTH or not value.isascii():
        raise ProtocolError
    return value


@dataclass(frozen=True, slots=True)
class Request:
    execution_id: UUID
    boundary_id: UUID
    url: str = field(repr=False)
    hosts: tuple[str, ...]
    max_bytes: int
    deadline_ms: int
    signed_vimeo: bool = False

    def encode(self) -> bytes:
        return _encode(
            {
                "v": 2 if self.signed_vimeo else 1,
                "id": self.execution_id.hex,
                "boundary": self.boundary_id.hex,
                "url": self.url,
                "hosts": self.hosts,
                "limit": self.max_bytes,
                "deadline": self.deadline_ms,
            }
        )

    @classmethod
    async def read(cls, reader: asyncio.StreamReader) -> Request:
        data = await _read(reader, {"id", "boundary", "url", "hosts", "limit", "deadline"}, (1, 2))
        hosts = data["hosts"]
        if not isinstance(hosts, list) or not 1 <= len(hosts) <= 4:
            raise ProtocolError
        clean: list[str] = []
        for host in hosts:
            if not isinstance(host, str) or normalize_hostname(host) != host or host in clean:
                raise ProtocolError
            clean.append(host)
        now_ms = int(asyncio.get_running_loop().time() * 1000)
        return cls(
            _identity(data["id"]),
            _identity(data["boundary"]),
            _url(data["url"]),
            tuple(clean),
            _integer(data["limit"], 1, MAX_INPUT_BYTES),
            _integer(data["deadline"], now_ms + 1, now_ms + MAX_SECONDS * 1000),
            data["v"] == 2,
        )


class Status(StrEnum):
    OK = "ok"
    REJECTED = "rejected"


@dataclass(frozen=True, slots=True)
class Result:
    status: Status
    size: int = 0
    url: str | None = field(default=None, repr=False)

    def encode(self, request: Request) -> bytes:
        return _encode(
            {
                "v": 1,
                "id": request.execution_id.hex,
                "status": self.status,
                "size": self.size,
                "url": self.url,
            }
        )

    @classmethod
    async def read(cls, reader: asyncio.StreamReader, request: Request) -> Result:
        data = await _read(reader, {"id", "status", "size", "url"})
        if data["id"] != request.execution_id.hex or not isinstance(data["status"], str):
            raise ProtocolError
        try:
            status = Status(data["status"])
        except ValueError:
            raise ProtocolError from None
        if status == Status.OK:
            return cls(status, _integer(data["size"], 1, request.max_bytes), _url(data["url"]))
        if data["url"] is not None:
            raise ProtocolError
        return cls(status, _integer(data["size"], 0, 0))
