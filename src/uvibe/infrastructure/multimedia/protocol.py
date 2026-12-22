"""Versioned local wire contract. A connection carries one request and one receipt."""

import asyncio
import json
import socket
import struct
from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

from uvibe.features.artifacts.application import MAX_ARTIFACT_BYTES
from uvibe.features.conversions.domain import Operation
from uvibe.features.conversions.media import INPUT_FORMAT, Container, MediaPlan
from uvibe.pilot_media import PilotProcessingProfile

SOCKET_PATH = "/run/uvibe-media/executor.sock"
WORKER_PEER = (0, 10001)
EXECUTOR_PEER = (10003, 10001)
VERSION = 1
ADMITTED = b"\x01"
UPLOADED = b"\x02"
HEADER_BYTES = 512
MAX_INPUT_BYTES = 64 * 1024
PROBE_OUTPUT_BYTES = 16 * 1024
CHUNK_BYTES = 8192
MAX_DEADLINE_MS = 120_000
IO_SECONDS = 2
RECEIPT_SECONDS = 6


class ProtocolError(Exception):
    pass


class Action(StrEnum):
    INSPECT = "inspect"
    CONVERT = "convert"
    DECODE = "decode"


class Status(StrEnum):
    OK = "ok"
    STOPPED = "stopped"
    INVALID_MEDIA = "invalid_media"
    INVALID_OUTPUT = "invalid_output"
    DEADLINE = "deadline"
    RESOURCE = "resource"
    PROCESS = "process"


@dataclass(frozen=True)
class Profile:
    operation: Operation
    audio: int
    video: int | None

    @property
    def target(self) -> Container:
        return Container.MP3 if self.video is None else Container.MP4

    @classmethod
    def from_plan(cls, plan: MediaPlan) -> Profile:
        return cls(
            plan.operation, plan.audio.index, None if plan.video is None else plan.video.index
        )

    @classmethod
    def parse(cls, operation: object, audio: object, video: object) -> Profile:
        selected = Operation(wire_string(operation))
        audio = bounded_int(audio, 0, 31)
        if selected in {Operation.EXTRACT_MP3, Operation.WAV_TO_MP3}:
            if video is not None:
                raise ProtocolError
            return cls(selected, audio, None)
        video = bounded_int(video, 0, 31)
        if video == audio:
            raise ProtocolError
        return cls(selected, audio, video)


def wire_string(value: object) -> str:
    if not isinstance(value, str):
        raise ProtocolError
    return value


def bounded_int(value: object, low: int, high: int) -> int:
    if type(value) is not int or not low <= value <= high:
        raise ProtocolError
    return value


def input_limit(
    action: Action,
    container: Container,
    *,
    processing_profile: PilotProcessingProfile | None,
    mp3_validation_bytes: int | None,
) -> int:
    if processing_profile is not None:
        if mp3_validation_bytes is not None:
            raise ProtocolError
        limits = processing_profile.limits
        if container == Container.WEBM and action in {Action.INSPECT, Action.CONVERT}:
            return limits.input_bytes
        if container == Container.MP3 and action in {Action.INSPECT, Action.DECODE}:
            return limits.output_bytes
        raise ProtocolError
    if mp3_validation_bytes is not None:
        if container != Container.MP3 or action == Action.CONVERT:
            raise ProtocolError
        return mp3_validation_bytes
    return MAX_INPUT_BYTES


@dataclass(frozen=True)
class Request:
    identity: str
    action: Action
    container: Container
    size: int
    budget_ms: int
    profile: Profile | None = None
    processing_profile: PilotProcessingProfile | None = None

    @property
    def output_limit(self) -> int:
        if self.processing_profile is not None:
            return self.processing_profile.limits.output_bytes
        return MAX_ARTIFACT_BYTES

    def header(self) -> bytes:
        fields: dict[str, object] = {
            "v": VERSION,
            "id": self.identity,
            "action": self.action,
            "format": self.container,
            "size": self.size,
            "budget_ms": self.budget_ms,
        }
        if self.profile:
            fields.update(
                profile=self.profile.operation, audio=self.profile.audio, video=self.profile.video
            )
        if self.processing_profile is not None:
            fields["processing_profile"] = self.processing_profile.value
        return frame(fields)

    @classmethod
    async def read(
        cls,
        reader: asyncio.StreamReader,
        *,
        mp3_validation_bytes: int | None = None,
        processing_profile: PilotProcessingProfile | None = None,
    ) -> Request:
        data = await read_header(reader)
        base = {"v", "id", "action", "format", "size", "budget_ms"}
        try:
            identity = data["id"]
            if not isinstance(identity, str) or UUID(hex=identity).hex != identity:
                raise ProtocolError
            action = Action(wire_string(data["action"]))
            container = Container(wire_string(data["format"]))
            if (
                processing_profile == PilotProcessingProfile.LOCAL_WEBM_4S
                and "processing_profile" not in data
            ):
                if container == Container.WEBM:
                    raise ProtocolError
                processing_profile = None
            if processing_profile is not None:
                base.add("processing_profile")
                if data.get("processing_profile") != processing_profile.value:
                    raise ProtocolError
            size_limit = input_limit(
                action,
                container,
                processing_profile=processing_profile,
                mp3_validation_bytes=mp3_validation_bytes,
            )
            if action == Action.CONVERT:
                if set(data) != base | {"profile", "audio", "video"}:
                    raise ProtocolError
                profile = Profile.parse(data["profile"], data["audio"], data["video"])
                if container != INPUT_FORMAT[profile.operation] and (
                    container != Container.WEBM or profile.operation != Operation.EXTRACT_MP3
                ):
                    raise ProtocolError
            else:
                profile = None
                allowed = OUTPUT_CONTAINERS if action == Action.DECODE else INSPECTION_CONTAINERS
                if set(data) != base or container not in allowed:
                    raise ProtocolError
            return cls(
                identity,
                action,
                container,
                bounded_int(data["size"], 1, size_limit),
                bounded_int(data["budget_ms"], 1, MAX_DEADLINE_MS),
                profile,
                processing_profile,
            )
        except KeyError, ValueError:
            raise ProtocolError from None


OUTPUT_CONTAINERS = {Container.MP3, Container.MP4}
INSPECTION_CONTAINERS = OUTPUT_CONTAINERS | {Container.MKV, Container.WAV, Container.WEBM}


@dataclass(frozen=True)
class Receipt:
    status: Status
    size: int = 0

    def header(self, request: Request) -> bytes:
        return frame(
            {"v": VERSION, "id": request.identity, "status": self.status, "size": self.size}
        )

    @classmethod
    async def read(cls, reader: asyncio.StreamReader, request: Request) -> Receipt:
        data = await read_header(reader)
        if set(data) != {"v", "id", "status", "size"} or data["id"] != request.identity:
            raise ProtocolError
        try:
            status = Status(wire_string(data["status"]))
        except ValueError:
            raise ProtocolError from None
        if (status == Status.INVALID_MEDIA and request.action != Action.INSPECT) or (
            status == Status.INVALID_OUTPUT and request.action == Action.INSPECT
        ):
            raise ProtocolError
        if status == Status.OK:
            limit = request.output_limit if request.action == Action.CONVERT else PROBE_OUTPUT_BYTES
            size = bounded_int(data["size"], 1, limit)
        else:
            size = bounded_int(data["size"], 0, 0)
        return cls(status, size)


def peer_identity(writer: asyncio.StreamWriter) -> tuple[int, int]:
    option = getattr(socket, "SO_PEERCRED", None)
    if option is None:
        raise ProtocolError
    sock = writer.get_extra_info("socket")
    credentials = struct.Struct("=iII")
    # PID may be 0 when the peer is outside our PID namespace.
    _, uid, gid = credentials.unpack(sock.getsockopt(socket.SOL_SOCKET, option, credentials.size))
    return uid, gid


def frame(fields: dict[str, object]) -> bytes:
    body = json.dumps(fields, separators=(",", ":"), allow_nan=False).encode("ascii")
    if not 0 < len(body) <= HEADER_BYTES:
        raise ProtocolError
    return struct.pack("!H", len(body)) + body


def unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ProtocolError
    return fields


def reject_constant(value: str) -> None:
    raise ProtocolError


async def read_header(reader: asyncio.StreamReader) -> dict[str, object]:
    (size,) = struct.unpack("!H", await reader.readexactly(2))
    if not 0 < size <= HEADER_BYTES:
        raise ProtocolError
    try:
        data = json.loads(
            (await reader.readexactly(size)).decode("ascii"),
            object_pairs_hook=unique_fields,
            parse_constant=reject_constant,
        )
    except ValueError, RecursionError:
        raise ProtocolError from None
    if not isinstance(data, dict) or bounded_int(data.get("v"), VERSION, VERSION) != VERSION:
        raise ProtocolError
    return data


async def read_chunk(reader: asyncio.StreamReader, remaining: int) -> bytes:
    return await reader.readexactly(min(CHUNK_BYTES, remaining))
