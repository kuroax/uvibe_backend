"""Public artifact metadata, integrity policy, and storage contract."""

from collections.abc import Iterator
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import BinaryIO, Protocol
from uuid import UUID

MAX_ARTIFACT_BYTES = 64 * 1024


@dataclass(frozen=True)
class Artifact:
    id: UUID
    size: int
    sha256: str


class InvalidArtifact(Exception):
    """The candidate or committed object could not be validated."""


class ArtifactStorage(Protocol):
    def output(self, artifact_id: UUID) -> AbstractContextManager[int]: ...
    def prepare(self, artifact: Artifact) -> None: ...
    def install(self, artifact_id: UUID) -> None: ...
    def open_result(self, artifact: Artifact) -> BinaryIO: ...


def chunks(stream: BinaryIO) -> Iterator[bytes]:
    while chunk := stream.read(64 * 1024):
        yield chunk
