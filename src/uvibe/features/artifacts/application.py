"""Public artifact metadata, integrity policy, and storage contract."""

from collections.abc import Iterator
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import BinaryIO, Protocol
from uuid import UUID

MAX_ARTIFACT_BYTES = 64 * 1024
ATTEMPT_BYTES = 2 * MAX_ARTIFACT_BYTES
MAX_RESERVATIONS = 4096


@dataclass(frozen=True)
class Artifact:
    id: UUID
    size: int
    sha256: str


class InvalidArtifact(Exception):
    """The candidate or committed object could not be validated."""


class ArtifactInUse(Exception):
    """An authorized reader still holds the published inode."""


@dataclass(frozen=True)
class StorageSpace:
    available_bytes: int
    available_inodes: int | None

    def can_allocate(self, size: int, entries: int) -> bool:
        return self.available_bytes >= size and (
            self.available_inodes is None or self.available_inodes >= entries
        )


class ArtifactStorage(Protocol):
    def require_space(self, size: int, entries: int, headroom: int) -> None: ...
    def output(self, artifact_id: UUID) -> AbstractContextManager[int]: ...
    def candidate(self, artifact_id: UUID) -> AbstractContextManager[BinaryIO]: ...
    def prepare(self, artifact: Artifact) -> None: ...
    def install(self, artifact_id: UUID) -> None: ...
    def open_result(self, artifact: Artifact) -> BinaryIO: ...


class StorageMaintenance(Protocol):
    def open_result(self, artifact: Artifact) -> BinaryIO: ...
    def cleanup(self, artifact_id: UUID, visible: bool) -> None: ...
    def delete(self, artifact_id: UUID) -> None: ...
    def inventory(self) -> tuple[set[UUID], set[UUID]]: ...
    def has_entry(self, artifact_id: UUID, *, staged: bool) -> bool: ...


def chunks(stream: BinaryIO) -> Iterator[bytes]:
    while chunk := stream.read(64 * 1024):
        yield chunk
