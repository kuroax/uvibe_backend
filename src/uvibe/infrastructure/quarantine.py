"""Private local inputs. Each acquisition owns a separate, exclusive object directory."""

import hashlib
import os
import stat
from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from fcntl import LOCK_EX, LOCK_NB, LOCK_SH, flock
from pathlib import Path
from typing import BinaryIO
from uuid import UUID, uuid4

from uvibe.features.media_sources.acquisition import ReceivedBytes
from uvibe.features.media_sources.coordinator import InvalidQuarantineInput, QuarantineBusy
from uvibe.features.media_sources.scoped import MAX_INPUT_BYTES, SealedInput
from uvibe.filesystem import OPEN_NEW, OPEN_READ, directory_fd
from uvibe.pilot_media import PilotProcessingProfile

_INPUT = "input"
_BOUNDARY = "boundary"
_CHUNK = 8192


def _copy_verified(
    source: BinaryIO, size: int, sha256: str, target: BinaryIO | None = None
) -> None:
    digest = hashlib.sha256()
    remaining = size
    while remaining:
        chunk = source.read(min(remaining, _CHUNK))
        if not chunk or len(chunk) > remaining:
            raise InvalidQuarantineInput
        remaining -= len(chunk)
        digest.update(chunk)
        if target is not None and target.write(chunk) != len(chunk):
            raise InvalidQuarantineInput
    if source.read(1) or digest.hexdigest() != sha256:
        raise InvalidQuarantineInput


@dataclass(frozen=True, slots=True)
class LocalQuarantine:
    root: Path
    processing_profile: PilotProcessingProfile | None = None

    def provision(self) -> None:
        """Create a new boundary at a trusted, pre-existing parent directory."""
        self.root.mkdir(mode=0o700)
        with directory_fd(self.root) as root:
            with os.fdopen(os.open(_BOUNDARY, OPEN_NEW, 0o400, dir_fd=root), "wb") as marker:
                marker.write(uuid4().bytes)
                marker.flush()
                os.fsync(marker.fileno())
            os.fsync(root)
        with directory_fd(self.root.parent) as parent:
            os.fsync(parent)

    @contextmanager
    def access(self, *, exclusive: bool = False) -> Iterator[LocalInputs]:
        with directory_fd(self.root) as root:
            self._private_directory(root)
            try:
                flock(root, (LOCK_EX if exclusive else LOCK_SH) | LOCK_NB)
            except BlockingIOError:
                raise QuarantineBusy from None
            with os.fdopen(os.open(_BOUNDARY, OPEN_READ, dir_fd=root), "rb") as marker:
                info = os.fstat(marker.fileno())
                LocalInputs._file(info)
                if info.st_size != 16 or stat.S_IMODE(info.st_mode) != 0o400:
                    raise InvalidQuarantineInput
                boundary_id = UUID(bytes=marker.read(16))
            input_limit = (
                self.processing_profile.limits.input_bytes
                if self.processing_profile is not None
                else MAX_INPUT_BYTES
            )
            yield LocalInputs(root, boundary_id, input_limit)

    @staticmethod
    def _private_directory(fd: int) -> None:
        metadata = os.fstat(fd)
        if stat.S_IMODE(metadata.st_mode) != 0o700 or metadata.st_uid != os.geteuid():
            raise InvalidQuarantineInput


@dataclass(frozen=True, slots=True)
class LocalInputs:
    root: int
    boundary_id: UUID
    input_limit: int = MAX_INPUT_BYTES

    def can_protect(self, size: int) -> bool:
        space = os.fstatvfs(self.root)
        return 0 < size <= self.input_limit and (
            space.f_bavail * space.f_frsize >= size + 1024**2 and space.f_favail >= 4
        )

    @contextmanager
    def _directory(self, object_id: UUID) -> Iterator[int]:
        with directory_fd(object_id.hex, self.root) as directory:
            LocalQuarantine._private_directory(directory)
            if os.fstat(directory).st_dev != os.fstat(self.root).st_dev:
                raise InvalidQuarantineInput
            yield directory

    @staticmethod
    def _file(info: os.stat_result) -> None:
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.geteuid():
            raise InvalidQuarantineInput

    def protect(self, object_id: UUID, received: ReceivedBytes, max_bytes: int) -> None:
        if not 0 < received.size <= min(max_bytes, MAX_INPUT_BYTES):
            raise InvalidQuarantineInput
        with self._create(object_id) as target:
            _copy_verified(received.stream, received.size, received.sha256, target)

    async def protect_import(
        self, object_id: UUID, chunks: AsyncIterator[bytes], size: int, sha256: str
    ) -> tuple[int, str]:
        if not 0 < size <= self.input_limit:
            raise InvalidQuarantineInput
        digest = hashlib.sha256()
        total = 0
        with self._create(object_id) as target:
            async for chunk in chunks:
                total += len(chunk)
                if total > size or target.write(chunk) != len(chunk):
                    raise InvalidQuarantineInput
                digest.update(chunk)
            measured = digest.hexdigest()
            if total != size or measured != sha256:
                raise InvalidQuarantineInput
        return total, measured

    @contextmanager
    def _create(self, object_id: UUID) -> Iterator[BinaryIO]:
        os.mkdir(object_id.hex, mode=0o700, dir_fd=self.root)
        with self._directory(object_id) as directory:
            with os.fdopen(os.open(_INPUT, OPEN_NEW, 0o600, dir_fd=directory), "wb") as target:
                yield target
                target.flush()
                os.fchmod(target.fileno(), 0o400)
                os.fsync(target.fileno())
            os.fsync(directory)
        os.fsync(self.root)

    def verify(self, sealed: SealedInput) -> None:
        with self.open_verified(sealed):
            pass

    @contextmanager
    def open_verified(self, sealed: SealedInput) -> Iterator[int]:
        with (
            self._directory(sealed.object_id) as directory,
            os.fdopen(os.open(_INPUT, OPEN_READ, dir_fd=directory), "rb") as source,
        ):
            info = os.fstat(source.fileno())
            self._file(info)
            if (
                stat.S_IMODE(info.st_mode) != 0o400
                or not 0 < info.st_size == sealed.size <= self.input_limit
            ):
                raise InvalidQuarantineInput
            _copy_verified(source, sealed.size, sealed.sha256)
            source.seek(0)
            yield source.fileno()

    def delete(self, object_id: UUID) -> None:
        # Also synchronize absence after a crash between unlink and ledger settlement.
        try:
            with self._directory(object_id) as directory:
                try:
                    self._file(os.stat(_INPUT, dir_fd=directory, follow_symlinks=False))
                except FileNotFoundError:
                    pass
                else:
                    os.unlink(_INPUT, dir_fd=directory)
                os.fsync(directory)
            os.rmdir(object_id.hex, dir_fd=self.root)
        except FileNotFoundError:
            pass
        os.fsync(self.root)
