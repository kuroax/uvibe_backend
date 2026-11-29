"""Private local objects on one filesystem shared by publisher and cleanup."""

import hashlib
import os
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from errno import ENOSPC
from fcntl import LOCK_EX, LOCK_NB, LOCK_SH, flock
from pathlib import Path
from typing import BinaryIO
from uuid import UUID

from uvibe.features.artifacts.application import (
    MAX_ARTIFACT_BYTES,
    MAX_RESERVATIONS,
    Artifact,
    ArtifactInUse,
    InvalidArtifact,
    StorageSpace,
    chunks,
)

OPEN_READ = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
OPEN_NEW = os.O_WRONLY | os.O_NOFOLLOW | os.O_CREAT | os.O_EXCL
OPEN_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


@contextmanager
def directory_fd(path: Path | str, parent: int | None = None) -> Iterator[int]:
    fd = os.open(path, OPEN_DIRECTORY, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


def validate(stream: BinaryIO, artifact: Artifact, copy: BinaryIO | None = None) -> None:
    metadata = os.fstat(stream.fileno())
    if (
        not stat.S_ISREG(metadata.st_mode)
        or metadata.st_size != artifact.size
        or not 0 < artifact.size <= MAX_ARTIFACT_BYTES
    ):
        raise InvalidArtifact
    digest = hashlib.sha256()
    received = 0
    for chunk in chunks(stream):
        received += len(chunk)
        if received > artifact.size:
            raise InvalidArtifact
        digest.update(chunk)
        if copy is not None:
            copy.write(chunk)
    if received != artifact.size or digest.hexdigest() != artifact.sha256:
        raise InvalidArtifact


@dataclass(frozen=True)
class PrivateStorage:
    root: Path

    @property
    def staging(self) -> Path:
        return self.root / "staging"

    @property
    def objects(self) -> Path:
        return self.root / "objects"

    def initialize(self) -> None:
        root_info = self.root.lstat()
        if (
            not stat.S_ISDIR(root_info.st_mode)
            or root_info.st_uid != 0
            or root_info.st_mode & 0o022
        ):
            raise PermissionError("unexpected storage root permissions")
        for directory, mode, gid in ((self.staging, 0o700, None), (self.objects, 0o750, 10001)):
            directory.mkdir(mode=mode, exist_ok=True)
            info = directory.lstat()
            if (
                not stat.S_ISDIR(info.st_mode)
                or stat.S_IMODE(info.st_mode) != mode
                or info.st_uid != 0
                or (gid is not None and info.st_gid != gid)
            ):
                raise PermissionError("unexpected private storage permissions")
        with directory_fd(self.root) as root:
            with directory_fd("staging", root) as staging, directory_fd("objects", root) as objects:
                if os.fstat(staging).st_dev != root_info.st_dev or (
                    os.fstat(objects).st_dev != root_info.st_dev
                ):
                    raise OSError("staging and published storage must share a filesystem")
            os.fsync(root)

    def space(self) -> StorageSpace:
        with directory_fd(self.root) as root:
            volume = os.fstatvfs(root)
            return StorageSpace(
                volume.f_bavail * volume.f_frsize, volume.f_favail if volume.f_files else None
            )

    def require_space(self, size: int, entries: int, headroom: int) -> None:
        if not self.space().can_allocate(headroom + size, entries):
            raise OSError(ENOSPC, "storage headroom exhausted")

    @contextmanager
    def location(self, *, staged: bool) -> Iterator[int]:
        with directory_fd(self.root) as root:
            with directory_fd("staging" if staged else "objects", root) as parent:
                yield parent

    def stage(self, artifact_id: UUID) -> Path:
        return self.staging / artifact_id.hex

    def object_path(self, artifact_id: UUID) -> Path:
        return self.objects / artifact_id.hex

    @contextmanager
    def output(self, artifact_id: UUID) -> Iterator[int]:
        with self.location(staged=True) as staging:
            os.mkdir(artifact_id.hex, mode=0o700, dir_fd=staging)
            with directory_fd(artifact_id.hex, staging) as stage:
                fd = os.open("output", OPEN_NEW, 0o600, dir_fd=stage)
                try:
                    yield fd
                finally:
                    os.close(fd)

    @contextmanager
    def candidate(self, artifact_id: UUID) -> Iterator[BinaryIO]:
        with self.location(staged=True) as staging, directory_fd(artifact_id.hex, staging) as stage:
            with os.fdopen(os.open("output", OPEN_READ, dir_fd=stage), "rb") as source:
                if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
                    raise InvalidArtifact
                yield source

    def prepare(self, artifact: Artifact) -> None:
        with self.location(staged=True) as staging, directory_fd(artifact.id.hex, staging) as stage:
            with (
                os.fdopen(os.open("output", OPEN_READ, dir_fd=stage), "rb") as source,
                os.fdopen(os.open("verified", OPEN_NEW, 0o440, dir_fd=stage), "wb") as target,
            ):
                validate(source, artifact, target)
                target.flush()
                os.fsync(target.fileno())
            os.fsync(stage)
            os.fsync(staging)

    def install(self, artifact_id: UUID) -> None:
        with (
            self.location(staged=True) as staging,
            directory_fd(artifact_id.hex, staging) as stage,
            self.location(staged=False) as objects,
        ):
            with os.fdopen(os.open("verified", OPEN_READ, dir_fd=stage), "rb") as source:
                if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
                    raise InvalidArtifact
                os.link(
                    "verified",
                    artifact_id.hex,
                    src_dir_fd=stage,
                    dst_dir_fd=objects,
                    follow_symlinks=False,
                )
                os.fsync(source.fileno())
            os.fsync(objects)

    def open_result(self, artifact: Artifact) -> BinaryIO:
        try:
            with self.location(staged=False) as objects:
                reader = os.fdopen(os.open(artifact.id.hex, OPEN_READ, dir_fd=objects), "rb")
            try:
                flock(reader.fileno(), LOCK_SH | LOCK_NB)
                validate(reader, artifact)
                reader.seek(0)
            except BaseException:
                reader.close()
                raise
        except OSError as exc:
            raise InvalidArtifact from exc
        return reader

    def cleanup(self, artifact_id: UUID, visible: bool) -> None:
        with self.location(staged=True) as staging:
            with missing_entry(), directory_fd(artifact_id.hex, staging) as stage:
                for filename in ("output", "verified"):
                    with missing_entry():
                        os.unlink(filename, dir_fd=stage)
                os.fsync(stage)
            with missing_entry():
                os.rmdir(artifact_id.hex, dir_fd=staging)
            os.fsync(staging)
        if not visible:
            self.delete(artifact_id)

    def delete(self, artifact_id: UUID) -> None:
        with self.location(staged=False) as objects:
            with missing_entry():
                with os.fdopen(os.open(artifact_id.hex, OPEN_READ, dir_fd=objects), "rb") as obj:
                    info = os.fstat(obj.fileno())
                    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                        raise InvalidArtifact
                    try:
                        flock(obj.fileno(), LOCK_EX | LOCK_NB)
                    except BlockingIOError as exc:
                        raise ArtifactInUse from exc
                    os.unlink(artifact_id.hex, dir_fd=objects)
            # This also makes a prior interrupted unlink durable before releasing capacity.
            os.fsync(objects)

    def has_entry(self, artifact_id: UUID, *, staged: bool) -> bool:
        with self.location(staged=staged) as parent, missing_entry():
            os.stat(artifact_id.hex, dir_fd=parent, follow_symlinks=False)
            return True
        return False

    def inventory(self) -> tuple[set[UUID], set[UUID]]:
        staged: set[UUID] = set()
        objects: set[UUID] = set()
        for is_stage, ids in ((True, staged), (False, objects)):
            with self.location(staged=is_stage) as parent, os.scandir(parent) as entries:
                for index, entry in enumerate(entries):
                    if index >= MAX_RESERVATIONS:
                        raise InvalidArtifact
                    with missing_entry():
                        ids.add(self.inventory_entry(entry, parent, staged=is_stage))
        return staged, objects

    def inventory_entry(self, entry: os.DirEntry[str], parent: int, *, staged: bool) -> UUID:
        try:
            artifact_id = UUID(hex=entry.name)
        except ValueError as exc:
            raise InvalidArtifact from exc
        if artifact_id.hex != entry.name:
            raise InvalidArtifact
        if staged:
            with directory_fd(entry.name, parent) as stage, os.scandir(stage) as children:
                for child in children:
                    with missing_entry():
                        if child.name not in {"output", "verified"}:
                            raise InvalidArtifact
                        self.check_inventory_file(child)
        else:
            self.check_inventory_file(entry)
        return artifact_id

    @staticmethod
    def check_inventory_file(entry: os.DirEntry[str]) -> None:
        info = entry.stat(follow_symlinks=False)
        if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_ARTIFACT_BYTES:
            raise InvalidArtifact


@contextmanager
def missing_entry() -> Iterator[None]:
    try:
        yield
    except FileNotFoundError:
        pass
