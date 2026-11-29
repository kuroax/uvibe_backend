"""Private local objects on one filesystem shared by publisher and cleanup."""

import hashlib
import os
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO
from uuid import UUID

from uvibe.features.artifacts.application import (
    MAX_ARTIFACT_BYTES,
    Artifact,
    InvalidArtifact,
    chunks,
)

OPEN_READ = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
OPEN_NEW = os.O_WRONLY | os.O_NOFOLLOW | os.O_CREAT | os.O_EXCL


def sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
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
        sync_directory(self.root)

    def stage(self, artifact_id: UUID) -> Path:
        return self.staging / artifact_id.hex

    def object_path(self, artifact_id: UUID) -> Path:
        return self.objects / artifact_id.hex

    @contextmanager
    def output(self, artifact_id: UUID) -> Iterator[int]:
        stage = self.stage(artifact_id)
        stage.mkdir(mode=0o700, exist_ok=False)
        fd = os.open(stage / "output", OPEN_NEW, 0o600)
        try:
            yield fd
        finally:
            os.close(fd)

    def prepare(self, artifact: Artifact) -> None:
        stage = self.stage(artifact.id)
        with os.fdopen(os.open(stage / "output", OPEN_READ), "rb") as source:
            with os.fdopen(os.open(stage / "verified", OPEN_NEW, 0o440), "wb") as target:
                validate(source, artifact, target)
                target.flush()
                os.fsync(target.fileno())

    def install(self, artifact_id: UUID) -> None:
        source = self.stage(artifact_id) / "verified"
        if not stat.S_ISREG(source.lstat().st_mode):
            raise InvalidArtifact
        os.link(source, self.object_path(artifact_id), follow_symlinks=False)
        sync_directory(self.objects)

    def open_result(self, artifact: Artifact) -> BinaryIO:
        try:
            reader = os.fdopen(os.open(self.object_path(artifact.id), OPEN_READ), "rb")
            try:
                validate(reader, artifact)
                reader.seek(0)
            except BaseException:
                reader.close()
                raise
        except OSError as exc:
            raise InvalidArtifact from exc
        return reader

    def cleanup(self, artifact_id: UUID, visible: bool) -> None:
        stage = self.stage(artifact_id)
        try:
            fd = os.open(stage, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except FileNotFoundError:
            pass
        else:
            try:
                for filename in ("output", "verified"):
                    try:
                        os.unlink(filename, dir_fd=fd)
                    except FileNotFoundError:
                        pass
            finally:
                os.close(fd)
            stage.rmdir()
            sync_directory(self.staging)
        if not visible:
            self.object_path(artifact_id).unlink(missing_ok=True)
            sync_directory(self.objects)
