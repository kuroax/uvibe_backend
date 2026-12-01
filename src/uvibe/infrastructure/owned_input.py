"""Pin a reviewed regular file in an operator-private Linux input directory."""

import os
import stat
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO

from uvibe.features.media_sources.coordinator import InvalidQuarantineInput
from uvibe.filesystem import OPEN_READ, directory_fd


def _snapshot(info: os.stat_result) -> tuple[int, ...]:
    return (
        info.st_dev,
        info.st_ino,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
        info.st_nlink,
        info.st_mode,
        info.st_uid,
    )


@contextmanager
def reviewed_input(directory: Path, name: str, expected_size: int) -> Iterator[BinaryIO]:
    if sys.platform != "linux":
        raise InvalidQuarantineInput
    if not directory.is_absolute() or name in ("", ".", "..") or "/" in name:
        raise InvalidQuarantineInput
    with directory_fd(directory) as parent:
        info = os.fstat(parent)
        if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise InvalidQuarantineInput

        # O_PATH takes an inode reference without opening a device, FIFO or symlink target.
        pinned = os.open(name, os.O_PATH | os.O_NOFOLLOW, dir_fd=parent)
        try:
            info = os.fstat(pinned)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.geteuid()
                or info.st_nlink != 1
                or info.st_size != expected_size
                or info.st_mode & 0o022
            ):
                raise InvalidQuarantineInput
            approved_inode = _snapshot(info)
            # This procfs link names the descriptor pinned above, not the supplied path.
            flags = OPEN_READ & ~os.O_NOFOLLOW
            with os.fdopen(os.open(f"/proc/self/fd/{pinned}", flags), "rb", buffering=0) as source:
                if _snapshot(os.fstat(source.fileno())) != approved_inode:
                    raise InvalidQuarantineInput
                yield source
                if (
                    _snapshot(os.fstat(source.fileno())) != approved_inode
                    or _snapshot(os.stat(name, dir_fd=parent, follow_symlinks=False))
                    != approved_inode
                ):
                    raise InvalidQuarantineInput
        finally:
            os.close(pinned)
