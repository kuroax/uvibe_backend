"""POSIX descriptor-relative primitives for private local storage."""

import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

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
