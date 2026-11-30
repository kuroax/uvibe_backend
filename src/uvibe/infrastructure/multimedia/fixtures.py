"""Open only the immutable, packaged fixtures accepted by the local workload."""

import os
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from uvibe.features.conversions.application import ProcessingFailed
from uvibe.features.conversions.domain import Failure, Fixture
from uvibe.infrastructure.multimedia.protocol import MAX_INPUT_BYTES

FIXTURES = Path("/opt/uvibe/fixtures")
FIXTURE_FILE = {
    Fixture.AV_MP4: "av-mp4.mp4",
    Fixture.VIDEO_MP4: "video-mp4.mp4",
    Fixture.AV_MKV: "av-mkv.mkv",
    Fixture.TONE_WAV: "tone-wav.wav",
}


@contextmanager
def open_fixture(fixture: Fixture) -> Iterator[int]:
    if not isinstance(fixture, Fixture):
        raise ProcessingFailed(Failure.UNSUPPORTED)
    try:
        directory = os.open(FIXTURES, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except OSError:
        raise ProcessingFailed(Failure.PROCESS) from None
    try:
        info = os.fstat(directory)
        if (
            info.st_uid != 0
            or info.st_mode & 0o222
            or not os.fstatvfs(directory).f_flag & os.ST_RDONLY
        ):
            raise ProcessingFailed(Failure.PROCESS)
        try:
            fd = os.open(
                FIXTURE_FILE[fixture], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
            )
        except OSError:
            raise ProcessingFailed(Failure.PROCESS) from None
        try:
            info = os.fstat(fd)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != 0
                or info.st_mode & 0o222
                or not os.fstatvfs(fd).f_flag & os.ST_RDONLY
                or not 0 < info.st_size <= MAX_INPUT_BYTES
            ):
                raise ProcessingFailed(Failure.PROCESS)
            yield fd
        finally:
            os.close(fd)
    finally:
        os.close(directory)
