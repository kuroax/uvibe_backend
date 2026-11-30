"""Run the native executables in the installed, disposable worker verification image."""

import asyncio
import errno
import json
import os
import sys
import time
from pathlib import Path
from uuid import uuid4

import pytest

from uvibe.features.artifacts.application import MAX_ARTIFACT_BYTES
from uvibe.features.artifacts.storage import PrivateStorage
from uvibe.features.conversions.application import ProcessingFailed
from uvibe.features.conversions.domain import (
    Attempt,
    Dispatch,
    Failure,
    Fixture,
    MediaRequest,
    Operation,
)
from uvibe.features.conversions.media import Container, MediaInspectionError, plan_media
from uvibe.features.conversions.processing import TrustedProcessor
from uvibe.infrastructure.multimedia import ffmpeg
from uvibe.infrastructure.multimedia.ffmpeg import (
    FFMPEG,
    FFPROBE,
    PROBE_OUTPUT_BYTES,
    FFmpeg,
    execute,
    input_options,
)
from uvibe.infrastructure.multimedia.fixtures import open_fixture
from uvibe.infrastructure.processes import supervise_command

pytestmark = pytest.mark.skipif(
    os.getenv("UVIBE_DB_TESTS") != "1", reason="requires the Linux worker verification image"
)


async def owned() -> bool:
    return True


def test_native_probe_bounds_and_restrictions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def run() -> None:
        deadline = time.monotonic() + 8
        with open_fixture(Fixture.AV_MKV) as fd:
            inspected = await FFmpeg().inspect(fd, Container.MKV, owned, deadline)
            assert inspected and inspected.container == Container.MKV
            assert len(inspected.streams) == 2
            os.lseek(fd, 0, os.SEEK_SET)
            limited = await execute(
                FFPROBE,
                (*input_options(fd, Container.MKV), "-show_packets", "-of", "json"),
                (fd,),
                owned,
                deadline,
            )
            assert limited and limited.returncode == 0 and limited.stdout_truncated
            assert len(limited.stdout) == PROBE_OUTPUT_BYTES
            os.lseek(fd, 0, os.SEEK_SET)
            with pytest.raises(MediaInspectionError):
                await FFmpeg().inspect(fd, Container.WAV, owned, deadline)
            os.lseek(fd, 0, os.SEEK_SET)
            disallowed_format = await execute(
                FFPROBE,
                (
                    "-protocol_whitelist",
                    "fd",
                    "-format_whitelist",
                    "wav",
                    "-fd",
                    str(fd),
                    "-i",
                    "fd:",
                ),
                (fd,),
                owned,
                deadline,
            )
            assert disallowed_format and disallowed_format.returncode
            assert b"Format not on whitelist" in disallowed_format.stderr

        for source in ("/opt/uvibe/fixtures/tone-wav.wav", "http://127.0.0.1:9/media.wav"):
            denied = await execute(
                FFPROBE,
                ("-protocol_whitelist", "fd", "-i", source),
                (),
                owned,
                deadline,
            )
            assert denied and denied.returncode and b"not on whitelist" in denied.stderr
        destination = tmp_path / "bounded-output"
        plan = plan_media(MediaRequest(Operation.REMUX_MP4, Fixture.AV_MKV), inspected)
        with (
            open_fixture(Fixture.AV_MKV) as fd,
            destination.open("xb") as output,
            monkeypatch.context() as patch,
        ):
            # Repeat the same synthetic input to exceed the real 64 KiB cap.
            patch.setattr(
                ffmpeg, "input_options", lambda *args: ("-stream_loop", "2", *input_options(*args))
            )
            with pytest.raises(ProcessingFailed) as error:
                await FFmpeg().convert(fd, output.fileno(), plan, owned, deadline)
            assert error.value.failure == Failure.RESOURCE
        assert destination.stat().st_size == MAX_ARTIFACT_BYTES

        with open_fixture(Fixture.AV_MKV) as fd:
            with pytest.raises(ProcessingFailed) as timed:
                await execute(
                    FFMPEG,
                    (
                        "-nostdin",
                        "-re",
                        *input_options(fd, Container.MKV),
                        "-map",
                        "0",
                        "-f",
                        "null",
                        "-",
                    ),
                    (fd,),
                    owned,
                    time.monotonic() + 0.7,
                )
            assert timed.value.failure == Failure.DEADLINE

    asyncio.run(run())


def test_partial_native_output_never_reaches_protected_copy(tmp_path: Path) -> None:
    class InterruptedOutput(FFmpeg):
        async def convert(self, source, target, plan, checkpoint, deadline):
            completed = await super().convert(source, target, plan, checkpoint, deadline)
            assert completed
            os.ftruncate(target, 1024)
            return completed

    async def run() -> None:
        storage = PrivateStorage(tmp_path)
        storage.initialize()
        processor = TrustedProcessor(storage, 8, 0, InterruptedOutput(), open_fixture)
        request = MediaRequest(Operation.REMUX_MP4, Fixture.AV_MKV)
        attempt = Attempt(Dispatch(uuid4(), 1, 1), uuid4(), uuid4(), request)
        with pytest.raises(ProcessingFailed) as error:
            await processor.prepare(attempt, owned)
        assert error.value.failure == Failure.INTEGRITY
        assert sorted(p.name for p in storage.stage(attempt.artifact_id).iterdir()) == ["output"]
        assert not storage.object_path(attempt.artifact_id).exists()

    asyncio.run(run())


def test_native_launcher_filters_socket_creation_and_has_private_credentials(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    probe = """
import json, os, socket, sys
from uvibe.infrastructure.multimedia.launcher import deny_socket_creation
deny_socket_creation()
def result(call):
    try:
        call()
    except OSError as error:
        return error.errno
    raise AssertionError('access was granted')
status = dict(line.strip().split(':', 1) for line in open('/proc/self/status') if ':' in line)
print(json.dumps({
    'socket': result(socket.socket), 'socketpair': result(socket.socketpair),
    'artifact': result(lambda: os.listdir('/state/objects')),
    'parent_env': result(lambda: open(f'/proc/{os.getppid()}/environ')),
    'uid': os.getuid(), 'groups': os.getgroups(), 'env': dict(os.environ),
    'caps': int(status['CapEff'], 16), 'seccomp': int(status['Seccomp']),
    'no_new_privileges': int(status['NoNewPrivs']),
    'pipe': list(os.listdir('/proc/self/fd')),
}))
"""
    monkeypatch.setenv("UVIBE_MULTIMEDIA_CREDENTIAL_PROBE", "unused")

    async def run() -> None:
        with (tmp_path / "fd").open("xb") as output:
            observed = await supervise_command(
                (sys.executable, "-I", "-c", probe), (output.fileno(),), owned, 3
            )
        assert observed.returncode == 0, observed.stderr
        data = json.loads(observed.stdout)
        assert data["env"] == {"LANG": "C.UTF-8"}
        assert data["uid"] == 10002 and data["groups"] == [] and data["caps"] == 0
        assert data["socket"] == data["socketpair"] == errno.EPERM
        assert data["artifact"] == data["parent_env"] == errno.EACCES
        assert (data["no_new_privileges"], data["seccomp"]) == (1, 2)
        assert len(data["pipe"]) == 5  # stdio, one approved descriptor, and the fd listing

    asyncio.run(run())
