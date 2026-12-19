"""Single-request media execution inside the dedicated Linux container."""

import argparse
import asyncio
import ctypes
import fcntl
import logging
import os
import socket
import stat
import sys
from contextlib import suppress
from pathlib import Path
from tempfile import TemporaryFile
from time import monotonic
from typing import BinaryIO

from uvibe.features.conversions.application import ProcessingFailed
from uvibe.features.conversions.domain import Failure
from uvibe.features.conversions.media import MediaInspectionError
from uvibe.infrastructure.multimedia.ffmpeg import FFmpeg
from uvibe.infrastructure.multimedia.protocol import (
    ADMITTED,
    CHUNK_BYTES,
    EXECUTOR_PEER,
    IO_SECONDS,
    MAX_INPUT_BYTES,
    SOCKET_PATH,
    UPLOADED,
    WORKER_PEER,
    Action,
    ProtocolError,
    Receipt,
    Request,
    Status,
    peer_identity,
    read_chunk,
)
from uvibe.infrastructure.processes import abort_boundary
from uvibe.pilot_media import PilotProcessingProfile

SCRATCH = Path("/scratch")
CGROUP = Path("/sys/fs/cgroup")
KERNEL_TUNNELS = {
    "tunl0",
    "gre0",
    "gretap0",
    "erspan0",
    "ip_vti0",
    "ip6_vti0",
    "sit0",
    "ip6tnl0",
    "ip6gre0",
}
STATUS_BY_FAILURE = {
    Failure.DEADLINE: Status.DEADLINE,
    Failure.RESOURCE: Status.RESOURCE,
    Failure.INTEGRITY: Status.INVALID_OUTPUT,
}
logger = logging.getLogger(__name__)


async def send_receipt(
    writer: asyncio.StreamWriter,
    request: Request,
    receipt: Receipt,
    payload: bytes = b"",
    output: BinaryIO | None = None,
) -> None:
    async with asyncio.timeout(IO_SECONDS):
        writer.write(receipt.header(request))
        writer.write(payload)
        if output is not None and receipt.status == Status.OK:
            output.seek(0)
            remaining = receipt.size
            while remaining:
                chunk = output.read(min(CHUNK_BYTES, remaining))
                if not chunk:
                    raise OSError("incomplete scratch output")
                writer.write(chunk)
                remaining -= len(chunk)
                await writer.drain()
        await writer.drain()


async def execute_request(
    request: Request,
    source: int,
    output: BinaryIO,
    control: asyncio.Task[bytes],
    deadline: float,
    *,
    max_input_bytes: int,
) -> tuple[Receipt, bytes]:
    async def connected() -> bool:
        return not control.done()

    native = FFmpeg(request.processing_profile)
    try:
        match request.action:
            case Action.CONVERT:
                if request.profile is None:
                    raise ProtocolError
                completed = await native.encode(
                    source,
                    output.fileno(),
                    request.profile,
                    connected,
                    deadline,
                    container=request.container,
                )
                if not completed:
                    return Receipt(Status.STOPPED), b""
                size = os.fstat(output.fileno()).st_size
                status = Status.OK if 0 < size <= request.output_limit else Status.INVALID_OUTPUT
                return Receipt(status, size if status == Status.OK else 0), b""
            case Action.INSPECT:
                payload = await native.probe(
                    source, request.container, connected, deadline, max_input_bytes=max_input_bytes
                )
            case Action.DECODE:
                payload = await native.decode_progress(
                    source, request.container, connected, deadline
                )
    except ProcessingFailed as exc:
        return Receipt(STATUS_BY_FAILURE.get(exc.failure, Status.PROCESS)), b""
    except MediaInspectionError:
        return Receipt(Status.INVALID_MEDIA), b""
    if payload is None:
        return Receipt(Status.STOPPED), b""
    if not payload:
        status = Status.INVALID_MEDIA if request.action == Action.INSPECT else Status.INVALID_OUTPUT
        return Receipt(status), b""
    return Receipt(Status.OK, len(payload)), payload


async def serve_request(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    *,
    mp3_validation_bytes: int | None = None,
    processing_profile: PilotProcessingProfile | None = None,
) -> None:
    try:
        async with asyncio.timeout(IO_SECONDS):
            writer.write(ADMITTED)
            await writer.drain()
            request = await Request.read(
                reader,
                mp3_validation_bytes=mp3_validation_bytes,
                processing_profile=processing_profile,
            )
        deadline = monotonic() + request.budget_ms / 1000
        with TemporaryFile(dir=SCRATCH, buffering=0) as incoming:
            try:
                async with asyncio.timeout(min(IO_SECONDS, request.budget_ms / 1000)):
                    remaining = request.size
                    while remaining:
                        chunk = await read_chunk(reader, remaining)
                        if incoming.write(chunk) != len(chunk):
                            raise OSError("incomplete scratch write")
                        remaining -= len(chunk)
                    if await reader.readexactly(1) != UPLOADED:
                        raise ProtocolError
            except asyncio.IncompleteReadError:
                await send_receipt(writer, request, Receipt(Status.STOPPED))
                return
            except TimeoutError:
                await send_receipt(writer, request, Receipt(Status.DEADLINE))
                return
            source = os.open(f"/proc/self/fd/{incoming.fileno()}", os.O_RDONLY)
        with os.fdopen(source, "rb") as media, TemporaryFile(dir=SCRATCH, buffering=0) as output:
            control = asyncio.create_task(reader.read(1))
            try:
                receipt, payload = await execute_request(
                    request,
                    media.fileno(),
                    output,
                    control,
                    deadline,
                    max_input_bytes=mp3_validation_bytes or MAX_INPUT_BYTES,
                )
                if control.done():
                    if control.result():
                        raise ProtocolError
                    receipt, payload = Receipt(Status.STOPPED), b""
                logger.info("media %s %s", request.action, receipt.status)
                if processing_profile is not None:
                    # Both scratch descriptors still exist at this point.
                    space = os.statvfs(SCRATCH)
                    logger.info(
                        "pilot executor scratch bytes %d",
                        (space.f_blocks - space.f_bfree) * space.f_frsize,
                    )
                await send_receipt(
                    writer,
                    request,
                    receipt,
                    payload,
                    output if request.action == Action.CONVERT else None,
                )
            finally:
                control.cancel()
                with suppress(asyncio.CancelledError):
                    await control
    except ProtocolError, OSError, TimeoutError, asyncio.IncompleteReadError:
        # Protocol and transport failures close this connection. The supervisor has
        # either confirmed quiescence or exited the entire executor boundary.
        return


async def serve(
    *,
    mp3_validation_bytes: int | None = None,
    processing_profile: PilotProcessingProfile | None = None,
) -> None:
    active: asyncio.Task[None] | None = None

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await serve_request(
                reader,
                writer,
                mp3_validation_bytes=mp3_validation_bytes,
                processing_profile=processing_profile,
            )
        except Exception:
            abort_boundary()
        finally:
            writer.close()
            try:
                async with asyncio.timeout(IO_SECONDS):
                    await writer.wait_closed()
            except OSError, TimeoutError:
                writer.transport.abort()

    def admit(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal active
        try:
            if (active is None or active.done()) and peer_identity(writer) == WORKER_PEER:
                active = asyncio.create_task(handle(reader, writer))
                return
        except OSError:
            pass
        writer.transport.abort()

    directory = Path(SOCKET_PATH).parent
    with os.fdopen(
        os.open(directory / "listener.lock", os.O_CREAT | os.O_NOFOLLOW | os.O_RDWR, 0o600), "rb"
    ) as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        Path(SOCKET_PATH).unlink(missing_ok=True)
        previous = os.umask(0o177)
        try:
            server = await asyncio.start_unix_server(
                admit, path=SOCKET_PATH, limit=CHUNK_BYTES, backlog=1
            )
        finally:
            os.umask(previous)
        async with server:
            Path(SOCKET_PATH).chmod(0o660)
            (SCRATCH / "ready").touch()
            logger.info("media executor ready")
            await server.serve_forever()


def require_resource_limits(*, scratch_bytes: int = 1024**2) -> None:
    if Path("/proc/self/cgroup").read_text().strip() != "0::/":
        raise RuntimeError("media executor requires private cgroup v2")
    try:
        quota, period = (CGROUP / "cpu.max").read_text().split()
        limited = (
            0 < int(quota) <= int(period)
            and 0 < int((CGROUP / "memory.max").read_text()) <= 192 * 1024**2
            and int((CGROUP / "memory.swap.max").read_text()) == 0
            and 0 < int((CGROUP / "pids.max").read_text()) <= 32
        )
    except OSError, ValueError:
        raise RuntimeError("missing media executor cgroup limits") from None
    if not limited:
        raise RuntimeError("unbounded media executor cgroup")

    mounts = {}
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        before, _, after = line.partition(" - ")
        point, mount_options = before.split()[4:6]
        filesystem = after.split()[0]
        mounts[point] = (filesystem, set(mount_options.split(",")))
    for directory, mode, byte_limit, inode_limit in (
        (SCRATCH, 0o700, scratch_bytes, 64),
        (Path(SOCKET_PATH).parent, 0o711, 64 * 1024, 32),
    ):
        filesystem, options = mounts.get(str(directory), ("", set()))
        info = directory.stat()
        space = os.statvfs(directory)
        if (
            filesystem != "tmpfs"
            or not {"rw", "nodev", "nosuid", "noexec"} <= options
            or (info.st_uid, info.st_gid) != EXECUTOR_PEER
            or stat.S_IMODE(info.st_mode) != mode
            or not 0 < space.f_blocks * space.f_frsize <= byte_limit
            or not 0 < space.f_files <= inode_limit
        ):
            raise RuntimeError(f"invalid media executor mount: {directory}")


def require_container(*, scratch_bytes: int = 1024**2) -> None:
    if (
        sys.platform != "linux"
        or (os.geteuid(), os.getegid()) != EXECUTOR_PEER
        or os.getgroups() not in ([], [EXECUTOR_PEER[1]])
        or os.getppid() != 1
        or Path("/proc/1/comm").read_text().strip() != "docker-init"
        or not os.statvfs("/").f_flag & os.ST_RDONLY
    ):
        raise RuntimeError("invalid media executor container")
    interfaces = {name for _, name in socket.if_nameindex()}
    up = {
        name
        for name in interfaces
        if int(Path(f"/sys/class/net/{name}/flags").read_text(), 16) & 1  # IFF_UP
    }
    if up != {"lo"} or interfaces - {"lo"} - KERNEL_TUNNELS:
        raise RuntimeError("unexpected media executor network interfaces")
    status = dict(
        line.split(":\t", 1)
        for line in Path("/proc/self/status").read_text().splitlines()
        if ":\t" in line
    )
    if (
        status.get("NoNewPrivs") != "1"
        or status.get("Seccomp") != "2"
        or any(int(status[key], 16) for key in ("CapEff", "CapPrm", "CapBnd", "CapAmb"))
    ):
        raise RuntimeError("missing media executor confinement")
    require_resource_limits(scratch_bytes=scratch_bytes)
    # Linux PR_SET_DUMPABLE prevents the same-UID native child opening our /proc descriptors.
    if ctypes.CDLL(None).prctl(4, 0, 0, 0, 0) != 0:
        raise RuntimeError("cannot protect media executor descriptors")


def main(
    *,
    mp3_validation_bytes: int | None = None,
    processing_profile: PilotProcessingProfile | None = None,
) -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        if mp3_validation_bytes is not None and processing_profile is not None:
            raise RuntimeError("media execution modes are mutually exclusive")
        scratch_limit = (
            processing_profile.limits.executor_scratch_bytes
            if processing_profile is not None
            else (mp3_validation_bytes or 0) + 1024**2
        )
        require_container(scratch_bytes=scratch_limit)
    except RuntimeError as exc:
        logger.error("media executor startup rejected: %s", exc)
        raise SystemExit(1) from None
    try:
        asyncio.run(
            serve(mp3_validation_bytes=mp3_validation_bytes, processing_profile=processing_profile)
        )
    except Exception as exc:
        logger.error("media executor failed: %s", type(exc).__name__)
        raise SystemExit(1) from None


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--processing-profile", type=PilotProcessingProfile)
    main(processing_profile=parser.parse_args().processing_profile)
