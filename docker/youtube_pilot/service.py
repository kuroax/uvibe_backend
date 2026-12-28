"""Persistent producer supervisor. The child never receives a control socket."""

import asyncio
import fcntl
import hashlib
import os
import shutil
import signal
import socket
import stat
import sys
from contextlib import suppress
from pathlib import Path
from tempfile import TemporaryDirectory

from uvibe.features.media_sources.pilot_attempt import (
    DOWNLOAD_SECONDS,
    HEADER_BYTES,
    SOCKET,
    SOURCE_NAME,
    AttemptGrant,
    Outcome,
    frame,
    read_frame,
)
from uvibe.features.media_sources.youtube_pilot import SYNTHETIC_PILOT_HOST
from uvibe.infrastructure.processes import CHILD_UID, supervise_command
from uvibe.pilot_media import PilotProcessingProfile

SCRATCH = Path("/scratch")
IPC = Path(SOCKET)


async def run_attempt(
    grant: AttemptGrant, reader: asyncio.StreamReader
) -> tuple[dict[str, object], bytes]:
    if grant.hosts != (SYNTHETIC_PILOT_HOST,) or grant.processing_profile not in (
        None,
        PilotProcessingProfile.LOCAL_WEBM_4S,
    ):
        return {"outcome": Outcome.DENIED}, b""

    disconnected = asyncio.create_task(reader.read(1))

    async def connected() -> bool:
        return not disconnected.done()

    try:
        with TemporaryDirectory(prefix="attempt-", dir=SCRATCH) as name:
            workspace = Path(name)
            grant_file = workspace / "grant"
            grant_file.write_bytes(grant.encode())
            grant_file.chmod(0o444)
            os.chown(workspace, CHILD_UID, CHILD_UID)
            result = await supervise_command(
                (sys.executable, "/app/pilot/runner.py", name),
                (),
                connected,
                DOWNLOAD_SECONDS,
                stdout_limit=HEADER_BYTES,
                environment={
                    "LANG": "C.UTF-8",
                    "PYTHONPATH": "/app/src:/app/pilot-libs",
                    "PYTHONDONTWRITEBYTECODE": "1",
                    "YTDLP_NO_PLUGINS": "1",
                },
            )
            if result.reason == "authority_lost":
                return {"outcome": Outcome.STOPPED}, b""
            if result.reason == "deadline":
                return {"outcome": Outcome.DEADLINE}, b""
            if result.returncode == -signal.SIGXFSZ:
                return {"outcome": Outcome.RESOURCE}, b""
            if result.returncode or result.forced or result.stdout_truncated:
                return {"outcome": Outcome.FAILED}, b""

            receipt = read_frame(result.stdout)
            status = Outcome(receipt["outcome"])
            if status != Outcome.OK:
                return {"outcome": status}, b""
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            with os.fdopen(os.open(workspace / SOURCE_NAME, flags), "rb") as source:
                info = os.fstat(source.fileno())
                if (
                    not stat.S_ISREG(info.st_mode)
                    or info.st_nlink != 1
                    or info.st_uid != CHILD_UID
                    or not 0 < info.st_size <= grant.max_bytes
                ):
                    return {"outcome": Outcome.RESOURCE}, b""
                payload = source.read(grant.max_bytes + 1)
            digest = hashlib.sha256(payload).hexdigest()
            origin = f"https://{grant.hosts[0]}"
            duration = receipt.get("duration")
            if (
                len(payload) != info.st_size
                or receipt.get("size") != len(payload)
                or receipt.get("sha256") != digest
                or receipt.get("origin") != origin
                or type(duration) not in (int, float)
                or not 0 < duration <= grant.max_seconds
            ):
                return {"outcome": Outcome.FAILED}, b""
            return {
                "outcome": Outcome.OK,
                **grant.binding(),
                "origin": origin,
                "duration": duration,
                "size": len(payload),
                "sha256": digest,
            }, payload
    finally:
        disconnected.cancel()
        with suppress(asyncio.CancelledError):
            await disconnected


async def serve() -> None:
    # Only one trusted Worker can access this socket. Reject pipelined requests.
    active = asyncio.Lock()

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            async with active:
                async with asyncio.timeout(1):
                    request = await reader.readline()
                if request == b"barrier\n":
                    response, payload = {"outcome": Outcome.OK}, b""
                else:
                    grant = AttemptGrant.decode(request)
                    response, payload = await run_attempt(grant, reader)
                    response["boundary_id"] = grant.boundary_id
                # A receipt is sent only after the child and scratch have been removed.
                async with asyncio.timeout(1):
                    writer.write(frame(response))
                    writer.write(payload)
                    await writer.drain()
        except OSError, TimeoutError, ValueError, TypeError, KeyError, RecursionError:
            pass
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    os.umask(0o077)
    if any(
        name != "lo" and int(Path(f"/sys/class/net/{name}/flags").read_text(), 16) & 1
        for _, name in socket.if_nameindex()
    ):
        raise RuntimeError("producer requires a private network namespace")
    with (IPC.parent / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for entry in SCRATCH.glob("attempt-*"):
            shutil.rmtree(entry)
        IPC.unlink(missing_ok=True)
        async with await asyncio.start_unix_server(
            handle, IPC, limit=HEADER_BYTES, backlog=2
        ) as server:
            IPC.chmod(0o660)
            await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(serve())
    except Exception as exc:
        print(f"producer_startup_failed {type(exc).__name__}", file=sys.stderr)
        raise SystemExit(1) from None
