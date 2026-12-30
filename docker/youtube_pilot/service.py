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
from collections.abc import Awaitable, Callable
from contextlib import suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic_ns

from proxy_channel import PROXY_HOST, STREAM, control, relay

from uvibe.features.media_sources.pilot_attempt import (
    HEADER_BYTES,
    SOCKET,
    SOURCE_NAME,
    AttemptGrant,
    HandoffReceipt,
    HandoffRejected,
    Outcome,
    frame,
    producer_wall_seconds,
    read_frame,
)
from uvibe.features.media_sources.youtube_pilot import local_pilot_scope
from uvibe.infrastructure.processes import CHILD_UID, supervise_command
from uvibe.pilot_media import PilotProcessingProfile

SCRATCH = Path("/scratch")
IPC = Path(SOCKET)


async def run_attempt(
    grant: AttemptGrant,
    reader: asyncio.StreamReader,
    *,
    live: bool,
    profile: PilotProcessingProfile,
) -> tuple[dict[str, object], bytes]:
    if not local_pilot_scope(grant.hosts, live=live, discover_cdn=grant.discover_cdn) or (
        grant.processing_profile != profile and (live or grant.processing_profile is not None)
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
            if live:
                return await run_live(grant, workspace, connected)
            return await run_child(grant, workspace, connected)
    finally:
        disconnected.cancel()
        with suppress(asyncio.CancelledError):
            await disconnected


async def run_child(
    grant: AttemptGrant,
    workspace: Path,
    connected: Callable[[], Awaitable[bool]],
    *,
    proxy: str | None = None,
) -> tuple[dict[str, object], bytes]:
    environment = {
        "LANG": "C.UTF-8",
        "PYTHONPATH": "/app/src:/app/pilot-libs",
        "PYTHONDONTWRITEBYTECODE": "1",
        "YTDLP_NO_PLUGINS": "1",
    }
    if proxy is not None:
        environment.update(UVIBE_PILOT_PROXY=proxy, SSL_CERT_FILE=str(workspace / "proxy-ca.pem"))
    wall_seconds = producer_wall_seconds(grant.processing_profile)
    started_ns = monotonic_ns()
    result = await supervise_command(
        (sys.executable, "/app/pilot/runner.py", str(workspace)),
        (),
        connected,
        wall_seconds,
        stdout_limit=HEADER_BYTES,
        environment=environment,
    )
    if grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM:
        print(
            f"producer_timing boundary_id={grant.boundary_id} started_ns={started_ns} "
            f"deadline_ns={started_ns + wall_seconds * 1_000_000_000} "
            f"exited_ns={monotonic_ns()} reason={result.reason}",
            flush=True,
        )
    if result.reason == "authority_lost":
        return {"outcome": Outcome.STOPPED}, b""
    if result.reason == "deadline":
        return {"outcome": Outcome.DEADLINE}, b""
    if result.returncode == -signal.SIGXFSZ:
        return {"outcome": Outcome.RESOURCE}, b""
    if result.returncode or result.forced or result.stdout_truncated:
        return {"outcome": Outcome.FAILED}, b""

    fields = read_frame(result.stdout)
    status = Outcome(fields.pop("outcome"))
    if status != Outcome.OK:
        # Only the supervisor can attest that this child actually exited.
        return {"outcome": status if not fields else Outcome.FAILED}, b""
    try:
        receipt = HandoffReceipt.verify(fields, grant)
    except HandoffRejected as exc:
        return {"outcome": exc.outcome}, b""
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(workspace / SOURCE_NAME, flags), "rb") as source:
        info = os.fstat(source.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid != CHILD_UID
            or info.st_size != receipt.size
        ):
            return {"outcome": Outcome.RESOURCE}, b""
        payload = source.read(grant.max_bytes + 1)
    if len(payload) != receipt.size or hashlib.sha256(payload).hexdigest() != receipt.sha256:
        return {"outcome": Outcome.FAILED}, b""
    return {"outcome": Outcome.OK, **fields}, payload


async def run_live(
    grant: AttemptGrant, workspace: Path, connected: Callable[[], Awaitable[bool]]
) -> tuple[dict[str, object], bytes]:
    async with control(HEADER_BYTES) as (reader, writer):
        async with asyncio.timeout(3):
            writer.write(grant.encode())
            await writer.drain()
            ca = read_frame(await reader.readline())["ca"]
            certificate = workspace / "proxy-ca.pem"
            certificate.write_text(ca, encoding="ascii")
            certificate.chmod(0o444)
        async with relay(lambda: asyncio.open_unix_connection(STREAM)) as server:
            port = server.sockets[0].getsockname()[1]
            response, payload = await run_child(
                grant, workspace, connected, proxy=f"http://{PROXY_HOST}:{port}"
            )
        finish_seconds = 3 if grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM else 2
        async with asyncio.timeout(finish_seconds):
            writer.write(b"finish\n")
            await writer.drain()
            claim = read_frame(await reader.readline())
            if await reader.read(1):
                raise ValueError("unexpected egress response")
    if grant.processing_profile is PilotProcessingProfile.YOUTUBE_WEBM and set(claim) == {
        "outcome"
    }:
        outcome = Outcome(claim["outcome"])
        if outcome in {Outcome.DENIED, Outcome.RATE_LIMITED, Outcome.UNSUPPORTED, Outcome.DEADLINE}:
            return {"outcome": outcome}, b""
    if response["outcome"] == Outcome.OK:
        receipt = HandoffReceipt.verify(
            {key: value for key, value in response.items() if key != "outcome"}, grant
        )
        if not receipt.matches_egress(claim, grant):
            print("producer_egress_receipt_mismatch", file=sys.stderr, flush=True)
            return {"outcome": Outcome.FAILED}, b""
    return response, payload


async def serve() -> None:
    # Only one trusted Worker can access this socket. Reject pipelined requests.
    active = asyncio.Lock()
    live = os.getenv("UVIBE_YOUTUBE_LIVE") == "true"
    profile = PilotProcessingProfile(os.getenv("UVIBE_YOUTUBE_PROCESSING_PROFILE", "local-webm-4s"))
    if profile not in {
        PilotProcessingProfile.LOCAL_WEBM_4S,
        PilotProcessingProfile.YOUTUBE_WEBM,
    } or (profile is PilotProcessingProfile.YOUTUBE_WEBM and not live):
        raise ValueError("invalid producer profile")

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            async with active:
                async with asyncio.timeout(1):
                    request = await reader.readline()
                response: dict[str, object]
                if request == b"barrier\n":
                    if live:
                        async with asyncio.timeout(1), control(HEADER_BYTES) as (reply, proxy):
                            proxy.write(b"barrier\n")
                            await proxy.drain()
                            if read_frame(await reply.readline()) != {}:
                                raise ValueError("invalid egress barrier")
                    response, payload = {"outcome": Outcome.OK}, b""
                else:
                    grant = AttemptGrant.decode(request)
                    response, payload = await run_attempt(grant, reader, live=live, profile=profile)
                    response["boundary_id"] = grant.boundary_id
                # A receipt is sent only after the child and scratch have been removed.
                async with asyncio.timeout(1):
                    writer.write(frame(response))
                    writer.write(payload)
                    await writer.drain()
        except (OSError, TimeoutError, ValueError, TypeError, KeyError, RecursionError) as error:
            if live:
                print(f"producer_session_failed {type(error).__name__}", file=sys.stderr)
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
