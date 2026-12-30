"""Start and reap one policy proxy process per grant inside the egress service."""

import asyncio
import fcntl
import os
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from tempfile import TemporaryDirectory

from policy import FORMAT_SUMMARY, PlayerResponseCode
from proxy_channel import CONTROL, PROXY_HOST, PROXY_PORT, STREAM, relay

from uvibe.features.media_sources.pilot_attempt import (
    DEFAULT_HANDOFF_SECONDS,
    HEADER_BYTES,
    YOUTUBE_WEBM_HANDOFF_SECONDS,
    AttemptGrant,
    Outcome,
    frame,
    read_frame,
)
from uvibe.features.media_sources.youtube_pilot import local_pilot_scope
from uvibe.pilot_media import PilotProcessingProfile

# Allow for proxy startup, child execution and both exits, with time left for Worker validation.
_YOUTUBE_WEBM_SESSION_SECONDS = YOUTUBE_WEBM_HANDOFF_SECONDS - 2
_TIMING = re.compile(
    r"timing (?:(?:watch|player|media) "
    r"(?:request|headers|body_complete|client_closed|transport_error"
    r"|(?:first|last)_chunk_(?:received|forwarded))|media expected_bytes)"
    r" [0-9]{1,20} [0-9]{1,8}"
)

_JOB_FAILURES = {
    "provider_rate_limited": Outcome.RATE_LIMITED,
    "provider_timeout": Outcome.DEADLINE,
    "provider_authentication_required": Outcome.DENIED,
    "provider_denial_http": Outcome.DENIED,
    PlayerResponseCode.AGE_CHECK_REQUIRED: Outcome.DENIED,
    PlayerResponseCode.CONTENT_CHECK_REQUIRED: Outcome.DENIED,
    PlayerResponseCode.LOGIN_REQUIRED: Outcome.DENIED,
    PlayerResponseCode.UNPLAYABLE: Outcome.DENIED,
    PlayerResponseCode.PROVIDER_ERROR: Outcome.DENIED,
    PlayerResponseCode.PROVIDER_OFFLINE: Outcome.UNSUPPORTED,
    PlayerResponseCode.NO_ELIGIBLE_AUDIO: Outcome.UNSUPPORTED,
    PlayerResponseCode.UNSUPPORTED_DURATION: Outcome.UNSUPPORTED,
}


@asynccontextmanager
async def policy_process(root: Path) -> AsyncIterator[asyncio.subprocess.Process]:
    process = await asyncio.create_subprocess_exec(
        "/usr/local/bin/mitmdump",
        "-s",
        "/app/pilot/egress.py",
        "--mode",
        "regular",
        "--listen-host",
        PROXY_HOST,
        "--listen-port",
        str(PROXY_PORT),
        "--set",
        f"confdir={root}",
        "--set",
        "connection_strategy=lazy",
        "--set",
        "ssl_insecure=false",
        "--set",
        "upstream_cert=false",
        "--set",
        "rawtcp=false",
        "--set",
        "http2=false",
        "--set",
        "http3=false",
        "--set",
        "websocket=false",
        "--set",
        "onboarding=false",
        "--set",
        "body_size_limit=4m",
        "--set",
        "flow_detail=0",
        "--set",
        "termlog_verbosity=error",
        env={
            **os.environ,
            "UVIBE_PILOT_ATTEMPT_DIR": str(root),
            "UVIBE_PILOT_GRANT_FILE": str(root / "grant"),
            "UVIBE_PILOT_TRACE": "1",
            "UVIBE_PILOT_AUTH": "0",
        },
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        yield process
    finally:
        with suppress(ProcessLookupError):
            process.terminate()
        try:
            async with asyncio.timeout(1):
                await process.wait()
        except TimeoutError:
            with suppress(ProcessLookupError):
                process.kill()
            try:
                async with asyncio.timeout(1):
                    await process.wait()
            except TimeoutError:
                os._exit(70)


async def proxy_connection() -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    return await asyncio.open_connection(PROXY_HOST, PROXY_PORT)


async def ready(root: Path, process: asyncio.subprocess.Process) -> str:
    while process.returncode is None:
        if (root / "ready").is_file():
            try:
                _, probe = await proxy_connection()
            except ConnectionRefusedError:
                pass
            else:
                probe.close()
                await probe.wait_closed()
                return (root / "mitmproxy-ca-cert.pem").read_text(encoding="ascii")
        await asyncio.sleep(0.025)
    raise OSError("policy proxy exited before readiness")


def report_timing(root: Path, grant: AttemptGrant) -> None:
    with suppress(OSError), (root / "events").open(encoding="ascii", errors="replace") as trace:
        for event in trace.read(16384).splitlines()[:64]:
            if _TIMING.fullmatch(event):
                print(f"pilot_egress_{event} boundary_id={grant.boundary_id}", flush=True)


async def run_attempt(
    grant: AttemptGrant,
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    profile: PilotProcessingProfile,
) -> None:
    if grant.processing_profile is not profile or not local_pilot_scope(
        grant.hosts, live=True, discover_cdn=grant.discover_cdn
    ):
        raise ValueError("invalid live egress grant")

    with TemporaryDirectory(prefix="egress-", dir="/tmp") as name:  # noqa: S108 - private tmpfs
        root = Path(name)
        (root / "grant").write_bytes(grant.encode())
        try:
            async with policy_process(root) as process:
                async with asyncio.timeout(2.5):
                    ca = await ready(root, process)
                async with relay(proxy_connection, unix=STREAM):
                    writer.write(frame({"ca": ca}))
                    await writer.drain()
                    finished = await reader.readline() == b"finish\n"
                    proxy_running_at_finish = process.returncode is None
        finally:
            if profile is PilotProcessingProfile.YOUTUBE_WEBM:
                report_timing(root, grant)

        failure = root / "failure-code"
        code = None
        if failure.is_file():
            code = failure.read_text(encoding="ascii").strip()
            print(f"pilot_egress {code}", flush=True)
            if code == PlayerResponseCode.NO_ELIGIBLE_AUDIO:
                events = root / "events"
                if events.is_file():
                    for event in events.read_text(encoding="ascii").splitlines():
                        if event.startswith(FORMAT_SUMMARY):
                            print(f"pilot_egress {event}", flush=True)
                            break
        if finished:
            claim = root / "proxy.json"
            fields = (
                read_frame(claim.read_bytes() + b"\n")
                if proxy_running_at_finish and claim.is_file()
                else {}
            )
            if (
                not fields
                and profile is PilotProcessingProfile.YOUTUBE_WEBM
                and code in _JOB_FAILURES
            ):
                fields = {"outcome": _JOB_FAILURES[code]}
            writer.write(frame(fields))
            await writer.drain()


async def serve() -> None:
    active = asyncio.Lock()
    profile = PilotProcessingProfile(os.getenv("UVIBE_YOUTUBE_PROCESSING_PROFILE", "local-webm-4s"))
    if profile not in {PilotProcessingProfile.LOCAL_WEBM_4S, PilotProcessingProfile.YOUTUBE_WEBM}:
        raise ValueError("invalid egress profile")
    session_seconds = (
        _YOUTUBE_WEBM_SESSION_SECONDS
        if profile is PilotProcessingProfile.YOUTUBE_WEBM
        else DEFAULT_HANDOFF_SECONDS
    )

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            async with active, asyncio.timeout(session_seconds):
                async with asyncio.timeout(1):
                    request = await reader.readline()
                if request == b"barrier\n":
                    writer.write(b"{}\n")
                    await writer.drain()
                else:
                    await run_attempt(AttemptGrant.decode(request), reader, writer, profile)
        except (OSError, ValueError, TimeoutError, TypeError, KeyError, RecursionError) as error:
            print(f"pilot_egress_session_failed {type(error).__name__}", flush=True)
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()

    os.umask(0o077)
    with CONTROL.with_name("lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        CONTROL.unlink(missing_ok=True)
        STREAM.unlink(missing_ok=True)
        async with await asyncio.start_unix_server(
            handle, CONTROL, limit=HEADER_BYTES, backlog=2
        ) as server:
            CONTROL.chmod(0o660)
            await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(serve())
