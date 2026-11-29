"""Bounded supervision for the lab's trusted, non-escaping Linux process groups."""

import asyncio
import json
import os
import signal
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TypedDict

import artifacts as files
import ownership as own
import psycopg

POLL = 0.04
CHECKPOINT_WAIT = 0.20
TERM_GRACE = 0.25
KILL_WAIT = 1.0
WALL_TIME = 5.0
LOG_LIMIT = 1024
CHILD_UID = 10002
CHILD = Path(__file__).with_name("synthetic.py")
Checkpoint = Callable[[], Awaitable[str | None]]


@dataclass(frozen=True)
class ProcessState:
    state: str
    parent: int
    group: int
    session: int


def process_state(pid: int) -> ProcessState | None:
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except FileNotFoundError, ProcessLookupError:
        return None
    return ProcessState(fields[0], int(fields[1]), int(fields[2]), int(fields[3]))


def live_group(group: int) -> list[int]:
    members = []
    for entry in Path("/proc").iterdir():
        if entry.name.isdecimal():
            pid = int(entry.name)
            state = process_state(pid)
            if state and state.group == group and state.state != "Z":
                members.append(pid)
    return members


def send_group(group: int, sig: signal.Signals) -> bool:
    try:
        os.killpg(group, sig)
    except ProcessLookupError:
        return False
    return True


@dataclass
class Output:
    total: int = 0
    saved: bytearray = field(default_factory=bytearray)
    tail: bytes = b""


class ProcessReport(TypedDict):
    reason: str
    exit: int | None
    pid: int
    reaped: bool
    elapsed_s: float
    finished_at: float
    detected_at: float | None
    signals: dict[str, float]
    stdout_bytes: int
    stderr_bytes: int
    stdout_retained: int
    stderr_retained: int
    term_logged: bool
    file_limit_logged: bool
    size: int


def write_event(ref: own.Dispatch, key: str, value: object) -> None:
    path = files.event(ref, key)
    pending = path.with_suffix(".tmp")
    pending.write_text(json.dumps(value))
    pending.replace(path)


async def drain(stream: asyncio.StreamReader, output: Output, ready: Path | None = None) -> None:
    async for chunk in byte_chunks(stream):
        output.total += len(chunk)
        output.saved.extend(chunk[: LOG_LIMIT - len(output.saved)])
        output.tail = (output.tail + chunk)[-16:]
        if ready is not None and b"\n" in output.saved:
            marker = json.loads(output.saved.split(b"\n", 1)[0])
            pending = ready.with_suffix(".tmp")
            pending.write_text(json.dumps(marker))
            pending.replace(ready)
            ready = None


async def byte_chunks(stream: asyncio.StreamReader) -> AsyncIterator[bytes]:
    while data := await stream.read(4096):
        yield data


async def supervise(
    ref: own.Dispatch, mode: str, checkpoint: Checkpoint, protected: tuple[Path, ...] = ()
) -> ProcessReport:
    folder = files.stage(ref)
    folder.mkdir(mode=0o700)
    fifo = folder / "witness"
    os.mkfifo(fifo, 0o600)
    output_fd = os.open(folder / "output", os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        reader = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
        try:
            writer = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
            try:
                child = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-I",
                    str(CHILD),
                    mode,
                    str(output_fd),
                    str(writer),
                    files.payload(ref.generation).hex(),
                    *(str(path) for path in protected),
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    pass_fds=(output_fd, writer),
                    env={"LANG": "C.UTF-8"},
                    cwd="/",
                    user=CHILD_UID,
                    group=CHILD_UID,
                    extra_groups=[],
                    start_new_session=True,
                    limit=8192,
                )
            finally:
                os.close(writer)
        finally:
            os.close(reader)
    finally:
        os.close(output_fd)

    if child.stdout is None or child.stderr is None:
        raise RuntimeError("missing subprocess pipes")
    stdout, stderr = Output(), Output()
    drains = asyncio.gather(
        drain(child.stdout, stdout, files.event(ref, "ready")), drain(child.stderr, stderr)
    )
    started = time.monotonic()
    group = child.pid
    reason = "exit"
    signals = {}
    detection = None

    async def finished() -> bool:
        # Pipes can stay open after the leader exits if a descendant inherited them.
        if child.returncode is None or live_group(group) or not drains.done():
            return False
        await drains
        await child.wait()
        return True

    async def wait_until_done(seconds: float) -> bool:
        deadline = time.monotonic() + seconds
        while not await finished():
            if time.monotonic() >= deadline:
                return False
            await asyncio.sleep(0.01)
        return True

    async def stop() -> None:
        if await finished():
            return
        if live_group(group) and send_group(group, signal.SIGTERM):
            signals["term"] = time.monotonic()
        if await wait_until_done(TERM_GRACE):
            return
        if live_group(group) and send_group(group, signal.SIGKILL):
            signals["kill"] = time.monotonic()
        if not await wait_until_done(KILL_WAIT):
            # A dedicated worker container must exit and let its PID namespace die.
            write_event(ref, "containment_failure", {"pid": group, "reason": reason})
            os._exit(70)

    try:
        deadline = started + (0.35 if mode == "deadline" else WALL_TIME)
        while not await finished():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                reason = "timeout"
                detection = time.monotonic()
                break
            try:
                revoked = await checkpoint()
            except TimeoutError, psycopg.Error:
                revoked = "ownership_unknown"
            if revoked:
                reason = revoked
                detection = time.monotonic()
                break
            await asyncio.sleep(POLL)
    finally:
        cleanup = asyncio.create_task(stop())
        try:
            await asyncio.shield(cleanup)
        except asyncio.CancelledError:
            await cleanup
            raise
        finally:
            if cleanup.done() and not cleanup.cancelled() and cleanup.exception() is None:
                files.event(ref, "quiescent").touch()

    return {
        "reason": reason,
        "exit": child.returncode,
        "pid": child.pid,
        "reaped": process_state(child.pid) is None,
        "elapsed_s": round(time.monotonic() - started, 3),
        "finished_at": time.monotonic(),
        "detected_at": detection,
        "signals": signals,
        "stdout_bytes": stdout.total,
        "stderr_bytes": stderr.total,
        "stdout_retained": len(stdout.saved),
        "stderr_retained": len(stderr.saved),
        "term_logged": b"term\n" in stdout.saved,
        "file_limit_logged": stderr.tail.endswith(b"file_limit\n"),
        "size": (folder / "output").stat().st_size,
    }
