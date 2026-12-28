"""Supervision for trusted Linux programs and non-escaping descendants."""

import asyncio
import logging
import os
import signal
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import NoReturn

logger = logging.getLogger(__name__)
CHILD_UID = 10002
POLL_SECONDS = 0.1
CHECKPOINT_SECONDS = 1
TERM_GRACE = 1.0
KILL_GRACE = 2.0
RETAINED_BYTES = 4096


@dataclass(frozen=True)
class ProcessResult:
    returncode: int
    reason: str
    forced: bool
    stdout: bytes
    stderr: bytes
    stdout_truncated: bool


async def drain(stream: asyncio.StreamReader, retain: int) -> tuple[bytes, bool]:
    saved = bytearray()
    truncated = False
    while chunk := await stream.read(8192):
        remaining = retain - len(saved)
        saved.extend(chunk[:remaining])
        truncated |= len(chunk) > remaining
    return bytes(saved), truncated


def live_group(group: int) -> bool:
    for entry in Path("/proc").iterdir():
        if entry.name.isdecimal():
            try:
                data = (entry / "stat").read_text().rsplit(")", 1)[1].split()
            except FileNotFoundError:
                continue
            if int(data[2]) == group and data[0] not in {"Z", "X"}:
                return True
    return False


def signal_group(group: int, sig: signal.Signals) -> None:
    try:
        os.killpg(group, sig)
    except ProcessLookupError:
        pass


def abort_boundary() -> NoReturn:
    logger.critical("process_containment_failed")
    os._exit(70)


async def observe_checkpoint(checkpoint: Callable[[], Awaitable[bool]]) -> bool:
    task = asyncio.ensure_future(checkpoint())

    def consume_result(future: asyncio.Future[bool]) -> None:
        if not future.cancelled():
            future.exception()

    task.add_done_callback(consume_result)
    try:
        done, _ = await asyncio.wait({task}, timeout=CHECKPOINT_SECONDS)
        return bool(done and task.result())
    except Exception:  # Any unverifiable authority must stop processing.
        return False
    finally:
        if not task.done():
            task.cancel()


async def watch_authority(checkpoint: Callable[[], Awaitable[bool]]) -> None:
    while await observe_checkpoint(checkpoint):
        await asyncio.sleep(POLL_SECONDS)


async def supervise(
    script: Path,
    arguments: tuple[str, ...],
    output_fd: int,
    checkpoint: Callable[[], Awaitable[bool]],
    deadline_seconds: float,
) -> ProcessResult:
    return await supervise_command(
        (sys.executable, "-I", str(script), str(output_fd), *arguments),
        (output_fd,),
        checkpoint,
        deadline_seconds,
    )


async def supervise_command(
    command: tuple[str, ...],
    descriptors: tuple[int, ...],
    checkpoint: Callable[[], Awaitable[bool]],
    deadline_seconds: float,
    *,
    stdout_limit: int = RETAINED_BYTES,
    drop_identity: bool = True,
    environment: dict[str, str] | None = None,
    stdin_fd: int = asyncio.subprocess.DEVNULL,
) -> ProcessResult:
    start = asyncio.get_running_loop().time()
    launcher = asyncio.create_task(
        asyncio.create_subprocess_exec(
            *command,
            stdin=stdin_fd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env={"LANG": "C.UTF-8"} if environment is None else environment,
            cwd="/",
            pass_fds=descriptors,
            user=CHILD_UID if drop_identity else None,
            group=CHILD_UID if drop_identity else None,
            extra_groups=[] if drop_identity else None,
            start_new_session=True,
            limit=8192,
        )
    )
    cancelled = False
    try:
        child = await asyncio.wait_for(asyncio.shield(launcher), KILL_GRACE)
    except TimeoutError:
        abort_boundary()
    except asyncio.CancelledError:
        cancelled = True
        try:
            child = await asyncio.wait_for(asyncio.shield(launcher), 2)
        except TimeoutError, asyncio.CancelledError:
            abort_boundary()
            raise

    if child.stdout is None or child.stderr is None:
        abort_boundary()
    drains = asyncio.gather(drain(child.stdout, stdout_limit), drain(child.stderr, RETAINED_BYTES))

    def quiescent() -> bool:
        return child.returncode is not None and not live_group(child.pid) and drains.done()

    async def wait_quiescent(seconds: float) -> bool:
        until = asyncio.get_running_loop().time() + seconds
        while not quiescent():
            if asyncio.get_running_loop().time() >= until:
                return False
            await asyncio.sleep(0.025)
        return True

    async def stop() -> bool:
        try:
            if quiescent():
                await child.wait()
                return False
            if child.returncode is None or live_group(child.pid):
                signal_group(child.pid, signal.SIGTERM)
            if await wait_quiescent(TERM_GRACE):
                await child.wait()
                return False
            if child.returncode is None or live_group(child.pid):
                signal_group(child.pid, signal.SIGKILL)
            if not await wait_quiescent(KILL_GRACE):
                abort_boundary()
            await child.wait()
            return True
        except Exception:
            abort_boundary()
            raise

    reason = "exit"
    try:
        if cancelled:
            raise asyncio.CancelledError
        while not quiescent():
            if asyncio.get_running_loop().time() - start >= deadline_seconds:
                reason = "deadline"
                break
            if not await observe_checkpoint(checkpoint):
                reason = "authority_lost"
                break
            await asyncio.sleep(POLL_SECONDS)
        if reason == "exit" and asyncio.get_running_loop().time() - start >= deadline_seconds:
            reason = "deadline"
    finally:
        cleanup = asyncio.create_task(stop())
        try:
            forced = await asyncio.shield(cleanup)
        except asyncio.CancelledError:
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                abort_boundary()
            raise
        finally:
            if drains.done() and not drains.cancelled():
                drains.exception()

    (stdout, truncated), (stderr, _) = await drains
    if child.returncode is None:
        abort_boundary()
    return ProcessResult(child.returncode, reason, forced, stdout, stderr, truncated)
