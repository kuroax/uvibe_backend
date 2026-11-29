"""Private staging, fenced publication, and bounded cleanup for the experiment."""

# ruff: noqa: S101

import hashlib
import os
import shutil
import stat
import time
from pathlib import Path
from uuid import UUID

import ownership as own

ROOT = Path("/state/private")
OBJECTS = ROOT / "objects"
ATTEMPTS = ROOT / "attempts"
EVENTS = ROOT / "events"
CLEANUP_AGE = 0.20


class InvalidArtifact(ValueError):
    pass


def initialize() -> None:
    ROOT.mkdir(mode=0o700)
    for directory in (OBJECTS, ATTEMPTS, EVENTS):
        directory.mkdir(mode=0o700)


def stage(ref: own.Dispatch) -> Path:
    return ATTEMPTS / str(ref.queue_id)


def canonical(ref: own.Dispatch) -> Path:
    return OBJECTS / f"{ref.queue_id}.artifact"


def event(ref: own.Dispatch, phase: str) -> Path:
    return EVENTS / f"{ref.queue_id}-{phase}"


def payload(generation: int) -> bytes:
    return f"uvibe synthetic artifact, generation {generation}\n".encode()


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sync_directory(path: Path) -> None:
    directory = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def verify_copy(ref: own.Dispatch) -> Path:
    """Copy and verify a different inode inside the trusted storage boundary."""
    source = stage(ref) / "output"
    candidate = stage(ref) / "verified"
    expected = payload(ref.generation)
    source_fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(source_fd, "rb") as reader:
        info = os.fstat(reader.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size != len(expected):
            raise InvalidArtifact("type or size")
        data = reader.read(len(expected) + 1)
    if len(data) != len(expected) or digest(data) != digest(expected):
        raise InvalidArtifact("digest")
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    candidate_fd = os.open(candidate, flags, 0o400)
    with os.fdopen(candidate_fd, "wb") as writer:
        writer.write(data)
        writer.flush()
        os.fsync(writer.fileno())
    return candidate


async def publish(
    ref: own.Dispatch, owner: UUID, candidate: Path, barrier: own.Barrier | None = None
) -> bool:
    destination = canonical(ref)
    data = payload(ref.generation)
    reference = f"{destination.name}:{len(data)}:{digest(data)}"

    async def install_object() -> None:
        # Executed under the logical job lock, after the fence, before DB commit.
        os.link(candidate, destination, follow_symlinks=False)
        sync_directory(OBJECTS)
        if barrier:
            await barrier()

    return await own.mutate(ref, owner, "succeeded", reference, before_commit=install_object)


async def visible(job: str) -> tuple[str, bytes] | None:
    async with await own.transaction() as conn:
        record = await own.job_state(conn, job)
    if record.state != "succeeded":
        assert record.result is None
        return None
    assert record.result is not None
    name, expected_size, expected_digest = record.result.split(":")
    if not name.removesuffix(".artifact").isdecimal() or not name.endswith(".artifact"):
        raise InvalidArtifact("reference path")
    fd = os.open(OBJECTS / name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as reader:
        assert stat.S_ISREG(os.fstat(reader.fileno()).st_mode)
        data = reader.read(int(expected_size) + 1)
    if len(data) != int(expected_size) or digest(data) != expected_digest:
        raise InvalidArtifact("referenced bytes")
    return name, data


async def reconcile(
    candidates: list[own.Dispatch],
    *,
    limit: int = 4,
    after_stage: own.Barrier | None = None,
) -> dict[int, str]:
    """Process one bounded batch of DB-known attempt identities."""
    if not 1 <= limit <= 4:
        raise ValueError("invalid batch limit")
    outcomes = {}
    for ref in candidates[:limit]:
        async with await own.transaction() as conn:
            job = await own.job_state(conn, ref.job, lock=True)
            history = await own.attempts(conn, ref.job)
            attempt = next(
                (
                    a
                    for a in history
                    if (a.generation, a.queue_id) == (ref.generation, ref.queue_id)
                ),
                None,
            )
            if attempt is None:
                outcomes[ref.queue_id] = "unknown"
                continue
            if job.generation == ref.generation and job.state not in own.TERMINAL:
                outcomes[ref.queue_id] = "active"
                continue
            done = event(ref, "quiescent")
            if not done.is_file() or time.time() - done.stat().st_mtime < CLEANUP_AGE:
                outcomes[ref.queue_id] = "awaiting_quiescence_or_age"
                continue
            folder = stage(ref)
            try:
                info = folder.lstat()
            except FileNotFoundError:
                pass
            else:
                if stat.S_ISDIR(info.st_mode):
                    assert shutil.rmtree.avoids_symlink_attacks
                    shutil.rmtree(folder)
                else:
                    folder.unlink()
                sync_directory(ATTEMPTS)
            if after_stage:
                await after_stage()
            destination = canonical(ref)
            if job.result and job.result.split(":", 1)[0] == destination.name:
                outcomes[ref.queue_id] = "preserved_reference"
            else:
                destination.unlink(missing_ok=True)
                sync_directory(OBJECTS)
                outcomes[ref.queue_id] = "removed_or_absent"
    return outcomes
