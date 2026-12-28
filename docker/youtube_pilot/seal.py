"""Seal the independently attested input and publish the verified pilot output."""

import hashlib
import json
import os
import shutil
import stat
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO

from uvibe.features.media_sources.pilot_attempt import (
    HEADER_BYTES,
    AttemptGrant,
    HandoffReceipt,
    frame,
    read_frame,
)

VIDEO_ID = "mwC_neW0v-c"
OUTPUT_NAME = f"{VIDEO_ID}.mp3"


@contextmanager
def open_regular(path: Path, uid: int) -> Iterator[BinaryIO]:
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as file:
        info = os.fstat(file.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != uid:
            raise ValueError("unapproved pilot input file")
        yield file


def read_receipt(path: Path, uid: int) -> dict[str, object]:
    with open_regular(path, uid) as file:
        return read_frame(file.read(HEADER_BYTES) + b"\n")


def seal(root: Path, grant: AttemptGrant, *, report: bool = True) -> HandoffReceipt:
    client = read_receipt(root / "acquired/receipt.json", 10005)
    proxy = read_receipt(root / "claim/proxy.json", 10006)
    binding = grant.binding()
    receipt = HandoffReceipt.verify(
        {key: client[key] for key in binding.keys() | {"duration", "size", "sha256"}}
        | {"origin": f"https://{client['origin']}"},
        grant,
    )
    if type(proxy["size"]) is not int or proxy != binding | {
        "origin": client["origin"],
        "size": receipt.size,
        "sha256": receipt.sha256,
    }:
        raise ValueError("acquisition and egress receipts disagree")
    digest = hashlib.sha256()
    size = 0
    destination = root / "admitted/source.webm"
    with (
        open_regular(root / "acquired/source.webm", 10005) as source,
        destination.open("xb") as target,
    ):
        while chunk := source.read(65536):
            size += len(chunk)
            if size > receipt.size or target.write(chunk) != len(chunk):
                raise ValueError("input exceeds pilot byte ceiling")
            digest.update(chunk)
        if size != receipt.size or digest.hexdigest() != receipt.sha256:
            raise ValueError("file integrity check failed")
        os.fchown(target.fileno(), 10005, 10005)
        os.fchmod(target.fileno(), 0o400)
    with (root / "admitted/receipt.json").open("x") as output:
        json.dump(client, output)
        os.fchown(output.fileno(), 10005, 10005)
        os.fchmod(output.fileno(), 0o400)
    if report:
        print(f"Admitted {size} verified bytes from the expected YouTube video.")
    return receipt


def publish(source: BinaryIO, result: Path, uid: int, gid: int) -> None:
    directory = os.open(result, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(directory)
        if info.st_uid != uid or stat.S_IMODE(info.st_mode) != 0o700:
            raise ValueError("unapproved pilot result directory")
        with os.fdopen(
            os.open(".", os.O_TMPFILE | os.O_WRONLY, 0o600, dir_fd=directory), "wb"
        ) as staged:
            shutil.copyfileobj(source, staged)
            staged.flush()
            fd = staged.fileno()
            os.fchown(fd, uid, gid)
            os.fchmod(fd, 0o400)
            os.fsync(fd)
            # linkat follows this procfs descriptor and fails if the basename already exists.
            os.link(f"/proc/self/fd/{fd}", OUTPUT_NAME, dst_dir_fd=directory, follow_symlinks=True)
    finally:
        os.close(directory)


def handoff(root: Path, grant: AttemptGrant, output: BinaryIO) -> None:
    receipt = seal(root, grant, report=False)
    with open_regular(root / "admitted/source.webm", 10005) as source:
        output.write(
            frame(
                grant.binding()
                | {
                    "origin": receipt.origin,
                    "duration": receipt.duration,
                    "size": receipt.size,
                    "sha256": receipt.sha256,
                }
            )
        )
        shutil.copyfileobj(source, output, 65536)
        output.flush()


def launch_scope(source: BinaryIO, *, legacy: bool) -> AttemptGrant:
    grant = AttemptGrant.decode(source.read(HEADER_BYTES + 1))
    if grant.processing_profile is not None or (legacy and grant.video_id != VIDEO_ID):
        raise ValueError("unapproved guest launcher scope")
    return grant


def main() -> None:
    os.umask(0o077)
    match sys.argv[1:]:
        case ["prepare-handoff"]:
            sys.stdout.buffer.write(launch_scope(sys.stdin.buffer, legacy=False).encode())
        case ["prepare-legacy", grant_file]:
            with Path(grant_file).open("rb") as source:
                sys.stdout.buffer.write(launch_scope(source, legacy=True).encode())
        case [("seal" | "handoff") as operation, directory, grant_file]:
            with Path(grant_file).open("rb") as source:
                grant = launch_scope(source, legacy=operation == "seal")
            if operation == "handoff":
                handoff(Path(directory), grant, sys.stdout.buffer)
            else:
                seal(Path(directory), grant)
        case ["publish", root, result, uid, gid]:
            with open_regular(Path(root) / "output" / OUTPUT_NAME, 10005) as source:
                publish(source, Path(result), int(uid), int(gid))
        case _:
            raise SystemExit("invalid pilot handoff arguments")


if __name__ == "__main__":
    try:
        main()
    except FileExistsError:
        raise SystemExit("pilot destination already exists") from None
    except ValueError, TypeError, KeyError, OSError, RecursionError:
        raise SystemExit("pilot seal or scope rejected") from None
