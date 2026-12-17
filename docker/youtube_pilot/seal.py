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
from uuid import UUID

MAX_BYTES = 32 * 1024**2
MAX_RECEIPT_BYTES = 4096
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
        payload = file.read(MAX_RECEIPT_BYTES + 1)
        if not 0 < len(payload) <= MAX_RECEIPT_BYTES:
            raise ValueError("invalid receipt size")
        data = json.loads(payload)
        if not isinstance(data, dict):
            raise ValueError("invalid receipt structure")
        return data


def seal(root: Path, *, report: bool = True) -> None:
    client = read_receipt(root / "acquired/receipt.json", 10005)
    proxy = read_receipt(root / "claim/proxy.json", 10006)
    agreed = {key: client[key] for key in ("video_id", "size", "sha256", "origin")}
    expected_size = proxy["size"]
    if (
        agreed != proxy
        or client["video_id"] != VIDEO_ID
        or type(client["size"]) is not int
        or type(expected_size) is not int
        or not 0 < expected_size <= MAX_BYTES
    ):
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
            if size > expected_size or target.write(chunk) != len(chunk):
                raise ValueError("input exceeds pilot byte ceiling")
            digest.update(chunk)
        if size != expected_size or digest.hexdigest() != proxy["sha256"]:
            raise ValueError("file integrity check failed")
        os.fchown(target.fileno(), 10005, 10005)
        os.fchmod(target.fileno(), 0o400)
    with (root / "admitted/receipt.json").open("x") as receipt:
        json.dump(client, receipt)
        os.fchown(receipt.fileno(), 10005, 10005)
        os.fchmod(receipt.fileno(), 0o400)
    if report:
        print(f"Admitted {size} verified bytes from the expected YouTube video.")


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


def handoff(
    root: Path, acquisition_id: str, conversion_token: str, boundary_id: str, output: BinaryIO
) -> None:
    for identity in (acquisition_id, conversion_token, boundary_id):
        if str(UUID(identity)) != identity:
            raise ValueError("invalid pilot handoff identity")
    seal(root, report=False)
    receipt = read_receipt(root / "admitted/receipt.json", 10005)
    header = {
        "acquisition_id": acquisition_id,
        "conversion_token": conversion_token,
        "boundary_id": boundary_id,
        "video_id": receipt["video_id"],
        "origin": f"https://{receipt['origin']}",
        "duration": receipt["duration"],
        "size": receipt["size"],
        "sha256": receipt["sha256"],
    }
    with open_regular(root / "admitted/source.webm", 10005) as source:
        output.write(json.dumps(header, allow_nan=False).encode("ascii") + b"\n")
        shutil.copyfileobj(source, output, 65536)
        output.flush()


if __name__ == "__main__":
    os.umask(0o077)
    if len(sys.argv) == 2:
        try:
            seal(Path(sys.argv[1]))
        except KeyError, TypeError, ValueError, OSError:
            raise SystemExit("pilot input integrity check failed") from None
    elif len(sys.argv) == 6 and sys.argv[1] == "handoff":
        _, _, root, acquisition, attempt, boundary = sys.argv
        try:
            handoff(Path(root), acquisition, attempt, boundary, sys.stdout.buffer)
        except KeyError, TypeError, ValueError, OSError:
            raise SystemExit("pilot source handoff failed") from None
    elif len(sys.argv) == 6 and sys.argv[1] == "publish":
        _, _, root, result, uid, gid = sys.argv
        try:
            with open_regular(Path(root) / "output" / OUTPUT_NAME, 10005) as source:
                publish(source, Path(result), int(uid), int(gid))
        except FileExistsError:
            raise SystemExit("pilot result already exists") from None
        except ValueError, OSError:
            raise SystemExit("pilot result publication failed") from None
    else:
        raise SystemExit("invalid pilot handoff arguments")
