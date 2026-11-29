"""Finite, trusted child executable with an explicit descriptor allowlist."""

import json
import os
import resource
import signal
import subprocess
import sys
import time
from errno import EACCES, EFBIG

FILE_LIMIT = 4096
LOG_CHUNK = b"x" * 4096


def terminated(_sig: int, _frame: object) -> None:
    os.write(1, b"term\n")
    raise SystemExit(23)


def main(mode: str, output: int, witness: int, data: bytes, protected: list[str]) -> None:
    signal.alarm(8)
    resource.setrlimit(resource.RLIMIT_FSIZE, (FILE_LIMIT, FILE_LIMIT))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_IGN if mode == "force" else terminated)
    released = False

    def release(_sig: int, _frame: object) -> None:
        nonlocal released
        released = True

    signal.signal(signal.SIGUSR1, release)
    descendant = None
    if mode in {"tree", "boundary"}:
        descendant = subprocess.Popen(  # noqa: S603 (fixed trusted executable)
            [sys.executable, "-I", "-c", "import time; time.sleep(8)"],
            pass_fds=(witness,),
        )
    denied = []
    for name in protected:
        try:
            fd = os.open(name, os.O_WRONLY | os.O_NOFOLLOW)
        except PermissionError as exc:
            if exc.errno != EACCES:
                raise
            denied.append(exc.errno)
        else:
            os.close(fd)
    print(
        json.dumps(
            {
                "pid": os.getpid(),
                "pgid": os.getpgrp(),
                "session": os.getsid(0),
                "descendant": descendant.pid if descendant else None,
                "uid": os.getuid(),
                "gid": os.getgid(),
                "groups": os.getgroups(),
                "denied": denied,
                "environment": sorted(os.environ),
                "fds": sorted(int(p) for p in os.listdir("/proc/self/fd")),
            }
        ),
        flush=True,
    )
    if mode == "grow":
        for _ in range(32):
            os.write(1, LOG_CHUNK)
            os.write(2, LOG_CHUNK)
        os.write(output, LOG_CHUNK)
        try:
            os.write(output, b"!")
        except OSError as exc:
            if exc.errno != EFBIG:
                raise
            os.write(2, b"file_limit\n")
            raise SystemExit(29) from None
        raise RuntimeError("file limit failed")
    if mode in {"partial", "wrong_size"}:
        os.write(output, data[:2] if mode == "partial" else data + b"!")
        raise SystemExit(17 if mode == "partial" else 0)
    if mode == "wrong_digest":
        os.write(output, b"x" * len(data))
        return
    if mode in {"coop", "force", "tree", "boundary", "hold", "deadline", "late"}:
        os.write(output, data if mode == "late" else data[:2])
        while not released:
            time.sleep(0.01)
        if mode == "late":
            os.pwrite(output, b"!", 0)
        else:
            os.ftruncate(output, 0)
            os.pwrite(output, data, 0)
        return
    os.write(output, data)


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), bytes.fromhex(sys.argv[4]), sys.argv[5:])
