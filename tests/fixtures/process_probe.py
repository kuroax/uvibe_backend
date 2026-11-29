"""Trusted test child used only in the disposable worker boundary."""

import json
import os
import resource
import signal
import sys
import time
from pathlib import Path


def main() -> None:
    fd = int(sys.argv[1])
    mode = sys.argv[2]
    resource.setrlimit(resource.RLIMIT_FSIZE, (8192, 8192))
    if mode in {"resistant", "namespace"}:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    if mode in {"oversized"}:
        os.write(fd, b"0" * 16384)
        return
    descendant = None
    if mode in {"resistant", "namespace"}:
        descendant = os.fork()
        if descendant == 0:
            time.sleep(60)
            return
    denied = []
    for directory in sys.argv[3:]:
        try:
            list(Path(directory).iterdir())
        except PermissionError:
            denied.append(directory)
    os.write(
        fd,
        (
            json.dumps(
                {
                    "pid": os.getpid(),
                    "uid": os.getuid(),
                    "gid": os.getgid(),
                    "groups": os.getgroups(),
                    "caps": [
                        line
                        for line in Path("/proc/self/status").read_text().splitlines()
                        if line.startswith("CapEff:")
                    ][0].split()[1],
                    "env": sorted(os.environ),
                    "denied": denied,
                    "descendant": descendant,
                }
            )
            + "\n"
        ).encode(),
    )
    if mode == "identity":
        for pipe in (sys.stdout.buffer, sys.stderr.buffer):
            pipe.write(b"diagnostic" * 10000)
            pipe.flush()
        return
    time.sleep(60)


if __name__ == "__main__":
    main()
