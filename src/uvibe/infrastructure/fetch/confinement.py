"""Fail closed on missing container controls and add a Unix-only socket filter."""

import os
import socket
import stat
import sys
from pathlib import Path

from uvibe.infrastructure.confinement import (
    restrict_socket_families as restrict_socket_families,
)
from uvibe.infrastructure.fetch.local import DIAL_SOCKET, FETCH_PEER, FETCH_SOCKET

_CGROUP = Path("/sys/fs/cgroup")


def require_container() -> None:
    status = dict(
        line.split(":\t", 1)
        for line in Path("/proc/self/status").read_text().splitlines()
        if ":\t" in line
    )
    if (
        sys.platform != "linux"
        or os.getpid() != 1
        or (os.geteuid(), os.getegid()) != FETCH_PEER
        or os.getgroups() not in ([], [FETCH_PEER[1]])
        or not os.statvfs("/").f_flag & os.ST_RDONLY
        or status.get("NoNewPrivs") != "1"
        or status.get("Seccomp") != "2"
        or any(int(status[key], 16) for key in ("CapEff", "CapPrm", "CapBnd", "CapAmb"))
        or Path("/proc/self/cgroup").read_text().strip() != "0::/"
    ):
        raise RuntimeError("invalid fetch container")
    for _, name in socket.if_nameindex():
        flags = Path(f"/sys/class/net/{name}/flags").read_text()
        if name != "lo" and int(flags, 16) & 1:
            raise RuntimeError("unexpected fetch network interface")
    quota, period = (_CGROUP / "cpu.max").read_text().split()
    if (
        not 0 < int(quota) <= int(period)
        or not 0 < int((_CGROUP / "memory.max").read_text()) <= 96 * 1024**2
        or int((_CGROUP / "memory.swap.max").read_text()) != 0
        or not 0 < int((_CGROUP / "pids.max").read_text()) <= 16
    ):
        raise RuntimeError("unbounded fetch cgroup")

    directory = FETCH_SOCKET.parent
    info = directory.stat()
    space = os.statvfs(directory)
    mounts = {}
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        before, _, after = line.partition(" - ")
        point, raw_options = before.split()[4:6]
        mounts[point] = (after.split()[0], set(raw_options.split(",")))
    filesystem, options = mounts.get(str(directory), ("", set()))
    if (
        filesystem != "tmpfs"
        or not {"rw", "nodev", "nosuid", "noexec"} <= options
        or (info.st_uid, info.st_gid) != FETCH_PEER
        or stat.S_IMODE(info.st_mode) != 0o711
        or not 0 < space.f_blocks * space.f_frsize <= 65536
        or not 0 < space.f_files <= 32
        or "ro" not in mounts.get(str(DIAL_SOCKET.parent), ("", set()))[1]
        or "ro" not in mounts.get("/run/uvibe-trust", ("", set()))[1]
    ):
        raise RuntimeError("invalid fetch mounts")
