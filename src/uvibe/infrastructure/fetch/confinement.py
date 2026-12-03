"""Fail closed on missing container controls and add a Unix-only socket filter."""

import ctypes
import errno
import os
import socket
import stat
import sys
from pathlib import Path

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


class _Argument(ctypes.Structure):
    # struct scmp_arg_cmp
    _fields_ = [
        ("argument", ctypes.c_uint),
        ("operation", ctypes.c_int),
        ("first", ctypes.c_uint64),
        ("second", ctypes.c_uint64),
    ]


def restrict_socket_families(*, extraction: bool = False) -> None:
    seccomp = ctypes.CDLL("libseccomp.so.2")
    seccomp.seccomp_init.argtypes = [ctypes.c_uint32]
    seccomp.seccomp_init.restype = ctypes.c_void_p
    seccomp.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    seccomp.seccomp_rule_add_array.argtypes = [
        ctypes.c_void_p,
        ctypes.c_uint32,
        ctypes.c_int,
        ctypes.c_uint,
        ctypes.POINTER(_Argument),
    ]
    seccomp.seccomp_load.argtypes = [ctypes.c_void_p]
    seccomp.seccomp_release.argtypes = [ctypes.c_void_p]
    seccomp.seccomp_release.restype = None
    context = seccomp.seccomp_init(0x7FFF0000)  # SCMP_ACT_ALLOW
    if not context:
        raise RuntimeError("fetch seccomp initialization failed")
    try:
        deny = 0x00050000 | errno.EPERM  # SCMP_ACT_ERRNO
        non_unix = _Argument(0, 1, socket.AF_UNIX, 0)  # SCMP_CMP_NE
        denied: tuple[bytes, ...] = (b"io_uring_setup",)
        if extraction:
            # The evaluation runs one synchronous parser inside the existing attempt.
            denied += (b"execve", b"execveat", b"clone", b"clone3")
            if os.uname().machine == "x86_64":
                denied += (b"fork", b"vfork")
        for name in (b"socket", b"socketpair", *denied):
            syscall = seccomp.seccomp_syscall_resolve_name(name)
            count = int(name in (b"socket", b"socketpair"))
            if (
                syscall < 0
                or seccomp.seccomp_rule_add_array(
                    context, deny, syscall, count, ctypes.byref(non_unix)
                )
                != 0
            ):
                raise RuntimeError("fetch seccomp rule failed")
        if seccomp.seccomp_load(context) != 0:
            raise RuntimeError("fetch seccomp load failed")
    finally:
        seccomp.seccomp_release(context)
