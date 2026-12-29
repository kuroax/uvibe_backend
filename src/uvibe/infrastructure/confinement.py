"""Linux seccomp rules for isolated parsers."""

import ctypes
import errno
import os
import socket


class _Argument(ctypes.Structure):
    # struct scmp_arg_cmp
    _fields_ = [
        ("argument", ctypes.c_uint),
        ("operation", ctypes.c_int),
        ("first", ctypes.c_uint64),
        ("second", ctypes.c_uint64),
    ]


def restrict_socket_families(*, extraction: bool = False, loopback_proxy: bool = False) -> None:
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
        # The live parser uses IPv4 in a loopback-only namespace.
        family = socket.AF_INET if loopback_proxy else socket.AF_UNIX
        disallowed = _Argument(0, 1, family, 0)  # SCMP_CMP_NE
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
                    context, deny, syscall, count, ctypes.byref(disallowed)
                )
                != 0
            ):
                raise RuntimeError("fetch seccomp rule failed")
        if seccomp.seccomp_load(context) != 0:
            raise RuntimeError("fetch seccomp load failed")
    finally:
        seccomp.seccomp_release(context)
