"""Apply Linux process limits and a socket-creation filter before executing FFmpeg."""

import ctypes
import errno
import os
import resource
import sys
from ctypes import c_char_p, c_int, c_uint, c_void_p

SETUP_ERROR = 78
TOOLS = frozenset({"/usr/bin/ffmpeg", "/usr/bin/ffprobe"})


def deny_socket_creation() -> None:
    # libseccomp sets no-new-privileges before loading the filter for this unprivileged process.
    seccomp = ctypes.CDLL("libseccomp.so.2")
    seccomp.seccomp_init.argtypes = [c_uint]
    seccomp.seccomp_init.restype = c_void_p
    seccomp.seccomp_syscall_resolve_name.argtypes = [c_char_p]
    seccomp.seccomp_syscall_resolve_name.restype = c_int
    seccomp.seccomp_rule_add.argtypes = [c_void_p, c_uint, c_int, c_uint]
    seccomp.seccomp_rule_add.restype = c_int
    seccomp.seccomp_load.argtypes = [c_void_p]
    seccomp.seccomp_load.restype = c_int
    seccomp.seccomp_release.argtypes = [c_void_p]
    seccomp.seccomp_release.restype = None
    context = seccomp.seccomp_init(0x7FFF0000)  # SCMP_ACT_ALLOW
    if not context:
        raise OSError("seccomp initialization failed")
    try:
        # The child receives only scratch descriptors in the executor. Prevent it from
        # opening sockets, inspecting/signalling its parent, or leaving the process group.
        for call in (
            b"socket",
            b"socketpair",
            b"io_uring_setup",
            b"ptrace",
            b"process_vm_readv",
            b"process_vm_writev",
            b"pidfd_getfd",
            b"kill",
            b"tkill",
            b"tgkill",
            b"pidfd_send_signal",
            b"rt_sigqueueinfo",
            b"rt_tgsigqueueinfo",
            b"setsid",
            b"setpgid",
            b"unlink",
            b"unlinkat",
            b"rename",
            b"renameat",
            b"renameat2",
            b"link",
            b"linkat",
            b"chmod",
            b"fchmodat",
            b"fchmodat2",
        ):
            syscall = seccomp.seccomp_syscall_resolve_name(call)
            action = 0x00050000 | errno.EPERM  # SCMP_ACT_ERRNO
            # libseccomp uses negative pseudo numbers for legacy calls absent on this ABI.
            if syscall < -1 and call in {b"unlink", b"rename", b"link", b"chmod"}:
                continue
            if syscall < 0 or seccomp.seccomp_rule_add(context, action, syscall, 0) != 0:
                raise OSError("seccomp rule installation failed")
        if seccomp.seccomp_load(context) != 0:
            raise OSError("seccomp filter installation failed")
    finally:
        seccomp.seccomp_release(context)


def main() -> None:
    executable, limit, *arguments = sys.argv[1:]
    if executable not in TOOLS:
        raise SystemExit(SETUP_ERROR)
    try:
        maximum = int(limit)
        resource.setrlimit(resource.RLIMIT_FSIZE, (maximum, maximum))
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        deny_socket_creation()
        os.execv(executable, [executable, *arguments])  # noqa: S606 - fixed executable allowlist.
    except OSError:
        raise SystemExit(SETUP_ERROR) from None


if __name__ == "__main__":
    main()
