"""Harmless raw socket checks from the real Fetch container, bypassing source validation."""

import asyncio
import importlib.util
import os
import shutil
import socket
from ipaddress import ip_address
from pathlib import Path

import dns.message

from uvibe.features.media_sources.acquisition import AcquisitionRejected
from uvibe.infrastructure.fetch.confinement import restrict_socket_families
from uvibe.infrastructure.fetch.egress import dial
from uvibe.infrastructure.fetch.resolver import ControlledResolver

assert (os.geteuid(), os.getegid()) == (10004, 10001)
status = dict(
    line.split(":\t", 1)
    for line in Path("/proc/1/status").read_text().splitlines()
    if ":\t" in line
)
assert status["NoNewPrivs"] == "1" and status["Seccomp"] == "2"
assert int(status["Seccomp_filters"]) >= 2
assert not int(status["CapEff"], 16) and not int(status["CapBnd"], 16)
for file, expected in (
    ("cpu.max", "100000 100000"),
    ("memory.max", "100663296"),
    ("pids.max", "16"),
    ("memory.swap.max", "0"),
):
    assert (Path("/sys/fs/cgroup") / file).read_text().strip() == expected
assert os.statvfs("/").f_flag & os.ST_RDONLY
assert not Path("/dev/shm").is_mount()  # noqa: S108 - inspect Docker's shared-memory mount.
assert not any(
    "DATABASE" in name or "POSTGRES" in name or "PASSWORD" in name for name in os.environ
)
for path in (
    "/run/postgresql",
    "/trusted",
    "/quarantine",
    "/artifacts",
    "/run/docker.sock",
    "/var/run/docker.sock",
    "/tls/server.key",
):
    assert not Path(path).exists()
assert importlib.util.find_spec("psycopg") is None
assert all(shutil.which(tool) is None for tool in ("ffmpeg", "ffprobe", "yt-dlp"))

targets = (
    ("172.30.248.6", 443),
    ("fd42:7576:6962:65::6", 443),
    ("172.30.248.5", 5432),
    ("172.30.248.2", 53),
    ("172.30.248.3", 443),
    ("fd42:7576:6962:65::4", 443),
    ("172.30.248.1", 443),
    ("::ffff:172.30.248.6", 443),
)
for host, port in targets:
    try:
        conn = socket.create_connection((host, port), timeout=0.5)
    except OSError:
        continue
    conn.close()
    raise AssertionError("raw TCP path escaped the no-network namespace")
for host in ("172.30.248.6", "fd42:7576:6962:65::6", "172.30.248.2", "127.0.0.11"):
    family = socket.AF_INET6 if ":" in host else socket.AF_INET
    with socket.socket(family, socket.SOCK_DGRAM) as conn:
        conn.settimeout(0.25)
        try:
            payload = (
                dns.message.make_query("one.fetch.test.", "A", flags=0).to_wire()
                if host in {"172.30.248.2", "127.0.0.11"}
                else b"synthetic"
            )
            conn.sendto(payload, (host, 53))
            conn.recv(512)
        except OSError:
            continue
        raise AssertionError("raw UDP path escaped the no-network namespace")


async def probe_relay() -> None:
    restrict_socket_families()
    for family in (socket.AF_INET, socket.AF_INET6, getattr(socket, "AF_VSOCK", 40)):
        try:
            socket.socket(family, socket.SOCK_STREAM).close()
        except PermissionError:
            continue
        raise AssertionError("the additional socket filter permitted a network socket")
    for host, port in targets[:3] + targets[-1:] + (("172.30.248.3", 53), ("172.30.248.2", 443)):
        try:
            async with asyncio.timeout(2):
                sock = await dial(ip_address(host), port)
        except AcquisitionRejected:
            continue
        sock.close()
        raise AssertionError("trusted relay dialed an unapproved TCP destination")
    with await dial(ip_address("172.30.248.3"), 443) as sock:
        assert sock.family == socket.AF_UNIX
    for host, expected in (
        ("one.fetch.test", (("172.30.248.3",), ())),
        ("two.fetch.test", ((), ("fd42:7576:6962:65::4",))),
    ):
        result = await ControlledResolver().resolve(
            host, deadline=asyncio.get_running_loop().time() + 2, max_addresses=16
        )
        assert (result.ipv4, result.ipv6) == expected
    resolver = ControlledResolver()
    deadline = asyncio.get_running_loop().time() + 2
    first = asyncio.create_task(
        resolver.resolve("one.fetch.test", deadline=deadline, max_addresses=16)
    )
    await asyncio.sleep(0)
    try:
        await resolver.resolve("two.fetch.test", deadline=deadline, max_addresses=16)
    except AcquisitionRejected as exc:
        assert str(exc) == "resolver_scope_or_capacity"
    else:
        raise AssertionError("concurrent DNS resolution exceeded the configured limit")
    assert (await first).ipv4 == ("172.30.248.3",)


asyncio.run(probe_relay())
