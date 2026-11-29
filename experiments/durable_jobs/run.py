"""Orchestrate only the disposable Compose project and its database failures."""

# All /tmp locations are inside the disposable lab container.
# ruff: noqa: S108

import os
import secrets
import subprocess
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
IMAGE = "uvibe-durable-jobs-lab:3.12.0"


def run() -> int:
    project = f"uvibe-q-lab-{secrets.token_hex(6)}"
    env = os.environ | {"LAB_IMAGE": IMAGE}
    for role in ("ADMIN", "OWNER", "RUNTIME"):
        env[f"LAB_{role}_PASSWORD"] = secrets.token_hex(24)
    compose = ["docker", "compose", "--env-file", "/dev/null", "-p", project, "-f", "compose.yaml"]
    lab = ["exec", "-T", "lab"]
    probe_file = ["/lab/.venv/bin/python", "/lab/probe.py"]
    probe = [*lab, *probe_file]

    def command(*args: str, check: bool = True) -> int:
        return subprocess.run(  # noqa: S603 (fixed Compose commands)
            [*compose, *args], cwd=HERE, env=env, check=check, timeout=120
        ).returncode

    def marker(name: str, process: subprocess.Popen[bytes]) -> None:
        until = time.monotonic() + 25
        while time.monotonic() < until and process.poll() is None:
            if command(*lab, "test", "-f", f"/tmp/{name}", check=False) == 0:
                return
            time.sleep(0.15)
        msg = f"outage probe did not reach {name} (exit={process.poll()})"
        raise RuntimeError(msg)

    print(f"Experimental Compose project {project}", flush=True)
    result = 0
    try:
        command("up", "-d", "--wait", "--wait-timeout", "40")
        command(
            "exec",
            "-T",
            "-e",
            "LAB_ADMIN_PASSWORD",
            "-e",
            "LAB_OWNER_PASSWORD",
            "lab",
            *probe_file,
            "setup",
        )
        result |= command(
            "exec", "-T", "-e", "LAB_OWNER_PASSWORD", "lab", *probe_file, "upgrade", check=False
        )
        result |= command(*probe, "core", check=False)
        command(*probe, "persist-before")
        command("restart", "db")
        command("up", "-d", "--wait", "--wait-timeout", "40")
        result |= command(*probe, "persist-after", check=False)

        with subprocess.Popen(  # noqa: S603 (fixed Compose command)
            [*compose, *probe, "outage"], cwd=HERE, env=env
        ) as process:
            try:
                marker("outage-ready", process)
                command("stop", "db")
                command(*lab, "touch", "/tmp/outage-down")
                marker("outage-observed", process)
            finally:
                command("up", "-d", "--wait", "--wait-timeout", "40", "db")
                command(*lab, "touch", "/tmp/outage-up")
            result |= process.wait(timeout=40)

        print("PostgreSQL cgroup before performance", flush=True)
        command(
            "exec", "-T", "db", "cat", "/sys/fs/cgroup/cpu.stat", "/sys/fs/cgroup/memory.current"
        )
        result |= command(*probe, "performance", check=False)
        print("PostgreSQL cgroup after performance", flush=True)
        command(
            "exec", "-T", "db", "cat", "/sys/fs/cgroup/cpu.stat", "/sys/fs/cgroup/memory.current"
        )
    finally:
        command("down", "--volumes", "--remove-orphans", "--timeout", "5")
        command("ps", "-a")
    return int(result != 0)


if __name__ == "__main__":
    raise SystemExit(run())
