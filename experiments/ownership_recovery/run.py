"""Run the recovery probes in the previous lab's Compose topology with fresh data."""

import os
import secrets
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
IMAGE = "uvibe-ownership-recovery-lab:3.12.0"


def run() -> int:
    project = f"uvibe-recovery-lab-{secrets.token_hex(6)}"
    env = os.environ | {"LAB_IMAGE": IMAGE}
    for role in ("ADMIN", "OWNER", "RUNTIME"):
        env[f"LAB_{role}_PASSWORD"] = secrets.token_hex(24)
    compose = [
        "docker",
        "compose",
        "--env-file",
        "/dev/null",
        "-p",
        project,
        "-f",
        str(HERE.parent / "durable_jobs" / "compose.yaml"),
    ]

    def command(*args: str, check: bool = True, timeout: int = 45) -> int:
        return subprocess.run(  # noqa: S603 (fixed commands and disposable project)
            [*compose, *args], env=env, check=check, timeout=timeout
        ).returncode

    print(f"Experimental Compose project {project}", flush=True)
    probe = ["lab", "/lab/.venv/bin/python", "-m", "recovery_probe"]
    try:
        command("up", "-d", "--wait", "--wait-timeout", "35")
        command(
            "exec", "-T", "-e", "LAB_ADMIN_PASSWORD", "-e", "LAB_OWNER_PASSWORD", *probe, "setup"
        )
        command("exec", "-T", *probe, "inspect-release")
        return command("exec", "-T", *probe, "all", check=False, timeout=210)
    finally:
        command("down", "--volumes", "--remove-orphans", "--timeout", "5")
        command("ps", "-a")


if __name__ == "__main__":
    raise SystemExit(run())
