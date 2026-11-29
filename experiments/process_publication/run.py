"""Start and remove a disposable Compose project and report teardown evidence."""

import json
import os
import secrets
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
IMAGE = "uvibe-process-publication-lab:3.12.0"


def run() -> int:
    docker_cli = shutil.which("docker")
    if docker_cli is None:
        raise RuntimeError("Docker CLI not found")
    project = f"uvibe-process-lab-{secrets.token_hex(6)}"
    env = os.environ | {"LAB_IMAGE": IMAGE}
    for role in ("ADMIN", "OWNER", "RUNTIME"):
        env[f"LAB_{role}_PASSWORD"] = secrets.token_hex(24)
    compose = [
        docker_cli,
        "compose",
        "--env-file",
        "/dev/null",
        "-p",
        project,
        "-f",
        str(HERE / "compose.yaml"),
    ]

    def command(
        *args: str, check: bool = True, capture: bool = False, timeout: int = 45
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(  # noqa: S603 (fixed disposable lab commands)
            [*compose, *args],
            env=env,
            check=check,
            timeout=timeout,
            text=True,
            stdout=subprocess.PIPE if capture else None,
        )

    def docker(*args: str) -> str:
        return subprocess.check_output(  # noqa: S603 (Docker CLI on trusted PATH)
            [docker_cli, *args], text=True, timeout=12
        ).strip()

    print(f"Experimental Compose project {project}", file=sys.stderr, flush=True)
    python = ["/lab/.venv/bin/python", "-m"]
    initial_uvibe = docker("ps", "-a", "--filter", "name=^uvibe-", "--format", "{{.Names}}")
    initial_volume = docker("volume", "ls", "--filter", "name=^uvibe_pgdata$", "-q")
    try:
        command("up", "-d", "--wait", "--wait-timeout", "30", "db", "lab")
        command(
            "exec",
            "-T",
            "-e",
            "LAB_ADMIN_PASSWORD",
            "-e",
            "LAB_OWNER_PASSWORD",
            "lab",
            *python,
            "experiment",
            "setup",
        )
        command("up", "-d", "--no-deps", "boundary")
        boundary_id = command("ps", "-q", "boundary", capture=True).stdout.strip()
        result = command("exec", "-T", "lab", *python, "scenarios", check=False, timeout=150)
        boundary = json.loads(docker("inspect", "--format", "{{json .State}}", boundary_id))
        top = subprocess.run(  # noqa: S603 (disposable container)
            [docker_cli, "top", boundary_id], capture_output=True, text=True, timeout=12
        )
        stopped = (
            boundary["Status"] == "exited"
            and boundary["Pid"] == 0
            and boundary["ExitCode"] == 137
            and not boundary["OOMKilled"]
            and top.returncode != 0
        )
        print(
            json.dumps(
                {
                    "scenario": "05_container_namespace",
                    "result": "PASS" if stopped else "FAIL",
                    "state": boundary["Status"],
                    "pid": boundary["Pid"],
                    "exit": boundary["ExitCode"],
                    "oom_killed": boundary["OOMKilled"],
                    "docker_top_exit": top.returncode,
                }
            ),
            flush=True,
        )
        if stopped:
            command("exec", "-T", "lab", *python, "scenarios", "boundary-cleanup", timeout=15)
        return result.returncode or int(not stopped)
    finally:
        command("down", "--volumes", "--remove-orphans", "--timeout", "3")
        label = f"label=com.docker.compose.project={project}"
        remainder = {
            "containers": docker("ps", "-a", "--filter", label, "-q"),
            "networks": docker("network", "ls", "--filter", label, "-q"),
            "volumes": docker("volume", "ls", "--filter", label, "-q"),
        }
        uvibe = docker("ps", "-a", "--filter", "name=^uvibe-", "--format", "{{.Names}}")
        volume = docker("volume", "ls", "--filter", "name=^uvibe_pgdata$", "-q")
        if any(remainder.values()) or uvibe != initial_uvibe or volume != initial_volume:
            raise RuntimeError("cleanup or preservation check failed")
        print(
            json.dumps(
                {
                    "scenario": "compose_cleanup",
                    "result": "PASS",
                    **remainder,
                    "preserved_containers": uvibe.splitlines(),
                    "preserved_volume": volume,
                }
            ),
            flush=True,
        )


if __name__ == "__main__":
    raise SystemExit(run())
