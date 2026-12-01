"""Own the lifetime of one disposable Docker Fetch/dialer pair from the host."""

import json
import re
import subprocess
import sys
import time
from pathlib import Path
from uuid import UUID

WALL_SECONDS = 14
ENGINE_SECONDS = 4
GENERATION_LABEL = "uvibe.fetch-boundary"


def docker(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        ["docker", "container", *args],  # noqa: S607
        capture_output=True,
        text=True,
        timeout=ENGINE_SECONDS,
        check=check,
    )


def inspect_pair(generation: str, ids: tuple[str, str]) -> list[dict]:
    observed = json.loads(docker("inspect", *ids).stdout)
    if len(observed) != len(ids):
        raise RuntimeError("Missing runtime identity")
    states = []
    for role, identity, container in zip(("fetch", "dialer"), ids, observed, strict=True):
        labels = container["Config"]["Labels"]
        if (
            container["Id"] != identity
            or labels.get(GENERATION_LABEL) != generation
            or labels.get("uvibe.fetch-role") != role
            or container["HostConfig"]["RestartPolicy"]["Name"] != "no"
            or container["RestartCount"] != 0
        ):
            raise RuntimeError("Runtime identity or restart policy changed")
        states.append(container["State"])
    return states


def supervise(generation: str, fetch: str, dialer: str, finish: Path) -> None:
    ids = (fetch, dialer)
    if UUID(hex=generation).hex != generation or fetch == dialer:
        raise ValueError("Invalid execution generation or duplicate runtime identity")
    if any(not re.fullmatch(r"[a-f0-9]{64}", identity) for identity in ids):
        raise ValueError("Full Docker container IDs required")
    if any(state["Status"] != "created" for state in inspect_pair(generation, ids)):
        raise RuntimeError("Deadline must be armed before either runtime starts")

    started = time.monotonic()
    deadline = started + WALL_SECONDS
    docker("start", *ids)
    while (remaining := deadline - time.monotonic()) > 0:
        if finish.exists():
            break
        time.sleep(min(remaining, 0.05))

    reason = "deadline" if time.monotonic() >= deadline else "finished"
    signalled_at = time.monotonic()
    # A naturally exiting container may race with kill. Inspect both regardless of its result.
    docker("kill", "--signal", "SIGKILL", *ids, check=False)
    states = inspect_pair(generation, ids)
    if any(
        state["Status"] != "exited" or state["Pid"] != 0 or state["Running"] or state["Restarting"]
        for state in states
    ):
        raise RuntimeError("Could not independently verify both runtime exits")
    for role, identity, state in zip(("fetch", "dialer"), ids, states, strict=True):
        print(
            f"generation={generation} role={role} id={identity} status=exited pid=0 "
            f"code={state['ExitCode']} oom={state['OOMKilled']} finished={state['FinishedAt']}"
        )
    print(
        f"reason={reason} signal_at={signalled_at - started:.3f}s "
        f"verified_at={time.monotonic() - started:.3f}s"
    )


if __name__ == "__main__":
    generation, fetch, dialer, finish = sys.argv[1:]
    supervise(generation, fetch, dialer, Path(finish))
