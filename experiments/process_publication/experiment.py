"""Real Procrastinate worker and fault-injection entry points."""

# ruff: noqa: S101

import asyncio
import errno
import json
import logging
import os
import signal
import sys
import time
from dataclasses import asdict
from pathlib import Path

import artifacts as files
import ownership as own
import procrastinate
from probe import HEARTBEAT, STALE, app, setup, wait_for
from supervision import CHECKPOINT_WAIT, process_state, supervise, write_event


async def wait_event(ref: own.Dispatch, phase: str, timeout: float = 6) -> None:
    async def exists() -> bool:
        return files.event(ref, phase).is_file()

    await wait_for(exists, timeout)


@app.task(name="lab.process.execute", pass_context=True)
async def execute(context: procrastinate.JobContext, job: str, generation: int, mode: str) -> None:
    assert context.job.id is not None
    ref = own.Dispatch(job, generation, context.job.id)
    owner = await own.claim(ref, context.job.worker_id)
    if owner is None:
        write_event(ref, "skipped", True)
        return
    write_event(ref, "claimed", {"at": time.monotonic(), "worker": os.getpid()})

    async def checkpoint() -> str | None:
        if mode == "boundary" and files.event(ref, "kill-worker").is_file():
            ready = json.loads(files.event(ref, "ready").read_text())
            processes = {
                "worker": process_state(os.getpid()),
                "leader": process_state(ready["pid"]),
                "descendant": process_state(ready["descendant"]),
            }
            write_event(
                ref,
                "before_worker_death",
                {name: asdict(state) for name, state in processes.items() if state},
            )
            os.kill(os.getpid(), signal.SIGKILL)
        # Inject one missed checkpoint to test the independent publication fence.
        if mode == "stale":
            return None
        if (
            mode == "ownership_hold"
            and files.event(ref, "ready").is_file()
            and not files.event(ref, "parked").exists()
        ):
            write_event(ref, "parked", True)
            os.kill(os.getpid(), signal.SIGSTOP)
        async with asyncio.timeout(CHECKPOINT_WAIT), await own.transaction() as conn:
            if await own.owns(conn, ref, owner):
                return None
            return (await own.job_state(conn, job)).state

    protected = ()
    if mode == "probe_paths":
        protected = tuple(Path(line) for line in files.event(ref, "probe").read_text().splitlines())
    modes = {
        "stale": "hold",
        "ownership_hold": "hold",
        "before_commit": "finish",
        "after_commit": "finish",
    }
    try:
        observation = await supervise(ref, modes.get(mode, mode), checkpoint, protected)
        write_event(ref, "exit", observation)
        if observation["reason"] != "exit" or observation["exit"] != 0:
            await own.mutate(ref, owner, "failed")
            return
        candidate = files.verify_copy(ref)
        write_event(ref, "verified", files.digest(candidate.read_bytes()))
        if mode == "publish_gate":
            await wait_event(ref, "publish")

        async def before_commit() -> None:
            if mode == "before_commit":
                write_event(ref, "precommit", True)
                await wait_event(ref, "commit")

        published = await files.publish(ref, owner, candidate, before_commit)
        write_event(ref, "published", {"accepted": published, "at": time.monotonic()})
        if published and mode == "after_commit":
            await wait_event(ref, "ack")
    except files.InvalidArtifact as exc:
        write_event(ref, "rejected", str(exc))
        await own.mutate(ref, owner, "failed")
    except OSError as exc:
        if exc.errno not in {errno.EEXIST, errno.ELOOP}:
            raise
        write_event(ref, "rejected", exc.errno)
        await own.mutate(ref, owner, "failed")


async def worker(queues: list[str], concurrency: int) -> None:
    logging.basicConfig(level=logging.WARNING)
    async with app.open_async():
        await app.run_worker_async(
            queues=queues,
            name=f"process-lab-{os.getpid()}",
            concurrency=concurrency,
            shutdown_graceful_timeout=0.20,
            update_heartbeat_interval=HEARTBEAT,
            stalled_worker_timeout=STALE,
            fetch_job_polling_interval=0.10,
            abort_job_polling_interval=0.10,
        )


async def configure() -> None:
    await setup()
    await own.install()
    files.initialize()


if __name__ == "__main__":
    if sys.argv[1] == "setup":
        asyncio.run(configure())
    else:
        asyncio.run(worker(sys.argv[2].split(","), int(sys.argv[3]) if len(sys.argv) > 3 else 1))
