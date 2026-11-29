"""Reproduce stale acknowledgements and exercise fenced dispatches with real workers."""

# Assertions belong to the lab. Barrier files live in its private tmpfs.
# ruff: noqa: S101, S108

import asyncio
import inspect
import json
import os
import signal
import subprocess
import sys
import tempfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import UTC, datetime
from importlib.metadata import version
from importlib.resources import files
from pathlib import Path
from uuid import uuid4

import ownership as own
import procrastinate
from probe import app, evidence, history, record, rows, run_checks, setup, started, wait_for, worker
from procrastinate import exceptions


class ObsoleteFailure(Exception):
    pass


class InjectedRollback(Exception):
    pass


def marker(job: str, phase: str) -> Path:
    return Path("/tmp") / f"ownership-{job}-{phase}"


async def observe(path: Path) -> bool:
    return path.is_file()


async def wait_marker(job: str, phase: str, timeout: float = 9) -> None:
    await wait_for(lambda: observe(marker(job, phase)), timeout)


@app.task(
    name="lab.ownership.execute",
    pass_context=True,
    retry=procrastinate.RetryStrategy(max_attempts=1, wait=3, retry_exceptions={ObsoleteFailure}),
)
async def execute(context: procrastinate.JobContext, job: str, generation: int, mode: str) -> None:
    assert context.job.id is not None
    ref = own.Dispatch(job, generation, context.job.id)
    owner = await own.claim(ref, context.job.worker_id)
    if owner is None:
        marker(job, f"skipped-{generation}").touch()
        return
    assert await own.mutate(ref, owner, "progress")
    marker(job, f"started-{generation}").write_text(str(os.getpid()))
    if mode in {"gate", "obsolete-success", "obsolete-failure"}:
        await wait_marker(job, f"release-{generation}", 22)
    if mode == "recoverable":
        assert await own.mutate(ref, owner, "retryable")
        return
    if mode.startswith("obsolete-"):
        observed = {
            "progress": await own.mutate(ref, owner, "progress"),
            "retryable": await own.mutate(ref, owner, "retryable"),
            "failed": await own.mutate(ref, owner, "failed"),
            "cancelled": await own.mutate(ref, owner, "cancelled"),
            "succeeded": await own.mutate(ref, owner, "succeeded", "obsolete-result"),
        }
        observed["recover"] = (await own.recover(execute, ref))[0]
        marker(job, f"mutations-{generation}").write_text(json.dumps(observed))
        if mode == "obsolete-failure":
            raise ObsoleteFailure
        return
    assert await own.mutate(ref, owner, "succeeded", f"authorized:{generation}")
    if mode == "postcommit":
        marker(job, "committed").touch()
        await wait_marker(job, f"release-{generation}", 22)


@asynccontextmanager
async def process(*args: str) -> AsyncIterator[subprocess.Popen]:
    with tempfile.TemporaryFile(mode="w+t") as log:
        child = subprocess.Popen(  # noqa: S603 (fixed interpreter and module)
            [sys.executable, "-m", "recovery_probe", *args], stdout=log, stderr=log
        )
        try:
            yield child
        except Exception, asyncio.CancelledError:
            log.seek(0)
            print(log.read()[-10000:], file=sys.stderr)
            raise
        finally:
            if child.poll() is None:
                child.send_signal(signal.SIGCONT)
                child.terminate()
                try:
                    await asyncio.to_thread(child.wait, 3)
                except subprocess.TimeoutExpired:
                    child.kill()
                    await asyncio.to_thread(child.wait, 2)


async def kill(child: subprocess.Popen) -> None:
    child.kill()
    assert await asyncio.to_thread(child.wait, 2) == -signal.SIGKILL


async def wait_status(queue_id: int, status: str) -> None:
    async def matches() -> bool:
        return await own.queue_status(queue_id) == status

    await wait_for(matches)


async def queue_rows(job: str) -> list[tuple]:
    return await rows(
        """SELECT id,status::text,attempts,worker_id,lock FROM procrastinate_jobs
           WHERE queue_name=%s ORDER BY id""",
        job,
    )


async def snapshot(job: str) -> tuple[dict, list[dict]]:
    async with await own.transaction() as conn:
        current = asdict(await own.job_state(conn, job))
        attempts = []
        for attempt in await own.attempts(conn, job):
            item = asdict(attempt)
            item["owner_set"] = item.pop("owner") is not None
            attempts.append(item)
        return current, attempts


async def replace(ref: own.Dispatch, mode: str = "finish") -> own.Dispatch:
    outcome, successor = await own.recover(execute, ref, mode)
    assert outcome == "replaced" and successor is not None
    return successor


async def rejected(job: str, expected_recover: str) -> dict:
    await wait_marker(job, "mutations-1")
    result = json.loads(marker(job, "mutations-1").read_text())
    assert result == {
        "progress": False,
        "retryable": False,
        "failed": False,
        "cancelled": False,
        "succeeded": False,
        "recover": expected_recover,
    }
    return result


async def wait_for_lock(pid: int) -> bool:
    observed = await rows(
        "SELECT wait_event_type FROM pg_stat_activity WHERE application_name=%s", f"recovery-{pid}"
    )
    return ("Lock",) in observed


async def baseline() -> None:
    name = "ownership-baseline"
    gate = str(marker(name, "release"))
    await rows("INSERT INTO lab_business.fence VALUES (%s,0,NULL,NULL) RETURNING key", name)
    job = await record.configure(queue=name).defer_async(key=name, mode="stale", gate=gate)
    ref = own.Dispatch(name, 1, job)
    async with process("worker", name) as first:
        assert (await started(job))[0][0] == first.pid
        first_worker = (await queue_rows(name))[0][3]
        first.send_signal(signal.SIGSTOP)
        await wait_for(lambda: own.stalled(ref))
        async with process("worker", name) as second:
            await rows("UPDATE lab_business.fence SET token=1 WHERE key=%s RETURNING token", name)
            await app.job_manager.retry_job_by_id_async(job, retry_at=datetime.now(UTC))
            assert (await started(job, 1))[0][0] == second.pid

            async def replacement_published() -> bool:
                return await rows(
                    "SELECT token, unsafe, safe FROM lab_business.fence WHERE key=%s", name
                ) == [(1, 1, 1)]

            await wait_for(replacement_published)
            claimed = (await queue_rows(name))[0]
            assert claimed[1] == "doing" and claimed[3] != first_worker
            Path(gate).touch()
            first.send_signal(signal.SIGCONT)
            await wait_status(job, "succeeded")
            values = await rows(
                "SELECT token, unsafe, safe FROM lab_business.fence WHERE key=%s", name
            )
            assert values == [(1, 0, 1)]
            assert await rows(
                "SELECT finished FROM lab_business.run WHERE job_id=%s AND attempt=1",
                job,
            ) == [(None,)]
            Path(gate + "-replacement").touch()
    evidence(
        "01_baseline",
        result="PASS",
        queue_id=job,
        workers=[first_worker, claimed[3]],
        worker_pids=[first.pid, second.pid],
        business_generations=[0, 1],
        business=["generation 0 running", "generation 1 authorized", [1, 1, 1], values[0]],
        old_ack_during_replacement=True,
        queue_events=[e for e, _ in await history(job)],
    )


async def confirmed_crash() -> None:
    name = "crashed"
    first = await own.create(execute, name, "gate")
    async with process("worker", name) as worker_process:
        await wait_marker(name, "started-1")
        assert await own.recover(execute, first) == ("ineligible", None)
        await kill(worker_process)
    await wait_for(lambda: own.stalled(first))
    successor = await replace(first)
    async with process("worker", name):
        await wait_status(successor.queue_id, "succeeded")
    business = await snapshot(name)
    assert business[0]["result"] == "authorized:2"
    assert [a["state"] for a in business[1]] == ["superseded", "succeeded"]
    assert await own.queue_status(first.queue_id) == "doing"
    evidence(
        "02_crash",
        result="PASS",
        worker_exit=worker_process.returncode,
        business=business,
        queue=await queue_rows(name),
    )


async def stale_completion() -> None:
    name = "stale-success"
    first = await own.create(execute, name, "obsolete-success")
    async with process("worker", name) as original:
        await wait_marker(name, "started-1")
        original.send_signal(signal.SIGSTOP)
        await wait_for(lambda: own.stalled(first))
        successor = await replace(first, "gate")
        async with process("worker", name):
            await wait_marker(name, "started-2")
            assert await own.queue_status(first.queue_id) == "doing"
            during = await snapshot(name)
            assert during[0]["result"] is None and during[0]["progress"] == 1
            assert not await own.mutate(successor, uuid4(), "succeeded", "wrong-owner")
            marker(name, "release-1").touch()
            original.send_signal(signal.SIGCONT)
            denied = await rejected(name, "superseded")
            await wait_status(first.queue_id, "succeeded")
            queue_during = await queue_rows(name)
            assert [q[1] for q in queue_during] == ["succeeded", "doing"]
            assert await snapshot(name) == during
            marker(name, "release-2").touch()
            await wait_status(successor.queue_id, "succeeded")
    end = await snapshot(name)
    assert end[0]["result"] == "authorized:2" and len(end[1]) == 2
    evidence(
        "03_stale_finish",
        result="PASS",
        denied=denied,
        during=queue_during,
        business=end,
        queue=await queue_rows(name),
    )


async def start_obsolete_retry(name: str, *, cancel_pending: bool = False) -> None:
    first = await own.create(execute, name, "obsolete-failure")
    async with process("worker", name) as original:
        await wait_marker(name, "started-1")
        original.send_signal(signal.SIGSTOP)
        await wait_for(lambda: own.stalled(first))
        successor = await replace(first, "gate")
        async with process("worker", name):
            await wait_marker(name, "started-2")
            before = await snapshot(name)
            marker(name, "release-1").touch()
            original.send_signal(signal.SIGCONT)
            denied = await rejected(name, "superseded")
            await wait_status(first.queue_id, "todo")
            pending = await queue_rows(name)
            assert [(q[1], q[2]) for q in pending] == [("todo", 1), ("doing", 0)]
            if cancel_pending:
                assert await own.reconcile(first) == "cancelled_pending"
                assert await own.reconcile(first) == "settled"
            else:
                # Startup may prune the first worker's registration. Give the
                # obsolete replay a registered worker regardless of that race.
                async with process("worker", name):
                    await wait_marker(name, "skipped-1")
                    await wait_status(first.queue_id, "succeeded")
            assert await snapshot(name) == before
            assert await own.queue_status(successor.queue_id) == "doing"
            marker(name, "release-2").touch()
            await wait_status(successor.queue_id, "succeeded")
    end = await snapshot(name)
    assert end[0]["result"] == "authorized:2" and end[0]["budget"] == 3
    assert len(end[1]) == 2
    final = await queue_rows(name)
    assert [(q[1], q[2]) for q in final] == [
        ("cancelled", 1) if cancel_pending else ("succeeded", 2),
        ("succeeded", 1),
    ]
    evidence(
        "10_pending_obsolete" if cancel_pending else "04_stale_retry",
        result="PASS",
        denied=denied,
        pending=pending,
        queue=final,
        business=end,
        events=[e for e, _ in await history(first.queue_id)],
    )


async def stale_failure() -> None:
    await start_obsolete_retry("stale-failure")


def dispatch_args(ref: own.Dispatch) -> tuple[str, str, str]:
    return ref.job, str(ref.generation), str(ref.queue_id)


async def concurrent_recovery() -> None:
    name = "concurrent"
    first = await own.create(execute, name, "gate")
    async with process("worker", name) as first_worker:
        await wait_marker(name, "started-1")
        await kill(first_worker)
    await wait_for(lambda: own.stalled(first))
    args = dispatch_args(first)
    async with process("coordinator", *args, "leader") as leader:
        await wait_marker(name, "leader-locked")
        async with process("coordinator", *args, "follower") as follower:
            await wait_for(lambda: wait_for_lock(follower.pid), 3)
            # The leader has staged its transaction. A third connection sees only the old attempt.
            assert len((await snapshot(name))[1]) == 1 and len(await queue_rows(name)) == 1
            marker(name, "leader-release").touch()
            for child in (leader, follower):
                assert await asyncio.to_thread(child.wait, 5) == 0
    decisions = [json.loads(marker(name, role).read_text()) for role in ("leader", "follower")]
    assert [decision[0] for decision in decisions] == ["replaced", "superseded"]
    queue = await queue_rows(name)
    assert [row[1] for row in queue] == ["doing", "todo"] and len((await snapshot(name))[1]) == 2
    evidence(
        "05_concurrent",
        result="PASS",
        postgres_wait="Lock",
        coordinators=[leader.pid, follower.pid],
        decisions=decisions,
        queue=queue,
        business=await snapshot(name),
    )


async def recovery_rollback() -> None:
    name = "rollback"
    first = await own.create(execute, name, "recoverable")
    async with process("worker", name):
        await wait_status(first.queue_id, "succeeded")
    before = await snapshot(name)
    assert before[0]["state"] == "retryable"
    staged: list[int] = []

    async def interrupt(replacement: own.Dispatch) -> None:
        staged.append(replacement.queue_id)
        assert await own.queue_status(replacement.queue_id) is None
        assert await snapshot(name) == before
        raise InjectedRollback

    try:
        await own.recover(execute, first, after_enqueue=interrupt)
    except InjectedRollback:
        pass
    else:
        raise AssertionError("expected injected failure after enqueue")
    assert len(staged) == 1 and await own.queue_status(staged[0]) is None
    assert await snapshot(name) == before
    blocker = await record.configure(
        queue="rollback-blocker", queueing_lock=own.lock_key(name, 2)
    ).defer_async(key="rollback-blocker")
    try:
        await own.recover(execute, first)
    except exceptions.AlreadyEnqueued as exc:
        failure = type(exc).__name__
    else:
        raise AssertionError("expected a real queue unique-constraint conflict")
    assert await snapshot(name) == before and len(await queue_rows(name)) == 1
    assert await app.job_manager.cancel_job_by_id_async(blocker)
    successor = await replace(first)
    assert successor.generation == 2 and successor.queue_id != staged[0]
    evidence(
        "06_rollback",
        result="PASS",
        rolled_back_queue_id=staged[0],
        enqueue_failure=failure,
        conflict_row=blocker,
        queue=await queue_rows(name),
        business_before=before,
        business_after_retry=await snapshot(name),
    )


async def completion_before_ack() -> None:
    name = "committed-result"
    first = await own.create(execute, name, "postcommit")
    async with process("worker", name) as original:
        await wait_marker(name, "committed")
        business = await snapshot(name)
        assert business[0]["result"] == "authorized:1"
        assert await own.queue_status(first.queue_id) == "doing"
        await kill(original)
    await wait_for(lambda: own.stalled(first))
    assert await own.recover(execute, first) == ("terminal", None)

    # Deliberately exercise administrative replay of the already terminal business attempt.
    await app.job_manager.retry_job_by_id_async(first.queue_id, retry_at=datetime.now(UTC))
    async with process("worker", name):
        await wait_marker(name, "skipped-1")
        await wait_status(first.queue_id, "succeeded")
    assert await own.reconcile(first) == "settled"
    assert await snapshot(name) == business
    traces = [e for e, _ in await history(first.queue_id)]
    assert traces.count("started") == 2 and traces.count("succeeded") == 1
    evidence(
        "07_commit_before_ack",
        result="PASS",
        business=business,
        queue=await queue_rows(name),
        queue_events=traces,
        replay_skipped=True,
    )


async def cancellation_race(leader: str) -> dict:
    name = f"cancel-{leader}-first"
    first = await own.create(execute, name, "obsolete-success")
    async with process("worker", name) as old:
        await wait_marker(name, "started-1")
        old.send_signal(signal.SIGSTOP)
        await wait_for(lambda: own.stalled(first))
        locked = asyncio.Event()
        release = asyncio.Event()

        async def pause() -> None:
            locked.set()
            async with asyncio.timeout(4):
                await release.wait()

        async def pause_after_enqueue(_: own.Dispatch) -> None:
            await pause()

        async with asyncio.TaskGroup() as group:
            if leader == "cancel":
                cancelling = group.create_task(own.cancel(name, before_commit=pause))
                await locked.wait()
                recovering = group.create_task(own.recover(execute, first))
            else:
                recovering = group.create_task(
                    own.recover(execute, first, after_enqueue=pause_after_enqueue)
                )
                await locked.wait()
                cancelling = group.create_task(own.cancel(name))
            await wait_for(lambda: wait_for_lock(os.getpid()), 3)
            release.set()
        assert cancelling.result() is True
        decision, successor = recovering.result()
        assert decision == ("terminal" if leader == "cancel" else "replaced")
        if successor:
            assert await own.reconcile(successor) == "cancelled_pending"
        marker(name, "release-1").touch()
        old.send_signal(signal.SIGCONT)
        await rejected(name, "terminal")
        await wait_status(first.queue_id, "succeeded")
    end = await snapshot(name)
    assert end[0]["state"] == "cancelled" and end[0]["result"] is None
    assert len(end[1]) == (1 if leader == "cancel" else 2)
    assert end[1][-1]["state"] == "cancelled"
    return {"decision": decision, "business": end, "queue": await queue_rows(name)}


async def cancellation_races() -> None:
    results = {leader: await cancellation_race(leader) for leader in ("cancel", "recover")}
    assert not await own.cancel("committed-result")
    evidence(
        "08_cancel_recovery",
        result="PASS",
        lock_wait=True,
        outcomes=results,
        cancellation_after_success=False,
    )


async def recovery_budget() -> None:
    name = "budget"
    ref = await own.create(execute, name, "recoverable", budget=3)
    observations = []
    async with process("worker", name):
        for generation in (1, 2, 3):
            assert ref.generation == generation
            await wait_status(ref.queue_id, "succeeded")
            assert (await snapshot(name))[0]["state"] == "retryable"
            outcome, successor = await own.recover(execute, ref, "recoverable")
            observations.append(outcome)
            if successor:
                ref = successor
        assert observations == ["replaced", "replaced", "exhausted"]
        for _ in range(3):
            assert await own.recover(execute, ref) == ("terminal", None)
    current, attempts = await snapshot(name)
    assert current["state"] == "failed" and current["result"] is None
    assert [a["state"] for a in attempts] == ["superseded", "superseded", "failed"]
    queue = await queue_rows(name)
    assert len(queue) == 3 and all(q[1] == "succeeded" for q in queue)
    evidence(
        "09_budget",
        result="PASS",
        decisions=observations,
        final=current,
        attempts=attempts,
        queue=queue,
        repeated_terminal_rejections=3,
    )


async def reconciliation() -> None:
    # Earlier scenarios supply genuine completed-obsolete and completed-business histories.
    for name in ("stale-success", "committed-result"):
        _, attempts = await snapshot(name)
        first = own.Dispatch(name, attempts[0]["generation"], attempts[0]["queue_id"])
        assert await own.reconcile(first) == "settled"
    await start_obsolete_retry("obsolete-pending-cleanup", cancel_pending=True)

    name = "crashed"
    before = await snapshot(name)
    first = own.Dispatch(name, 1, before[1][0]["queue_id"])
    assert await own.queue_status(first.queue_id) == "doing"
    await wait_for(lambda: own.stalled(first))
    async with process("reconcile", *dispatch_args(first)) as coordinator:
        await wait_marker(name, "repair-committed")
        assert await own.queue_status(first.queue_id) == "failed"
        await kill(coordinator)
    assert await own.reconcile(first) == "settled"
    assert await snapshot(name) == before

    name = "concurrent"
    unchanged = await snapshot(name)
    historical = own.Dispatch(name, 1, unchanged[1][0]["queue_id"])
    await wait_for(lambda: own.stalled(historical))
    closed = asyncio.Event()
    release = asyncio.Event()

    async def pause() -> None:
        closed.set()
        async with asyncio.timeout(4):
            await release.wait()

    async with asyncio.TaskGroup() as group:
        leader = group.create_task(own.reconcile(historical, after_close=pause))
        await closed.wait()
        follower = group.create_task(own.reconcile(historical))
        await wait_for(lambda: wait_for_lock(os.getpid()), 3)
        release.set()
    assert [leader.result(), follower.result()] == ["closed_stalled", "settled"]
    assert await snapshot(name) == unchanged
    concurrent_queue = await queue_rows(name)
    assert [q[1] for q in concurrent_queue] == ["failed", "todo"]

    name = "unacknowledged-result"
    terminal = await own.create(execute, name, "postcommit")
    async with process("worker", name) as old:
        await wait_marker(name, "committed")
        result = await snapshot(name)
        assert await own.reconcile(terminal) == "live_obsolete"
        await kill(old)
    await wait_for(lambda: own.stalled(terminal))
    assert await own.reconcile(terminal) == "closed_stalled"
    assert await own.reconcile(terminal) == "settled"
    assert await snapshot(name) == result
    assert await own.queue_status(terminal.queue_id) == "failed"
    evidence(
        "10_reconciliation",
        result="PASS",
        interrupted_after_queue_close=True,
        interrupted_exit=coordinator.returncode,
        concurrent=[leader.result(), follower.result()],
        concurrent_queue=concurrent_queue,
        retained_queue=await queue_rows("crashed"),
        terminal_business=result,
        terminal_queue=await queue_rows(name),
        categories=[
            "obsolete completion",
            "obsolete retry",
            "terminal before ack",
            "stalled obsolete",
        ],
    )


def inspect_release() -> None:
    manager = type(app.job_manager)
    schema = files("procrastinate").joinpath("sql", "schema.sql").read_text()
    queries = files("procrastinate").joinpath("sql", "queries.sql").read_text()
    assert "finish_job_by_id_async" in inspect.getsource(manager.finish_job)
    assert '"finish_job"' in inspect.getsource(manager.finish_job_by_id_async)
    assert '"retry_job"' in inspect.getsource(manager.retry_job_by_id_async)
    expected = {
        "procrastinate_fetch_job_v2": "SET status = 'doing', worker_id = p_worker_id",
        "procrastinate_finish_job_v1": "WHERE id = job_id AND status IN ('todo', 'doing')",
        "procrastinate_retry_job_v2": "WHERE id = job_id AND status IN ('doing', 'failed')",
    }
    for function, predicate in expected.items():
        body = schema.split("CREATE FUNCTION " + function, 1)[1].split("$$;", 1)[0]
        assert predicate in body
        if function != "procrastinate_fetch_job_v2":
            assert "worker_id" not in body
    assert "last_heartbeat" in queries and "seconds_since_heartbeat" in queries
    evidence(
        "installed_release",
        result="PASS",
        release=version("procrastinate"),
        sql=expected,
        finish=inspect.signature(manager.finish_job),
        retry=inspect.signature(manager.retry_job_by_id_async),
        cancel=inspect.signature(manager.cancel_job_by_id_async),
        stalled=inspect.signature(manager.get_stalled_jobs),
    )


async def main() -> int:
    match sys.argv[1:]:
        case ["setup"]:
            await setup()
            await own.install()
        case ["inspect-release"]:
            inspect_release()
        case ["worker", name]:
            await worker(name, 1, 0.3)
        case ["coordinator", job, generation, queue_id, role]:
            ref = own.Dispatch(job, int(generation), int(queue_id))

            async def pause(_: own.Dispatch) -> None:
                marker(job, "leader-locked").touch()
                await wait_marker(job, "leader-release", 5)

            async with app.open_async():
                outcome, replacement = await own.recover(
                    execute,
                    ref,
                    after_enqueue=pause if role == "leader" else None,
                )
            marker(job, role).write_text(
                json.dumps([outcome, asdict(replacement) if replacement else None])
            )
        case ["reconcile", job, generation, queue_id]:
            ref = own.Dispatch(job, int(generation), int(queue_id))

            async def interrupt() -> None:
                marker(job, "repair-committed").touch()
                await wait_marker(job, "repair-release", 12)

            async with app.open_async():
                await own.reconcile(ref, after_close=interrupt)
        case ["all"]:
            return await run_checks(
                baseline,
                confirmed_crash,
                stale_completion,
                stale_failure,
                concurrent_recovery,
                recovery_rollback,
                completion_before_ack,
                cancellation_races,
                recovery_budget,
                reconciliation,
            )
        case _:
            raise ValueError("unknown ownership probe")
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
