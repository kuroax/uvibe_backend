"""Deterministic fault scenarios against PostgreSQL and separate worker processes."""

# ruff: noqa: S101

import asyncio
import errno
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import traceback
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import artifacts as files
import ownership as own
from experiment import execute, wait_event
from probe import app, evidence, rows, wait_for
from supervision import CHILD_UID, TERM_GRACE, live_group, process_state, send_group

Scenario = Callable[[], Awaitable[dict[str, object]]]


def job() -> str:
    return uuid4().hex


def mark(ref: own.Dispatch, phase: str) -> None:
    files.event(ref, phase).touch()


async def observed(ref: own.Dispatch, phase: str) -> dict:
    await wait_event(ref, phase)
    return json.loads(files.event(ref, phase).read_text())


async def state(ref: own.Dispatch) -> own.Job:
    async with await own.transaction() as conn:
        return await own.job_state(conn, ref.job)


async def status(ref: own.Dispatch, expected: str) -> None:
    async def matches() -> bool:
        return await own.queue_status(ref.queue_id) == expected

    await wait_for(matches)


@asynccontextmanager
async def worker(*queues: str, concurrency: int = 1) -> AsyncIterator[subprocess.Popen]:
    with tempfile.TemporaryFile(mode="w+t") as log:
        runner = subprocess.Popen(  # noqa: S603 (fixed worker arguments)
            [sys.executable, "-m", "experiment", "worker", ",".join(queues), str(concurrency)],
            stdout=log,
            stderr=log,
            env={"LAB_RUNTIME_PASSWORD": os.environ["LAB_RUNTIME_PASSWORD"]},
        )
        try:
            yield runner
        except Exception, asyncio.CancelledError:
            log.seek(max(0, log.seek(0, os.SEEK_END) - 6000))
            print(log.read(), file=sys.stderr)
            raise
        finally:
            if runner.poll() is None:
                runner.send_signal(signal.SIGCONT)
                runner.terminate()
                try:
                    await asyncio.to_thread(runner.wait, 2)
                except subprocess.TimeoutExpired:
                    runner.kill()
                    await asyncio.to_thread(runner.wait, 2)


async def kill(runner: subprocess.Popen) -> None:
    runner.kill()
    assert await asyncio.to_thread(runner.wait, 2) == -signal.SIGKILL
    assert process_state(runner.pid) is None


async def absent(pid: int) -> bool:
    return process_state(pid) is None


async def replace(ref: own.Dispatch, mode: str = "finish") -> own.Dispatch:
    outcome, successor = await own.recover(execute, ref, mode)
    assert outcome == "replaced" and successor is not None
    assert successor.generation == ref.generation + 1 and successor.queue_id != ref.queue_id
    return successor


async def running(ref: own.Dispatch) -> dict:
    ready = await observed(ref, "ready")
    current = process_state(ready["pid"])
    assert current and current.state != "Z" and current.group == current.session == ready["pid"]
    return ready


async def wait_locked(pid: int) -> bool:
    return bool(
        await rows(
            """SELECT pid FROM pg_stat_activity WHERE application_name=%s
               AND wait_event_type='Lock' AND cardinality(pg_blocking_pids(pid)) > 0""",
            f"recovery-{pid}",
        )
    )


async def assert_result(ref: own.Dispatch) -> tuple[str, bytes]:
    visible = await files.visible(ref.job)
    assert visible == (files.canonical(ref).name, files.payload(ref.generation))
    return visible


def ms(delta: float) -> float:
    return round(delta * 1000, 1)


async def normal() -> dict[str, object]:
    ref = await own.create(execute, job(), "publish_gate")
    assert await files.visible(ref.job) is None
    async with worker(ref.job):
        ready = await observed(ref, "ready")
        outcome = await observed(ref, "exit")
        await wait_event(ref, "verified")
        assert not await own.claim(ref, None)
        async with await own.transaction() as conn:
            (attempt,) = await own.attempts(conn, ref.job)
        assert attempt.owner is not None
        assert not await own.mutate(ref, uuid4(), "progress")
        unrelated = own.Dispatch(ref.job, ref.generation, ref.queue_id + 1000)
        assert not await own.mutate(unrelated, attempt.owner, "progress")
        assert await own.mutate(ref, attempt.owner, "progress")
        mark(ref, "publish")
        await status(ref, "succeeded")
    name, data = await assert_result(ref)
    assert outcome["exit"] == 0 and outcome["reaped"]
    assert ready["pid"] == ready["pgid"] == ready["session"] == outcome["pid"]
    assert await absent(ready["pid"])
    assert await observed(ref, "verified") == files.digest(data)
    assert (await state(ref)).state == "succeeded" and (await state(ref)).progress == 1
    assert not await own.claim(ref, None)
    return {
        "ready": ready,
        "exit": outcome,
        "object": name,
        "sha256": files.digest(data),
        "duplicate_claim_rejected": True,
        "wrong_token_and_dispatch_rejected": True,
    }


async def cancelled(mode: str) -> dict[str, object]:
    ref = await own.create(execute, job(), mode)
    async with worker(ref.job):
        ready = await running(ref)
        await wait_for(lambda: staged(ref, files.payload(ref.generation)[:2]))
        assert await own.cancel(ref.job)
        committed = time.monotonic()
        exit_record = await observed(ref, "exit")
        await wait_for(lambda: absent(ready["pid"]))
        assert (await state(ref)).state == "cancelled"
        assert await files.visible(ref.job) is None and not files.canonical(ref).exists()
        assert exit_record["reason"] == "cancelled" and exit_record["reaped"]
        assert exit_record["size"] == 2
        signals = exit_record["signals"]
        assert "term" in signals
        if mode == "force":
            assert exit_record["exit"] == -signal.SIGKILL
            assert TERM_GRACE <= signals["kill"] - signals["term"] < TERM_GRACE + 0.30
        else:
            assert "kill" not in signals and exit_record["exit"] == 23
            assert exit_record["term_logged"]
        assert 0 <= exit_record["finished_at"] - committed < 1.0
        await asyncio.sleep(files.CLEANUP_AGE)
        assert await files.reconcile([ref]) == {ref.queue_id: "removed_or_absent"}
        assert not files.stage(ref).exists()
    return {
        "pid": ready["pid"],
        "commit_to_detection_ms": ms(exit_record["detected_at"] - committed),
        "commit_to_reap_ms": ms(exit_record["finished_at"] - committed),
        "term_to_kill_ms": ms(signals["kill"] - signals["term"]) if "kill" in signals else None,
        "exit": exit_record,
    }


async def descendants() -> dict[str, object]:
    ref = await own.create(execute, job(), "tree")
    async with worker(ref.job):
        ready = await running(ref)
        pid = ready["descendant"]
        before = process_state(pid)
        assert before and (before.parent, before.group, before.session) == (ready["pid"],) * 3
        assert await own.cancel(ref.job)
        outcome = await observed(ref, "exit")
        sample = process_state(pid)
        assert sample is None or sample.state == "Z"
        await wait_for(lambda: absent(pid), 2)
        assert await absent(ready["pid"])
        assert outcome["reaped"] and not live_group(ready["pgid"])
        assert 0 < outcome["elapsed_s"] < 1.0
    return {
        "descendant": pid,
        "before": asdict(before),
        "after_exit": asdict(sample) if sample else None,
        "descendant_proc_gone": True,
        "exit": outcome,
    }


async def crash() -> dict[str, object]:
    # Baseline: the worker is a subprocess of a controller with a surviving PID 1.
    ref = await own.create(execute, job(), "tree")
    async with worker(ref.job) as old:
        ready = await running(ref)
        try:
            await kill(old)
            orphans = {}
            for pid in (ready["pid"], ready["descendant"]):
                entry = process_state(pid)
                assert entry and entry.state != "Z"
                orphans[pid] = asdict(entry)
            assert orphans[ready["pid"]]["parent"] == 1
            assert await own.queue_status(ref.queue_id) == "doing"
            assert (await state(ref)).state == "running"
            assert await files.visible(ref.job) is None
            assert files.stage(ref).exists()
        finally:
            send_group(ready["pgid"], signal.SIGKILL)
            for pid in (ready["pid"], ready["descendant"]):
                await wait_for(lambda pid=pid: absent(pid), 2)
            mark(ref, "quiescent")

    # The service worker is the Docker init's main child. A witness FIFO is held
    # by both the synthetic leader and its descendant across PID namespaces.
    isolated = await own.create(execute, "boundary", "boundary")
    ready = await observed(isolated, "ready")
    assert ready["descendant"] and ready["pid"] == ready["pgid"]
    await wait_for(lambda: staged(isolated, files.payload(isolated.generation)[:2]))
    fifo = files.stage(isolated) / "witness"
    fd = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    try:

        async def closed() -> bool:
            try:
                return os.read(fd, 1) == b""
            except BlockingIOError:
                return False

        assert not await closed()
        assert not files.event(isolated, "quiescent").exists()
        trigger = time.monotonic()
        mark(isolated, "kill-worker")
        await wait_for(closed, 2)
        duration = ms(time.monotonic() - trigger)
    finally:
        os.close(fd)
    assert await own.queue_status(isolated.queue_id) == "doing"
    assert (await state(isolated)).state == "running"
    assert await files.visible(isolated.job) is None
    assert files.stage(isolated).exists() and not files.event(isolated, "quiescent").exists()
    old_output = (files.stage(isolated) / "output").read_bytes()
    assert old_output == files.payload(isolated.generation)[:2]
    before_crash = await observed(isolated, "before_worker_death")
    assert before_crash["worker"]["parent"] == 1
    assert before_crash["leader"]["state"] != "Z" and before_crash["descendant"]["state"] != "Z"
    return {
        "negative_live_orphans": orphans,
        "negative_reaped_after_lab_kill": True,
        "positive_worker": await observed(isolated, "claimed"),
        "positive_children": ready,
        "positive_proc_before_crash": before_crash,
        "crash_trigger_to_witness_eof_ms": duration,
        "queue_after_crash": "doing",
        "business_after_crash": "running",
        "staged_size": len(old_output),
    }


async def ownership_loss() -> dict[str, object]:
    ref = await own.create(execute, job(), "ownership_hold")
    async with worker(ref.job) as old, worker(ref.job) as new:
        first = await running(ref)
        await wait_event(ref, "parked")
        claim = await observed(ref, "claimed")
        retired = old if claim["worker"] == old.pid else new
        await wait_for(lambda: own.stalled(ref))
        successor = await replace(ref, "hold")
        committed = time.monotonic()
        second = await running(successor)
        await wait_for(lambda: staged(successor, files.payload(successor.generation)[:2]))
        assert second["pid"] != first["pid"] and live_group(first["pgid"])
        assert files.stage(ref) != files.stage(successor)
        old_size = (files.stage(ref) / "output").stat().st_size
        next_size = (files.stage(successor) / "output").stat().st_size
        assert old_size == next_size == 2
        resumed = time.monotonic()
        retired.send_signal(signal.SIGCONT)
        outcome = await observed(ref, "exit")
        assert outcome["reason"] in {"queued", "running"}
        assert outcome["reaped"] and outcome["exit"] == 23 and outcome["term_logged"]
        assert 0 <= outcome["finished_at"] - resumed < 1
        assert await absent(first["pid"]) and not files.canonical(ref).exists()
        assert await files.visible(ref.job) is None
        os.kill(second["pid"], signal.SIGUSR1)
        await status(successor, "succeeded")
        await assert_result(successor)
    return {
        "dispatches": [ref.queue_id, successor.queue_id],
        "simultaneously_live": [first["pid"], second["pid"]],
        "overlap_stage_bytes": old_size + next_size,
        "commit_to_detection_ms": ms(outcome["detected_at"] - committed),
        "resume_to_detection_ms": ms(outcome["detected_at"] - resumed),
        "detection_to_reap_ms": ms(outcome["finished_at"] - outcome["detected_at"]),
        "exit": outcome,
    }


async def stale_publication() -> dict[str, object]:
    ref = await own.create(execute, job(), "stale")
    async with worker(ref.job) as old:
        ready = await running(ref)
        old.send_signal(signal.SIGSTOP)
        await wait_for(lambda: own.stalled(ref))
        successor = await replace(ref)
        async with worker(ref.job):
            await status(successor, "succeeded")
            original = await assert_result(successor)
            old.send_signal(signal.SIGCONT)
            os.kill(ready["pid"], signal.SIGUSR1)
            assert (await observed(ref, "published"))["accepted"] is False
            assert (files.stage(ref) / "verified").read_bytes() == files.payload(ref.generation)
            assert not files.canonical(ref).exists()
            await asyncio.sleep(files.CLEANUP_AGE)
            outcomes = await files.reconcile([ref, successor])
            assert outcomes == {
                ref.queue_id: "removed_or_absent",
                successor.queue_id: "preserved_reference",
            }
            assert await assert_result(successor) == original
    return {
        "stale_dispatch": ref.queue_id,
        "authorized_dispatch": successor.queue_id,
        "stale_publication_accepted": False,
        "cleanup": outcomes,
    }


async def race_publication_first(operation: str) -> dict[str, object]:
    ref = await own.create(execute, job(), "before_commit")
    async with worker(ref.job):
        await wait_event(ref, "precommit")
        assert files.canonical(ref).exists() and await files.visible(ref.job) is None
        if operation == "recovery":
            contender = asyncio.create_task(own.recover(execute, ref))
        else:
            contender = asyncio.create_task(own.cancel(ref.job))
        try:
            await wait_for(lambda: wait_locked(os.getpid()), 2)
        finally:
            mark(ref, "commit")
        result = await contender
        assert result == (("terminal", None) if operation == "recovery" else False)
        await status(ref, "succeeded")
        await assert_result(ref)
        async with await own.transaction() as conn:
            assert len(await own.attempts(conn, ref.job)) == 1
    return {"observed_row_lock": True, "contender": result, "visible_dispatch": ref.queue_id}


async def race_publication_second(operation: str) -> dict[str, object]:
    ref = await own.create(execute, job(), "publish_gate")
    async with worker(ref.job) as runner:
        await wait_event(ref, "verified")
        holding = asyncio.Event()
        commit = asyncio.Event()

        async def hold() -> None:
            holding.set()
            async with asyncio.timeout(3):
                await commit.wait()

        async def after_enqueue(_ref: own.Dispatch) -> None:
            await hold()

        if operation == "recovery":
            runner.send_signal(signal.SIGSTOP)
            await wait_for(lambda: own.stalled(ref))
            contender = asyncio.create_task(
                own.recover(execute, ref, "hold", after_enqueue=after_enqueue)
            )
        else:
            contender = asyncio.create_task(own.cancel(ref.job, before_commit=hold))
        try:
            await asyncio.wait_for(holding.wait(), 2)
            runner.send_signal(signal.SIGCONT)
            mark(ref, "publish")
            await wait_for(lambda: wait_locked(runner.pid), 2)
        finally:
            commit.set()
        result = await contender
        assert (await observed(ref, "published"))["accepted"] is False
        assert await files.visible(ref.job) is None and not files.canonical(ref).exists()
        if operation == "recovery":
            decision, successor = result
            assert decision == "replaced" and successor is not None
            ready = await running(successor)
            os.kill(ready["pid"], signal.SIGUSR1)
            await status(successor, "succeeded")
            await assert_result(successor)
            visible = successor.queue_id
        else:
            assert result is True and (await state(ref)).state == "cancelled"
            visible = None
    return {
        "observed_row_lock": True,
        "stale_publication_accepted": False,
        "business": (await state(ref)).state,
        "visible_dispatch": visible,
    }


async def crash_before() -> dict[str, object]:
    ref = await own.create(execute, job(), "before_commit")
    async with worker(ref.job) as runner:
        await wait_event(ref, "precommit")
        assert await files.visible(ref.job) is None and files.canonical(ref).is_file()
        await kill(runner)
    assert await files.visible(ref.job) is None
    assert (await state(ref)).state == "running" and await own.queue_status(ref.queue_id) == "doing"
    await wait_for(lambda: own.stalled(ref))
    successor = await replace(ref, "hold")
    async with worker(ref.job):
        ready = await running(successor)
        outcome = await files.reconcile([ref, successor])
        assert outcome == {ref.queue_id: "removed_or_absent", successor.queue_id: "active"}
        assert not files.canonical(ref).exists() and not files.stage(ref).exists()
        assert files.stage(successor).is_dir()
        os.kill(ready["pid"], signal.SIGUSR1)
        await status(successor, "succeeded")
        await assert_result(successor)
    return {
        "interrupted_dispatch": ref.queue_id,
        "visible_dispatch": successor.queue_id,
        "committed_before_crash": False,
        "cleanup": outcome,
    }


async def crash_after() -> dict[str, object]:
    ref = await own.create(execute, job(), "after_commit")
    async with worker(ref.job) as runner:
        assert (await observed(ref, "published"))["accepted"]
        before = await assert_result(ref)
        inode = files.canonical(ref).stat().st_ino
        assert await own.queue_status(ref.queue_id) == "doing"
        await kill(runner)
    assert await assert_result(ref) == before
    await wait_for(lambda: own.stalled(ref))
    assert await own.recover(execute, ref) == ("terminal", None)
    assert await own.reconcile(ref) == "closed_stalled"
    assert await own.queue_status(ref.queue_id) == "failed"

    # Test-only replay of a now-terminal business job. This is not active-job recovery.
    await app.job_manager.retry_job_by_id_async(ref.queue_id, retry_at=datetime.now(UTC))
    async with worker(ref.job):
        await wait_event(ref, "skipped")
        await status(ref, "succeeded")
    assert await files.reconcile([ref]) == {ref.queue_id: "preserved_reference"}
    assert (await assert_result(ref)) == before and files.canonical(ref).stat().st_ino == inode
    return {
        "dispatch": ref.queue_id,
        "queue_transitions": ["doing", "failed", "succeeded"],
        "replay_claimed": False,
        "same_inode": True,
        "sha256": files.digest(before[1]),
    }


async def integrity() -> dict[str, object]:
    modes = ("partial", "wrong_size", "wrong_digest", "duplicate_object", "collision", "late")
    refs = {mode: await own.create(execute, job(), mode) for mode in modes}
    duplicate, collision, late = (refs[mode] for mode in modes[-3:])
    files.canonical(duplicate).write_bytes(b"existing")
    files.stage(collision).mkdir(mode=0o700)
    (files.stage(collision) / "output").write_bytes(b"existing staging")

    async with worker(*(ref.job for ref in refs.values()), concurrency=2):
        ready = await running(late)
        await wait_for(lambda: staged(late, files.payload(late.generation)))
        # An open output descriptor can change even an atomically renamed inode.
        source = files.stage(late) / "output"
        renamed = source.with_name("renamed")
        source.rename(renamed)
        assert renamed.read_bytes() == files.payload(late.generation)
        # Keep the source name available for the worker's validation after reaping.
        os.link(renamed, source)
        snapshot = files.verify_copy(late)
        protected_data = snapshot.read_bytes()
        assert snapshot.stat().st_ino != source.stat().st_ino
        assert await files.visible(late.job) is None
        os.kill(ready["pid"], signal.SIGUSR1)
        for ref in refs.values():
            await status(ref, "succeeded")
            assert await files.visible(ref.job) is None and (await state(ref)).state == "failed"

    assert renamed.read_bytes().startswith(b"!") and protected_data == snapshot.read_bytes()
    assert files.canonical(duplicate).read_bytes() == b"existing"
    assert (files.stage(collision) / "output").read_bytes() == b"existing staging"
    assert (
        await observed(refs["partial"], "exit")
        and (await observed(refs["partial"], "exit"))["exit"] == 17
    )
    assert await observed(refs["wrong_size"], "rejected") == "type or size"
    assert await observed(refs["wrong_digest"], "rejected") == "digest"
    assert await observed(duplicate, "rejected") == errno.EEXIST
    assert await observed(collision, "rejected") == errno.EEXIST
    assert await observed(late, "rejected") == "digest"

    symlink = await own.create(execute, job(), "finish")
    files.stage(symlink).mkdir(mode=0o700)
    target = files.stage(symlink) / "target"
    target.write_bytes(files.payload(symlink.generation))
    (files.stage(symlink) / "output").symlink_to(target)
    try:
        files.verify_copy(symlink)
    except OSError as exc:
        assert exc.errno == errno.ELOOP
    else:
        raise AssertionError("the verifier followed a symlink")

    # Force an authorized object into place before giving its path and an
    # unrelated attempt's staging path to a real child under the other UID.
    authorized = await own.create(execute, job(), "finish")
    async with worker(authorized.job):
        await status(authorized, "succeeded")
    result = await assert_result(authorized)
    probe = await own.create(execute, job(), "probe_paths")
    files.event(probe, "probe").write_text(
        f"{files.canonical(authorized)}\n{files.stage(collision) / 'output'}\n"
    )
    async with worker(probe.job):
        denies = await observed(probe, "ready")
        await status(probe, "succeeded")
    await assert_result(probe)
    assert denies["denied"] == [errno.EACCES] * 2
    assert denies["uid"] == denies["gid"] == CHILD_UID and not denies["groups"]
    assert denies["environment"] == ["LANG"] and len(denies["fds"]) == 6
    assert await assert_result(authorized) == result
    assert (files.stage(collision) / "output").read_bytes() == b"existing staging"
    return {
        "failed_modes": list(modes),
        "output_symlink_errno": errno.ELOOP,
        "rename_mutated_via_old_fd": True,
        "separate_snapshot_unchanged": True,
        "destination_unchanged": True,
        "path_collision_unchanged": True,
        "child_probe": denies,
    }


async def staged(ref: own.Dispatch, data: bytes) -> bool:
    try:
        return (files.stage(ref) / "output").read_bytes() == data
    except FileNotFoundError:
        return False


async def reconciliation() -> dict[str, object]:
    abandoned = await own.create(execute, job(), "finish")
    assert await own.cancel(abandoned.job)
    folder = files.stage(abandoned)
    folder.mkdir(mode=0o700)
    (folder / "incomplete").write_bytes(b".")
    address = files.canonical(abandoned)
    sentinel = files.ROOT / "protected-sentinel"
    sentinel.mkdir(mode=0o700)
    (sentinel / "keep").write_bytes(b"untouched")
    address.symlink_to(sentinel / "keep")
    (folder / "unsafe-link").symlink_to(sentinel, target_is_directory=True)
    no_receipt = await files.reconcile([abandoned])
    assert no_receipt == {abandoned.queue_id: "awaiting_quiescence_or_age"}
    # The controller created this fixture for a cancelled, never-dispatched attempt.
    mark(abandoned, "quiescent")
    assert await files.reconcile([abandoned]) == no_receipt and folder.is_dir()
    await asyncio.sleep(files.CLEANUP_AGE)

    inside = asyncio.Event()

    async def interruptible_barrier() -> None:
        inside.set()
        await asyncio.Future()

    sweep = asyncio.create_task(files.reconcile([abandoned], after_stage=interruptible_barrier))
    try:
        await asyncio.wait_for(inside.wait(), 2)
        assert not folder.exists() and address.is_symlink()
    finally:
        sweep.cancel()
        try:
            await sweep
        except asyncio.CancelledError:
            pass
    assert (sentinel / "keep").read_bytes() == b"untouched"

    ref = await own.create(execute, job(), "before_commit")
    async with worker(ref.job):
        await wait_event(ref, "precommit")
        assert files.canonical(ref).is_file() and await files.visible(ref.job) is None
        scan = asyncio.create_task(files.reconcile([ref]))
        try:
            await wait_for(lambda: wait_locked(os.getpid()), 2)
        finally:
            mark(ref, "commit")
        await scan  # The age gate may still be closed, but the reference must survive either way.
        await status(ref, "succeeded")
    await asyncio.sleep(files.CLEANUP_AGE)
    batch = await files.reconcile([abandoned, ref], limit=1)
    assert batch == {abandoned.queue_id: "removed_or_absent"}
    assert not address.is_symlink() and (sentinel / "keep").read_bytes() == b"untouched"
    repeat = await files.reconcile([abandoned, ref])
    assert repeat == {abandoned.queue_id: "removed_or_absent", ref.queue_id: "preserved_reference"}
    assert await files.reconcile([abandoned, ref]) == repeat
    await assert_result(ref)
    return {
        "batch": batch,
        "repeated_cleanup": repeat,
        "interrupted_after_stage_delete": True,
        "sweep_waited_for_publisher": True,
        "age_and_quiescence_gates": True,
        "symlink_target_preserved": True,
    }


async def resources() -> dict[str, object]:
    refs = [await own.create(execute, job(), "hold") for _ in range(3)]
    async with worker(*(ref.job for ref in refs), concurrency=2):
        live = [await running(ref) for ref in refs[:2]]
        assert await own.queue_status(refs[2].queue_id) == "todo"
        assert not files.event(refs[2], "claimed").exists()
        os.kill(live[0]["pid"], signal.SIGUSR1)
        await status(refs[0], "succeeded")
        third = await running(refs[2])
        assert await absent(live[0]["pid"])
        for child in (live[1], third):
            os.kill(child["pid"], signal.SIGUSR1)
        for ref in refs:
            await status(ref, "succeeded")
            await assert_result(ref)
    limit = await own.create(execute, job(), "grow")
    deadline = await own.create(execute, job(), "deadline")
    async with worker(limit.job, deadline.job, concurrency=2):
        capped = await observed(limit, "exit")
        timeout = await observed(deadline, "exit")
        for ref in (limit, deadline):
            await status(ref, "succeeded")
            assert await files.visible(ref.job) is None and (await state(ref)).state == "failed"
    assert capped["reaped"] and capped["size"] == 4096 and capped["exit"] == 29
    assert capped["file_limit_logged"]
    assert capped["stdout_bytes"] > 131072 and capped["stderr_bytes"] == 131083
    assert capped["stdout_retained"] == capped["stderr_retained"] == 1024
    assert timeout["reaped"] and timeout["reason"] == "timeout" and timeout["exit"] == 23
    assert 0.35 <= timeout["elapsed_s"] < 0.9
    await asyncio.sleep(files.CLEANUP_AGE)
    assert set((await files.reconcile([limit, deadline])).values()) == {"removed_or_absent"}
    assert not files.stage(limit).exists() and not files.stage(deadline).exists()
    constraints = {
        name: Path("/sys/fs/cgroup", name).read_text().strip()
        for name in ("cpu.max", "memory.max", "memory.swap.max", "pids.max")
    }
    assert constraints == {
        "cpu.max": "100000 100000",
        "memory.max": str(192 * 1024 * 1024),
        "memory.swap.max": "0",
        "pids.max": "64",
    }
    return {
        "configured_and_observed_worker_concurrency": 2,
        "third_queued_until_slot": True,
        "file_and_log_caps": capped,
        "wall_deadline": timeout,
        "cgroup": constraints,
    }


async def race(operation: str) -> dict[str, object]:
    return {
        "publication_first": await race_publication_first(operation),
        "other_first": await race_publication_second(operation),
    }


async def boundary_cleanup() -> None:
    # The host runner invokes this only after inspecting the exited container.
    async with app.open_async():
        async with await own.transaction() as conn:
            (attempt,) = await own.attempts(conn, "boundary")
        ref = own.Dispatch("boundary", attempt.generation, attempt.queue_id)
        await wait_for(lambda: own.stalled(ref))
        successor = await replace(ref, "hold")
        assert await files.reconcile([ref]) == {ref.queue_id: "awaiting_quiescence_or_age"}
        mark(ref, "quiescent")
        async with worker(ref.job):
            ready = await running(successor)
            await asyncio.sleep(files.CLEANUP_AGE)
            cleanup = await files.reconcile([ref, successor])
            assert cleanup == {ref.queue_id: "removed_or_absent", successor.queue_id: "active"}
            assert not files.stage(ref).exists() and files.stage(successor).is_dir()
            os.kill(ready["pid"], signal.SIGUSR1)
            await status(successor, "succeeded")
            await assert_result(successor)
        evidence("05_container_recovery", result="PASS", cleanup=cleanup)


async def main() -> int:
    scenarios: list[tuple[str, Scenario]] = [
        ("01_normal", normal),
        ("02_cooperative_cancellation", lambda: cancelled("coop")),
        ("03_forced_termination", lambda: cancelled("force")),
        ("04_descendants", descendants),
        ("05_worker_crash", crash),
        ("06_ownership_loss", ownership_loss),
        ("07_stale_publication", stale_publication),
        ("08_publication_recovery", lambda: race("recovery")),
        ("09_publication_cancellation", lambda: race("cancellation")),
        ("10_crash_before_publication", crash_before),
        ("11_crash_after_publication", crash_after),
        ("12_integrity", integrity),
        ("13_reconciliation", reconciliation),
        ("14_resources", resources),
    ]
    failures = 0
    async with app.open_async():
        for name, scenario in scenarios:
            started = time.monotonic()
            try:
                async with asyncio.timeout(14):
                    result = await scenario()
            except Exception:
                failures += 1
                evidence(name, result="FAIL", elapsed_ms=ms(time.monotonic() - started))
                traceback.print_exc()
            else:
                evidence(name, result="PASS", elapsed_ms=ms(time.monotonic() - started), **result)
    remaining = []
    for path in Path("/proc").glob("[0-9]*/cmdline"):
        try:
            argv = path.read_bytes().split(b"\0")
        except FileNotFoundError, ProcessLookupError:
            continue
        if b"/lab/synthetic.py" in argv or (b"experiment" in argv and b"worker" in argv):
            remaining.append(int(path.parent.name))
    evidence("lab_process_cleanup", result="FAIL" if remaining else "PASS", remaining=remaining)
    return int(bool(failures or remaining))


if __name__ == "__main__":
    if sys.argv[1:] == ["boundary-cleanup"]:
        asyncio.run(boundary_cleanup())
    else:
        raise SystemExit(asyncio.run(main()))
