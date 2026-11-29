"""Run the lab against real PostgreSQL using independent queue worker processes."""

# The probes use assertions and fixed markers in a private, single-user container tmpfs.
# ruff: noqa: S101, S108

import asyncio
import json
import logging
import os
import platform
import signal
import statistics
import subprocess
import sys
import tempfile
import time
import traceback
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from importlib.metadata import version
from importlib.resources import files
from pathlib import Path
from typing import Any

import procrastinate as queue
import psycopg
from psycopg import pq, sql
from psycopg.conninfo import make_conninfo

SCRIPT = Path(__file__).resolve()
TERMINAL = {"succeeded", "failed", "cancelled", "aborted"}
HEARTBEAT = 0.15
STALE = 0.8


def dsn(role: str = "runtime", application: str = "lab-observer") -> str:
    return make_conninfo(
        host="db",
        dbname="queue_lab",
        user=f"lab_{role}",
        password=os.environ[f"LAB_{role.upper()}_PASSWORD"],
        options="-c search_path=lab_queue -c statement_timeout=4000",
        connect_timeout=2,
        application_name=application,
    )


async def connect(role: str = "runtime", *, autocommit: bool = True) -> psycopg.AsyncConnection:
    return await psycopg.AsyncConnection.connect(dsn(role), autocommit=autocommit)


async def rows(statement: str, *args: object) -> list[tuple[Any, ...]]:
    async with await connect() as conn:
        return await (await conn.execute(statement, args or None)).fetchall()


def evidence(scenario: str, **values: object) -> None:
    print(json.dumps({"scenario": scenario, **values}, default=str, sort_keys=True), flush=True)


def elapsed(start: float) -> float:
    return round(time.monotonic() - start, 3)


async def wait_for[T](check: Callable[[], Awaitable[T]], timeout: float = 9) -> T:
    async with asyncio.timeout(timeout):
        while True:
            result = await check()
            if result:
                return result
            await asyncio.sleep(0.025)


async def file_exists(path: str) -> bool:
    return Path(path).is_file()


app = queue.App(
    connector=queue.PsycopgConnector(
        conninfo=dsn(application=os.environ.get("LAB_CLIENT", "lab-controller")),
        min_size=1,
        max_size=4,
        timeout=1.2,
        reconnect_timeout=4,
    )
)


class TransientError(Exception):
    pass


async def publish(conn: psycopg.AsyncConnection, key: str, value: str) -> int:
    result = await conn.execute(
        "INSERT INTO lab_business.result VALUES (%s, %s) ON CONFLICT DO NOTHING", (key, value)
    )
    return result.rowcount


@app.task(name="lab.noop")
async def noop(delay: float = 0) -> None:
    await asyncio.sleep(delay)


@app.task(
    name="lab.record",
    pass_context=True,
    retry=queue.RetryStrategy(max_attempts=3, wait=1, retry_exceptions={TransientError}),
)
async def record(
    context: queue.JobContext,
    key: str,
    *,
    mode: str = "ok",
    delay: float = 0,
    gate: str = "",
) -> None:
    attempt = context.job.attempts
    async with await connect() as conn:
        run = await (
            await conn.execute(
                "INSERT INTO lab_business.run(job_id, attempt, pid) VALUES (%s,%s,%s) RETURNING id",
                (context.job.id, attempt, os.getpid()),
            )
        ).fetchone()
        assert run is not None
        run_id = run[0]
        if mode == "child":
            child = await asyncio.create_subprocess_exec("sleep", "30", start_new_session=True)
            Path(gate).write_text(str(child.pid))
            await child.wait()
        if mode == "ignore_abort" and attempt == 0:
            try:
                await asyncio.sleep(30)
            except asyncio.CancelledError:
                Path(gate + "-cancelled").touch()
                await wait_for(lambda: file_exists(gate))
        if gate and mode in {"drain", "stale"} and attempt == 0:
            await wait_for(lambda: file_exists(gate), 35)
        if mode == "crash" and attempt == 0:
            await asyncio.sleep(30)
        await asyncio.sleep(delay)
        if mode == "flaky" and attempt < 2 or mode == "exhaust":
            raise TransientError("controlled retryable failure")
        if mode == "permanent":
            msg = "controlled permanent failure"
            raise ValueError(msg)
        if mode == "stale":
            # This fixture observes the unsafe write as well as the guarded write.
            await conn.execute(
                "UPDATE lab_business.fence SET unsafe = %s WHERE key = %s", (attempt, key)
            )
            await conn.execute(
                "UPDATE lab_business.fence SET safe = %s WHERE key = %s AND token = %s",
                (attempt, key, attempt),
            )
        else:
            await publish(conn, key, str(attempt))
        if mode == "stale" and attempt == 1:
            await wait_for(lambda: file_exists(gate + "-replacement"))
        if mode == "outage" and attempt == 0:
            await wait_for(lambda: file_exists(gate), 35)
        await conn.execute(
            "UPDATE lab_business.run SET finished = clock_timestamp() WHERE id = %s", (run_id,)
        )
        if mode == "publish_then_fail" and attempt == 0:
            raise TransientError("controlled failure after publishing")


async def worker(queue_name: str, concurrency: int, grace: float) -> None:
    logging.basicConfig(level=logging.INFO)
    async with app.open_async():
        await app.run_worker_async(
            queues=[queue_name],
            name=f"{queue_name}-{os.getpid()}",
            concurrency=concurrency,
            shutdown_graceful_timeout=grace,
            update_heartbeat_interval=HEARTBEAT,
            stalled_worker_timeout=STALE,
            fetch_job_polling_interval=0.1,
            abort_job_polling_interval=0.1,
        )


@asynccontextmanager
async def spawn(
    name: str, concurrency: int = 1, grace: float = 2
) -> AsyncIterator[subprocess.Popen]:
    env = os.environ.copy()
    env.pop("LAB_ADMIN_PASSWORD", None)
    env.pop("LAB_OWNER_PASSWORD", None)
    env["LAB_CLIENT"] = f"lab-worker-{name}"
    with tempfile.TemporaryFile(mode="w+t") as log:
        process = subprocess.Popen(  # noqa: S603 (fixed interpreter and probe path)
            [sys.executable, str(SCRIPT), "worker", name, str(concurrency), str(grace)],
            env=env,
            stdout=log,
            stderr=log,
        )
        try:
            yield process
        except Exception, asyncio.CancelledError:
            log.seek(0)
            print(log.read()[-12000:], file=sys.stderr)
            raise
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    await asyncio.to_thread(process.wait, 4)
                except subprocess.TimeoutExpired:
                    process.kill()
                    await asyncio.to_thread(process.wait, 2)


async def state(job: int) -> str | None:
    try:
        return (await app.job_manager.get_job_status_async(job)).value
    except queue.exceptions.NoResult:
        return None


async def terminal(*jobs: int) -> list[tuple[int, str, int]]:
    async def check() -> list[tuple[int, str, int]]:
        result = await rows(
            "SELECT id, status::text, attempts FROM procrastinate_jobs "
            "WHERE id = ANY(%s) ORDER BY id",
            list(jobs),
        )
        return (
            result if len(result) == len(jobs) and all(row[1] in TERMINAL for row in result) else []
        )

    return await wait_for(check, 20)


async def started(job: int, attempt: int = 0) -> list[tuple[Any, ...]]:
    return await wait_for(
        lambda: rows(
            "SELECT pid, started FROM lab_business.run WHERE job_id = %s AND attempt = %s",
            job,
            attempt,
        )
    )


async def history(job: int) -> list[tuple[Any, ...]]:
    return await rows(
        "SELECT type::text, at FROM procrastinate_events WHERE job_id = %s ORDER BY id", job
    )


async def upgrade_schema() -> None:
    migrations = files("procrastinate").joinpath("sql", "migrations")
    names = sorted(item.name for item in migrations.iterdir() if item.name.startswith("03.12.00_"))
    assert len(names) == 5
    async with await connect("owner") as conn:
        await conn.execute("SET search_path=lab_upgrade")
        await conn.execute(Path("/lab/3.11-schema.sql").read_text())
        old = await (
            await conn.execute(
                "INSERT INTO procrastinate_jobs(queue_name, task_name, lock) "
                "VALUES ('upgrade', 'lab.noop', 'old') RETURNING id"
            )
        ).fetchone()
        for name in names[:3]:
            await conn.execute(migrations.joinpath(name).read_text())
        new = await noop.configure(
            connection=conn, queue="upgrade", lock="new", lock_mode="mutex"
        ).defer_async()
        for name in names[3:]:
            await conn.execute(migrations.joinpath(name).read_text())
        jobs = await (
            await conn.execute(
                "SELECT id, status::text, lock_mode::text FROM procrastinate_jobs ORDER BY id"
            )
        ).fetchall()
        assert old is not None
        assert jobs == [(old[0], "todo", "ordered"), (new, "todo", "mutex")]
        await conn.execute("DROP SCHEMA lab_upgrade CASCADE")
    evidence("schema_upgrade", result="PASS", scripts=names, preserved=jobs)


async def setup() -> None:
    async with await connect("admin") as conn:
        for role in ("owner", "runtime"):
            await conn.execute(
                sql.SQL(
                    "CREATE ROLE {} LOGIN PASSWORD {} NOSUPERUSER NOCREATEDB NOCREATEROLE"
                ).format(
                    sql.Identifier(f"lab_{role}"),
                    sql.Literal(os.environ[f"LAB_{role.upper()}_PASSWORD"]),
                )
            )
        await conn.execute("REVOKE ALL ON DATABASE queue_lab FROM PUBLIC")
        await conn.execute("GRANT CONNECT ON DATABASE queue_lab TO lab_owner, lab_runtime")
        await conn.execute("REVOKE ALL ON SCHEMA public FROM PUBLIC")
        await conn.execute("CREATE SCHEMA lab_queue AUTHORIZATION lab_owner")
        await conn.execute("CREATE SCHEMA lab_business AUTHORIZATION lab_owner")
        await conn.execute("CREATE SCHEMA lab_upgrade AUTHORIZATION lab_owner")

    installer = queue.App(connector=queue.PsycopgConnector(conninfo=dsn("owner"), min_size=1))
    async with installer.open_async():
        await installer.schema_manager.apply_schema_async()
        try:
            await installer.schema_manager.apply_schema_async()
        except queue.exceptions.ConnectorException as exc:
            cause = exc.__cause__
            assert isinstance(cause, psycopg.errors.DuplicateObject)
            second_apply = cause.sqlstate
        else:
            raise AssertionError("initial schema unexpectedly accepted reapplication")

    async with await connect("owner") as conn:
        for statement in (
            """CREATE TABLE lab_business.run (
                id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, job_id bigint NOT NULL,
                attempt int NOT NULL, pid int NOT NULL,
                started timestamptz NOT NULL DEFAULT clock_timestamp(),
                finished timestamptz)""",
            "CREATE TABLE lab_business.request (key text PRIMARY KEY)",
            "CREATE TABLE lab_business.result (key text PRIMARY KEY, value text NOT NULL)",
            "CREATE TABLE lab_business.fence "
            "(key text PRIMARY KEY, token int, unsafe int, safe int)",
            "GRANT USAGE ON SCHEMA lab_queue, lab_business TO lab_runtime",
            "REVOKE EXECUTE ON ALL ROUTINES IN SCHEMA lab_queue FROM PUBLIC",
            "GRANT EXECUTE ON ALL ROUTINES IN SCHEMA lab_queue TO lab_runtime",
            "GRANT USAGE ON ALL SEQUENCES IN SCHEMA lab_queue TO lab_runtime",
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA lab_queue TO lab_runtime",
            "GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA lab_business TO lab_runtime",
        ):
            await conn.execute(statement)
        # Independent clean bootstrap from the same packaged schema.
        async with await connect("admin") as admin:
            await admin.execute("CREATE SCHEMA lab_replay AUTHORIZATION lab_owner")
        async with await connect("owner") as replay:
            await replay.execute("SET search_path=lab_replay")
            await replay.execute(installer.schema_manager.get_schema())
            assert await (
                await replay.execute("SELECT count(*) FROM procrastinate_jobs")
            ).fetchone() == (0,)
            await replay.execute("DROP SCHEMA lab_replay CASCADE")

    async with await connect() as conn:
        versions = await (await conn.execute("SELECT version(), current_user")).fetchone()
        owners = await (
            await conn.execute(
                "SELECT DISTINCT tableowner FROM pg_tables WHERE schemaname = 'lab_queue'"
            )
        ).fetchall()
        try:
            await conn.execute("CREATE TABLE lab_queue.forbidden (id int)")
        except psycopg.errors.InsufficientPrivilege as exc:
            ddl_denied = exc.sqlstate
        else:
            raise AssertionError("runtime gained DDL privilege")
    assert owners == [("lab_owner",)]
    assert (
        platform.system() == "Linux" and platform.machine() == "aarch64" and pq.__impl__ == "binary"
    )
    async with app.open_async():
        assert await app.job_manager.check_connection_async()
    evidence(
        "dependency/schema",
        result="PASS",
        python=platform.python_version(),
        machine=platform.machine(),
        postgres=versions,
        packages={
            name: version(name)
            for name in ("procrastinate", "psycopg", "psycopg-binary", "psycopg-pool")
        },
        psycopg_impl=pq.__impl__,
        libpq=pq.version(),
        sql_owners=owners,
        second_apply=second_apply,
        clean_replay=True,
        runtime_ddl_denied=ddl_denied,
    )


async def durable() -> None:
    job = await record.configure(queue="durable").defer_async(key="durable")
    assert await state(job) == "todo"
    async with spawn("durable") as worker_process:
        assert await terminal(job) == [(job, "succeeded", 1)]
        assert (await started(job))[0][0] == worker_process.pid != os.getpid()
    events = [event for event, _ in await history(job)]
    assert events == ["deferred", "started", "succeeded"]
    assert await rows("SELECT value FROM lab_business.result WHERE key='durable'") == [("0",)]
    evidence("durable", result="PASS", job=job, worker_pid=worker_process.pid, events=events)


async def transactional() -> None:
    conflict = "tx-conflict-lock"
    existing = await noop.configure(queue="no-worker", queueing_lock=conflict).defer_async()
    async with spawn("tx") as worker_process:
        barrier = await noop.configure(queue="tx").defer_async()
        assert await terminal(barrier) == [(barrier, "succeeded", 1)]
        async with await connect(autocommit=False) as conn:
            await conn.execute("INSERT INTO lab_business.request VALUES ('tx-commit')")
            committed = await record.configure(queue="tx", connection=conn).defer_async(
                key="tx-commit"
            )
            await asyncio.sleep(0.5)
            assert worker_process.poll() is None
            assert await state(committed) is None
            assert await rows("SELECT key FROM lab_business.result WHERE key='tx-commit'") == []
            assert await rows("SELECT key FROM lab_business.request WHERE key='tx-commit'") == []
            await conn.commit()
        assert await terminal(committed) == [(committed, "succeeded", 1)]
        async with await connect(autocommit=False) as conn:
            await conn.execute("INSERT INTO lab_business.request VALUES ('tx-rollback')")
            rolled_back = await record.configure(queue="tx", connection=conn).defer_async(
                key="tx-rollback"
            )
            await conn.rollback()
        async with await connect(autocommit=False) as conn:
            await conn.execute("INSERT INTO lab_business.request VALUES ('tx-error')")
            try:
                await noop.configure(connection=conn, queueing_lock=conflict).defer_async()
            except queue.exceptions.AlreadyEnqueued:
                failed_tx_state = conn.info.transaction_status.name
                assert conn.info.transaction_status == pq.TransactionStatus.INERROR
                await conn.rollback()
            else:
                raise AssertionError("expected an actual unique-index conflict")
        assert await state(existing) == "todo"
        assert await state(rolled_back) is None
        requests = await rows("SELECT key FROM lab_business.request WHERE key LIKE 'tx-%'")
        assert requests == [("tx-commit",)]
        assert await rows(
            "SELECT count(*) FROM procrastinate_jobs WHERE queueing_lock=%s", conflict
        ) == [(1,)]
    evidence(
        "transactional",
        result="PASS",
        A="request and job committed",
        B="both rolled back",
        C=failed_tx_state,
        D="invisible across 0.5 s to live worker",
        jobs=[committed, rolled_back],
        conflict_survivor=existing,
    )


async def persist_before() -> None:
    for sequence in range(3):
        await record.configure(queue="persist").defer_async(key=f"persist-{sequence}")
    snapshot = await rows(
        "SELECT id, status::text, pg_postmaster_start_time() "
        "FROM procrastinate_jobs WHERE queue_name='persist' ORDER BY id"
    )
    assert len(snapshot) == 3 and all(row[1] == "todo" for row in snapshot)
    Path("/tmp/persist-snapshot").write_text(json.dumps(snapshot, default=str))
    evidence("persistence-before", snapshot=snapshot)


async def persist_after() -> None:
    before = json.loads(Path("/tmp/persist-snapshot").read_text())
    after = await rows(
        "SELECT id, status::text, pg_postmaster_start_time() "
        "FROM procrastinate_jobs WHERE queue_name='persist' ORDER BY id"
    )
    assert [(item[0], item[1]) for item in before] == [(item[0], item[1]) for item in after]
    assert before[0][2] != str(after[0][2])
    async with spawn("persist"):
        result = await terminal(*(item[0] for item in after))
    assert all(status == "succeeded" and attempts == 1 for _, status, attempts in result)
    evidence("persistence", result="PASS", after=after, terminal=result)


async def retries() -> None:
    flaky, exhausted, permanent = [
        await record.configure(queue="retry").defer_async(key=mode, mode=mode)
        for mode in ("flaky", "exhaust", "permanent")
    ]
    async with spawn("retry", concurrency=3):
        end = await terminal(flaky, exhausted, permanent)
        assert end == [(flaky, "succeeded", 3), (exhausted, "failed", 4), (permanent, "failed", 1)]
        await asyncio.sleep(1.1)
        assert await terminal(flaky, exhausted, permanent) == end
    observed = {}
    for job, _, attempts in end:
        events = await history(job)
        scheduled = [stamp for event, stamp in events if event == "scheduled"]
        claimed = [stamp for event, stamp in events if event == "started"]
        assert len(claimed) == attempts and len(scheduled) == attempts - 1
        lateness = [
            round((start - due).total_seconds(), 3)
            for start, due in zip(claimed[1:], scheduled, strict=True)
        ]
        assert all(value >= 0 for value in lateness)
        observed[job] = {"events": [event for event, _ in events], "scheduled_lateness_s": lateness}
    evidence(
        "retry", result="PASS", max_retries=3, policy_wait_s=1, terminal=end, observed=observed
    )


async def idempotency() -> None:
    first = await record.configure(queue="idempotency").defer_async(
        key="logical", mode="publish_then_fail"
    )
    second = await record.configure(queue="idempotency").defer_async(key="logical")
    locked = record.configure(queue="idempotency", queueing_lock="only-while-pending")
    holding = await locked.defer_async(key="locked", delay=0.6)
    try:
        await locked.defer_async(key="locked")
    except queue.exceptions.AlreadyEnqueued:
        pass
    else:
        raise AssertionError("the second pending enqueue should conflict")
    async with spawn("idempotency", concurrency=3):
        await started(holding)
        follower = await locked.defer_async(key="locked")
        end = await terminal(first, second, holding, follower)
    assert all(state == "succeeded" for _, state, _ in end)
    assert [item[2] for item in end] == [2, 1, 1, 1]
    assert await rows("SELECT count(*) FROM lab_business.result WHERE key='logical'") == [(1,)]
    assert await rows(
        "SELECT count(*) FROM lab_business.run WHERE job_id = ANY(%s)", [first, second]
    ) == [(3,)]
    evidence(
        "idempotency",
        result="PASS",
        terminal=end,
        logical_results=1,
        executions=3,
        pending_conflict=True,
    )


async def stalled(job: int) -> bool:
    jobs = await app.job_manager.get_stalled_jobs(seconds_since_heartbeat=STALE)
    return any(item.id == job for item in jobs)


async def recover(job: int) -> None:
    await app.job_manager.retry_job_by_id_async(job, retry_at=datetime.now(UTC))


async def crash() -> None:
    job = await record.configure(queue="crash").defer_async(key="crash", mode="crash")
    heartbeat_sql = """SELECT w.last_heartbeat FROM procrastinate_workers w
        JOIN procrastinate_jobs j ON j.worker_id=w.id WHERE j.id=%s"""
    async with spawn("crash") as original:
        await started(job)
        first_beat = await rows(heartbeat_sql, job)
        await asyncio.sleep(0.33)
        last_beat = await rows(heartbeat_sql, job)
        assert last_beat[0][0] > first_beat[0][0]
        killed_at = time.monotonic()
        original.kill()
        assert await asyncio.to_thread(original.wait, 2) == -signal.SIGKILL
        assert await state(job) == "doing"
        await wait_for(lambda: stalled(job))
        detected = elapsed(killed_at)
        assert await rows(heartbeat_sql, job) == last_beat
    async with spawn("crash") as replacement:
        await asyncio.sleep(0.35)
        assert await state(job) == "doing" and await stalled(job)
        await recover(job)
        recovered = await terminal(job)
        assert recovered == [(job, "succeeded", 2)]
        assert (await started(job, 1))[0][0] == replacement.pid != original.pid
    evidence(
        "crash",
        result="PASS",
        job=job,
        original_pid=original.pid,
        replacement_pid=replacement.pid,
        heartbeat_interval_s=HEARTBEAT,
        stale_threshold_s=STALE,
        detected_s=detected,
        completed_s=elapsed(killed_at),
        terminal=recovered,
        events=[event for event, _ in await history(job)],
    )


async def stale_worker() -> None:
    key = "stale"
    gate = "/tmp/stale-release"
    await rows("INSERT INTO lab_business.fence VALUES ('stale', 0, NULL, NULL) RETURNING key")
    job = await record.configure(queue="stale").defer_async(key=key, mode="stale", gate=gate)
    async with spawn("stale") as original:
        await started(job)
        original.send_signal(signal.SIGSTOP)
        try:
            await wait_for(lambda: stalled(job))
            async with spawn("stale") as replacement:
                # Simulate application ownership transfer before retry makes the job runnable.
                await rows(
                    "UPDATE lab_business.fence SET token=1 WHERE key='stale' RETURNING token"
                )
                await recover(job)
                assert (await started(job, 1))[0][0] == replacement.pid
                read_fence = "SELECT token, unsafe, safe FROM lab_business.fence WHERE key='stale'"

                async def replacement_published() -> bool:
                    return await rows(read_fence) == [(1, 1, 1)]

                await wait_for(replacement_published)
                owner = await rows(
                    "SELECT worker_id, status::text FROM procrastinate_jobs WHERE id=%s", job
                )
                assert owner[0][0] is not None and owner[0][1] == "doing"
                Path(gate).touch()
                original.send_signal(signal.SIGCONT)
                shadowed = await terminal(job)
                assert shadowed == [(job, "succeeded", 2)]
                assert await rows(read_fence) == [(1, 0, 1)]
                # The replacement is still gated, so the old worker
                # wrote the terminal status.
                Path(gate + "-replacement").touch()
                await wait_for(
                    lambda: rows(
                        "SELECT finished FROM lab_business.run "
                        "WHERE job_id=%s AND attempt=1 AND finished IS NOT NULL",
                        job,
                    )
                )
                evidence(
                    "stale_worker",
                    result="PASS",
                    job=job,
                    replacement_claim=owner,
                    stale_ack=shadowed,
                    fenced_and_unfenced_business_row=await rows(read_fence),
                    library_ownership_protection=False,
                    events=[event for event, _ in await history(job)],
                )
        finally:
            if original.poll() is None:
                original.send_signal(signal.SIGCONT)


async def cancellation() -> None:
    pending = await record.configure(queue="abort").defer_async(key="cancel-pending")
    child_gate = "/tmp/abort-child"
    resistant_gate = "/tmp/abort-resistant"
    child_job = await record.configure(queue="abort").defer_async(
        key="cancel-child", mode="child", gate=child_gate
    )
    resistant = await record.configure(queue="abort").defer_async(
        key="cancel-resistant", mode="ignore_abort", gate=resistant_gate
    )
    manager = app.job_manager
    assert await manager.cancel_job_by_id_async(pending)
    async with spawn("abort", concurrency=2) as process:
        await started(resistant)
        await wait_for(lambda: file_exists(child_gate))
        child_pid = int(Path(child_gate).read_text())
        try:
            start = time.monotonic()
            assert await manager.cancel_job_by_id_async(child_job, abort=True)
            assert await terminal(child_job) == [(child_job, "aborted", 1)]
            cooperative_latency = elapsed(start)
            os.kill(child_pid, 0)
        finally:
            try:
                os.killpg(child_pid, signal.SIGTERM)
            except ProcessLookupError:
                pass

        async def child_reaped() -> bool:
            return not Path(f"/proc/{child_pid}").exists()

        await wait_for(child_reaped)
        start = time.monotonic()
        assert await manager.cancel_job_by_id_async(resistant, abort=True)
        await wait_for(lambda: file_exists(resistant_gate + "-cancelled"))
        await asyncio.sleep(0.3)
        observed = await rows(
            "SELECT status::text, abort_requested FROM procrastinate_jobs WHERE id=%s", resistant
        )
        assert observed == [("doing", True)] and process.poll() is None
        Path(resistant_gate).touch()
        final = await terminal(pending, child_job, resistant)
        assert final == [
            (pending, "cancelled", 0),
            (child_job, "aborted", 1),
            (resistant, "succeeded", 1),
        ]
        assert await rows("SELECT count(*) FROM lab_business.run WHERE job_id=%s", pending) == [
            (0,)
        ]
    evidence(
        "cancellation",
        result="PASS",
        cooperative_latency_s=cooperative_latency,
        child_survived_queue_abort=True,
        child_reaped_after_explicit_sigterm=True,
        resistant_before_release=observed,
        resistant_latency_s=elapsed(start),
        terminal=final,
    )


def peak_overlap(intervals: list[tuple[datetime, datetime]]) -> int:
    edges = [
        (stamp, change) for start, end in intervals for stamp, change in ((start, 1), (end, -1))
    ]
    active = peak = 0
    for _, change in sorted(edges):
        active += change
        peak = max(peak, active)
    return peak


async def concurrency() -> None:
    jobs = []
    async with spawn("parallel", 2) as first, spawn("parallel", 2) as second:
        for index in range(12):
            lock = "shared-resource" if index % 3 == 0 else None
            job = await record.configure(queue="parallel", lock=lock).defer_async(
                key=f"parallel-{index}", delay=0.4
            )
            jobs.append(job)
        assert all(status == "succeeded" for _, status, _ in await terminal(*jobs))
    observed = await rows(
        """SELECT r.pid, r.started, r.finished, j.lock FROM lab_business.run r
        JOIN procrastinate_jobs j ON j.id=r.job_id WHERE r.job_id = ANY(%s)""",
        jobs,
    )
    assert len(observed) == len(jobs)
    local = {
        pid: peak_overlap([(start, end) for client, start, end, _ in observed if client == pid])
        for pid in (first.pid, second.pid)
    }
    global_peak = peak_overlap([(start, end) for _, start, end, _ in observed])
    locked_peak = peak_overlap([(start, end) for _, start, end, lock in observed if lock])
    assert list(local.values()) == [2, 2] and global_peak == 4 and locked_peak == 1
    evidence(
        "concurrency",
        result="PASS",
        per_process=local,
        total_peak=global_peak,
        lock_peak=locked_peak,
        jobs=len(jobs),
    )


async def graceful() -> None:
    draining = await record.configure(queue="drain").defer_async(
        key="drain", mode="drain", gate="/tmp/drain-release"
    )
    pending = await record.configure(queue="drain").defer_async(key="drain-pending")
    async with spawn("drain", grace=2) as original:
        await started(draining)
        original.terminate()
        await asyncio.sleep(0.2)
        assert original.poll() is None
        assert [await state(job) for job in (draining, pending)] == ["doing", "todo"]
        Path("/tmp/drain-release").touch()
        assert await asyncio.to_thread(original.wait, 4) == 0
        assert [await state(job) for job in (draining, pending)] == ["succeeded", "todo"]
    async with spawn("drain") as replacement:
        assert await terminal(pending) == [(pending, "succeeded", 1)]
        assert (await started(pending))[0][0] == replacement.pid

    slow = await record.configure(queue="timeout").defer_async(key="timeout", delay=30)
    grace = 0.45
    async with spawn("timeout", grace=grace) as process:
        await started(slow)
        start = time.monotonic()
        process.terminate()
        assert await asyncio.to_thread(process.wait, 4) == 0
        timeout_elapsed = elapsed(start)
        assert timeout_elapsed >= grace - 0.03
        assert await terminal(slow) == [(slow, "aborted", 1)]

    gate = "/tmp/shutdown-resistant"
    resistant = await record.configure(queue="shutdown-resistant").defer_async(
        key="shutdown-resistant", mode="ignore_abort", gate=gate
    )
    async with spawn("shutdown-resistant", grace=grace) as process:
        await started(resistant)
        start = time.monotonic()
        process.terminate()
        await wait_for(lambda: file_exists(gate + "-cancelled"))
        await asyncio.sleep(0.25)
        still_running_s = elapsed(start)
        assert still_running_s > grace and process.poll() is None
        assert await state(resistant) == "doing"
        process.kill()
        assert await asyncio.to_thread(process.wait, 2) == -signal.SIGKILL
        await wait_for(lambda: stalled(resistant))
        await recover(resistant)
    async with spawn("shutdown-resistant"):
        recovered = await terminal(resistant)
        assert recovered == [(resistant, "succeeded", 2)]
    evidence(
        "graceful",
        result="PASS",
        drained=draining,
        claimed_later=pending,
        timeout_job=slow,
        grace_s=grace,
        signal_to_exit_s=timeout_elapsed,
        timeout_state=await state(slow),
        resistant_running_after_signal_s=still_running_s,
        resistant_after_kill_and_recovery=recovered,
    )


async def outage() -> None:
    job = await record.configure(queue="outage").defer_async(
        key="outage", mode="outage", gate="/tmp/outage-down"
    )
    async with spawn("outage") as original:
        await started(job)

        async def published() -> list[tuple[Any, ...]]:
            return await rows("SELECT value FROM lab_business.result WHERE key='outage'")

        assert await wait_for(published) == [("0",)]
        assert await state(job) == "doing"
        Path("/tmp/outage-ready").touch()
        await wait_for(lambda: file_exists("/tmp/outage-down"), 30)
        outage_start = time.monotonic()
        try:
            await rows("SELECT 1")
        except psycopg.OperationalError as exc:
            error_type = type(exc).__name__
        else:
            raise AssertionError("expected the independent PostgreSQL connection to fail")
        await asyncio.sleep(2.1)
        down_poll = original.poll()
        Path("/tmp/outage-observed").touch()
        await wait_for(lambda: file_exists("/tmp/outage-up"), 30)
        after = await rows("SELECT status::text, attempts FROM procrastinate_jobs WHERE id=%s", job)
        assert after == [("doing", 0)]
        await wait_for(lambda: stalled(job))
        await recover(job)
    async with spawn("outage") as replacement:
        result = await terminal(job)
        assert result == [(job, "succeeded", 2)]
        assert (await started(job, 1))[0][0] == replacement.pid
    assert await published() == [("0",)]
    evidence(
        "database_interruption",
        result="PASS",
        observed_error=error_type,
        worker_exit_while_down=down_poll,
        worker_exit_after_restore=original.returncode,
        post_restart=after,
        terminal=result,
        logical_results=await published(),
        observed_down_to_recovered_s=elapsed(outage_start),
        events=[event for event, _ in await history(job)],
    )


def cgroup() -> dict[str, int]:
    root = Path("/sys/fs/cgroup")
    cpu = dict(line.split() for line in (root / "cpu.stat").read_text().splitlines())
    return {
        "cpu_usec": int(cpu["usage_usec"]),
        "memory_bytes": int((root / "memory.current").read_text()),
    }


def summarize(samples: list[float]) -> dict[str, float]:
    return {
        "p50": round(statistics.median(samples), 3),
        "p95": round(statistics.quantiles(samples, n=100, method="inclusive")[94], 3),
        "max": round(max(samples), 3),
    }


async def performance() -> None:
    count = 240
    duration = 0.02
    concurrency = 4
    latencies: list[float] = []
    samples: list[tuple[int, int, int]] = []
    finish = asyncio.Event()

    async def sample() -> None:
        async with await connect() as observer:
            while not finish.is_set():
                row = await (
                    await observer.execute(
                        """SELECT (SELECT count(*) FROM procrastinate_jobs
                          WHERE queue_name='performance' AND status='doing'),
                         count(*) FILTER (WHERE application_name LIKE 'lab-worker-%'), count(*)
                       FROM pg_stat_activity WHERE datname=current_database()"""
                    )
                ).fetchone()
                assert row is not None
                samples.append(row)
                await asyncio.sleep(0.04)

    async with spawn("performance", concurrency) as worker_process:
        sampler = asyncio.create_task(sample())
        before = cgroup()
        try:
            for _ in range(count):
                start = time.perf_counter()
                await noop.configure(queue="performance").defer_async(delay=duration)
                latencies.append((time.perf_counter() - start) * 1000)

            async def all_succeeded() -> bool:
                return await rows(
                    "SELECT count(*) FROM procrastinate_jobs "
                    "WHERE queue_name='performance' AND status='succeeded'"
                ) == [(count,)]

            await wait_for(all_succeeded, 20)
        finally:
            finish.set()
            await sampler
        after = cgroup()
        worker_rss = next(
            line
            for line in Path(f"/proc/{worker_process.pid}/status").read_text().splitlines()
            if line.startswith("VmRSS:")
        )
    observed = await rows(
        """SELECT d.at, s.at, f.at FROM procrastinate_jobs j
        JOIN procrastinate_events d ON j.id=d.job_id AND d.type='deferred'
        JOIN procrastinate_events s ON j.id=s.job_id AND s.type='started'
        JOIN procrastinate_events f ON j.id=f.job_id AND f.type='succeeded'
        WHERE j.queue_name='performance'"""
    )
    assert len(observed) == count
    window = (max(row[2] for row in observed) - min(row[0] for row in observed)).total_seconds()
    peak_jobs, peak_worker_connections, peak_total_connections = (
        max(series) for series in zip(*samples, strict=True)
    )
    assert peak_jobs == concurrency
    evidence(
        "performance",
        result="PASS",
        jobs=count,
        sleep_s=duration,
        concurrency=concurrency,
        enqueue_ms=summarize(latencies),
        wait_ms=summarize([(s - d).total_seconds() * 1000 for d, s, _ in observed]),
        window_s=round(window, 3),
        jobs_per_s=round(count / window, 1),
        db_samples=len(samples),
        peak_running=peak_jobs,
        peak_worker_db_connections=peak_worker_connections,
        peak_all_lab_db_connections=peak_total_connections,
        worker_rss=worker_rss.split(":", 1)[1].strip(),
        lab_cgroup_before=before,
        lab_cgroup_after=after,
    )


async def run_checks(*checks: Callable[[], Awaitable[None]]) -> int:
    failures = 0
    async with app.open_async():
        for check in checks:
            try:
                await check()
            except Exception:
                failures += 1
                evidence(check.__name__, result="FAIL")
                traceback.print_exc()
    return int(bool(failures))


async def main() -> int:
    match mode := sys.argv[1]:
        case "setup":
            await setup()
            return 0
        case "worker":
            await worker(sys.argv[2], int(sys.argv[3]), float(sys.argv[4]))
            return 0
        case "upgrade":
            return await run_checks(upgrade_schema)
        case "core":
            return await run_checks(
                durable,
                transactional,
                retries,
                idempotency,
                crash,
                stale_worker,
                cancellation,
                concurrency,
                graceful,
            )
        case "persist-before":
            return await run_checks(persist_before)
        case "persist-after":
            return await run_checks(persist_after)
        case "outage":
            return await run_checks(outage)
        case "performance":
            return await run_checks(performance)
        case _:
            msg = f"unsupported probe {mode}"
            raise ValueError(msg)


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
