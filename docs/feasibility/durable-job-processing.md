# Uvibe durable job processing feasibility

## 1. Executive summary

**ADOPT WITH CONDITIONS.** Procrastinate 3.12.0 ran against Uvibe’s pinned CPython and PostgreSQL stack on Linux ARM64. PostgreSQL made job enqueue atomic with a business write, preserved pending jobs across a database restart, and coordinated claims across independent workers. Three results drive the conditions for adoption. Crash recovery needed an explicit retry. A stale worker could acknowledge another worker’s attempt. Aborting a Python task left its child process alive.

## 2. Repository preflight

The checkout was clean on `main` at `d45fa15`. The repository contained health endpoints, typed settings, logging and packaging tests. `AGENTS.md`, the README, architecture, dependency declarations and lock, Dockerfile, Compose configuration, CI, source and tests were inspected. The production lock contains 40 packages, including FastAPI 0.165.0 and Psycopg 3.3.9. The workspace-local uv and Python reported 0.13.10 and 3.14.10 respectively. The shell’s default Python reported 3.12.

Docker Desktop 4.100.1 exposed Engine 29.9.3 on Linux ARM64 with Compose 5.7.1. Docker socket access required sandbox escalation. The pre-existing API and PostgreSQL containers were stopped, and `uvibe_pgdata` existed. Compose pins PostgreSQL 18.7 Trixie, attaches it to an internal network and publishes no database port. The experimental build used the documented direct Buildx path with Docker’s settings intact.

## 3. Official research and version selection

PyPI and the upstream release agree that 3.12.0, released November 19, 2026, was the current stable release when checked. The MIT-licensed project published a universal wheel and declares Python 3.11 or later. The tagged CI matrix pairs Python 3.14 with PostgreSQL 18. The release includes fixes for worker shutdown and introduces pre- and post-deploy migrations plus an optional `mutex` lock mode. The project is active and is seeking more maintainers. [PyPI metadata](https://pypi.org/project/procrastinate/3.12.0/), [release notes](https://github.com/procrastinate-org/procrastinate/releases/tag/3.12.0), [tagged CI](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/.github/workflows/ci.yml), [upstream repository](https://github.com/procrastinate-org/procrastinate).

The required dependencies are `psycopg[pool]`, `asgiref`, `attrs`, `croniter>=6.1`, `packaging`, `python-dateutil`, `typing-extensions` and `tzdata`. The experimental lock adds the same `psycopg[binary]==3.3.9` as Uvibe. Upstream’s production guidance assigns pool sizing, monitoring, retention and stalled-job retry to operators. Async task abort depends on cooperation, and periodic recovery requires registration or another scheduler. [Stable documentation](https://procrastinate.readthedocs.io/en/stable/), [production guide](https://procrastinate.readthedocs.io/en/stable/howto/production.html), [package metadata](https://pypi.org/pypi/procrastinate/3.12.0/json).

## 4. Experimental environment and reproduction

The November 29, 2026 run used a Docker Desktop VM with 10 CPUs, 7.75 GiB of RAM and LinuxKit kernel 7.0.14. The lab used a randomly named Compose project, an internal network with no published ports, a fresh PostgreSQL volume and the same digest-pinned Python, uv and PostgreSQL images as the foundation. The runner and workers shared a read-only non-root container and ran as separate Linux processes. The controller used real database queries and local files as test barriers. The runner generated one-time database passwords in memory, passed installer credentials only to schema commands and used a runtime login for the worker. The scratch volume persisted across the two deliberate database interruptions in the lab.

From the repository root on an ARM64 Docker Engine, using a host Python 3.14 interpreter:

```sh
docker buildx build --platform linux/arm64 --load \
  --tag uvibe-durable-jobs-lab:3.12.0 experiments/durable_jobs
.venv/bin/python experiments/durable_jobs/run.py
docker image rm uvibe-durable-jobs-lab:3.12.0
```

Use the repository’s `uv sync --locked` first if `.venv` does not exist. The driver emits JSON observations and exits nonzero on a failed probe. [Recorded probe output](../../experiments/durable_jobs/evidence.jsonl). It tears down its own project and scratch volume in `finally`. The build installs from the experimental lock with `uv sync --locked --no-build` and checksums the upstream 3.11.0 schema used in the upgrade probe. [Recorded probe output](../../experiments/durable_jobs/evidence.jsonl).

## 5. Dependency compatibility

**PASS.** A native Linux `aarch64` process imported Procrastinate and connected to PostgreSQL 18.7 with CPython 3.14.10, Psycopg 3.3.9, its binary extension, Psycopg Pool 3.3.3 and bundled libpq 18.6 (`180006`). The real connector opened its pool and the queue schema check succeeded. The lock lists the CPython 3.14 manylinux ARM64 Psycopg wheel. The actual imports and connections verify execution beyond the wheel metadata. A separate ARM64 dependency resolution combined the exported, pinned Uvibe production requirements with the experimental project. It resolved 26 packages and retained FastAPI 0.165.0 and Psycopg 3.3.9. This was a resolver check. Runtime execution used the smaller isolated lock. [Psycopg binary files](https://pypi.org/project/psycopg-binary/3.3.9/#files).

## 6. Queue schema management

**PASS.** A non-superuser schema owner applied the packaged schema. An independent clean install succeeded and returned an empty jobs table. Reapplying the initial schema over itself raised PostgreSQL `42710` (`DuplicateObject`). Queue tables belonged to `lab_owner`. The runtime login could operate the queue and was denied `CREATE TABLE` with `42501`. The cluster already shipped with `plpgsql`. The runtime grant covers queue DML, routine execution and sequence usage within the dedicated schema, plus the lab’s business DML.

**PASS for the staged SQL upgrade.** The lab populated a fresh 3.11.0 schema, ran the three packaged pre-migrations, enqueued through the 3.12.0 connector, then ran both post-migrations. The old pending row survived with `ordered` and the new row retained `mutex`. Each SQL file ran separately with autocommit, including the two concurrent-index scripts. For Uvibe, version upstream queue scripts independently from future business migrations, track what ran and use a release-time installer role. The probe verified the SQL path with two rows. It did not measure index-build cost or mixed-version worker behavior. [Schema configuration](https://procrastinate.readthedocs.io/en/stable/howto/production/schema.html), [upgrade guide](https://procrastinate.readthedocs.io/en/stable/howto/production/migrations.html), [3.12.0 migration order](https://github.com/procrastinate-org/procrastinate/releases/tag/3.12.0).

## 7. Durable task execution

**PASS.** A named task was deferred as `todo`. A separate worker PID claimed it and inserted the expected result. The queue recorded `deferred → started → succeeded` and one attempt.

## 8. Transactional enqueue results

The producer supplied its Psycopg `AsyncConnection` to `Task.configure(connection=conn)`. The application owned commit and rollback. [External connection mechanism](https://procrastinate.readthedocs.io/en/stable/howto/production/external_connection.html).

| Case | Result | Observation |
| --- | --- | --- |
| A, commit | PASS | The business row and job committed together. The worker completed the job. |
| B, rollback | PASS | PostgreSQL retained neither inserted record. |
| C, pending lock conflict | PASS | A real unique-index conflict raised `AlreadyEnqueued`. Psycopg reported `INERROR`. Explicit rollback removed the business insert, and the original queued row remained. |
| D, uncommitted visibility | PASS | A worker that had already run a sentinel job could not see or execute the new job during a 0.5 s open transaction. An independent connection also saw neither insert. The worker executed it after commit. |

## 9. Pending job persistence

**PASS.** Three committed `todo` jobs were enqueued without a worker for their queue. PostgreSQL restarted on the same scratch volume. The postmaster start time changed from `07:01:50.678808 UTC` to `07:02:20.283898 UTC` and job IDs 36–38 remained `todo`. A new worker then moved all three to `succeeded` in one attempt each. This verifies persistence through a database process restart using retained storage.

## 10. Retry results

**PASS.** With a fixed one-second delay and `max_attempts=3`, the transient job succeeded on its third execution, the exhausted transient job failed on its fourth, and the excluded permanent exception failed on its first. Queue events exposed each claim and scheduled retry. Observed retry claims arrived 17–53 ms after their due times. The exhausted job stayed terminal while the worker remained running. The documented setting counts retries after the initial attempt. Uvibe must classify failures and set explicit per-task retry budgets and backoff. `retry=True` permits indefinite retries. [Retry strategy guide](https://procrastinate.readthedocs.io/en/stable/howto/advanced/retry.html), [retry reference](https://procrastinate.readthedocs.io/en/stable/reference.html#retry-strategies).

## 11. Idempotency results

**PASS for durable business idempotency.** With no queueing lock, the same logical key produced two job IDs. One execution committed the logical result and then raised a retryable error. Both queue jobs succeeded after three combined executions, and the business primary key admitted one result. A queueing lock rejected an identical pending enqueue and allowed another when the first job was `doing`. An execution lock serialized matching jobs across workers in the concurrency probe. Queue locks regulate admission and overlap. The durable uniqueness rule provides logical deduplication under replay. [Lock semantics](https://procrastinate.readthedocs.io/en/stable/howto/advanced/locks.html).

## 12. Worker crash recovery

**PASS with explicit recovery.** Heartbeats advanced before `SIGKILL` and stopped after it. The job remained `doing`, became discoverable via `get_stalled_jobs`, and stayed stranded while a replacement worker was available. An explicit retry then moved it to a second execution on the replacement and to `succeeded`. The lab used a 150 ms heartbeat, an 800 ms stale threshold and 25 ms observation polling. Stall detection took 0.725 s from `SIGKILL`, and completion took 1.505 s including the 350 ms observation before explicit retry. Upstream’s documented defaults are a 10 s heartbeat and a 30 s stale threshold. Uvibe needs to choose its production thresholds, schedule recovery and alert on stranded jobs. [Stalled-job documentation](https://procrastinate.readthedocs.io/en/stable/howto/production/retry_stalled_jobs.html).

## 13. Stale worker protection

**FAIL for built-in ownership protection.** The probe paused the first worker with `SIGSTOP`, recovered the job to a second worker and confirmed the replacement owned the `doing` claim. The replacement wrote its result and remained blocked on a barrier. When the original worker resumed, it overwrote the unguarded business value and made the queue row `succeeded` while the replacement was still blocked. A comparison against the current attempt token preserved the guarded value. The tagged finish SQL addresses the job by ID and eligible state and has no worker ID or attempt predicate. An application fence protects publication. Same-row replay still needs proof that the previous executor cannot acknowledge, a verified ownership-aware queue fix, or an explicit recovery design that isolates attempts and reconciles business state. [Tagged queue SQL](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/procrastinate/sql/schema.sql).

## 14. Cancellation results

**PASS for pending and cooperative task cancellation.** The pending job ended `cancelled` without running. Aborting an async job awaiting `sleep` moved the queue row to `aborted` in 8 ms, and the worker continued. **FAIL for forced abortion and child cleanup.** An async fixture that suppressed `CancelledError` remained `doing` with `abort_requested=true` after 300 ms and finished as `succeeded` when released. The harmless child of the cooperative job survived its queue abort. The fixture explicitly signalled its process group and verified the child was reaped. Uvibe must own subprocess cleanup, escalation and business cancellation checks before publication. [Cancellation documentation](https://procrastinate.readthedocs.io/en/stable/howto/advanced/cancellation.html).

## 15. Controlled concurrency

**PASS.** Twelve 400 ms synthetic tasks completed with two independent workers configured for two slots each. The measured peak was two per process, four combined and one among tasks sharing an execution lock. Per-user quotas and an aggregate cap require application admission or a deployment capacity budget. A per-key mutex provides serialization for a specific resource. [Worker concurrency](https://procrastinate.readthedocs.io/en/stable/howto/production.html), [locks](https://procrastinate.readthedocs.io/en/stable/howto/advanced/locks.html).

## 16. Graceful shutdown

**PASS for stop-and-drain.** `SIGTERM` left the in-flight job running and the next job `todo`. The first job completed before the original worker exited, and a new worker claimed the pending job. With a 450 ms grace period, a cooperative long-running job was aborted and the process exited in 543 ms. **FAIL for a hard process deadline from grace alone.** A task that suppressed cancellation still ran 735 ms after `SIGTERM` and kept the job `doing`. An external `SIGKILL`, stale detection and explicit retry were required to complete it. [Worker shutdown documentation](https://procrastinate.readthedocs.io/en/stable/howto/advanced/shutdown.html).

## 17. Database interruption results

**PASS with explicit recovery.** The task committed a result and was held before queue acknowledgement. Stopping only the scratch PostgreSQL container caused a real Psycopg `OperationalError`. After PostgreSQL returned, the job was still `doing` with zero acknowledged attempts. The existing controller pool was able to query stalled jobs and retry. A replacement worker completed the retry, and the business result retained the first committed value. The original worker was alive at the down sample and had exit code 1 by teardown after restoration. Recovery through the replacement was observed 5.253 s after the driver confirmed the database was down. This experiment used a clean container stop and restart, retained storage and deliberately interrupted the acknowledgement window.

## 18. Preliminary performance measurements

**PASS for the bounded workload.** One worker with four slots processed 240 tasks, each awaiting 20 ms. One controller deferred jobs serially. Queue wait used PostgreSQL `deferred` and `started` event timestamps. End-to-end throughput used the interval from first defer to last success. Connections and active jobs were sampled approximately every 40 ms. CPU counters and memory snapshots include container overhead, and worker RSS is a single sample. PostgreSQL connection totals include the controller and observers.

| Metric | Observed value |
| --- | --- |
| Enqueue latency, p50 / p95 / max | 0.935 / 6.948 / 8.578 ms |
| Queue wait, p50 / p95 / max | 1,077.310 / 1,604.676 / 1,635.647 ms |
| End-to-end completion | 240 jobs in 2.364 s, 101.5 jobs/s |
| Sampled peak | 4 active jobs, 5 worker database connections, 8 total connections, 57 samples |
| Lab container | 1.236 CPU-seconds, 37.30 → 71.89 MiB memory, 50.26 MiB worker RSS |
| PostgreSQL container | 0.710 CPU-seconds, 32.25 → 32.75 MiB memory |

The run includes startup and backlog effects. It used one Docker Desktop VM, a small queue and synthetic work. These measurements do not characterize multimedia processing, multi-host latency or production capacity.

## 19. Architecture implications

Keep business job and output state in the owning feature. Use the queue for dispatch, scheduling and execution history. The application should define the concrete dispatch contract when it has a use case, with stable task names and minimal payloads such as opaque job IDs. API and Worker Runtime bootstrap can wire the queue connector independently, open pools at process startup and close them at teardown. On submit, persist business state and enqueue through a single Psycopg transaction. Run lengthy work outside that transaction. Publish using an idempotency key and a conditional state transition tied to the current attempt. Where publication crosses a storage boundary, stage outputs and guard the durable pointer or publication decision.

## 20. Security and operational considerations

The `uv audit --locked --project experiments/durable_jobs` check returned zero known vulnerabilities and zero adverse statuses across 11 experimental packages, and GitHub showed no published project advisories at review time. Those results cover known package advisories at the time of the check. Existing local Docker Scout reports remain open. The PostgreSQL report listed 132 findings across 24 packages, including four critical and 32 high. The API report listed 29 across 13 packages, including one medium, 26 low and two unclassified. Both reports remain in `dist/verification`. The experiments used the existing pinned PostgreSQL image exclusively on an isolated local network. None of the scenarios required changing the images or assessing individual findings. [Project advisories](https://github.com/procrastinate-org/procrastinate/security/advisories).

Define separate installer, API, worker and recovery privileges before deployment. Budget pools and listeners across replicas and reserve room for business connections. Put bounds on process resources, queued admission, retries and shutdown. Monitor queue age, stalled jobs, attempt counts, failures, cancellation, pool pressure, and divergence between queue and business state. Define operator access, retention and deletion for queue arguments, events and logs. Keep credentials and private input out of task arguments and worker logs. [Upstream monitoring guidance](https://procrastinate.readthedocs.io/en/stable/howto/production/monitoring.html), [retention guidance](https://procrastinate.readthedocs.io/en/stable/howto/production.html).

## 21. Regression verification

| Check | Result | Evidence |
| --- | --- | --- |
| `uv lock --check` and `uv sync --locked` | PASS | 40 packages resolved and checked. |
| `uv run --locked ruff check .` and `ruff format --check .` | PASS | Lint passed and 17 files were already formatted. |
| `uv run --locked mypy src` | PASS | 7 source files checked. |
| `uv run --locked lint-imports` | PASS | 1 contract kept, 0 broken. |
| `uv run --locked pytest` | PASS | 12 tests passed. |
| `uv build` | PASS | Wheel and sdist built in a temporary output directory. uv warned about a workspace-local cache. Archive inspection confirmed the packages contain neither cache nor lab files. |
| `docker compose config --quiet` and isolated API smoke test | PASS | The ARM64 image built with Buildx. Both health routes returned 200. Production `/docs`, `/redoc` and `/openapi.json` returned 404. |

The production dependency declarations, lockfile, source, tests and permanent architecture match the preflight checkout.

## 22. Experimental artifacts and cleanup

The reproducible project is under [experiments/durable_jobs](../../experiments/durable_jobs/). It contains the independent dependency lock, the Docker and Compose definitions, the host driver and the executable probes. The lab uses generated credentials and has no mount of the Uvibe database volume. The scenario code is outside the application package and test suite.

Teardown removed the experimental workers, containers, networks, volumes and image tag. The database roles and credentials expired with the disposable resources. Docker still listed `uvibe_pgdata` and both original Uvibe containers in their original stopped state. The temporary API smoke-test image and container were also removed.

## 23. Remaining limitations

**NOT RUN** for Linux x86-64 runtime, rolling mixed-version workers, PostgreSQL primary failover, production saturation, multi-host network partitions and real multimedia processes. The outage used local PostgreSQL restart. The precise retry, heartbeat and shutdown timings use deliberately accelerated settings or a bounded workload. No permanent task adapter, business state machine or migration framework was part of this evaluation.

Early harness runs exposed a read-only container copy error, a wrapped schema error, an enum and missing-row API mismatch, an incorrect expectation that three retries would cap total executions at three and a malformed observer query. The harness was corrected and rerun. The observed duplicate-object failure, stale acknowledgement, non-cooperative cancellation and child survival are retained as findings.

## 24. Adoption recommendation

**ADOPT WITH CONDITIONS.** The tested queue and PostgreSQL transaction are sufficient for durable dispatch. Approval should require these conditions before enabling business jobs:

1. Define a durable business idempotency key and ownership fence for state transitions and result publication.
2. Exercise a recovery design that prevents stale acknowledgements from marking replacement work complete or detects and reconciles that outcome. Treat a stale heartbeat as a recovery signal and retain an independent check of executor termination or attempt isolation.
3. Establish bounded retry classification, supervised workers, explicit subprocess termination, per-user admission and an aggregate concurrency budget.
4. Test role grants, release-time schema upgrades, telemetry and retention with the first concrete use case. Carry the unresolved image findings into deployment review.

## 25. Recommended next engineering task

After architectural review, validate an ownership-aware recovery protocol in a queue integration spike. Use a harmless task to prove that recovery cannot publish two logical results or leave a business job incomplete behind a stale queue acknowledgement. Include a worker-supervision and reconciliation procedure before introducing a production dependency.
