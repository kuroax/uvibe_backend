# Uvibe ownership-aware job recovery

## 1. Executive summary

**VALIDATED WITH CONDITIONS.** A distinct Procrastinate dispatch per authorized business attempt contained both stale queue completion and stale queue retry on 3.12.0. PostgreSQL serialized ownership changes, and a conditional business write rejected stale progress, failure, retry, cancellation, and result publication. Concurrent recovery committed one successor. A real queueing-lock conflict and an interruption before commit both rolled back the recovery.

Procrastinate remains an acceptable candidate for Uvibe. Deployment still requires supervised worker processes, an application-owned recovery and reconciliation loop, and fencing at the actual result publication boundary.

## 2. Repository and experimental baseline

The backend was on `main` at `d45fa15`. The previous feasibility report and lab were already present as untracked files and were preserved. The foundation code, tests, dependency declarations and lock showed no tracked changes. The lab reused the prior dependency lock, PostgreSQL image, internal Compose network definition, role bootstrap and worker settings. It ran on Docker Engine 29.9.3 and Compose 5.7.1 with native Linux ARM64, CPython 3.14.10, PostgreSQL 18.7, Psycopg 3.3.9 and Procrastinate 3.12.0. Heartbeats were set to 150 ms and the lab stale threshold to 800 ms. [Prior feasibility report](durable-job-processing.md).

## 3. Upstream issue investigation

On November 29, 2026, GitHub Releases and PyPI both identified 3.12.0 as the latest stable release. Issue #1633 and related PR #1634 were open. Inspection of the **installed** 3.12.0 wheel and experiment 1 confirmed that this exact release is affected. Other releases and configurations were outside the reproduction. [Issue #1633](https://github.com/procrastinate-org/procrastinate/issues/1633), [PR #1634](https://github.com/procrastinate-org/procrastinate/pull/1634), [GitHub Releases](https://github.com/procrastinate-org/procrastinate/releases/latest), [PyPI](https://pypi.org/project/procrastinate/).

`procrastinate_fetch_job_v2` selects eligible work with `FOR UPDATE OF jobs SKIP LOCKED`, claims a row as `doing` and records the registered `worker_id`. Stalled detection uses the worker's heartbeat or a null worker reference. The worker calls `JobManager.finish_job` or `retry_job` after the task outcome. Those methods forward a job ID. The finish SQL accepts `todo` or `doing`, and the retry SQL accepts `doing` or `failed`. Neither SQL function compares the worker ID or an attempt token. Requeuing the same row therefore lets a stale worker finish the replacement’s claim or return it to `todo`. The queue’s attempt count is also a property of the shared row. [Tagged schema](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/procrastinate/sql/schema.sql), [tagged SQL queries](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/procrastinate/sql/queries.sql), [tagged worker](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/procrastinate/worker.py), [tagged job manager](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/procrastinate/manager.py).

Documented task middleware wraps task execution, while the worker persists its outcome outside that wrapper. A task-side check cannot close the race between that check and the subsequent queue acknowledgement. Execution locks serialize `doing` rows sharing a key. Queueing locks deduplicate waiting rows sharing a key. Cancellation can cancel `todo` or request cooperative abort for `doing`. The external Psycopg connection API supports transactional defer and cancel. None of those interfaces provides a conditional acknowledgement on a shared queue row. [Stable documentation](https://procrastinate.readthedocs.io/en/stable/), [middleware](https://procrastinate.readthedocs.io/en/stable/howto/advanced/middleware.html), [locks](https://procrastinate.readthedocs.io/en/stable/howto/advanced/locks.html), [cancellation](https://procrastinate.readthedocs.io/en/stable/howto/advanced/cancellation.html), [external connections](https://procrastinate.readthedocs.io/en/stable/howto/production/external_connection.html).

## 4. Candidate recovery strategies

| Strategy | Disposition | Evidence and trade-off |
| --- | --- | --- |
| A. Confirm termination before retrying the same queue row | Useful operationally. Rejected as the general recovery policy. | A reaped local worker can no longer send an acknowledgement. A container exit is useful when the supervisor can verify the executor and subprocess boundary it controlled. A database disconnect, expired heartbeat, host partition or missing host response leaves termination uncertain. The baseline continued on resume after heartbeat expiry. Waiting for reliable termination can stop recovery indefinitely across hosts. |
| B. Create a distinct queue row for each authorized attempt | Selected and tested. | An atomic business handoff allocates a new queue ID, and historical queue reports target only their original row. Attempts have separate lock keys. The business fence handles overlap and authority. |
| C. Conditional acknowledgement using a supported queue extension | Rejected for installed 3.12.0. | The worker's acknowledgement and retry contracts expose no expected owner. A same-row fix would require upstream support or unsupported changes to the worker or SQL. The experiment used the documented API to close obsolete rows once the business fence was durable. |

## 5. Selected recovery protocol

Keep one logical job and a monotonic attempt generation. Link each generation to a unique Procrastinate queue row. A worker claims business authority once for that generation and obtains a unique execution token. Every correctness-sensitive write requires the current generation, the expected queue ID, the token, and an eligible state.

A recovery coordinator identifies a candidate using heartbeat-based `get_stalled_jobs` or an explicit fenced `retryable` business transition. Its transaction locks the logical job row, rechecks lifecycle and expected dispatch, and rechecks stall evidence when needed. If budget remains, it supersedes the old attempt, creates the new dispatch and attempt, and advances the pointer before commit. If the budget is exhausted, it records business failure without issuing another dispatch. Staleness is a reason to consider recovery. Authorization comes from the committed business handoff.

Use execution and queueing lock keys scoped to the attempt. A job-wide execution lock could strand a successor behind the old `doing` row. Business ownership limits publication when physical executions overlap. A separate capacity policy must bound that physical overlap.

## 6. Ownership and transaction model

The fixture has two business tables. The logical job stores the generation, budget, lifecycle, progress and result. The attempt stores the generation, unique queue ID, execution token, observed worker ID and state. A deferred foreign key keeps the current generation associated with an attempt at commit. A state check ties the visible result to `succeeded`. The business worker claim uses a conditional update once per generation. Each later write performs a conditional update using the full fence. The job row and attempt state change in one short transaction. The worker executes outside that transaction.

The lab uses PostgreSQL’s default `READ COMMITTED` semantics with `SELECT ... FOR UPDATE` on the logical job. The attempt is read after acquiring that lock. All business writers use the same row as their serialization point. `Task.configure(connection=conn).defer_async` inserts the queue row on that connection. The locked business read, attempt changes and enqueue commit together. A recovering client can recheck the expected generation after an uncertain outcome. This was tested for rollback and coordinator concurrency. An ambiguous commit during a database failover remains untested. [PostgreSQL transaction isolation](https://www.postgresql.org/docs/18/transaction-iso.html), [row locking](https://www.postgresql.org/docs/18/explicit-locking.html), [transactional enqueue](https://procrastinate.readthedocs.io/en/stable/howto/production/external_connection.html).

Business cancellation locks the same row. If it commits first, recovery is rejected. If recovery commits first, cancellation applies to the successor while the job remains nonterminal. If success commits first, cancellation is rejected. After cancellation commits, every attempt loses publication authority. Queue cleanup follows that decision separately.

## 7. Experimental results

| # | Scenario | Result | Observed evidence |
| --- | --- | --- | --- |
| 1 | Baseline same-row retry | PASS | Two workers claimed queue ID 1 across two fixture generations. The original worker changed it to `succeeded` while the replacement was at a barrier. The unguarded value reverted from generation 1 to 0. The guarded value stayed at 1. The stock ownership protection failed. |
| 2 | Confirmed worker crash | PASS | A fresh heartbeat made recovery ineligible. `SIGKILL` returned −9 and left dispatch 2 `doing`. Recovery authorized dispatch 3 and published `authorized:2` once. |
| 3 | Stale successful completion | PASS | Stale dispatch 4 became `succeeded` while dispatch 5 stayed `doing`. All stale mutations were denied. The current generation with a wrong token was also denied. Only dispatch 5 published the logical result. |
| 4 | Stale failure and retry | PASS | Dispatch 6 scheduled one retry while dispatch 7 stayed `doing`. The obsolete execution reentered and exited at the claim fence. There were two queue attempts on dispatch 6, no additional business generation, and one result from dispatch 7. |
| 5 | Concurrent recovery | PASS | Two separate coordinator processes contended on the job row. PostgreSQL reported a lock wait. One committed a successor, and the other returned `superseded`. A third connection observed only the original during the staged transaction. |
| 6 | Recovery rollback | PASS | A forced failure after enqueue removed both staged records. A real queueing-lock conflict raised `AlreadyEnqueued` and left ownership and the queue unchanged. A later valid recovery committed. |
| 7 | Result before acknowledgement | PASS | The original committed the result and was killed while its queue row remained `doing`. Business recovery returned `terminal`. A controlled administrative replay reached the claim fence and acknowledged the original row without publishing again. |
| 8 | Cancellation versus recovery | PASS | Both lock orderings were exercised. Cancellation blocked replacement in one case and revoked the queued successor in the other. Both business jobs stayed cancelled with no result. A request after committed success was refused. |
| 9 | Recovery budget | PASS | A budget of three total generations produced decisions `replaced`, `replaced`, `exhausted`. Repeated recovery requests returned `terminal`. All three queue rows were terminal and held no execution lock. |
| 10 | Reconciliation | PASS | Obsolete completions were retained, an obsolete scheduled retry was cancelled, and stale `doing` rows were closed. Reconciliation resumed after a real coordinator kill and serialized concurrent cleanup. A completed business result survived closure of its unfinished dispatch. |

The experiments use process and transaction barriers. The fixture’s three-second queue backoff made the obsolete retry observable. Each task and transaction had bounded test waits. The evidence includes queue IDs, PostgreSQL worker IDs, business generations, queue events, and final business snapshots. [Recorded observations](../../experiments/ownership_recovery/evidence.jsonl).

## 8. Stale acknowledgement protection

Separate queue IDs confined the stale write at the queue boundary. The old worker could still finish or retry its own row. The new worker retained its different queue row and its business token. Stale progress, retryable and permanent failure, cancellation, and successful result writes were all rejected. A stale request to recover using the old generation was rejected before enqueue. A wrong token on the **current** generation was also rejected.

Disable automatic Procrastinate task retries for the ownership-bearing operation in the proposed integration. Classify business failure under the current fence and let the coordinator allocate a new generation within budget. The fixture enabled one filtered queue retry to demonstrate safe handling of an obsolete replay. The result guarantee is a single visible logical result. Physical task execution can repeat.

## 9. Concurrent recovery results

Two coordinator processes used separate connections and the same candidate generation. The leader staged generation 2 and its queue insert while holding the row lock. The follower’s PostgreSQL session reported `wait_event_type=Lock`. Only one queue row and attempt were visible before the leader committed. After commit there were exactly two retained queue rows and two business attempts, including one authorized successor. The same serialization rule decided the two cancellation races.

## 10. Reconciliation results

A scheduled scan should map queue IDs to retained attempts and recheck the logical record before taking action. Leave active dispatches alone. Alert on an unexpected missing queue row or an active business attempt with an unexplained terminal queue status. Retain historical terminal rows. Cancel obsolete `todo` with `cancel_job_by_id_async` and retain its history. For obsolete or business-terminal `doing` rows, leave a live worker alone and use supported `finish_job(..., FAILED, delete_job=False)` when the dispatch is stalled. This closes the obsolete queue row and releases its execution lock. The business result stays authoritative even if queue history says `failed`. [JobManager API](https://procrastinate.readthedocs.io/en/stable/reference.html#procrastinate.manager.JobManager.finish_job), [stalled-job guidance](https://procrastinate.readthedocs.io/en/stable/howto/production/retry_stalled_jobs.html).

The public finish call commits independently. Before calling it, the reconciler verified the queue ID and irreversible absence of business authority under the business row lock. Killing a coordinator after that queue commit preserved the closure. A repeated pass observed `settled`. Concurrent cleanup reported `closed_stalled` and `settled` while the current successor remained `todo`. The scan cancelled a stale scheduled retry and closed an unfinished dispatch for a completed business job while preserving its result. An old worker can race closure on its own queue row, including a late retry after a `failed` closure when automatic queue retries are enabled. Rechecking on the next pass contains that outcome. The selected reconciliation policy issues no redispatches. Bound scan batches and pool waits. Budget for a separate queue connection during closure and alert on unresolved drift.

## 11. Verified reliability invariants

| Invariant | Verified mechanism |
| --- | --- |
| At most one authorized attempt | Current generation pointer, matching dispatch, one-time claim, token and eligible-state checks. |
| Stale work cannot mutate business state or invalidate the current dispatch | Conditional business updates and distinct queue IDs. All tested stale mutations were denied. |
| The result is published once logically | Result and success state committed together under the full fence. An acknowledged replay and a failed queue closure both preserved the prior result. |
| Recovery is atomic and bounded | One row lock and transaction for handoff and enqueue. Budget includes the initial attempt. Terminal states rejected further recovery and cancellation. |
| Reconciliation is repeatable | Recorded terminal state was sufficient to resume after a coordinator kill. Historical rows and their events were retained. |

Safety relies on one authoritative PostgreSQL database, the same fence for every authoritative writer, and attempt-local resources until publication. Liveness relies on a reachable database, working queue consumers, a scheduled recovery and reconciliation process, and available budget. Stop or defer recovery on inconsistent mappings, an unclassified active state, unsuccessful database operations or insufficient budget. A healthy worker with a hung task needs a separate task timeout or attempt-level liveness signal.

## 12. Process supervision implications

After ownership loss or accepted cancellation, notify the executor where available. Recheck the fence at safe checkpoints and before publishing. Future supervision should request cooperative cancellation, terminate the process group, escalate after a bounded grace period, reap children and clean temporary resources. A worker crash requires the supervisor or execution environment to account for surviving children. Give each attempt private staging. Where storage publication cannot share the PostgreSQL transaction, publish a fenced database reference to a staged object and clean unreferenced objects later. A token change revokes authority in PostgreSQL. Operating-system lifecycle control is a separate adoption condition.

## 13. Regression verification

| Check | Result | Evidence |
| --- | --- | --- |
| `uv lock --check`, `uv sync --locked` | PASS | The production project resolved and checked 40 packages. |
| Ruff lint and format | PASS | Lint passed and 21 files were formatted correctly. |
| `mypy src`, `lint-imports` | PASS | Seven source files checked and the architecture contract held. |
| `uv run --locked pytest` | PASS | 12 tests passed. |
| `uv build` | PASS | Built the wheel and sdist. uv warned about the workspace-local cache. Both archives were inspected and excluded the cache and the lab. |
| Compose config and API smoke test | PASS | The existing API image served both health endpoints with `200`. Production `/docs` and `/openapi.json` returned `404` in a one-off, network-isolated container. |

The root dependency declarations, lock, application and tests match the preflight checkout.

## 14. Experimental artifacts

The lab contains the business fence, the worker and coordinator probes, the disposable Compose driver and JSON Lines evidence. It reuses the earlier lab’s dependency lock and Compose topology. It is outside the Uvibe Python package and its production dependency graph.

From the repository root with the local Python 3.14 environment and an ARM64 Docker Engine:

```sh
docker buildx build --platform linux/arm64 --load \
  --tag uvibe-ownership-recovery-lab:3.12.0 \
  --build-context durable=experiments/durable_jobs experiments/ownership_recovery
.venv/bin/python experiments/ownership_recovery/run.py
docker image rm uvibe-ownership-recovery-lab:3.12.0
```

The driver prints one JSON observation per probe and exits nonzero on a failed assertion. An early source probe assumed the finish method issued SQL directly. Inspection showed it delegates to `finish_job_by_id_async`. The harness was corrected to verify both calls and rerun. The selected reconciliation procedure was tested after replacing an earlier replay-and-cancel prototype with direct closure of obsolete stalled rows.

## 15. Cleanup results

The runner stopped its workers and removed the disposable containers, internal network and scratch volume. Docker reported no remaining recovery lab resources after removal of the experimental image. Generated passwords and ephemeral host outputs were removed. Docker verified that the original `uvibe_pgdata` volume and both stopped Uvibe services were still present.

## 16. Remaining limitations

**NOT RUN** for a real multi-host partition, PostgreSQL primary failover, production load, actual artifact storage, and subprocess cleanup. The paused-worker experiment established stale-executor overlap without requiring network fault injection. Recovery must fail closed if a feature permits an irreversible side effect that cannot be fenced or made durably idempotent. The lab role could write both experimental schemas. Production needs separate installer, runtime and maintenance permissions, and operator controls that prevent same-ID administrative retries of active ownership-bearing work. The outstanding API and PostgreSQL image findings from the earlier assessment remain open.

The lab chose process-local barriers, one logical row lock per job, attempt-scoped locks, a three-generation example budget, cancellation precedence by committed transaction order, and terminal queue closure for eligible obsolete work. These are experimentally validated choices for review, with production timeouts, retry policy and operational scheduling still to be decided.

## 17. Adoption recommendation

**VALIDATED WITH CONDITIONS.** Procrastinate remains an acceptable candidate on the evidence from 3.12.0. Approve the separate-dispatch protocol only with a centralized business fence, a bounded coordinator and reconciler, attempt-scoped locks, and operational controls on administrative queue actions. Preserve the previous subprocess supervision and image review conditions. No fork, private patch or custom queue SQL is required by this protocol.

## 18. Recommended next engineering task

After architectural review, validate process supervision and fenced artifact publication with a harmless child process and attempt-specific staging. Verify that a superseded child is reaped or isolated, and that only the authorized attempt can make a staged artifact visible through the durable result reference. Include worker crash, cooperative cancellation, and forced termination before enabling the first production job type.
