# Uvibe process supervision and fenced artifact publication

## 1. Executive summary

**Supervision and publication: VALIDATED WITH CONDITIONS. Procrastinate: ADOPT WITH CONDITIONS.** The evaluation used real Procrastinate workers, PostgreSQL row locks, Linux processes, and a Docker-managed PID namespace. Killing a worker inside a surviving container left its child and descendant running. When the worker was the container init's main child, the same failure ended the namespace, closed both processes' inherited FIFO writers, and left the business attempt available for fenced recovery. Filesystem isolation and the PostgreSQL publication transaction address separate risks. [Recorded observations](../../experiments/process_publication/evidence.jsonl).

## 2. Repository and experimental baseline

The checkout started clean on `main` at `781d608`. The production source, tests, configuration, dependency declarations, lockfiles, and architecture specification matched the checkout after the experiment. The lab reused the earlier queue dependency lock and role setup, plus the ownership-aware recovery implementation. It added a read-only ownership checkpoint and a precommit hook to the existing experimental mutation, with targeted verification of mismatched tokens, dispatch IDs, and duplicate claims. It did not rerun the general queue benchmarks. [Durable-job evaluation](durable-job-processing.md), [ownership-aware recovery evaluation](ownership-aware-job-recovery.md).

Docker Engine 29.9.3 and Compose 5.7.1 ran native Linux ARM64 on Docker Desktop on Apple silicon. The lab observed CPython 3.14.10, PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5), Procrastinate 3.12.0, Psycopg and Psycopg Binary 3.3.9, Psycopg Pool 3.3.3, and bundled libpq 18.6. The disposable database, installer, and runtime roles used per-run generated credentials. PostgreSQL was reachable only over the Compose lab network. The artifact volume was shared between trusted lab containers. The database volume was separate. [Environment and privilege checks](../../experiments/process_publication/evidence.jsonl).

## 3. Official technical research

| Topic | Documented capability and how the lab applied it |
| --- | --- |
| Python process execution | `create_subprocess_exec` accepts a fixed argument vector and forwards process identity, session, and descriptor controls. Pipe readers must drain concurrently, and the stream buffer's `limit` does not cap cumulative output. The tagged Unix transport and subprocess transport close and wait for the direct child on startup cancellation. Uvibe still owns group cleanup. [asyncio subprocesses](https://docs.python.org/3.14/library/asyncio-subprocess.html), [subprocess](https://docs.python.org/3.14/library/subprocess.html), [tagged Unix transport](https://github.com/python/cpython/blob/v3.14.10/Lib/asyncio/unix_events.py), [tagged subprocess transport](https://github.com/python/cpython/blob/v3.14.10/Lib/asyncio/base_subprocess.py). |
| Linux process lifecycle | `setsid` creates a session and process group. A process-group signal addresses current members. Exiting children can leave zombie records until waited on. When a private PID namespace's init exits, Linux sends `SIGKILL` to remaining processes in that namespace. [setsid](https://man7.org/linux/man-pages/man2/setsid.2.html), [kill](https://man7.org/linux/man-pages/man2/kill.2.html), [wait](https://man7.org/linux/man-pages/man2/wait.2.html), [PID namespaces](https://man7.org/linux/man-pages/man7/pid_namespaces.7.html). |
| Docker lifecycle | `--init` supplies a small init for signal forwarding and reaping. `docker stop` signals the main process and escalates after its timeout. `docker kill` defaults to `SIGKILL` of the main process. The tested boundary used worker death with init as PID 1. [Docker init](https://docs.docker.com/engine/containers/multi-service_container/), [stop](https://docs.docker.com/reference/cli/docker/container/stop/), [kill](https://docs.docker.com/reference/cli/docker/container/kill/), [Tini main-child exit behavior](https://github.com/krallin/tini/blob/v0.19.0/src/tini.c#L621-L635). |
| Procrastinate | Queue cancellation can abort an async task, and graceful shutdown can abort remaining jobs after its chosen grace period. The 3.12.0 worker persists its queue outcome separately after the task function returns or raises. The lab used application-owned cancellation and recovery with runtime supervision. [Cancellation](https://procrastinate.readthedocs.io/en/stable/howto/advanced/cancellation.html), [shutdown](https://procrastinate.readthedocs.io/en/stable/howto/advanced/shutdown.html), [tagged worker](https://github.com/procrastinate-org/procrastinate/blob/3.12.0/procrastinate/worker.py). |
| PostgreSQL | At Read Committed, a competing row lock waits for the first transaction and then obtains the current row. Publication, recovery, cancellation, and artifact cleanup serialize on the logical job row. The race barriers verified the lock waits through `pg_stat_activity` and `pg_blocking_pids`. [Read Committed](https://www.postgresql.org/docs/18/transaction-iso.html), [row-lock semantics](https://www.postgresql.org/docs/18/explicit-locking.html). |
| Local filesystem and resource limits | Linux `O_NOFOLLOW` protects the final component, `O_EXCL` creates a new file, and a hard link fails if its destination exists. A rename preserves open descriptors. File sync and containing-directory sync address different persistence boundaries. File-size rlimits and cgroup limits cover different resources. [Python os](https://docs.python.org/3.14/library/os.html), [open](https://man7.org/linux/man-pages/man2/open.2.html), [link](https://man7.org/linux/man-pages/man2/link.2.html), [rename](https://man7.org/linux/man-pages/man2/rename.2.html), [fsync](https://man7.org/linux/man-pages/man2/fsync.2.html), [getrlimit](https://man7.org/linux/man-pages/man2/getrlimit.2.html), [cgroup v2](https://docs.kernel.org/admin-guide/cgroup-v2.html). |

## 4. Process supervision

The worker launches a fixed, isolated-mode CPython invocation without a shell. It sets a new session, supplies only `LANG`, drops the child to UID and GID 10002 with no supplementary groups, and supplies the output and witness file descriptors explicitly. The worker closes its copies after launch. Stdout and stderr are drained concurrently, with bounded retained data. A wall deadline and short, read-only ownership polls cover running work. An inconclusive checkpoint terminates the child and leaves successful publication unavailable until the database fence can be evaluated.

On cancellation, ownership loss, or timeout, the supervisor signals the process group with `SIGTERM`, waits for completion, escalates to `SIGKILL`, and checks for a direct-child exit code, pipe EOF, and no live group members. It waits for the direct child. Container init reaps reparented descendants. A zombie sample marks an exited process that still needs reaping. An empty `/proc` entry confirms it was gone in the sampled namespace. If the group cannot be confirmed quiescent after escalation, the experimental supervisor exits to let the dedicated worker namespace enforce containment. That fallback branch was not separately fault-injected. Each lab deadline is experimental.

## 5. Worker crash and isolation model

The negative control ran the worker beneath a persistent container init. After worker `SIGKILL` and reaping, both child and descendant were still live. The child had been reparented to PID 1. An external lab controller then sent a group `SIGKILL` and verified both `/proc` entries disappeared.

In the selected topology, the worker was the dedicated container init's main child. Immediately before the injected `SIGKILL` the worker recorded live Linux states for both children. Each held a writer for a private FIFO. The controller observed no EOF before the fault and EOF afterward. Docker independently reported the container exited with code 137, PID 0, and no running process listing. The queue was still `doing`, the business job was still `running`, and the two-byte output was unpublished. A subsequent generation used its own dispatch and stage. Cleanup retained the old stage until the host had confirmed namespace exit and the age gate passed.

## 6. Artifact staging and publication protocol

1. Derive paths from the database-generated dispatch ID. Create a private attempt directory with exclusive creation. The synthetic child receives a writable descriptor for its staged artifact and cannot traverse the root-owned storage tree.
2. Finish and quiesce the supported process group. Open the stage without following a final symlink, require a regular file, bound the read, and verify the expected size and SHA-256 digest. Copy the verified bytes into a separately created protected inode. Close all writers and sync the verified file.
3. Lock the logical job row in a short PostgreSQL transaction. Recheck the current generation, dispatch ID, execution token, and running job and attempt states. The transaction stages the terminal success and durable artifact reference together. Before committing, hard-link the protected inode to its exclusive canonical name and sync the object directory. An existing destination fails closed.
4. Consumers resolve an artifact only through the committed success row and verify its stored size and digest. The canonical file can exist briefly while the row is uncommitted. A process crash in that interval leaves an orphan, which follows the same cleanup rules as other retired resources.

The lab syncs the local file and directory before committing the reference. PostgreSQL and the volume retain independent failure modes. The protocol accepts an orphaned file after rollback. Missing or corrupt referenced bytes cause the consumer to fail closed and require an operator or a storage repair policy. Unexpected storage errors also require a retry or repair policy for business jobs whose queue delivery terminates before publication.

## 7. Experimental results

The JSON Lines evidence includes Linux process states, measured times, queue states, PostgreSQL lock observations, digests, errno values, and cleanup outcomes.

| # | Experiment | Result | Recorded outcome |
| --- | --- | --- | --- |
| 1 | Normal process lifecycle | PASS | Exit 0 and direct-child reaping. One 39-byte reference with verified SHA-256. Duplicate claim, wrong token, and wrong dispatch denied. |
| 2 | Cooperative cancellation | PASS | Business cancellation committed. Child logged `SIGTERM`, exited 23 and was reaped. Partial stage was removed. |
| 3 | Forced termination | PASS | `SIGTERM` ignored. `SIGKILL` after the 250 ms grace period. Exit −9, reaping, and no visible result. |
| 4 | Descendant cleanup | PASS | Leader and descendant shared a session and group. Both disappeared from `/proc` after group termination. |
| 5 | Worker crash | PASS | Live orphans in the negative control. The dedicated worker namespace test ended both writers. Docker confirmed exit and a new dispatch completed recovery. |
| 6 | Ownership loss during processing | PASS | Worker pause produced a genuine stale heartbeat. Distinct successor overlapped the old child. On resumption the old child was detected, terminated and reaped. Only the successor published. |
| 7 | Stale publication | PASS | One injected missed checkpoint let the obsolete child finish after the successor. Its verified candidate failed the publication fence, and cleanup preserved the successor. |
| 8 | Publication versus recovery | PASS | Observed row-lock contention in each ordering. Publication first made recovery observe terminal success. Recovery first rejected the obsolete publication and left the successor eligible. |
| 9 | Publication versus cancellation | PASS | Observed row-lock contention in each ordering. The committed winner determined visibility. |
| 10 | Crash before publication | PASS | Killed worker after the canonical link was installed and before the PostgreSQL commit. No logical result became visible. Recovery and cleanup removed the orphan and preserved active successor staging. |
| 11 | Crash after publication | PASS | Queue still `doing` after the result committed. Closure and deliberately injected replay preserved the same object inode and digest without another business claim. |
| 12 | Artifact integrity and isolation | PASS | Rejected partial output, incorrect size and digest, existing destination, path collision, symlink and late mutation. Actual UID-based write probes failed for both protected paths. |
| 13 | Orphan reconciliation | PASS | Age and quiescence gates enforced. An interrupted pass resumed safely. A link target, active stage, and authorized object were preserved. |
| 14 | Bounded execution resources | PASS | Two worker slots. Third dispatch queued until a slot freed. File and log caps, the deadline, cgroup settings, and post-termination cleanup were observed. |

The first launch failed before any scenario because the Compose tmpfs options needed quoting. The first runnable suite hit a test-harness typo while querying the lock wait in both publication-race cases. An intermediate ownership test paused a worker during an in-flight checkpoint and reached the fail-closed timeout branch. The final suite placed the pause immediately before the database checkpoint and verified the committed loss of ownership directly.

## 8. Cancellation and termination evidence

Timing samples below come from one ARM64 run. The business commit timestamp is the driver's observation immediately after the cancellation call returns. The observed execution timeout includes checkpoint scheduling and cleanup. Lab defaults were 40 ms checkpoint spacing, up to 200 ms per checkpoint, 250 ms TERM grace, a 1 s post-KILL window, a 5 s ordinary wall deadline, and a dedicated 350 ms timeout probe.

| Sample | Measured |
| --- | --- |
| Cooperative cancellation, commit observation to detection / reaping | 40.1 ms / 53.4 ms |
| Forced cancellation, commit observation to detection / reaping | 19.0 ms / 296.9 ms |
| Forced cancellation, TERM to KILL | 262.5 ms |
| Worker crash, trigger to FIFO EOF | 25.3 ms |
| Timeout probe, supervisor start to verified completion | 405 ms |

## 9. Ownership-loss evidence

A worker was paused to suspend heartbeats while its synthetic child kept running. Recovery used the existing 150 ms heartbeat and 800 ms stale threshold. The successor obtained a new dispatch and distinct directory before the old worker resumed. Both processes were sampled live, with two bytes in each independent stage. The old worker detected lost authority 144.6 ms after observed recovery commit and 9.3 ms after resumption. Detection to verified completion took 12.6 ms. In a separate stale-publication scenario the obsolete attempt reached the transaction fence, which rejected it even when process polling was deliberately bypassed.

## 10. Publication race results

The transaction that acquired the row first was held at an explicit barrier until PostgreSQL reported that the competing connection was blocked. In publication-first tests the object already existed physically, but a third connection still saw no reference. With recovery first, the successor became eligible and the former owner could neither link a canonical object nor commit a reference. With cancellation first, the final state was cancelled and a consumer lookup returned no result. With publication first, recovery returned terminal and cancellation returned false. Releasing the first transaction's barrier was the only test action that decided the commit ordering.

## 11. Artifact integrity results

A synthetic writer retained its descriptor across a test-injected rename. A subsequent `pwrite` changed the renamed source bytes. The separately copied snapshot retained its digest. The worker verified after reaping and rejected the mutated source. A child at UID 10002 received the exact paths of a committed object and a different attempt's stage. Both write attempts returned `EACCES`, with the original bytes preserved. The verifier rejected a source symlink with `ELOOP`. Exclusive directory and destination creation returned `EEXIST` and preserved pre-existing bytes. The lab verifies a small synthetic payload against a known digest. Real artifact integrity checks will need bounded streaming and format-specific validation.

## 12. Reconciliation results

The lab examines a supplied batch of up to four database-known dispatches. It locks each logical job and checks the exact generation and dispatch. It preserves a current nonterminal attempt. Eligible retired or terminal attempts need trusted evidence of execution quiescence and at least 200 ms of lab age. At that point the lab can remove staging and unreferenced canonical objects. It leaves committed canonical objects in place. Unknown files without an ownership record or exit proof require review. Cleanup racing a publisher rechecks the committed reference under the same lock. Linux's descriptor-based `rmtree` removes symlinks without walking their targets. An interruption after stage removal and before canonical unlink left a resumable cleanup.

A production janitor needs bounded indexed discovery with a continuation cursor, authoritative execution-exit receipts or confirmed container termination, and a retention policy for those records. Missing receipts or an ambiguous execution boundary retain the files and generate an alert. A repeated pass can complete eligible filesystem work even when a prior SQL transaction was interrupted.

## 13. Resource management results

One real Procrastinate worker with two slots ran two children and left a third dispatch queued until a slot opened. The overlap test exercised a superseded attempt and its successor on separate worker processes. The child reached the 4 KiB file limit and reported `EFBIG`. The supervisor drained 131,243 stdout bytes and 131,083 stderr bytes and retained 1,024 bytes per stream plus a 16-byte tail per stream for the probe. The container reported one CPU of quota, 192 MiB RAM, zero swap, and 64 tasks. Its root filesystem was read-only and its temporary and shared-memory mounts were each 8 MiB. The staged-file test bounded per-attempt growth. Aggregate disk capacity for a long-lived volume requires a quota or admission and retention controls. These measurements give no multimedia capacity forecast.

## 14. Verified reliability invariants

**Safety.** The logical job lock serialized mutations with a single current generation and token. A stale or wrongly identified attempt could not publish. The success state and reference appeared together and determined logical visibility. Children could write only their own supplied output descriptor within the tested path boundary. Replay could not duplicate the logical result. Cleanup preserved active resources and authorized references, including when cleanup waited behind publication.

**Liveness.** Responsive worker processes terminated and reaped the tested children within bounded lab deadlines. Dedicated worker-container exit ended the tested surviving processes, and recovery could then progress under a distinct dispatch. Batches made reconciliation finite and retryable under healthy database and filesystem conditions. Cross-worker physical overlap was observed. Production worker counts, admission, cgroups, and recovery budgets have to bound that overlap separately from the publication fence.

## 15. Security considerations

The supported model is a trusted executable and its same-group descendants. The UID boundary, private directory permissions, closed inherited descriptors by default, lack of a shell, and read-only container root were used in the experiment. The worker had only SETUID, SETGID and KILL capabilities for this lab arrangement. Its synthetic child shared the container's network namespace and retained access to ordinary system facilities. Same-UID children can also signal one another within the worker namespace. A worker consuming untrusted media needs a restricted execution identity and filesystem, separate network policy, denied credentials, enforced memory, CPU, PID and disk budgets, and a termination boundary that includes any escaped descendants. This task grants approval only for the tested trusted process model.

The prior Docker Scout findings remain open. The retained reports recorded 132 PostgreSQL image findings including four critical and 32 high, 29 API-image findings including one medium, and 38 base-image findings including six high. This evaluation did not update or rescan those images. [Prior package and image findings](durable-job-processing.md#20-security-and-operational-considerations).

## 16. Regression verification

| Check | Result | Evidence |
| --- | --- | --- |
| Production `uv lock --check` and `uv sync --locked` | PASS | Resolved and checked 40 packages with workspace-local uv 0.13.10. |
| Ruff lint and format | PASS | All checks passed for the checkout. |
| `mypy src` and Import Linter | PASS | Seven source files checked and one architecture contract kept. |
| pytest with coverage | PASS | 12 tests, 100% statement and branch coverage for the existing source. |
| `uv build` and package contents | PASS | Wheel and sdist built. Inspected archives excluded labs, cache and verification files despite the workspace cache warning. |
| Production dependency audit | PASS | OSV returned no known vulnerabilities or adverse statuses for 39 packages after the advisory service was reachable. |
| Compose and isolated API smoke test | PASS | Config passed. Production liveness and readiness 200 with expected JSON. Docs, Redoc and OpenAPI each 404. The smoke test waited for readiness after an initial connection refusal during startup. |
| Production graph and scope | PASS | `pyproject.toml`, `uv.lock`, application, tests, API image definition, primary Compose and architecture files match preflight. |

## 17. Experimental artifacts and reproduction

The [experiment](../../experiments/process_publication/) contains the Linux supervisor, synthetic child, publication and reconciliation functions, worker, scenarios, Compose driver, Dockerfile, and captured evidence. The only shared edit is to [the prior experiment's ownership fence](../../experiments/ownership_recovery/ownership.py). Start from the backend repository root with Python 3.14 and an ARM64 Docker Engine. Use the direct Buildx path so Compose Bake does not need an external checkout entitlement.

```sh
set -o pipefail
docker buildx build --platform linux/arm64 --load \
  --tag uvibe-process-publication-lab:3.12.0 \
  --build-context durable=experiments/durable_jobs \
  --build-context ownership=experiments/ownership_recovery   experiments/process_publication
.venv/bin/python experiments/process_publication/run.py | tee /tmp/uvibe-process-publication.jsonl
docker image rm uvibe-process-publication-lab:3.12.0
```

The runner generates a fresh project and credentials, starts the scratch database, and exits nonzero when an assertion fails. The teardown checks project labels for remaining resources. Use a new project run to repeat the destructive fault injections.

## 18. Cleanup results

The lab process scan found zero remaining workers or synthetic children. The dedicated worker container had already exited, and both the replacement process and its worker were waited on. Compose removed the experimental containers, network, database and file volumes. The host removed the experimental image tag and confirmed zero lab containers, networks, volumes, or tagged images remained. Generated credentials existed in process environments and disposable containers. The original `uvibe_pgdata` volume and the two pre-existing stopped Uvibe containers were preserved.

## 19. Remaining limitations

**NOT RUN** for host power loss, database failover, filesystem or volume loss, hostile subprocesses, intentional process-group escape, kernel uninterruptible sleep, repeated asyncio cancellation during spawn, real multimedia, and production throughput. A process group is a signal target. A process that leaves it falls outside application-level group supervision. A retained writable descriptor is an authority that survives path renames. Ordinary POSIX mode bits enforce the tested storage boundary only when the processing identity and inherited descriptor set are controlled.

Delayed scheduling or blocked kernel I/O can extend observed cancellation and termination. Namespace termination is the crash containment boundary. If the runtime cannot establish container exit, the application must retain uncertain staging. The test used a single writable local filesystem and a trusted publisher. Durability and access must be verified again for whichever production volume, access policy, and deployment topology Uvibe selects.

## 20. Recommended production integration design

1. Run a single worker process as the main child of init in each private worker PID namespace. Use standard-library process spawning, concurrent pipe drain, ownership checkpoints, cancellation, escalation and direct-child waiting. Bound graceful shutdown with the runtime's stop deadline.
2. Use the recovery protocol's distinct dispatch identities, short job-row locks and finite retry budgets. Keep the business policy and queue acknowledgement independent. Assign a bounded recovery and janitor loop, plus alerts for stalled jobs, unconfirmed process exit, and missing referenced artifacts.
3. Keep private, persistent attempt staging and protected publication storage. Give the processing executable narrowly scoped writable descriptors or an equivalently enforced mount boundary. Only the publisher handles the protected candidate. Use a no-replace installation and the fenced success transaction. Expose results through an authorized lookup of the committed reference.
4. Enforce CPU, memory, PID, network and filesystem capacity at the runtime boundary. Use worker concurrency, job admission and file/log limits to control work inside it. Test retention, quota behavior and a real storage adapter before enabling production traffic.

The lab chose Docker init, preopened per-attempt file descriptors under a separate UID, a protected local copy with hard-link installation, and age plus quiescence gating. These are experimental design decisions. They need no new Python dependencies, queue fork, or orchestration service. Product-specific timeouts, permissions, capacity, and retention remain implementation decisions.

## 21. Final Procrastinate adoption recommendation

**ADOPT WITH CONDITIONS.** The remaining queue technology feasibility questions for a first trusted job are addressed by the separate-dispatch ownership protocol and the execution and publication boundaries validated here. Permanent integration requires an implementation that enforces the business fence, uses the dedicated worker lifecycle, bounds recovery and reconciliation, and treats queue status as operational history. Before serving real media workloads, validate the production storage, resource and parser isolation boundaries, and resolve or formally disposition the existing image findings.

## 22. Recommended next engineering task

Review and approve the worker lifecycle and publication contract, then implement a thin Worker Runtime with one trusted end-to-end job. Verify its real deployment storage, privilege split, shutdown budget, and recovery and cleanup scheduling before adding a multimedia executable.
