# Uvibe backend architecture

Uvibe is a feature-first modular monolith with independent API, Worker, and Maintenance processes. The backend package owns business rules and adapters. The frontend has its own repository and deployment lifecycle.

## Boundaries

| Module | Responsibility |
| --- | --- |
| `features.conversions` | Logical jobs, execution attempts, idempotency, ownership, cancellation, retry, recovery, and the local HTTP contract |
| `features.artifacts` | Public artifact metadata, private staging and storage, integrity verification, delivery, and storage cleanup |
| `infrastructure` | Psycopg connections, Procrastinate dispatch and administration, Linux process supervision, and structured logging |
| `bootstrap` | Composition and lifecycle for API, Worker, Maintenance, and explicit database setup |

Domain and application modules depend on business contracts. Conversions uses the artifacts feature's public metadata and its storage adapter at the adapter boundary. Artifacts has no conversion dependency. Import Linter enforces the configuration, bootstrap, domain, conversion use-case, and artifact dependency boundaries.

## Lifecycle and database transactions

A submission reserves storage capacity, creates the job and its first attempt, and enqueues the dispatch through Procrastinate's external Psycopg connection in the same transaction. A database uniqueness constraint preserves the idempotency key. A matching request returns the same logical job and its current state. A different payload returns a conflict. PostgreSQL sequences may have gaps after rollback.

| From | To | Condition |
| --- | --- | --- |
| Queued | Running | The registered handler claims the current job, generation, and dispatch, and sets its unique execution token |
| Queued or running | Queued | Maintenance supersedes a stalled or unverifiable dispatch and atomically creates a replacement |
| Running | Retryable | An authorized attempt reports a retryable processing or storage failure before budget exhaustion |
| Retryable | Queued | Backoff expires and maintenance creates a distinct replacement |
| Running | Succeeded | The authoritative owner installs verified bytes and commits the artifact and the job's success |
| Queued, running, or retryable | Failed | A permanent processing failure, exhausted attempt budget, or unavailable replacement reservation |
| Queued, running, or retryable | Cancelled | A cancellation commits before publication |

Terminal outcomes are immutable. Repeated cancellation returns the current terminal state. Cancellation and publication take the same job row lock. A queue cancellation cannot prove process exit. A current attempt checks the business job, generation, dispatch, token, artifact reservation, and running state when renewing or reporting an outcome. Claims serialize on the job row and never reuse a token. Attempt-scoped queueing and execution locks regulate the queue, and Procrastinate automatic retries are disabled.

The worker renews the business lease while processing. Maintenance uses ordered, indexed batches and row-level locks to serialize competing coordinators. It checks a queued dispatch using point reads of the queue and the worker heartbeat. Expired running leases and queue/business drift can revoke authority while a prior process still exists. Maintenance reconciles obsolete pending dispatches and stale executing dispatches with supported queue methods. An acknowledged terminal queue row is retained as history. A crash after business success and before acknowledgement can leave the queue row executing temporarily. Reconciliation settles that row without reopening success. The runtime roles cannot execute the upstream retry routines. Operators must avoid same-dispatch administrative retries and direct queue rewrites.

## Schema and privileges

Setup runs in explicit containers with separate credentials. The local database bootstrap superuser creates the login roles and schemas. The migration login owns the business, queue, and migration schemas. PostgreSQL DDL and version markers are committed together under an advisory lock. The bundled upstream 3.12.0 schema and Uvibe SQL use separate checksum records in `uvibe_meta.migrations`. Reinvoking migration with the same release verifies the recorded scripts and preserves rows. Future queue releases require an explicit upgrade using their ordered upstream scripts, including a dedicated plan for any nontransactional DDL.

Direct, versioned SQL fits the existing Psycopg stack and the two initial schema components. Alembic depends on SQLAlchemy's toolkit, and Flyway adds a separate CLI and runtime. Keep this runner limited to explicit forward SQL and checksums. [Alembic documentation](https://alembic.sqlalchemy.org/en/latest/), [Flyway documentation](https://documentation.red-gate.com/fd), [Procrastinate migrations](https://procrastinate.readthedocs.io/en/stable/howto/production/migrations.html).

| Role | Access in the Uvibe database |
| --- | --- |
| `uvibe_api` | Read business status and artifact metadata, insert jobs and their first attempts, commit cancellation, and defer queue work |
| `uvibe_worker` | Read job and attempt information, claim and update attempts, record exit, add committed artifact metadata, and consume the queue |
| `uvibe_maintenance` | Discover and replace attempts, settle obsolete queue entries, record verified exit and cleanup, and read the required worker metadata |
| `uvibe_migrator` | Own schemas and migrate. Runtime services receive no migration credentials. |

The runtime pool caps each process at four Psycopg connections and sixteen acquisition waiters. Connections time out after two seconds, acquisitions after 1.5 seconds, and PostgreSQL bounds statements, lock waits and idle-in-transaction sessions. The worker shares one pool with the queue connector. Processing runs outside database transactions. The API probe checks the live connection, schema, and deferral permission. Liveness measures HTTP process availability. Worker health checks recent queue heartbeat activity and a database round trip from the worker runtime. Maintenance health advances after a completed bounded pass. PostgreSQL uses `pg_isready` and stays on an internal network without a host port.

## Execution and artifact publication

Each worker is the main child of Docker init in a private PID namespace. It consumes one conversion at a time with a fixed Linux workload. The worker runs as UID 0 and GID 10001 with only `SETUID`, `SETGID`, and `KILL`. The processing child runs as UID/GID 10002 with no supplementary groups, no effective capabilities, no database environment, and only standard streams and one output descriptor. It cannot traverse the staged or published directories. The worker executable and argv structure are fixed. The validated block count selects output size. The subprocess receives no shell, and the controlled environment contains only `LANG`.

Supervision drains stdout and stderr concurrently, retains at most 4 KiB per stream, polls ownership with a bounded timeout, and enforces a wall deadline. It sends SIGTERM to the process group, escalates to SIGKILL, and waits for the direct child and observed group quiescence. An unverifiable checkpoint stops the child. If quiescence cannot be established, the worker exits so Docker init and the PID namespace terminate. The supported descendant model keeps descendants in the original process group and session. Escaping descendants and hostile media parsers are outside this boundary. Namespace exit is the containment fallback. The worker and maintenance share only the private database network. [Process feasibility evidence](feasibility/process-supervision-and-artifact-publication.md).

Staging and objects share a persistent local filesystem. The parent creates a private directory for a randomly reserved artifact identity. Once the processor is quiescent, the parent validates the regular staged file against the expected size and SHA-256 digest and makes a separately allocated protected copy. It synchronizes the file before taking the job lock. Under the fence, it hard-links the protected copy with no replacement, synchronizes the objects directory, and commits artifact metadata and success together. A still-open staging descriptor cannot mutate the protected inode. The API uses the database reference, validates the protected file before streaming it, and returns an unavailable error if verification fails.

Filesystem installation and database commit can fail independently. A link installed before a rolled-back or interrupted database commit is a private orphan. A committed reference can become unavailable after storage loss or corruption. Cleanup holds the job lock, operates on a fixed set of generated filenames, preserves the currently authorized resources and committed result, and waits out the retention period. For an attempt that was claimed, it also requires an execution-exit receipt. A worker records this after it has finished processing and any publication work. A crashed worker can leave the receipt absent. The operator can record an exit after confirming the corresponding container execution terminated using Docker from outside the app services. Heartbeat expiry alone never supplies exit evidence. Unconfirmed attempts remain reserved and are logged for follow-up.

Each attempt reserves capacity across workers until cleanup, and successful objects retain their reservation. The default 128 reservations, 64 KiB output limit, and separate protected copy bound application-managed output to 16 MiB of file payload plus filesystem metadata. The reservation includes previously superseded attempts that can overlap physically with replacements. Published artifacts and the business and queue histories have indefinite retention in this slice. The storage reservation controls admission and is independent of a filesystem quota. A real deployment needs enforced aggregate storage capacity and a release policy for committed artifacts.

## Deployment boundary

Only explicitly enabled local mode mounts the trusted submission, cancellation, state and result routes. Compose publishes the API on host loopback. Product authentication will identify the actor and authorize access to the job and artifact at the application entry points. Opaque UUIDs are resource locators. Production configuration excludes the trusted routes.

Review the open base and PostgreSQL image findings, enforce production storage budgets, and validate executable isolation, network restrictions, credential isolation, CPU, memory, and process controls before real multimedia flows. Public deployment and hostile input processing are outside the current implementation. [Durable processing ADR](adr/0001-durable-processing.md), [Durable jobs feasibility](feasibility/durable-job-processing.md), [Ownership-aware recovery feasibility](feasibility/ownership-aware-job-recovery.md).
