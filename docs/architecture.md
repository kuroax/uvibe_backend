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
| `uvibe_maintenance` | Discover and replace attempts, settle obsolete queue entries, record verified exit and cleanup, update deletion metadata and the storage audit, and read the required worker metadata |
| `uvibe_migrator` | Own schemas and migrate. Runtime services receive no migration credentials. |

The runtime pool caps each process at four Psycopg connections and sixteen acquisition waiters. Connections time out after two seconds, acquisitions after 1.5 seconds, and PostgreSQL bounds statements, lock waits and idle-in-transaction sessions. The worker shares one pool with the queue connector. Processing runs outside database transactions. The API probe checks the live connection, schema, and deferral permission. Liveness measures HTTP process availability. Worker health checks recent queue heartbeat activity and a database round trip from the worker runtime. Maintenance health advances after a completed bounded pass. PostgreSQL uses `pg_isready` and stays on an internal network without a host port.

## Execution and artifact publication

Each worker is the main child of Docker init in a private PID namespace. It consumes one conversion at a time with a fixed Linux workload. The worker runs as UID 0 and GID 10001 with only `SETUID`, `SETGID`, and `KILL`. The processing child runs as UID/GID 10002 with no supplementary groups, no effective capabilities, no database environment, and only standard streams and one output descriptor. It cannot traverse the staged or published directories. The worker executable and argv structure are fixed. The validated block count selects output size. The subprocess receives no shell, and the controlled environment contains only `LANG`.

Supervision drains stdout and stderr concurrently, retains at most 4 KiB per stream, polls ownership with a bounded timeout, and enforces a wall deadline. It sends SIGTERM to the process group, escalates to SIGKILL, and waits for the direct child and observed group quiescence. An unverifiable checkpoint stops the child. If quiescence cannot be established, the worker exits so Docker init and the PID namespace terminate. The supported descendant model keeps descendants in the original process group and session. Escaping descendants and hostile media parsers are outside this boundary. Namespace exit is the containment fallback. The worker and maintenance share only the private database network. [Process feasibility evidence](feasibility/process-supervision-and-artifact-publication.md).

Staging and objects share a persistent local filesystem. Every attempt has a randomly reserved artifact identity and a private staging directory. After the writer is quiescent, the worker validates size and SHA-256 while making a separate protected copy. It synchronizes the protected file, its directory and the staging parent. Under the job fence, it installs the verified inode with a no-replace hard link, synchronizes the inode and objects directory, and then commits the artifact reference and successful conversion in PostgreSQL. Storage initialization synchronizes the volume root after creating its immediate directories. The hard link and staging name share one protected inode. A stale staging writer cannot modify that inode.

PostgreSQL and the filesystem commit independently. A link installed before a rolled-back publication belongs to the attempt reservation and is cleaned after authority is revoked and execution exit is confirmed. Loss or corruption of a committed object is an integrity incident. The worker reports storage failures within the existing attempt budget. A failed filesystem operation or synchronization cannot make a partial or unverified object visible.

## Artifact availability and deletion

A private artifact has a reserved attempt and may have staging or installed bytes. An artifact becomes available when PostgreSQL commits the reference. PostgreSQL supplies timezone-aware publication and expiration timestamps. The configured development availability at publication determines that artifact's deadline. Older committed rows retain availability indefinitely with a null deadline until an operator explicitly schedules them. An expired job remains historically successful and its artifact metadata, including the digest, remains available to the database after physical deletion.

| Result request | HTTP |
| --- | --- |
| Unknown conversion | `404` |
| Existing conversion without a committed artifact | `409` |
| Available, validated artifact | `200` |
| Expired artifact, including deleted objects | `410` |
| Unexpected missing, unreadable or corrupt content when authorized to retrieve | `503` |

Retrieval checks for a committed reference without waiting on an unpublished job. For an available artifact it takes a shared job row lock, rechecks availability using the database clock, and opens and validates the file with a shared inode lock. The database transaction ends before HTTP streaming. An already authorized response can finish after expiry. It closes the descriptor on completion, disconnect or the 30-second streaming deadline. Independent API processes coordinate through the same local kernel and volume. The API mounts the volume read-only.

Expiration denies new reads without requiring a maintenance pass. Maintenance separately removes staging after the closed-attempt grace period and a verified exit receipt for any claimed attempt. It validates an expired object whose staging is settled, verifies the exact successful reference and its reservation, and commits a deletion-start timestamp before unlink is permitted. On a later transaction it acquires the job lock and an exclusive nonblocking inode lock, checks the last link, unlinks, closes its descriptor, and synchronizes the objects directory. Only then does it record deletion and release the reservation together. A live reader defers the unlink. A missing file before deletion authorization is an integrity failure and retains the reservation. A missing file after the recorded authorization is a permissible replay, with directory synchronization still required before database completion.

Maintenance processes indexed batches in due-time order. Attempt cleanup and artifact deletion use the same job fence as publication. A missing execution-exit receipt, an active reader, and a failed cleanup or synchronization postpone cleanup and keep the appropriate capacity reserved. The maintenance pass also compares a bounded filesystem inventory with the active reservation ledger and live references. The first successful audit opens admission after migration. Unexpected paths or accounting inconsistencies are reported and block admission after detection. Unknown files require operator investigation. Generated orphans with known attempt reservations are recovered through the normal attempt cleanup. Backup and restore procedures must coordinate the database and artifact volume.

## Storage capacity and deployment assumptions

The existing attempt ledger provides both a shared reservation count and a byte budget. An unsettled attempt reserves 128 KiB for the 64 KiB staging allocation and the independent protected copy. This covers pending work, running work, a generated orphan, and a replaced attempt until it is safe to reconcile. After successful staging cleanup the reservation drops to a single 64 KiB envelope until verified deletion. The staging hard link to the protected inode does not charge another copy. Open readers keep the object and its remaining reservation until their descriptors close. Filesystem allocation rounding, directories, and other metadata are outside the byte ledger.

Submission and recovery serialize admission with a PostgreSQL transaction advisory lock. An idempotent replay can read existing state during saturation. New work and replacement attempts check the shared count and byte budget, the last reconciled accounting status, and available blocks and inodes. The free-space test keeps configurable headroom plus a conservative allowance for unsettled work and new allocation. The worker checks available space again before creating the staged output and the protected copy. These checks are snapshots and actual writes can fail if the filesystem changes underneath them. A new submission rejected for storage capacity returns `503` with `Retry-After`. Recovery preserves the existing terminal failure policy if a replacement cannot be reserved. Submission and recovery require matching admission settings.

The local Compose volume uses Docker's `local` driver with no mount options. The verified Docker Desktop Linux ARM64 topology uses a shared ext4 mount with no project quota mount option. Docker Desktop disk-image settings cover aggregate VM usage. Storage-driver controls for a container writable layer apply to that layer. Uvibe's per-file output limit and PostgreSQL admission budget cover application-managed work. A `statvfs` check observes availability on the mounted filesystem. Independent persistent capacity requires a volume or dedicated filesystem with an enforced byte and inode boundary, provisioned outside the application containers. [Docker volumes](https://docs.docker.com/engine/storage/volumes/), [Docker storage drivers](https://docs.docker.com/engine/storage/drivers/select-storage-driver/), [Docker Desktop disk settings](https://docs.docker.com/desktop/settings-and-maintenance/settings/), [Filesystem capacity reporting](https://man7.org/linux/man-pages/man3/statvfs.3.html), [Linux quota subsystem](https://docs.kernel.org/filesystems/quota.html).

Select production storage with same-filesystem hard links, cross-process local inode locking, directory synchronization, durable metadata, and a managed backup and restore policy. A dedicated sized filesystem or a correctly configured project quota can supply the physical cap. Verify enforcement with bounded writes on a disposable instance of that backend and confirm mount options and quota reporting. The local checks cover process crash, container replacement, and PostgreSQL restart with WAL durability settings enabled. Host power loss, kernel failure, storage-device failure and loss of either volume require separate validation and recovery procedures. A bounded tmpfs test demonstrates the Linux write failure path. [Docker tmpfs](https://docs.docker.com/engine/storage/tmpfs/), [PostgreSQL WAL durability](https://www.postgresql.org/docs/18/runtime-config-wal.html), [Artifact storage ADR](adr/0002-local-artifact-lifecycle.md).

## Deployment boundary

Only explicitly enabled local mode mounts the trusted submission, cancellation, state and result routes. Compose publishes the API on host loopback. Product authentication will identify the actor and authorize access to the job and artifact at the application entry points. Opaque UUIDs are resource locators. Production configuration excludes the trusted routes.

Review the open base and PostgreSQL image findings, enforce production storage budgets, and validate executable isolation, network restrictions, credential isolation, CPU, memory, and process controls before real multimedia flows. Public deployment and hostile input processing are outside the current implementation. [Durable processing ADR](adr/0001-durable-processing.md), [Durable jobs feasibility](feasibility/durable-job-processing.md), [Ownership-aware recovery feasibility](feasibility/ownership-aware-job-recovery.md).
