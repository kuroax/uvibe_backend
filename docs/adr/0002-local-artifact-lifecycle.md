# ADR 0002 — Artifact retention on shared local storage

Status is accepted for trusted local use.

## Context

Publication uses PostgreSQL ownership fencing and protected local files. The job result and filesystem have separate commit points. Retaining every completed artifact eventually consumes the shared attempt slots. Expiration must preserve conversion history and protect readers that already gained access.

## Decision

Persist publication, expiration, deletion authorization, and deletion completion timestamps. The job and artifact reference remain after cleanup. At the schema upgrade, existing committed artifacts keep an indefinite availability period. New publications set their immutable deadline using the worker's configured development policy and the PostgreSQL clock.

Retain attempt-level reservations. Charge two file envelopes while staging is unsettled and one for a retained object after staging cleanup. Replacements need their own reservation. Coordinate new admissions transactionally and use filesystem availability as a separate guard.

Serialize read authorization and cleanup on the job row. Readers hold shared inode locks across streaming. Maintenance requires quiescence, a committed deletion authorization, and the exclusive inode lock before unlink. Synchronize the directory before committing deletion and releasing the reservation.

## Consequences

The operating model requires a trusted single local storage namespace for the application runtimes and a filesystem with the required hard-link, locking, and synchronization semantics. An uncertain execution exit, unexpected missing file, or unresolved accounting discrepancy can withhold capacity until investigated. Physical enforcement remains a deployment responsibility. The existing named volume provides persistence across container replacement. Production storage needs independent byte and inode enforcement and recovery verification before public use.
