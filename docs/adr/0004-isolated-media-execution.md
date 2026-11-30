# ADR 0004 — Isolated native media execution

Accepted for trusted local synthetic media.

## Context

Native media parsers previously ran inside the database-connected worker. The conversion feature already owns the attempt, its storage reservation, and the publication fence. A parser execution boundary needs its own operating-system confinement and lifetime.

## Decision

Run one Media Executor per local Compose project. It has a private PID namespace, Docker's none network mode, a read-only root filesystem and a non-root identity without capabilities. Docker's default seccomp remains active. The executor reads standard OS files and its pinned native libraries and Python modules. It receives no application or database secrets and has no artifact mount. The broker is the main child of Docker init. On Docker Desktop Linux ARM64, only loopback is up in this network namespace. The kernel's fallback tunnel devices are down and have no routes.

The worker admits business work through the existing queue and owns planning, acceptance, storage, retries and publication. The executor admits at most one authorized socket connection for media at a time. A version-1 request contains a fresh execution ID, a bounded relative deadline and typed operation fields. Conversion allows the four approved profiles and bounded stream indexes. Inspection and decode use forced demuxers. Framed JSON is capped at 512 bytes. The remainder is bounded binary media and a fixed upload marker. The reply echoes the ID and returns an enumerated result plus bounded candidate bytes or diagnostics. Unix peer UID/GID checks supplement socket mode 0660. The worker mounts the shared 64 KiB/32-inode IPC tmpfs volume read-only. Native child socket creation and access to broker communication descriptors are restricted.

Use chunked streaming and anonymous seekable tmpfs files. Input and output each have a 64 KiB limit. A regular conversion can consume 128 KiB of scratch data plus metadata. The executor has one CPU, 192 MiB of memory including tmpfs pages, no additional swap, 32 PIDs and a 1 MiB/64-inode scratch mount. One native command runs at a time. The per-request budget cannot exceed 120 seconds. Socket handshake, upload and response have independent I/O time bounds. The worker also enforces one deadline across the whole conversion. The native launcher limits file size and core dumps, restricts descriptors and extends the child seccomp policy.

EOF stops unfinished work. The supervisor drains both pipes, signals the process group, escalates after one second, and gives SIGKILL up to two additional seconds for quiescence. Failure to establish quiescence exits the executor lifecycle. Docker handles the private PID namespace and on-failure restart. A completion receipt is accepted only on the current connection and the worker still holds publication authority. A lost receipt preserves the old attempt's reservation pending independently verified exit. The coordinator owns the existing replacement policy. For manual confirmation, use the operations instructions in the README.

## Alternatives and consequences

The prior in-worker child could restrict socket creation but shared the worker's filesystem and lifetime. A network RPC service would introduce routing and a larger authentication surface. Passing artifact descriptors would grant filesystem authority independently of the executor's mount permissions. Streaming costs bounded copies and works with seekable media. Per-job containers would require a new controller and privilege model and should be evaluated when hostile workloads have an approved threat model.

This boundary relies on Linux and Docker confinement and on the installed executable and executor for truthful media inspection. It shares the host kernel. An untrusted-input deployment requires a separate review of parser compromise, per-job isolation, dependency advisories, production storage and licensing. [Docker engine security](https://docs.docker.com/engine/security/), [Docker none driver](https://docs.docker.com/engine/network/drivers/none/), [Linux PID namespaces](https://man7.org/linux/man-pages/man7/pid_namespaces.7.html), [Linux Unix sockets](https://man7.org/linux/man-pages/man7/unix.7.html), [FFmpeg Security](https://ffmpeg.org/security.html).
