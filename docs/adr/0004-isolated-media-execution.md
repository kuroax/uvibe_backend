# ADR 0004 — Isolated native media execution

Accepted for trusted local synthetic media.

## Context

Native media parsers previously ran inside the database-connected worker. The conversion feature already owns the attempt, its storage reservation, and the publication fence. A parser execution boundary needs its own operating-system confinement and lifetime.

## Decision

Run one Media Executor per local Compose project. It has a private PID namespace, Docker's none network mode, a read-only root filesystem and a non-root identity without capabilities. Docker's default seccomp remains active. The executor reads standard OS files and its pinned native libraries and Python modules. It receives no application or database secrets and has no artifact mount. The broker is the main child of Docker init. On Docker Desktop Linux ARM64, only loopback is up in this network namespace. The kernel's fallback tunnel devices are down and have no routes.

The Worker owns planning, acceptance, storage, retries and publication. The executor admits one authorized connection at a time. Use bounded Unix socket streaming with peer credential checks and a read-only listener mount on the Worker side. The request carries typed intent and media bytes. Artifact descriptors stay on the Worker side. Anonymous seekable scratch and enforced container and process limits bound native work. [Wire and resource policy](../security/multimedia-threat-model.md#unix-socket-contract).

Use the maintained Debian Trixie FFmpeg and FFprobe package from a signed archive snapshot for its stable release branch, coordinated native dependencies and ARM64 and amd64 availability. Keep the native tools in the executor. Build the synthetic fixtures from the same native stage and verify the required encoders, decoders, formats and seekable `fd` protocol. Refresh the snapshot, package pin and capability checks together after reviewing Debian security updates. [Docker build](../../Dockerfile), [Debian FFmpeg package and source](https://packages.debian.org/trixie/ffmpeg), [Debian security tracker](https://security-tracker.debian.org/tracker/source-package/ffmpeg).

EOF stops unfinished work. The supervisor drains diagnostics, escalates termination within bounded time, and exits the executor lifecycle if it cannot establish quiescence. A valid receipt must match the current connection, and publication still requires Worker authority. A lost receipt preserves the old attempt's reservation pending independently verified exit. [Recovery operations](../../README.md#recovery-operations).

## Alternatives and consequences

The prior in-worker child could restrict socket creation but shared the worker's filesystem and lifetime. A network RPC service would introduce routing and a larger authentication surface. Passing artifact descriptors would grant filesystem authority independently of the executor's mount permissions. Streaming costs bounded copies and works with seekable media. Per-job containers would require a new controller and privilege model and should be evaluated when hostile workloads have an approved threat model.

This boundary relies on Linux and Docker confinement and on the installed executable and executor for truthful media inspection. It shares the host kernel. An untrusted-input deployment requires a separate review of parser compromise, per-job isolation, dependency advisories, production storage and licensing. [Docker engine security](https://docs.docker.com/engine/security/), [Docker none driver](https://docs.docker.com/engine/network/drivers/none/), [Linux PID namespaces](https://man7.org/linux/man-pages/man7/pid_namespaces.7.html), [Linux Unix sockets](https://man7.org/linux/man-pages/man7/unix.7.html), [FFmpeg Security](https://ffmpeg.org/security.html).

The Debian build enables GPL components through `libx264`. Before redistribution, retain license and copyright notices and meet the corresponding-source and build-material obligations for the exact shipped build and libraries. Debian publishes the source tarball, packaging patches and copyright data. Review codec rights for the intended use and jurisdictions before redistribution or public use. [FFmpeg licensing](https://ffmpeg.org/legal.html).
