# Uvibe runtime security review

Scope reviewed 2026-11-30 UTC on Docker Desktop Engine 29.9.3, Linux ARM64. The local time in Mexico City was November 29.

## 1. Executive summary

The rebuilt Uvibe images include the Debian fix for CVE-2026-124851. PostgreSQL remains on the current official 18.7 Trixie image. Scout reported four PostgreSQL critical and 30 high findings, all against the Go standard library in gosu. The exact Linux ARM64 binary and entrypoint evidence support configuration-scoped non-applicability for those 34 findings. Four Media Executor highs remain open. All 38 matches and the remaining lower-severity results are preserved. The local scope remains trusted synthetic media. [Finding register](dispositions.md), [Debian DSA-6657-1](https://security-tracker.debian.org/tracker/DSA-6657-1).

## 2. Repository preflight

The checkout was clean at `0867d67`. Preflight covered repository guidance, the four ADRs, feasibility reports, local Scout evidence, runtime targets, Compose, CI, lockfile, role provisions and checksummed migrations, native supervisor, IPC adapter and container tests. The previous ignored reports listed findings and some artifact metadata. They lacked complete reproducible advisory provenance and did not individually assess the high and critical findings. Earlier feasibility workloads were outside the regression scope.

## 3. Actual runtime and dependency inventory

All images were Debian 13.8. The official CPython pin is 3.14.10 slim Trixie. Build dependencies use the separate uv 0.13.10 image. The Debian snapshot cutoff for the signed base overlay and native closure is `20261129T000000Z`. The official Python and PostgreSQL ARM64 manifests both identify the Debian Trixie slim parent digest `sha256:65d15c0ac2dd6639a130a05ffaf36b9d60697ef8d07125d79aecaaa9871bc97b`. [Python image source revision](https://github.com/docker-library/python/tree/01dcc3d31fcd879f9af36e097bd96328a457f4bd/3.14/slim-trixie), [PostgreSQL image source revision](https://github.com/docker-library/postgres/tree/31f4af9d429410ba4ad1f6e394daecd9ae7edfa7/18/trixie), [Debian Snapshot](https://snapshot.debian.org/).

| Runtime and local image tag | Identity and boundary | Inventory |
| --- | --- | --- |
| API · `uvibe-security-api:local` | UID:GID 10001:10001, dropped capabilities, read-only image and artifact mount. Host HTTP binds to loopback and the runtime also joins the internal database network. | [Artifact identity, OS and wheel packages](evidence/api-arm64.txt) |
| Maintenance · same image as API | 0:10001, dropped capabilities, read-only image, writable private artifact volume, internal database network and Maintenance role. | [Shared artifact inventory](evidence/api-arm64.txt) |
| Provision and migrate · same image as API | 10001:10001, dropped capabilities, read-only image, database network only. Provision uses bootstrap credentials and sets up scoped roles. Migration uses its separate installer role. | [Shared artifact inventory](evidence/api-arm64.txt) |
| Worker · `uvibe-security-worker:local` | 0:10001 with SETUID, SETGID and KILL, read-only image, writable artifacts, read-only IPC mount, internal database network and Worker role. | [Artifact identity, fixtures and packages](evidence/worker-arm64.txt) |
| Media Executor · `uvibe-security-executor:local` | 10003:10001, zero effective, permitted, bounding and ambient capabilities. Private PID and network namespaces, no network attachment, read-only image, bounded IPC and scratch tmpfs. | [Artifact identity, native libraries and decoder/demuxer inventory](evidence/executor-arm64.txt) |
| PostgreSQL · `postgres:18.7-trixie` | Root entrypoint switches to 999:999. The steady-state server has zero effective capabilities, a nonzero default bounding set and Docker seccomp. It joins only the internal database network, publishes no host port and uses a private data volume. | [Official index, ARM64 manifest, packages and shared libraries](evidence/postgres-arm64.txt) |

The inventory captures OS package lists and shared libraries for FFmpeg, FFprobe, PostgreSQL and psql. The gosu ELF is static. Docker init belongs to the host runtime. Scout exported SPDX SBOMs for the four distinct runtime images. The verification-only target adds development dependencies and test fixtures. [SBOM archive](evidence/arm64-spdx.tar.gz), [Observed process capabilities and mapped libraries](evidence/runtime-observed.txt).

## 4. Initial vulnerability baseline

**PASS** for four Docker Scout v1.28.0 SARIF scans and an OSV-backed locked uv 0.13.10 audit. Scout did not expose an advisory database timestamp. The scan date, artifact identifiers and scanner output are preserved. SARIF retains the package PURL and installed version, advisory link, affected range, severity and fix when supplied. The initial totals were 30 API, 30 Worker, 123 Media Executor and 124 PostgreSQL. The historical Worker total and Executor and PostgreSQL high/critical counts matched. Earlier historical totals can vary by artifact and advisory feed date. [Initial and final Scout SARIF](evidence/scout-sarif.tar.gz).

The initial application image IDs were `sha256:ec2da914c4691d7e235cb7169a893fac506ad768a029d7d3cf28c8bd96b487ab` for API, `sha256:5696fe46aafbd5dface6a68b4ac4babe2a0e1c9cd44d8c9c6b5024a13630a613` for Worker and `sha256:a27c9f685635c50e81acaa36fc3a5929ea770f436c84261f29c1c09d381ca6b8` for Executor. Both PostgreSQL scans used the same official index and ARM64 manifest.

## 5. PostgreSQL critical findings

Four critical matches are in gosu 1.20 compiled with Go 1.24.6. Go's `govulncheck` v1.1.4 binary analysis used a database timestamp of `2026-11-24T15:56:00Z`. The four findings require TLS resumption, vulnerable IDNA handling, Windows directory junction processing, or an HTTP/2 server. Static analysis and source/configuration inspection excluded those prerequisites. The helper is invoked on initial and subsequent startup and execs the unprivileged entrypoint. No Go runtime policy disposition applies to the PostgreSQL C server. The latest official `18-trixie` tag resolved to the existing pin. [Four individual findings](dispositions.md#postgresql-image--go-standard-library-in-gosu), [Binary analysis](evidence/gosu-binary.txt), [PostgreSQL version policy](https://www.postgresql.org/support/versioning/).

## 6. PostgreSQL high findings

All 30 Scout highs are individual gosu standard-library associations. The binary scan found no matching affected symbol. One item matched the ordinary `os` package while requiring an absent Root call. Scout reported no high/critical match for PostgreSQL 18.7, libpq, libxml2 or OpenSSL. Direct inspection and official advisories cover those components separately. PGDG `libpq5` is `19.0-2.pgdg13+1` inside the PostgreSQL 18 image. The server and psql are 18.7. PostgreSQL links libxml2, Zstandard and OpenSSL. The observed configuration enforces SCRAM for cross-container traffic. Local Unix socket and loopback trust are within the database container. The local server has TLS off. `fsync`, `synchronous_commit` and `full_page_writes` are on. `plpgsql` is the sole installed extension in the disposable application database. [Register and expanded triage](dispositions.md), [PostgreSQL live observations](evidence/postgres-observed.txt), [PostgreSQL 18.7 fixes](https://www.postgresql.org/docs/release/18.7/).

## 7. Media Executor findings

The final package supplies FFmpeg and FFprobe 7.1.5-0+deb13u1. Both load Expat and Speex. All four highs remain installed at vulnerable Debian revisions. The register covers the parser prerequisites, mitigations and patch availability separately. Signed Trixie sources have no fixed revision for these findings or a newer FFmpeg candidate. Debian tracks additional FFmpeg issues beyond Scout. The format and protocol restrictions limit direct routing and the executor limits compromise impact. Application-level codec checks follow the initial native probe. A fully supported hostile-input policy remains open. [FFmpeg security](https://ffmpeg.org/security.html), [Debian FFmpeg tracker](https://security-tracker.debian.org/tracker/source-package/ffmpeg), [Executor dispositions](dispositions.md#media-executor--high-severity).

## 8. Bundled native library findings

Psycopg binary 3.3.9 uses bundled libpq 18.6 (`PQlibVersion() = 180006`) and bundled OpenSSL 3.5.9. The host Python in the runtime separately loads Debian OpenSSL 3.5.9. The wheel also maps its vendored LDAP/LBER, Kerberos/GSSAPI, SASL, crypt, keyutils and com_err libraries. The actual DSO names are in the inventory. Their full upstream component versions were not established from SONAMEs. PostgreSQL advisories distinguish client paths from server fixes. For example, libpq's CVE-2025-12818 was fixed in 18.1. The reviewed OpenSSL 3.5.10 advisories concern specific APIs and protocols. The current database configuration has no corresponding untrusted TLS, DTLS, QUIC or CMS flow. A later official Psycopg wheel is the supported update path for the bundle. [Installed native libraries](evidence/api-arm64.txt), [Psycopg binary installation](https://www.psycopg.org/psycopg3/docs/basic/install.html), [PostgreSQL security advisories](https://www.postgresql.org/support/security/), [OpenSSL 3.5 advisories](https://openssl-library.org/news/vulnerabilities-3.5/).

CPython also includes an independent Expat 2.9.0 inside `pyexpat`. The installed module has no dynamic libexpat dependency. Its three advisory matches are tracked separately from the Executor's Debian package. The Python Zstandard extension links the Debian library and therefore receives the backported system fix. [Direct native module inspection](evidence/python-native-arm64.txt), [Bundled Expat dispositions](dispositions.md#cpython-bundled-expat--additional-advisory-matches).

## 9. Applied security updates

Pinned Debian's `libzstd1=1.5.7+dfsg-1+deb13u1` in the shared Uvibe runtime stage. APT retrieved the package from the existing signed Trixie security snapshot. The same snapshot now configures the shared stage and the multimedia dependency stage. The Dockerfiles' Python and uv image pins, PostgreSQL 18.7 official pin, FFmpeg pin and Python lockfile use the existing supported versions. Uvibe's client now aborts the underlying transport when graceful closure fails or is interrupted during the bounded wait.

## 10. Final vulnerability inventory

**PASS** for scanner execution on all four ARM64 artifacts. Disposition is separate.

| Image | Initial total | Final total | Critical / high / medium / low / unspecified |
| --- | ---: | ---: | --- |
| API, Maintenance, provision, migrate | 30 | 29 | 0 / 0 / 1 / 27 / 1 |
| Worker | 30 | 29 | 0 / 0 / 1 / 27 / 1 |
| Media Executor | 123 | 122 | 0 / 4 / 13 / 104 / 1 |
| PostgreSQL | 124 | 124 | 4 / 30 / 33 / 55 / 2 |

The Zstandard advisory disappeared from the three rebuilt image scans. Package inspection independently verified the fixed revision. That advisory remains in PostgreSQL. No findings were suppressed. The OSV lock audit reported no known vulnerabilities or adverse project statuses across 46 packages. [ARM64 package evidence](evidence/), [Debian fix](https://lists.debian.org/debian-security-announce/2026/msg00579.html).

## 11. Individual finding dispositions

The register covers every Scout critical and high with its prerequisite, present component, fixed branch and scope. It also covers the Zstandard and Shadow source-package matches and expands triage for libxml2, FFmpeg and OpenSSL. Raw SARIF preserves all lower-severity matches for review. [Register](dispositions.md).

## 12. Residual risks and required owner decisions

The four Executor high findings, bundled Expat, additional FFmpeg parser exposure, PostgreSQL's Zstandard package and the applicable native library advisories need ongoing review. The remaining supported remediation path is an upstream official image or stable Trixie revision, with a separate owner decision if no viable supported package path exists for a proposed expansion. No residual-risk acceptance was recorded.

## 13. Runtime security regression

**PASS** on Linux ARM64. The Compose assertions verified namespace isolation, no network attachment, non-root executor with zero capabilities, active seccomp and no-new-privileges, read-only image, 1 MiB/64-inode scratch and 64 KiB/32-inode IPC. The executor had no database secrets or artifact mount. Tests covered peer and filesystem restrictions, malformed/oversize/truncated protocol inputs, unsupported executable and format arguments, restricted child sockets and descriptors, and worker database and fenced publication access.

## 14. Mid-FFprobe cancellation

**PASS** on Linux ARM64. A test-only pipe gave the actual executable a trusted WAV prefix and held the stream open. The host observed `ffprobe` in the executor's private PID namespace before committing business cancellation. The process disappeared within the five-second assertion, the attempt received exit evidence, no artifact became visible, Maintenance released the reservation, and subsequent media processing succeeded in the same executor container.

## 15. Mid-transfer cancellation

**PASS** in both directions and for truncated output on Linux ARM64. Real Unix-socket transfers paused after an actual payload chunk. The input case produced a stopped receipt. The output case drained the bounded reply for its receipt while business authority already prevented publication. An intentionally truncated output could not establish exit to the Worker and remained reserved after Maintenance. All cases checked scratch reclamation, bounded cancellation, absence of an artifact and successful work on a subsequent connection. The existing incomplete-upload wire test passed.

## 16. Multimedia regression

**PASS** on Linux ARM64 for `extract-mp3`, `wav-to-mp3`, `remux-mp4` and `transcode-mp4`. The suite exercised inspection, conversion, reinspection and decode in the actual executor. It checked profile-specific output, stream-copy policy, digest and size, result visibility and idempotency. One passing run produced 8,576, 4,544, 42,921 and 35,286 output bytes respectively.

## 17. Automated verification

| Check | Result |
| --- | --- |
| `uv lock --check` and `uv sync --locked` | PASS |
| Ruff lint and format | PASS |
| mypy on `src` | PASS · 36 source files |
| Import Linter | PASS · 8 contracts |
| Default pytest | PASS · 26 passed, 46 environment-gated skips |
| `uv audit --locked` | PASS · 46 audited packages |
| `uv build` and archive inspection | PASS · wheel and sdist |
| `git diff --check` | PASS |

## 18. Container integration

**PASS** on Linux ARM64. All 22 Docker cases passed in 520.70 seconds, with 24 nested PostgreSQL/Linux cases passing in 22.15 seconds. The ARM64 suite exercises transactional enqueue, independent dispatch identities, publication fencing, pending cancellation, ownership loss, Worker and Executor crash recovery, artifact integrity, capacity, expiration and crash-safe deletion. Linux amd64 manifests, matching Psycopg wheel pins and the same Debian snapshot revisions of FFmpeg and Zstandard are available. **NOT RUN** on Linux amd64, hosted CI and the target deployment platform. [Container verification transcript](evidence/containers-arm64.txt).

## 19. Security automation changes

CI now runs the OSV lock audit as a separate failing step and logs the runtime image identities. Scanner evidence review remains an explicit step for security or release changes. A hosted image-scan job and automated high/critical delta enforcement are **NOT RUN**. The repository procedure calls for comparing the full report to the register before scope approval and treating advisory service errors separately.

## 20. Documentation updates

Added the review procedure, per-finding register, artifact inventories and this report. Linked the procedure from README and architecture guidance. The approved architecture and ADRs still govern the trust boundary.

## 21. Cleanup

**PASS**. The final inventory showed zero disposable Uvibe containers, volumes or networks, zero integration credential files, and zero FFmpeg or FFprobe processes in running Uvibe Compose containers. Removed the temporary extracted gosu binaries. Existing application volumes and data were outside the cleanup scope. [Cleanup inventory](evidence/cleanup.txt).

## 22. Deviations and technical justifications

The initial truncated-output test referenced an unqualified queue table. Correcting the schema qualified the observation without changing queue behavior. The first full run failed when the deliberate namespace crash left an untracked staging file on the shared artifact volume. Admission correctly failed closed at the next accounting pass. The corrected test writes its evidence to private, bounded tmpfs. Targeted retests passed the corrected namespace case and all four profiles. Package review selected the Zstandard fix despite its unspecified scanner severity. A custom FFmpeg build would add patch, licensing and regression ownership. The present `--no-install-recommends` closure contains linked shared library dependencies. Removing those libraries would break the maintained build.

## 23. Remaining deployment blockers

Untrusted media processing and external acquisition remain blocked pending parser/compromised-executor threat modeling, abuse and isolation review, supported dependency dispositions, and an approved SSRF-controlled acquisition boundary. Public deployment remains blocked pending authentication, resource authorization, target platform and kernel verification, production storage with independent byte and inode quotas, coordinated PostgreSQL/artifact backup and restore, host and volume failure recovery, and distribution/codec licensing review.

## 24. Gate and next engineering task

**READY WITH CONDITIONS** for a controlled development phase limited to local trusted synthetic workloads. Track the open issues and validate hosted CI and the target platform before expanding scope. The next engineering task is a scoped threat model and execution-policy review for a compromised parser or executor, followed by owner approval before any change to accepted media inputs. Untrusted processing and public deployment are **BLOCKED**.
