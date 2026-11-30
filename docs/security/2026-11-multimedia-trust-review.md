# Uvibe multimedia execution trust review

Reviewed on Docker Desktop Linux ARM64 with CPython 3.14.10 and uv 0.13.10. The [threat model and policy](multimedia-threat-model.md) are the permanent product reference.

## 1. Executive Summary

Keep the reviewed local synthetic workload boundary. The Worker now validates successful diagnostic payloads before treating their replies as exit evidence. The executor rejects missing or relaxed resource controls at startup. The local API still admits only fixed generated fixtures and approved operations. The four Media Executor high findings remain open. Controlled external acquisition, untrusted processing, and public deployment each require their own approval and evidence.

## 2. Repository Preflight

The checkout started clean. Reviewed AGENTS.md, README, architecture, four ADRs, the previous runtime engineering report and its ARM64 evidence, CI, Compose and the Dockerfile. Followed the actual admission, fixture adapter, native launcher, IPC, PostgreSQL ownership, reservation, publication and cleanup paths. The prior 26 default tests, 22 Docker cases, 24 nested Linux/PostgreSQL cases and eight architecture contracts were historical evidence. This review rebuilt application artifacts and exercised the current code through its normal entry points.

## 3. Protected Assets and Trust Boundaries

**DOCUMENTED.** Protect credentials, attempt ownership and dispatch state, storage reservations, artifact bytes and metadata, and availability of current and subsequent work. The Worker transfers bounded media bytes across the Unix socket while keeping business authority and permanent storage on its side. The local API has no tenant authorization. A Docker operator and the Linux kernel can exercise wider authority than any application identity. [Threat model and data flow](multimedia-threat-model.md#scope-and-authority).

## 4. Threat Model

The scenario table applies confidentiality, integrity, availability and cross-workload impact to attacker-controlled input, native parser compromise, executor compromise, persistent state, hostile IPC, exhaustion, kernel escape, and acquisition compromise. **INFERRED.** A successful compromise may affect the current operation and later work within the same boundary. **UNVERIFIED.** Kernel-escape resistance and future multi-tenant protection. [Scenario matrix](multimedia-threat-model.md#threats-by-compromise-scenario).

## 5. Native Parser Compromise Assessment

The normal launcher gives the native child the executor's UID/GID, a minimal environment, standard streams and the current scratch descriptors. Socket creation, common process inspection and signalling helpers, and process-group reassignment are filtered. The supervisor is nondumpable. **INFERRED.** Arbitrary native instructions retain the same UID's access to visible files and bounded writable mount areas, plus other permitted syscalls. CLI allowlists constrain only documented native-tool behavior. [Authority analysis](multimedia-threat-model.md#native-process-and-executor-boundaries).

## 6. Full Executor Compromise Assessment

**INFERRED.** Control of the authenticated peer permits substituted bytes, fabricated diagnostics or exit claims, and interference with subsequent work. Its ordinary runtime authority excludes PostgreSQL access, Worker credentials, business tokens and artifact mounts. The Worker controls staging and PostgreSQL controls publication authority. A correctly fenced job can still receive a dishonest candidate from a compromised executor. [Executor assessment](multimedia-threat-model.md#native-process-and-executor-boundaries).

## 7. IPC Trust Assessment

**DOCUMENTED.** The Worker binds a single response to the sent request ID, validates the bounded frame, enum, lengths and diagnostic payload, and requires EOF. It records incomplete or invalid sent operations as uncertain and preserves the existing recovery path. A valid receipt remains an executor assertion. A future verifier of execution exit must have authority outside that executor. [Field-by-field contract](multimedia-threat-model.md#unix-socket-contract).

## 8. Artifact Verification Limitations

**DOCUMENTED.** Size and SHA-256 tie a particular artifact to the verified bytes. The publication fence authorizes the installation. Inspection and decode provide checks for the approved profiles. **INFERRED.** A compromised executor can falsify every media check inside its boundary. Separately isolated verification and restricted delivery profiles are prerequisites for a future untrusted workload. Shared-parser vulnerabilities remain relevant even with an independent verifier. [Artifact guarantees](multimedia-threat-model.md#artifact-and-consecutive-job-guarantees).

## 9. Cross-Job Isolation Assessment

**INFERRED.** Scratch cleanup, fresh native processes and connection teardown handle ordinary operation. Same-UID writable mounts and long-lived supervisor memory can retain state under compromise. Restarting the executor releases its private scratch state. The Worker can retain the shared IPC mount. Require fresh execution and writable state per untrusted attempt, separate verification, and independently confirmed teardown. [Cross-job guarantees](multimedia-threat-model.md#artifact-and-consecutive-job-guarantees).

## 10. Execution Isolation Alternatives

**DOCUMENTED.** Rootless Docker and user namespaces reduce host privilege while sharing the Linux kernel. Disposable containers address state reuse. gVisor inserts an application kernel. Kata and dedicated VMs introduce distinct guest kernels and more deployment overhead. **UNVERIFIED.** Uvibe compatibility, startup cost and actual resource enforcement for alternatives. Validate the native programs, peer identity and transport on ARM64 and amd64 before selecting a runtime. [Comparison and official sources](multimedia-threat-model.md#isolation-alternatives-and-deployment-decision).

## 11. Execution Trust Policy

**DOCUMENTED.** The existing local setting enables only packaged generated fixtures, and the Worker verifies the selected fixture against its fixed file mapping and read-only mount. Source URLs, uploads and client trust claims have no admitted representation. The existing four profiles, bounded storage admission and isolated executor are required. Startup requires private cgroup v2 plus capped scratch and IPC tmpfs with the required permissions. The Linux ARM64 scope is a deployment decision. [Admission policy](multimedia-threat-model.md#admission-and-resource-policy).

## 12. Resource Exhaustion Assessment

**DOCUMENTED.** Input and frame bounds, transactional admission and serial execution limit initial demand. The native process receives probe, allocation, thread, output and wall limits. Kernel limits separately cover CPU, memory, swap and processes, plus byte and inode quotas on both writable mounts. Duration, streams, resolution and decode checks apply after the initial parse. Replacement attempts retain charges for uncertain predecessors. **UNVERIFIED.** Production host-wide capacity and adversarial workload budgets. [Resource policy](multimedia-threat-model.md#admission-and-resource-policy).

## 13. Existing Vulnerability Disposition Impact

**VERIFIED.** The rebuilt images reproduced the previous advisory and package matches. Scout reported 29 API, 29 Worker and 122 Executor matches, including four Executor highs. Direct inspection confirmed fixed Zstandard in the three Uvibe images and the older revision in the existing pinned PostgreSQL image. **DOCUMENTED.** The four Executor highs remain open in Trixie. Expat exposure and the Speex caller-owned-buffer prerequisite are distinct from the extra FFmpeg decoding and remux paths. Bundled CPython Expat needs review before any XML input. PostgreSQL gosu dispositions remain scoped to the reviewed ARM64 image and startup configuration. [Image evidence](evidence/multimedia-trust-images-arm64.txt), [Disposition register](dispositions.md), [Debian Expat tracker](https://security-tracker.debian.org/tracker/source-package/expat), [Debian Speex tracker](https://security-tracker.debian.org/tracker/source-package/speex), [Debian FFmpeg tracker](https://security-tracker.debian.org/tracker/source-package/ffmpeg), [Debian Zstandard advisory](https://security-tracker.debian.org/tracker/CVE-2026-124851).

## 14. Future Acquisition Requirements

**DOCUMENTED.** A future fetcher needs provider authorization, a narrow URL contract, validated DNS and addresses bound to the connection, redirect revalidation, private and reserved IP denial and controlled egress. Download bytes, time and concurrency need a separate reservation. Transfer through private quarantine with coordinator-assigned provenance and independent size and integrity accounting. The fetcher has no publication authority. The native executor stays network-denied. [Acquisition boundary](multimedia-threat-model.md#future-acquisition-and-owner-decisions).

## 15. Implemented Security Improvements

- Enforced known fixture and operation values and a read-only filesystem for packaged fixture descriptors. Bound the selected audio duration against the media profile envelope.
- Hardened the existing receipt and payload contract with unique keys, bounded inspection shape and scalar fields, and bounded terminal decode progress. Malformed successful payloads now join invalid envelopes and truncated transfers in the uncertain-exit path.
- Verified effective cgroup CPU, memory, swap and PID ceilings and mount type, flags, ownership, byte and inode limits before opening the listener.
- Added synthetic reply faults, a valid-looking forged decode result stopped by the real publication fence, and a harmless same-UID capability probe.

## 16. Verification Results

The final Linux ARM64 run passed **24 Docker cases in 549.05 seconds**, including **24 nested PostgreSQL and Linux cases in 19.28 seconds**. The assertions used generated fixtures, bounded IPC faults and disposable services. They exercised specific confinement controls. Kernel-escape resistance remains **UNVERIFIED**. [Container transcript](evidence/multimedia-trust-containers-arm64.txt).

| Verification | Result |
| --- | --- |
| All four trusted profiles, artifact metadata, checksums and download | PASS · VERIFIED |
| Unknown profiles, external and user-provided sources and client trust claims rejected | PASS · VERIFIED |
| Production cannot enable trusted jobs and executor rejects a relaxed memory ceiling | PASS · VERIFIED |
| Inspection and progress metadata bounds, malformed and oversized replies, duplicate receipts and invalid statuses | PASS · VERIFIED |
| Wrong execution ID produces no artifact and retains uncertainty | PASS · VERIFIED |
| Plausible forged decode report reaches the real publication transaction, which rejects a cancelled attempt | PASS · VERIFIED |
| Truncated output fails publication, and missing or invalid receipts retain reservations after reconciliation | PASS · VERIFIED |
| Ordinary scratch and connection cleanup permit consecutive jobs without executor restart | PASS · VERIFIED |
| Network denial, peer credentials, identity, mount and credential restrictions, and harmless native capability probe | PASS · VERIFIED |
| Effective cgroup and tmpfs limits, native output and diagnostic caps, deadlines and transactional storage admission | PASS · VERIFIED |
| Live FFprobe and IPC cancellation, deadline, ownership loss, native and service crashes, database unavailability and recovery | PASS · VERIFIED |
| Eight architecture dependency contracts | PASS · VERIFIED |

## 17. Regression Results

| Check | Result |
| --- | --- |
| `uv lock --check`, `uv sync --locked` | PASS |
| Ruff lint and formatting | PASS |
| mypy on `src` | PASS · 36 source files |
| Import Linter | PASS · eight contracts |
| Default pytest | PASS · 37 passed, 48 environment-gated skips |
| `uv audit --locked` | PASS · 46 packages, no known vulnerabilities or adverse project statuses |
| `uv build`, wheel and sdist inventory | PASS |
| `git diff --check` | PASS |
| API, Worker, Media Executor and verification builds | PASS · Linux ARM64 |
| Docker Scout SARIF, SPDX and prior-match comparison | PASS · rebuilt API, Worker and Executor. [Raw reports](evidence/multimedia-trust-scans-arm64.tar.gz) |
| PostgreSQL repeat image scan | NOT RUN · official image pin retained, package version checked |
| Hosted CI, Linux amd64, alternative runtimes and production | NOT RUN |

## 18. Documentation Updates

Added the threat model, admission policy and this engineering report. Updated README, architecture and the security index and disposition notes. ADR 0004 remains the architecture decision for local isolated native execution.

## 19. Cleanup Results

**PASS.** Verified zero disposable containers, networks, volumes, credential files and verification image tags. No FFmpeg or FFprobe processes remained active in Uvibe Compose containers. Removed the disposable working directories after preserving the evidence. The existing PostgreSQL volume remained in place. [Cleanup inventory](evidence/multimedia-trust-cleanup.txt).

## 20. Deviations and Technical Justifications

Intermediate Docker runs were **FAIL** on empty program and stream-group sections emitted by FFprobe and its uppercase Matroska brand tag. The schema now admits those exact forms. The capability probe initially lacked an import path after the supervisor scrubbed its environment. The test now imports its fixed module from the installed image path while checking the minimal environment. The final Docker suite was **PASS**. The initial OSV call hit sandbox DNS restrictions and the approved rerun was **PASS**.

The implementation derives provenance from the existing fixture type and source mapping, without adding a user-settable trust claim. It treats malformed successful diagnostics as uncertain exit evidence, which can retain capacity until verification. Startup probes intentionally require the private cgroup v2 and tmpfs contract already used by Compose. Platform approval is recorded separately from those Linux runtime checks.

## 21. Remaining Risks and Owner Decisions

- Project and application security owners decide acceptable input scope, open native finding dispositions, supported profiles and residual risk.
- Platform and reliability owners validate isolated execution, independent verification, teardown proof and target kernel/runtime behavior. They own production byte and inode quotas and recovery.
- Product and API owners define identity, provider permissions, per-resource authorization, tenant budgets, retention and safe delivery. Public operation also requires storage backup and restore evidence and distribution and codec licensing review.

## 22. Recommended Next Engineering Task

Define and test application-owned Media Sources and URL-validation contracts with synthetic input and an offline resolver or address fixtures. Include authorization, provenance, redirect policy and resource accounting. Keep network fetch and native processing of those inputs disabled during this phase.

| Decision | Recommendation |
| --- | --- |
| A. Continued trusted local development | Continue with the reviewed local synthetic scope and existing operational conditions. |
| B. Implement controlled source and URL-validation contracts | Proceed with offline contract implementation and tests. |
| C. Controlled external acquisition | Blocked pending approval and verification of a separately scoped fetcher, controlled egress and private quarantine. |
| D. Untrusted multimedia processing | Blocked pending per-attempt isolation, independently verified teardown and output, parser finding review and owner approval. |
| E. Public deployment | Blocked pending authentication, resource authorization, target-platform verification, production quotas and recovery, vulnerability dispositions and licensing review. |
