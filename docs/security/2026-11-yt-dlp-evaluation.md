# Uvibe yt-dlp compatibility evaluation

Local verification used CPython 3.14.10 and Docker Desktop Engine 29.9.3 on Linux ARM64. The provider fixture used only reserved `.test` hosts, disposable authoritative DNS and TLS, and generated WAV bytes.

## 1. Executive summary

**ADOPT WITH CONDITIONS** for the dedicated synthetic-only evaluation target. Uvibe successfully dispatched an explicitly registered extractor with real yt-dlp, selected a bounded direct resource, and sealed the exact acquired bytes through the existing PostgreSQL and filesystem path. The Trusted Dialer and regular runtimes use their standard images without the wheel. The fixture establishes the offline embedding path. General networked extraction requires a supported integration and separate containment evidence.

## 2. Repository preflight

The checkout was clean on `main`. Reviewed the repository instructions, README, architecture, acquisition and execution ADRs, multimedia threat model, dispositions, Media Sources policy, secure transport, Fetch and Trusted Dialer, coordinator, private quarantine, migration `005` and capacity accounting, execution admission, Dockerfile, Compose, CI and integration harnesses. Reused the single-attempt protocol, existing dialer endpoints, capacity ledger, grant and attempt fencing, and trusted operator exit verification.

## 3. Selected yt-dlp version

**PASS** for `2026.11.23`, the stable release identified by both GitHub and PyPI at review. The official wheel is `py3-none-any`, declares Python `>=3.11`, and installed on CPython 3.14.10 on macOS ARM64 and Linux ARM64. PyPI's provenance record identifies the upstream `yt-dlp/yt-dlp` GitHub Actions `release.yml` publisher. PyPI's change-of-provenance notice reflects a comparison with the preceding nightly workflow. The downloaded wheel matched the registry, attestation subject and locked SHA-256 `e9188e0c559905f7ee05acc1ba0b6fb3f310e7565bf6dea5f62b5300e0775e35`. PyPI validated the publication attestation. Independent Sigstore signature verification was **NOT RUN**. [Stable release](https://github.com/yt-dlp/yt-dlp/releases/tag/2026.11.23), [PyPI files and provenance](https://pypi.org/project/yt-dlp/2026.11.23/#security).

## 4. Security and dependency assessment

**PASS** for the isolated lock change. The wheel has no required third-party dependency or bundled native executable and carries the Unlicense file. Preserve that file when redistributing the wheel. Upstream's separately packaged executables and release archives have different licensing terms. The evaluation avoids optional HTTP/TLS libraries, Brotli, WebSocket and impersonation backends, metadata and crypto extras, browser credential tools, the EJS package and external JavaScript runtimes. The standard-library Urllib handler remains in the package. The adapter never enables its request director. [Tagged package metadata](https://github.com/yt-dlp/yt-dlp/blob/2026.11.23/pyproject.toml), [Licensing and dependency notes](https://github.com/yt-dlp/yt-dlp/blob/2026.11.23/README.md#installation).

Reviewed the 13 upstream advisories and their yt-dlp version ranges. Their reported yt-dlp ranges precede the selected release. Relevant classes include link-output, `--exec` and netrc command execution, aria2c manifest handling, unsafe filenames, cookie leakage, dynamically fetched extractor code and proxy injection. The evaluation avoids those paths. Confirming a fix range gives the version-level assessment for each published advisory. [Upstream advisories](https://github.com/yt-dlp/yt-dlp/security/advisories).

## 5. Integration strategies evaluated

| Strategy | Result |
| --- | --- |
| A. Extraction-only | **PASS** for the synthetic offline extractor. Uvibe performs every metadata and media request. The tagged Generic extractor performs its own initial GET, parses the returned response and can delegate redirects or manifests. The fixture therefore uses a narrow test extractor with prefetched input. |
| B. Controlled request handler | **NOT RUN** end to end. Source review found `Request`, `Response`, a director, handler classes and `build_request_director`. The normal entry point populates a private cached director from an internal registry. The director can try another handler after unsupported or unexpected errors. No upstream embedding contract was identified for exclusive handler installation, response and per-hop redirect semantics, or async cancellation. The evaluated design excludes that coupling. |
| C. Isolated yt-dlp downloader | **NOT RUN**. The tagged downloaders can use range/resume, fragment retries, temp files and external executables. Postprocessing adds conversion, merging and command hooks. Strategy A met the demonstrated requirement with Uvibe's existing transport and accounting. |

[Upstream embedding documentation](https://github.com/yt-dlp/yt-dlp/blob/2026.11.23/README.md#embedding-yt-dlp), [Tagged embedding implementation](https://github.com/yt-dlp/yt-dlp/blob/2026.11.23/yt_dlp/YoutubeDL.py), [Networking source](https://github.com/yt-dlp/yt-dlp/blob/2026.11.23/yt_dlp/networking/common.py), [Generic extractor](https://github.com/yt-dlp/yt-dlp/blob/2026.11.23/yt_dlp/extractor/generic.py), [Downloader implementations](https://github.com/yt-dlp/yt-dlp/tree/2026.11.23/yt_dlp/downloader).

## 6. Selected adapter architecture

The test-only `InfoExtractor` uses upstream's documented extractor authoring convention. The evaluation uses `YoutubeDL`, `add_info_extractor`, `auto_init=False`, and `extract_info(download=False, process=False)` as implemented by the pin. The options and version-specific `urlopen` denial require review on upgrade. No private handler, monkeypatch or fork is used. A typed infrastructure adapter validates exactly one HTTPS resource with a WAV hint and bound optional size and duration hints. The current grant supplies provider and source identity. Codec and quality information are outside this fixture's requirements. [Extractor developer guide](https://github.com/yt-dlp/yt-dlp/blob/2026.11.23/CONTRIBUTING.md), [Plugin wiki](https://github.com/yt-dlp/yt-dlp/wiki/Plugin-Development), [ADR](../adr/0007-yt-dlp-extraction-evaluation.md).

## 7. Synthetic extraction results

**PASS**. The actual library selected the explicitly registered test extractor for the scoped source URL and ran its extraction method against a second JSON document. The adapter validated the returned source identity and selected one direct resource. The fixture supplied an intentionally inaccurate size hint. The TLS fixture recorded exactly one request for each of the two metadata hosts and the two media hops. The other cases verified request counts and rejection before any forbidden HTTP hop. Built-in provider and Generic execution, real provider credentials, challenges, and quality or codec discovery were **NOT RUN**. [Scenario evidence](evidence/yt-dlp-evaluation-linux-arm64.txt).

## 8. HTTP compatibility findings

**PASS** for serial fixed GETs, bounded HTTP/1.1 headers, fixed-length bodies, and authorized absolute HTTPS media redirects. The TLS fixture checked the method and the exact Host, Connection and Accept-Encoding header shape. The suite rejected relative redirects, chunked and encoded responses, caller headers including a Range requirement, query-bearing resources, fragmented media, multiple resource choices and invalid or oversized metadata. `HEAD` has no adapter request path. The synthetic integration needed no transport changes, arbitrary methods, query support, cookies, manifests, or fragment handling. [Transport ADR](../adr/0005-secure-acquisition-transport.md).

## 9. Network enforcement evidence

**PASS**. Source identity, stage host and grant were checked before controlled resolution. The existing resolver validates the full answer, the dialer connects to the authorized numeric peer and owns the TCP descriptor, and Fetch verifies the TLS chain and hostname. Negative tests included missing secondary authorization, an unknown destination, denied CDN redirect and a redirect back to a metadata role. Deliberate yt-dlp `urlopen` use failed closed. Independent raw socket probes exercised IPv4, IPv6 and UDP, live services, DNS and PostgreSQL. The evaluation process itself received `EPERM` creating Internet sockets. The existing dialer allowlist also denied unapproved address and port pairs. A compromised Fetch can use permitted TCP streams outside the trusted HTTP logic and can misstate in-scope provenance.

## 10. Disabled capabilities

**PASS** for installed-image inventory and the confined executable-launch and fallback probes. Python embedding avoids CLI config and the updater. Plugin discovery and default extractors are disabled, as are disk cache, proxy, file URLs, JavaScript runtimes and remote components. The adapter has no caller options, cookies, netrc, postprocessors, external downloaders or credential mounts. The extraction call disables download and result traversal, and the result adapter rejects unsupported top-level and resource fields. No subtitle, thumbnail, playlist, live transfer, shortcut, sidecar or partial-file operation runs. The runtime uses a read-only root, bounded tmpfs and seccomp denial of process creation and executable invocation. Tests observed no PostgreSQL, quarantine, artifact or Docker mount in Fetch.

## 11. Resource accounting

**PASS**. Each metadata response is at most 4,096 bytes, further capped by the grant. Requests are sequential and the metadata is released before the media transfer. A 4,097-byte response was rejected. The existing 64 KiB per leg for Fetch, coordinator receive, and private quarantine caps the logical reservation at 192 KiB per attempt, with 1 MiB total, 128 objects and four outstanding attempts. The successful generated WAV was 684 bytes. The cgroup peak observed after extraction in the final run was 45,568,000 bytes under the 96 MiB memory cap. This is a point-in-time measurement of the peak up to extraction. The one-CPU quota, zero swap, 16 PID limit, 64 KiB/32-inode Fetch mount and existing transfer limits applied. The evaluation sets a four-second hard CPU limit and uses no yt-dlp scratch file.

## 12. Cancellation and teardown

**PASS** for revocation during metadata and media reads, Fetch and coordinator termination during a transfer, and operator handling of an intentionally blocked synchronous extractor. In the stall case the coordinator cancelled, Fetch remained alive, and the ledger retained capacity until the operator killed Fetch, stopped the dialer and verified both exited with zero PID, the correct generation and no restart policy. The standard Fetch suite separately covered cancellation during DNS, TCP connect, TLS establishment and IPC, plus attempt expiry and crashes around sealing. The selected path has no retries or background download tasks. Other extractors can retry internally or block synchronously. The local operator remains responsible for an unresponsive execution boundary. Autonomous, independently enforced wall-clock teardown for deployment was **NOT RUN**.

## 13. Quarantine integration

**PASS**. The coordinator verified the completed IPC transfer, counted the body, computed SHA-256, installed protected mode-0400 storage and committed only with current grant and attempt ownership. The sealed SHA-256 of the 684 bytes was `5949ef09bbbe49a34ee44f25a70048a8801f2e1a9caa3ef5bb33a11ff60b00fe`. Tests rejected stale and cancelled completion and denied another principal's lookup. The sealed reference retained external-candidate provenance and failed generated-fixture execution admission. FFmpeg and FFprobe were used only by the existing trusted profile regressions.

## 14. Automated and integration verification

| Check | Result |
| --- | --- |
| Lock, sync, Ruff lint and format, mypy, build and diff checks | **PASS** |
| Import Linter | **PASS** · 13 contracts |
| Default pytest | **PASS** · 192 passed, 107 environment-gated skips |
| Docker ARM64 yt-dlp and standard Fetch | **PASS** · 20 evaluation and 27 standard scenarios, two control groups in each |
| TCP/TLS checks and network controls | **PASS** · 34 checks and two live controls |
| PostgreSQL and filesystem quarantine | **PASS** · 25 cases |
| Docker durable processing and Media Executor | **PASS** · 24 cases, including 24 nested PostgreSQL and Linux checks, closed production routes and all four trusted multimedia profiles |
| Standard Dockerfile targets and installed dependency separation | **PASS** · runtime, worker, executor, verification, fetch and yt-dlp-evaluation |
| Hosted CI, amd64 and real provider traffic | **NOT RUN** |

## 15. Image and dependency security findings

**PASS** for OSV-backed `uv audit --locked` on 48 packages and Docker Scout v1.28.0 scans of six rebuilt ARM64 images. Scout found 29 items each for API/Maintenance, Worker, Fetch and the evaluation image, 124 for Executor, and 148 for the test verification image. The evaluation matched the standard Fetch advisory set and added no yt-dlp finding. Relative to the prior evidence, the Executor added one medium Expat match, `CVE-2026-139881`. Debian lists the installed revision as vulnerable. Tracked the system and bundled CPython components without accepting the residual risk. All earlier unresolved dispositions still apply. [Image evidence](evidence/yt-dlp-evaluation-scans-arm64.tar.gz), [Debian advisory](https://security-tracker.debian.org/tracker/CVE-2026-139881), [Dispositions](dispositions.md).

## 16. Documentation and cleanup

Updated the README, architecture, threat model, decision record, disposition register and CI. The Docker harnesses removed their own containers, temporary databases, networks, volumes, IPC state, trust roots and credentials. Retained image and test evidence. [Commands](../../README.md#verify-changes), [Architecture](../architecture.md#synthetic-yt-dlp-extraction), [ADR](../adr/0007-yt-dlp-extraction-evaluation.md).

## 17. Deviations and technical justifications

The first Docker launch attempt recorded **FAIL** before fixture startup because zsh interpreted a tag suffix as a variable modifier. An intermediate rerun reached all scenarios and then emitted a shell read error because the harness file was edited while it was running. The final run used corrected, static commands and the standard dialer image. An intermediate Ruff run recorded **FAIL** for one fixture line length, which was corrected before the final checks. `uv build` warned that the local uv cache lives under the repository. Both output archives were inspected and contained no cache files. Engineering choices were the isolated dependency target, two 4 KiB metadata documents, fixed metadata and media host roles, a test-only extractor and a four-second hard CPU cap. A networked extractor would require a supported request integration. The synthetic result validates the demonstrated contract.

## 18. Remaining blockers and readiness

| Capability | Readiness |
| --- | --- |
| Synthetic-only yt-dlp integration | Ready in the dedicated evaluation image on Linux ARM64, with the trusted local operator. |
| Real provider activation | Blocked pending a named authorized provider, a supported extraction path, and provider-specific request and egress verification. |
| External media acquisition | Blocked pending deployment egress, independent wall-clock teardown, physical quotas and recovery evidence, and security review. |
| Acquired-media processing | Blocked by the execution trust gate and pending separate hostile-media isolation and parser review. |
| Public deployment | Blocked pending identity and resource authorization, target-platform and vulnerability review, and backup and recovery verification. |

## 19. Recommended next engineering task

Specify one authorized provider's minimum metadata and media request contract without contacting it. Compare that contract with the tested offline embedding path and the existing HTTPS subset. Keep activation closed until there is a supported path and an independently bounded teardown design for the target platform.
