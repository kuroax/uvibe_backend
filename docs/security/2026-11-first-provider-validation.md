# Uvibe first provider compatibility and execution validation

> **Superseded.** Historical evidence only. The Vimeo runtime and verification paths were retired under [ADR 0008](../adr/0008-youtube-source-and-owned-import.md).

## 1. Executive summary

Selected Vimeo as the first provider candidate for a single owner-authorized video. Use Vimeo's official video API to obtain an expiring download descriptor and Uvibe's existing HTTPS transport to acquire one progressive MP4. **REJECT FOR THIS PROVIDER** for yt-dlp. The pinned built-in extractor's request flow cannot be wired to the existing transport through a supported exclusive integration. The local Vimeo contract and independently enforced Docker deadline passed on Linux ARM64. All provider traffic in the tests stayed on disposable `.test` services.

## 2. Repository preflight

The checkout started clean on `main`. Reviewed the repository instructions, README, architecture, acquisition and extraction ADRs, multimedia threat model and dispositions. Traced source classification and authorization through the h11 adapter, Fetch IPC, controlled DNS, Trusted Dialer, PostgreSQL and quarantine. Reviewed conversion execution policy, the standard Dockerfile, Compose, CI and exercise fixtures. Reused the existing application and persistence boundaries.

## 3. Provider candidates

| Candidate | Decision |
| --- | --- |
| Vimeo | Selected. A documented token-scoped lookup returns an expiring download link with an explicit CDN redirect. A direct MP4 avoids playback manifests. [Vimeo API download links](https://help.vimeo.com/hc/en-us/articles/12427806914577-About-video-file-download-links-from-the-API). |
| SoundCloud | Excluded. The API terms restrict third-party file saving even for platform-downloadable uploads. Its built-in extractor also uses discovery, resolve and transcoding paths. [API terms](https://developers.soundcloud.com/docs/api/terms-of-use), [Pinned extractor](https://github.com/yt-dlp/yt-dlp/blob/2026.11.23/yt_dlp/extractor/soundcloud.py). |
| YouTube | Excluded. API acquisition requires prior written YouTube approval. The built-in extraction path also depends on player and challenge behavior. [Developer policies](https://developers.google.com/youtube/terms/developer-policies), [Pinned extractor](https://github.com/yt-dlp/yt-dlp/blob/2026.11.23/yt_dlp/extractor/youtube/_video.py). |

## 4. Selected provider and justification

The initial use case is an account owner importing one recorded video that they have the right to download and retain. Vimeo documents access from the owner's account and provides expiring links explicitly intended for download. Require an established Uvibe principal, a confirmed owner account and exact asset, authority for quarantine, and a current scoped grant. Limit the first pilot to a small MP4 within the existing payload cap. [Vimeo download permissions](https://help.vimeo.com/hc/en-us/articles/15059498665745-How-to-change-downloading-permissions-on-my-videos).

## 5. Minimum provider request contract

Accept only a canonical numeric `https://vimeo.com/<id>` selector and construct one authenticated GET to exact `api.vimeo.com` for `/videos/<id>?fields=uri,download`. The public page has no network role. Permit at most one exact download request and one approved absolute CDN redirect, with the original resource identity, method and headers checked at each hop. The bound is three requests, 4 KiB cumulative metadata, 64 KiB cumulative media, zero redirect body bytes, a 10-second cooperative transfer budget and a 14-second independent local runtime deadline. Metadata can use the fixed Vimeo version header and scoped bearer token. Keep the token and authenticated request in trusted composition. Media requests carry only transport-generated headers. The local delivery aliases accept zero query keys. Exact live delivery hosts, signed target schemas and required response framing are still activation conditions. [Full candidate contract](vimeo-acquisition.md#minimum-request-contract).

## 6. Built-in extractor compatibility

**PASS** for the pinned source review. **NOT RUN** for built-in execution. `VimeoIE` handles the initial webpage using referrer and optional browser impersonation, fetches player HTML or config, and can request API, manifest and original-file data. It can issue conditional HEAD and credential-related calls, retry after password verification, and return delegated player results. Synchronous reads and parsing can block the event loop. The documented embedding calls do not install a sole replacement request handler. The pinned request director and its registry are private implementation details and have fallback, synchronous reads and backend-controlled redirects. The existing offline override denies all requests and cannot support the built-in extraction flow. The compatibility decision uses this blocker. The synthetic yt-dlp tests ran the existing test extractor, and Vimeo contract tests ran the dedicated local response parser. [Pinned implementation](https://github.com/yt-dlp/yt-dlp/blob/2026.11.23/yt_dlp/extractor/vimeo.py), [Embedding and networking review](vimeo-acquisition.md#acquisition-mechanism-and-built-in-compatibility).

## 7. Acquisition alternatives

| Alternative | Decision |
| --- | --- |
| A. Built-in yt-dlp | Rejected for Vimeo. The request surface and credential handling exceed the approved contract and exclusive request control has no supported integration. |
| B. Official Vimeo API | Selected for authenticated metadata and an expiring provider-issued download descriptor. |
| C. Direct authorized media | Selected as the transfer leg of B. An explicitly granted dashboard download link could avoid an API request, but its persistent bearer URL complicates expiry and custody. [Dashboard links](https://help.vimeo.com/hc/en-us/articles/12426150952593-How-to-access-my-video-s-direct-links). |

## 8. Selected integration approach

The proof uses the standard Fetch image with a read-only test adapter for the documented response shape. An exact source ID binds a bounded metadata response, an unexpired direct resource and one permitted redirect. A disposable application grant supplies test authorization. The API bearer header, query projection and real signed media URLs were **NOT RUN**. The candidate adapter will need to demonstrate those production request semantics before promotion.

## 9. Transport compatibility

**PASS** for fixed HTTPS GETs over h11, complete DNS address-set validation, numeric peer binding, TLS hostname checks, independently restricted egress and per-hop authority. The fixture checks the exact fixed request headers and counts observed HTTP requests on each host role. The decision requires no transport extensions for this local slice. Relative redirects, HEAD, Range and alternate encodings are outside scope. Whether the actual Vimeo response framing fits the supported subset is **NOT RUN**. Fetch owns TLS and HTTP and can misuse a permitted stream or misstate provenance if compromised. The dialer is an independently enforced numeric TCP boundary. [Acquisition threat model](multimedia-threat-model.md#quarantine-handoff-boundary).

## 10. Independent wall-clock deadline

**PASS** on the local topology. A trusted host process arms a monotonic 14-second deadline before the Docker start request. It issues SIGKILL addressed to both exact IDs at expiry. The four-second hard process CPU limit bounds CPU consumption. Cooperative cancellation and the transfer budget close the coordinator's side and stop acceptance. The host deadline terminates a blocked process even if that process never advances its event loop. Docker termination and engine observation remain distinct. Host loss and engine outage recovery are **NOT RUN**.

## 11. Teardown evidence

| Scenario | Result |
| --- | --- |
| Natural completion | **PASS**. Fetch exited with code 0 first. The host ended the dialer after the hold check and verified both exits. |
| CPU-bound extraction | **PASS**. Fetch exited with code 137 and no OOM before the host issued its deadline signal. |
| Cancelled synchronous stall | **PASS**. Fetch stayed alive after coordinator cancellation. The fixture also sent SIGTERM. The host deadline killed both containers. |
| Revoked synchronous stall | **PASS**. Revocation withheld sealing and the independent timer killed both containers. |
| Silent synchronous extraction | **PASS**. Both containers exited after the host deadline despite absence of extractor progress. |
| Exact runtime identity and generation | **PASS**. The operator checked full IDs, roles, generation, no restart policy, zero restarts, exited state and PID zero. A mismatched generation was refused before start and a stale DB generation could not settle the reservation. |

In the three deadline cases, the host requested SIGKILL at 14.001–14.004 seconds and verified both exits by 14.176 seconds. The ledger received the exit update only after the paired engine check. [Raw evidence](evidence/first-provider-linux-arm64.txt).

## 12. Resource accounting

**PASS** for the existing caps. The candidate adds one capped metadata document and bounded in-memory decoding and parsing before the single media transfer. The metadata stream closes before any media body is read. The TLS, h11, Unix IPC and relay buffers remain within their existing bounds. The cgroup ceiling is 96 MiB with zero swap, one CPU and 16 PIDs for each attempt container. The 64 KiB body limit retains three logical copies at up to 192 KiB per attempt, 1 MiB total, 128 objects and four outstanding attempts. The ledger retains the remote charge during incomplete proof and the exclusive quarantine lock continues to govern local cleanup. Target filesystem quotas and production memory measurements are **NOT RUN**.

## 13. Quarantine integration

**PASS**. The trusted coordinator admitted an authorized principal, reserved capacity, verified exact size and SHA-256, rechecked authority and sealed the 42,601-byte generated MP4 to a private mode-0400 object. The successful yt-dlp regression also sealed its 684-byte generated WAV. Tests rejected stale or cancelled seals and another principal's lookup. Both sealed references carry external-candidate provenance and fail conversion admission. FFmpeg and FFprobe ran on trusted fixtures in the multimedia regression suite.

## 14. Security findings

**PASS** for the locked dependency audit and local Docker Scout execution. The standard Fetch and yt-dlp evaluation images report the same 29 advisory matches. The verification image reports 148 and the Media Executor reports 124. The pinned version is beyond the affected ranges of the reviewed upstream link output, aria2c manifest and curl cookie advisories. The verified package separation leaves yt-dlp only in the evaluation image. Expat `CVE-2026-139881` remains **AFFECTED** in the existing register. The Executor contains Debian `2.9.0-1~deb13u1` and bundled CPython Expat 2.9.0. Debian still lists the Trixie revision as vulnerable. This work accepts no finding. [Upstream yt-dlp advisories](https://github.com/yt-dlp/yt-dlp/security/advisories), [Debian advisory](https://security-tracker.debian.org/tracker/CVE-2026-139881), [Disposition register](dispositions.md), [Scan evidence](evidence/first-provider-scans-arm64.tar.gz).

## 15. Automated and integration verification

| Verification | Result |
| --- | --- |
| uv lock, sync, Ruff lint and format, mypy, Import Linter, package build, shell syntax and diff | **PASS**. 13 import contracts. |
| Default pytest | **PASS**. 192 passed, 107 environment-gated skips. |
| Synthetic contract, authorization, denied secondary metadata, descriptor and redirect validation, request count and cumulative bytes | **PASS**. Nine Vimeo scenarios on Docker Linux ARM64. |
| Default Fetch, out-of-scope DNS/peer/TLS, ordinary network denial and lifecycle | **PASS**. 27 Fetch scenarios and two live control groups. |
| yt-dlp fixtures, prohibited capabilities, credential and storage isolation, CPU and host deadline | **PASS**. 23 scenarios and two live control groups. |
| TCP/TLS transport and PostgreSQL quarantine | **PASS**. 34 transport checks with live controls and 25 quarantine checks. |
| Durable Docker processing, nested PostgreSQL/Linux tests, four trusted profiles and closed production routes | **PASS**. 24 Docker cases and 24 nested checks. |
| Built-in Vimeo execution, provider traffic, credentials, signed requests and target egress | **NOT RUN**. No supported built-in path and no activation approval. |
| Hosted CI, Linux amd64, target storage quotas, host-loss recovery and acquired-media parsing | **NOT RUN**. |

## 16. Documentation and cleanup

Updated the operating commands, architecture, threat model, existing ADRs and CI. Disposable containers, network and volume state, local trust roots, database credentials and fixtures were confined to the test topology. Preserved Docker exit observations and scan reports. [Verification commands](../../README.md#verify-changes), [Architecture](../architecture.md#vimeo-download-candidate).

## 17. Decisions and deviations

Engineering choices were the owner-controlled account scope, a single progressive MP4, the three exact synthetic roles, the existing byte ceilings, the official API plus existing transport recommendation, and a 14-second host deadline. The 14 seconds allow the local 10-second cooperative IPC budget plus launch and settlement observation time. The CI job budget increased from 18 to 22 minutes for the additional serial deadline and provider scenarios. The initial OSV lookup result was **FAIL** under sandbox DNS and passed with approved network access. Initial Docker image tagging and Scout runs also recorded **FAIL** due to zsh suffix interpolation. Corrected the tags and reran them. An intermediate evaluation run reached all scenarios before a concurrent shell file edit caused an EOF error. The final regressions used a stable script. Package archives were inspected after the build cache warning and excluded the local cache.

## 18. Remaining blockers and readiness

| Capability | Readiness |
| --- | --- |
| Provider-specific synthetic integration | Ready for local Docker Linux ARM64 verification. |
| Permanent adapter promotion | Blocked pending approved credential ownership, exact download and CDN targets, real request semantics, and target deployment review. |
| Controlled real-provider acquisition | Blocked pending separate project-owner approval, approved Vimeo asset and account permissions, target egress and DNS verification, and quota and deadline recovery evidence. |
| Acquired-media processing | Blocked by generated-fixture-only admission and pending separately approved parser and execution work. |
| Public deployment | Blocked pending product identity and resource authorization, target platform and storage validation, and security disposition review. |

## 19. Recommended next engineering task

Obtain the project owner's approval for one tiny owned Vimeo MP4 and a scoped Vimeo test account. First use sanitized provider-issued descriptor evidence to pin exact download and CDN hosts, signed path and query rules, and response framing. Then validate a credential-isolated metadata request and one bounded quarantine transfer in an approved environment. Keep the existing execution gate throughout.
