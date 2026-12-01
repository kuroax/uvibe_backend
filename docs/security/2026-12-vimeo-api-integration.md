# Uvibe Vimeo official API integration

> **Superseded.** Historical evidence only. The Vimeo runtime and verification paths were retired under [ADR 0008](../adr/0008-youtube-source-and-owned-import.md).

## 1. Executive summary

Implemented a permanent Vimeo candidate adapter for one owner-authorized MP4. Local Docker Linux ARM64 verified the authenticated lookup, scoped signed handoff, protected seal and independent teardown with disposable services. The implementation uses the official download descriptor and existing h11 transport. **REJECT yt-dlp FOR THIS PROVIDER** remains the decision. The pinned evaluation image retains its separate purpose.

## 2. Repository preflight

Preserved the existing provider evaluation, watchdog, fixture, evidence and documentation changes in the working tree. Reviewed the repository instructions, operating commands, architecture, acquisition and execution ADRs, multimedia threat model, security register, Vimeo contract, transport, resolver and dialer, ownership ledger, protected storage, watchdog and container regressions. The existing durable coordinator, database schema, private quarantine and multimedia execution boundaries supply the integration.

## 3. Official API contract

Vimeo Standard or higher is the documented entitlement for `video_files`. The owner needs an authenticated API app token with `public`, `private` and `video_files`. The adapter performs one exact `GET /videos/<id>?fields=uri,user.uri,uses_drm,download` against the API origin and requests Vimeo's version 3.4 video representation. The documented video owner and resource URI provide identity. The download entry supplies an expiring URL, media type, approximate size and optional rendition characteristics. Vimeo documents a 24-hour download link and an HTTP 302 to its CDN. The adapter rejects all metadata redirects and maps 401, 403, 404 and 429 to fixed codes with zero retries. Vimeo's per-user rate limits depend on the membership and may include endpoint limits. [API reference](https://developer.vimeo.com/api/reference/videos), [Authentication](https://developer.vimeo.com/api/authentication), [Video schema](https://developer.vimeo.com/api/reference/response/video/3.4), [Video File schema](https://developer.vimeo.com/api/reference/response/video-file), [Download guidance](https://help.vimeo.com/hc/en-us/articles/12427806914577-About-video-file-download-links-from-the-API), [Rate limits](https://developer.vimeo.com/guidelines/rate-limiting).

## 4. Selected adapter architecture

`VimeoMetadata` owns bearer authentication, the fixed request and response parsing. `VimeoTransfer` binds the permanent adapter to the existing coordinator and isolated Fetch client. Media Sources owns the typed authority, descriptor and media routing policy. The application composes these in a one-shot trusted coordinator for verification. Import Linter enforces that standard runtime entry points and Fetch cannot import the credential adapter. A separate service and new dependencies are unnecessary for this scope.

## 5. Credential isolation

**PASS**. Only the metadata path reads the protected token file in the one-shot coordinator. The process owns a private read-only secret mount. The reader checks ownership, exact permissions, link type, size and bearer syntax. Metadata is protected by authenticated TLS across the numeric dialer. The synthetic API verifier holds the same disposable dummy token solely to validate the request. The Fetch and dialer processes have no secret mount. Real tokens, token rotation and target secret manager integration are **NOT RUN**.

## 6. Principal and asset authorization

**PASS**. A trusted in-memory authority binds the complete durable one-attempt acquisition grant to the approved owner and exact media routes. The coordinator verifies the Uvibe principal, canonical source, expiry and durable attempt before network work. The metadata adapter compares the whole grant and verifies the matching video and owner URI plus the DRM flag. Wrong principal, mismatched grant, missing secret and arbitrary endpoint tests establish the closed path. PostgreSQL continues to fence current authorization and ownership at seal.

## 7. Typed download descriptor

**PASS**. The adapter accepts one supported `video/mp4` entry with a current timezone-aware expiry, bounded declared size, approved URL, and valid optional quality and dimensions. Ambiguous, expired, adaptive, DRM and mismatched responses fail. The selection treats metadata characteristics as hints. It verified a 42,601-byte body with an intentionally different size hint. The raw response stays transient.

## 8. Signed URL and CDN policy

**PASS** for the local policy and wire checks. The initial signed URL comes from the authorized API response. Independently supplied routes authorize exact origin roles, raw paths, and bounded literal, unique query keys and value syntax. Fetch preserves raw target bytes, including query order, escape case and plus signs. It permits one absolute 302 to the independently approved CDN role. Tests deny changed paths and queries, unrelated destinations and a second redirect. Only the sanitized origin and numeric source identity return over IPC. Real CDN routes and signed URL grammar are **NOT RUN**.

## 9. Transport compatibility

**PASS** for the fixed-length HTTP/1.1 subset. Authenticated metadata has a separate bound GET path. It uses the same h11, controlled DNS, full address checks, numeric connection, peer checks and TLS verification as media. Metadata and media have distinct relay roles. The metadata bearer never enters a redirect or any media request. The adapter rejects a chunked metadata body. Actual Vimeo framing and the target resolver's handling of its aliases are **NOT RUN**.

## 10. Quarantine integration

**PASS**. Durable admission precedes the lookup and reserves three media copies under the existing 64 KiB envelope. Metadata adds one bounded 4 KiB in-memory response plus transient parsing and TLS buffers. The shared 10-second monotonic budget narrows to descriptor and grant expiry before Fetch. The coordinator independently measured size and SHA-256, installed mode-0400 bytes in private quarantine and committed a fenced reference with external-candidate provenance. Obsolete and cancelled seals were rejected and generated-fixture-only execution remained enforced. [Quarantine architecture](../architecture.md#scoped-acquisition-and-private-quarantine).

## 11. Synthetic verification

| Requirement | Result |
| --- | --- |
| Exact authenticated lookup and header set, missing secret, wrong grant and arbitrary endpoint | **PASS**. The API fixture checked one request and exact bearer bytes. |
| Credential mount isolation, separate numeric egress and no authorization on media | **PASS**. Real network-namespace and Unix relay checks accompanied exact TLS request assertions. |
| Metadata redirect, rate limit, wrong owner/video, DRM, ambiguity, streaming form and expiry | **PASS**. All stopped without a media request. |
| Signed request spelling, metadata path/query mutation, independent redirect target/path/query and hop count | **PASS**. The fixtures matched raw media HTTP request targets and recorded exact per-role counts. |
| Metadata/media bounds, cancellation, revocation and absent log canaries | **PASS**. Oversized or unsupported bodies and loss of authority withheld sealing. |
| Seal bytes and digest, stale acceptance, no acquired-media execution and closed default registry | **PASS**. The successful file matched the generated MP4 and standard production routes stayed closed. |

The official adapter suite completed 23 scenarios with actual Docker Linux ARM64, controlled DNS, TLS, PostgreSQL and filesystem operations. [Execution evidence](evidence/vimeo-api-linux-arm64.txt).

## 12. Independent teardown

**PASS**. The Vimeo watchdog scenario stopped Fetch while it awaited the final response, then cancelled the durable acquisition. Both reservations remained charged. The independent host timer issued SIGKILL at 14.001 seconds and observed both exact IDs exited with PID zero by 14.156 seconds. Natural exits, the separate yt-dlp CPU limit and blocked-parser cases were rechecked using the same operator verifier. Target host loss and engine outage recovery are **NOT RUN**.

## 13. Security findings

**PASS** for `uv audit --locked` and local image scanning. Scout reported 29 advisory matches each for Fetch, the yt-dlp evaluation image, API and Worker, 148 for verification, and 124 for Media Executor. The candidate adds no dependency. Keep all existing security dispositions, including Media Executor Expat `CVE-2026-139881` at **AFFECTED**. The implementation uses bounded JSON and acquired bytes stay outside FFmpeg and FFprobe. The coordinator remains trusted for credentials, and Fetch may misrepresent provenance or misuse an authorized endpoint if compromised. Residual risk acceptance belongs to the owner. [Disposition register](dispositions.md), [Image scan evidence](evidence/vimeo-api-scans-arm64.tar.gz).

## 14. Regression results

| Check | Result |
| --- | --- |
| Lock, sync, Ruff lint and format, mypy, package build, shell syntax and diff | **PASS** |
| Import Linter and default pytest | **PASS**. 14 contracts, 200 passing tests and 107 environment-gated skips. |
| Vimeo official and credential-free fixtures, standard Fetch and yt-dlp evaluation | **PASS**. 23, 9, 27 and 23 scenarios respectively. |
| TCP/TLS and PostgreSQL quarantine | **PASS**. 34 transport checks with live controls and 25 quarantine cases. |
| Durable PostgreSQL/Docker and trusted multimedia | **PASS**. 24 Docker cases, 24 nested checks and all four trusted multimedia profiles. |
| Hosted CI, Linux amd64 and any live Vimeo calls | **NOT RUN** |

## 15. Documentation and cleanup

Updated the operating commands, architecture, transport and isolation ADRs, security contract and threat model. Added ARM64 verification evidence and CI coverage for the candidate. Disposable test networks, containers, volumes, dummy credentials and trust roots are cleaned by the harness. [Candidate contract](vimeo-acquisition.md), [Operating commands](../../README.md#verify-changes).

## 16. Decisions and deviations

Chose the existing trusted one-shot coordinator as the credential isolation boundary and a separate private request version for signed media. The coordinator receives the grant's owner and approved routes in trusted memory. The database retains its existing schema and synthetic registration restriction. Chose exact raw paths and required query key sets, a 4 KiB metadata limit and one absolute 302. CI's job budget grows from 22 to 25 minutes for the serial integration cases. The first Docker attempts **FAIL**ed because the dummy secret's tmpfs lost its last mount before the API fixture could read it. The synthetic API now holds that tmpfs for the suite and the completed rerun passed.

## 17. First real-provider pilot procedure

The procedure requires the owner and exact asset, documented token scopes, a private provisioned mount, sanitized descriptor and redirect evidence, verified target DNS and egress, physical quotas, watchdog recovery and bounded quarantine. Use one metadata request, up to two media requests and a separately determined media cap from the measured rendition under the current ceiling. It defines failure settlement, cleanup and token revocation. [Pilot operator procedure](vimeo-pilot.md).

## 18. Remaining activation blockers

| Capability | Readiness |
| --- | --- |
| Permanent candidate adapter implementation | **Ready** for the closed synthetic composition |
| Credential-isolated metadata lookup | **Ready** with dummy credentials and the local exact-origin fixture |
| Controlled real-provider pilot | **Blocked**. No approved asset, scoped account or exact signed-route evidence supplied. Live ledger/Fetch composition, target resolver, egress, quota and recovery controls still need approval and evidence. |
| Acquired-media processing | **Blocked** by generated-fixture-only execution policy |
| Public deployment | **Blocked** pending identity and resource authorization, platform and storage validation, and open security dispositions |

**Owner approval requested** for a subsequent pilot on one identified owner-controlled video and approved environment. If live evidence collection is needed, authorize that bounded step separately before any authenticated request.
