# 0006 Isolate synthetic acquisition in a single-use Fetch Runtime

**Status** Accepted for the local synthetic composition.

## Decision

Keep the acquisition lifecycle in the modular monolith. A trusted coordinator admits and owns the sole attempt, passes scoped intent over a filesystem Unix socket, validates and hashes received bytes, and retains sole authority over quarantine and PostgreSQL. Keep the network-denied Media Executor and generated-fixture execution gate.

Fetch is PID 1 in a fresh non-restarting Docker container with network mode `none`. It reuses the numeric-binding policy, h11 client and Python TLS client. A distinct dialer checks the Fetch peer identity and connects only to a fixed numeric DNS or TLS address and port. The dialer confirms the connected peer and retains the TCP descriptor while relaying bounded stream bytes. Fetch ends TLS itself with the original hostname and test CA. Controlled DNS uses a pinned authoritative CoreDNS fixture and dnspython wire parsing. The resolver accepts direct A and AAAA answers and authoritative NODATA, with no alias chasing, fallback or recursion.

The trusted launcher commits capacity admission before creating Fetch and its dialer. The host-side verifier binds the ledger generation to the two full Docker IDs, role labels and explicit no-restart policy before either container starts. A host process starts a monotonic 14-second timer before issuing Docker start. At expiry it asks the engine to send SIGKILL to both exact IDs. After normal Fetch exit it can end the remaining dialer earlier. It verifies both engine records still match the original generation and identities, show `exited` with PID zero, and have zero restarts. The trusted launcher records the generation's exit only after both checks pass, then removes the stopped containers and their disposable IPC volumes. A lost observation retains capacity. Host supervisor and engine availability are prerequisites for the local deadline. Daemon failure and host loss require separate recovery evidence before an external deployment. Fresh containers eliminate process and writable filesystem reuse across acquisitions. A compromised Fetch peer can use the permitted endpoint streams outside normal request policy and can misrepresent in-scope provenance or content.

## Alternatives considered

- A bridge with an internal gateway mode constrains routes. Peers within that bridge remain reachable. The Fetch Runtime therefore gets no bridge attachment.
- Passing a connected TCP descriptor would give the receiving process authority over that socket in the dialer namespace. The relay retains the descriptor and limits bytes, time and concurrency.
- A generic CONNECT proxy or OS resolver could introduce hostname re-resolution or broader endpoints. The dialer uses a fixed numeric endpoint allowlist and a single message.
- A long-lived Fetch process could keep mutable state and descriptors across acquisitions. A socket receipt or disconnect provides no independent evidence of process exit.
- Per-container packet rules would require a separate privileged setup capability and platform-specific policy administration. The local boundary uses Docker network isolation and an unprivileged dialer.

## Verification and deployment

Run `sh docker/verify-fetch.sh` with the standard Fetch and verification images on Docker Linux. The harness uses an isolated-gateway bridge, disposable synthetic DNS and TLS, PostgreSQL and real private quarantine operations. The private-network exception and disposable test trust belong only to this composition. Real provider integration requires explicit provider-scoped egress and resolver review, repeatable teardown and capacity evidence on the target platform, a dependency and vulnerability review, and separate authorization. Actual external acquisition and acquired-media execution remain disabled.

In historical Linux ARM64 synthetic runs, the host requested termination at 14.001–14.004 seconds for cancelled, revoked and silent extractor stalls and verified both exits by 14.176 seconds. In the CPU-bound case, Fetch exited without OOM before the wall deadline, and the host verified both exits at 6.484 seconds. The ledger retained capacity until both exits were verified. The current harness exercises the same settlement rule. [Raw paired-exit observations](https://github.com/kuroax/uvibe_backend/blob/275a24a69028119f282c155339aab6da3a575128/docs/security/evidence/first-provider-linux-arm64.txt#L132-L147).

[Docker none networking](https://docs.docker.com/engine/network/drivers/none/) · [Docker gateway modes](https://docs.docker.com/engine/network/port-publishing/#gateway-modes) · [Linux PID namespaces](https://man7.org/linux/man-pages/man7/pid_namespaces.7.html) · [Unix peer credentials](https://man7.org/linux/man-pages/man7/unix.7.html) · [Docker resource limits](https://docs.docker.com/engine/containers/resource_constraints/) · [Python TLS](https://docs.python.org/3.14/library/ssl.html) · [RFC 2308](https://www.rfc-editor.org/rfc/rfc2308) · [OWASP SSRF guidance](https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html)
