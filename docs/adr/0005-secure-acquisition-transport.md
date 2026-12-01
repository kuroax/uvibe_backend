# ADR 0005 · Bind HTTPS to a single authorized destination

## Context

Media Sources recognizes a restricted HTTPS URL and exact provider identity. Candidate classification conveys no permission to acquire content. The transport needs to preserve the DNS hostname as the TLS and HTTP identity while dialing only a validated address.

## Decision

The adapter uses a CPython asyncio TCP socket with a numeric address and verifies its connected peer before handing the socket to asyncio TLS. `SSLContext(PROTOCOL_TLS_CLIENT)` verifies the certificate chain and original DNS hostname, with common-name fallback disabled and TLS 1.2 as the minimum. The DNS name also determines SNI and the HTTP `Host` field. The fixed HTTPS port is 443. The default roots come from the platform trust store. Explicit trust roots are supported for disposable verification composition. [Python sockets](https://docs.python.org/3.14/library/socket.html), [asyncio streams](https://docs.python.org/3.14/library/asyncio-stream.html), [Python TLS](https://docs.python.org/3.14/library/ssl.html), [RFC 9525](https://www.rfc-editor.org/rfc/rfc9525.html).

h11 owns HTTP/1.1 serialization, parsing and fixed-length framing on that socket. Use one connection per hop, fixed GET headers, explicit absolute HTTPS redirects, and identity response bytes with a declared length followed by EOF. The transport has neither a proxy/environment client nor a session or connection pool. This subset avoids transfer codings, trailers, close-delimited responses, decompression, and whole-body buffering. [h11 API](https://h11.readthedocs.io/en/stable/api.html), [RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html), [RFC 9112](https://www.rfc-editor.org/rfc/rfc9112.html).

## Alternatives and consequences

- `http.client` supports low-level HTTP but normally establishes its own connection. A preconnected socket could be adapted, with additional blocking I/O, cancellation and parser-limit work. [Python HTTP client](https://docs.python.org/3.14/library/http.client.html).
- Hostname-based stream connections, HTTP clients and generic connection pools would require a custom connection backend and verification at the actual socket boundary. A numeric URL would change the service identity. h11 requires no connection backend and is already in the application lock. Version 0.16.0 has a platform-independent wheel and includes the upstream chunk delimiter correction. [PyPI](https://pypi.org/project/h11/0.16.0/), [Upstream advisory](https://github.com/python-hyper/h11/security/advisories/GHSA-vqfr-h8mv-ghfj).
- System `getaddrinfo` may use host search and resolver configuration and does not expose answer completeness, expiry or cancellable wire exchange. The application defines an asynchronous A/AAAA resolution contract and exercises it with synthetic answers. A production controlled resolver and deployment-specific egress are separate prerequisites. [OWASP SSRF guidance](https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html), [Docker networking](https://docs.docker.com/engine/network/).

The initial HTTP subset intentionally limits compatible origins. Future capabilities require a concrete provider need and equivalent connection, framing and resource checks. [Acquisition threat model](../security/multimedia-threat-model.md#media-source-and-acquisition-policy).

The Vimeo candidate uses a separate authenticated JSON GET entry point. It binds the bearer and fixed API media type header to a constructed origin and resource before resolution and verifies the binding when serializing the request. Only HTTP 200 can proceed on that path. The regular download entry point has fixed credential-free headers. The candidate media path checks a distinct caller-independent policy on one absolute 302 redirect. Both paths retain the existing fixed-length identity response policy. [Vimeo candidate contract](../security/vimeo-acquisition.md).
