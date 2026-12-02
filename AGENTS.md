# Uvibe backend engineering instructions

## Scope and architecture

- Work within this backend repository. Keep frontend code, configuration, dependencies, and deployment in the frontend project.
- Preserve the feature-first modular monolith, pragmatic Clean Architecture, and durable job processing direction. Treat API and worker entry points as composition roots of one application. Obtain approval before changing the architecture or adopting a deferred technology.
- Organize code by a feature's actual responsibilities. Add layers, interfaces, and shared infrastructure when a concrete use case justifies them. Place reusable code with the feature or integration concern that owns it.
- Keep domain code independent of HTTP, databases, task queues, and multimedia tools. Let application use cases coordinate work and own external dependency contracts. Wire adapters at bootstrap. Delegate HTTP business operations to use cases.
- Keep feature internals and persistence private. Cross-feature imports use explicit public contracts. Keep the dependency graph acyclic and extend Import Linter coverage as real boundaries appear.

## Implementation and security

- Use explicit, idiomatic typed Python. Keep state consistent across retries, concurrency, and partial failures when the use case involves them.
- Use typed environment configuration with secure defaults. Fail early for invalid required configuration. Keep credentials, private inputs, and sensitive request data out of committed files, images, errors, and logs.
- Apply least privilege to CI, container runtimes, and network exposure. Design security controls with the capability that needs them, including outbound fetching, subprocess execution, resource limits, identity, resource access, and data retention.
- Use standard CPython 3.14 and uv. Record dependency declarations in `pyproject.toml` and resolve them in `uv.lock`. Keep development tooling in the development group. Check stable package metadata, platform wheel availability, and security advisories before introducing or upgrading dependencies.

## Verification and documentation

- Test observable behavior and relevant failure scenarios. Keep unit and in-process API tests deterministic. Use an appropriate integration test when the behavior depends on a real adapter.
- Before handing off a change, run the applicable lockfile, sync, Ruff, mypy, Import Linter, pytest, and package build checks. Verify affected container behavior with Docker when available. Report failures and checks that could not run.
- Keep `README.md` aligned with operating commands and `docs/architecture.md` aligned with implemented boundaries and deferred decisions. Avoid task history and execution identifiers in permanent architecture and operating instructions.
- Avoid documentation and evidence over-engineering. Report routine explanations, findings, and verification outcomes in the conversation. By default, do not create Markdown files or other persistent documents for these purposes. Prefer existing verification and retention mechanisms. Within the authorized scope, create or retain persistent evidence only when required or justified by a demonstrated engineering, security, operational, maintenance, or reproducibility need. Avoid redundant reports, transcripts, archives, and copies.
- Keep verification proportional to risk and complete all applicable checks and required evidence capture. Follow established security and operational retention requirements. Preserve material observations and supporting raw evidence before they can be lost. Keep them accessible to authorized readers, with the integrity, context, and provenance needed to trace the reviewed artifacts, executions, and decisions.
- Prefer self-documenting code, automated tests, executable contracts, and existing canonical documentation. Update canonical documents within the authorized scope when information must persist. Do not duplicate information already maintained accurately in source code, tests, configuration, or canonical documents.
- Create a persistent document, including an ADR, only for a demonstrable architectural, security, operational, or maintenance need. Justify the need and obtain explicit owner approval before creating the document. Write for actual engineering and operating needs.
- Review existing documentation and retained evidence before removal and obtain explicit owner authorization for deletion. Preserve essential documentation, historical evidence, security records, and operational instructions. Rely on Git history only after verifying that authorized readers can recover the exact contents and material context from a pinned reference. Preserve engineering, operational, and security guarantees when reducing documentation or retained evidence.
