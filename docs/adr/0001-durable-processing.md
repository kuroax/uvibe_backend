# ADR 0001 · PostgreSQL durable processing

**Accepted for trusted local workloads.** Adopt Procrastinate 3.12.0 on PostgreSQL for dispatch and consumption. Use an external Psycopg connection to enqueue transactionally with business state. Keep queue and business schemas versioned separately and owned by the migration role.

Each authorized attempt gets a distinct dispatch, a monotonic generation, and a token assigned during the business claim. Uvibe owns retry, cancellation and recovery. Replacing a dispatch and revoking the previous owner commit together. Separate maintenance reconciles obsolete queue rows and cleans eligible artifacts, preserving resources without credible execution-exit evidence.

A dedicated Docker PID namespace and init contain worker termination. The unprivileged trusted child inherits a single stage output descriptor. The publisher validates and synchronizes a protected copy, installs it without replacement under the current ownership fence, and commits the visible result with job success.

Keep the workload explicitly gated to the local loopback interface. Before enabling broader workloads, verify parser and executable isolation, aggregate storage enforcement and retention, network and credential isolation, resource budgets, resource authorization, and unresolved image findings. [Architecture](../architecture.md).
