# Decision Log

## Time spent

Estimated **14 hours** — within the assignment's 12–18 hour guidance. Breakdown: engine/core (~6h), task handlers (~3h), API (~2h), tests (~2h), documentation (~1h).

## Tech stack: Go

Chosen for first-class concurrency (goroutines/channels fit DAG scheduling), simple deployment, and strong standard library (`net/http`, `context`, `os/exec`). Rust would offer stronger guarantees at higher implementation cost; Kotlin/JVM adds runtime overhead for a self-contained orchestrator.

## Workflow format: JSON with explicit task array

Alternatives considered: YAML (better for humans, harder to validate strictly), custom DSL (powerful but high learning curve). JSON keeps the API uniform (HTTP/JSON in, same shape stored), parses with stdlib, and makes validation errors easy to map to JSON Pointer-like field paths.

## In-memory storage

A production system would use PostgreSQL or etcd for durability and horizontal scaling. In-memory storage keeps the assignment focused on orchestration logic. Execution updates use mutex-protected maps; a real deployment would need transactional updates and idempotent API operations.

## Reference syntax: `${state.key}` and `${tasks.id.output.field}`

Inspired by shell variable expansion — familiar to DevOps users. Alternatives: JSONPath everywhere (verbose), Go templates ( Turing-complete, harder to sandbox). Unresolved references fail the task with an explicit list of missing paths rather than silently substituting empty strings — avoids deploying to `${tasks.missing.output.url}`.

## Condition language: minimal boolean expressions

Full CEL or Rego would be more expressive but adds dependency weight. The engine supports `==`, `!=`, `and`, `or`, `not`, literals, `${}` references, and `tasks.<id>.status` checks. Sufficient for common gating ("only deploy if healthcheck succeeded").

## Retry model: opt-in via handler classification

**Retryable:** network errors, HTTP 5xx (configurable), notify webhook 5xx — marked with `tasks.Retryable(err)`.

**Permanent:** validation errors, HTTP 4xx, script non-zero exit, unresolved references, approval denied.

Downstream tasks receive `skipped_upstream` when any dependency ends in `failed` or `cancelled`. They are not conflated with `skipped_condition`.

## Timeout enforcement: context deadlines

Per-task timeouts wrap handler execution in `context.WithTimeout`. This propagates to HTTP requests and subprocesses via `CommandContext`. Chosen over wall-clock polling because Go's context cancellation is deterministic and integrates with cancellation.

## Cancellation grace period

"Given a chance" means: (1) cancel parent context immediately so handlers can trap `ctx.Done()`, (2) wait `gracePeriod` (default 5s) before marking execution cancelled. Running script/HTTP tasks should exit on context cancellation. Force-kill of OS processes beyond context is left to the OS when the context deadline passes.

## Approval model: single-use token + actor identity

Each approval gate generates a UUID `approvalToken` exposed in task output. The approver must submit matching `token` (proves intent to act on this specific gate), `actor` (identity), and `approved` boolean. This is deliberately simple — no RBAC — but makes identity and intent explicit. Timeout defaults to 1 hour; `onTimeout: fail|skip` is configurable.

## Additional task types: transform + notify

Avoided sleep/no-op. Chose:

- **transform** — reshapes upstream JSON outputs; common between CI fetch steps and deploy steps.
- **notify** — webhook notifications for runbook/incident workflows; supports dry-run URL for tests.

## Concurrency limit: 8

Hard-coded worker semaphore prevents resource exhaustion on wide DAGs. Configurable limit would be a production follow-up via engine options.

## HTTP task: non-2xx handling

Default `expectStatus: 200`. 5xx responses are retryable by default; 4xx are permanent unless `expectStatus` is set otherwise. Response body (up to 1MB) and parsed JSON are always exposed in output even on failure — aids debugging.

## Script task: stderr policy

Exit code 0 with stderr content succeeds by default (`failOnStderr: false`). DevOps scripts often log warnings to stderr. Opt-in strictness for teams that want it.

## API version prefix: `/v1`

Leaves room for breaking evolution without disrupting existing clients.

## Concurrency safety

Execution snapshots use deep clones on read/write in storage to avoid races when parallel tasks update state. In-degree scheduling uses a mutex; initial ready tasks are collected before any goroutines launch.

## What I would add with more time

- Persistent storage (PostgreSQL) with execution event log
- Dead-letter queue for permanently failed tasks
- Metrics (Prometheus) and structured logging
- Workflow versioning and immutable execution snapshots
- OpenTelemetry tracing across task boundaries
- Dynamic concurrency limits and priority queues
