# TaskForge Architecture

## Overview

TaskForge is a workflow orchestration engine that executes directed acyclic graphs (DAGs) of tasks. The engine is task-type agnostic: it validates workflows, schedules tasks by dependency, manages shared execution state, and delegates execution to pluggable **task handlers** via a registry.

```
┌─────────────┐     HTTP/JSON      ┌──────────────┐
│   Client    │ ◄────────────────► │  API Layer   │
└─────────────┘                    └──────┬───────┘
                                          │
                                   ┌──────▼───────┐
                                   │    Engine    │
                                   │  (scheduler) │
                                   └──────┬───────┘
                          ┌───────────────┼───────────────┐
                          ▼               ▼               ▼
                    ┌──────────┐   ┌──────────┐   ┌──────────┐
                    │  http    │   │  script  │   │  custom  │
                    │ handler  │   │ handler  │   │ handler  │
                    └──────────┘   └──────────┘   └──────────┘
```

## Extensibility seam

The extensibility boundary is `tasks.Handler`:

```go
type Handler interface {
    Type() string
    Validate(config map[string]any) []model.ValidationError
    Execute(ctx context.Context, input Input) (Output, error)
}
```

Handlers register on a `tasks.Registry`. The engine imports only the registry interface — never concrete handlers. `cmd/taskforge/main.go` wires built-in handlers via `tasks.DefaultRegistry()`, but reviewers can register a new handler in a test file without touching engine source:

```go
reg := tasks.NewRegistry()
reg.Register(&MyHandler{})
eng := engine.New(reg, storage.NewStore())
```

## Workflow definition format

Workflows are JSON documents:

```json
{
  "id": "deploy-service",
  "name": "Deploy Service",
  "description": "Optional description",
  "tasks": [
    {
      "id": "fetch-config",
      "type": "http",
      "dependsOn": [],
      "config": { "url": "https://example.com/config", "method": "GET" },
      "when": "true",
      "timeout": "30s",
      "retry": { "maxAttempts": 3, "backoff": "2s" },
      "approval": { "required": true, "timeout": "1h", "onTimeout": "fail" }
    }
  ]
}
```

| Field | Purpose |
|-------|---------|
| `id` | Unique task identifier within the workflow |
| `type` | Handler type (must be registered) |
| `dependsOn` | Task IDs that must complete before this task runs |
| `config` | Opaque handler configuration (validated by handler) |
| `when` | Boolean expression; false → `skipped_condition` |
| `timeout` | Per-task deadline (`30s`, `5m`, `1h`) |
| `retry` | Retry policy with `maxAttempts` and optional `backoff` |
| `approval` | Human gate before execution proceeds |

### Validation

Before storage, the engine validates:

- Required workflow fields (`id`, `name`, tasks)
- Unique task IDs
- No cycles in the dependency graph
- No dangling `dependsOn` references
- Each task type is registered and passes handler-specific config validation

Validation errors return structured `{ field, message }` entries.

## Reference syntax

Task configs support `${path}` interpolation resolved at execution time:

| Path | Example |
|------|---------|
| `${state.key}` | `${state.environment}` |
| `${tasks.<id>.output.<field>}` | `${tasks.fetch.output.json.version}` |

**Unresolved references** cause the task to fail permanently with an actionable error listing missing paths. References are left literal in the resolved string when missing (and reported).

## Shared state

Each execution maintains:

- `state`: top-level key/value map populated from initial input and successful task outputs (`tasks.<id>.<field>`)
- `tasks.<id>.output`: per-task handler output

Downstream tasks receive resolved configs and full `TaskOutputs` via `tasks.Input`.

## Task status model

| Status | Meaning |
|--------|---------|
| `pending` | Not yet eligible or not started |
| `running` | Currently executing |
| `succeeded` | Completed successfully |
| `failed` | Failed after retries exhausted |
| `skipped_condition` | `when` evaluated false, or approval timed out with `onTimeout: skip` |
| `skipped_upstream` | Not run because an upstream task failed |
| `waiting_approval` | Blocked on human approval |
| `cancelled` | Stopped by cancellation |

Execution statuses: `pending`, `running`, `succeeded`, `failed`, `cancelled`.

## Execution model

1. Build in-degree map from `dependsOn` edges.
2. Seed ready queue with zero-dependency tasks.
3. Worker pool (max 8 concurrent) picks ready tasks.
4. For each task: check upstream failure → evaluate `when` → wait for approval if configured → execute with timeout/retry.
5. On completion, decrement in-degree of dependents and enqueue newly ready tasks.
6. Finalize execution status from terminal task states.

### Retries

Handlers return `tasks.Retryable(err)` for transient failures. The engine retries up to `maxAttempts` with configurable backoff. Non-retryable errors fail immediately.

### Timeouts

Enforced via `context.WithTimeout` derived from the execution/cancellation context. Script tasks use `exec.CommandContext`; HTTP tasks use `http.NewRequestWithContext`. When the deadline fires, the context is cancelled — this is reliable, not best-effort polling.

### Cancellation

`POST /v1/executions/{id}/cancel` cancels the execution context. Pending tasks never start. Running tasks receive context cancellation (clean stop). A configurable grace period (`gracePeriod`, default 5s) allows handlers to observe cancellation before the execution is marked cancelled.

### Approvals

Tasks with `approval.required: true` enter `waiting_approval` and expose an `approvalToken` in task output. Approvers call the approval endpoint with:

- `token` — must match the task output token (intent binding)
- `approved` — boolean decision
- `actor` — identity of approver (required)
- `comment` — optional

If `approval.timeout` elapses without approval, behavior follows `onTimeout`: `fail` (default) or `skip`.

## Built-in task types

| Type | Purpose |
|------|---------|
| `http` | HTTP request; exposes status, headers, body, parsed JSON |
| `script` | Shell command via `exec.CommandContext`; exposes stdout, stderr, exitCode |
| `transform` | Pick a dot-path from upstream task output and reshape for downstream use |
| `notify` | POST webhook notification (Slack/PagerDuty-style); supports `dry-run://local` |

## HTTP API

Base path: `/v1`

### `POST /v1/workflows`

Register a workflow definition.

- **201** — workflow created
- **422** — validation errors (`{ error, details: [{ field, message }] }`)
- **409** — workflow ID already exists

### `GET /v1/workflows/{id}`

Retrieve a stored workflow.

- **200** — workflow JSON
- **404** — not found

### `POST /v1/executions`

Start an execution.

```json
{ "workflowId": "deploy-service", "state": { "environment": "staging" } }
```

- **202** — execution accepted (returns full execution snapshot)
- **404** — workflow not found

### `GET /v1/executions/{id}`

Poll execution state including per-task status and outputs.

### `POST /v1/executions/{id}/cancel`

Cancel a running execution.

```json
{ "gracePeriod": "5s" }
```

### `POST /v1/executions/{id}/tasks/{taskId}/approval`

Resolve a pending approval.

```json
{
  "token": "<from task output>",
  "approved": true,
  "actor": "alice@example.com",
  "comment": "LGTM"
}
```

## Storage

In-memory store (`internal/storage`) for simplicity. Production would use a durable store with optimistic locking for execution updates.

## Package layout

```
cmd/taskforge/          Entry point
internal/api/           HTTP handlers
internal/engine/        Orchestration, validation, expressions
internal/model/         Domain types
internal/storage/       Persistence
internal/tasks/         Handler interface, registry, built-in handlers
```
