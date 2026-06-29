# Test Design

## Goals

1. Verify core engine correctness (DAG ordering, failure propagation, conditions)
2. Prove extensibility without engine modification
3. Validate API contracts and error shapes
4. Document manual/integration scenarios for follow-up interview

## Unit tests

### Validation (`internal/engine/validation`)

| Case | Expected |
|------|----------|
| Cycle A→B→A | Validation error with cycle path |
| Dangling `dependsOn` | Field-level error naming missing task |
| Unknown task type | Error listing known types |
| Duplicate task IDs | Error on duplicate |
| Handler config invalid | Delegated validation error with task-scoped field |

### Expression engine (`internal/engine/expression`)

| Case | Expected |
|------|----------|
| `${state.env}` resolution | Substituted value |
| `${tasks.x.output.y.z}` nested path | Correct walk |
| Missing reference | Listed in missing paths |
| `when: false` | Condition evaluates false |
| `tasks.health.status == 'succeeded'` | Status-aware condition |

### Task handlers (`internal/tasks`)

| Handler | Cases |
|---------|-------|
| http | 200 success, 500 retryable, 404 permanent, context timeout |
| script | exit 0 success, exit 1 failure, stderr policy, context kill |
| transform | valid pick path, missing path error |
| notify | dry-run delivery, 5xx retryable |

## Integration tests (`internal/engine/engine_test.go`)

| Test | Behavior verified |
|------|-------------------|
| `TestExecutionLinearDAG` | Dependency order, reference resolution in config |
| `TestConditionalSkip` | `skipped_condition` distinct from failure |
| `TestUpstreamFailureSkipsDownstream` | `skipped_upstream` cascade |
| `TestExtensibilityWithoutEngineChanges` | Custom `echo` handler via registry only |

## API tests (`internal/api/server_test.go`)

| Test | Behavior verified |
|------|-------------------|
| `TestCreateAndGetWorkflow` | 201 create, 200 retrieve |
| `TestValidationErrorResponse` | 422 with structured details |

## Extensibility acceptance test

The assignment requires reviewers to add a new task type in a test file. `TestExtensibilityWithoutEngineChanges` demonstrates the pattern:

```go
reg := tasks.NewRegistry()
reg.Register(&echoTask{}) // new handler, no engine edits
eng := engine.New(reg, storage.NewStore())
```

Reviewers should replicate this pattern with their own handler implementation.

## Manual test scenarios

Run after `go run ./cmd/taskforge`:

### 1. Happy-path deploy workflow

Register a 3-task workflow: HTTP healthcheck → transform version → notify dry-run. Verify execution succeeds and notify payload contains resolved values.

### 2. Approval gate

Register a task with `approval.required: true`. Poll until `waiting_approval`. POST approval with token and actor. Verify task proceeds to completion.

### 3. Approval timeout

Set `approval.timeout: "5s"` and `onTimeout: "skip"`. Do not approve. Verify task becomes `skipped_condition` and downstream continues if applicable.

### 4. Cancel mid-execution

Start a workflow with a long script (`sleep 30`). Cancel within 2s. Verify running task moves to `cancelled` and pending tasks never start.

### 5. Retry on transient failure

Point HTTP task at a mock returning 503 with `retry.maxAttempts: 3`. Verify attempts increment and eventual success or failure.

## Test gaps (known)

- Cancellation of OS-level zombie processes not stress-tested
- Persistent storage / crash recovery not covered (in-memory only)

## Running tests

```bash
go test ./... -count=1 -race
```

Race detector validates concurrent scheduling, storage snapshots, and registry access.

## Automated coverage summary

| Area | Tests |
|------|-------|
| Validation | cycles, dangling deps, unknown types, duplicate IDs, self-deps, handler config |
| Engine edge cases | diamond DAG, timeouts, HTTP retry/4xx, unresolved refs, transform, approval approve/deny/token/timeout, cancel, notify dry-run, initial state |
| Task handlers | stderr policy, transform missing path, HTTP/notify validation |
| API E2E | deploy pipeline (http→transform→notify), approval flow, cancel, failure propagation, conditional branch, 404/409 errors |
| Extensibility | custom handler without engine changes |
