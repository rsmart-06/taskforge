package engine_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rsmart-06/taskforge/internal/engine"
	"github.com/rsmart-06/taskforge/internal/model"
	"github.com/rsmart-06/taskforge/internal/storage"
	"github.com/rsmart-06/taskforge/internal/tasks"
)

// ==============================================================================
// 1. Workflow Definition Tests
// ==============================================================================

// TC1. Valid Workflow Creation
// Description: Submit a well-formed workflow with valid tasks and dependencies.
// Expected Result: Workflow is accepted and stored successfully.
func TestTC1_ValidWorkflowCreation(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc1-valid",
		Name: "Valid Workflow",
		Tasks: []model.TaskSpec{
			{ID: "task1", Type: "script", Config: map[string]any{"command": "echo step1"}},
			{ID: "task2", Type: "script", Config: map[string]any{"command": "echo step2"}, DependsOn: []string{"task1"}},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatalf("Expected workflow to be accepted, got error: %v", err)
	}

	retrieved, err := eng.GetWorkflow("tc1-valid")
	if err != nil {
		t.Fatalf("Failed to retrieve workflow: %v", err)
	}
	if retrieved.ID != "tc1-valid" {
		t.Errorf("Expected ID 'tc1-valid', got %s", retrieved.ID)
	}
}

// TC2. Cycle Detection
// Description: Submit a workflow with a cyclic dependency.
// Expected Result: Validation error indicating cycle detection.
func TestTC2_CycleDetection(t *testing.T) {
	reg := tasks.DefaultRegistry()
	wf := &model.Workflow{
		ID:   "tc2-cycle",
		Name: "Cyclic Workflow",
		Tasks: []model.TaskSpec{
			{ID: "a", Type: "script", Config: map[string]any{"command": "true"}, DependsOn: []string{"b"}},
			{ID: "b", Type: "script", Config: map[string]any{"command": "true"}, DependsOn: []string{"c"}},
			{ID: "c", Type: "script", Config: map[string]any{"command": "true"}, DependsOn: []string{"a"}},
		},
	}

	errs := engine.ValidateWorkflow(wf, reg)
	if len(errs) == 0 {
		t.Fatal("Expected cycle validation error, got none")
	}

	foundCycleError := false
	for _, err := range errs {
		if err.Field == "tasks" {
			foundCycleError = true
			t.Logf("Cycle detected as expected: %s", err.Message)
		}
	}
	if !foundCycleError {
		t.Error("Expected cycle error in validation results")
	}
}

// TC3. Dangling Dependency
// Description: Workflow references a non-existent task.
// Expected Result: Validation error specifying the missing task reference.
func TestTC3_DanglingDependency(t *testing.T) {
	reg := tasks.DefaultRegistry()
	wf := &model.Workflow{
		ID:   "tc3-dangling",
		Name: "Dangling Dependency",
		Tasks: []model.TaskSpec{
			{ID: "task1", Type: "script", Config: map[string]any{"command": "true"}, DependsOn: []string{"nonexistent"}},
		},
	}

	errs := engine.ValidateWorkflow(wf, reg)
	if len(errs) == 0 {
		t.Fatal("Expected dangling dependency error, got none")
	}

	foundDanglingError := false
	for _, err := range errs {
		if err.Field == "tasks[task1].dependsOn" {
			foundDanglingError = true
			t.Logf("Dangling dependency detected: %s", err.Message)
		}
	}
	if !foundDanglingError {
		t.Error("Expected dangling dependency error in validation results")
	}
}

// TC4. Unknown Task Type
// Description: Workflow includes a task type not registered in the engine.
// Expected Result: Validation error indicating unknown task type.
func TestTC4_UnknownTaskType(t *testing.T) {
	reg := tasks.DefaultRegistry()
	wf := &model.Workflow{
		ID:   "tc4-unknown",
		Name: "Unknown Type",
		Tasks: []model.TaskSpec{
			{ID: "task1", Type: "unknowntype", Config: map[string]any{}},
		},
	}

	errs := engine.ValidateWorkflow(wf, reg)
	if len(errs) == 0 {
		t.Fatal("Expected unknown task type error, got none")
	}

	foundUnknownTypeError := false
	for _, err := range errs {
		if err.Field == "tasks[task1].type" {
			foundUnknownTypeError = true
			t.Logf("Unknown task type detected: %s", err.Message)
		}
	}
	if !foundUnknownTypeError {
		t.Error("Expected unknown task type error in validation results")
	}
}

// TC5. Dependency Reference Validation
// Description: Dependency reference points to a task that does not exist.
// Expected Result: Validation error with specific location details.
func TestTC5_DependencyReferenceValidation(t *testing.T) {
	reg := tasks.DefaultRegistry()
	wf := &model.Workflow{
		ID:   "tc5-badref",
		Name: "Bad Reference",
		Tasks: []model.TaskSpec{
			{ID: "start", Type: "script", Config: map[string]any{"command": "true"}},
			{ID: "end", Type: "script", Config: map[string]any{"command": "true"}, DependsOn: []string{"start", "missing"}},
		},
	}

	errs := engine.ValidateWorkflow(wf, reg)
	if len(errs) == 0 {
		t.Fatal("Expected dependency reference error, got none")
	}

	foundRefError := false
	for _, err := range errs {
		if err.Field == "tasks[end].dependsOn" {
			foundRefError = true
			t.Logf("Dependency reference validation error: %s", err.Message)
		}
	}
	if !foundRefError {
		t.Error("Expected dependency reference error with location details")
	}
}

// ==============================================================================
// 2. Workflow Storage and Retrieval
// ==============================================================================

// TC6. Store and Retrieve Workflow
// Description: Store a valid workflow and retrieve it.
// Expected Result: Retrieved workflow matches the stored definition.
func TestTC6_StoreAndRetrieveWorkflow(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:          "tc6-store",
		Name:        "Store Test",
		Description: "Test workflow storage",
		Tasks: []model.TaskSpec{
			{ID: "task1", Type: "script", Config: map[string]any{"command": "echo test"}},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatalf("Failed to register workflow: %v", err)
	}

	retrieved, err := eng.GetWorkflow("tc6-store")
	if err != nil {
		t.Fatalf("Failed to retrieve workflow: %v", err)
	}

	if retrieved.ID != wf.ID {
		t.Errorf("ID mismatch: expected %s, got %s", wf.ID, retrieved.ID)
	}
	if retrieved.Name != wf.Name {
		t.Errorf("Name mismatch: expected %s, got %s", wf.Name, retrieved.Name)
	}
	if len(retrieved.Tasks) != len(wf.Tasks) {
		t.Errorf("Task count mismatch: expected %d, got %d", len(wf.Tasks), len(retrieved.Tasks))
	}
}

// ==============================================================================
// 3. Execution Tests
// ==============================================================================

// TC7. Basic Execution
// Description: Execute a simple DAG with independent tasks.
// Expected Result: Tasks run concurrently; status updates reflect progress; final state is success.
func TestTC7_BasicExecution(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc7-basic",
		Name: "Basic Execution",
		Tasks: []model.TaskSpec{
			{ID: "task1", Type: "script", Config: map[string]any{"command": "echo task1"}},
			{ID: "task2", Type: "script", Config: map[string]any{"command": "echo task2"}},
			{ID: "task3", Type: "script", Config: map[string]any{"command": "echo task3"}},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, err := eng.StartExecution("tc7-basic", nil)
	if err != nil {
		t.Fatal(err)
	}

	waitDone(t, eng, ex.ID)

	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionSucceeded {
		t.Errorf("Expected succeeded, got %s: %s", final.Status, final.Error)
	}

	for _, taskID := range []string{"task1", "task2", "task3"} {
		if final.Tasks[taskID].Status != model.TaskSucceeded {
			t.Errorf("Task %s expected succeeded, got %s", taskID, final.Tasks[taskID].Status)
		}
	}
}

// TC8. Dependency Enforcement
// Description: Tasks execute only after dependencies complete.
// Expected Result: Tasks without unmet dependencies start immediately; dependent tasks wait.
func TestTC8_DependencyEnforcement(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc8-deps",
		Name: "Dependency Enforcement",
		Tasks: []model.TaskSpec{
			{ID: "root", Type: "script", Config: map[string]any{"command": "echo root"}},
			{ID: "child1", Type: "script", Config: map[string]any{"command": "echo child1"}, DependsOn: []string{"root"}},
			{ID: "child2", Type: "script", Config: map[string]any{"command": "echo child2"}, DependsOn: []string{"root"}},
			{ID: "final", Type: "script", Config: map[string]any{"command": "echo final"}, DependsOn: []string{"child1", "child2"}},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, err := eng.StartExecution("tc8-deps", nil)
	if err != nil {
		t.Fatal(err)
	}

	waitDone(t, eng, ex.ID)

	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionSucceeded {
		t.Errorf("Expected succeeded, got %s", final.Status)
	}

	// Verify all tasks completed
	for _, taskID := range []string{"root", "child1", "child2", "final"} {
		if final.Tasks[taskID].Status != model.TaskSucceeded {
			t.Errorf("Task %s expected succeeded, got %s", taskID, final.Tasks[taskID].Status)
		}
	}

	// Verify timing: root should finish before children start
	rootFinish := final.Tasks["root"].FinishedAt
	child1Start := final.Tasks["child1"].StartedAt
	if rootFinish == nil || child1Start == nil {
		t.Fatal("Missing timestamps")
	}
	if rootFinish.After(*child1Start) {
		t.Error("Root finished after child1 started - dependency not enforced")
	}
}

// TC9. Task Failure and Retry
// Description: Simulate transient failure in a task with retries configured.
// Expected Result: Task retries according to policy; eventual success or failure state.
func TestTC9_TaskFailureAndRetry(t *testing.T) {
	var attempts atomic.Int32
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if n < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"result":"success"}`))
	}))
	defer mock.Close()

	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc9-retry",
		Name: "Retry Test",
		Tasks: []model.TaskSpec{
			{
				ID:   "flaky",
				Type: "http",
				Config: map[string]any{
					"url":    mock.URL,
					"method": "GET",
				},
				Retry: &model.RetryPolicy{MaxAttempts: 3, Backoff: "100ms"},
			},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, _ := eng.StartExecution("tc9-retry", nil)
	waitDone(t, eng, ex.ID)

	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionSucceeded {
		t.Errorf("Expected succeeded after retries, got %s", final.Status)
	}
	if final.Tasks["flaky"].Attempts != 3 {
		t.Errorf("Expected 3 attempts, got %d", final.Tasks["flaky"].Attempts)
	}
}

// TC10. Permanent Failure Handling
// Description: Task fails permanently (e.g., non-retryable error).
// Expected Result: Downstream tasks are skipped or marked as failed as per policy.
func TestTC10_PermanentFailureHandling(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc10-permfail",
		Name: "Permanent Failure",
		Tasks: []model.TaskSpec{
			{ID: "fail", Type: "script", Config: map[string]any{"command": "exit 1", "expectExitCode": float64(0)}},
			{ID: "downstream", Type: "script", Config: map[string]any{"command": "echo never"}, DependsOn: []string{"fail"}},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, _ := eng.StartExecution("tc10-permfail", nil)
	waitDone(t, eng, ex.ID)

	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionFailed {
		t.Errorf("Expected failed execution, got %s", final.Status)
	}
	if final.Tasks["fail"].Status != model.TaskFailed {
		t.Errorf("Expected fail task to be failed, got %s", final.Tasks["fail"].Status)
	}
	if final.Tasks["downstream"].Status != model.TaskSkippedUpstream {
		t.Errorf("Expected downstream to be skipped_upstream, got %s", final.Tasks["downstream"].Status)
	}
}

// TC11. Timeouts
// Description: Task exceeds timeout duration.
// Expected Result: Task is terminated; failure state recorded.
func TestTC11_Timeouts(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc11-timeout",
		Name: "Timeout Test",
		Tasks: []model.TaskSpec{
			{ID: "slow", Type: "script", Config: map[string]any{"command": "sleep 10"}, Timeout: "1s"},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, _ := eng.StartExecution("tc11-timeout", nil)
	waitDone(t, eng, ex.ID)

	final, _ := eng.GetExecution(ex.ID)
	if final.Tasks["slow"].Status != model.TaskFailed {
		t.Errorf("Expected task to fail on timeout, got %s", final.Tasks["slow"].Status)
	}
	if final.Status != model.ExecutionFailed {
		t.Errorf("Expected execution to fail, got %s", final.Status)
	}
}

// TC12. Shared State Consistency
// Description: Tasks read/write shared state; ensure data flow correctness.
// Expected Result: Downstream tasks receive correct data; no race conditions.
func TestTC12_SharedStateConsistency(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc12-state",
		Name: "State Consistency",
		Tasks: []model.TaskSpec{
			{ID: "producer", Type: "script", Config: map[string]any{"command": "echo version-1.2.3"}},
			{ID: "consumer", Type: "script", Config: map[string]any{"command": "echo Got: ${tasks.producer.output.stdout}"}, DependsOn: []string{"producer"}},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, _ := eng.StartExecution("tc12-state", map[string]any{"env": "production"})
	waitDone(t, eng, ex.ID)

	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionSucceeded {
		t.Errorf("Expected succeeded, got %s", final.Status)
	}

	consumerOutput := final.Tasks["consumer"].Output["stdout"]
	if consumerOutput != "Got: version-1.2.3" {
		t.Errorf("State not passed correctly: %v", consumerOutput)
	}
}

// ==============================================================================
// 4. Conditional and Gated Execution
// ==============================================================================

// TC13. Condition Evaluation
// Description: Task condition evaluates to false.
// Expected Result: Task is skipped; state reflects conditional skip.
func TestTC13_ConditionEvaluation(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc13-condition",
		Name: "Condition Test",
		Tasks: []model.TaskSpec{
			{ID: "always", Type: "script", Config: map[string]any{"command": "echo always"}},
			{ID: "never", Type: "script", Config: map[string]any{"command": "echo never"}, When: "false", DependsOn: []string{"always"}},
			{ID: "after", Type: "script", Config: map[string]any{"command": "echo after"}, DependsOn: []string{"always"}},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, _ := eng.StartExecution("tc13-condition", nil)
	waitDone(t, eng, ex.ID)

	final, _ := eng.GetExecution(ex.ID)
	if final.Tasks["never"].Status != model.TaskSkippedCondition {
		t.Errorf("Expected skipped_condition, got %s", final.Tasks["never"].Status)
	}
	if final.Tasks["always"].Status != model.TaskSucceeded {
		t.Error("Always task should have succeeded")
	}
	if final.Tasks["after"].Status != model.TaskSucceeded {
		t.Error("After task should have succeeded")
	}
}

// TC14. Gated Tasks (Approval)
// Description: Workflow pauses for approval; approval received within timeout.
// Expected Result: Workflow resumes; approval state recorded.
func TestTC14_GatedTasksApproval(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc14-approval",
		Name: "Approval Test",
		Tasks: []model.TaskSpec{
			{
				ID:     "gate",
				Type:   "script",
				Config: map[string]any{"command": "echo gated"},
				Approval: &model.ApprovalSpec{
					Required: true,
					Timeout:  "30s",
				},
			},
			{
				ID:        "after-gate",
				Type:      "script",
				Config:    map[string]any{"command": "echo proceeded"},
				DependsOn: []string{"gate"},
			},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, _ := eng.StartExecution("tc14-approval", nil)

	// Wait for approval state
	waitForTaskStatus(t, eng, ex.ID, "gate", model.TaskWaitingApproval)

	snapshot, _ := eng.GetExecution(ex.ID)
	token, ok := snapshot.Tasks["gate"].Output["approvalToken"].(string)
	if !ok || token == "" {
		t.Fatal("Expected approval token")
	}

	// Approve
	if err := eng.ResolveApproval(ex.ID, "gate", model.ApprovalRequest{
		Token:    token,
		Approved: true,
		Actor:    "approver@test.com",
		Comment:  "Approved",
	}); err != nil {
		t.Fatal(err)
	}

	waitDone(t, eng, ex.ID)

	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionSucceeded {
		t.Errorf("Expected succeeded, got %s", final.Status)
	}
	if final.Tasks["gate"].Output["approvedBy"] != "approver@test.com" {
		t.Error("Approval state not recorded")
	}
	if final.Tasks["after-gate"].Status != model.TaskSucceeded {
		t.Error("Workflow should have resumed after approval")
	}
}

// TC15. Approval Timeout
// Description: Approval not received within configured window.
// Expected Result: Workflow proceeds or aborts based on design.
func TestTC15_ApprovalTimeout(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc15-timeout",
		Name: "Approval Timeout",
		Tasks: []model.TaskSpec{
			{
				ID:     "gate",
				Type:   "script",
				Config: map[string]any{"command": "echo timeout-test"},
				Approval: &model.ApprovalSpec{
					Required:  true,
					Timeout:   "1s",
					OnTimeout: "skip",
				},
			},
			{
				ID:        "after",
				Type:      "script",
				Config:    map[string]any{"command": "echo continued"},
				DependsOn: []string{"gate"},
			},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, _ := eng.StartExecution("tc15-timeout", nil)
	waitDone(t, eng, ex.ID, 5*time.Second)

	final, _ := eng.GetExecution(ex.ID)
	if final.Tasks["gate"].Status != model.TaskSkippedCondition {
		t.Errorf("Expected skipped_condition on timeout, got %s", final.Tasks["gate"].Status)
	}
	if final.Tasks["after"].Status != model.TaskSucceeded {
		t.Error("Workflow should continue after timeout with onTimeout=skip")
	}
}

// ==============================================================================
// 5. Cancellation and Interrupts
// ==============================================================================

// TC16. Cancel Pending Workflow
// Description: Cancel a workflow before it starts.
// Expected Result: Workflow is halted; no tasks run.
func TestTC16_CancelPendingWorkflow(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc16-cancel-pending",
		Name: "Cancel Pending",
		Tasks: []model.TaskSpec{
			{ID: "task1", Type: "script", Config: map[string]any{"command": "sleep 1"}},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, _ := eng.StartExecution("tc16-cancel-pending", nil)

	// Cancel immediately
	if err := eng.CancelExecution(ex.ID, time.Second); err != nil {
		t.Logf("Cancel note: %v", err)
	}

	waitDone(t, eng, ex.ID, 5*time.Second)

	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionCancelled {
		t.Errorf("Expected cancelled, got %s", final.Status)
	}
}

// TC17. Cancel Running Workflow
// Description: Cancel a workflow mid-execution.
// Expected Result: Running tasks are given chance to stop; subsequent tasks are halted.
func TestTC17_CancelRunningWorkflow(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc17-cancel-running",
		Name: "Cancel Running",
		Tasks: []model.TaskSpec{
			{ID: "long", Type: "script", Config: map[string]any{"command": "sleep 30"}},
			{ID: "never", Type: "script", Config: map[string]any{"command": "echo never"}, DependsOn: []string{"long"}},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, _ := eng.StartExecution("tc17-cancel-running", nil)

	// Wait for task to be running
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap, _ := eng.GetExecution(ex.ID)
		if snap.Tasks["long"].Status == model.TaskRunning {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Cancel while running
	if err := eng.CancelExecution(ex.ID, time.Second); err != nil {
		t.Fatal(err)
	}

	waitDone(t, eng, ex.ID, 10*time.Second)

	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionCancelled {
		t.Errorf("Expected cancelled, got %s", final.Status)
	}

	// Verify subsequent task did not run to completion
	if final.Tasks["never"].Status == model.TaskSucceeded {
		t.Error("Subsequent task should not have succeeded after cancellation")
	}
}

// ==============================================================================
// 6. Extensibility & Add-on Tasks
// ==============================================================================

// customTaskTC18 is a custom task type for testing extensibility
type customTaskTC18 struct{}

func (c *customTaskTC18) Type() string { return "custom" }

func (c *customTaskTC18) Validate(config map[string]any) []model.ValidationError {
	if _, ok := config["value"]; !ok {
		return []model.ValidationError{{Field: "value", Message: "required"}}
	}
	return nil
}

func (c *customTaskTC18) Execute(ctx context.Context, input tasks.Input) (tasks.Output, error) {
	value := input.Config["value"]
	return tasks.Output{Data: map[string]any{"result": fmt.Sprintf("custom:%v", value)}}, nil
}

// TC18. Add New Task Type
// Description: Register a new task type after deployment.
// Expected Result: Engine recognizes and executes new task type without modification.
func TestTC18_AddNewTaskType(t *testing.T) {
	// Register the new task type
	reg := tasks.NewRegistry()
	reg.Register(&customTaskTC18{})
	reg.Register(tasks.NewScriptTask()) // Also add script for dependency

	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc18-custom",
		Name: "Custom Task Type",
		Tasks: []model.TaskSpec{
			{ID: "custom1", Type: "custom", Config: map[string]any{"value": "test123"}},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, _ := eng.StartExecution("tc18-custom", nil)
	waitDone(t, eng, ex.ID)

	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionSucceeded {
		t.Errorf("Expected succeeded, got %s", final.Status)
	}
	if final.Tasks["custom1"].Output["result"] != "custom:test123" {
		t.Errorf("Custom task output incorrect: %v", final.Tasks["custom1"].Output)
	}
}

// ==============================================================================
// 7. API Contract Tests
// ==============================================================================

// Note: These tests verify the engine behavior that backs the API.
// Full API HTTP tests are in internal/api/e2e_test.go

// TC19. Register Workflow API
// Description: API call to register a new workflow.
// Expected Result: Workflow stored successfully; validation errors returned for invalid definitions.
func TestTC19_RegisterWorkflowAPI(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	// Valid workflow
	validWf := &model.Workflow{
		ID:   "tc19-valid",
		Name: "Valid API Workflow",
		Tasks: []model.TaskSpec{
			{ID: "task1", Type: "script", Config: map[string]any{"command": "echo test"}},
		},
	}

	if err := eng.RegisterWorkflow(validWf); err != nil {
		t.Errorf("Valid workflow should be accepted, got: %v", err)
	}

	// Invalid workflow (missing command)
	invalidWf := &model.Workflow{
		ID:   "tc19-invalid",
		Name: "Invalid Workflow",
		Tasks: []model.TaskSpec{
			{ID: "task1", Type: "script", Config: map[string]any{}}, // missing command
		},
	}

	err := eng.RegisterWorkflow(invalidWf)
	if err == nil {
		t.Error("Invalid workflow should be rejected")
	}

	var verrs model.ValidationErrors
	if !errors.As(err, &verrs) {
		t.Error("Expected ValidationErrors type")
	}
}

// TC20. Start Execution API
// Description: API call to start workflow execution.
// Expected Result: Execution begins; status is tracked.
func TestTC20_StartExecutionAPI(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc20-exec",
		Name: "Execution Start",
		Tasks: []model.TaskSpec{
			{ID: "task1", Type: "script", Config: map[string]any{"command": "echo start"}},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, err := eng.StartExecution("tc20-exec", map[string]any{"input": "value"})
	if err != nil {
		t.Fatalf("Failed to start execution: %v", err)
	}

	if ex.ID == "" {
		t.Error("Execution ID should be assigned")
	}
	if ex.Status != model.ExecutionRunning {
		t.Errorf("Expected running status, got %s", ex.Status)
	}
	if ex.State["input"] != "value" {
		t.Error("Initial state not set correctly")
	}
}

// TC21. Get Status API
// Description: Query execution status.
// Expected Result: Correct progress, success, failure, and skipped states.
func TestTC21_GetStatusAPI(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc21-status",
		Name: "Status Query",
		Tasks: []model.TaskSpec{
			{ID: "success", Type: "script", Config: map[string]any{"command": "echo ok"}},
			{ID: "skip", Type: "script", Config: map[string]any{"command": "echo no"}, When: "false"},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, _ := eng.StartExecution("tc21-status", nil)
	waitDone(t, eng, ex.ID)

	// Query status
	final, err := eng.GetExecution(ex.ID)
	if err != nil {
		t.Fatalf("Failed to get execution status: %v", err)
	}

	if final.Status != model.ExecutionSucceeded {
		t.Errorf("Expected succeeded, got %s", final.Status)
	}
	if final.Tasks["success"].Status != model.TaskSucceeded {
		t.Errorf("Task success expected succeeded, got %s", final.Tasks["success"].Status)
	}
	if final.Tasks["skip"].Status != model.TaskSkippedCondition {
		t.Errorf("Task skip expected skipped_condition, got %s", final.Tasks["skip"].Status)
	}
	if final.FinishedAt == nil {
		t.Error("FinishedAt should be set")
	}
}

// TC22. Cancel Execution API
// Description: Cancel an ongoing execution.
// Expected Result: Execution is halted; statuses updated accordingly.
func TestTC22_CancelExecutionAPI(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc22-cancel",
		Name: "Cancel API",
		Tasks: []model.TaskSpec{
			{ID: "long", Type: "script", Config: map[string]any{"command": "sleep 20"}},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, _ := eng.StartExecution("tc22-cancel", nil)
	time.Sleep(200 * time.Millisecond)

	// Cancel via API
	if err := eng.CancelExecution(ex.ID, 2*time.Second); err != nil {
		t.Logf("Cancel note: %v", err)
	}

	waitDone(t, eng, ex.ID, 10*time.Second)

	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionCancelled {
		t.Errorf("Expected cancelled, got %s", final.Status)
	}
}

// TC23. Resolve Approval API
// Description: Send approval signal for gated tasks.
// Expected Result: Workflow resumes from pending approval.
func TestTC23_ResolveApprovalAPI(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "tc23-approval-api",
		Name: "Approval API",
		Tasks: []model.TaskSpec{
			{
				ID:     "gate",
				Type:   "script",
				Config: map[string]any{"command": "echo gated-task"},
				Approval: &model.ApprovalSpec{
					Required: true,
					Timeout:  "30s",
				},
			},
		},
	}

	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, _ := eng.StartExecution("tc23-approval-api", nil)
	waitForTaskStatus(t, eng, ex.ID, "gate", model.TaskWaitingApproval)

	snapshot, _ := eng.GetExecution(ex.ID)
	token := snapshot.Tasks["gate"].Output["approvalToken"].(string)

	// Resolve approval via API
	err := eng.ResolveApproval(ex.ID, "gate", model.ApprovalRequest{
		Token:    token,
		Approved: true,
		Actor:    "api-user@test.com",
		Comment:  "Approved via API",
	})
	if err != nil {
		t.Fatalf("Failed to resolve approval: %v", err)
	}

	waitDone(t, eng, ex.ID)

	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionSucceeded {
		t.Errorf("Expected succeeded after approval, got %s", final.Status)
	}
	if final.Tasks["gate"].Output["approvedBy"] != "api-user@test.com" {
		t.Error("Approval metadata not recorded")
	}
}
