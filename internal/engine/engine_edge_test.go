package engine_test

import (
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

func newTestEngine() *engine.Engine {
	return engine.New(tasks.DefaultRegistry(), storage.NewStore())
}

func TestParallelDiamondDAG(t *testing.T) {
	eng := newTestEngine()
	wf := &model.Workflow{
		ID:   "diamond",
		Name: "diamond",
		Tasks: []model.TaskSpec{
			{ID: "root", Type: "script", Config: map[string]any{"command": "echo root"}},
			{ID: "left", Type: "script", Config: map[string]any{"command": "echo left"}, DependsOn: []string{"root"}},
			{ID: "right", Type: "script", Config: map[string]any{"command": "echo right"}, DependsOn: []string{"root"}},
			{ID: "join", Type: "script", Config: map[string]any{"command": "echo join"}, DependsOn: []string{"left", "right"}},
		},
	}
	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	ex, _ := eng.StartExecution("diamond", nil)
	waitDone(t, eng, ex.ID)
	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionSucceeded {
		t.Fatalf("expected succeeded, got %s", final.Status)
	}
	for _, id := range []string{"root", "left", "right", "join"} {
		if final.Tasks[id].Status != model.TaskSucceeded {
			t.Fatalf("task %s: %s", id, final.Tasks[id].Status)
		}
	}
}

func TestTaskTimeout(t *testing.T) {
	eng := newTestEngine()
	wf := &model.Workflow{
		ID:   "timeout",
		Name: "timeout",
		Tasks: []model.TaskSpec{
			{ID: "slow", Type: "script", Config: map[string]any{"command": "sleep 5"}, Timeout: "1s"},
		},
	}
	_ = eng.RegisterWorkflow(wf)
	ex, _ := eng.StartExecution("timeout", nil)
	waitDone(t, eng, ex.ID)
	final, _ := eng.GetExecution(ex.ID)
	if final.Tasks["slow"].Status != model.TaskFailed {
		t.Fatalf("expected failed, got %s", final.Tasks["slow"].Status)
	}
	if final.Status != model.ExecutionFailed {
		t.Fatalf("expected failed execution, got %s", final.Status)
	}
}

func TestHTTPRetryThenSuccess(t *testing.T) {
	var attempts atomic.Int32
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		if n < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer mock.Close()

	eng := newTestEngine()
	wf := &model.Workflow{
		ID:   "retry-http",
		Name: "retry",
		Tasks: []model.TaskSpec{
			{
				ID:   "call",
				Type: "http",
				Config: map[string]any{
					"url":    mock.URL,
					"method": "GET",
				},
				Retry: &model.RetryPolicy{MaxAttempts: 3, Backoff: "100ms"},
			},
		},
	}
	_ = eng.RegisterWorkflow(wf)
	ex, _ := eng.StartExecution("retry-http", nil)
	waitDone(t, eng, ex.ID)
	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionSucceeded {
		t.Fatalf("expected succeeded, got %s err=%s", final.Status, final.Error)
	}
	if final.Tasks["call"].Attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", final.Tasks["call"].Attempts)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 HTTP calls, got %d", attempts.Load())
	}
}

func TestHTTPPermanentFailure4xx(t *testing.T) {
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer mock.Close()

	eng := newTestEngine()
	wf := &model.Workflow{
		ID:   "http-4xx",
		Name: "4xx",
		Tasks: []model.TaskSpec{
			{
				ID:     "call",
				Type:   "http",
				Config: map[string]any{"url": mock.URL},
				Retry:  &model.RetryPolicy{MaxAttempts: 3, Backoff: "50ms"},
			},
		},
	}
	_ = eng.RegisterWorkflow(wf)
	ex, _ := eng.StartExecution("http-4xx", nil)
	waitDone(t, eng, ex.ID)
	final, _ := eng.GetExecution(ex.ID)
	if final.Tasks["call"].Status != model.TaskFailed {
		t.Fatalf("expected failed, got %s", final.Tasks["call"].Status)
	}
	if final.Tasks["call"].Attempts != 1 {
		t.Fatalf("4xx should not retry, attempts=%d", final.Tasks["call"].Attempts)
	}
}

func TestUnresolvedReferenceFailsTask(t *testing.T) {
	eng := newTestEngine()
	wf := &model.Workflow{
		ID:   "bad-ref",
		Name: "ref",
		Tasks: []model.TaskSpec{
			{
				ID:     "use-missing",
				Type:   "script",
				Config: map[string]any{"command": "echo ${tasks.missing.output.value}"},
			},
		},
	}
	_ = eng.RegisterWorkflow(wf)
	ex, _ := eng.StartExecution("bad-ref", nil)
	waitDone(t, eng, ex.ID)
	final, _ := eng.GetExecution(ex.ID)
	if final.Tasks["use-missing"].Status != model.TaskFailed {
		t.Fatalf("expected failed, got %s", final.Tasks["use-missing"].Status)
	}
}

func TestTransformTaskPicksUpstreamOutput(t *testing.T) {
	eng := newTestEngine()
	wf := &model.Workflow{
		ID:   "transform",
		Name: "transform",
		Tasks: []model.TaskSpec{
			{ID: "produce", Type: "script", Config: map[string]any{"command": "echo '{\"version\":\"2.0\"}'"}},
			{
				ID:   "extract",
				Type: "transform",
				Config: map[string]any{
					"fromTask": "produce",
					"pick":     "stdout",
					"as":       "raw",
				},
				DependsOn: []string{"produce"},
			},
		},
	}
	_ = eng.RegisterWorkflow(wf)
	ex, _ := eng.StartExecution("transform", nil)
	waitDone(t, eng, ex.ID)
	final, _ := eng.GetExecution(ex.ID)
	if final.Tasks["extract"].Status != model.TaskSucceeded {
		t.Fatalf("extract failed: %+v", final.Tasks["extract"])
	}
	if final.Tasks["extract"].Output["raw"] == nil {
		t.Fatal("expected transformed output")
	}
}

func TestApprovalApprovedContinues(t *testing.T) {
	eng := newTestEngine()
	wf := &model.Workflow{
		ID:   "approval-ok",
		Name: "approval",
		Tasks: []model.TaskSpec{
			{
				ID:     "gate",
				Type:   "script",
				Config: map[string]any{"command": "echo approved-step"},
				Approval: &model.ApprovalSpec{
					Required: true,
					Timeout:  "30s",
				},
			},
			{
				ID:        "after",
				Type:      "script",
				Config:    map[string]any{"command": "echo after"},
				DependsOn: []string{"gate"},
			},
		},
	}
	_ = eng.RegisterWorkflow(wf)
	ex, _ := eng.StartExecution("approval-ok", nil)

	waitForTaskStatus(t, eng, ex.ID, "gate", model.TaskWaitingApproval)

	snapshot, _ := eng.GetExecution(ex.ID)
	token, _ := snapshot.Tasks["gate"].Output["approvalToken"].(string)
	if token == "" {
		t.Fatal("expected approval token")
	}

	if err := eng.ResolveApproval(ex.ID, "gate", model.ApprovalRequest{
		Token: token, Approved: true, Actor: "alice@test.com", Comment: "LGTM",
	}); err != nil {
		t.Fatal(err)
	}

	waitDone(t, eng, ex.ID)
	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionSucceeded {
		t.Fatalf("expected succeeded, got %s", final.Status)
	}
	if final.Tasks["gate"].Output["approvedBy"] != "alice@test.com" {
		t.Fatalf("missing approver: %+v", final.Tasks["gate"].Output)
	}
	if final.Tasks["after"].Status != model.TaskSucceeded {
		t.Fatalf("downstream not run: %s", final.Tasks["after"].Status)
	}
}

func TestApprovalDeniedFailsExecution(t *testing.T) {
	eng := newTestEngine()
	wf := &model.Workflow{
		ID:   "approval-deny",
		Name: "deny",
		Tasks: []model.TaskSpec{
			{
				ID:     "gate",
				Type:   "script",
				Config: map[string]any{"command": "echo nope"},
				Approval: &model.ApprovalSpec{Required: true, Timeout: "30s"},
			},
		},
	}
	_ = eng.RegisterWorkflow(wf)
	ex, _ := eng.StartExecution("approval-deny", nil)
	waitForTaskStatus(t, eng, ex.ID, "gate", model.TaskWaitingApproval)

	snapshot, _ := eng.GetExecution(ex.ID)
	token := snapshot.Tasks["gate"].Output["approvalToken"].(string)
	_ = eng.ResolveApproval(ex.ID, "gate", model.ApprovalRequest{
		Token: token, Approved: false, Actor: "bob@test.com",
	})

	waitDone(t, eng, ex.ID)
	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionFailed {
		t.Fatalf("expected failed, got %s", final.Status)
	}
	if final.Tasks["gate"].Status != model.TaskFailed {
		t.Fatalf("expected gate failed, got %s", final.Tasks["gate"].Status)
	}
}

func TestApprovalInvalidTokenRejected(t *testing.T) {
	eng := newTestEngine()
	wf := &model.Workflow{
		ID:   "approval-bad-token",
		Name: "token",
		Tasks: []model.TaskSpec{
			{
				ID:       "gate",
				Type:     "script",
				Config:   map[string]any{"command": "echo x"},
				Approval: &model.ApprovalSpec{Required: true, Timeout: "30s"},
			},
		},
	}
	_ = eng.RegisterWorkflow(wf)
	ex, _ := eng.StartExecution("approval-bad-token", nil)
	waitForTaskStatus(t, eng, ex.ID, "gate", model.TaskWaitingApproval)

	err := eng.ResolveApproval(ex.ID, "gate", model.ApprovalRequest{
		Token: "wrong-token", Approved: true, Actor: "alice@test.com",
	})
	if err == nil {
		t.Fatal("expected invalid token error")
	}
}

func TestApprovalTimeoutSkip(t *testing.T) {
	eng := newTestEngine()
	wf := &model.Workflow{
		ID:   "approval-timeout-skip",
		Name: "timeout-skip",
		Tasks: []model.TaskSpec{
			{
				ID:     "gate",
				Type:   "script",
				Config: map[string]any{"command": "echo gated"},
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
	_ = eng.RegisterWorkflow(wf)
	ex, _ := eng.StartExecution("approval-timeout-skip", nil)
	waitDone(t, eng, ex.ID, 5*time.Second)
	final, _ := eng.GetExecution(ex.ID)
	if final.Tasks["gate"].Status != model.TaskSkippedCondition {
		t.Fatalf("expected skipped_condition on timeout, got %s", final.Tasks["gate"].Status)
	}
	if final.Tasks["after"].Status != model.TaskSucceeded {
		t.Fatalf("expected downstream to continue, got %s", final.Tasks["after"].Status)
	}
	if final.Status != model.ExecutionSucceeded {
		t.Fatalf("expected succeeded execution, got %s", final.Status)
	}
}

func TestCancelRunningExecution(t *testing.T) {
	eng := newTestEngine()
	wf := &model.Workflow{
		ID:   "cancel-me",
		Name: "cancel",
		Tasks: []model.TaskSpec{
			{ID: "long", Type: "script", Config: map[string]any{"command": "sleep 30"}},
			{ID: "never", Type: "script", Config: map[string]any{"command": "echo never"}, DependsOn: []string{"long"}},
		},
	}
	_ = eng.RegisterWorkflow(wf)
	ex, _ := eng.StartExecution("cancel-me", nil)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap, _ := eng.GetExecution(ex.ID)
		if snap.Tasks["long"].Status == model.TaskRunning {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	if err := eng.CancelExecution(ex.ID, time.Second); err != nil {
		t.Fatal(err)
	}
	waitDone(t, eng, ex.ID, 10*time.Second)
	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionCancelled {
		t.Fatalf("expected cancelled, got %s", final.Status)
	}
	if final.Tasks["never"].Status != model.TaskPending && final.Tasks["never"].Status != model.TaskSkippedUpstream {
		// never-started task stays pending or gets skipped if long was cancelled mid-flight
		if final.Tasks["never"].Status == model.TaskRunning || final.Tasks["never"].Status == model.TaskSucceeded {
			t.Fatalf("downstream should not run, got %s", final.Tasks["never"].Status)
		}
	}
}

func TestNotifyDryRun(t *testing.T) {
	eng := newTestEngine()
	wf := &model.Workflow{
		ID:   "notify",
		Name: "notify",
		Tasks: []model.TaskSpec{
			{
				ID:   "ping",
				Type: "notify",
				Config: map[string]any{
					"url":     "dry-run://local",
					"message": "deploy complete",
				},
			},
		},
	}
	_ = eng.RegisterWorkflow(wf)
	ex, _ := eng.StartExecution("notify", nil)
	waitDone(t, eng, ex.ID)
	final, _ := eng.GetExecution(ex.ID)
	if final.Tasks["ping"].Status != model.TaskSucceeded {
		t.Fatalf("notify failed: %+v", final.Tasks["ping"])
	}
	if final.Tasks["ping"].Output["dryRun"] != true {
		t.Fatal("expected dry run flag")
	}
}

func TestInitialStateAvailableToTasks(t *testing.T) {
	eng := newTestEngine()
	wf := &model.Workflow{
		ID:   "state",
		Name: "state",
		Tasks: []model.TaskSpec{
			{
				ID:     "use-state",
				Type:   "script",
				Config: map[string]any{"command": "echo ${state.env}"},
			},
		},
	}
	_ = eng.RegisterWorkflow(wf)
	ex, _ := eng.StartExecution("state", map[string]any{"env": "production"})
	waitDone(t, eng, ex.ID)
	final, _ := eng.GetExecution(ex.ID)
	if final.Tasks["use-state"].Output["stdout"] != "production" {
		t.Fatalf("expected production, got %v", final.Tasks["use-state"].Output["stdout"])
	}
}

func waitForTaskStatus(t *testing.T, eng *engine.Engine, execID, taskID string, want model.TaskStatus) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ex, err := eng.GetExecution(execID)
		if err != nil {
			t.Fatal(err)
		}
		if ex.Tasks[taskID].Status == want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	ex, _ := eng.GetExecution(execID)
	t.Fatalf("task %s status %s, want %s", taskID, ex.Tasks[taskID].Status, want)
}

func waitDone(t *testing.T, eng *engine.Engine, id string, timeouts ...time.Duration) {
	t.Helper()
	timeout := 10 * time.Second
	if len(timeouts) > 0 {
		timeout = timeouts[0]
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ex, err := eng.GetExecution(id)
		if err != nil {
			t.Fatal(err)
		}
		if ex.Status != model.ExecutionRunning {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal(fmt.Sprintf("execution %s timed out", id))
}
