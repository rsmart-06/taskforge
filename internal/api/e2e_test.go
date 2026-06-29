package api_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rsmart-06/taskforge/internal/api"
	"github.com/rsmart-06/taskforge/internal/engine"
	"github.com/rsmart-06/taskforge/internal/model"
	"github.com/rsmart-06/taskforge/internal/storage"
	"github.com/rsmart-06/taskforge/internal/tasks"
)

func setupTestServer() *api.Server {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)
	return api.NewServer(eng)
}

func setupE2EServer(t *testing.T) (*httptest.Server, *engine.Engine) {
	t.Helper()
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)
	srv := httptest.NewServer(api.NewServer(eng).Handler())
	t.Cleanup(srv.Close)
	return srv, eng
}

func apiPost(t *testing.T, base, path string, body any) *http.Response {
	t.Helper()
	b, _ := json.Marshal(body)
	resp, err := http.Post(base+path, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func apiGet(t *testing.T, base, path string) *http.Response {
	t.Helper()
	resp, err := http.Get(base + path)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func decodeJSON(t *testing.T, resp *http.Response, dest any) {
	t.Helper()
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(dest); err != nil {
		t.Fatalf("decode: %v body might be empty", err)
	}
}

func TestCreateAndGetWorkflow(t *testing.T) {
	srv := setupTestServer()
	wf := model.Workflow{
		ID:   "api-wf",
		Name: "API Workflow",
		Tasks: []model.TaskSpec{
			{ID: "a", Type: "script", Config: map[string]any{"command": "echo hi"}},
		},
	}
	body, _ := json.Marshal(wf)
	req := httptest.NewRequest(http.MethodPost, "/v1/workflows", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/v1/workflows/api-wf", nil)
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("get status %d", rec.Code)
	}
}

func TestValidationErrorResponse(t *testing.T) {
	srv := setupTestServer()
	wf := model.Workflow{
		ID:   "bad",
		Name: "bad",
		Tasks: []model.TaskSpec{
			{ID: "a", Type: "script", Config: map[string]any{"command": "true"}, DependsOn: []string{"missing"}},
		},
	}
	body, _ := json.Marshal(wf)
	req := httptest.NewRequest(http.MethodPost, "/v1/workflows", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422, got %d", rec.Code)
	}
}

func TestDuplicateWorkflowConflict(t *testing.T) {
	srv := setupTestServer()
	wf := model.Workflow{
		ID: "dup", Name: "dup",
		Tasks: []model.TaskSpec{{ID: "a", Type: "script", Config: map[string]any{"command": "true"}}},
	}
	body, _ := json.Marshal(wf)
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/workflows", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if i == 0 && rec.Code != http.StatusCreated {
			t.Fatalf("first create: %d", rec.Code)
		}
		if i == 1 && rec.Code != http.StatusConflict {
			t.Fatalf("expected 409, got %d", rec.Code)
		}
	}
}

func TestE2EDeployWorkflow(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"version":"3.1.0","status":"healthy"}`))
	}))
	defer upstream.Close()

	base, _ := setupE2EServer(t)

	wf := model.Workflow{
		ID:   "e2e-deploy",
		Name: "E2E Deploy",
		Tasks: []model.TaskSpec{
			{
				ID:   "healthcheck",
				Type: "http",
				Config: map[string]any{
					"url":    upstream.URL,
					"method": "GET",
				},
			},
			{
				ID:   "extract-version",
				Type: "transform",
				Config: map[string]any{
					"fromTask": "healthcheck",
					"pick":     "json.version",
					"as":       "version",
				},
				DependsOn: []string{"healthcheck"},
			},
			{
				ID:   "announce",
				Type: "notify",
				Config: map[string]any{
					"url":     "dry-run://local",
					"message": "Deployed version ${tasks.extract-version.output.version}",
				},
				DependsOn: []string{"extract-version"},
			},
		},
	}

	resp := apiPost(t, base.URL, "/v1/workflows", wf)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("register: %d", resp.StatusCode)
	}
	resp.Body.Close()

	resp = apiPost(t, base.URL, "/v1/executions", map[string]any{"workflowId": "e2e-deploy"})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("start: %d", resp.StatusCode)
	}
	var started model.Execution
	decodeJSON(t, resp, &started)

	final := pollExecution(t, base.URL, started.ID, 15*time.Second)
	if final.Status != model.ExecutionSucceeded {
		t.Fatalf("execution %s: %s", final.Status, final.Error)
	}
	if final.Tasks["healthcheck"].Status != model.TaskSucceeded {
		t.Fatalf("healthcheck: %+v", final.Tasks["healthcheck"])
	}
	if final.Tasks["extract-version"].Output["version"] != "3.1.0" {
		t.Fatalf("version: %+v", final.Tasks["extract-version"].Output)
	}
	payload, _ := final.Tasks["announce"].Output["payload"].(string)
	if payload == "" || !strings.Contains(payload, "3.1.0") {
		t.Fatalf("announce payload missing version: %s", payload)
	}
}

func TestE2EApprovalFlow(t *testing.T) {
	base, _ := setupE2EServer(t)

	wf := model.Workflow{
		ID:   "e2e-approval",
		Name: "E2E Approval",
		Tasks: []model.TaskSpec{
			{
				ID:     "preflight",
				Type:   "script",
				Config: map[string]any{"command": "echo preflight-ok"},
				Approval: &model.ApprovalSpec{
					Required: true,
					Timeout:  "30s",
				},
			},
			{
				ID:        "deploy",
				Type:      "script",
				Config:    map[string]any{"command": "echo deployed"},
				DependsOn: []string{"preflight"},
			},
		},
	}

	resp := apiPost(t, base.URL, "/v1/workflows", wf)
	resp.Body.Close()

	resp = apiPost(t, base.URL, "/v1/executions", map[string]any{"workflowId": "e2e-approval"})
	var started model.Execution
	decodeJSON(t, resp, &started)

	var waiting model.Execution
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp = apiGet(t, base.URL, "/v1/executions/"+started.ID)
		decodeJSON(t, resp, &waiting)
		if waiting.Tasks["preflight"].Status == model.TaskWaitingApproval {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if waiting.Tasks["preflight"].Status != model.TaskWaitingApproval {
		t.Fatalf("expected waiting_approval, got %s", waiting.Tasks["preflight"].Status)
	}

	token := waiting.Tasks["preflight"].Output["approvalToken"].(string)
	approveURL := fmt.Sprintf("%s/v1/executions/%s/tasks/preflight/approval", base.URL, started.ID)
	body, _ := json.Marshal(model.ApprovalRequest{
		Token: token, Approved: true, Actor: "release-bot@corp.com", Comment: "ship it",
	})
	resp, err := http.Post(approveURL, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("approve: %d", resp.StatusCode)
	}
	resp.Body.Close()

	final := pollExecution(t, base.URL, started.ID, 10*time.Second)
	if final.Status != model.ExecutionSucceeded {
		t.Fatalf("final status %s", final.Status)
	}
	if final.Tasks["deploy"].Output["stdout"] != "deployed" {
		t.Fatalf("deploy output: %+v", final.Tasks["deploy"].Output)
	}
}

func TestE2ECancelExecution(t *testing.T) {
	base, _ := setupE2EServer(t)

	wf := model.Workflow{
		ID:   "e2e-cancel",
		Name: "Cancel",
		Tasks: []model.TaskSpec{
			{ID: "long", Type: "script", Config: map[string]any{"command": "sleep 20"}},
		},
	}
	resp := apiPost(t, base.URL, "/v1/workflows", wf)
	resp.Body.Close()

	resp = apiPost(t, base.URL, "/v1/executions", map[string]any{"workflowId": "e2e-cancel"})
	var started model.Execution
	decodeJSON(t, resp, &started)

	time.Sleep(200 * time.Millisecond)

	cancelURL := fmt.Sprintf("%s/v1/executions/%s/cancel", base.URL, started.ID)
	resp, err := http.Post(cancelURL, "application/json", bytes.NewReader([]byte(`{"gracePeriod":"1s"}`)))
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("cancel: %d", resp.StatusCode)
	}
	resp.Body.Close()

	final := pollExecution(t, base.URL, started.ID, 10*time.Second)
	if final.Status != model.ExecutionCancelled {
		t.Fatalf("expected cancelled, got %s", final.Status)
	}
}

func TestE2EFailurePropagation(t *testing.T) {
	base, _ := setupE2EServer(t)

	wf := model.Workflow{
		ID:   "e2e-fail",
		Name: "Fail",
		Tasks: []model.TaskSpec{
			{ID: "boom", Type: "script", Config: map[string]any{"command": "exit 2", "expectExitCode": float64(0)}},
			{ID: "later", Type: "script", Config: map[string]any{"command": "echo no"}, DependsOn: []string{"boom"}},
		},
	}
	resp := apiPost(t, base.URL, "/v1/workflows", wf)
	resp.Body.Close()

	resp = apiPost(t, base.URL, "/v1/executions", map[string]any{"workflowId": "e2e-fail"})
	var started model.Execution
	decodeJSON(t, resp, &started)

	final := pollExecution(t, base.URL, started.ID, 10*time.Second)
	if final.Status != model.ExecutionFailed {
		t.Fatalf("expected failed, got %s", final.Status)
	}
	if final.Tasks["later"].Status != model.TaskSkippedUpstream {
		t.Fatalf("later: %s", final.Tasks["later"].Status)
	}
}

func TestE2EConditionalBranch(t *testing.T) {
	base, _ := setupE2EServer(t)

	wf := model.Workflow{
		ID:   "e2e-cond",
		Name: "Conditional",
		Tasks: []model.TaskSpec{
			{ID: "setup", Type: "script", Config: map[string]any{"command": "echo go"}},
			{ID: "skip-me", Type: "script", Config: map[string]any{"command": "echo skipped"}, DependsOn: []string{"setup"}, When: "false"},
			{ID: "run-me", Type: "script", Config: map[string]any{"command": "echo ran"}, DependsOn: []string{"setup"}, When: "true"},
		},
	}
	resp := apiPost(t, base.URL, "/v1/workflows", wf)
	resp.Body.Close()

	resp = apiPost(t, base.URL, "/v1/executions", map[string]any{"workflowId": "e2e-cond"})
	var started model.Execution
	decodeJSON(t, resp, &started)

	final := pollExecution(t, base.URL, started.ID, 10*time.Second)
	if final.Tasks["skip-me"].Status != model.TaskSkippedCondition {
		t.Fatalf("skip-me: %s", final.Tasks["skip-me"].Status)
	}
	if final.Tasks["run-me"].Output["stdout"] != "ran" {
		t.Fatalf("run-me: %+v", final.Tasks["run-me"])
	}
}

func TestE2ENotFoundErrors(t *testing.T) {
	base, _ := setupE2EServer(t)

	resp := apiGet(t, base.URL, "/v1/workflows/does-not-exist")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("workflow 404: %d", resp.StatusCode)
	}
	resp.Body.Close()

	resp = apiGet(t, base.URL, "/v1/executions/does-not-exist")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("execution 404: %d", resp.StatusCode)
	}
	resp.Body.Close()

	resp = apiPost(t, base.URL, "/v1/executions", map[string]any{"workflowId": "missing"})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("start missing wf: %d", resp.StatusCode)
	}
	resp.Body.Close()
}

func pollExecution(t *testing.T, base, id string, timeout time.Duration) model.Execution {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp := apiGet(t, base, "/v1/executions/"+id)
		var ex model.Execution
		decodeJSON(t, resp, &ex)
		if ex.Status != model.ExecutionRunning {
			return ex
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("execution %s timed out", id)
	return model.Execution{}
}
