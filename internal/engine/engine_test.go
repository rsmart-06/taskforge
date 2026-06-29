package engine_test

import (
	"context"
	"testing"

	"github.com/rsmart-06/taskforge/internal/engine"
	"github.com/rsmart-06/taskforge/internal/model"
	"github.com/rsmart-06/taskforge/internal/storage"
	"github.com/rsmart-06/taskforge/internal/tasks"
)

func TestValidateWorkflowRejectsCycle(t *testing.T) {
	reg := tasks.DefaultRegistry()
	wf := &model.Workflow{
		ID:   "wf1",
		Name: "cycle",
		Tasks: []model.TaskSpec{
			{ID: "a", Type: "script", Config: map[string]any{"command": "true"}, DependsOn: []string{"b"}},
			{ID: "b", Type: "script", Config: map[string]any{"command": "true"}, DependsOn: []string{"a"}},
		},
	}
	errs := engine.ValidateWorkflow(wf, reg)
	if len(errs) == 0 {
		t.Fatal("expected cycle validation error")
	}
}

func TestValidateWorkflowRejectsUnknownType(t *testing.T) {
	reg := tasks.DefaultRegistry()
	wf := &model.Workflow{
		ID:   "wf2",
		Name: "unknown",
		Tasks: []model.TaskSpec{
			{ID: "a", Type: "nonexistent", Config: map[string]any{}},
		},
	}
	errs := engine.ValidateWorkflow(wf, reg)
	if len(errs) == 0 {
		t.Fatal("expected unknown type error")
	}
}

func TestExecutionLinearDAG(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "linear",
		Name: "linear",
		Tasks: []model.TaskSpec{
			{ID: "first", Type: "script", Config: map[string]any{"command": "echo step1"}},
			{ID: "second", Type: "script", Config: map[string]any{"command": "echo ${tasks.first.output.stdout}"}, DependsOn: []string{"first"}},
		},
	}
	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}

	ex, err := eng.StartExecution("linear", nil)
	if err != nil {
		t.Fatal(err)
	}

	waitDone(t, eng, ex.ID)

	final, err := eng.GetExecution(ex.ID)
	if err != nil {
		t.Fatal(err)
	}
	if final.Status != model.ExecutionSucceeded {
		t.Fatalf("expected succeeded, got %s (%s)", final.Status, final.Error)
	}
	if final.Tasks["first"].Status != model.TaskSucceeded {
		t.Fatalf("first task failed: %+v", final.Tasks["first"])
	}
	if final.Tasks["second"].Status != model.TaskSucceeded {
		t.Fatalf("second task failed: %+v", final.Tasks["second"])
	}
}

func TestConditionalSkip(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "cond",
		Name: "cond",
		Tasks: []model.TaskSpec{
			{ID: "setup", Type: "script", Config: map[string]any{"command": "echo ok"}},
			{ID: "optional", Type: "script", Config: map[string]any{"command": "echo skip"}, DependsOn: []string{"setup"}, When: "false"},
		},
	}
	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	ex, _ := eng.StartExecution("cond", nil)
	waitDone(t, eng, ex.ID)
	final, _ := eng.GetExecution(ex.ID)
	if final.Tasks["optional"].Status != model.TaskSkippedCondition {
		t.Fatalf("expected skipped_condition, got %s", final.Tasks["optional"].Status)
	}
}

func TestUpstreamFailureSkipsDownstream(t *testing.T) {
	reg := tasks.DefaultRegistry()
	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "fail-chain",
		Name: "fail",
		Tasks: []model.TaskSpec{
			{ID: "fail", Type: "script", Config: map[string]any{"command": "exit 1", "expectExitCode": float64(0)}},
			{ID: "after", Type: "script", Config: map[string]any{"command": "echo nope"}, DependsOn: []string{"fail"}},
		},
	}
	_ = eng.RegisterWorkflow(wf)
	ex, _ := eng.StartExecution("fail-chain", nil)
	waitDone(t, eng, ex.ID)
	final, _ := eng.GetExecution(ex.ID)
	if final.Status != model.ExecutionFailed {
		t.Fatalf("expected failed execution, got %s", final.Status)
	}
	if final.Tasks["after"].Status != model.TaskSkippedUpstream {
		t.Fatalf("expected skipped_upstream, got %s", final.Tasks["after"].Status)
	}
}

func TestExtensibilityWithoutEngineChanges(t *testing.T) {
	reg := tasks.NewRegistry()
	reg.Register(tasks.NewScriptTask())
	reg.Register(&echoTask{})

	store := storage.NewStore()
	eng := engine.New(reg, store)

	wf := &model.Workflow{
		ID:   "ext",
		Name: "ext",
		Tasks: []model.TaskSpec{
			{ID: "echo", Type: "echo", Config: map[string]any{"text": "hello extensibility"}},
		},
	}
	if err := eng.RegisterWorkflow(wf); err != nil {
		t.Fatal(err)
	}
	ex, _ := eng.StartExecution("ext", nil)
	waitDone(t, eng, ex.ID)
	final, _ := eng.GetExecution(ex.ID)
	if final.Tasks["echo"].Output["text"] != "hello extensibility" {
		t.Fatalf("unexpected output: %+v", final.Tasks["echo"].Output)
	}
}

type echoTask struct{}

func (e *echoTask) Type() string { return "echo" }

func (e *echoTask) Validate(config map[string]any) []model.ValidationError {
	if _, ok := config["text"]; !ok {
		return []model.ValidationError{{Field: "text", Message: "required"}}
	}
	return nil
}

func (e *echoTask) Execute(ctx context.Context, input tasks.Input) (tasks.Output, error) {
	_ = ctx
	return tasks.Output{Data: map[string]any{"text": input.Config["text"]}}, nil
}
