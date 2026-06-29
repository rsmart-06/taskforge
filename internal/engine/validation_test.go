package engine_test

import (
	"testing"

	"github.com/rsmart-06/taskforge/internal/engine"
	"github.com/rsmart-06/taskforge/internal/model"
	"github.com/rsmart-06/taskforge/internal/tasks"
)

func TestValidateWorkflowRejectsDanglingDependency(t *testing.T) {
	reg := tasks.DefaultRegistry()
	wf := &model.Workflow{
		ID:   "dangle",
		Name: "dangle",
		Tasks: []model.TaskSpec{
			{ID: "a", Type: "script", Config: map[string]any{"command": "true"}, DependsOn: []string{"ghost"}},
		},
	}
	errs := engine.ValidateWorkflow(wf, reg)
	if len(errs) == 0 {
		t.Fatal("expected dangling dependency error")
	}
}

func TestValidateWorkflowRejectsSelfDependency(t *testing.T) {
	reg := tasks.DefaultRegistry()
	wf := &model.Workflow{
		ID:   "self",
		Name: "self",
		Tasks: []model.TaskSpec{
			{ID: "a", Type: "script", Config: map[string]any{"command": "true"}, DependsOn: []string{"a"}},
		},
	}
	errs := engine.ValidateWorkflow(wf, reg)
	if len(errs) == 0 {
		t.Fatal("expected self-dependency error")
	}
}

func TestValidateWorkflowRejectsDuplicateIDs(t *testing.T) {
	reg := tasks.DefaultRegistry()
	wf := &model.Workflow{
		ID:   "dup",
		Name: "dup",
		Tasks: []model.TaskSpec{
			{ID: "a", Type: "script", Config: map[string]any{"command": "true"}},
			{ID: "a", Type: "script", Config: map[string]any{"command": "true"}},
		},
	}
	errs := engine.ValidateWorkflow(wf, reg)
	if len(errs) == 0 {
		t.Fatal("expected duplicate id error")
	}
}

func TestValidateWorkflowRejectsMissingScriptCommand(t *testing.T) {
	reg := tasks.DefaultRegistry()
	wf := &model.Workflow{
		ID:   "bad-script",
		Name: "bad",
		Tasks: []model.TaskSpec{
			{ID: "a", Type: "script", Config: map[string]any{}},
		},
	}
	errs := engine.ValidateWorkflow(wf, reg)
	if len(errs) == 0 {
		t.Fatal("expected script validation error")
	}
}
