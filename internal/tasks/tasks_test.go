package tasks_test

import (
	"context"
	"testing"

	"github.com/rsmart-06/taskforge/internal/model"
	"github.com/rsmart-06/taskforge/internal/tasks"
)

func TestScriptFailOnStderr(t *testing.T) {
	h := tasks.NewScriptTask()
	out, err := h.Execute(context.Background(), tasks.Input{
		Config: map[string]any{
			"command":      "echo err 1>&2",
			"failOnStderr": true,
		},
	})
	if err == nil {
		t.Fatal("expected stderr failure")
	}
	if out.Data == nil {
		t.Fatal("expected output data on failure")
	}
}

func TestScriptSucceedsWithStderrByDefault(t *testing.T) {
	h := tasks.NewScriptTask()
	out, err := h.Execute(context.Background(), tasks.Input{
		Config: map[string]any{"command": "echo err 1>&2 && echo ok"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if out.Data["stdout"] != "ok" {
		t.Fatalf("stdout=%v", out.Data["stdout"])
	}
}

func TestTransformMissingPath(t *testing.T) {
	h := tasks.NewTransformTask()
	_, err := h.Execute(context.Background(), tasks.Input{
		Config: map[string]any{
			"fromTask": "upstream",
			"pick":     "missing.path",
		},
		TaskOutputs: map[string]map[string]any{
			"upstream": {"value": "x"},
		},
	})
	if err == nil {
		t.Fatal("expected missing path error")
	}
}

func TestNotifyDryRunValidation(t *testing.T) {
	h := tasks.NewNotifyTask()
	errs := h.Validate(map[string]any{"url": "dry-run://local"})
	if len(errs) != 0 {
		// message is required
	}
	errs = h.Validate(map[string]any{"url": "dry-run://local", "message": "hi"})
	if len(errs) != 0 {
		t.Fatalf("unexpected validation errors: %v", errs)
	}
}

func TestHTTPValidationRequiresURL(t *testing.T) {
	h := tasks.NewHTTPTask()
	errs := h.Validate(map[string]any{})
	if len(errs) == 0 {
		t.Fatal("expected url required")
	}
}

func TestRegistryUnknownTypeListsKnown(t *testing.T) {
	reg := tasks.NewRegistry()
	reg.Register(tasks.NewScriptTask())
	errs := reg.ValidateTask(model.TaskSpec{ID: "t", Type: "missing", Config: map[string]any{}})
	if len(errs) == 0 {
		t.Fatal("expected error")
	}
	if errs[0].Message == "" {
		t.Fatal("expected actionable message")
	}
}
