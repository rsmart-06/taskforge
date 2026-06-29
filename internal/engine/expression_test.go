package engine_test

import (
	"testing"

	"github.com/rsmart-06/taskforge/internal/engine"
	"github.com/rsmart-06/taskforge/internal/model"
)

func TestResolveReferences(t *testing.T) {
	state := map[string]any{"env": "prod"}
	outputs := map[string]map[string]any{
		"fetch": {"json": map[string]any{"version": "1.2.3"}},
	}
	s, missing := engine.ResolveString("deploy-${state.env}-v${tasks.fetch.output.json.version}", state, outputs)
	if len(missing) > 0 {
		t.Fatalf("unexpected missing: %v", missing)
	}
	if s != "deploy-prod-v1.2.3" {
		t.Fatalf("got %q", s)
	}
}

func TestEvalConditionTaskStatus(t *testing.T) {
	statuses := map[string]model.TaskStatus{"health": model.TaskSucceeded}
	ok, err := engine.EvalCondition("tasks.health.status == 'succeeded'", nil, nil, statuses)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("expected true")
	}
}

func TestEvalConditionFalse(t *testing.T) {
	ok, err := engine.EvalCondition("false", nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatal("expected false")
	}
}
