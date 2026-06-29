package tasks

import (
	"context"
	"fmt"

	"github.com/rsmart-06/taskforge/internal/model"
)

// TransformTask extracts and reshapes upstream task outputs for downstream consumption.
// Common in DevOps pipelines when normalizing API responses before deployment steps.
type TransformTask struct{}

func NewTransformTask() *TransformTask { return &TransformTask{} }

func (t *TransformTask) Type() string { return "transform" }

func (t *TransformTask) Validate(config map[string]any) []model.ValidationError {
	if _, ok := config["fromTask"]; !ok {
		return []model.ValidationError{{Field: "fromTask", Message: "fromTask is required"}}
	}
	if _, ok := config["pick"]; !ok {
		return []model.ValidationError{{Field: "pick", Message: "pick is required (dot-path into task output)"}}
	}
	return nil
}

func (t *TransformTask) Execute(ctx context.Context, input Input) (Output, error) {
	_ = ctx
	fromTask, _ := input.Config["fromTask"].(string)
	pick, _ := input.Config["pick"].(string)
	as, _ := input.Config["as"].(string)

	out, ok := input.TaskOutputs[fromTask]
	if !ok {
		return Output{}, fmt.Errorf("task %q has no output yet", fromTask)
	}

	val, ok := walkPath(out, pick)
	if !ok {
		return Output{}, fmt.Errorf("path %q not found in task %q output", pick, fromTask)
	}

	key := "value"
	if as != "" {
		key = as
	}
	return Output{Data: map[string]any{key: val, "sourceTask": fromTask, "path": pick}}, nil
}

func walkPath(cur map[string]any, path string) (any, bool) {
	parts := splitPath(path)
	var val any = cur
	for _, p := range parts {
		m, ok := val.(map[string]any)
		if !ok {
			return nil, false
		}
		val, ok = m[p]
		if !ok {
			return nil, false
		}
	}
	return val, true
}

func splitPath(path string) []string {
	var parts []string
	cur := ""
	for _, ch := range path {
		if ch == '.' {
			if cur != "" {
				parts = append(parts, cur)
				cur = ""
			}
		} else {
			cur += string(ch)
		}
	}
	if cur != "" {
		parts = append(parts, cur)
	}
	return parts
}

var _ Handler = (*TransformTask)(nil)
