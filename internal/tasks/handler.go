package tasks

import (
	"context"

	"github.com/rsmart-06/taskforge/internal/model"
)

// Handler executes a single task type. New task types implement this interface
// and register with Registry — the engine never imports concrete handlers.
type Handler interface {
	Type() string
	Validate(config map[string]any) []model.ValidationError
	Execute(ctx context.Context, input Input) (Output, error)
}

type Input struct {
	Config    map[string]any
	State     map[string]any
	TaskOutputs map[string]map[string]any
}

type Output struct {
	Data map[string]any
}

// RetryableError marks a failure that should trigger a retry.
type RetryableError struct {
	Err error
}

func (e RetryableError) Error() string { return e.Err.Error() }
func (e RetryableError) Unwrap() error { return e.Err }

func Retryable(err error) error {
	if err == nil {
		return nil
	}
	return RetryableError{Err: err}
}
