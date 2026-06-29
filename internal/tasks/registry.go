package tasks

import (
	"fmt"
	"sync"

	"github.com/rsmart-06/taskforge/internal/model"
)

type Registry struct {
	mu       sync.RWMutex
	handlers map[string]Handler
}

func NewRegistry() *Registry {
	return &Registry{handlers: make(map[string]Handler)}
}

func (r *Registry) Register(h Handler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handlers[h.Type()] = h
}

func (r *Registry) Get(taskType string) (Handler, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	h, ok := r.handlers[taskType]
	return h, ok
}

func (r *Registry) KnownTypes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	types := make([]string, 0, len(r.handlers))
	for t := range r.handlers {
		types = append(types, t)
	}
	return types
}

func (r *Registry) ValidateTask(spec model.TaskSpec) []model.ValidationError {
	h, ok := r.Get(spec.Type)
	if !ok {
		return []model.ValidationError{{
			Field:   fmt.Sprintf("tasks[%s].type", spec.ID),
			Message: fmt.Sprintf("unknown task type %q; known types: %v", spec.Type, r.KnownTypes()),
		}}
	}
	if spec.ID == "" {
		return []model.ValidationError{{Field: "tasks[].id", Message: "task id is required"}}
	}
	errs := h.Validate(spec.Config)
	for i := range errs {
		if errs[i].Field == "" {
			errs[i].Field = fmt.Sprintf("tasks[%s].config", spec.ID)
		}
	}
	return errs
}
