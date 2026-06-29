package storage

import (
	"errors"
	"sync"
	"time"

	"github.com/rsmart-06/taskforge/internal/model"
)

var (
	ErrNotFound      = errors.New("not found")
	ErrAlreadyExists = errors.New("already exists")
)

type Store struct {
	mu         sync.RWMutex
	workflows  map[string]*model.Workflow
	executions map[string]*model.Execution
}

func NewStore() *Store {
	return &Store{
		workflows:  make(map[string]*model.Workflow),
		executions: make(map[string]*model.Execution),
	}
}

func (s *Store) SaveWorkflow(wf *model.Workflow) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.workflows[wf.ID]; ok {
		return ErrAlreadyExists
	}
	cp := cloneWorkflow(wf)
	cp.CreatedAt = time.Now().UTC()
	s.workflows[wf.ID] = cp
	return nil
}

func (s *Store) GetWorkflow(id string) (*model.Workflow, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	wf, ok := s.workflows[id]
	if !ok {
		return nil, ErrNotFound
	}
	return cloneWorkflow(wf), nil
}

func (s *Store) SaveExecution(ex *model.Execution) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.executions[ex.ID] = cloneExecution(ex)
}

func (s *Store) GetExecution(id string) (*model.Execution, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ex, ok := s.executions[id]
	if !ok {
		return nil, ErrNotFound
	}
	return cloneExecution(ex), nil
}

func (s *Store) UpdateExecution(id string, fn func(*model.Execution)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ex, ok := s.executions[id]
	if !ok {
		return ErrNotFound
	}
	fn(ex)
	return nil
}

func cloneWorkflow(wf *model.Workflow) *model.Workflow {
	if wf == nil {
		return nil
	}
	cp := *wf
	cp.Tasks = make([]model.TaskSpec, len(wf.Tasks))
	for i, t := range wf.Tasks {
		cp.Tasks[i] = t
		cp.Tasks[i].Config = cloneMap(t.Config)
		cp.Tasks[i].DependsOn = append([]string(nil), t.DependsOn...)
		if t.Retry != nil {
			r := *t.Retry
			cp.Tasks[i].Retry = &r
		}
		if t.Approval != nil {
			a := *t.Approval
			cp.Tasks[i].Approval = &a
		}
	}
	return &cp
}

func cloneExecution(ex *model.Execution) *model.Execution {
	if ex == nil {
		return nil
	}
	cp := *ex
	cp.State = cloneMap(ex.State)
	cp.Tasks = make(map[string]model.TaskExecution, len(ex.Tasks))
	for id, te := range ex.Tasks {
		cp.Tasks[id] = cloneTaskExecution(te)
	}
	return &cp
}

func cloneTaskExecution(te model.TaskExecution) model.TaskExecution {
	cp := te
	if te.Output != nil {
		cp.Output = cloneMap(te.Output)
	}
	if te.StartedAt != nil {
		t := *te.StartedAt
		cp.StartedAt = &t
	}
	if te.FinishedAt != nil {
		t := *te.FinishedAt
		cp.FinishedAt = &t
	}
	return cp
}

func cloneMap(src map[string]any) map[string]any {
	if src == nil {
		return nil
	}
	dst := make(map[string]any, len(src))
	for k, v := range src {
		dst[k] = cloneAny(v)
	}
	return dst
}

func cloneAny(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return cloneMap(x)
	case []any:
		out := make([]any, len(x))
		for i, item := range x {
			out[i] = cloneAny(item)
		}
		return out
	default:
		return v
	}
}
