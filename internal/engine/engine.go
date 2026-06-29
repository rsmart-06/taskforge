package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rsmart-06/taskforge/internal/model"
	"github.com/rsmart-06/taskforge/internal/storage"
	"github.com/rsmart-06/taskforge/internal/tasks"
)

type approvalResult struct {
	approved bool
	comment  string
	actor    string
}

type Engine struct {
	registry *tasks.Registry
	store    *storage.Store

	mu               sync.Mutex
	running          map[string]*runContext
	pendingApprovals map[string]chan approvalResult
}

type runContext struct {
	cancel     context.CancelFunc
	forceStop  context.CancelFunc
	graceTimer *time.Timer
}

func New(reg *tasks.Registry, store *storage.Store) *Engine {
	return &Engine{
		registry:         reg,
		store:            store,
		running:          make(map[string]*runContext),
		pendingApprovals: make(map[string]chan approvalResult),
	}
}

func (e *Engine) RegisterWorkflow(wf *model.Workflow) error {
	if errs := ValidateWorkflow(wf, e.registry); len(errs) > 0 {
		return model.ValidationErrors(errs)
	}
	return e.store.SaveWorkflow(wf)
}

func (e *Engine) GetWorkflow(id string) (*model.Workflow, error) {
	return e.store.GetWorkflow(id)
}

func (e *Engine) StartExecution(workflowID string, initialState map[string]any) (*model.Execution, error) {
	wf, err := e.store.GetWorkflow(workflowID)
	if err != nil {
		return nil, err
	}

	ex := &model.Execution{
		ID:         uuid.NewString(),
		WorkflowID: workflowID,
		Status:     model.ExecutionRunning,
		State:      cloneMap(initialState),
		Tasks:      make(map[string]model.TaskExecution, len(wf.Tasks)),
		StartedAt:  time.Now().UTC(),
	}
	for _, t := range wf.Tasks {
		ex.Tasks[t.ID] = model.TaskExecution{
			ID:     t.ID,
			Type:   t.Type,
			Status: model.TaskPending,
		}
	}
	e.store.SaveExecution(ex)

	ctx, cancel := context.WithCancel(context.Background())
	e.mu.Lock()
	e.running[ex.ID] = &runContext{cancel: cancel}
	e.mu.Unlock()

	go e.run(ctx, wf, ex.ID)
	snapshot, err := e.store.GetExecution(ex.ID)
	if err != nil {
		return ex, nil
	}
	return snapshot, nil
}

func (e *Engine) GetExecution(id string) (*model.Execution, error) {
	return e.store.GetExecution(id)
}

func (e *Engine) CancelExecution(id string, grace time.Duration) error {
	e.mu.Lock()
	rc, ok := e.running[id]
	e.mu.Unlock()
	if !ok {
		ex, err := e.store.GetExecution(id)
		if err != nil {
			return err
		}
		if ex.Status != model.ExecutionRunning {
			return fmt.Errorf("execution is %s, cannot cancel", ex.Status)
		}
		return errors.New("execution not tracked as running")
	}

	rc.cancel()
	if grace <= 0 {
		grace = 5 * time.Second
	}
	_, forceCancel := context.WithCancel(context.Background())
	rc.forceStop = forceCancel
	rc.graceTimer = time.AfterFunc(grace, forceCancel)

	return nil
}

func (e *Engine) ResolveApproval(executionID, taskID string, req model.ApprovalRequest) error {
	if req.Token == "" {
		return errors.New("approval token is required")
	}
	if req.Actor == "" {
		return errors.New("approval actor is required")
	}

	ex, err := e.store.GetExecution(executionID)
	if err != nil {
		return err
	}
	te, ok := ex.Tasks[taskID]
	if !ok || te.Status != model.TaskWaitingApproval {
		return fmt.Errorf("task %s is not waiting for approval", taskID)
	}
	storedToken, _ := te.Output["approvalToken"].(string)
	if storedToken != req.Token {
		return errors.New("invalid approval token")
	}

	e.mu.Lock()
	ch, ok := e.pendingApprovals[approvalKey(executionID, taskID)]
	e.mu.Unlock()
	if !ok {
		return fmt.Errorf("task %s is not waiting for approval", taskID)
	}

	select {
	case ch <- approvalResult{approved: req.Approved, comment: req.Comment, actor: req.Actor}:
		return nil
	default:
		return errors.New("approval already resolved")
	}
}

func approvalKey(executionID, taskID string) string {
	return executionID + ":" + taskID
}

func (e *Engine) registerApprovalWait(executionID, taskID string) chan approvalResult {
	ch := make(chan approvalResult, 1)
	e.mu.Lock()
	e.pendingApprovals[approvalKey(executionID, taskID)] = ch
	e.mu.Unlock()
	return ch
}

func (e *Engine) unregisterApprovalWait(executionID, taskID string) {
	e.mu.Lock()
	delete(e.pendingApprovals, approvalKey(executionID, taskID))
	e.mu.Unlock()
}

func (e *Engine) run(ctx context.Context, wf *model.Workflow, executionID string) {
	defer func() {
		e.mu.Lock()
		delete(e.running, executionID)
		e.mu.Unlock()
	}()

	specByID := make(map[string]model.TaskSpec, len(wf.Tasks))
	inDegree := make(map[string]int, len(wf.Tasks))
	dependents := make(map[string][]string)
	for _, t := range wf.Tasks {
		specByID[t.ID] = t
		inDegree[t.ID] = len(t.DependsOn)
		for _, dep := range t.DependsOn {
			dependents[dep] = append(dependents[dep], t.ID)
		}
	}

	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	var degreeMu sync.Mutex

	var runTask func(string)
	runTask = func(taskID string) {
		defer wg.Done()
		sem <- struct{}{}
		defer func() { <-sem }()
		e.executeTask(ctx, executionID, specByID[taskID], dependents, inDegree, &degreeMu, &wg, runTask)
	}

	degreeMu.Lock()
	starters := make([]string, 0)
	for id, deg := range inDegree {
		if deg == 0 {
			starters = append(starters, id)
		}
	}
	degreeMu.Unlock()
	for _, id := range starters {
		wg.Add(1)
		go runTask(id)
	}

	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()

	select {
	case <-ctx.Done():
		e.finalizeExecution(executionID, model.ExecutionCancelled, "cancelled by caller")
		return
	case <-finished:
	}

	e.finalizeExecutionFromTasks(executionID)
}

func (e *Engine) executeTask(
	ctx context.Context,
	executionID string,
	spec model.TaskSpec,
	dependents map[string][]string,
	inDegree map[string]int,
	degreeMu *sync.Mutex,
	wg *sync.WaitGroup,
	runTask func(string),
) {
	if e.checkUpstreamFailure(executionID, spec) {
		e.setTaskStatus(executionID, spec.ID, model.TaskSkippedUpstream, "", "upstream task failed")
		e.scheduleDependents(spec.ID, dependents, inDegree, degreeMu, wg, runTask)
		return
	}

	ex, _ := e.store.GetExecution(executionID)
	ok, err := EvalCondition(spec.When, ex.State, collectOutputs(ex), collectStatuses(ex))
	if err != nil {
		e.failTask(executionID, spec.ID, err.Error())
		e.scheduleDependents(spec.ID, dependents, inDegree, degreeMu, wg, runTask)
		return
	}
	if !ok {
		e.setTaskStatus(executionID, spec.ID, model.TaskSkippedCondition, "", "condition evaluated to false")
		e.scheduleDependents(spec.ID, dependents, inDegree, degreeMu, wg, runTask)
		return
	}

	handler, ok := e.registry.Get(spec.Type)
	if !ok {
		e.failTask(executionID, spec.ID, "unknown task type")
		e.scheduleDependents(spec.ID, dependents, inDegree, degreeMu, wg, runTask)
		return
	}

	if spec.Approval != nil && spec.Approval.Required {
		if err := e.waitForApproval(ctx, executionID, spec, dependents, inDegree, degreeMu, wg, runTask); err != nil {
			if ctx.Err() != nil {
				e.setTaskStatus(executionID, spec.ID, model.TaskCancelled, err.Error(), "cancelled")
			} else if errors.Is(err, errApprovalSkipped) {
				e.scheduleDependents(spec.ID, dependents, inDegree, degreeMu, wg, runTask)
			} else {
				e.failTask(executionID, spec.ID, err.Error())
				e.scheduleDependents(spec.ID, dependents, inDegree, degreeMu, wg, runTask)
			}
			return
		}
	}

	maxAttempts := 1
	backoffSec := 1
	if spec.Retry != nil && spec.Retry.MaxAttempts > 0 {
		maxAttempts = spec.Retry.MaxAttempts
	}
	if spec.Retry != nil && spec.Retry.Backoff != "" {
		if d, err := parseDuration(spec.Retry.Backoff, 1); err == nil {
			backoffSec = d
		}
	}

	timeoutSec := 300
	if spec.Timeout != "" {
		if d, err := parseDuration(spec.Timeout, 300); err == nil {
			timeoutSec = d
		}
	}

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		e.store.UpdateExecution(executionID, func(ex *model.Execution) {
			te := ex.Tasks[spec.ID]
			te.Status = model.TaskRunning
			te.Attempts = attempt
			now := time.Now().UTC()
			te.StartedAt = &now
			te.Error = ""
			ex.Tasks[spec.ID] = te
		})

		taskCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutSec)*time.Second)
		output, err := e.runHandler(taskCtx, handler, spec, executionID)
		cancel()

		if err == nil {
			e.succeedTask(executionID, spec.ID, output)
			e.scheduleDependents(spec.ID, dependents, inDegree, degreeMu, wg, runTask)
			return
		}

		retryable := errors.As(err, &tasks.RetryableError{})
		if !retryable || attempt == maxAttempts {
			e.failTask(executionID, spec.ID, err.Error())
			e.scheduleDependents(spec.ID, dependents, inDegree, degreeMu, wg, runTask)
			return
		}

		select {
		case <-ctx.Done():
			e.setTaskStatus(executionID, spec.ID, model.TaskCancelled, err.Error(), "cancelled during retry")
			return
		case <-time.After(time.Duration(backoffSec) * time.Second):
		}
	}
}

var errApprovalSkipped = errors.New("approval skipped on timeout")

func (e *Engine) runHandler(ctx context.Context, handler tasks.Handler, spec model.TaskSpec, executionID string) (map[string]any, error) {
	ex, err := e.store.GetExecution(executionID)
	if err != nil {
		return nil, err
	}
	outputs := collectOutputs(ex)
	resolved, missing := ResolveValue(cloneMap(spec.Config), ex.State, outputs)
	if len(missing) > 0 {
		return nil, fmt.Errorf("unresolved references: %v", missing)
	}
	cfg, ok := resolved.(map[string]any)
	if !ok {
		return nil, errors.New("resolved config is not an object")
	}

	out, err := handler.Execute(ctx, tasks.Input{
		Config:      cfg,
		State:       ex.State,
		TaskOutputs: outputs,
	})
	if err != nil {
		return nil, err
	}
	if out.Data == nil {
		out.Data = map[string]any{}
	}
	return out.Data, nil
}

func (e *Engine) waitForApproval(
	ctx context.Context,
	executionID string,
	spec model.TaskSpec,
	dependents map[string][]string,
	inDegree map[string]int,
	degreeMu *sync.Mutex,
	wg *sync.WaitGroup,
	runTask func(string),
) error {
	token := uuid.NewString()
	e.store.UpdateExecution(executionID, func(ex *model.Execution) {
		te := ex.Tasks[spec.ID]
		te.Status = model.TaskWaitingApproval
		te.Output = map[string]any{
			"approvalToken": token,
			"message":       fmt.Sprintf("Task %s requires approval", spec.ID),
		}
		ex.Tasks[spec.ID] = te
	})

	ch := e.registerApprovalWait(executionID, spec.ID)
	defer e.unregisterApprovalWait(executionID, spec.ID)

	timeoutSec := 3600
	onTimeout := "fail"
	if spec.Approval.Timeout != "" {
		if d, err := parseDuration(spec.Approval.Timeout, 3600); err == nil {
			timeoutSec = d
		}
	}
	if spec.Approval.OnTimeout != "" {
		onTimeout = spec.Approval.OnTimeout
	}

	timer := time.NewTimer(time.Duration(timeoutSec) * time.Second)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		if onTimeout == "skip" {
			e.setTaskStatus(executionID, spec.ID, model.TaskSkippedCondition, "", "approval timed out")
			return errApprovalSkipped
		}
		return fmt.Errorf("approval timed out after %ds", timeoutSec)
	case res := <-ch:
		if !res.approved {
			return errors.New("approval denied")
		}
		e.store.UpdateExecution(executionID, func(ex *model.Execution) {
			te := ex.Tasks[spec.ID]
			if te.Output == nil {
				te.Output = map[string]any{}
			}
			te.Output["approvedBy"] = res.actor
			te.Output["approvalComment"] = res.comment
			ex.Tasks[spec.ID] = te
		})
		return nil
	}
}

func (e *Engine) checkUpstreamFailure(executionID string, spec model.TaskSpec) bool {
	ex, err := e.store.GetExecution(executionID)
	if err != nil {
		return true
	}
	for _, dep := range spec.DependsOn {
		st := ex.Tasks[dep].Status
		if st == model.TaskFailed || st == model.TaskCancelled {
			return true
		}
	}
	return false
}

func (e *Engine) scheduleDependents(taskID string, dependents map[string][]string, inDegree map[string]int, degreeMu *sync.Mutex, wg *sync.WaitGroup, runTask func(string)) {
	degreeMu.Lock()
	defer degreeMu.Unlock()
	for _, depID := range dependents[taskID] {
		inDegree[depID]--
		if inDegree[depID] == 0 {
			wg.Add(1)
			go runTask(depID)
		}
	}
}

func (e *Engine) setTaskStatus(executionID, taskID string, status model.TaskStatus, errMsg, skipReason string) {
	e.store.UpdateExecution(executionID, func(ex *model.Execution) {
		te := ex.Tasks[taskID]
		te.Status = status
		te.Error = errMsg
		te.SkipReason = skipReason
		now := time.Now().UTC()
		te.FinishedAt = &now
		ex.Tasks[taskID] = te
	})
}

func (e *Engine) succeedTask(executionID, taskID string, output map[string]any) {
	e.store.UpdateExecution(executionID, func(ex *model.Execution) {
		te := ex.Tasks[taskID]
		te.Status = model.TaskSucceeded
		if te.Output == nil {
			te.Output = make(map[string]any, len(output))
		}
		for k, v := range output {
			te.Output[k] = v
		}
		now := time.Now().UTC()
		te.FinishedAt = &now
		ex.Tasks[taskID] = te
		if te.Output != nil {
			for k, v := range te.Output {
				if len(k) > 0 && k[0] == '_' {
					continue
				}
				if k == "approvalToken" {
					continue
				}
				ex.State["tasks."+taskID+"."+k] = v
			}
		}
	})
}

func (e *Engine) failTask(executionID, taskID, errMsg string) {
	e.setTaskStatus(executionID, taskID, model.TaskFailed, errMsg, "")
}

func (e *Engine) finalizeExecution(executionID string, status model.ExecutionStatus, errMsg string) {
	e.store.UpdateExecution(executionID, func(ex *model.Execution) {
		ex.Status = status
		ex.Error = errMsg
		now := time.Now().UTC()
		ex.FinishedAt = &now
	})
}

func (e *Engine) finalizeExecutionFromTasks(executionID string) {
	ex, err := e.store.GetExecution(executionID)
	if err != nil {
		return
	}
	status := model.ExecutionSucceeded
	errMsg := ""
	for _, te := range ex.Tasks {
		switch te.Status {
		case model.TaskFailed:
			status = model.ExecutionFailed
			errMsg = te.Error
		case model.TaskCancelled:
			status = model.ExecutionCancelled
		case model.TaskPending, model.TaskRunning, model.TaskWaitingApproval:
			status = model.ExecutionFailed
			errMsg = "execution ended with incomplete tasks"
		}
		if status != model.ExecutionSucceeded {
			break
		}
	}
	e.finalizeExecution(executionID, status, errMsg)
}

func collectOutputs(ex *model.Execution) map[string]map[string]any {
	out := make(map[string]map[string]any, len(ex.Tasks))
	for id, te := range ex.Tasks {
		if te.Output != nil {
			out[id] = te.Output
		}
	}
	return out
}

func collectStatuses(ex *model.Execution) map[string]model.TaskStatus {
	st := make(map[string]model.TaskStatus, len(ex.Tasks))
	for id, te := range ex.Tasks {
		st[id] = te.Status
	}
	return st
}

func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return make(map[string]any)
	}
	cp := make(map[string]any, len(m))
	for k, v := range m {
		cp[k] = v
	}
	return cp
}
