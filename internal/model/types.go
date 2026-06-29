package model

import "time"

type Workflow struct {
	ID          string     `json:"id"`
	Name        string     `json:"name"`
	Description string     `json:"description,omitempty"`
	Tasks       []TaskSpec `json:"tasks"`
	CreatedAt   time.Time  `json:"createdAt"`
}

type TaskSpec struct {
	ID        string         `json:"id"`
	Type      string         `json:"type"`
	Config    map[string]any `json:"config"`
	DependsOn []string       `json:"dependsOn,omitempty"`
	When      string         `json:"when,omitempty"`
	Retry     *RetryPolicy   `json:"retry,omitempty"`
	Timeout   string         `json:"timeout,omitempty"`
	Approval  *ApprovalSpec  `json:"approval,omitempty"`
}

type RetryPolicy struct {
	MaxAttempts int    `json:"maxAttempts"`
	Backoff     string `json:"backoff,omitempty"`
}

type ApprovalSpec struct {
	Required  bool   `json:"required"`
	Timeout   string `json:"timeout,omitempty"`
	OnTimeout string `json:"onTimeout,omitempty"` // fail | skip
}

type ExecutionStatus string

const (
	ExecutionPending   ExecutionStatus = "pending"
	ExecutionRunning   ExecutionStatus = "running"
	ExecutionSucceeded ExecutionStatus = "succeeded"
	ExecutionFailed    ExecutionStatus = "failed"
	ExecutionCancelled ExecutionStatus = "cancelled"
)

type TaskStatus string

const (
	TaskPending          TaskStatus = "pending"
	TaskRunning          TaskStatus = "running"
	TaskSucceeded        TaskStatus = "succeeded"
	TaskFailed           TaskStatus = "failed"
	TaskSkippedCondition TaskStatus = "skipped_condition"
	TaskSkippedUpstream  TaskStatus = "skipped_upstream"
	TaskWaitingApproval  TaskStatus = "waiting_approval"
	TaskCancelled        TaskStatus = "cancelled"
)

type Execution struct {
	ID         string                     `json:"id"`
	WorkflowID string                     `json:"workflowId"`
	Status     ExecutionStatus            `json:"status"`
	State      map[string]any             `json:"state"`
	Tasks      map[string]TaskExecution   `json:"tasks"`
	StartedAt  time.Time                  `json:"startedAt"`
	FinishedAt *time.Time                 `json:"finishedAt,omitempty"`
	Error      string                     `json:"error,omitempty"`
}

type TaskExecution struct {
	ID          string         `json:"id"`
	Type        string         `json:"type"`
	Status      TaskStatus     `json:"status"`
	Attempts    int            `json:"attempts"`
	Output      map[string]any `json:"output,omitempty"`
	Error       string         `json:"error,omitempty"`
	StartedAt   *time.Time     `json:"startedAt,omitempty"`
	FinishedAt  *time.Time     `json:"finishedAt,omitempty"`
	SkipReason  string         `json:"skipReason,omitempty"`
}

type ApprovalRequest struct {
	Token     string `json:"token"`
	Approved  bool   `json:"approved"`
	Comment   string `json:"comment,omitempty"`
	Actor     string `json:"actor"`
}

type ValidationError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

func (e ValidationError) Error() string {
	return e.Field + ": " + e.Message
}

type ValidationErrors []ValidationError

func (ve ValidationErrors) Error() string {
	if len(ve) == 0 {
		return "validation failed"
	}
	return ve[0].Error()
}
