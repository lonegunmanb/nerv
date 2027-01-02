package spi

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

// MaxTaskTimeout is the hard upper bound for a read-only sandboxed task.
const MaxTaskTimeout = 120 * time.Second

// TaskStatus describes the terminal state of a task execution.
type TaskStatus string

const (
	TaskStatusSucceeded TaskStatus = "succeeded"
	TaskStatusFailed    TaskStatus = "failed"
	TaskStatusTimeout   TaskStatus = "timeout"
	TaskStatusStale     TaskStatus = "stale"
	TaskStatusDenied    TaskStatus = "denied"
)

// TaskRequest is the immutable request passed to a TaskRunner.
type TaskRequest struct {
	OperationID string
	Provider    string
	TaskType    string
	Execution   ExecutionClass
	Timeout     time.Duration
	PayloadJSON []byte
	Causal      protocol.CausalEnvelope
}

// EffectiveTimeout returns the normalized timeout, defaulting to MaxTaskTimeout.
func (r TaskRequest) EffectiveTimeout() time.Duration {
	if r.Timeout == 0 {
		return MaxTaskTimeout
	}
	return r.Timeout
}

// Validate checks all required fields, execution constraints, timeout bounds,
// and optional payload JSON validity.
func (r TaskRequest) Validate() error {
	if err := r.Causal.Validate(); err != nil {
		return fmt.Errorf("spi: task request causal envelope: %w", err)
	}
	if err := requireNonBlank("operation ID", r.OperationID); err != nil {
		return err
	}
	if r.OperationID != r.Causal.OperationID {
		return fmt.Errorf("spi: task request operation ID %q does not match causal operation ID %q", r.OperationID, r.Causal.OperationID)
	}
	if err := requireNonBlank("provider", r.Provider); err != nil {
		return err
	}
	if err := requireNonBlank("task type", r.TaskType); err != nil {
		return err
	}
	if r.Execution != ExecutionComplexOffload {
		return fmt.Errorf("spi: task request execution must be %q, got %q", ExecutionComplexOffload, r.Execution)
	}
	if r.Timeout < 0 {
		return fmt.Errorf("spi: task timeout %s must not be negative", r.Timeout)
	}
	if r.Timeout > MaxTaskTimeout {
		return fmt.Errorf("spi: task timeout %s exceeds maximum %s", r.Timeout, MaxTaskTimeout)
	}
	if len(r.PayloadJSON) > 0 && !json.Valid(r.PayloadJSON) {
		return fmt.Errorf("spi: task request payload is not valid JSON")
	}
	return nil
}

// TaskResult is the result returned by a TaskRunner.
type TaskResult struct {
	OperationID  string
	Status       TaskStatus
	OutputJSON   []byte
	ErrorMessage string
	LatencyMS    int64
	ObservedAt   time.Time
}

// TaskRunner is the Speed 2 read-only sandboxed task SPI.
type TaskRunner interface {
	RunTask(ctx context.Context, req TaskRequest) (TaskResult, error)
	Kind() string
}

// FailClosedTaskRunner denies every task run because no nib adapter is mounted.
// It is the single shared policy owner for both the local runtime placeholder
// and the engine's default runner.
type FailClosedTaskRunner struct{}

var _ TaskRunner = FailClosedTaskRunner{}

// RunTask always returns ErrNibRequired.
func (FailClosedTaskRunner) RunTask(_ context.Context, req TaskRequest) (TaskResult, error) {
	return TaskResult{
		OperationID:  req.OperationID,
		Status:       TaskStatusDenied,
		ErrorMessage: ErrNibRequired.Error(),
	}, fmt.Errorf("spi: task %q requires nib adapter: %w", req.TaskType, ErrNibRequired)
}

// Kind identifies the fail-closed runner.
func (FailClosedTaskRunner) Kind() string {
	return "local-fail-closed"
}
