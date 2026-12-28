package spi

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

type IdempotencyClass string

const (
	IdempotencyIdempotent    IdempotencyClass = "idempotent"
	IdempotencyReconcilable  IdempotencyClass = "reconcilable"
	IdempotencyNonReplayable IdempotencyClass = "non_replayable"
)

type ExecutionClass string

const (
	ExecutionPureNetworkIO  ExecutionClass = "pure_network_io"
	ExecutionComplexOffload ExecutionClass = "complex_offload"
)

type ActionStatus string

const (
	ActionStatusSucceeded ActionStatus = "succeeded"
	ActionStatusFailed    ActionStatus = "failed"
	ActionStatusPending   ActionStatus = "pending"
	ActionStatusUnknown   ActionStatus = "unknown"
	ActionStatusConflict  ActionStatus = "conflict"
)

var ErrNibRequired = errors.New("spi: execution class requires nib adapter")

func RequireLocalSafe(exec ExecutionClass) error {
	if exec == ExecutionPureNetworkIO {
		return nil
	}
	return ErrNibRequired
}

func isValidExecutionClass(exec ExecutionClass) bool {
	switch exec {
	case ExecutionPureNetworkIO, ExecutionComplexOffload:
		return true
	default:
		return false
	}
}

func isValidIdempotencyClass(class IdempotencyClass) bool {
	switch class {
	case IdempotencyIdempotent, IdempotencyReconcilable, IdempotencyNonReplayable:
		return true
	default:
		return false
	}
}

type ActionRequest struct {
	Causal      protocol.CausalEnvelope
	Provider    string
	ActionType  string
	Idempotency IdempotencyClass
	Execution   ExecutionClass
	Timeout     time.Duration
	PayloadJSON []byte
}

func (r ActionRequest) Validate() error {
	if err := r.Causal.Validate(); err != nil {
		return fmt.Errorf("spi: action request causal envelope: %w", err)
	}
	if err := requireNonBlank("provider", r.Provider); err != nil {
		return err
	}
	if err := requireNonBlank("action type", r.ActionType); err != nil {
		return err
	}
	if !isValidIdempotencyClass(r.Idempotency) {
		return fmt.Errorf("spi: unknown idempotency class %q", r.Idempotency)
	}
	if !isValidExecutionClass(r.Execution) {
		return fmt.Errorf("spi: unknown execution class %q", r.Execution)
	}
	if r.Timeout < 0 {
		return fmt.Errorf("spi: timeout %s must not be negative", r.Timeout)
	}
	return nil
}

type ActionReceipt struct {
	OperationID  string
	Status       ActionStatus
	RemoteRef    string
	ErrorMessage string
	ObservedAt   time.Time
}

type ActionRunner interface {
	Execute(ctx context.Context, req ActionRequest) (ActionReceipt, error)
	Reconcile(ctx context.Context, operationID string, remoteRef string) (ActionReceipt, error)
	Kind() string
}
