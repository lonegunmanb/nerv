package spi

import (
	"context"
	"errors"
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

func RequireLocalSafe(_ ExecutionClass) error { return ErrNibRequired }

type ActionRequest struct {
	Causal      protocol.CausalEnvelope
	Provider    string
	ActionType  string
	Idempotency IdempotencyClass
	Execution   ExecutionClass
	Timeout     time.Duration
	PayloadJSON []byte
}

func (ActionRequest) Validate() error { return errPendingValidation }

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
