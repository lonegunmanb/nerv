package domain

import (
	"errors"
	"time"

	"github.com/lonegunmanb/nerv/internal/protocol"
)

type ReflexPhase string

const (
	PhaseIdle         ReflexPhase = "IDLE"
	PhaseDispatched   ReflexPhase = "DISPATCHED"
	PhaseUnknown      ReflexPhase = "UNKNOWN"
	PhaseReconciling  ReflexPhase = "RECONCILING"
	PhaseSucceeded    ReflexPhase = "SUCCEEDED"
	PhaseAborted      ReflexPhase = "ABORTED"
	PhaseManualReview ReflexPhase = "MANUAL_REVIEW"
)

type IdempotencyMode string

const (
	ModeIdempotent    IdempotencyMode = "idempotent"
	ModeReconcilable  IdempotencyMode = "reconcilable"
	ModeNonReplayable IdempotencyMode = "non_replayable"
)

type RequireSnapshot struct {
	ActiveAuthzEpoch uint64            `json:"active_authz_epoch"`
	RuleRevoked      bool              `json:"rule_revoked"`
	ConditionMet     bool              `json:"condition_met"`
	ExpectedDigests  map[string]string `json:"expected_digests"`
	CurrentDigests   map[string]string `json:"current_digests"`
}

type ReflexState struct {
	Phase         ReflexPhase             `json:"phase"`
	OperationID   string                  `json:"operation_id"`
	Mode          IdempotencyMode         `json:"mode"`
	Causal        protocol.CausalEnvelope `json:"causal"`
	Revoked       bool                    `json:"revoked"`
	MinAuthzEpoch uint64                  `json:"min_authz_epoch"`
	RemoteRef     string                  `json:"remote_ref,omitempty"`
	Attempt       uint64                  `json:"attempt"`
	LastError     string                  `json:"last_error,omitempty"`
	UpdatedAt     *time.Time              `json:"updated_at,omitempty"`
}

type DecisionKind string

const (
	DecisionNoOp          DecisionKind = "NOOP"
	DecisionExecute       DecisionKind = "EXECUTE"
	DecisionReconcile     DecisionKind = "RECONCILE"
	DecisionEmitSucceeded DecisionKind = "EMIT_SUCCEEDED"
	DecisionAbort         DecisionKind = "ABORT"
	DecisionManualReview  DecisionKind = "MANUAL_REVIEW"
)

type ReflexDecision struct {
	Kind   DecisionKind `json:"kind"`
	Reason string       `json:"reason,omitempty"`
}

type ReceiptOutcome string

const (
	OutcomeSucceeded      ReceiptOutcome = "SUCCEEDED"
	OutcomeConflict       ReceiptOutcome = "CONFLICT"
	OutcomeRetryableError ReceiptOutcome = "RETRYABLE_ERROR" // Confirmed not to have taken effect.
	OutcomeFatalError     ReceiptOutcome = "FATAL_ERROR"
	OutcomeLost           ReceiptOutcome = "LOST" // The remote effect is unknown.
)

type ReceiptInput struct {
	OperationID  string         `json:"operation_id"`
	Outcome      ReceiptOutcome `json:"outcome"`
	RemoteRef    string         `json:"remote_ref,omitempty"`
	ErrorMessage string         `json:"error_message,omitempty"`
}

type ReconcileOutcome string

const (
	ReconcileConfirmedSucceeded   ReconcileOutcome = "CONFIRMED_SUCCEEDED"
	ReconcileConfirmedNotExecuted ReconcileOutcome = "CONFIRMED_NOT_EXECUTED"
	ReconcileStillPending         ReconcileOutcome = "STILL_PENDING"
	ReconcileIndeterminate        ReconcileOutcome = "INDETERMINATE"
)

type ReconcileInput struct {
	OperationID  string           `json:"operation_id"`
	Outcome      ReconcileOutcome `json:"outcome"`
	RemoteRef    string           `json:"remote_ref,omitempty"`
	ErrorMessage string           `json:"error_message,omitempty"`
}

const pendingReflex = "reflex domain implementation pending"

func (s ReflexState) Clone() ReflexState {
	next := s
	if s.UpdatedAt != nil {
		stamp := *s.UpdatedAt
		next.UpdatedAt = &stamp
	}
	return next
}

func EvaluateAndDispatch(cur ReflexState, _ protocol.CausalEnvelope, _ IdempotencyMode, _ RequireSnapshot, _ time.Time) (ReflexState, ReflexDecision, error) {
	return cur, ReflexDecision{}, errors.New(pendingReflex)
}

func OnReceipt(cur ReflexState, _ ReceiptInput, _ time.Time) (ReflexState, ReflexDecision, error) {
	return cur, ReflexDecision{}, errors.New(pendingReflex)
}

func OnReconcileResult(cur ReflexState, _ ReconcileInput, _ time.Time) (ReflexState, ReflexDecision, error) {
	return cur, ReflexDecision{}, errors.New(pendingReflex)
}

func OnRevoke(cur ReflexState, _ uint64, _ time.Time) (ReflexState, error) {
	return cur, errors.New(pendingReflex)
}
