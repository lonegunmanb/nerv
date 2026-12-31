package domain

import (
	"errors"
	"fmt"
	"slices"
	"strings"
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
	Cooldown         time.Duration     `json:"cooldown,omitempty"`
	LastSucceededAt  *time.Time        `json:"last_succeeded_at,omitempty"`
	ActiveAuthzEpoch uint64            `json:"active_authz_epoch"`
	RuleRevoked      bool              `json:"rule_revoked"`
	ConditionMet     bool              `json:"condition_met"`
	ExpectedDigests  map[string]string `json:"expected_digests"`
	CurrentDigests   map[string]string `json:"current_digests"`
}

type ReflexState struct {
	Phase           ReflexPhase             `json:"phase"`
	OperationID     string                  `json:"operation_id"`
	Mode            IdempotencyMode         `json:"mode"`
	Causal          protocol.CausalEnvelope `json:"causal"`
	Revoked         bool                    `json:"revoked"`
	MinAuthzEpoch   uint64                  `json:"min_authz_epoch"`
	RemoteRef       string                  `json:"remote_ref,omitempty"`
	Attempt         uint64                  `json:"attempt"`
	LastError       string                  `json:"last_error,omitempty"`
	UpdatedAt       *time.Time              `json:"updated_at,omitempty"`
	LastSucceededAt *time.Time              `json:"last_succeeded_at,omitempty"`
}

type DecisionKind string

const (
	DecisionNoOp               DecisionKind = "NOOP"
	DecisionExecute            DecisionKind = "EXECUTE"
	DecisionReconcile          DecisionKind = "RECONCILE"
	DecisionEmitSucceeded      DecisionKind = "EMIT_SUCCEEDED"
	DecisionAbort              DecisionKind = "ABORT"
	DecisionManualReview       DecisionKind = "MANUAL_REVIEW"
	DecisionSuppressedCooldown DecisionKind = "SUPPRESSED_COOLDOWN"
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

const (
	reasonAuthzRevokedOrStale = "authz_revoked_or_stale"
	reasonConditionFalse      = "condition_false"
	reasonDependencyChanged   = "dependency_changed"
)

func (s ReflexState) Clone() ReflexState {
	next := s
	if s.UpdatedAt != nil {
		stamp := *s.UpdatedAt
		next.UpdatedAt = &stamp
	}
	if s.LastSucceededAt != nil {
		stamp := *s.LastSucceededAt
		next.LastSucceededAt = &stamp
	}
	return next
}

// CheckCooldown reports whether a reflex activation is inside its deterministic logical-time cooldown window.
func CheckCooldown(lastSucceededAt *time.Time, cooldown time.Duration, logicalNow time.Time) (bool, time.Duration) {
	if cooldown <= 0 || lastSucceededAt == nil || logicalNow.IsZero() {
		return false, 0
	}
	elapsed := logicalNow.UTC().Sub(lastSucceededAt.UTC())
	if elapsed < 0 {
		return true, cooldown
	}
	if elapsed < cooldown {
		return true, cooldown - elapsed
	}
	return false, 0
}

func EvaluateAndDispatch(cur ReflexState, causal protocol.CausalEnvelope, mode IdempotencyMode, req RequireSnapshot, logicalNow time.Time) (ReflexState, ReflexDecision, error) {
	normalized, now, err := prepareState(cur, logicalNow)
	if err != nil {
		return cur, ReflexDecision{}, err
	}
	if err := causal.Validate(); err != nil {
		return cur, ReflexDecision{}, fmt.Errorf("reflex: invalid causal envelope: %w", err)
	}
	if !validIdempotencyMode(mode) {
		return cur, ReflexDecision{}, fmt.Errorf("reflex: invalid idempotency mode %q", mode)
	}
	if cur.OperationID != "" && cur.OperationID != causal.OperationID {
		return cur, ReflexDecision{}, fmt.Errorf("reflex: operation id %q does not match %q", causal.OperationID, cur.OperationID)
	}
	if normalized.Phase != PhaseIdle {
		return normalized, ReflexDecision{Kind: DecisionNoOp}, nil
	}
	if reason := authzFailureReason(cur, causal, req); reason != "" {
		next := normalized
		next.Phase = PhaseAborted
		next.OperationID = causal.OperationID
		next.Causal = causal
		next.UpdatedAt = &now
		return next, ReflexDecision{Kind: DecisionAbort, Reason: reason}, nil
	}
	if suppressed, _ := CheckCooldown(req.LastSucceededAt, req.Cooldown, now); suppressed {
		next := normalized
		next.Phase = PhaseAborted
		next.OperationID = causal.OperationID
		next.Causal = causal
		next.UpdatedAt = &now
		return next, ReflexDecision{Kind: DecisionSuppressedCooldown, Reason: "suppressed_cooldown"}, nil
	}
	if reason := conditionFailureReason(req); reason != "" {
		next := normalized
		next.Phase = PhaseAborted
		next.OperationID = causal.OperationID
		next.Causal = causal
		next.UpdatedAt = &now
		return next, ReflexDecision{Kind: DecisionAbort, Reason: reason}, nil
	}
	next := normalized
	next.Phase = PhaseDispatched
	next.OperationID = causal.OperationID
	next.Mode = mode
	next.Causal = causal
	if causal.AuthzEpoch > next.MinAuthzEpoch {
		next.MinAuthzEpoch = causal.AuthzEpoch
	}
	next.Attempt = 1
	next.UpdatedAt = &now
	return next, ReflexDecision{Kind: DecisionExecute}, nil
}

func OnReceipt(cur ReflexState, receipt ReceiptInput, logicalNow time.Time) (ReflexState, ReflexDecision, error) {
	normalized, now, err := prepareState(cur, logicalNow)
	if err != nil {
		return cur, ReflexDecision{}, err
	}
	if strings.TrimSpace(receipt.OperationID) == "" {
		return cur, ReflexDecision{}, errors.New("reflex: receipt operation_id must be non-blank")
	}
	if !validReceiptOutcome(receipt.Outcome) {
		return cur, ReflexDecision{}, fmt.Errorf("reflex: invalid receipt outcome %q", receipt.Outcome)
	}
	if cur.OperationID != "" && receipt.OperationID != cur.OperationID {
		return cur, ReflexDecision{}, fmt.Errorf("reflex: receipt operation id %q does not match %q", receipt.OperationID, cur.OperationID)
	}
	if normalized.Phase != PhaseDispatched && normalized.Phase != PhaseReconciling {
		return normalized, ReflexDecision{Kind: DecisionNoOp}, nil
	}
	if cur.OperationID == "" {
		return cur, ReflexDecision{}, errors.New("reflex: active receipt requires operation_id")
	}
	if !validIdempotencyMode(cur.Mode) {
		return cur, ReflexDecision{}, fmt.Errorf("reflex: active receipt has invalid idempotency mode %q", cur.Mode)
	}
	next := normalized
	var decision ReflexDecision
	switch receipt.Outcome {
	case OutcomeSucceeded:
		next.Phase = PhaseSucceeded
		next.RemoteRef = receipt.RemoteRef
		next.LastSucceededAt = &now
		decision = ReflexDecision{Kind: DecisionEmitSucceeded}
	case OutcomeConflict:
		next.Phase = PhaseAborted
		next.LastError = receipt.ErrorMessage
		decision = ReflexDecision{Kind: DecisionAbort}
	case OutcomeFatalError:
		next.Phase = PhaseManualReview
		next.LastError = receipt.ErrorMessage
		decision = ReflexDecision{Kind: DecisionManualReview}
	case OutcomeRetryableError, OutcomeLost:
		decision = reduceUncertainReceipt(&next, cur.Mode, cur.Revoked, receipt)
	}
	next.UpdatedAt = &now
	return next, decision, nil
}

func OnReconcileResult(cur ReflexState, res ReconcileInput, logicalNow time.Time) (ReflexState, ReflexDecision, error) {
	normalized, now, err := prepareState(cur, logicalNow)
	if err != nil {
		return cur, ReflexDecision{}, err
	}
	if strings.TrimSpace(res.OperationID) == "" {
		return cur, ReflexDecision{}, errors.New("reflex: reconcile operation_id must be non-blank")
	}
	if !validReconcileOutcome(res.Outcome) {
		return cur, ReflexDecision{}, fmt.Errorf("reflex: invalid reconcile outcome %q", res.Outcome)
	}
	if cur.OperationID != "" && res.OperationID != cur.OperationID {
		return cur, ReflexDecision{}, fmt.Errorf("reflex: reconcile operation id %q does not match %q", res.OperationID, cur.OperationID)
	}
	if normalized.Phase != PhaseUnknown && normalized.Phase != PhaseReconciling {
		return normalized, ReflexDecision{Kind: DecisionNoOp}, nil
	}
	if cur.OperationID == "" {
		return cur, ReflexDecision{}, errors.New("reflex: active reconcile requires operation_id")
	}
	if !validIdempotencyMode(cur.Mode) {
		return cur, ReflexDecision{}, fmt.Errorf("reflex: active reconcile has invalid idempotency mode %q", cur.Mode)
	}
	next := normalized
	var decision ReflexDecision
	switch res.Outcome {
	case ReconcileConfirmedSucceeded:
		next.Phase = PhaseSucceeded
		next.RemoteRef = res.RemoteRef
		next.LastSucceededAt = &now
		decision = ReflexDecision{Kind: DecisionEmitSucceeded}
	case ReconcileConfirmedNotExecuted:
		decision = reduceNotExecutedReconcile(&next, cur.Mode, cur.Revoked)
	case ReconcileStillPending:
		next.Phase = PhaseReconciling
		decision = ReflexDecision{Kind: DecisionReconcile}
	case ReconcileIndeterminate:
		next.Phase = PhaseManualReview
		next.LastError = res.ErrorMessage
		decision = ReflexDecision{Kind: DecisionManualReview}
	}
	next.UpdatedAt = &now
	return next, decision, nil
}

func OnRevoke(cur ReflexState, newAuthzEpoch uint64, logicalNow time.Time) (ReflexState, error) {
	normalized, now, err := prepareState(cur, logicalNow)
	if err != nil {
		return cur, err
	}
	if newAuthzEpoch == 0 {
		return cur, errors.New("reflex: revoke authz epoch must be greater than zero")
	}
	if newAuthzEpoch < cur.MinAuthzEpoch || newAuthzEpoch < cur.Causal.AuthzEpoch {
		return cur, fmt.Errorf("reflex: revoke authz epoch %d rolls back current epoch", newAuthzEpoch)
	}
	next := normalized
	next.Revoked = true
	next.MinAuthzEpoch = newAuthzEpoch
	next.UpdatedAt = &now
	return next, nil
}

func prepareState(cur ReflexState, logicalNow time.Time) (ReflexState, time.Time, error) {
	phase, err := normalizePhase(cur.Phase)
	if err != nil {
		return cur, time.Time{}, err
	}
	if logicalNow.IsZero() {
		return cur, time.Time{}, errors.New("reflex: logicalNow must be non-zero")
	}
	next := cur
	next.Phase = phase
	return next, logicalNow.UTC(), nil
}

func normalizePhase(phase ReflexPhase) (ReflexPhase, error) {
	switch phase {
	case "":
		return PhaseIdle, nil
	case PhaseIdle, PhaseDispatched, PhaseUnknown, PhaseReconciling, PhaseSucceeded, PhaseAborted, PhaseManualReview:
		return phase, nil
	default:
		return phase, fmt.Errorf("reflex: unknown phase %q", phase)
	}
}

func validIdempotencyMode(mode IdempotencyMode) bool {
	switch mode {
	case ModeIdempotent, ModeReconcilable, ModeNonReplayable:
		return true
	default:
		return false
	}
}

func validReceiptOutcome(outcome ReceiptOutcome) bool {
	switch outcome {
	case OutcomeSucceeded, OutcomeConflict, OutcomeRetryableError, OutcomeFatalError, OutcomeLost:
		return true
	default:
		return false
	}
}

func validReconcileOutcome(outcome ReconcileOutcome) bool {
	switch outcome {
	case ReconcileConfirmedSucceeded, ReconcileConfirmedNotExecuted, ReconcileStillPending, ReconcileIndeterminate:
		return true
	default:
		return false
	}
}

func authzFailureReason(cur ReflexState, causal protocol.CausalEnvelope, req RequireSnapshot) string {
	if cur.Revoked || req.RuleRevoked || req.ActiveAuthzEpoch == 0 ||
		causal.AuthzEpoch != req.ActiveAuthzEpoch ||
		(cur.MinAuthzEpoch > 0 && causal.AuthzEpoch < cur.MinAuthzEpoch) {
		return reasonAuthzRevokedOrStale
	}
	return ""
}

func conditionFailureReason(req RequireSnapshot) string {
	if !req.ConditionMet {
		return reasonConditionFalse
	}
	keys := make([]string, 0, len(req.ExpectedDigests))
	for key := range req.ExpectedDigests {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		expected := req.ExpectedDigests[key]
		if strings.TrimSpace(key) == "" || strings.TrimSpace(expected) == "" {
			return reasonDependencyChanged
		}
		current, ok := req.CurrentDigests[key]
		if !ok || current != expected {
			return reasonDependencyChanged
		}
	}
	return ""
}

func reduceUncertainReceipt(next *ReflexState, mode IdempotencyMode, revoked bool, receipt ReceiptInput) ReflexDecision {
	if mode == ModeNonReplayable {
		next.Phase = PhaseUnknown
		next.LastError = receipt.ErrorMessage
		return ReflexDecision{Kind: DecisionManualReview}
	}
	if revoked {
		if receipt.Outcome == OutcomeLost {
			next.Phase = PhaseReconciling
			return ReflexDecision{Kind: DecisionReconcile}
		}
		next.Phase = PhaseAborted
		return ReflexDecision{Kind: DecisionAbort}
	}
	if mode == ModeIdempotent {
		next.Phase = PhaseDispatched
		next.Attempt++
		return ReflexDecision{Kind: DecisionExecute}
	}
	next.Phase = PhaseReconciling
	return ReflexDecision{Kind: DecisionReconcile}
}

func reduceNotExecutedReconcile(next *ReflexState, mode IdempotencyMode, revoked bool) ReflexDecision {
	if revoked {
		next.Phase = PhaseAborted
		return ReflexDecision{Kind: DecisionAbort}
	}
	if mode == ModeNonReplayable {
		next.Phase = PhaseManualReview
		return ReflexDecision{Kind: DecisionManualReview}
	}
	next.Phase = PhaseDispatched
	next.Attempt++
	return ReflexDecision{Kind: DecisionExecute}
}
