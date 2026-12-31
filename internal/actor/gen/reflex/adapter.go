package reflex

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/spi"
)

const KeyReflexDomainState = "nerv:reflex:domain"

type PersistedReflexDomain struct {
	State      domain.ReflexState
	ActionSpec spi.ActionRequest
}

type StepResult = actors.ReflexStepResult

type ReflexDomainAdapter struct {
	State      actorrt.StateManager
	LogicalNow func() time.Time
}

func (ReflexDomainAdapter) IsActorDomain() {}

func (a ReflexDomainAdapter) EvalDispatch(req actors.ReflexDispatchReq) (actors.ReflexDispatchOutcome, actors.ReflexDispatchResp, error) {
	cur, err := a.load()
	if err != nil {
		return "", actors.ReflexDispatchResp{}, err
	}
	next, decision, err := domain.EvaluateAndDispatch(
		cur.State,
		req.ActionSpec.Causal,
		domain.IdempotencyMode(req.ActionSpec.Idempotency),
		req.Require,
		a.now(),
	)
	if err != nil {
		return "", actors.ReflexDispatchResp{}, err
	}
	var outcome actors.ReflexDispatchOutcome
	switch decision.Kind {
	case domain.DecisionExecute:
		switch domain.IdempotencyMode(req.ActionSpec.Idempotency) {
		case domain.ModeIdempotent:
			outcome = actors.OutcomeDispatchIdempotent
		case domain.ModeReconcilable:
			outcome = actors.OutcomeDispatchReconcilable
		case domain.ModeNonReplayable:
			outcome = actors.OutcomeDispatchNonReplayable
		default:
			return "", actors.ReflexDispatchResp{}, fmt.Errorf("reflex: unsupported idempotency mode %q", req.ActionSpec.Idempotency)
		}
	case domain.DecisionAbort, domain.DecisionSuppressedCooldown:
		outcome = actors.OutcomeDispatchAborted
	case domain.DecisionNoOp:
		return actors.OutcomeDispatchNoOp, decision, nil
	default:
		return "", actors.ReflexDispatchResp{}, fmt.Errorf("reflex: unexpected dispatch decision %q", decision.Kind)
	}
	if err := a.store(PersistedReflexDomain{State: next, ActionSpec: req.ActionSpec}); err != nil {
		return "", actors.ReflexDispatchResp{}, err
	}
	return outcome, decision, nil
}

func (a ReflexDomainAdapter) ApplyStep(res StepResult) (actors.ReflexStepOutcome, error) {
	cur, err := a.load()
	if err != nil {
		return "", err
	}
	if res.StateLoadFailed {
		if cur.State.OperationID == "" {
			return "", errors.New("reflex: effects state load failed without active operation")
		}
		if cur.State.Phase == domain.PhaseReconciling {
			res.IsReconcile = true
			res.Reconcile = domain.ReconcileInput{
				OperationID:  cur.State.OperationID,
				Outcome:      domain.ReconcileStillPending,
				ErrorMessage: res.Receipt.ErrorMessage,
			}
		} else {
			res.IsReconcile = false
			res.Receipt = domain.ReceiptInput{
				OperationID:  cur.State.OperationID,
				Outcome:      domain.OutcomeRetryableError,
				ErrorMessage: res.Receipt.ErrorMessage,
			}
		}
	}
	var next domain.ReflexState
	var decision domain.ReflexDecision
	if res.IsReconcile {
		next, decision, err = domain.OnReconcileResult(cur.State, res.Reconcile, a.now())
	} else {
		next, decision, err = domain.OnReceipt(cur.State, res.Receipt, a.now())
	}
	if err != nil {
		return "", err
	}
	if res.IsReconcile {
		if res.Reconcile.RemoteRef != "" {
			next.RemoteRef = res.Reconcile.RemoteRef
		} else if next.RemoteRef == "" {
			next.RemoteRef = cur.State.RemoteRef
		}
	} else {
		if res.Receipt.RemoteRef != "" {
			next.RemoteRef = res.Receipt.RemoteRef
		} else if next.RemoteRef == "" {
			next.RemoteRef = cur.State.RemoteRef
		}
	}
	outcome, err := mapStepOutcome(cur.State, res, next, decision)
	if err != nil {
		return "", err
	}
	if err := a.store(PersistedReflexDomain{State: next, ActionSpec: cur.ActionSpec}); err != nil {
		return "", err
	}
	return outcome, nil
}

func (a ReflexDomainAdapter) EvalRevoke(req actors.ReflexRevokeReq) (actors.ReflexRevokeOutcome, actors.ReflexRevokeResp, error) {
	cur, err := a.load()
	if err != nil {
		return "", actors.ReflexRevokeResp{}, err
	}
	if cur.State.Revoked && req.AuthzEpoch > 0 && req.AuthzEpoch == cur.State.MinAuthzEpoch &&
		req.AuthzEpoch >= cur.State.Causal.AuthzEpoch {
		return actors.OutcomeRevokeNoOp, actors.ReflexRevokeResp{Revoked: true}, nil
	}
	next, err := domain.OnRevoke(cur.State, req.AuthzEpoch, a.now())
	if err != nil {
		return "", actors.ReflexRevokeResp{}, err
	}
	if err := a.store(PersistedReflexDomain{State: next, ActionSpec: cur.ActionSpec}); err != nil {
		return "", actors.ReflexRevokeResp{}, err
	}
	return actors.OutcomeReflexRevoked, actors.ReflexRevokeResp{Revoked: next.Revoked}, nil
}

func mapStepOutcome(cur domain.ReflexState, res StepResult, next domain.ReflexState, decision domain.ReflexDecision) (actors.ReflexStepOutcome, error) {
	switch decision.Kind {
	case domain.DecisionEmitSucceeded:
		return actors.OutcomeStepSucceeded, nil
	case domain.DecisionAbort:
		if !res.IsReconcile && res.Receipt.Outcome == domain.OutcomeConflict {
			return actors.OutcomeStepConflict, nil
		}
		if cur.Revoked {
			return actors.OutcomeStepAbortedRevoked, nil
		}
		return "", fmt.Errorf("reflex: unexpected abort for phase %q", cur.Phase)
	case domain.DecisionManualReview:
		if next.Phase == domain.PhaseUnknown {
			return actors.OutcomeStepUnknown, nil
		}
		return actors.OutcomeStepFatalOrManual, nil
	case domain.DecisionExecute:
		return actors.OutcomeStepRetryExecute, nil
	case domain.DecisionReconcile:
		return actors.OutcomeStepContinueReconcile, nil
	default:
		return "", fmt.Errorf("reflex: unexpected step decision %q", decision.Kind)
	}
}

func (a ReflexDomainAdapter) load() (PersistedReflexDomain, error) {
	var cur PersistedReflexDomain
	if a.State == nil {
		return cur, errors.New("reflex: domain state manager not configured")
	}
	if err := a.State.Get(context.Background(), KeyReflexDomainState, &cur); err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
		return PersistedReflexDomain{}, err
	}
	return cur, nil
}

func (a ReflexDomainAdapter) store(next PersistedReflexDomain) error {
	if a.State == nil {
		return errors.New("reflex: domain state manager not configured")
	}
	return a.State.Set(context.Background(), KeyReflexDomainState, next)
}

func (a ReflexDomainAdapter) now() time.Time {
	if a.LogicalNow != nil {
		return a.LogicalNow()
	}
	return time.Time{}
}

type ReflexEffectsAdapter struct {
	State  actorrt.StateManager
	Runner spi.ActionRunner
}

func (e *ReflexEffectsAdapter) Step(ctx context.Context) StepResult {
	persisted, err := e.load(ctx)
	if err != nil {
		return StepResult{StateLoadFailed: true, Receipt: domain.ReceiptInput{Outcome: domain.OutcomeRetryableError, ErrorMessage: err.Error()}}
	}
	switch persisted.State.Phase {
	case domain.PhaseDispatched:
		return e.execute(ctx, persisted)
	case domain.PhaseReconciling:
		return e.reconcile(ctx, persisted)
	default:
		return StepResult{Receipt: domain.ReceiptInput{
			OperationID:  persisted.State.OperationID,
			Outcome:      domain.OutcomeFatalError,
			ErrorMessage: fmt.Sprintf("reflex: cannot step phase %q", persisted.State.Phase),
		}}
	}
}

func (e *ReflexEffectsAdapter) execute(ctx context.Context, persisted PersistedReflexDomain) StepResult {
	operationID := persisted.State.OperationID
	if e.Runner == nil {
		return StepResult{Receipt: domain.ReceiptInput{
			OperationID:  operationID,
			Outcome:      domain.OutcomeFatalError,
			ErrorMessage: "reflex: action runner not configured",
		}}
	}
	if e.Runner.Kind() != "nib" {
		if err := spi.RequireLocalSafe(persisted.ActionSpec.Execution); err != nil {
			return StepResult{Receipt: domain.ReceiptInput{
				OperationID:  operationID,
				Outcome:      domain.OutcomeFatalError,
				ErrorMessage: err.Error(),
			}}
		}
	}
	rcpt, err := e.Runner.Execute(ctx, persisted.ActionSpec)
	if err != nil {
		return StepResult{Receipt: domain.ReceiptInput{
			OperationID:  operationID,
			Outcome:      domain.OutcomeLost,
			ErrorMessage: err.Error(),
		}}
	}
	receipt := domain.ReceiptInput{
		OperationID:  operationID,
		RemoteRef:    rcpt.RemoteRef,
		ErrorMessage: rcpt.ErrorMessage,
	}
	switch rcpt.Status {
	case spi.ActionStatusSucceeded:
		receipt.Outcome = domain.OutcomeSucceeded
	case spi.ActionStatusConflict:
		receipt.Outcome = domain.OutcomeConflict
	case spi.ActionStatusFailed:
		receipt.Outcome = domain.OutcomeFatalError
	default:
		receipt.Outcome = domain.OutcomeLost
	}
	return StepResult{IsReconcile: false, Receipt: receipt}
}

func (e *ReflexEffectsAdapter) reconcile(ctx context.Context, persisted PersistedReflexDomain) StepResult {
	operationID := persisted.State.OperationID
	if e.Runner == nil {
		return StepResult{IsReconcile: true, Reconcile: domain.ReconcileInput{
			OperationID:  operationID,
			Outcome:      domain.ReconcileStillPending,
			ErrorMessage: "reflex: action runner not configured",
		}}
	}
	rcpt, err := e.Runner.Reconcile(ctx, operationID, persisted.State.RemoteRef)
	if err != nil {
		return StepResult{IsReconcile: true, Reconcile: domain.ReconcileInput{
			OperationID:  operationID,
			Outcome:      domain.ReconcileStillPending,
			ErrorMessage: err.Error(),
		}}
	}
	input := domain.ReconcileInput{
		OperationID:  operationID,
		RemoteRef:    rcpt.RemoteRef,
		ErrorMessage: rcpt.ErrorMessage,
	}
	switch rcpt.Status {
	case spi.ActionStatusSucceeded:
		input.Outcome = domain.ReconcileConfirmedSucceeded
	case spi.ActionStatusFailed, spi.ActionStatusConflict:
		input.Outcome = domain.ReconcileConfirmedNotExecuted
	case spi.ActionStatusPending:
		input.Outcome = domain.ReconcileStillPending
	default:
		input.Outcome = domain.ReconcileIndeterminate
	}
	return StepResult{IsReconcile: true, Reconcile: input}
}

func (e *ReflexEffectsAdapter) load(ctx context.Context) (PersistedReflexDomain, error) {
	var persisted PersistedReflexDomain
	if e.State == nil {
		return persisted, errors.New("reflex: effects state manager not configured")
	}
	if err := e.State.Get(ctx, KeyReflexDomainState, &persisted); err != nil {
		return PersistedReflexDomain{}, err
	}
	return persisted, nil
}

// ActorEffects bridges specgen's variadic context convention to the single-context Step.
func (e *ReflexEffectsAdapter) ActorEffects() actors.ReflexEffects { return effectsBridge{adapter: e} }

type effectsBridge struct{ adapter *ReflexEffectsAdapter }

func (effectsBridge) IsActorEffects() {}

func (e effectsBridge) Step(ctx ...context.Context) StepResult {
	if len(ctx) != 1 {
		return StepResult{Receipt: domain.ReceiptInput{Outcome: domain.OutcomeFatalError, ErrorMessage: "reflex: expected one effects context"}}
	}
	return e.adapter.Step(ctx[0])
}

// Contract aliases provide the same-package names expected by specgen.
type (
	ReflexControl         = actors.ReflexControl
	ReflexDispatchReq     = actors.ReflexDispatchReq
	ReflexRevokeReq       = actors.ReflexRevokeReq
	ReflexRevokeResp      = actors.ReflexRevokeResp
	ReflexDomain          = actors.ReflexDomain
	ReflexEffects         = actors.ReflexEffects
	ReflexDispatchOutcome = actors.ReflexDispatchOutcome
	ReflexStepOutcome     = actors.ReflexStepOutcome
	ReflexRevokeOutcome   = actors.ReflexRevokeOutcome
)

const (
	ReflexIdle              = actors.ReflexIdle
	ReflexDispatched        = actors.ReflexDispatched
	ReflexUnknown           = actors.ReflexUnknown
	ReflexReconciling       = actors.ReflexReconciling
	ReflexSucceeded         = actors.ReflexSucceeded
	ReflexAborted           = actors.ReflexAborted
	ReflexManualReview      = actors.ReflexManualReview
	ReflexModeIdempotent    = actors.ReflexModeIdempotent
	ReflexModeReconcilable  = actors.ReflexModeReconcilable
	ReflexModeNonReplayable = actors.ReflexModeNonReplayable

	OutcomeDispatchIdempotent    = actors.OutcomeDispatchIdempotent
	OutcomeDispatchReconcilable  = actors.OutcomeDispatchReconcilable
	OutcomeDispatchNonReplayable = actors.OutcomeDispatchNonReplayable
	OutcomeDispatchAborted       = actors.OutcomeDispatchAborted
	OutcomeDispatchNoOp          = actors.OutcomeDispatchNoOp
	OutcomeStepSucceeded         = actors.OutcomeStepSucceeded
	OutcomeStepConflict          = actors.OutcomeStepConflict
	OutcomeStepFatalOrManual     = actors.OutcomeStepFatalOrManual
	OutcomeStepUnknown           = actors.OutcomeStepUnknown
	OutcomeStepAbortedRevoked    = actors.OutcomeStepAbortedRevoked
	OutcomeStepRetryExecute      = actors.OutcomeStepRetryExecute
	OutcomeStepContinueReconcile = actors.OutcomeStepContinueReconcile
	OutcomeReflexRevoked         = actors.OutcomeReflexRevoked
	OutcomeRevokeNoOp            = actors.OutcomeRevokeNoOp
)
