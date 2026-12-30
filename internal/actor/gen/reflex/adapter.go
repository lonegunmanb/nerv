package reflex

import (
	"context"
	"errors"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/spi"
)

const KeyReflexDomainState = "nerv:reflex:domain"

// ErrPendingImplementation identifies the test-author scaffold's domain methods.
var ErrPendingImplementation = errors.New("reflex: pending implementation")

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

func (ReflexDomainAdapter) EvalDispatch(actors.ReflexDispatchReq) (actors.ReflexDispatchOutcome, actors.ReflexDispatchResp, error) {
	return "", actors.ReflexDispatchResp{}, ErrPendingImplementation
}

func (ReflexDomainAdapter) ApplyStep(StepResult) (actors.ReflexStepOutcome, error) {
	return "", ErrPendingImplementation
}

func (ReflexDomainAdapter) EvalRevoke(actors.ReflexRevokeReq) (actors.ReflexRevokeOutcome, actors.ReflexRevokeResp, error) {
	return "", actors.ReflexRevokeResp{}, ErrPendingImplementation
}

type ReflexEffectsAdapter struct {
	State  actorrt.StateManager
	Runner spi.ActionRunner
}

func (*ReflexEffectsAdapter) Step(ctx context.Context) StepResult {
	return StepResult{Receipt: domain.ReceiptInput{Outcome: domain.OutcomeFatalError, ErrorMessage: ErrPendingImplementation.Error()}}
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
