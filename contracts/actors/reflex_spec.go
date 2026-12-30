package actors

import (
	"context"
	"time"

	"github.com/lonegunmanb/nerv/internal/actor/reflex/domain"
	"github.com/lonegunmanb/nerv/internal/actorspec"
	"github.com/lonegunmanb/nerv/internal/spi"
)

const (
	ReflexRetryReminder   = "reflex_retry"
	DefaultReflexRetryTTL = time.Second
)

type ReflexPhase string

const (
	ReflexIdle         ReflexPhase = "IDLE"
	ReflexDispatched   ReflexPhase = "DISPATCHED"
	ReflexUnknown      ReflexPhase = "UNKNOWN"
	ReflexReconciling  ReflexPhase = "RECONCILING"
	ReflexSucceeded    ReflexPhase = "SUCCEEDED"
	ReflexAborted      ReflexPhase = "ABORTED"
	ReflexManualReview ReflexPhase = "MANUAL_REVIEW"
)

type ReflexIdempotencyMode string

const (
	ReflexModeIdempotent    ReflexIdempotencyMode = "idempotent"
	ReflexModeReconcilable  ReflexIdempotencyMode = "reconcilable"
	ReflexModeNonReplayable ReflexIdempotencyMode = "non_replayable"
)

type ReflexControl struct {
	//tla:default ReflexIdle
	Phase ReflexPhase
	//tla:default ReflexModeNonReplayable
	Mode                       ReflexIdempotencyMode
	Revoked                    bool
	StartedExecuteWhileRevoked bool
	WakePending                bool
	RetryPending               bool
}

type ReflexDispatchReq struct {
	ActionSpec spi.ActionRequest      `json:"action_spec"`
	Require    domain.RequireSnapshot `json:"require"`
}

type ReflexDispatchResp = domain.ReflexDecision

type ReflexRevokeReq struct {
	AuthzEpoch uint64 `json:"authz_epoch"`
}

type ReflexRevokeResp struct {
	Revoked bool `json:"revoked"`
}

// ReflexStepResult carries the single result across the effects cut.
type ReflexStepResult struct {
	IsReconcile     bool
	StateLoadFailed bool
	Receipt         domain.ReceiptInput
	Reconcile       domain.ReconcileInput
}

type ReflexDispatchOutcome string
type ReflexStepOutcome string
type ReflexRevokeOutcome string

const (
	OutcomeDispatchIdempotent    ReflexDispatchOutcome = "DISPATCH_IDEMPOTENT"
	OutcomeDispatchReconcilable  ReflexDispatchOutcome = "DISPATCH_RECONCILABLE"
	OutcomeDispatchNonReplayable ReflexDispatchOutcome = "DISPATCH_NON_REPLAYABLE"
	OutcomeDispatchAborted       ReflexDispatchOutcome = "DISPATCH_ABORTED"
	OutcomeDispatchNoOp          ReflexDispatchOutcome = "DISPATCH_NO_OP"

	OutcomeStepSucceeded         ReflexStepOutcome = "STEP_SUCCEEDED"
	OutcomeStepConflict          ReflexStepOutcome = "STEP_CONFLICT"
	OutcomeStepFatalOrManual     ReflexStepOutcome = "STEP_FATAL_OR_MANUAL"
	OutcomeStepUnknown           ReflexStepOutcome = "STEP_UNKNOWN"
	OutcomeStepAbortedRevoked    ReflexStepOutcome = "STEP_ABORTED_REVOKED"
	OutcomeStepRetryExecute      ReflexStepOutcome = "STEP_RETRY_EXECUTE"
	OutcomeStepContinueReconcile ReflexStepOutcome = "STEP_CONTINUE_RECONCILE"

	OutcomeReflexRevoked ReflexRevokeOutcome = "REVOKED"
	OutcomeRevokeNoOp    ReflexRevokeOutcome = "REVOKE_NO_OP"
)

type ReflexDomain interface {
	actorspec.Domain
	EvalDispatch(ReflexDispatchReq) (ReflexDispatchOutcome, ReflexDispatchResp, error)
	ApplyStep(ReflexStepResult) (ReflexStepOutcome, error)
	EvalRevoke(ReflexRevokeReq) (ReflexRevokeOutcome, ReflexRevokeResp, error)
}

type ReflexEffects interface {
	actorspec.Effects
	// The DSL omits the context; specgen supplies it at the cut.
	Step(...context.Context) ReflexStepResult
}

//nerv:actor Reflex
//nerv:actor_type reflex
type Reflex struct {
	actorspec.Ctx
	dom  ReflexDomain
	fx   ReflexEffects
	ctrl ReflexControl
}

//nerv:rpc
func (s *Reflex) EvaluateAndDispatch(req ReflexDispatchReq) (ReflexDispatchResp, error) {
	switch actorspec.EvalResp(s.dom.EvalDispatch(req)) {
	case OutcomeDispatchIdempotent:
		s.BranchRequire(s.ctrl.Phase == ReflexIdle && !s.ctrl.Revoked)
		s.ctrl.Phase = ReflexDispatched
		s.ctrl.Mode = ReflexModeIdempotent
		s.ctrl.WakePending = true
	case OutcomeDispatchReconcilable:
		s.BranchRequire(s.ctrl.Phase == ReflexIdle && !s.ctrl.Revoked)
		s.ctrl.Phase = ReflexDispatched
		s.ctrl.Mode = ReflexModeReconcilable
		s.ctrl.WakePending = true
	case OutcomeDispatchNonReplayable:
		s.BranchRequire(s.ctrl.Phase == ReflexIdle && !s.ctrl.Revoked)
		s.ctrl.Phase = ReflexDispatched
		s.ctrl.Mode = ReflexModeNonReplayable
		s.ctrl.WakePending = true
	case OutcomeDispatchAborted:
		s.BranchRequire(s.ctrl.Phase == ReflexIdle)
		s.ctrl.Phase = ReflexAborted
		return actorspec.DomainResp[ReflexDispatchResp](), nil
	case OutcomeDispatchNoOp:
		s.BranchRequire(s.ctrl.Phase != ReflexIdle)
		if !s.ctrl.WakePending && !s.ctrl.RetryPending {
			return actorspec.DomainResp[ReflexDispatchResp](), nil
		}
	}
	s.WakeSelf("RunStep", "dispatch")
	s.ctrl.WakePending = false
	return actorspec.DomainResp[ReflexDispatchResp](), nil
}

//nerv:trigger=wake
//nerv:reminder=reflex_retry
//nerv:schedule_retry
func (s *Reflex) RunStep() error {
	s.SingleFlight()
	s.Require((s.ctrl.Phase == ReflexDispatched && !s.ctrl.Revoked) || s.ctrl.Phase == ReflexReconciling)
	if s.ctrl.Phase == ReflexDispatched {
		s.ctrl.StartedExecuteWhileRevoked = s.ctrl.Revoked
	}
	stepRes := s.fx.Step()
	s.Require(s.ctrl.Phase == ReflexDispatched || s.ctrl.Phase == ReflexReconciling)
	switch actorspec.Eval(s.dom.ApplyStep(stepRes)) {
	case OutcomeStepSucceeded:
		s.ctrl.Phase = ReflexSucceeded
		s.ctrl.RetryPending = false
		s.Emit("reflex_to_downstream", "gate", "downstream", "ApplyEvent", "event_kind", "reflex.succeeded")
		return nil
	case OutcomeStepConflict:
		s.ctrl.Phase = ReflexAborted
		s.ctrl.RetryPending = false
		return nil
	case OutcomeStepFatalOrManual:
		s.ctrl.Phase = ReflexManualReview
		s.ctrl.RetryPending = false
		return nil
	case OutcomeStepUnknown:
		s.BranchRequire(s.ctrl.Phase == ReflexDispatched && s.ctrl.Mode == ReflexModeNonReplayable)
		s.ctrl.Phase = ReflexUnknown
		s.ctrl.RetryPending = false
		return nil
	case OutcomeStepAbortedRevoked:
		s.BranchRequire(s.ctrl.Revoked)
		s.ctrl.Phase = ReflexAborted
		s.ctrl.RetryPending = false
		return nil
	case OutcomeStepRetryExecute:
		s.BranchRequire(!s.ctrl.Revoked && ((s.ctrl.Phase == ReflexDispatched && s.ctrl.Mode == ReflexModeIdempotent) || (s.ctrl.Phase == ReflexReconciling && s.ctrl.Mode == ReflexModeReconcilable)))
		s.ctrl.Phase = ReflexDispatched
		s.ctrl.RetryPending = true
	case OutcomeStepContinueReconcile:
		s.BranchRequire((s.ctrl.Phase == ReflexReconciling && s.ctrl.Mode != ReflexModeNonReplayable) || s.ctrl.Mode == ReflexModeReconcilable || (s.ctrl.Mode == ReflexModeIdempotent && s.ctrl.Revoked))
		s.ctrl.Phase = ReflexReconciling
		s.ctrl.RetryPending = true
	}
	s.ScheduleReminder(ReflexRetryReminder, DefaultReflexRetryTTL)
	s.Require(s.ctrl.Phase == ReflexDispatched || s.ctrl.Phase == ReflexReconciling)
	s.ctrl.RetryPending = false
	return nil
}

//nerv:rpc
func (s *Reflex) OnRevoke(req ReflexRevokeReq) (ReflexRevokeResp, error) {
	switch actorspec.EvalResp(s.dom.EvalRevoke(req)) {
	case OutcomeReflexRevoked:
		s.ctrl.Revoked = true
		return actorspec.DomainResp[ReflexRevokeResp](), nil
	case OutcomeRevokeNoOp:
		return actorspec.DomainResp[ReflexRevokeResp](), nil
	}
	return actorspec.DomainResp[ReflexRevokeResp](), nil
}

//tla:invariant
func (s *Reflex) Inv_RevokedNeverStartsNewExecute() bool {
	return !s.ctrl.StartedExecuteWhileRevoked
}

//tla:invariant
func (s *Reflex) Inv_NonReplayableNeverReconciles() bool {
	return actorspec.Implies(s.ctrl.Mode == ReflexModeNonReplayable, s.ctrl.Phase != ReflexReconciling)
}

//tla:invariant
func (s *Reflex) Inv_UnknownOnlyForNonReplayable() bool {
	return actorspec.Implies(s.ctrl.Phase == ReflexUnknown, s.ctrl.Mode == ReflexModeNonReplayable)
}

//tla:liveness
func (s *Reflex) Live_OutboxDrains() bool {
	return actorspec.OutboxEmpty()
}
