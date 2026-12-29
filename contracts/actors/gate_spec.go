// Package actors holds the model-first actor contracts.
package actors

import (
	"time"

	"github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	"github.com/lonegunmanb/nerv/internal/actorspec"
)

type GatePhase string

const (
	GateActive   GatePhase = "ACTIVE"
	GateConflict GatePhase = "CONFLICT"
	GateResolved GatePhase = "RESOLVED"
	GateGCed     GatePhase = "GCED"
)

type GateControl struct {
	//tla:default GateActive
	Phase             GatePhase
	LastActionEmitted bool
	EverResolved      bool
	// PendingBurst bounds unacknowledged rising notifications to a two-item
	// burst followed by a drain phase.
	//tla:bound 2
	PendingBurst uint8
}

type GateApplyReq struct {
	Observations []domain.SlotObservation `json:"observations"`
	LogicalNow   time.Time                `json:"logical_now"`
	DownstreamID string                   `json:"downstream_id"`
	OperationID  string                   `json:"operation_id"`
}

type GateApplyResp = domain.ApplyResult

type GateGCReq struct {
	LogicalNow time.Time     `json:"logical_now"`
	IdleFor    time.Duration `json:"idle_for"`
}

type GateGCResp struct {
	Collected bool `json:"collected"`
}

type GateEvalOutcome string

const (
	OutcomeRisingReady GateEvalOutcome = "RISING_READY"
	OutcomeConflict    GateEvalOutcome = "CONFLICT"
	OutcomeResolved    GateEvalOutcome = "RESOLVED"
	OutcomeNoChange    GateEvalOutcome = "NO_CHANGE"
)

type GateGCOutcome string

const (
	OutcomeGCAllow GateGCOutcome = "GC_ALLOW"
	OutcomeGCDefer GateGCOutcome = "GC_DEFER"
)

// GateDomain is the evaluation seam used by the future Gate control spec.
type GateDomain interface {
	actorspec.Domain
	EvalApply([]domain.SlotObservation, time.Time, string, string) (GateEvalOutcome, GateApplyResp, error)
	EvalGC(time.Time, time.Duration) (GateGCOutcome, GateGCResp, error)
}

//nerv:actor Gate
//nerv:actor_type gate
type Gate struct {
	actorspec.Ctx
	dom  GateDomain
	ctrl GateControl
}

//nerv:rpc
func (s *Gate) ApplyEvent(req GateApplyReq) (GateApplyResp, error) {
	s.Require(s.ctrl.Phase != GateGCed)
	switch actorspec.EvalResp(s.dom.EvalApply(req.Observations, req.LogicalNow, req.DownstreamID, req.OperationID)) {
	case OutcomeRisingReady:
		s.BranchRequire(actorspec.OutboxEmpty() || s.ctrl.PendingBurst < 2)
		s.ctrl.Phase = GateActive
		s.ctrl.LastActionEmitted = true
		s.ctrl.EverResolved = false
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingBurst = 1
		} else {
			s.ctrl.PendingBurst = s.ctrl.PendingBurst + 1
		}
		s.Emit("gate_to_reflex", "reflex", req.DownstreamID, "EvaluateAndDispatch", "operation_id", req.OperationID)
		return actorspec.DomainResp[GateApplyResp](), nil
	case OutcomeConflict:
		s.ctrl.Phase = GateConflict
		s.ctrl.LastActionEmitted = false
		s.ctrl.EverResolved = false
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingBurst = 0
		}
		return actorspec.DomainResp[GateApplyResp](), nil
	case OutcomeResolved:
		s.ctrl.Phase = GateResolved
		s.ctrl.LastActionEmitted = false
		s.ctrl.EverResolved = true
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingBurst = 0
		}
		return actorspec.DomainResp[GateApplyResp](), nil
	case OutcomeNoChange:
		s.ctrl.Phase = GateActive
		s.ctrl.LastActionEmitted = false
		s.ctrl.EverResolved = false
		if actorspec.OutboxEmpty() {
			s.ctrl.PendingBurst = 0
		}
		return actorspec.DomainResp[GateApplyResp](), nil
	default:
		return actorspec.DomainResp[GateApplyResp](), nil
	}
}

//nerv:rpc
func (s *Gate) TryGC(req GateGCReq) (GateGCResp, error) {
	s.Require(s.ctrl.Phase == GateResolved)
	s.Require(actorspec.OutboxEmpty())
	switch actorspec.EvalResp(s.dom.EvalGC(req.LogicalNow, req.IdleFor)) {
	case OutcomeGCAllow:
		s.ctrl.Phase = GateGCed
		s.ctrl.LastActionEmitted = false
		s.ctrl.PendingBurst = 0
		return actorspec.DomainResp[GateGCResp](), nil
	case OutcomeGCDefer:
		return actorspec.DomainResp[GateGCResp](), nil
	default:
		return actorspec.DomainResp[GateGCResp](), nil
	}
}

//tla:invariant
func (s *Gate) Inv_ConflictBlocksEmit() bool {
	return actorspec.Implies(s.ctrl.Phase == GateConflict, !s.ctrl.LastActionEmitted)
}

//tla:invariant
func (s *Gate) Inv_ActiveNeverGCed() bool {
	return actorspec.Implies(s.ctrl.Phase == GateGCed, s.ctrl.EverResolved && actorspec.OutboxEmpty())
}

//tla:liveness
func (s *Gate) Live_OutboxDrains() bool {
	return actorspec.OutboxEmpty()
}
