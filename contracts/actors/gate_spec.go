// Package actors holds the model-first actor contracts.
package actors

import (
	"context"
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
	EvalApply(context.Context, GateApplyReq) (GateEvalOutcome, GateApplyResp, error)
	EvalGC(context.Context, GateGCReq) (GateGCOutcome, GateGCResp, error)
}
