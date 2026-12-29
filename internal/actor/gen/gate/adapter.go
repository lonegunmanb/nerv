// Package gate exposes the generated GateActor and its thin domain adapter.
package gate

import (
	"context"
	"errors"
	"time"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
)

const KeyGateDomainState = "nerv:gate:domain"

// Contract aliases bridge the specgen-emitted same-package names to contracts/actors.
type (
	GatePhase       = actors.GatePhase
	GateControl     = actors.GateControl
	GateApplyReq    = actors.GateApplyReq
	GateApplyResp   = actors.GateApplyResp
	GateGCReq       = actors.GateGCReq
	GateGCResp      = actors.GateGCResp
	GateEvalOutcome = actors.GateEvalOutcome
	GateGCOutcome   = actors.GateGCOutcome
	GateDomain      = actors.GateDomain
)

const (
	GateActive   = actors.GateActive
	GateConflict = actors.GateConflict
	GateResolved = actors.GateResolved
	GateGCed     = actors.GateGCed

	OutcomeRisingReady = actors.OutcomeRisingReady
	OutcomeConflict    = actors.OutcomeConflict
	OutcomeResolved    = actors.OutcomeResolved
	OutcomeNoChange    = actors.OutcomeNoChange

	OutcomeGCAllow = actors.OutcomeGCAllow
	OutcomeGCDefer = actors.OutcomeGCDefer
)

// GateDomainAdapter shares the actor's StateManager and derives pins from its evidence.
type GateDomainAdapter struct {
	State   actorrt.StateManager
	Derived domain.DerivedFunc
}

var _ GateDomain = GateDomainAdapter{}

func (GateDomainAdapter) IsActorDomain() {}

func (a GateDomainAdapter) EvalApply(observations []domain.SlotObservation, logicalNow time.Time, downstreamID, operationID string) (actors.GateEvalOutcome, actors.GateApplyResp, error) {
	cur, err := a.load()
	if err != nil {
		return "", actors.GateApplyResp{}, err
	}
	next, res, err := domain.ApplyObservations(cur, observations, a.Derived, logicalNow)
	if err != nil {
		return "", actors.GateApplyResp{}, err
	}
	outcome := actors.OutcomeNoChange
	switch {
	case next.Conflict:
		outcome = actors.OutcomeConflict
	case len(res.Rising) > 0:
		outcome = actors.OutcomeRisingReady
	case next.ResolvedAt != nil:
		outcome = actors.OutcomeResolved
	}
	if outcome == actors.OutcomeRisingReady {
		if err := validateRisingRoute(downstreamID, operationID); err != nil {
			return "", actors.GateApplyResp{}, err
		}
		if err := a.admitRising(); err != nil {
			return "", actors.GateApplyResp{}, err
		}
	}
	if err := a.State.Set(context.Background(), KeyGateDomainState, next); err != nil {
		return "", actors.GateApplyResp{}, err
	}
	return outcome, res, nil
}

func validateRisingRoute(downstreamID, operationID string) error {
	candidate := protocol.OutboxEnvelope{
		Seq:             1,
		Boundary:        protocol.BoundaryGateToReflex,
		SourceActorType: "gate",
		SourceActorID:   "gate",
		TargetActorType: "reflex",
		TargetActorID:   downstreamID,
		TargetMethod:    "EvaluateAndDispatch",
		OperationID:     operationID,
		AuthzEpoch:      1,
	}
	return candidate.Validate()
}

func (a GateDomainAdapter) admitRising() error {
	var env actorrt.PersistedEnvelope[actors.GateControl, struct{}]
	err := a.State.Get(context.Background(), actorrt.KeyActorEnvelope, &env)
	if errors.Is(err, actorrt.ErrStateNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(env.Outbox) == 0 || (len(env.Outbox) < 2 && env.Control.PendingBurst < 2) {
		return nil
	}
	return actorrt.ErrPreconditionFailed
}

func (a GateDomainAdapter) EvalGC(logicalNow time.Time, idleFor time.Duration) (actors.GateGCOutcome, actors.GateGCResp, error) {
	cur, err := a.load()
	if err != nil {
		return "", actors.GateGCResp{}, err
	}
	if !domain.CanGC(cur, logicalNow, idleFor) {
		return actors.OutcomeGCDefer, actors.GateGCResp{Collected: false}, nil
	}
	if err := a.State.Remove(context.Background(), KeyGateDomainState); err != nil {
		return "", actors.GateGCResp{}, err
	}
	return actors.OutcomeGCAllow, actors.GateGCResp{Collected: true}, nil
}

func (a GateDomainAdapter) load() (domain.GateState, error) {
	var cur domain.GateState
	if err := a.State.Get(context.Background(), KeyGateDomainState, &cur); err != nil && !errors.Is(err, actorrt.ErrStateNotFound) {
		return domain.GateState{}, err
	}
	return cur, nil
}
