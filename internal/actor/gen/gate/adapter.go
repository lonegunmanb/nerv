// Package gate exposes the GateActor test-author scaffold.
package gate

import (
	"context"
	"errors"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actor/gate/domain"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/relay"
)

const KeyGateDomainState = "nerv:gate:domain"

var ErrPendingImplementation = errors.New("gate: pending implementation")

// GateDomainAdapter shares the actor's StateManager and derives pins from its evidence.
type GateDomainAdapter struct {
	State   actorrt.StateManager
	Derived domain.DerivedFunc
}

var _ actors.GateDomain = GateDomainAdapter{}

func (GateDomainAdapter) IsActorDomain() {}

func (GateDomainAdapter) EvalApply(context.Context, actors.GateApplyReq) (actors.GateEvalOutcome, actors.GateApplyResp, error) {
	return "", actors.GateApplyResp{}, ErrPendingImplementation
}

func (GateDomainAdapter) EvalGC(context.Context, actors.GateGCReq) (actors.GateGCOutcome, actors.GateGCResp, error) {
	return "", actors.GateGCResp{}, ErrPendingImplementation
}

// GateActor and its config are temporary stand-ins for specgen output.
type GateActor struct{}

type GateActorConfig struct {
	State             actorrt.StateManager
	Publisher         protocol.Publisher
	Fallback          actorrt.FallbackHandler
	Reminders         actorrt.ReminderScheduler
	Domain            actors.GateDomain
	SkipUnchangedSave bool
}

func NewGateActor(string, GateActorConfig) *GateActor { return &GateActor{} }

func (*GateActor) ApplyEvent(context.Context, actors.GateApplyReq) (actors.GateApplyResp, error) {
	return actors.GateApplyResp{}, ErrPendingImplementation
}

func (*GateActor) TryGC(context.Context, actors.GateGCReq) (actors.GateGCResp, error) {
	return actors.GateGCResp{}, ErrPendingImplementation
}

func (*GateActor) AckOutbox(context.Context, relay.AckOutboxRequest) (bool, error) {
	return false, ErrPendingImplementation
}

func (*GateActor) Invoke(context.Context, string, []byte) ([]byte, error) {
	return nil, ErrPendingImplementation
}
