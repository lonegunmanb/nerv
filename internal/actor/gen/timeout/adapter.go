// Package timeout holds the TimeoutActor test scaffold.
package timeout

import (
	"context"
	"errors"

	"github.com/lonegunmanb/nerv/contracts/actors"
	"github.com/lonegunmanb/nerv/internal/actorrt"
	"github.com/lonegunmanb/nerv/internal/protocol"
)

const KeyTimeoutDomainState = "nerv:timeout:domain"

// ErrPendingImplementation identifies the temporary test-author scaffold.
var ErrPendingImplementation = errors.New("timeout actor implementation pending")

// TimeoutDomainAdapter shares the actor's state manager.
type TimeoutDomainAdapter struct {
	State actorrt.StateManager
}

var _ actors.TimeoutDomain = TimeoutDomainAdapter{}

func (TimeoutDomainAdapter) IsActorDomain() {}

func (TimeoutDomainAdapter) EvalArm(actors.TimeoutArmReq) (actors.TimeoutArmOutcome, actors.TimeoutResp, error) {
	return "", actors.TimeoutResp{}, ErrPendingImplementation
}

func (TimeoutDomainAdapter) EvalDisarm(actors.TimeoutDisarmReq) (actors.TimeoutDisarmOutcome, actors.TimeoutResp, error) {
	return "", actors.TimeoutResp{}, ErrPendingImplementation
}

func (TimeoutDomainAdapter) EvalTick(actors.TimeoutTickReq) (actors.TimeoutTickOutcome, actors.TimeoutResp, error) {
	return "", actors.TimeoutResp{}, ErrPendingImplementation
}

func (TimeoutDomainAdapter) EvalRevoke(actors.TimeoutRevokeReq) (actors.TimeoutRevokeOutcome, actors.TimeoutResp, error) {
	return "", actors.TimeoutResp{}, ErrPendingImplementation
}

// PENDING_IMPL: Replace these actor declarations with specgen output.
type TimeoutActorConfig struct {
	State             actorrt.StateManager
	Publisher         protocol.Publisher
	Reminders         actorrt.ReminderScheduler
	Domain            actors.TimeoutDomain
	SkipUnchangedSave bool
}

type TimeoutActor struct{}

func NewTimeoutActor(string, TimeoutActorConfig) *TimeoutActor { return &TimeoutActor{} }

func (*TimeoutActor) Invoke(context.Context, string, []byte) ([]byte, error) {
	return nil, ErrPendingImplementation
}
